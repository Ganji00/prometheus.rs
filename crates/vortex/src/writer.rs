// Copyright The Prometheus Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Local `.vortex` writer and zero-unification disjoint merge helpers.

use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_array::RecordBatch;
use arrow_schema::{Schema, SchemaRef};
use prometheus_schema::{
    BuiltBatch, FileMeta, LAYOUT_CHUNK_HOT_VARIANT_V1, META_HOT_LABELS, META_LAYOUT,
    META_SCHEMA_VERSION, SCHEMA_VERSION, validate_schema,
};
use vortex::array::ArrayRef as VxArrayRef;
use vortex::arrow::ArrowSessionExt;
use vortex::buffer::{ByteBuffer, ByteBufferMut};
use vortex::compressor::BtrBlocksCompressorBuilder;
use vortex::file::{VortexWriteOptions, WriteOptionsSessionExt, WriteStrategyBuilder};
use vortex::session::VortexSession;

use crate::{CompressionPreset, Error, Result, open_vortex_buffer, read_all_batches};

static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

fn build_write_options(
    session: &VortexSession,
    schema: &Schema,
    preset: CompressionPreset,
) -> Result<VortexWriteOptions> {
    let hot_labels = validate_schema(schema)?;

    let mut opts = session.write_options();
    if preset == CompressionPreset::Compact {
        let strat = WriteStrategyBuilder::from_session(session)
            .with_btrblocks_builder(
                BtrBlocksCompressorBuilder::from_session(session).with_compact(),
            )
            .build();
        opts = opts.with_strategy(strat);
    }

    // Persist schema metadata in the Vortex footer so readers can validate layout and hot-label
    // shredding order even before scanning data blocks (and on 0-row files).
    let schema_version = schema
        .metadata()
        .get(META_SCHEMA_VERSION)
        .map(String::as_str)
        .unwrap_or(SCHEMA_VERSION);
    let layout = schema
        .metadata()
        .get(META_LAYOUT)
        .map(String::as_str)
        .unwrap_or(LAYOUT_CHUNK_HOT_VARIANT_V1);
    let hot_labels_csv = hot_labels.join(",");

    Ok(opts
        .with_metadata_segment(
            META_SCHEMA_VERSION,
            ByteBuffer::copy_from(schema_version.as_bytes()),
        )
        .with_metadata_segment(META_LAYOUT, ByteBuffer::copy_from(layout.as_bytes()))
        .with_metadata_segment(
            META_HOT_LABELS,
            ByteBuffer::copy_from(hot_labels_csv.as_bytes()),
        ))
}

/// Encodes a validated `chunk_hot_variant_v1` [`RecordBatch`] into `.vortex` bytes.
pub async fn write_batch_bytes(
    session: &VortexSession,
    batch: &RecordBatch,
    preset: CompressionPreset,
) -> Result<ByteBuffer> {
    let opts = build_write_options(session, batch.schema().as_ref(), preset)?;
    let arr: VxArrayRef = session
        .arrow()
        .from_arrow_record_batch(batch.clone(), batch.schema().as_ref())?;

    let mut buf = ByteBufferMut::empty();
    opts.write(&mut buf, arr.to_array_stream()).await?;
    Ok(buf.freeze())
}

/// Encodes a [`BuiltBatch`] into `.vortex` bytes and populates [`FileMeta::size_bytes`].
pub async fn write_vortex_bytes(
    session: &VortexSession,
    built: &BuiltBatch,
    preset: CompressionPreset,
) -> Result<(ByteBuffer, FileMeta)> {
    let bytes = write_batch_bytes(session, &built.batch, preset).await?;
    let mut meta = built.meta.clone();
    meta.size_bytes = bytes.len() as u64;
    Ok((bytes, meta))
}

/// Removes a temporary file on error or async future cancellation unless disarmed after rename.
struct TempFileGuard(Option<PathBuf>);

impl TempFileGuard {
    fn path(&self) -> &Path {
        self.0
            .as_deref()
            .expect("temp file path accessed after guard was disarmed")
    }

    fn disarm(&mut self) {
        self.0 = None;
    }
}

impl Drop for TempFileGuard {
    fn drop(&mut self) {
        if let Some(path) = self.0.take() {
            let _ = std::fs::remove_file(path);
        }
    }
}

/// Atomically writes a [`BuiltBatch`] to a local `.vortex` file via an exclusively created sibling
/// temporary file, `fsync`, and rename, returning the finalized [`FileMeta`] with `size_bytes` set.
///
/// The parent directory of `path` must already exist (and on Unix must be readable so it can be
/// opened for `fsync` before renaming); callers own directory creation and syncing newly created
/// ancestor directories. If the post-rename directory `fsync` fails, this returns [`Error::Io`]
/// even though the new file has already replaced `path`.
pub async fn write_vortex_file(
    session: &VortexSession,
    path: impl AsRef<Path>,
    built: &BuiltBatch,
    preset: CompressionPreset,
) -> Result<FileMeta> {
    let path = path.as_ref();
    if path.file_name().is_none() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "target path must include a file name",
        )
        .into());
    }

    let opts = build_write_options(session, built.batch.schema().as_ref(), preset)?;
    let arr: VxArrayRef = session
        .arrow()
        .from_arrow_record_batch(built.batch.clone(), built.batch.schema().as_ref())?;

    // Open the parent directory before creating the temp file or renaming so open errors
    // (such as `PermissionDenied` on a `0300` directory) abort without modifying `path`.
    #[cfg(unix)]
    let dir_handle = {
        let dir = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        tokio::fs::File::open(dir).await?
    };

    let (std_file, mut guard) = create_temp_sibling(path).await?;
    // Declare `file` after `guard` so local-variable drop order closes the handle before `guard`
    // unlinks the temp path on error or cancellation.
    let mut file = tokio::fs::File::from_std(std_file);

    let summary = opts.write(&mut file, arr.to_array_stream()).await?;
    file.sync_all().await?;
    drop(file);

    tokio::fs::rename(guard.path(), path).await?;
    guard.disarm();

    #[cfg(unix)]
    dir_handle.sync_all().await?;

    let mut meta = built.meta.clone();
    meta.size_bytes = summary.size();
    Ok(meta)
}

async fn create_temp_sibling(path: &Path) -> std::io::Result<(std::fs::File, TempFileGuard)> {
    let target = path.to_path_buf();
    // Create the temp file and its cleanup guard inside one blocking task so cancelling the caller
    // while open is pending still drops the returned `(File, TempFileGuard)` tuple, closing the
    // handle first and then unlinking the path.
    tokio::task::spawn_blocking(move || {
        const MAX_ATTEMPTS: usize = 64;
        let pid = std::process::id();
        for _ in 0..MAX_ATTEMPTS {
            let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
            // Mix in per-attempt OS randomness so restarts with the same PID (such as PID 1 in
            // containers) do not collide with leftover temp files from earlier runs.
            let nonce = RandomState::new().hash_one((pid, seq));
            let tmp_path =
                target.with_file_name(format!(".prom-vortex.tmp.{pid}.{nonce:016x}.{seq}"));
            match std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&tmp_path)
            {
                Ok(file) => return Ok((file, TempFileGuard(Some(tmp_path)))),
                Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(err) => return Err(err),
            }
        }
        Err(std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            "failed to create unique temporary sibling file",
        ))
    })
    .await
    .map_err(std::io::Error::other)?
}

/// Concatenates multiple `.vortex` buffers sharing the exact same fixed `hot_variant` Arrow schema
/// into one combined `.vortex` buffer without schema unification or Variant re-shredding.
///
/// This function does not sort-merge or deduplicate rows; callers must pass `shards` in
/// non-overlapping canonical sort-key order `(__name__ ASC, [hot_labels ASC], series_id ASC,
/// min_ts ASC)` if the merged output must remain globally sorted. Returns the merged `.vortex`
/// bytes and the total number of merged chunk rows.
pub async fn merge_disjoint(
    session: &VortexSession,
    shards: &[(ByteBuffer, SchemaRef)],
    preset: CompressionPreset,
) -> Result<(ByteBuffer, usize)> {
    if shards.is_empty() {
        return Err(Error::InvalidMerge(
            "at least one shard is required".to_owned(),
        ));
    }

    let target_schema = &shards[0].1;
    let target_hot = validate_schema(target_schema.as_ref())?;

    let mut all_batches = Vec::with_capacity(shards.len());
    for (idx, (bytes, schema)) in shards.iter().enumerate() {
        let hot = validate_schema(schema.as_ref())?;
        if hot != target_hot {
            return Err(Error::InvalidMerge(format!(
                "shard {idx} hot labels {hot:?} do not match target {target_hot:?}"
            )));
        }
        if schema.fields() != target_schema.fields() {
            return Err(Error::InvalidMerge(format!(
                "shard {idx} Arrow schema fields do not match target schema"
            )));
        }
        if schema.metadata() != target_schema.metadata() {
            return Err(Error::InvalidMerge(format!(
                "shard {idx} Arrow schema metadata {:?} does not match target {:?}",
                schema.metadata(),
                target_schema.metadata()
            )));
        }
        let file = open_vortex_buffer(session, bytes.clone())?;
        all_batches.extend(read_all_batches(&file, schema).await?);
    }

    let merged = arrow_select::concat::concat_batches(target_schema, &all_batches)?;
    let num_rows = merged.num_rows();
    let out = write_batch_bytes(session, &merged, preset).await?;
    Ok((out, num_rows))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn create_temp_sibling_uses_random_nonce_and_avoids_pid_seq_collisions() {
        let dir = std::env::temp_dir().join(format!(
            "prometheus_vortex_nonce_test_{}_{}",
            std::process::id(),
            RandomState::new().hash_one(0u64)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        struct Cleanup(PathBuf);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        let _cleanup = Cleanup(dir.clone());

        // Pre-create 64 deterministic `.prom-vortex.tmp.{pid}.{seq}` leftovers around the current
        // counter value; without a random nonce this exhausted MAX_ATTEMPTS with AlreadyExists.
        let pid = std::process::id();
        let base_seq = TMP_SEQ.load(Ordering::Relaxed);
        for offset in 0..64u64 {
            let stale = dir.join(format!(".prom-vortex.tmp.{pid}.{}", base_seq + offset));
            std::fs::File::create(&stale).unwrap();
        }

        let target = dir.join("part.vortex");
        let (_f1, g1) = create_temp_sibling(&target).await.unwrap();
        let (_f2, g2) = create_temp_sibling(&target).await.unwrap();

        let parse_nonce = |p: &Path| -> String {
            let name = p.file_name().unwrap().to_str().unwrap();
            let suffix = name
                .strip_prefix(&format!(".prom-vortex.tmp.{pid}."))
                .expect("expected pid prefix");
            let (nonce, seq) = suffix.split_once('.').expect("expected nonce.seq suffix");
            assert_eq!(nonce.len(), 16, "expected 16-hex-digit nonce, got {nonce}");
            assert!(u64::from_str_radix(nonce, 16).is_ok());
            assert!(seq.parse::<u64>().is_ok());
            nonce.to_owned()
        };

        let n1 = parse_nonce(g1.path());
        let n2 = parse_nonce(g2.path());
        assert_ne!(n1, n2);
    }
}
