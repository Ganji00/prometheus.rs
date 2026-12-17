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

//! Local `.vortex` writer and zero-unification disjoint L0 merge helpers.

use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use prometheus_schema::{BuiltBatch, FileMeta, validate_schema};
use vortex::array::ArrayRef as VxArrayRef;
use vortex::arrow::ArrowSessionExt;
use vortex::buffer::{ByteBuffer, ByteBufferMut};
use vortex::compressor::BtrBlocksCompressorBuilder;
use vortex::file::{WriteOptionsSessionExt, WriteStrategyBuilder};
use vortex::session::VortexSession;

use crate::{CompressionPreset, Error, Result, open_vortex_buffer, read_all_batches};

static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Encodes a validated `chunk_hot_variant_v1` [`RecordBatch`] into `.vortex` bytes.
pub async fn write_batch_bytes(
    session: &VortexSession,
    batch: &RecordBatch,
    preset: CompressionPreset,
) -> Result<ByteBuffer> {
    validate_schema(batch.schema().as_ref())?;
    let arr: VxArrayRef = session
        .arrow()
        .from_arrow_record_batch(batch.clone(), batch.schema().as_ref())?;

    let mut opts = session.write_options();
    if preset == CompressionPreset::Compact {
        let strat = WriteStrategyBuilder::from_session(session)
            .with_btrblocks_builder(
                BtrBlocksCompressorBuilder::from_session(session).with_compact(),
            )
            .build();
        opts = opts.with_strategy(strat);
    }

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

/// Atomically writes a [`BuiltBatch`] to a local `.vortex` file via a sibling temporary file and
/// rename, returning the finalized [`FileMeta`] with `size_bytes` set.
pub async fn write_vortex_file(
    session: &VortexSession,
    path: impl AsRef<Path>,
    built: &BuiltBatch,
    preset: CompressionPreset,
) -> Result<FileMeta> {
    let path = path.as_ref();
    let (bytes, meta) = write_vortex_bytes(session, built, preset).await?;

    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        tokio::fs::create_dir_all(parent).await?;
    }

    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp_name = format!(
        ".{}.tmp.{}.{seq}",
        path.file_name().and_then(|n| n.to_str()).unwrap_or("part"),
        std::process::id(),
    );
    let tmp_path = path.with_file_name(tmp_name);
    if let Err(err) = async {
        tokio::fs::write(&tmp_path, bytes.as_slice()).await?;
        tokio::fs::rename(&tmp_path, path).await
    }
    .await
    {
        let _ = tokio::fs::remove_file(&tmp_path).await;
        return Err(err.into());
    }
    Ok(meta)
}

/// Merges multiple disjoint-label L0 `.vortex` buffers sharing the exact same fixed `hot_variant`
/// Arrow schema into one combined `.vortex` buffer without schema unification or Variant
/// re-shredding.
///
/// Callers must pass `shards` in non-overlapping canonical sort order
/// `(__name__ ASC, [hot_labels ASC], series_id ASC, min_ts ASC)` if the merged output must remain
/// globally sorted. Returns the merged `.vortex` bytes and the total number of merged chunk rows.
pub async fn merge_disjoint_l0(
    session: &VortexSession,
    shards: &[(ByteBuffer, SchemaRef)],
    preset: CompressionPreset,
) -> Result<(ByteBuffer, usize)> {
    if shards.is_empty() {
        return Err(Error::InvalidMerge(
            "at least one L0 shard is required".to_owned(),
        ));
    }

    let target_schema = &shards[0].1;
    let target_hot = validate_schema(target_schema.as_ref())?;

    let mut all_batches = Vec::with_capacity(shards.len());
    for (bytes, schema) in shards {
        let hot = validate_schema(schema.as_ref())?;
        if hot != target_hot || schema.fields() != target_schema.fields() {
            return Err(Error::InvalidMerge(format!(
                "shard schema (hot labels {hot:?}) does not match target (hot labels {target_hot:?})"
            )));
        }
        let file = open_vortex_buffer(session, bytes.clone())?;
        all_batches.extend(read_all_batches(session, &file, schema).await?);
    }

    let merged = arrow_select::concat::concat_batches(target_schema, &all_batches)?;
    let num_rows = merged.num_rows();
    let out = write_batch_bytes(session, &merged, preset).await?;
    Ok((out, num_rows))
}
