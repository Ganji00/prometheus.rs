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

//! End-to-end tests for `prometheus-vortex` write, read, `STALE_NAN`, and disjoint merge.

use std::error::Error as StdError;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, TimestampMillisecondType, UInt64Type};
use arrow_array::{Array, RecordBatch, StringViewArray, StructArray};
use arrow_schema::{DataType, Field, Fields, Schema};
use parquet_variant::Variant;
use parquet_variant_compute::VariantArray;
use prometheus_schema::{
    COL_HISTOGRAM, COL_LABELS, COL_MAX_TS, COL_MIN_TS, COL_NAME, COL_SAMPLES, COL_SERIES_ID,
    ChunkBatchBuilder, STALE_NAN, STALE_NAN_BITS, Sample, SchemaConfig, compute_series_id,
    hot_variant_schema, is_stale_nan, validate_schema,
};
use prometheus_vortex::{
    ByteBuffer, CompressionPreset, Error, VortexFile, default_session, merge_disjoint,
    open_vortex_buffer, open_vortex_file, read_all_batches, write_batch_bytes, write_vortex_bytes,
    write_vortex_file,
};

#[derive(Debug, PartialEq)]
struct DecodedChunk {
    name: String,
    series_id: u64,
    min_ts: i64,
    max_ts: i64,
    labels: Vec<(String, String)>,
    samples: Vec<Sample>,
}

async fn read_chunks(file: &VortexFile, schema: &Schema) -> Vec<DecodedChunk> {
    let hot_labels = validate_schema(schema).unwrap();
    let batches = read_all_batches(file, schema).await.unwrap();
    let mut chunks = Vec::new();
    for batch in &batches {
        assert_eq!(batch.schema().as_ref(), schema);
        assert!(validate_schema(batch.schema().as_ref()).is_ok());
        let hist = batch.column_by_name(COL_HISTOGRAM).unwrap();
        assert_eq!(hist.data_type(), &DataType::Null);
        assert_eq!(hist.logical_null_count(), batch.num_rows());
        decode_batch_chunks(batch, &hot_labels, &mut chunks);
    }
    chunks
}

fn decode_batch_chunks(batch: &RecordBatch, hot_labels: &[String], out: &mut Vec<DecodedChunk>) {
    let rows = batch.num_rows();
    if rows == 0 {
        return;
    }

    let names = batch.column_by_name(COL_NAME).unwrap().as_string_view();
    let sids = batch
        .column_by_name(COL_SERIES_ID)
        .unwrap()
        .as_primitive::<UInt64Type>();
    let min_ts_col = batch
        .column_by_name(COL_MIN_TS)
        .unwrap()
        .as_primitive::<TimestampMillisecondType>();
    let max_ts_col = batch
        .column_by_name(COL_MAX_TS)
        .unwrap()
        .as_primitive::<TimestampMillisecondType>();
    let labels_col = batch.column_by_name(COL_LABELS).unwrap();
    let samples_list = batch.column_by_name(COL_SAMPLES).unwrap().as_list::<i32>();

    let va = VariantArray::try_new(labels_col.as_ref()).unwrap();
    let metadata = va.metadata_column().as_binary_view();
    let residual_val = va.value_column().as_binary_view();
    let typed_struct = va.typed_value_column().map(|t| t.as_struct());

    let hot_cols: Vec<(&str, &StructArray, &StringViewArray)> = if let Some(typed) = typed_struct {
        hot_labels
            .iter()
            .map(|key| {
                let hot_struct = typed.column_by_name(key).unwrap().as_struct();
                let sv = hot_struct
                    .column_by_name("typed_value")
                    .unwrap()
                    .as_string_view();
                (key.as_str(), hot_struct, sv)
            })
            .collect()
    } else {
        Vec::new()
    };

    let sample_inner = samples_list.values().as_struct();
    let ts_values = sample_inner
        .column(0)
        .as_primitive::<TimestampMillisecondType>()
        .values();
    let val_values = sample_inner
        .column(1)
        .as_primitive::<Float64Type>()
        .values();
    let offsets = samples_list.value_offsets();

    for r in 0..rows {
        let mut labels = Vec::new();
        let typed_null = typed_struct.is_some_and(|t| t.is_null(r));
        if !typed_null {
            for &(k, hot_struct, sv) in &hot_cols {
                if !hot_struct.is_null(r) && !sv.is_null(r) {
                    let v = sv.value(r);
                    if !v.is_empty() {
                        labels.push((k.to_owned(), v.to_owned()));
                    }
                }
            }
        }
        if !residual_val.is_null(r) {
            let v = Variant::try_new(metadata.value(r), residual_val.value(r)).unwrap();
            if let Some(obj) = v.as_object() {
                for (k, val) in obj.iter() {
                    if k != COL_NAME
                        && let Some(s) = val.as_string()
                        && !s.is_empty()
                    {
                        labels.push((k.to_owned(), s.to_owned()));
                    }
                }
            }
        }
        labels.sort_by(|a, b| a.0.cmp(&b.0));

        let start = offsets[r] as usize;
        let end = offsets[r + 1] as usize;
        let samples = (start..end)
            .map(|i| Sample::new(ts_values[i], val_values[i]))
            .collect();

        out.push(DecodedChunk {
            name: names.value(r).to_owned(),
            series_id: sids.value(r),
            min_ts: min_ts_col.value(r),
            max_ts: max_ts_col.value(r),
            labels,
            samples,
        });
    }
}

static TEST_DIR_SEQ: AtomicU64 = AtomicU64::new(0);

/// Temporary test directory removed automatically on drop (including on panic).
struct TempTestDir(PathBuf);

impl TempTestDir {
    fn new() -> Self {
        let seq = TEST_DIR_SEQ.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "prometheus_vortex_test_{}_{seq}",
            std::process::id()
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }

    fn child(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for TempTestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn assert_no_temp_files(dir: &Path) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let name = entry.unwrap().file_name();
        let name = name.to_string_lossy();
        assert!(
            !name.starts_with(".prom-vortex.tmp."),
            "leftover temp file in {}: {name}",
            dir.display()
        );
    }
}

#[test]
fn default_session_works_when_constructed_outside_tokio() {
    let session = default_session();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    rt.block_on(async {
        let mut builder = ChunkBatchBuilder::new(SchemaConfig::default());
        builder
            .push_series("up", [("job", "api")], [Sample::new(1_000, 1.0)])
            .unwrap();
        let built = builder.finish().unwrap();

        let (bytes, meta) = write_vortex_bytes(&session, &built, CompressionPreset::Compact)
            .await
            .unwrap();
        assert_eq!(meta.size_bytes, bytes.len() as u64);

        let file = open_vortex_buffer(&session, bytes).unwrap();
        let batches = read_all_batches(&file, built.batch.schema().as_ref())
            .await
            .unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 1);
    });
}

#[tokio::test]
async fn stale_nan_bit_pattern_preserved_across_both_presets() {
    assert_eq!(CompressionPreset::default(), CompressionPreset::Compact);
    assert_eq!(CompressionPreset::Compact.as_str(), "compact");
    assert_eq!(CompressionPreset::Default.as_str(), "default");

    let session = default_session();
    // Write multiple distinct series (>= 2 rows and 2048 samples total) so Vortex bypasses
    // `ConstantStrategy` and exercises both `Compact` (Pco) and `Default` (ALP/BtrBlocks) codecs.
    const SERIES_COUNT: usize = 4;
    const SAMPLES_PER_SERIES: usize = 512;

    for preset in [CompressionPreset::Compact, CompressionPreset::Default] {
        let mut builder = ChunkBatchBuilder::new(SchemaConfig::default());
        let mut expected_series = Vec::with_capacity(SERIES_COUNT);

        for s in 0..SERIES_COUNT {
            let instance = format!("10.0.0.{}:8080", s + 1);
            let zone = format!("az-{s}");
            let mut samples = Vec::with_capacity(SAMPLES_PER_SERIES);
            for i in 0..SAMPLES_PER_SERIES {
                let ts = 1_700_000_000_000 + (i as i64) * 15_000;
                let val = match i {
                    10 | 128 | 511 => STALE_NAN,
                    64 => f64::NAN,
                    _ => ((s * 1000 + i) as f64) * 1.25,
                };
                samples.push(Sample::new(ts, val));
            }
            let labels = [
                ("job", "api"),
                ("instance", instance.as_str()),
                ("zone", zone.as_str()),
            ];
            let expected_sid = compute_series_id("up", labels);
            builder.push_series("up", labels, samples.clone()).unwrap();
            expected_series.push((
                expected_sid,
                vec![
                    ("instance".to_owned(), instance),
                    ("job".to_owned(), "api".to_owned()),
                    ("zone".to_owned(), zone),
                ],
                samples,
            ));
        }
        let built = builder.finish().unwrap();

        let (bytes, meta) = write_vortex_bytes(&session, &built, preset).await.unwrap();
        assert_eq!(meta.size_bytes, bytes.len() as u64);
        assert!(meta.size_bytes > 0);

        let file = open_vortex_buffer(&session, bytes).unwrap();
        let chunks = read_chunks(&file, built.batch.schema().as_ref()).await;
        assert_eq!(chunks.len(), SERIES_COUNT);

        for (s, (expected_sid, expected_labels, expected_samples)) in
            expected_series.iter().enumerate()
        {
            assert_eq!(chunks[s].name, "up");
            assert_eq!(chunks[s].series_id, *expected_sid);
            assert_eq!(
                chunks[s].min_ts,
                expected_samples.first().unwrap().timestamp_ms
            );
            assert_eq!(
                chunks[s].max_ts,
                expected_samples.last().unwrap().timestamp_ms
            );
            assert_eq!(&chunks[s].labels, expected_labels);
            let decoded = &chunks[s].samples;
            assert_eq!(decoded.len(), SAMPLES_PER_SERIES);

            for (idx, (got, want)) in decoded.iter().zip(expected_samples.iter()).enumerate() {
                assert_eq!(got.timestamp_ms, want.timestamp_ms);
                match idx {
                    10 | 128 | 511 => {
                        assert_eq!(
                            got.value.to_bits(),
                            STALE_NAN_BITS,
                            "preset={} series={s} lost STALE_NAN bits at index {idx}",
                            preset.as_str()
                        );
                        assert!(is_stale_nan(got.value));
                    }
                    64 => {
                        // Regular NaN must stay NaN without turning into STALE_NAN.
                        assert!(got.value.is_nan());
                        assert!(!is_stale_nan(got.value));
                    }
                    _ => assert_eq!(got.value.to_bits(), want.value.to_bits()),
                }
            }
        }
    }
}

#[tokio::test]
async fn round_trip_local_file_and_disjoint_merge() {
    let session = default_session();
    let cfg = SchemaConfig::default();
    let dir = TempTestDir::new();

    // Shard 1: http metric with rare labels `handler`, `code`, and `replica`.
    let mut b1 = ChunkBatchBuilder::new(cfg.clone());
    let labels1 = [
        ("namespace", "prod"),
        ("job", "gateway"),
        ("handler", "/api/v1/query"),
        ("code", "200"),
        ("replica", "prom-0"),
        ("empty_ignored", ""),
    ];
    let samples1 = [Sample::new(10_000, 100.0), Sample::new(25_000, 115.0)];
    b1.push_series("http_requests_total", labels1, samples1)
        .unwrap();
    let built1 = b1.finish().unwrap();

    let path = dir.child("shard1.vortex");
    let meta1 = write_vortex_file(&session, &path, &built1, CompressionPreset::Compact)
        .await
        .unwrap();
    assert_eq!(meta1.row_count, 1);
    assert_eq!(meta1.sample_count, 2);
    assert_eq!(
        meta1.size_bytes,
        tokio::fs::metadata(&path).await.unwrap().len()
    );
    assert_no_temp_files(dir.path());

    let file1 = open_vortex_file(&session, &path).await.unwrap();
    let decoded1 = read_chunks(&file1, built1.batch.schema().as_ref()).await;
    assert_eq!(decoded1.len(), 1);
    assert_eq!(decoded1[0].name, "http_requests_total");
    assert_eq!(
        decoded1[0].series_id,
        compute_series_id("http_requests_total", labels1)
    );
    assert_eq!(decoded1[0].min_ts, 10_000);
    assert_eq!(decoded1[0].max_ts, 25_000);
    assert_eq!(decoded1[0].samples, samples1);
    assert_eq!(
        decoded1[0].labels,
        vec![
            ("code".to_owned(), "200".to_owned()),
            ("handler".to_owned(), "/api/v1/query".to_owned()),
            ("job".to_owned(), "gateway".to_owned()),
            ("namespace".to_owned(), "prod".to_owned()),
            ("replica".to_owned(), "prom-0".to_owned()),
        ]
    );

    // Shard 2: completely disjoint metric and rare labels (`device`, `fstype`).
    let mut b2 = ChunkBatchBuilder::new(cfg);
    b2.push_series(
        "node_disk_io_seconds_total",
        [
            ("cluster", "eu-west"),
            ("device", "nvme0n1"),
            ("fstype", "ext4"),
        ],
        [Sample::new(10_000, 4.5), Sample::new(25_000, 6.0)],
    )
    .unwrap();
    let built2 = b2.finish().unwrap();

    let bytes1 = write_batch_bytes(&session, &built1.batch, CompressionPreset::Compact)
        .await
        .unwrap();
    let (bytes2, meta2) = write_vortex_bytes(&session, &built2, CompressionPreset::Compact)
        .await
        .unwrap();
    assert_eq!(meta2.size_bytes, bytes2.len() as u64);

    let (merged_bytes, merged_rows) = merge_disjoint(
        &session,
        &[
            (bytes1.clone(), built1.batch.schema()),
            (bytes2, built2.batch.schema()),
        ],
        CompressionPreset::Compact,
    )
    .await
    .unwrap();
    assert_eq!(merged_rows, 2);

    let merged_file = open_vortex_buffer(&session, merged_bytes).unwrap();
    let merged_chunks = read_chunks(&merged_file, built1.batch.schema().as_ref()).await;
    assert_eq!(merged_chunks.len(), 2);
    assert_eq!(merged_chunks[0], decoded1[0]);
    assert_eq!(merged_chunks[1].name, "node_disk_io_seconds_total");
    assert_eq!(
        merged_chunks[1].labels,
        vec![
            ("cluster".to_owned(), "eu-west".to_owned()),
            ("device".to_owned(), "nvme0n1".to_owned()),
            ("fstype".to_owned(), "ext4".to_owned()),
        ]
    );
    assert_eq!(
        merged_chunks[1].samples,
        vec![Sample::new(10_000, 4.5), Sample::new(25_000, 6.0)]
    );

    // Error paths: empty shard list and mismatched hot_labels schema.
    let err = merge_disjoint(&session, &[], CompressionPreset::Compact)
        .await
        .unwrap_err();
    assert!(matches!(err, Error::InvalidMerge(_)));

    let mut b_mismatch = ChunkBatchBuilder::new(SchemaConfig::new(["job"]).unwrap());
    b_mismatch
        .push_series("up", [("job", "api")], [Sample::new(10_000, 1.0)])
        .unwrap();
    let built_mismatch = b_mismatch.finish().unwrap();
    let (bytes_mismatch, _) =
        write_vortex_bytes(&session, &built_mismatch, CompressionPreset::Compact)
            .await
            .unwrap();
    let err = merge_disjoint(
        &session,
        &[
            (bytes1, built1.batch.schema()),
            (bytes_mismatch, built_mismatch.batch.schema()),
        ],
        CompressionPreset::Compact,
    )
    .await
    .unwrap_err();
    assert!(matches!(err, Error::InvalidMerge(_)));
}

#[tokio::test]
async fn empty_batch_and_empty_hot_labels_round_trip() {
    let session = default_session();

    for preset in [CompressionPreset::Compact, CompressionPreset::Default] {
        // 1. Empty 0-row batch: verify `read_all_batches` returns empty directly.
        let empty_built = ChunkBatchBuilder::new(SchemaConfig::default())
            .finish()
            .unwrap();
        let (empty_bytes, empty_meta) = write_vortex_bytes(&session, &empty_built, preset)
            .await
            .unwrap();
        assert_eq!(empty_meta.row_count, 0);
        assert_eq!(empty_meta.size_bytes, empty_bytes.len() as u64);
        let empty_file = open_vortex_buffer(&session, empty_bytes).unwrap();
        assert!(
            read_all_batches(&empty_file, empty_built.batch.schema().as_ref())
                .await
                .unwrap()
                .is_empty()
        );

        // 2. Empty `hot_labels` (unshredded Variant).
        let cfg = SchemaConfig::new(Vec::<String>::new()).unwrap();
        let mut b = ChunkBatchBuilder::new(cfg);
        let labels = [("job", "api"), ("region", "us-east")];
        b.push_series("up", labels, [Sample::new(1_000, 1.0)])
            .unwrap();
        let built = b.finish().unwrap();
        let (bytes, _) = write_vortex_bytes(&session, &built, preset).await.unwrap();
        let file = open_vortex_buffer(&session, bytes).unwrap();
        let decoded = read_chunks(&file, built.batch.schema().as_ref()).await;
        assert_eq!(decoded.len(), 1);
        assert_eq!(decoded[0].name, "up");
        assert_eq!(decoded[0].series_id, compute_series_id("up", labels));
        assert_eq!(decoded[0].min_ts, 1_000);
        assert_eq!(decoded[0].max_ts, 1_000);
        assert_eq!(decoded[0].samples, vec![Sample::new(1_000, 1.0)]);
        assert_eq!(
            decoded[0].labels,
            vec![
                ("job".to_owned(), "api".to_owned()),
                ("region".to_owned(), "us-east".to_owned()),
            ]
        );
    }
}

#[tokio::test]
async fn write_vortex_file_overwrite_and_error_cleanup() {
    let session = default_session();
    let dir = TempTestDir::new();

    let mut b1 = ChunkBatchBuilder::new(SchemaConfig::default());
    b1.push_series("up", [("job", "first")], [Sample::new(1_000, 1.0)])
        .unwrap();
    let built1 = b1.finish().unwrap();

    let mut b2 = ChunkBatchBuilder::new(SchemaConfig::default());
    b2.push_series("up", [("job", "second")], [Sample::new(2_000, 2.0)])
        .unwrap();
    let built2 = b2.finish().unwrap();

    // Atomic overwrite of an existing `.vortex` file.
    let target = dir.child("part.vortex");
    write_vortex_file(&session, &target, &built1, CompressionPreset::Default)
        .await
        .unwrap();
    let meta2 = write_vortex_file(&session, &target, &built2, CompressionPreset::Compact)
        .await
        .unwrap();
    assert_eq!(
        meta2.size_bytes,
        tokio::fs::metadata(&target).await.unwrap().len()
    );
    assert_no_temp_files(dir.path());

    let file = open_vortex_file(&session, &target).await.unwrap();
    let chunks = read_chunks(&file, built2.batch.schema().as_ref()).await;
    assert_eq!(chunks.len(), 1);
    assert_eq!(
        chunks[0].labels,
        vec![("job".to_owned(), "second".to_owned())]
    );
    assert_eq!(chunks[0].samples, vec![Sample::new(2_000, 2.0)]);

    // Rename failure (target path is an existing directory) removes the temp file.
    let dir_target = dir.child("existing_dir");
    tokio::fs::create_dir_all(&dir_target).await.unwrap();
    let err = write_vortex_file(&session, &dir_target, &built1, CompressionPreset::Compact)
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Io(_)));
    assert_no_temp_files(dir.path());

    // Invalid path without a filename fails with InvalidInput without creating parent directories.
    let missing_parent = dir.child("should_not_exist");
    let invalid_path = missing_parent.join("..");
    let err = write_vortex_file(&session, &invalid_path, &built1, CompressionPreset::Compact)
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Io(ref io) if io.kind() == std::io::ErrorKind::InvalidInput));
    assert!(!missing_parent.exists());

    // Missing parent directory fails with NotFound without creating it.
    let err = write_vortex_file(
        &session,
        missing_parent.join("part.vortex"),
        &built1,
        CompressionPreset::Compact,
    )
    .await
    .unwrap_err();
    assert!(matches!(err, Error::Io(ref io) if io.kind() == std::io::ErrorKind::NotFound));
    assert!(!missing_parent.exists());
}

#[cfg(unix)]
#[tokio::test]
async fn write_vortex_file_unreadable_dir_preserves_existing_file() {
    use std::os::unix::fs::PermissionsExt;

    struct RestoreMode(PathBuf);
    impl Drop for RestoreMode {
        fn drop(&mut self) {
            let _ = std::fs::set_permissions(&self.0, std::fs::Permissions::from_mode(0o700));
        }
    }

    let session = default_session();
    let dir = TempTestDir::new();
    let target = dir.child("part.vortex");

    let mut b1 = ChunkBatchBuilder::new(SchemaConfig::default());
    b1.push_series("up", [("job", "original")], [Sample::new(1_000, 1.0)])
        .unwrap();
    let built1 = b1.finish().unwrap();

    let mut b2 = ChunkBatchBuilder::new(SchemaConfig::default());
    b2.push_series("up", [("job", "replacement")], [Sample::new(2_000, 2.0)])
        .unwrap();
    let built2 = b2.finish().unwrap();

    write_vortex_file(&session, &target, &built1, CompressionPreset::Compact)
        .await
        .unwrap();

    let restore = RestoreMode(dir.path().to_path_buf());
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o300)).unwrap();

    // Skip only when running with privileges (e.g. root) where mode `0300` still permits opening.
    if std::fs::File::open(dir.path()).is_ok() {
        return;
    }

    let err = write_vortex_file(&session, &target, &built2, CompressionPreset::Compact)
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Io(ref io) if io.kind() == std::io::ErrorKind::PermissionDenied));

    drop(restore);
    assert_no_temp_files(dir.path());

    let file = open_vortex_file(&session, &target).await.unwrap();
    let chunks = read_chunks(&file, built1.batch.schema().as_ref()).await;
    assert_eq!(chunks.len(), 1);
    assert_eq!(
        chunks[0].labels,
        vec![("job".to_owned(), "original".to_owned())]
    );
    assert_eq!(chunks[0].samples, vec![Sample::new(1_000, 1.0)]);
}

#[test]
fn write_vortex_file_cancellation_does_not_leak_temp_files() {
    let session = default_session();
    let dir = TempTestDir::new();

    let mut b = ChunkBatchBuilder::new(SchemaConfig::default());
    b.push_series("up", [("job", "api")], [Sample::new(1_000, 1.0)])
        .unwrap();
    let built = b.finish().unwrap();

    // Cancel after 1..=8 polls across several iterations so cancellation hits every await point,
    // including while `create_temp_sibling`'s blocking open is still in flight.
    for max_polls in 1..=8 {
        for iter in 0..4 {
            let target = dir.child(&format!("cancel_{max_polls}_{iter}.vortex"));
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async {
                let mut fut = Box::pin(write_vortex_file(
                    &session,
                    &target,
                    &built,
                    CompressionPreset::Compact,
                ));
                let mut polls = 0usize;
                std::future::poll_fn(|cx| {
                    polls += 1;
                    match fut.as_mut().poll(cx) {
                        std::task::Poll::Ready(_) => std::task::Poll::Ready(()),
                        std::task::Poll::Pending if polls >= max_polls => {
                            std::task::Poll::Ready(())
                        }
                        std::task::Poll::Pending => std::task::Poll::Pending,
                    }
                })
                .await;
                drop(fut);
            });
            // Dropping the runtime waits for in-flight `spawn_blocking` tasks to finish and drop
            // their `(File, TempFileGuard)` results.
            drop(rt);
            assert_no_temp_files(dir.path());
        }
    }
}

#[tokio::test]
async fn schema_validation_and_reader_error_paths() {
    let session = default_session();

    // Invalid RecordBatch rejected by `write_batch_bytes`.
    let bad_schema = Arc::new(Schema::new(vec![Field::new(
        "only",
        DataType::UInt64,
        false,
    )]));
    let bad_batch = RecordBatch::new_empty(Arc::clone(&bad_schema));
    let err = write_batch_bytes(&session, &bad_batch, CompressionPreset::Compact)
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Schema(_)));

    // Empty / corrupt buffers and missing local files return `Error::Vortex` with source preserved.
    let err = open_vortex_buffer(&session, ByteBuffer::empty())
        .err()
        .expect("empty buffer must fail");
    assert!(matches!(err, Error::Vortex(_)));
    let err = open_vortex_buffer(&session, ByteBuffer::copy_from(b"not a vortex file"))
        .err()
        .expect("corrupt buffer must fail");
    assert!(matches!(err, Error::Vortex(_)));

    let dir = TempTestDir::new();
    let err = open_vortex_file(&session, dir.child("missing.vortex"))
        .await
        .err()
        .expect("missing file must fail");
    assert!(matches!(err, Error::Vortex(_)));
    assert!(err.source().is_some());

    // Write a valid file with hot_labels = ["cluster", "job"].
    let cfg_ab = SchemaConfig::new(["cluster", "job"]).unwrap();
    let mut builder = ChunkBatchBuilder::new(cfg_ab);
    builder
        .push_series(
            "up",
            [("cluster", "prod-eu"), ("job", "prometheus")],
            [Sample::new(1_000, 1.0)],
        )
        .unwrap();
    let built = builder.finish().unwrap();
    let (bytes, _) = write_vortex_bytes(&session, &built, CompressionPreset::Compact)
        .await
        .unwrap();
    let file = open_vortex_buffer(&session, bytes).unwrap();

    // 1. Reordered top-level columns (swap min_ts and max_ts) must be rejected instead of swapped.
    let mut swapped_fields: Vec<Arc<Field>> =
        built.batch.schema().fields().iter().cloned().collect();
    let min_idx = swapped_fields
        .iter()
        .position(|f| f.name() == COL_MIN_TS)
        .unwrap();
    let max_idx = swapped_fields
        .iter()
        .position(|f| f.name() == COL_MAX_TS)
        .unwrap();
    swapped_fields.swap(min_idx, max_idx);
    let swapped_schema = Schema::new_with_metadata(
        Fields::from(swapped_fields),
        built.batch.schema().metadata().clone(),
    );
    let err = read_all_batches(&file, &swapped_schema).await.unwrap_err();
    assert!(matches!(err, Error::Schema(_)));

    // 2. Reordered same-arity hot_labels (["job", "cluster"]) must be rejected.
    let reordered_hot = hot_variant_schema(&SchemaConfig::new(["job", "cluster"]).unwrap());
    let err = read_all_batches(&file, reordered_hot.as_ref())
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Schema(_)));

    // 3. Renamed same-arity hot_labels (["pod", "instance"]) must be rejected.
    let renamed_hot = hot_variant_schema(&SchemaConfig::new(["pod", "instance"]).unwrap());
    let err = read_all_batches(&file, renamed_hot.as_ref())
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Schema(_)));
}

#[tokio::test]
async fn merge_disjoint_edge_cases_and_schema_mismatches() {
    let session = default_session();
    let cfg = SchemaConfig::new(["job"]).unwrap();

    // All-empty shards merge to 0 rows.
    let empty1 = ChunkBatchBuilder::new(cfg.clone()).finish().unwrap();
    let empty2 = ChunkBatchBuilder::new(cfg.clone()).finish().unwrap();
    let (empty_bytes1, _) = write_vortex_bytes(&session, &empty1, CompressionPreset::Default)
        .await
        .unwrap();
    let (empty_bytes2, _) = write_vortex_bytes(&session, &empty2, CompressionPreset::Default)
        .await
        .unwrap();

    let (merged_empty, rows) = merge_disjoint(
        &session,
        &[
            (empty_bytes1.clone(), empty1.batch.schema()),
            (empty_bytes2, empty2.batch.schema()),
        ],
        CompressionPreset::Default,
    )
    .await
    .unwrap();
    assert_eq!(rows, 0);
    let merged_empty_file = open_vortex_buffer(&session, merged_empty).unwrap();
    assert!(
        read_all_batches(&merged_empty_file, empty1.batch.schema().as_ref())
            .await
            .unwrap()
            .is_empty()
    );

    // Mixed empty + multi-row shard under `CompressionPreset::Default`.
    let mut b_multi = ChunkBatchBuilder::new(cfg.clone());
    b_multi
        .push_series("a_metric", [("job", "api")], [Sample::new(1_000, 1.0)])
        .unwrap();
    b_multi
        .push_series("b_metric", [("job", "web")], [Sample::new(2_000, 2.0)])
        .unwrap();
    let built_multi = b_multi.finish().unwrap();
    let (multi_bytes, _) = write_vortex_bytes(&session, &built_multi, CompressionPreset::Default)
        .await
        .unwrap();

    let (merged_mixed, rows) = merge_disjoint(
        &session,
        &[
            (empty_bytes1, empty1.batch.schema()),
            (multi_bytes.clone(), built_multi.batch.schema()),
        ],
        CompressionPreset::Default,
    )
    .await
    .unwrap();
    assert_eq!(rows, 2);
    let mixed_file = open_vortex_buffer(&session, merged_mixed).unwrap();
    let chunks = read_chunks(&mixed_file, built_multi.batch.schema().as_ref()).await;
    assert_eq!(chunks.len(), 2);
    assert_eq!(chunks[0].name, "a_metric");
    assert_eq!(chunks[1].name, "b_metric");

    // Matching hot_labels but an extra extension column on shard 1 triggers a clear field mismatch.
    let mut ext_fields: Vec<Arc<Field>> = built_multi
        .batch
        .schema()
        .fields()
        .iter()
        .cloned()
        .collect();
    ext_fields.push(Arc::new(Field::new("tenant_id", DataType::Utf8View, true)));
    let ext_schema = Arc::new(Schema::new_with_metadata(
        Fields::from(ext_fields),
        built_multi.batch.schema().metadata().clone(),
    ));
    let err = merge_disjoint(
        &session,
        &[
            (multi_bytes.clone(), built_multi.batch.schema()),
            (multi_bytes.clone(), ext_schema),
        ],
        CompressionPreset::Compact,
    )
    .await
    .unwrap_err();
    assert!(matches!(err, Error::InvalidMerge(ref msg) if msg.contains("fields")));

    // Matching hot_labels and fields but differing metadata triggers a metadata mismatch.
    let mut diff_meta = built_multi.batch.schema().metadata().clone();
    diff_meta.insert("custom.key".to_owned(), "v2".to_owned());
    let diff_meta_schema = Arc::new(Schema::new_with_metadata(
        built_multi.batch.schema().fields().clone(),
        diff_meta,
    ));
    let err = merge_disjoint(
        &session,
        &[
            (multi_bytes.clone(), built_multi.batch.schema()),
            (multi_bytes.clone(), diff_meta_schema),
        ],
        CompressionPreset::Compact,
    )
    .await
    .unwrap_err();
    assert!(matches!(err, Error::InvalidMerge(ref msg) if msg.contains("metadata")));

    // Invalid schema passed to `merge_disjoint` returns `Error::Schema`.
    let bad_schema = Arc::new(Schema::new(vec![Field::new(
        "only",
        DataType::UInt64,
        false,
    )]));
    let err = merge_disjoint(
        &session,
        &[(multi_bytes, bad_schema)],
        CompressionPreset::Compact,
    )
    .await
    .unwrap_err();
    assert!(matches!(err, Error::Schema(_)));
}
