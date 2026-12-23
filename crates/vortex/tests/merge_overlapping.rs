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

//! Tests for K-way overlapping chunk merge and timestamp deduplication.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, TimestampMillisecondType, UInt64Type};
use arrow_array::{
    Array, ArrayRef, BinaryViewArray, ListArray, RecordBatch, StringViewArray, StructArray,
    UInt32Array, UInt64Array,
};
use arrow_buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field, Fields, Schema};
use parquet_variant::Variant;
use parquet_variant_compute::VariantArray;
use prometheus_schema::{
    COL_HISTOGRAM, COL_LABELS, COL_MAX_TS, COL_MIN_TS, COL_NAME, COL_SAMPLES, COL_SERIES_ID,
    ChunkBatchBuilder, STALE_NAN, STALE_NAN_BITS, Sample, SchemaConfig, hot_variant_schema,
    is_stale_nan, sample_struct_fields, validate_schema,
};
use prometheus_vortex::{
    ByteBuffer, CompressionPreset, Error, default_session, merge_overlapping_batches,
    merge_overlapping_buffers, merge_overlapping_files, merge_overlapping_files_to_bytes,
    open_vortex_buffer, open_vortex_file, read_all_batches, write_vortex_bytes, write_vortex_file,
};

static TEST_DIR_SEQ: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let id = TEST_DIR_SEQ.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "prom_vortex_merge_{tag}_{}_{id}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn path(&self) -> &std::path::Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[derive(Debug, PartialEq)]
struct DecodedRow {
    name: String,
    series_id: u64,
    min_ts: i64,
    max_ts: i64,
    labels: BTreeMap<String, String>,
    samples: Vec<(i64, u64)>,
}

fn decode_rows(batch: &RecordBatch) -> Vec<DecodedRow> {
    let hot_labels = validate_schema(batch.schema().as_ref()).unwrap();
    if let Some(hist) = batch.column_by_name(COL_HISTOGRAM) {
        assert_eq!(hist.data_type(), &DataType::Null);
        assert_eq!(hist.logical_null_count(), batch.num_rows());
    }
    let rows = batch.num_rows();
    if rows == 0 {
        return Vec::new();
    }

    let names = batch.column_by_name(COL_NAME).unwrap().as_string_view();
    let sids = batch
        .column_by_name(COL_SERIES_ID)
        .unwrap()
        .as_primitive::<UInt64Type>();
    let min_ts = batch
        .column_by_name(COL_MIN_TS)
        .unwrap()
        .as_primitive::<TimestampMillisecondType>();
    let max_ts = batch
        .column_by_name(COL_MAX_TS)
        .unwrap()
        .as_primitive::<TimestampMillisecondType>();
    let labels_col = batch.column_by_name(COL_LABELS).unwrap();
    let samples_list = batch.column_by_name(COL_SAMPLES).unwrap().as_list::<i32>();

    let va = VariantArray::try_new(labels_col.as_ref()).unwrap();
    let metadata = va.metadata_column().as_binary_view();
    let residual = va.value_column().as_binary_view();
    let typed_struct = va.typed_value_column().map(|t| t.as_struct());
    let hot_cols: Vec<(&str, &StructArray, &StringViewArray)> = match typed_struct {
        Some(typed) => hot_labels
            .iter()
            .map(|k| {
                let s = typed.column_by_name(k).unwrap().as_struct();
                let sv = s.column_by_name("typed_value").unwrap().as_string_view();
                (k.as_str(), s, sv)
            })
            .collect(),
        None => Vec::new(),
    };

    let inner = samples_list.values().as_struct();
    let ts_vals = inner
        .column(0)
        .as_primitive::<TimestampMillisecondType>()
        .values();
    let f_vals = inner.column(1).as_primitive::<Float64Type>().values();
    let offsets = samples_list.value_offsets();

    let mut out = Vec::with_capacity(rows);
    for r in 0..rows {
        let mut labels = BTreeMap::new();
        if typed_struct.is_some_and(|t| !t.is_null(r)) {
            for &(k, s, sv) in &hot_cols {
                if !s.is_null(r) && !sv.is_null(r) {
                    labels.insert(k.to_owned(), sv.value(r).to_owned());
                }
            }
        }
        if !residual.is_null(r) {
            let v = Variant::try_new(metadata.value(r), residual.value(r)).unwrap();
            if let Variant::Object(obj) = v {
                for (k, val) in obj.iter() {
                    labels.insert(k.to_owned(), val.as_string().unwrap().to_owned());
                }
            }
        }
        let start = offsets[r] as usize;
        let end = offsets[r + 1] as usize;
        let samples = (start..end)
            .map(|i| (ts_vals[i], f_vals[i].to_bits()))
            .collect();
        out.push(DecodedRow {
            name: names.value(r).to_owned(),
            series_id: sids.value(r),
            min_ts: min_ts.value(r),
            max_ts: max_ts.value(r),
            labels,
            samples,
        });
    }
    out
}

type SeriesInput<'a> = (&'a str, &'a [(&'a str, &'a str)], &'a [(i64, f64)]);

fn build_batch(cfg: &SchemaConfig, series: &[SeriesInput<'_>]) -> prometheus_schema::BuiltBatch {
    let mut b = ChunkBatchBuilder::new(cfg.clone());
    for &(name, labels, samples) in series {
        b.push_series(
            name,
            labels.iter().copied(),
            samples.iter().map(|&(t, v)| Sample::new(t, v)),
        )
        .unwrap();
    }
    b.finish().unwrap()
}

#[test]
fn merge_overlapping_batches_coalesces_dedups_and_preserves_stale_nan() {
    let cfg = SchemaConfig::default();

    // Part 0 (10s window 1): two metrics, one with rare residual labels.
    let p0 = build_batch(
        &cfg,
        &[
            (
                "http_requests_total",
                &[
                    ("job", "api"),
                    ("namespace", "prod"),
                    ("handler", "/v1/query"),
                ],
                &[(1_000, 10.0), (2_000, 20.0)],
            ),
            (
                "up",
                &[("job", "api"), ("instance", "a:9090")],
                &[(1_000, 1.0)],
            ),
        ],
    );

    // Part 1 (10s window 2): overlaps t=2000 (later input must win!) and adds STALE_NAN + new series.
    let p1 = build_batch(
        &cfg,
        &[
            (
                "http_requests_total",
                &[
                    ("job", "api"),
                    ("namespace", "prod"),
                    ("handler", "/v1/query"),
                ],
                &[(2_000, 25.0), (3_000, STALE_NAN)],
            ),
            (
                "up",
                &[("job", "api"), ("instance", "b:9090")],
                &[(1_500, 0.0), (2_500, 1.0)],
            ),
        ],
    );

    // Part 2 (late arrival with smaller min_ts=500 plus 3-way t=2000 overlap where p2 must win,
    // exercising `matching_chunks.sort_unstable()` rather than heap-pop order).
    let p2 = build_batch(
        &cfg,
        &[
            (
                "http_requests_total",
                &[
                    ("job", "api"),
                    ("namespace", "prod"),
                    ("handler", "/v1/query"),
                ],
                &[(500, 5.0), (2_000, 30.0)],
            ),
            (
                "up",
                &[("job", "api"), ("instance", "a:9090")],
                &[(1_000, 0.0), (4_000, STALE_NAN)],
            ),
        ],
    );

    let merged = merge_overlapping_batches(&[p0.batch, p1.batch, p2.batch], None).unwrap();

    // Compare against building the exact combined dataset through ChunkBatchBuilder.
    let expected = build_batch(
        &cfg,
        &[
            (
                "http_requests_total",
                &[
                    ("job", "api"),
                    ("namespace", "prod"),
                    ("handler", "/v1/query"),
                ],
                &[(500, 5.0), (1_000, 10.0), (2_000, 30.0), (3_000, STALE_NAN)],
            ),
            (
                "up",
                &[("job", "api"), ("instance", "a:9090")],
                &[(1_000, 0.0), (4_000, STALE_NAN)],
            ),
            (
                "up",
                &[("job", "api"), ("instance", "b:9090")],
                &[(1_500, 0.0), (2_500, 1.0)],
            ),
        ],
    );

    assert_eq!(decode_rows(&merged.batch), decode_rows(&expected.batch));
    assert_eq!(merged.meta, expected.meta);

    // Verify STALE_NAN bits survived intact.
    let rows = decode_rows(&merged.batch);
    assert_eq!(rows[0].samples[3].1, STALE_NAN_BITS);
    assert!(is_stale_nan(f64::from_bits(rows[1].samples[1].1)));
}

#[test]
fn merge_overlapping_batches_splits_chunks_and_handles_unshredded_schema() {
    let cfg = SchemaConfig::new(Vec::<String>::new()).unwrap();
    let p0 = build_batch(
        &cfg,
        &[("cpu_seconds", &[("host", "n1")], &[(100, 1.0), (200, 2.0)])],
    );
    let p1 = build_batch(
        &cfg,
        &[(
            "cpu_seconds",
            &[("host", "n1")],
            &[(300, 3.0), (400, 4.0), (500, 5.0)],
        )],
    );

    let merged = merge_overlapping_batches(&[p0.batch.clone(), p1.batch.clone()], Some(2)).unwrap();
    let expected_cfg = SchemaConfig::new(Vec::<String>::new())
        .unwrap()
        .with_max_samples_per_chunk(Some(2))
        .unwrap();
    let expected = build_batch(
        &expected_cfg,
        &[(
            "cpu_seconds",
            &[("host", "n1")],
            &[(100, 1.0), (200, 2.0), (300, 3.0), (400, 4.0), (500, 5.0)],
        )],
    );
    assert_eq!(decode_rows(&merged.batch), decode_rows(&expected.batch));
    assert_eq!(merged.meta, expected.meta);
    assert_eq!(merged.meta.metric_names, vec!["cpu_seconds"]);
    assert!(merged.meta.hot_label_bounds.is_empty());

    // Boundary capacities: Some(1), total == cap (5), cap > total (10), and post-dedup exact multiple.
    let one = merge_overlapping_batches(&[p0.batch.clone(), p1.batch.clone()], Some(1)).unwrap();
    assert_eq!(one.meta.row_count, 5);
    assert_eq!(one.meta.sample_count, 5);

    let exact = merge_overlapping_batches(&[p0.batch.clone(), p1.batch.clone()], Some(5)).unwrap();
    assert_eq!(exact.meta.row_count, 1);

    let larger = merge_overlapping_batches(&[p0.batch, p1.batch], Some(10)).unwrap();
    assert_eq!(larger.meta.row_count, 1);

    // 6 raw samples with 2 duplicates = 4 unique -> Some(2) produces 2 rows (total == 2 * cap).
    let d0 = build_batch(
        &cfg,
        &[(
            "cpu_seconds",
            &[("host", "n1")],
            &[(100, 1.0), (200, 2.0), (300, 3.0)],
        )],
    );
    let d1 = build_batch(
        &cfg,
        &[(
            "cpu_seconds",
            &[("host", "n1")],
            &[(200, 20.0), (300, 30.0), (400, 4.0)],
        )],
    );
    let dedup_split = merge_overlapping_batches(&[d0.batch, d1.batch], Some(2)).unwrap();
    assert_eq!(dedup_split.meta.row_count, 2);
    assert_eq!(dedup_split.meta.sample_count, 4);
    let dedup_rows = decode_rows(&dedup_split.batch);
    assert_eq!(
        dedup_rows[0].samples,
        vec![(100, 1.0f64.to_bits()), (200, 20.0f64.to_bits())]
    );
    assert_eq!(
        dedup_rows[1].samples,
        vec![(300, 30.0f64.to_bits()), (400, 4.0f64.to_bits())]
    );
}

#[test]
fn merge_overlapping_batches_handles_empty_and_rejects_invalid_inputs() {
    let cfg = SchemaConfig::default();
    let schema = hot_variant_schema(&cfg);
    let empty = RecordBatch::new_empty(schema.clone());

    let merged_empty = merge_overlapping_batches(&[empty.clone(), empty.clone()], None).unwrap();
    let expected_empty = ChunkBatchBuilder::new(cfg.clone()).finish().unwrap();
    assert_eq!(merged_empty.batch.num_rows(), 0);
    assert_eq!(merged_empty.meta, expected_empty.meta);

    // Mixed empty and non-empty batches shift `BatchView` indices cleanly.
    let single = build_batch(&cfg, &[("up", &[("job", "api")], &[(1_000, 1.0)])]);
    for pair in [
        [empty.clone(), single.batch.clone()],
        [single.batch.clone(), empty.clone()],
    ] {
        let merged = merge_overlapping_batches(&pair, None).unwrap();
        assert_eq!(decode_rows(&merged.batch), decode_rows(&single.batch));
        assert_eq!(merged.meta, single.meta);
    }

    // Empty input slice rejected.
    assert_invalid_merge(merge_overlapping_batches(&[], None), "at least one batch");

    // Zero chunk cap rejected.
    assert_invalid_merge(
        merge_overlapping_batches(std::slice::from_ref(&empty), Some(0)),
        "max_samples_per_chunk",
    );

    // Mismatched hot labels rejected.
    let other_cfg = SchemaConfig::new(["job"]).unwrap();
    let other_empty = RecordBatch::new_empty(hot_variant_schema(&other_cfg));
    assert_invalid_merge(
        merge_overlapping_batches(&[empty, other_empty], None),
        "hot labels",
    );

    // Unsorted batch rejected.
    let p_a = build_batch(&cfg, &[("b_metric", &[("job", "x")], &[(1_000, 1.0)])]);
    let p_b = build_batch(&cfg, &[("a_metric", &[("job", "x")], &[(1_000, 2.0)])]);
    let unsorted = arrow_select::concat::concat_batches(&schema, &[p_a.batch, p_b.batch]).unwrap();
    assert_invalid_merge(
        merge_overlapping_batches(&[unsorted], None),
        "canonical sort order",
    );
}

#[tokio::test]
async fn merge_overlapping_buffers_and_files_round_trip_both_presets() {
    let session = default_session();
    let cfg = SchemaConfig::default();
    let schema: Schema = (*hot_variant_schema(&cfg)).clone();
    let dir = TempDir::new("files");

    let parts = [
        build_batch(
            &cfg,
            &[
                (
                    "node_cpu_seconds_total",
                    &[("job", "node"), ("instance", "n1"), ("mode", "idle")],
                    &[(10_000, 100.0), (20_000, 110.0)],
                ),
                (
                    "up",
                    &[("job", "node"), ("instance", "n1")],
                    &[(10_000, 1.0)],
                ),
            ],
        ),
        build_batch(
            &cfg,
            &[
                (
                    "node_cpu_seconds_total",
                    &[("job", "node"), ("instance", "n1"), ("mode", "idle")],
                    &[(20_000, 111.0), (30_000, 120.0)],
                ),
                (
                    "up",
                    &[("job", "node"), ("instance", "n1")],
                    &[(20_000, STALE_NAN)],
                ),
            ],
        ),
        build_batch(
            &cfg,
            &[(
                "node_cpu_seconds_total",
                &[("job", "node"), ("instance", "n2"), ("mode", "user")],
                &[(15_000, 4.5), (25_000, 9.0)],
            )],
        ),
    ];

    for preset in [CompressionPreset::Compact, CompressionPreset::Default] {
        let mut buffers = Vec::new();
        let mut file_paths = Vec::new();
        for (i, part) in parts.iter().enumerate() {
            let (buf, _) = write_vortex_bytes(&session, part, preset).await.unwrap();
            buffers.push((buf, part.batch.schema()));

            let path = dir
                .path()
                .join(format!("part_{}_{i}.vortex", preset.as_str()));
            write_vortex_file(&session, &path, part, preset)
                .await
                .unwrap();
            file_paths.push(path);
        }

        let expected = build_batch(
            &cfg,
            &[
                (
                    "node_cpu_seconds_total",
                    &[("job", "node"), ("instance", "n1"), ("mode", "idle")],
                    &[(10_000, 100.0), (20_000, 111.0), (30_000, 120.0)],
                ),
                (
                    "node_cpu_seconds_total",
                    &[("job", "node"), ("instance", "n2"), ("mode", "user")],
                    &[(15_000, 4.5), (25_000, 9.0)],
                ),
                (
                    "up",
                    &[("job", "node"), ("instance", "n1")],
                    &[(10_000, 1.0), (20_000, STALE_NAN)],
                ),
            ],
        );

        let (merged_buf, buf_meta) = merge_overlapping_buffers(&session, &buffers, None, preset)
            .await
            .unwrap();
        let mut expected_buf_meta = expected.meta.clone();
        expected_buf_meta.size_bytes = merged_buf.len() as u64;
        assert_eq!(buf_meta, expected_buf_meta);

        let (bytes_from_files, bytes_meta) =
            merge_overlapping_files_to_bytes(&session, &file_paths, &schema, None, preset)
                .await
                .unwrap();
        assert_eq!(bytes_meta, buf_meta);

        let out_path = dir.path().join(format!("l0_{}.vortex", preset.as_str()));
        let file_meta =
            merge_overlapping_files(&session, &file_paths, &schema, &out_path, None, preset)
                .await
                .unwrap();
        let disk_len = std::fs::metadata(&out_path).unwrap().len();
        let mut expected_file_meta = expected.meta;
        expected_file_meta.size_bytes = disk_len;
        assert_eq!(file_meta, expected_file_meta);
        assert!(file_meta.size_bytes > 0);
        for entry in std::fs::read_dir(dir.path()).unwrap() {
            let name = entry.unwrap().file_name();
            assert!(
                !name.to_string_lossy().starts_with(".prom-vortex.tmp."),
                "leftover temp file: {name:?}"
            );
        }

        let f_buf = open_vortex_buffer(&session, merged_buf).unwrap();
        let f_bytes = open_vortex_buffer(&session, bytes_from_files).unwrap();
        let f_disk = open_vortex_file(&session, &out_path).await.unwrap();

        let rows_buf: Vec<_> = read_all_batches(&f_buf, &schema)
            .await
            .unwrap()
            .iter()
            .flat_map(decode_rows)
            .collect();
        let rows_bytes: Vec<_> = read_all_batches(&f_bytes, &schema)
            .await
            .unwrap()
            .iter()
            .flat_map(decode_rows)
            .collect();
        let rows_disk: Vec<_> = read_all_batches(&f_disk, &schema)
            .await
            .unwrap()
            .iter()
            .flat_map(decode_rows)
            .collect();

        assert_eq!(rows_buf, decode_rows(&expected.batch));
        assert_eq!(rows_buf, rows_bytes);
        assert_eq!(rows_buf, rows_disk);
        // STALE_NAN bit pattern preserved across Vortex round-trip.
        assert_eq!(rows_buf[2].samples[1], (20_000, STALE_NAN_BITS));
    }
}

fn assert_invalid_merge<T: std::fmt::Debug>(res: prometheus_vortex::Result<T>, needle: &str) {
    match res {
        Err(Error::InvalidMerge(msg)) => assert!(
            msg.contains(needle),
            "expected InvalidMerge containing {needle:?}, got {msg:?}"
        ),
        other => panic!("expected Err(Error::InvalidMerge(_)), got {other:?}"),
    }
}

#[tokio::test]
async fn merge_overlapping_async_edge_cases_and_multi_batch_files() {
    use vortex::arrow::ArrowSessionExt;
    use vortex::buffer::ByteBufferMut;
    use vortex::file::{WriteOptionsSessionExt, WriteStrategyBuilder};

    let session = default_session();
    let cfg = SchemaConfig::default();
    let schema_ref = hot_variant_schema(&cfg);
    let schema = (*schema_ref).clone();
    let dir = TempDir::new("async_edges");

    // Empty input slices.
    assert_invalid_merge(
        merge_overlapping_buffers(&session, &[], None, CompressionPreset::Compact).await,
        "at least one buffer",
    );
    let empty_paths: [&std::path::Path; 0] = [];
    assert_invalid_merge(
        merge_overlapping_files_to_bytes(
            &session,
            &empty_paths,
            &schema,
            None,
            CompressionPreset::Compact,
        )
        .await,
        "at least one input file",
    );
    assert_invalid_merge(
        merge_overlapping_files(
            &session,
            &empty_paths,
            &schema,
            dir.path().join("unused.vortex"),
            None,
            CompressionPreset::Compact,
        )
        .await,
        "at least one input file",
    );

    // Pre-decode validation: `Some(0)` fails before opening corrupt buffers or missing files.
    let corrupt = ByteBuffer::copy_from(b"not a vortex file");
    assert_invalid_merge(
        merge_overlapping_buffers(
            &session,
            &[(corrupt.clone(), Arc::clone(&schema_ref))],
            Some(0),
            CompressionPreset::Compact,
        )
        .await,
        "max_samples_per_chunk",
    );
    let missing_path = dir.path().join("missing.vortex");
    assert_invalid_merge(
        merge_overlapping_files_to_bytes(
            &session,
            std::slice::from_ref(&missing_path),
            &schema,
            Some(0),
            CompressionPreset::Compact,
        )
        .await,
        "max_samples_per_chunk",
    );

    // Mismatched schemas across buffers fail with `Error::InvalidMerge` before decoding.
    let other_schema = hot_variant_schema(&SchemaConfig::new(["job"]).unwrap());
    assert_invalid_merge(
        merge_overlapping_buffers(
            &session,
            &[
                (corrupt.clone(), Arc::clone(&schema_ref)),
                (corrupt.clone(), other_schema),
            ],
            None,
            CompressionPreset::Compact,
        )
        .await,
        "buffer 1 hot labels",
    );

    // Unsupported extra column rejected before decoding in both buffer and file wrappers.
    let mut ext_fields: Vec<Arc<Field>> = schema_ref.fields().iter().cloned().collect();
    ext_fields.push(Arc::new(Field::new("tenant_id", DataType::Utf8View, false)));
    let ext_schema = Arc::new(Schema::new_with_metadata(
        Fields::from(ext_fields),
        schema_ref.metadata().clone(),
    ));
    assert_invalid_merge(
        merge_overlapping_buffers(
            &session,
            &[(corrupt.clone(), Arc::clone(&ext_schema))],
            None,
            CompressionPreset::Compact,
        )
        .await,
        "tenant_id",
    );
    assert_invalid_merge(
        merge_overlapping_files_to_bytes(
            &session,
            std::slice::from_ref(&missing_path),
            ext_schema.as_ref(),
            None,
            CompressionPreset::Compact,
        )
        .await,
        "tenant_id",
    );

    // Invalid schema, corrupt buffer, and missing file errors.
    let bad_schema = Schema::new(vec![Field::new("only", DataType::UInt64, false)]);
    assert!(matches!(
        merge_overlapping_files_to_bytes(
            &session,
            std::slice::from_ref(&missing_path),
            &bad_schema,
            None,
            CompressionPreset::Compact,
        )
        .await,
        Err(Error::Schema(_))
    ));
    assert!(matches!(
        merge_overlapping_buffers(
            &session,
            &[(corrupt, Arc::clone(&schema_ref))],
            None,
            CompressionPreset::Compact,
        )
        .await,
        Err(Error::Vortex(_))
    ));
    assert!(matches!(
        merge_overlapping_files_to_bytes(
            &session,
            std::slice::from_ref(&missing_path),
            &schema,
            None,
            CompressionPreset::Compact,
        )
        .await,
        Err(Error::Vortex(_))
    ));

    // All-empty and mixed empty/non-empty `.vortex` buffers and files, plus `Some(cap)`.
    let empty_built = ChunkBatchBuilder::new(cfg.clone()).finish().unwrap();
    let (empty_buf, _) = write_vortex_bytes(&session, &empty_built, CompressionPreset::Compact)
        .await
        .unwrap();
    let empty_file = dir.path().join("empty.vortex");
    write_vortex_file(
        &session,
        &empty_file,
        &empty_built,
        CompressionPreset::Compact,
    )
    .await
    .unwrap();

    let (merged_empty_buf, merged_empty_meta) = merge_overlapping_buffers(
        &session,
        &[
            (empty_buf.clone(), Arc::clone(&schema_ref)),
            (empty_buf.clone(), Arc::clone(&schema_ref)),
        ],
        None,
        CompressionPreset::Compact,
    )
    .await
    .unwrap();
    assert_eq!(merged_empty_meta.row_count, 0);
    assert_eq!(merged_empty_meta.size_bytes, merged_empty_buf.len() as u64);

    let non_empty = build_batch(
        &cfg,
        &[(
            "up",
            &[("job", "api")],
            &[(1_000, 1.0), (2_000, 2.0), (3_000, 3.0)],
        )],
    );
    let (non_empty_buf, _) = write_vortex_bytes(&session, &non_empty, CompressionPreset::Compact)
        .await
        .unwrap();
    let non_empty_file = dir.path().join("non_empty.vortex");
    write_vortex_file(
        &session,
        &non_empty_file,
        &non_empty,
        CompressionPreset::Compact,
    )
    .await
    .unwrap();

    let (mixed_buf, mixed_meta) = merge_overlapping_buffers(
        &session,
        &[
            (empty_buf.clone(), Arc::clone(&schema_ref)),
            (non_empty_buf, Arc::clone(&schema_ref)),
            (empty_buf, Arc::clone(&schema_ref)),
        ],
        Some(2),
        CompressionPreset::Compact,
    )
    .await
    .unwrap();
    assert_eq!(mixed_meta.row_count, 2);
    assert_eq!(mixed_meta.sample_count, 3);
    assert_eq!(mixed_meta.size_bytes, mixed_buf.len() as u64);

    let (_, mixed_file_meta) = merge_overlapping_files_to_bytes(
        &session,
        &[&empty_file, &non_empty_file, &empty_file],
        &schema,
        Some(2),
        CompressionPreset::Compact,
    )
    .await
    .unwrap();
    assert_eq!(mixed_file_meta, mixed_meta);

    // Non-alphabetical `hot_labels` round-trip (exercises Vortex sorted typed_value export).
    let unsorted_hot_cfg = SchemaConfig::new(["pod", "job"]).unwrap();
    let u0 = build_batch(
        &unsorted_hot_cfg,
        &[("up", &[("pod", "p-b"), ("job", "j-a")], &[(1_000, 1.0)])],
    );
    let u1 = build_batch(
        &unsorted_hot_cfg,
        &[("up", &[("pod", "p-a"), ("job", "j-z")], &[(1_000, 2.0)])],
    );
    let (ub0, _) = write_vortex_bytes(&session, &u0, CompressionPreset::Compact)
        .await
        .unwrap();
    let (ub1, _) = write_vortex_bytes(&session, &u1, CompressionPreset::Compact)
        .await
        .unwrap();
    let u_schema = u0.batch.schema();
    let (u_merged, _) = merge_overlapping_buffers(
        &session,
        &[(ub0, Arc::clone(&u_schema)), (ub1, Arc::clone(&u_schema))],
        None,
        CompressionPreset::Compact,
    )
    .await
    .unwrap();
    let u_file = open_vortex_buffer(&session, u_merged).unwrap();
    let u_rows: Vec<_> = read_all_batches(&u_file, u_schema.as_ref())
        .await
        .unwrap()
        .iter()
        .flat_map(decode_rows)
        .collect();
    assert_eq!(u_rows.len(), 2);
    assert_eq!(u_rows[0].labels.get("pod").map(String::as_str), Some("p-a"));
    assert_eq!(u_rows[1].labels.get("pod").map(String::as_str), Some("p-b"));

    // Multi-batch Vortex buffer/file (16,384 rows split across two 8,192-row blocks).
    const TOTAL_ROWS: usize = 16_384;
    let seed = build_batch(
        &cfg,
        &[
            ("metric_a", &[("job", "x")], &[(1_000, 1.0)]),
            ("metric_a", &[("job", "x")], &[(2_000, 2.0)]),
            ("metric_b", &[("job", "x")], &[(1_000, 3.0)]),
        ],
    );
    let write_multi = |indices: UInt32Array| {
        let session = session.clone();
        let seed_batch = seed.batch.clone();
        let schema_ref = Arc::clone(&schema_ref);
        async move {
            let big = arrow_select::take::take_record_batch(&seed_batch, &indices).unwrap();
            let vx = session
                .arrow()
                .from_arrow_record_batch(big, schema_ref.as_ref())
                .unwrap();
            let strat = WriteStrategyBuilder::from_session(&session)
                .with_row_block_size(8_192)
                .with_data_block_target_bytes(None)
                .build();
            let mut buf = ByteBufferMut::empty();
            session
                .write_options()
                .with_strategy(strat)
                .write(&mut buf, vx.to_array_stream())
                .await
                .unwrap();
            let frozen = buf.freeze();
            let file = open_vortex_buffer(&session, frozen.clone()).unwrap();
            assert!(
                read_all_batches(&file, schema_ref.as_ref())
                    .await
                    .unwrap()
                    .len()
                    > 1
            );
            frozen
        }
    };

    // Sorted multi-batch: first half metric_a(t=1000), boundary crosses into metric_a(t=2000),
    // then metric_b(t=1000).
    let sorted_idx = UInt32Array::from_iter_values((0..TOTAL_ROWS).map(|i| {
        if i < 8_192 {
            0
        } else if i == 8_192 {
            1
        } else {
            2
        }
    }));
    let sorted_multi = write_multi(sorted_idx).await;
    let (sorted_out, sorted_meta) = merge_overlapping_buffers(
        &session,
        &[(sorted_multi, Arc::clone(&schema_ref))],
        None,
        CompressionPreset::Default,
    )
    .await
    .unwrap();
    assert_eq!(sorted_meta.row_count, 2);
    assert_eq!(sorted_meta.sample_count, 3);
    assert_eq!(sorted_meta.size_bytes, sorted_out.len() as u64);

    // Unsorted strictly across the 8,192-row block boundary (each chunk is internally sorted).
    let unsorted_idx =
        UInt32Array::from_iter_values((0..TOTAL_ROWS).map(|i| if i < 8_192 { 2 } else { 0 }));
    let unsorted_multi = write_multi(unsorted_idx).await;
    assert_invalid_merge(
        merge_overlapping_buffers(
            &session,
            &[(unsorted_multi.clone(), Arc::clone(&schema_ref))],
            None,
            CompressionPreset::Default,
        )
        .await,
        "buffer 0 is not in canonical sort order across chunk boundary",
    );
    let unsorted_path = dir.path().join("unsorted_multi.vortex");
    std::fs::write(&unsorted_path, unsorted_multi.as_slice()).unwrap();
    assert_invalid_merge(
        merge_overlapping_files_to_bytes(
            &session,
            std::slice::from_ref(&unsorted_path),
            &schema,
            None,
            CompressionPreset::Default,
        )
        .await,
        "file 0 is not in canonical sort order across chunk boundary",
    );
}

#[test]
fn merge_overlapping_batches_single_batch_multi_chunk_and_precedence() {
    let split_cfg = SchemaConfig::default()
        .with_max_samples_per_chunk(Some(2))
        .unwrap();
    let pre_split = build_batch(
        &split_cfg,
        &[(
            "up",
            &[("job", "api")],
            &[(100, 1.0), (200, 2.0), (300, 3.0), (400, 4.0), (500, 5.0)],
        )],
    );
    assert_eq!(pre_split.batch.num_rows(), 3);
    let coalesced = merge_overlapping_batches(&[pre_split.batch], None).unwrap();
    let rows = decode_rows(&coalesced.batch);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].samples.len(), 5);
    assert_eq!(rows[0].min_ts, 100);
    assert_eq!(rows[0].max_ts, 500);

    // Overlapping same-series rows with equal `min_ts` inside one batch: later row wins.
    let cfg = SchemaConfig::default();
    let schema = hot_variant_schema(&cfg);
    let r0 = build_batch(
        &cfg,
        &[("up", &[("job", "api")], &[(1_000, 1.0), (2_000, 2.0)])],
    );
    let r1 = build_batch(
        &cfg,
        &[("up", &[("job", "api")], &[(1_000, 10.0), (3_000, 3.0)])],
    );
    let combined = arrow_select::concat::concat_batches(&schema, &[r0.batch, r1.batch]).unwrap();
    let merged = merge_overlapping_batches(&[combined], None).unwrap();
    let rows = decode_rows(&merged.batch);
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].samples,
        vec![
            (1_000, 10.0f64.to_bits()),
            (2_000, 2.0f64.to_bits()),
            (3_000, 3.0f64.to_bits()),
        ]
    );

    // Decreasing `min_ts` for the same series inside one batch is rejected.
    let hi = build_batch(&cfg, &[("up", &[("job", "api")], &[(2_000, 2.0)])]);
    let lo = build_batch(&cfg, &[("up", &[("job", "api")], &[(1_000, 1.0)])]);
    let unsorted = arrow_select::concat::concat_batches(&schema, &[hi.batch, lo.batch]).unwrap();
    assert_invalid_merge(
        merge_overlapping_batches(&[unsorted], None),
        "canonical sort order",
    );
}

fn replace_column(batch: &RecordBatch, name: &str, new_col: ArrayRef) -> RecordBatch {
    let idx = batch.schema().index_of(name).unwrap();
    let mut cols: Vec<ArrayRef> = batch.columns().to_vec();
    cols[idx] = new_col;
    RecordBatch::try_new(batch.schema(), cols).unwrap()
}

fn replace_hot_typed_value(
    batch: &RecordBatch,
    hot_key: &str,
    values: &[Option<&str>],
) -> RecordBatch {
    let labels = batch.column_by_name(COL_LABELS).unwrap().as_struct();
    let batch_schema = batch.schema();
    let DataType::Struct(label_fields) = batch_schema
        .field_with_name(COL_LABELS)
        .unwrap()
        .data_type()
    else {
        panic!("labels must be struct");
    };
    let typed_idx = label_fields.find("typed_value").unwrap().0;
    let typed = labels.column(typed_idx).as_struct();
    let DataType::Struct(typed_fields) = label_fields[typed_idx].data_type() else {
        panic!("typed_value must be struct");
    };
    let hot_idx = typed_fields.find(hot_key).unwrap().0;
    let hot = typed.column(hot_idx).as_struct();
    let DataType::Struct(hot_fields) = typed_fields[hot_idx].data_type() else {
        panic!("hot struct");
    };
    let tv_idx = hot_fields.find("typed_value").unwrap().0;
    let mut hot_cols: Vec<ArrayRef> = hot.columns().to_vec();
    hot_cols[tv_idx] = Arc::new(StringViewArray::from(values.to_vec()));
    let mut typed_cols: Vec<ArrayRef> = typed.columns().to_vec();
    typed_cols[hot_idx] =
        Arc::new(StructArray::try_new(hot_fields.clone(), hot_cols, None).unwrap());
    let mut label_cols: Vec<ArrayRef> = labels.columns().to_vec();
    label_cols[typed_idx] =
        Arc::new(StructArray::try_new(typed_fields.clone(), typed_cols, None).unwrap());
    let new_labels = StructArray::try_new(label_fields.clone(), label_cols, None).unwrap();
    replace_column(batch, COL_LABELS, Arc::new(new_labels))
}

#[test]
fn merge_overlapping_batches_sort_key_branches_and_empty_hot_string() {
    let cfg = SchemaConfig::new(["pod", "job"]).unwrap();
    let p0 = build_batch(
        &cfg,
        &[
            ("a_metric", &[("pod", "p-1"), ("job", "z")], &[(1_000, 1.0)]),
            ("b_metric", &[("job", "a")], &[(1_000, 2.0)]),
            (
                "b_metric",
                &[("pod", "p-1"), ("job", "b"), ("handler", "/alpha")],
                &[(1_000, 3.0)],
            ),
        ],
    );
    let p1 = build_batch(
        &cfg,
        &[
            ("b_metric", &[("pod", "p-2"), ("job", "a")], &[(1_000, 4.0)]),
            (
                "b_metric",
                &[("pod", "p-1"), ("job", "b"), ("handler", "/beta")],
                &[(1_000, 5.0)],
            ),
        ],
    );
    let merged = merge_overlapping_batches(&[p0.batch, p1.batch], None).unwrap();
    let expected = build_batch(
        &cfg,
        &[
            ("a_metric", &[("pod", "p-1"), ("job", "z")], &[(1_000, 1.0)]),
            ("b_metric", &[("job", "a")], &[(1_000, 2.0)]),
            (
                "b_metric",
                &[("pod", "p-1"), ("job", "b"), ("handler", "/alpha")],
                &[(1_000, 3.0)],
            ),
            (
                "b_metric",
                &[("pod", "p-1"), ("job", "b"), ("handler", "/beta")],
                &[(1_000, 5.0)],
            ),
            ("b_metric", &[("pod", "p-2"), ("job", "a")], &[(1_000, 4.0)]),
        ],
    );
    assert_eq!(decode_rows(&merged.batch), decode_rows(&expected.batch));
    assert_eq!(merged.meta, expected.meta);
    assert_eq!(merged.meta.hot_label_bounds["job"].min, "a");
    assert_eq!(merged.meta.hot_label_bounds["job"].max, "z");
    assert_eq!(merged.meta.hot_label_bounds["pod"].min, "p-1");
    assert_eq!(merged.meta.hot_label_bounds["pod"].max, "p-2");

    // Unsorted hot label (`pod="p-2"` before `pod="p-1"`) and unsorted `series_id` are rejected.
    let schema = hot_variant_schema(&cfg);
    let hi_pod = build_batch(&cfg, &[("up", &[("pod", "p-2")], &[(1_000, 1.0)])]);
    let lo_pod = build_batch(&cfg, &[("up", &[("pod", "p-1")], &[(1_000, 2.0)])]);
    let bad_pod =
        arrow_select::concat::concat_batches(&schema, &[hi_pod.batch.clone(), lo_pod.batch])
            .unwrap();
    assert_invalid_merge(
        merge_overlapping_batches(&[bad_pod], None),
        "canonical sort order",
    );

    let hi_sid = replace_column(
        &hi_pod.batch,
        COL_SERIES_ID,
        Arc::new(UInt64Array::from(vec![9u64])),
    );
    let lo_sid = replace_column(
        &hi_pod.batch,
        COL_SERIES_ID,
        Arc::new(UInt64Array::from(vec![1u64])),
    );
    let bad_sid = arrow_select::concat::concat_batches(&schema, &[hi_sid, lo_sid]).unwrap();
    assert_invalid_merge(
        merge_overlapping_batches(&[bad_sid], None),
        "canonical sort order",
    );

    // Non-null empty string `Some("")` in a hot label is treated as absent (`None`).
    let null_pod = build_batch(&cfg, &[("up", &[("job", "api")], &[(2_000, 2.0)])]).batch;
    let empty_str_pod_base = build_batch(&cfg, &[("up", &[("job", "api")], &[(1_000, 1.0)])]).batch;
    let empty_str_pod = replace_hot_typed_value(&empty_str_pod_base, "pod", &[Some("")]);
    // `""` before `null` in one batch is accepted and coalesced into one series; `pod` stays absent from bounds.
    let both_one_batch =
        arrow_select::concat::concat_batches(&schema, &[empty_str_pod.clone(), null_pod.clone()])
            .unwrap();
    let merged_empty = merge_overlapping_batches(&[both_one_batch], None).unwrap();
    assert_eq!(merged_empty.meta.row_count, 1);
    assert_eq!(merged_empty.meta.sample_count, 2);
    assert!(!merged_empty.meta.hot_label_bounds.contains_key("pod"));

    // Separate batches with `Some("")` and `None` coalesce as well.
    let merged_sep = merge_overlapping_batches(&[empty_str_pod, null_pod], None).unwrap();
    assert_eq!(merged_sep.meta.row_count, 1);
    assert_eq!(merged_sep.meta.sample_count, 2);
}

#[test]
fn merge_overlapping_batches_nan_overwrite_and_residual_label_collision() {
    use parquet_variant::VariantBuilder;

    let cfg = SchemaConfig::default();

    // Regular NaN stays non-stale, STALE_NAN overwrites regular NaN, and vice versa.
    let b0 = build_batch(
        &cfg,
        &[(
            "up",
            &[("job", "api")],
            &[(1_000, f64::NAN), (2_000, f64::NAN), (3_000, STALE_NAN)],
        )],
    );
    let b1 = build_batch(
        &cfg,
        &[(
            "up",
            &[("job", "api")],
            &[(2_000, STALE_NAN), (3_000, f64::NAN)],
        )],
    );
    let merged = merge_overlapping_batches(&[b0.batch, b1.batch], None).unwrap();
    let samples = &decode_rows(&merged.batch)[0].samples;
    assert_eq!(samples.len(), 3);
    assert!(f64::from_bits(samples[0].1).is_nan() && !is_stale_nan(f64::from_bits(samples[0].1)));
    assert_eq!(samples[1].1, STALE_NAN_BITS);
    assert!(f64::from_bits(samples[2].1).is_nan() && !is_stale_nan(f64::from_bits(samples[2].1)));

    // Forged `series_id` with differing residual labels must fail with `series_id collision`.
    let a = build_batch(
        &cfg,
        &[(
            "http",
            &[("job", "api"), ("handler", "/a")],
            &[(1_000, 1.0)],
        )],
    );
    let b_raw = build_batch(
        &cfg,
        &[(
            "http",
            &[("job", "api"), ("handler", "/b")],
            &[(2_000, 2.0)],
        )],
    );
    let sid_a = a
        .batch
        .column_by_name(COL_SERIES_ID)
        .unwrap()
        .as_primitive::<UInt64Type>()
        .value(0);
    let b_forged = replace_column(
        &b_raw.batch,
        COL_SERIES_ID,
        Arc::new(UInt64Array::from(vec![sid_a])),
    );
    assert_invalid_merge(
        merge_overlapping_batches(&[a.batch.clone(), b_forged], None),
        "series_id collision",
    );

    // Identical residual labels with different Variant metadata dictionaries are accepted.
    let mut alt_builder = VariantBuilder::new();
    let mut obj = alt_builder.new_object();
    obj.insert("aaa_empty", "");
    obj.insert("handler", "/a");
    obj.finish();
    let (alt_meta, alt_val) = alt_builder.finish();
    let a_labels = a.batch.column_by_name(COL_LABELS).unwrap().as_struct();
    let a_schema = a.batch.schema();
    let DataType::Struct(label_fields) = a_schema.field_with_name(COL_LABELS).unwrap().data_type()
    else {
        panic!("labels must be struct");
    };
    let mut alt_cols: Vec<ArrayRef> = a_labels.columns().to_vec();
    alt_cols[label_fields.find("metadata").unwrap().0] =
        Arc::new(BinaryViewArray::from_iter_values([alt_meta.as_slice()]));
    alt_cols[label_fields.find("value").unwrap().0] =
        Arc::new(BinaryViewArray::from_iter([Some(alt_val.as_slice())]));
    let alt_labels = StructArray::try_new(label_fields.clone(), alt_cols, None).unwrap();
    let a_alt_dict = replace_column(&a.batch, COL_LABELS, Arc::new(alt_labels));
    let merged_alt = merge_overlapping_batches(&[a.batch, a_alt_dict], None).unwrap();
    assert_eq!(merged_alt.meta.row_count, 1);

    // `labels.value = null` and `labels.value = Some(empty Variant object {})` are treated as equal.
    let hot_only = build_batch(&cfg, &[("up", &[("job", "api")], &[(1_000, 1.0)])]).batch;
    let mut empty_vb = VariantBuilder::new();
    empty_vb.new_object().finish();
    let (em_meta, em_val) = empty_vb.finish();
    let h_labels = hot_only.column_by_name(COL_LABELS).unwrap().as_struct();
    let mut h_cols: Vec<ArrayRef> = h_labels.columns().to_vec();
    h_cols[label_fields.find("metadata").unwrap().0] =
        Arc::new(BinaryViewArray::from_iter_values([em_meta.as_slice()]));
    h_cols[label_fields.find("value").unwrap().0] =
        Arc::new(BinaryViewArray::from_iter([Some(em_val.as_slice())]));
    let h_empty_obj = StructArray::try_new(label_fields.clone(), h_cols, None).unwrap();
    let hot_with_empty_obj = replace_column(&hot_only, COL_LABELS, Arc::new(h_empty_obj));
    let merged_empty_obj =
        merge_overlapping_batches(&[hot_only, hot_with_empty_obj], None).unwrap();
    assert_eq!(merged_empty_obj.meta.row_count, 1);
}

#[test]
fn merge_overlapping_batches_validation_schema_layout_and_slices() {
    let cfg = SchemaConfig::default();
    let schema = hot_variant_schema(&cfg);
    let empty = RecordBatch::new_empty(Arc::clone(&schema));
    let base = build_batch(
        &cfg,
        &[("up", &[("job", "api")], &[(1_000, 1.0), (9_000, 9.0)])],
    )
    .batch;

    // Invalid schema on batch 0 and batch 1.
    let bad_schema = Arc::new(Schema::new(vec![Field::new(
        "only",
        DataType::UInt64,
        false,
    )]));
    let bad_empty = RecordBatch::new_empty(bad_schema);
    assert!(matches!(
        merge_overlapping_batches(std::slice::from_ref(&bad_empty), None),
        Err(Error::Schema(_))
    ));
    assert!(matches!(
        merge_overlapping_batches(&[empty.clone(), bad_empty], None),
        Err(Error::Schema(_))
    ));

    // Reordered same-set hot_labels rejected.
    let ab = RecordBatch::new_empty(hot_variant_schema(
        &SchemaConfig::new(["cluster", "job"]).unwrap(),
    ));
    let ba = RecordBatch::new_empty(hot_variant_schema(
        &SchemaConfig::new(["job", "cluster"]).unwrap(),
    ));
    assert_invalid_merge(merge_overlapping_batches(&[ab, ba], None), "hot labels");

    // Mismatched metadata (same hot_labels and fields) rejected.
    let mut alt_meta = schema.metadata().clone();
    alt_meta.insert("extra.key".to_owned(), "v".to_owned());
    let meta_schema = Arc::new(Schema::new_with_metadata(schema.fields().clone(), alt_meta));
    let meta_empty = RecordBatch::new_empty(meta_schema);
    assert_invalid_merge(
        merge_overlapping_batches(&[empty.clone(), meta_empty], None),
        "metadata",
    );

    // Swapped `min_ts` and `max_ts` matches by name (values are NOT swapped) and mismatches default.
    let min_idx = schema.index_of(COL_MIN_TS).unwrap();
    let max_idx = schema.index_of(COL_MAX_TS).unwrap();
    let mut swapped_fields: Vec<Arc<Field>> = schema.fields().iter().cloned().collect();
    swapped_fields.swap(min_idx, max_idx);
    let swapped_schema = Arc::new(Schema::new_with_metadata(
        Fields::from(swapped_fields),
        schema.metadata().clone(),
    ));
    assert_invalid_merge(
        merge_overlapping_batches(
            &[empty, RecordBatch::new_empty(Arc::clone(&swapped_schema))],
            None,
        ),
        "fields",
    );
    let mut swapped_cols: Vec<ArrayRef> = base.columns().to_vec();
    swapped_cols.swap(min_idx, max_idx);
    let swapped_batch = RecordBatch::try_new(swapped_schema, swapped_cols).unwrap();
    let swapped_merged = merge_overlapping_batches(&[swapped_batch], None).unwrap();
    let swapped_rows = decode_rows(&swapped_merged.batch);
    assert_eq!(swapped_rows[0].min_ts, 1_000);
    assert_eq!(swapped_rows[0].max_ts, 9_000);

    // Omitted `histogram` is accepted and preserves the 6-column schema.
    let hist_idx = schema.index_of(COL_HISTOGRAM).unwrap();
    let no_hist_fields: Vec<Arc<Field>> = schema
        .fields()
        .iter()
        .enumerate()
        .filter(|&(i, _)| i != hist_idx)
        .map(|(_, f)| Arc::clone(f))
        .collect();
    let no_hist_cols: Vec<ArrayRef> = base
        .columns()
        .iter()
        .enumerate()
        .filter(|&(i, _)| i != hist_idx)
        .map(|(_, c)| Arc::clone(c))
        .collect();
    let no_hist_schema = Arc::new(Schema::new_with_metadata(
        Fields::from(no_hist_fields),
        schema.metadata().clone(),
    ));
    let no_hist_batch = RecordBatch::try_new(Arc::clone(&no_hist_schema), no_hist_cols).unwrap();
    let no_hist_merged = merge_overlapping_batches(&[no_hist_batch], None).unwrap();
    assert_eq!(no_hist_merged.batch.num_columns(), 6);
    assert_eq!(no_hist_merged.batch.schema(), no_hist_schema);

    // Extra extension column (`tenant_id`) rejected on BOTH empty and non-empty inputs.
    let mut ext_fields: Vec<Arc<Field>> = schema.fields().iter().cloned().collect();
    ext_fields.push(Arc::new(Field::new("tenant_id", DataType::Utf8View, false)));
    let ext_schema = Arc::new(Schema::new_with_metadata(
        Fields::from(ext_fields),
        schema.metadata().clone(),
    ));
    let mut ext_cols: Vec<ArrayRef> = base.columns().to_vec();
    ext_cols.push(Arc::new(StringViewArray::from(vec!["t1"])));
    let ext_batch = RecordBatch::try_new(Arc::clone(&ext_schema), ext_cols).unwrap();
    assert_invalid_merge(
        merge_overlapping_batches(&[RecordBatch::new_empty(ext_schema)], None),
        "tenant_id",
    );
    assert_invalid_merge(merge_overlapping_batches(&[ext_batch], None), "tenant_id");

    // Non-`Null` and non-nullable `histogram` rejected on both empty and non-empty inputs.
    for bad_hist_field in [
        Field::new(COL_HISTOGRAM, DataType::Binary, true),
        Field::new(COL_HISTOGRAM, DataType::Null, false),
    ] {
        let mut fields: Vec<Arc<Field>> = schema.fields().iter().cloned().collect();
        fields[hist_idx] = Arc::new(bad_hist_field);
        let bad_hist_schema = Arc::new(Schema::new_with_metadata(
            Fields::from(fields),
            schema.metadata().clone(),
        ));
        assert_invalid_merge(
            merge_overlapping_batches(&[RecordBatch::new_empty(bad_hist_schema)], None),
            COL_HISTOGRAM,
        );
    }

    // Duplicate top-level field name rejected.
    let mut dup_fields: Vec<Arc<Field>> = schema.fields().iter().cloned().collect();
    dup_fields.push(Arc::clone(&schema.fields()[0]));
    let dup_schema = Arc::new(Schema::new_with_metadata(
        Fields::from(dup_fields),
        schema.metadata().clone(),
    ));
    assert_invalid_merge(
        merge_overlapping_batches(&[RecordBatch::new_empty(dup_schema)], None),
        "duplicate",
    );

    // Non-null hot-label `value` fallback, null `typed_value`, null `hot_struct`, and swapped
    // nested struct field names are all rejected without panicking.
    let labels = base.column_by_name(COL_LABELS).unwrap().as_struct();
    let DataType::Struct(label_fields) = schema.field_with_name(COL_LABELS).unwrap().data_type()
    else {
        panic!("labels must be struct");
    };
    let typed_idx = label_fields.find("typed_value").unwrap().0;
    let typed = labels.column(typed_idx).as_struct();
    let DataType::Struct(typed_fields) = label_fields[typed_idx].data_type() else {
        panic!("typed_value must be struct");
    };
    let job_idx = typed_fields.find("job").unwrap().0;
    let job = typed.column(job_idx).as_struct();
    let DataType::Struct(job_fields) = typed_fields[job_idx].data_type() else {
        panic!("job must be struct");
    };

    let rebuild_labels = |new_typed: ArrayRef| -> RecordBatch {
        let mut lc = labels.columns().to_vec();
        lc[typed_idx] = new_typed;
        replace_column(
            &base,
            COL_LABELS,
            Arc::new(StructArray::try_new(label_fields.clone(), lc, None).unwrap()),
        )
    };
    let rebuild_job = |new_job: ArrayRef| -> RecordBatch {
        let mut tc = typed.columns().to_vec();
        tc[job_idx] = new_job;
        rebuild_labels(Arc::new(
            StructArray::try_new(typed_fields.clone(), tc, None).unwrap(),
        ))
    };

    // 1. Non-null fallback in `job.value`.
    let mut fb_cols = job.columns().to_vec();
    fb_cols[job_fields.find("value").unwrap().0] =
        Arc::new(BinaryViewArray::from_iter([Some(b"raw".as_slice())]));
    let fb_batch = rebuild_job(Arc::new(
        StructArray::try_new(job_fields.clone(), fb_cols, None).unwrap(),
    ));
    assert_invalid_merge(merge_overlapping_batches(&[fb_batch], None), "fallback");

    // 2. Null `labels.typed_value` struct row.
    let null_typed = StructArray::try_new(
        typed_fields.clone(),
        typed.columns().to_vec(),
        Some(NullBuffer::new_null(1)),
    )
    .unwrap();
    assert_invalid_merge(
        merge_overlapping_batches(&[rebuild_labels(Arc::new(null_typed))], None),
        "typed_value",
    );

    // 3. Null per-hot-label struct (`job`) when `validate_schema` sees a nullable hot-label field.
    let null_job = StructArray::try_new(
        job_fields.clone(),
        job.columns().to_vec(),
        Some(NullBuffer::new_null(1)),
    )
    .unwrap();
    let mut nullable_typed_fields: Vec<Arc<Field>> = typed_fields.iter().cloned().collect();
    nullable_typed_fields[job_idx] =
        Arc::new(typed_fields[job_idx].as_ref().clone().with_nullable(true));
    let mut null_job_tc = typed.columns().to_vec();
    null_job_tc[job_idx] = Arc::new(null_job);
    let null_job_typed =
        StructArray::try_new(Fields::from(nullable_typed_fields), null_job_tc, None).unwrap();
    let mut nullable_label_fields: Vec<Arc<Field>> = label_fields.iter().cloned().collect();
    nullable_label_fields[typed_idx] = Arc::new(Field::new(
        "typed_value",
        null_job_typed.data_type().clone(),
        true,
    ));
    let mut null_job_lc = labels.columns().to_vec();
    null_job_lc[typed_idx] = Arc::new(null_job_typed);
    let null_job_labels =
        StructArray::try_new(Fields::from(nullable_label_fields), null_job_lc, None).unwrap();
    let labels_col_idx = schema.index_of(COL_LABELS).unwrap();
    let mut null_job_schema_fields: Vec<Arc<Field>> = schema.fields().iter().cloned().collect();
    null_job_schema_fields[labels_col_idx] = Arc::new(
        schema.fields()[labels_col_idx]
            .as_ref()
            .clone()
            .with_data_type(null_job_labels.data_type().clone()),
    );
    let null_job_schema = Arc::new(Schema::new_with_metadata(
        Fields::from(null_job_schema_fields),
        schema.metadata().clone(),
    ));
    let mut null_job_cols = base.columns().to_vec();
    null_job_cols[labels_col_idx] = Arc::new(null_job_labels);
    let null_job_batch = RecordBatch::try_new(null_job_schema, null_job_cols).unwrap();
    assert_invalid_merge(
        merge_overlapping_batches(&[null_job_batch], None),
        "contains null rows",
    );

    // 4. Swapped nested field names on `job` (`value` <-> `typed_value`): Arrow rejects attaching
    // it to the unmodified schema, and attaching it to its own schema fails `validate_schema`.
    let swapped_job_fields = Fields::from(vec![
        Arc::new(Field::new("typed_value", DataType::BinaryView, true)),
        Arc::new(Field::new("value", DataType::Utf8View, true)),
    ]);
    let swapped_job =
        StructArray::try_new(swapped_job_fields, job.columns().to_vec(), None).unwrap();
    let mut swapped_tc = typed.columns().to_vec();
    swapped_tc[job_idx] = Arc::new(swapped_job);
    let mut swapped_typed_fields: Vec<Arc<Field>> = typed_fields.iter().cloned().collect();
    swapped_typed_fields[job_idx] = Arc::new(Field::new(
        "job",
        swapped_tc[job_idx].data_type().clone(),
        false,
    ));
    let swapped_typed =
        StructArray::try_new(Fields::from(swapped_typed_fields), swapped_tc, None).unwrap();
    let mut swapped_lc = labels.columns().to_vec();
    swapped_lc[typed_idx] = Arc::new(swapped_typed);
    let mut swapped_label_fields: Vec<Arc<Field>> = label_fields.iter().cloned().collect();
    swapped_label_fields[typed_idx] = Arc::new(Field::new(
        "typed_value",
        swapped_lc[typed_idx].data_type().clone(),
        true,
    ));
    let swapped_labels =
        StructArray::try_new(Fields::from(swapped_label_fields), swapped_lc, None).unwrap();
    let mut swapped_batch_cols = base.columns().to_vec();
    swapped_batch_cols[labels_col_idx] = Arc::new(swapped_labels.clone());
    assert!(RecordBatch::try_new(Arc::clone(&schema), swapped_batch_cols.clone()).is_err());
    let mut swapped_schema_fields: Vec<Arc<Field>> = schema.fields().iter().cloned().collect();
    swapped_schema_fields[labels_col_idx] = Arc::new(
        schema.fields()[labels_col_idx]
            .as_ref()
            .clone()
            .with_data_type(swapped_labels.data_type().clone()),
    );
    let swapped_nested_batch = RecordBatch::try_new(
        Arc::new(Schema::new_with_metadata(
            Fields::from(swapped_schema_fields),
            schema.metadata().clone(),
        )),
        swapped_batch_cols,
    )
    .unwrap();
    assert!(matches!(
        merge_overlapping_batches(&[swapped_nested_batch], None),
        Err(Error::Schema(_))
    ));

    // Empty `__name__` rejected.
    let empty_name = replace_column(&base, COL_NAME, Arc::new(StringViewArray::from(vec![""])));
    assert_invalid_merge(merge_overlapping_batches(&[empty_name], None), "empty");

    // Empty `samples` list rejected.
    let empty_samples_inner = StructArray::try_new(
        sample_struct_fields(),
        vec![
            arrow_array::new_empty_array(&DataType::Timestamp(
                arrow_schema::TimeUnit::Millisecond,
                None,
            )),
            arrow_array::new_empty_array(&DataType::Float64),
        ],
        None,
    )
    .unwrap();
    let empty_samples = ListArray::try_new(
        Arc::new(Field::new(
            "item",
            DataType::Struct(sample_struct_fields()),
            false,
        )),
        OffsetBuffer::new(ScalarBuffer::from(vec![0i32, 0])),
        Arc::new(empty_samples_inner),
        None,
    )
    .unwrap();
    let empty_samples_batch = replace_column(&base, COL_SAMPLES, Arc::new(empty_samples));
    assert_invalid_merge(
        merge_overlapping_batches(&[empty_samples_batch], None),
        "at least one sample",
    );

    // Sliced `RecordBatch` inputs with non-zero offsets merge only the sliced rows.
    let full = build_batch(
        &cfg,
        &[
            ("a_metric", &[("job", "api")], &[(100, 1.0), (200, 2.0)]),
            (
                "b_metric",
                &[("job", "api"), ("handler", "/v1")],
                &[(300, 3.0), (400, 4.0)],
            ),
            ("c_metric", &[("job", "api")], &[(500, 5.0)]),
        ],
    )
    .batch;
    let full2 = build_batch(
        &cfg,
        &[
            ("a_metric", &[("job", "api")], &[(100, 99.0)]),
            (
                "b_metric",
                &[("job", "api"), ("handler", "/v1")],
                &[(400, 40.0), (600, 6.0)],
            ),
            ("c_metric", &[("job", "api")], &[(500, 99.0)]),
        ],
    )
    .batch;
    let sliced = merge_overlapping_batches(&[full.slice(1, 1), full2.slice(1, 1)], None).unwrap();
    let expected_sliced = build_batch(
        &cfg,
        &[(
            "b_metric",
            &[("job", "api"), ("handler", "/v1")],
            &[(300, 3.0), (400, 40.0), (600, 6.0)],
        )],
    );
    assert_eq!(
        decode_rows(&sliced.batch),
        decode_rows(&expected_sliced.batch)
    );
    assert_eq!(sliced.meta, expected_sliced.meta);
}
