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
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, TimestampMillisecondType, UInt64Type};
use arrow_array::{Array, RecordBatch, StringViewArray, StructArray};
use arrow_schema::Schema;
use parquet_variant::Variant;
use parquet_variant_compute::VariantArray;
use prometheus_schema::{
    COL_LABELS, COL_MAX_TS, COL_MIN_TS, COL_NAME, COL_SAMPLES, COL_SERIES_ID, ChunkBatchBuilder,
    STALE_NAN, STALE_NAN_BITS, Sample, SchemaConfig, hot_variant_schema, is_stale_nan,
    validate_schema,
};
use prometheus_vortex::{
    CompressionPreset, Error, default_session, merge_overlapping_batches,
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

    let merged = merge_overlapping_batches(&[p0.batch, p1.batch], Some(2)).unwrap();
    let rows = decode_rows(&merged.batch);
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0].min_ts, 100);
    assert_eq!(rows[0].max_ts, 200);
    assert_eq!(rows[0].samples.len(), 2);
    assert_eq!(rows[1].min_ts, 300);
    assert_eq!(rows[1].max_ts, 400);
    assert_eq!(rows[1].samples.len(), 2);
    assert_eq!(rows[2].min_ts, 500);
    assert_eq!(rows[2].max_ts, 500);
    assert_eq!(rows[2].samples.len(), 1);
    assert_eq!(merged.meta.row_count, 3);
    assert_eq!(merged.meta.sample_count, 5);
    assert_eq!(merged.meta.min_ts, 100);
    assert_eq!(merged.meta.max_ts, 500);
    assert!(merged.meta.hot_label_bounds.is_empty());
}

#[test]
fn merge_overlapping_batches_handles_empty_and_rejects_invalid_inputs() {
    let cfg = SchemaConfig::default();
    let schema = hot_variant_schema(&cfg);
    let empty = RecordBatch::new_empty(schema.clone());

    let merged_empty = merge_overlapping_batches(&[empty.clone(), empty.clone()], None).unwrap();
    assert_eq!(merged_empty.batch.num_rows(), 0);
    assert_eq!(merged_empty.meta.row_count, 0);
    assert_eq!(merged_empty.meta.sample_count, 0);
    assert_eq!(merged_empty.meta.min_ts, 0);
    assert_eq!(merged_empty.meta.max_ts, 0);

    // Empty input slice rejected.
    assert!(matches!(
        merge_overlapping_batches(&[], None),
        Err(Error::InvalidMerge(_))
    ));

    // Zero chunk cap rejected.
    assert!(matches!(
        merge_overlapping_batches(std::slice::from_ref(&empty), Some(0)),
        Err(Error::InvalidMerge(_))
    ));

    // Mismatched hot labels rejected.
    let other_cfg = SchemaConfig::new(["job"]).unwrap();
    let other_empty = RecordBatch::new_empty(hot_variant_schema(&other_cfg));
    assert!(matches!(
        merge_overlapping_batches(&[empty, other_empty], None),
        Err(Error::InvalidMerge(_))
    ));

    // Unsorted batch rejected.
    let p_a = build_batch(&cfg, &[("b_metric", &[("job", "x")], &[(1_000, 1.0)])]);
    let p_b = build_batch(&cfg, &[("a_metric", &[("job", "x")], &[(1_000, 2.0)])]);
    let unsorted = arrow_select::concat::concat_batches(&schema, &[p_a.batch, p_b.batch]).unwrap();
    assert!(matches!(
        merge_overlapping_batches(&[unsorted], None),
        Err(Error::InvalidMerge(_))
    ));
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

        let (merged_buf, buf_meta) = merge_overlapping_buffers(&session, &buffers, None, preset)
            .await
            .unwrap();
        assert_eq!(buf_meta.size_bytes, merged_buf.len() as u64);
        assert_eq!(buf_meta.row_count, 3);
        assert_eq!(buf_meta.sample_count, 7);
        assert_eq!(buf_meta.min_ts, 10_000);
        assert_eq!(buf_meta.max_ts, 30_000);
        assert_eq!(buf_meta.metric_names, vec!["node_cpu_seconds_total", "up"]);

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
        assert_eq!(file_meta.row_count, buf_meta.row_count);
        assert_eq!(file_meta.sample_count, buf_meta.sample_count);
        assert!(file_meta.size_bytes > 0);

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

        assert_eq!(rows_buf, rows_bytes);
        assert_eq!(rows_buf, rows_disk);
        assert_eq!(rows_buf.len(), 3);
        // Overlapping t=20_000 took part 1's 111.0.
        assert_eq!(rows_buf[0].samples[1], (20_000, 111.0f64.to_bits()));
        // STALE_NAN bit pattern preserved across Vortex round-trip.
        assert_eq!(rows_buf[2].samples[1], (20_000, STALE_NAN_BITS));
    }
}
