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

//! Integration tests verifying Remote Write 2.0 decoding against Go-generated reference fixtures.

use std::collections::BTreeMap;
use std::path::PathBuf;

use arrow_array::Array;
use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, TimestampMillisecondType, UInt64Type};
use parquet_variant::Variant;
use parquet_variant_compute::VariantArray;
use prometheus_ingest::{
    Compression, HEADER_WRITTEN_EXEMPLARS, HEADER_WRITTEN_HISTOGRAMS, HEADER_WRITTEN_SAMPLES,
    IngestConfig, IngestStats, PromBatch, RW2_CONTENT_TYPE, Rw2Config, Rw2Decoder,
    Rw2ResponseHeaders,
};
use prometheus_schema::{
    ColumnBounds, LAYOUT_CHUNK_HOT_VARIANT_V1, SCHEMA_VERSION, hot_variant_schema, is_stale_nan,
    validate_schema,
};
use serde::Deserialize;

#[derive(Deserialize)]
struct ExpectedRow {
    name: String,
    timestamp_ms: i64,
    value_bits: u64,
    stale_nan: bool,
    labels: BTreeMap<String, String>,
}

#[derive(Deserialize)]
struct ExpectedFixture {
    written_samples: u64,
    skipped_histograms: u64,
    skipped_exemplars: u64,
    rows: Vec<ExpectedRow>,
}

fn fixture_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../testdata/ingest/rw2")
}

#[derive(Debug, PartialEq, Eq)]
struct FlattenedRow {
    name: String,
    series_id: u64,
    timestamp_ms: i64,
    value_bits: u64,
    stale_nan: bool,
    labels: BTreeMap<String, String>,
}

fn assert_matches_expected(
    out: &PromBatch,
    stats: IngestStats,
    expected: &ExpectedFixture,
    cfg: &IngestConfig,
) {
    assert_eq!(stats.series, 4);
    assert_eq!(stats.written_samples, expected.written_samples);
    assert_eq!(stats.skipped_histograms, expected.skipped_histograms);
    assert_eq!(stats.skipped_exemplars, expected.skipped_exemplars);

    let headers = Rw2ResponseHeaders::from(stats);
    assert_eq!(
        headers.header_pairs(),
        [
            (HEADER_WRITTEN_SAMPLES, expected.written_samples.to_string()),
            (HEADER_WRITTEN_HISTOGRAMS, "0".to_owned()),
            (HEADER_WRITTEN_EXEMPLARS, "0".to_owned()),
        ]
    );

    let batch = &out.batch;
    assert_eq!(batch.schema(), hot_variant_schema(cfg.schema()));
    let hot_labels = validate_schema(batch.schema().as_ref()).unwrap();
    assert_eq!(batch.num_rows(), 3);

    // Verify FileMeta bounds, counts, and schema descriptors.
    assert_eq!(out.meta.min_ts, 1_700_000_000_000);
    assert_eq!(out.meta.max_ts, 1_700_000_030_000);
    assert_eq!(out.meta.row_count, 3);
    assert_eq!(out.meta.sample_count, expected.written_samples);
    assert_eq!(out.meta.size_bytes, 0);
    assert_eq!(
        out.meta.metric_names,
        vec!["http.server.duration.seconds", "http_requests_total"]
    );
    assert_eq!(
        out.meta.hot_label_bounds,
        BTreeMap::from([("job".to_owned(), ColumnBounds::single("api"))])
    );
    assert_eq!(out.meta.schema_version, SCHEMA_VERSION);
    assert_eq!(out.meta.layout, LAYOUT_CHUNK_HOT_VARIANT_V1);
    assert_eq!(out.meta.hot_labels, cfg.schema().hot_labels());

    let names = batch.column(0).as_string_view();
    let series_ids = batch.column(1).as_primitive::<UInt64Type>();
    let min_ts_col = batch.column(2).as_primitive::<TimestampMillisecondType>();
    let max_ts_col = batch.column(3).as_primitive::<TimestampMillisecondType>();
    let va = VariantArray::try_new(batch.column(4).as_ref()).unwrap();
    let metadata = va.metadata_column().as_binary_view();
    let residual_val = va.value_column().as_binary_view();
    let typed_struct = va.typed_value_column().map(|t| t.as_struct());
    let samples = batch.column(5).as_list::<i32>();
    let inner = samples.values().as_struct();
    let timestamps = inner.column(0).as_primitive::<TimestampMillisecondType>();
    let values = inner.column(1).as_primitive::<Float64Type>();
    let offsets = samples.value_offsets();
    let histograms = batch.column(6);
    assert_eq!(histograms.logical_null_count(), batch.num_rows());

    // Canonical sort order places the UTF-8 metric (`http.server.duration.seconds`, `.` < `_`)
    // first, followed by the two HA-deduped `http_requests_total` chunks with equal `series_id`.
    assert_eq!(names.value(0), "http.server.duration.seconds");
    assert_eq!(names.value(1), "http_requests_total");
    assert_eq!(names.value(2), "http_requests_total");
    assert_eq!(series_ids.value(1), series_ids.value(2));
    assert_ne!(series_ids.value(0), series_ids.value(1));

    let mut actual_rows = Vec::new();
    for row_idx in 0..batch.num_rows() {
        let mut hot_seen = BTreeMap::new();
        if let Some(typed) = typed_struct
            && !typed.is_null(row_idx)
        {
            for key in &hot_labels {
                let hot_struct = typed.column_by_name(key).unwrap().as_struct();
                let sv = hot_struct
                    .column_by_name("typed_value")
                    .unwrap()
                    .as_string_view();
                if !hot_struct.is_null(row_idx)
                    && !sv.is_null(row_idx)
                    && !sv.value(row_idx).is_empty()
                {
                    hot_seen.insert(key.clone(), sv.value(row_idx).to_owned());
                }
            }
        }
        let mut residual_seen = BTreeMap::new();
        if !residual_val.is_null(row_idx) {
            let v = Variant::try_new(metadata.value(row_idx), residual_val.value(row_idx)).unwrap();
            if let Some(obj) = v.as_object() {
                for (k, val) in obj.iter() {
                    if let Some(s) = val.as_string()
                        && !s.is_empty()
                    {
                        residual_seen.insert(k.to_owned(), s.to_owned());
                    }
                }
            }
        }

        // Verify hot-vs-residual shredding placement and replica stripping per row.
        assert!(!hot_seen.contains_key("replica"));
        assert!(!residual_seen.contains_key("replica"));
        if row_idx == 0 {
            assert!(hot_seen.is_empty());
            assert_eq!(
                residual_seen,
                BTreeMap::from([
                    ("env".to_owned(), "prod".to_owned()),
                    ("service.name".to_owned(), "checkout-π".to_owned()),
                ])
            );
        } else {
            assert_eq!(
                hot_seen,
                BTreeMap::from([("job".to_owned(), "api".to_owned())])
            );
            assert_eq!(
                residual_seen,
                BTreeMap::from([
                    ("method".to_owned(), "GET".to_owned()),
                    ("status".to_owned(), "200".to_owned()),
                ])
            );
        }
        let mut labels = hot_seen;
        labels.extend(residual_seen);

        let start = offsets[row_idx] as usize;
        let end = offsets[row_idx + 1] as usize;
        assert_eq!(end - start, 2, "row {row_idx} sample count");
        // Samples inside each chunk row must be sorted strictly chronologically and match min/max.
        assert!(timestamps.value(start) < timestamps.value(start + 1));
        assert_eq!(min_ts_col.value(row_idx), timestamps.value(start));
        assert_eq!(max_ts_col.value(row_idx), timestamps.value(end - 1));

        for i in start..end {
            let val = values.value(i);
            actual_rows.push(FlattenedRow {
                name: names.value(row_idx).to_owned(),
                series_id: series_ids.value(row_idx),
                timestamp_ms: timestamps.value(i),
                value_bits: val.to_bits(),
                stale_nan: is_stale_nan(val),
                labels: labels.clone(),
            });
        }
    }

    // Compare in exact emitted chunk order without re-sorting actual_rows:
    // row 0 = expected[4..6] (UTF-8 metric), row 1 = expected[0..2], row 2 = [expected[3], expected[2]]
    // (out-of-order samples in Series 1 sorted chronologically to [1700000000000, 1700000030000]).
    let expected_order = [4, 5, 0, 1, 3, 2];
    assert_eq!(actual_rows.len(), expected.rows.len());
    for (idx, (act, &exp_idx)) in actual_rows.iter().zip(&expected_order).enumerate() {
        let exp = &expected.rows[exp_idx];
        assert_eq!(act.name, exp.name, "sample {idx} name");
        assert_eq!(act.timestamp_ms, exp.timestamp_ms, "sample {idx} timestamp");
        assert_eq!(act.value_bits, exp.value_bits, "sample {idx} value bits");
        assert_eq!(act.stale_nan, exp.stale_nan, "sample {idx} stale_nan");
        assert_eq!(act.labels, exp.labels, "sample {idx} labels");
    }
}

#[test]
fn decodes_go_rw2_fixtures_snappy_and_zstd() {
    let dir = fixture_dir();
    let expected: ExpectedFixture =
        serde_json::from_slice(&std::fs::read(dir.join("expected.json")).unwrap()).unwrap();
    let raw_pb = std::fs::read(dir.join("basic.pb")).unwrap();
    let snappy_bytes = std::fs::read(dir.join("basic.snappy.bin")).unwrap();
    let zstd_bytes = std::fs::read(dir.join("basic.zstd.bin")).unwrap();

    let ingest_cfg = IngestConfig::default()
        .with_replica_labels(["replica"])
        .unwrap();
    let cfg = Rw2Config::default().with_ingest(ingest_cfg.clone());
    let mut decoder = Rw2Decoder::new(cfg);

    let (snappy_out, snappy_stats) = decoder
        .decode_http(RW2_CONTENT_TYPE, ["snappy"], &snappy_bytes)
        .unwrap();
    assert_matches_expected(&snappy_out, snappy_stats, &expected, &ingest_cfg);

    // Reuse the same decoder instance for zstd and raw protobuf to verify clean buffer resets.
    let (zstd_out, zstd_stats) = decoder
        .decode_http(RW2_CONTENT_TYPE, ["zstd"], &zstd_bytes)
        .unwrap();
    assert_matches_expected(&zstd_out, zstd_stats, &expected, &ingest_cfg);

    let (raw_out, raw_stats) = decoder.decode_protobuf(&raw_pb).unwrap();
    assert_matches_expected(&raw_out, raw_stats, &expected, &ingest_cfg);
}

#[test]
fn zstd_enforces_decoded_size_limit_and_handles_multiframe() {
    let dir = fixture_dir();
    let raw_pb = std::fs::read(dir.join("basic.pb")).unwrap();
    let zstd_bytes = std::fs::read(dir.join("basic.zstd.bin")).unwrap();
    let expected: ExpectedFixture =
        serde_json::from_slice(&std::fs::read(dir.join("expected.json")).unwrap()).unwrap();
    let ingest_cfg = IngestConfig::default()
        .with_replica_labels(["replica"])
        .unwrap();

    // Keep max_compressed_bytes above zstd_bytes.len() so the zstd decoded-size guard is exercised.
    assert!(zstd_bytes.len() < raw_pb.len());
    let decoded_limit_cfg = Rw2Config::default()
        .with_ingest(ingest_cfg.clone())
        .with_max_decoded_bytes(raw_pb.len() - 1)
        .unwrap();
    let mut limited_dec = Rw2Decoder::new(decoded_limit_cfg);
    let err = limited_dec
        .decode_compressed(Compression::Zstd, &zstd_bytes)
        .unwrap_err();
    assert_eq!(err.http_status_code(), 413);

    // Exact decoded-byte boundary must succeed.
    let exact_cfg = Rw2Config::default()
        .with_ingest(ingest_cfg.clone())
        .with_max_decoded_bytes(raw_pb.len())
        .unwrap();
    let mut exact_dec = Rw2Decoder::new(exact_cfg);
    let (exact_out, exact_stats) = exact_dec
        .decode_compressed(Compression::Zstd, &zstd_bytes)
        .unwrap();
    assert_matches_expected(&exact_out, exact_stats, &expected, &ingest_cfg);

    // Corrupting the trailing 4-byte content checksum on the Go fixture must fail with 400.
    let mut bad_checksum = zstd_bytes.clone();
    *bad_checksum.last_mut().unwrap() ^= 0xff;
    let err = exact_dec
        .decode_compressed(Compression::Zstd, &bad_checksum)
        .unwrap_err();
    assert!(
        matches!(err, prometheus_ingest::IngestError::Decompress(_)),
        "got: {err:?}"
    );
    assert!(err.to_string().contains("checksum"), "got: {err}");
    assert_eq!(err.http_status_code(), 400);

    // Multi-frame zstd payload (split raw_pb across two frames) must decode identically, and must
    // still fail with 413 when each frame fits individually but their sum exceeds max_decoded_bytes.
    let mid = raw_pb.len() / 2;
    let mut multiframe = ruzstd::encoding::compress_to_vec(
        &raw_pb[..mid],
        ruzstd::encoding::CompressionLevel::Fastest,
    );
    multiframe.extend_from_slice(&ruzstd::encoding::compress_to_vec(
        &raw_pb[mid..],
        ruzstd::encoding::CompressionLevel::Fastest,
    ));

    let err = limited_dec
        .decode_compressed(Compression::Zstd, &multiframe)
        .unwrap_err();
    assert_eq!(err.http_status_code(), 413);

    let cfg = Rw2Config::default().with_ingest(ingest_cfg.clone());
    let mut decoder = Rw2Decoder::new(cfg);
    let (out, stats) = decoder
        .decode_compressed(Compression::Zstd, &multiframe)
        .unwrap();
    assert_matches_expected(&out, stats, &expected, &ingest_cfg);
}
