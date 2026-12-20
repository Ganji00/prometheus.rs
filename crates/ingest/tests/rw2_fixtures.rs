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
    IngestConfig, RW2_CONTENT_TYPE, Rw2Config, Rw2Decoder, Rw2ResponseHeaders,
};
use prometheus_schema::{hot_variant_schema, is_stale_nan, validate_schema};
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
    out: &prometheus_ingest::IngestBatch,
    expected: &ExpectedFixture,
    cfg: &IngestConfig,
) {
    assert_eq!(out.stats.written_samples, expected.written_samples);
    assert_eq!(out.stats.skipped_histograms, expected.skipped_histograms);
    assert_eq!(out.stats.skipped_exemplars, expected.skipped_exemplars);

    let headers = Rw2ResponseHeaders::from(out.stats);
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

    let names = batch.column(0).as_string_view();
    let series_ids = batch.column(1).as_primitive::<UInt64Type>();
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

    let mut actual_rows = Vec::new();
    for row_idx in 0..batch.num_rows() {
        let mut labels = BTreeMap::new();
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
                    labels.insert(key.clone(), sv.value(row_idx).to_owned());
                }
            }
        }
        if !residual_val.is_null(row_idx) {
            let v = Variant::try_new(metadata.value(row_idx), residual_val.value(row_idx)).unwrap();
            if let Some(obj) = v.as_object() {
                for (k, val) in obj.iter() {
                    if let Some(s) = val.as_string()
                        && !s.is_empty()
                    {
                        labels.insert(k.to_owned(), s.to_owned());
                    }
                }
            }
        }

        let start = offsets[row_idx] as usize;
        let end = offsets[row_idx + 1] as usize;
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

    assert_eq!(actual_rows.len(), expected.rows.len());

    // Canonical sort order places the 4 HA-deduped `http_requests_total` rows first (same
    // `series_id`), followed by the 2 UTF-8 metric rows (distinct `series_id`).
    let mut exp_sorted: Vec<&ExpectedRow> = expected.rows.iter().collect();
    exp_sorted.sort_by(|a, b| {
        a.name
            .cmp(&b.name)
            .then_with(|| a.timestamp_ms.cmp(&b.timestamp_ms))
            .then_with(|| a.value_bits.cmp(&b.value_bits))
    });
    actual_rows.sort_by(|a, b| {
        a.name
            .cmp(&b.name)
            .then_with(|| a.timestamp_ms.cmp(&b.timestamp_ms))
            .then_with(|| a.value_bits.cmp(&b.value_bits))
    });

    for (idx, (act, exp)) in actual_rows.iter().zip(&exp_sorted).enumerate() {
        assert_eq!(act.name, exp.name, "row {idx} name");
        assert_eq!(act.timestamp_ms, exp.timestamp_ms, "row {idx} timestamp");
        assert_eq!(act.value_bits, exp.value_bits, "row {idx} value bits");
        assert_eq!(act.stale_nan, exp.stale_nan, "row {idx} stale_nan");
        assert_eq!(act.labels, exp.labels, "row {idx} labels");
    }

    // Verify all 4 HA-replica rows share one series_id and differ from the UTF-8 series.
    let http_ids: Vec<u64> = actual_rows
        .iter()
        .filter(|r| r.name == "http_requests_total")
        .map(|r| r.series_id)
        .collect();
    assert_eq!(http_ids.len(), 4);
    assert!(http_ids.iter().all(|&id| id == http_ids[0]));

    let utf8_ids: Vec<u64> = actual_rows
        .iter()
        .filter(|r| r.name != "http_requests_total")
        .map(|r| r.series_id)
        .collect();
    assert_eq!(utf8_ids.len(), 2);
    assert_eq!(utf8_ids[0], utf8_ids[1]);
    assert_ne!(http_ids[0], utf8_ids[0]);
}

#[test]
fn decodes_go_rw2_fixtures_snappy_and_zstd() {
    let dir = fixture_dir();
    let expected: ExpectedFixture =
        serde_json::from_slice(&std::fs::read(dir.join("expected.json")).unwrap()).unwrap();
    let snappy_bytes = std::fs::read(dir.join("basic.snappy.bin")).unwrap();
    let zstd_bytes = std::fs::read(dir.join("basic.zstd.bin")).unwrap();

    let ingest_cfg = IngestConfig::default()
        .with_replica_labels(["replica"])
        .unwrap();
    let cfg = Rw2Config::default().with_ingest(ingest_cfg.clone());
    let mut decoder = Rw2Decoder::new(cfg);

    let snappy_out = decoder
        .decode_http(RW2_CONTENT_TYPE, ["snappy"], &snappy_bytes)
        .unwrap();
    assert_matches_expected(&snappy_out, &expected, &ingest_cfg);

    // Reuse the same decoder instance for zstd to verify scratch buffer resets cleanly.
    let zstd_out = decoder
        .decode_http(RW2_CONTENT_TYPE, ["zstd"], &zstd_bytes)
        .unwrap();
    assert_matches_expected(&zstd_out, &expected, &ingest_cfg);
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
    let mut decoded_limit_cfg = Rw2Config::default().with_ingest(ingest_cfg.clone());
    decoded_limit_cfg.max_decoded_bytes = raw_pb.len() - 1;
    let mut limited_dec = Rw2Decoder::new(decoded_limit_cfg);
    let err = limited_dec
        .decode_compressed(Compression::Zstd, &zstd_bytes)
        .unwrap_err();
    assert_eq!(err.http_status_code(), 413);

    // Exact decoded-byte boundary must succeed.
    let mut exact_cfg = Rw2Config::default().with_ingest(ingest_cfg.clone());
    exact_cfg.max_decoded_bytes = raw_pb.len();
    let mut exact_dec = Rw2Decoder::new(exact_cfg);
    let exact_out = exact_dec
        .decode_compressed(Compression::Zstd, &zstd_bytes)
        .unwrap();
    assert_matches_expected(&exact_out, &expected, &ingest_cfg);

    // Corrupting the trailing 4-byte content checksum on the Go fixture must fail with 400.
    let mut bad_checksum = zstd_bytes.clone();
    *bad_checksum.last_mut().unwrap() ^= 0xff;
    let err = exact_dec
        .decode_compressed(Compression::Zstd, &bad_checksum)
        .unwrap_err();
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
    let out = decoder
        .decode_compressed(Compression::Zstd, &multiframe)
        .unwrap();
    assert_matches_expected(&out, &expected, &ingest_cfg);
}
