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
use arrow_array::StringViewArray;
use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, TimestampMillisecondType, UInt32Type, UInt64Type};
use prometheus_ingest::{
    Compression, HEADER_WRITTEN_EXEMPLARS, HEADER_WRITTEN_HISTOGRAMS, HEADER_WRITTEN_SAMPLES,
    IngestConfig, LABEL_COLUMN_PREFIX, RW2_CONTENT_TYPE, Rw2Config, Rw2Decoder, Rw2ResponseHeaders,
    is_stale_nan,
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

fn assert_matches_expected(out: &prometheus_ingest::IngestBatch, expected: &ExpectedFixture) {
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
    assert_eq!(batch.num_rows(), expected.rows.len());

    let names = batch.column(0).as_dictionary::<UInt32Type>();
    let name_vals = names
        .values()
        .as_any()
        .downcast_ref::<StringViewArray>()
        .unwrap();
    let series_ids = batch.column(1).as_primitive::<UInt64Type>();
    let timestamps = batch.column(2).as_primitive::<TimestampMillisecondType>();
    let values = batch.column(3).as_primitive::<Float64Type>();
    let histograms = batch.column(4);
    assert_eq!(histograms.null_count(), batch.num_rows());

    // Rows 0..=3 are the exact same canonical series from HA replicas `ha-a` and `ha-b`.
    assert_eq!(series_ids.value(0), series_ids.value(1));
    assert_eq!(series_ids.value(0), series_ids.value(2));
    assert_eq!(series_ids.value(0), series_ids.value(3));
    // Rows 4..=5 are a distinct UTF-8 metric series.
    assert_ne!(series_ids.value(0), series_ids.value(4));
    assert_eq!(series_ids.value(4), series_ids.value(5));

    // Collect promoted `lbl_*` columns for row-by-row label comparison.
    let mut label_cols = Vec::new();
    for (idx, field) in batch.schema().fields().iter().enumerate() {
        if let Some(key) = field.name().strip_prefix(LABEL_COLUMN_PREFIX) {
            let dict = batch.column(idx).as_dictionary::<UInt32Type>();
            let vals = dict
                .values()
                .as_any()
                .downcast_ref::<StringViewArray>()
                .unwrap();
            label_cols.push((key.to_owned(), dict, vals));
        }
    }

    for (row_idx, exp) in expected.rows.iter().enumerate() {
        let actual_name = name_vals.value(names.keys().value(row_idx) as usize);
        assert_eq!(actual_name, exp.name, "row {row_idx} name");
        assert_eq!(
            timestamps.value(row_idx),
            exp.timestamp_ms,
            "row {row_idx} timestamp"
        );
        let actual_val = values.value(row_idx);
        assert_eq!(
            actual_val.to_bits(),
            exp.value_bits,
            "row {row_idx} value bits"
        );
        assert_eq!(
            is_stale_nan(actual_val),
            exp.stale_nan,
            "row {row_idx} stale_nan"
        );

        let mut actual_labels = BTreeMap::new();
        for (key, dict, vals) in &label_cols {
            if dict.is_valid(row_idx) {
                let v = vals.value(dict.keys().value(row_idx) as usize);
                actual_labels.insert(key.clone(), v.to_owned());
            }
        }
        assert_eq!(actual_labels, exp.labels, "row {row_idx} labels");
    }
}

#[test]
fn decodes_go_rw2_fixtures_snappy_and_zstd() {
    let dir = fixture_dir();
    let expected: ExpectedFixture =
        serde_json::from_slice(&std::fs::read(dir.join("expected.json")).unwrap()).unwrap();
    let snappy_bytes = std::fs::read(dir.join("basic.snappy.bin")).unwrap();
    let zstd_bytes = std::fs::read(dir.join("basic.zstd.bin")).unwrap();

    let cfg =
        Rw2Config::default().with_ingest(IngestConfig::default().with_replica_labels(["replica"]));
    let mut decoder = Rw2Decoder::new(cfg);

    let snappy_out = decoder
        .decode_http(RW2_CONTENT_TYPE, ["snappy"], &snappy_bytes)
        .unwrap();
    assert_matches_expected(&snappy_out, &expected);

    // Reuse the same decoder instance for zstd to verify scratch buffer resets cleanly.
    let zstd_out = decoder
        .decode_http(RW2_CONTENT_TYPE, ["zstd"], &zstd_bytes)
        .unwrap();
    assert_matches_expected(&zstd_out, &expected);
}

#[test]
fn zstd_enforces_decoded_size_limit_and_handles_multiframe() {
    let dir = fixture_dir();
    let raw_pb = std::fs::read(dir.join("basic.pb")).unwrap();
    let zstd_bytes = std::fs::read(dir.join("basic.zstd.bin")).unwrap();

    // Limit smaller than decoded protobuf must return 413 Payload Too Large.
    let small_cfg = Rw2Config::default().with_max_body_bytes(64);
    let mut small_dec = Rw2Decoder::new(small_cfg);
    let err = small_dec
        .decode_compressed(Compression::Zstd, &zstd_bytes)
        .unwrap_err();
    assert_eq!(err.http_status_code(), 413);

    // Multi-frame zstd payload (split raw_pb across two frames) must decode identically.
    let mid = raw_pb.len() / 2;
    let mut multiframe = ruzstd::encoding::compress_to_vec(
        &raw_pb[..mid],
        ruzstd::encoding::CompressionLevel::Fastest,
    );
    multiframe.extend_from_slice(&ruzstd::encoding::compress_to_vec(
        &raw_pb[mid..],
        ruzstd::encoding::CompressionLevel::Fastest,
    ));

    let cfg =
        Rw2Config::default().with_ingest(IngestConfig::default().with_replica_labels(["replica"]));
    let mut decoder = Rw2Decoder::new(cfg);
    let expected: ExpectedFixture =
        serde_json::from_slice(&std::fs::read(dir.join("expected.json")).unwrap()).unwrap();
    let out = decoder
        .decode_compressed(Compression::Zstd, &multiframe)
        .unwrap();
    assert_matches_expected(&out, &expected);
}
