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

//! End-to-end tests for `prometheus-vortex` write, read, `STALE_NAN`, and disjoint L0 merge.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, TimestampMillisecondType};
use arrow_array::{Array, RecordBatch, StringViewArray, StructArray};
use arrow_schema::Schema;
use parquet_variant::Variant;
use parquet_variant_compute::VariantArray;
use prometheus_schema::{
    COL_LABELS, COL_NAME, COL_SAMPLES, ChunkBatchBuilder, STALE_NAN, STALE_NAN_BITS, Sample,
    SchemaConfig, is_stale_nan, validate_schema,
};
use prometheus_vortex::{
    CompressionPreset, VortexFile, VortexSession, default_session, merge_disjoint_l0,
    open_vortex_buffer, open_vortex_file, read_all_batches, write_vortex_bytes, write_vortex_file,
};

#[derive(Debug, PartialEq)]
struct DecodedChunk {
    name: String,
    labels: Vec<(String, String)>,
    samples: Vec<Sample>,
}

async fn read_chunks(
    session: &VortexSession,
    file: &VortexFile,
    schema: &Schema,
) -> Vec<DecodedChunk> {
    let hot_labels = validate_schema(schema).unwrap();
    let batches = read_all_batches(session, file, schema).await.unwrap();
    let mut chunks = Vec::new();
    for batch in &batches {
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
            labels,
            samples,
        });
    }
}

static TEST_DIR_SEQ: AtomicU64 = AtomicU64::new(0);

fn unique_test_file(name: &str) -> PathBuf {
    let seq = TEST_DIR_SEQ.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir()
        .join(format!(
            "prometheus_vortex_test_{}_{seq}",
            std::process::id()
        ))
        .join(name)
}

#[tokio::test]
async fn stale_nan_bit_pattern_preserved_across_both_presets() {
    let session = default_session();
    for preset in [CompressionPreset::Compact, CompressionPreset::Default] {
        let mut builder = ChunkBatchBuilder::new(SchemaConfig::default());
        let mut samples = Vec::with_capacity(256);
        for i in 0..256 {
            let ts = 1_700_000_000_000 + (i as i64) * 15_000;
            let val = match i {
                10 | 128 | 255 => STALE_NAN,
                64 => f64::NAN,
                _ => (i as f64) * 1.25,
            };
            samples.push(Sample::new(ts, val));
        }
        builder
            .push_series(
                "up",
                [("job", "api"), ("instance", "10.0.0.1:8080")],
                samples,
            )
            .unwrap();
        let built = builder.finish().unwrap();

        let (bytes, meta) = write_vortex_bytes(&session, &built, preset).await.unwrap();
        assert!(meta.size_bytes > 0);

        let file = open_vortex_buffer(&session, bytes).unwrap();
        let chunks = read_chunks(&session, &file, built.batch.schema().as_ref()).await;
        assert_eq!(chunks.len(), 1);
        let decoded = &chunks[0].samples;
        assert_eq!(decoded.len(), 256);

        for idx in [10usize, 128, 255] {
            assert_eq!(
                decoded[idx].value.to_bits(),
                STALE_NAN_BITS,
                "preset={} lost STALE_NAN bits at index {idx}",
                preset.as_str()
            );
            assert!(is_stale_nan(decoded[idx].value));
        }
        // Regular NaN must stay NaN without turning into STALE_NAN.
        assert!(decoded[64].value.is_nan());
        assert!(!is_stale_nan(decoded[64].value));
    }
}

#[tokio::test]
async fn round_trip_local_file_and_disjoint_l0_merge() {
    let session = default_session();
    let cfg = SchemaConfig::default();

    // Shard 1: http metric with rare labels `handler`, `code`, and `replica`.
    let mut b1 = ChunkBatchBuilder::new(cfg.clone());
    b1.push_series(
        "http_requests_total",
        [
            ("namespace", "prod"),
            ("job", "gateway"),
            ("handler", "/api/v1/query"),
            ("code", "200"),
            ("replica", "prom-0"),
            ("empty_ignored", ""),
        ],
        [Sample::new(10_000, 100.0), Sample::new(25_000, 115.0)],
    )
    .unwrap();
    let built1 = b1.finish().unwrap();

    let path = unique_test_file("shard1.vortex");
    let meta1 = write_vortex_file(&session, &path, &built1, CompressionPreset::Compact)
        .await
        .unwrap();
    assert_eq!(meta1.row_count, 1);
    assert_eq!(meta1.sample_count, 2);
    assert!(meta1.size_bytes > 0);

    let file1 = open_vortex_file(&session, &path).await.unwrap();
    let decoded1 = read_chunks(&session, &file1, built1.batch.schema().as_ref()).await;
    assert_eq!(decoded1.len(), 1);
    assert_eq!(decoded1[0].name, "http_requests_total");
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
    let _ = tokio::fs::remove_dir_all(path.parent().unwrap()).await;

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

    let (bytes1, _) = write_vortex_bytes(&session, &built1, CompressionPreset::Compact)
        .await
        .unwrap();
    let (bytes2, _) = write_vortex_bytes(&session, &built2, CompressionPreset::Compact)
        .await
        .unwrap();

    let (merged_bytes, merged_rows) = merge_disjoint_l0(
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
    let merged_chunks = read_chunks(&session, &merged_file, built1.batch.schema().as_ref()).await;
    assert_eq!(merged_chunks.len(), 2);
    assert_eq!(merged_chunks[0].name, "http_requests_total");
    assert_eq!(merged_chunks[0].labels, decoded1[0].labels);
    assert_eq!(
        merged_chunks[0].samples,
        vec![Sample::new(10_000, 100.0), Sample::new(25_000, 115.0)]
    );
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
    assert!(
        merge_disjoint_l0(&session, &[], CompressionPreset::Compact)
            .await
            .is_err()
    );
    let mut b_mismatch = ChunkBatchBuilder::new(SchemaConfig::new(["job"]).unwrap());
    b_mismatch
        .push_series("up", [("job", "api")], [Sample::new(10_000, 1.0)])
        .unwrap();
    let built_mismatch = b_mismatch.finish().unwrap();
    let (bytes_mismatch, _) =
        write_vortex_bytes(&session, &built_mismatch, CompressionPreset::Compact)
            .await
            .unwrap();
    assert!(
        merge_disjoint_l0(
            &session,
            &[
                (bytes1.clone(), built1.batch.schema()),
                (bytes_mismatch, built_mismatch.batch.schema()),
            ],
            CompressionPreset::Compact,
        )
        .await
        .is_err()
    );
}

#[tokio::test]
async fn empty_batch_and_empty_hot_labels_round_trip() {
    let session = default_session();

    // 1. Empty 0-row batch.
    let empty_built = ChunkBatchBuilder::new(SchemaConfig::default())
        .finish()
        .unwrap();
    let (empty_bytes, empty_meta) =
        write_vortex_bytes(&session, &empty_built, CompressionPreset::Compact)
            .await
            .unwrap();
    assert_eq!(empty_meta.row_count, 0);
    let empty_file = open_vortex_buffer(&session, empty_bytes).unwrap();
    assert!(
        read_chunks(&session, &empty_file, empty_built.batch.schema().as_ref())
            .await
            .is_empty()
    );

    // 2. Empty `hot_labels` (unshredded Variant).
    let cfg = SchemaConfig::new(Vec::<String>::new()).unwrap();
    let mut b = ChunkBatchBuilder::new(cfg);
    b.push_series(
        "up",
        [("job", "api"), ("region", "us-east")],
        [Sample::new(1_000, 1.0)],
    )
    .unwrap();
    let built = b.finish().unwrap();
    let (bytes, _) = write_vortex_bytes(&session, &built, CompressionPreset::Compact)
        .await
        .unwrap();
    let file = open_vortex_buffer(&session, bytes).unwrap();
    let decoded = read_chunks(&session, &file, built.batch.schema().as_ref()).await;
    assert_eq!(decoded.len(), 1);
    assert_eq!(
        decoded[0].labels,
        vec![
            ("job".to_owned(), "api".to_owned()),
            ("region".to_owned(), "us-east".to_owned()),
        ]
    );
}
