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

//! Benchmarks for K-way overlapping chunk merge and timestamp deduplication in `prometheus-vortex`.
//!
//! Recommended CLI invocation:
//! ```sh
//! mise run bench -p prometheus-vortex --bench merge -- -- -benchtime 500ms -count 6 | tee vortex_merge.txt
//! ```

use std::hint::black_box;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use benchfmt::{CountingAlloc, Suite};
use prometheus_schema::{ChunkBatchBuilder, STALE_NAN, Sample, SchemaConfig};
use prometheus_vortex::{
    ByteBuffer, CompressionPreset, default_session, merge_overlapping_batches,
    merge_overlapping_buffers, write_batch_bytes,
};

// All benchmarks execute on the calling thread (`merge_overlapping_buffers` drives an in-memory
// `ByteBuffer` workload via `Runtime::block_on` on a `current_thread` runtime), so `CountingAlloc`
// matches `AGENTS.md` without atomic overhead.
#[global_allocator]
static ALLOC: CountingAlloc = CountingAlloc::new();

const NUM_METRICS: usize = 50;
const BASE_TS_MS: i64 = 1_760_000_000_000;
const SCRAPE_INTERVAL_MS: i64 = 15_000;

struct Series {
    name: String,
    labels: Vec<(String, String)>,
}

/// Generates Kubernetes-like series with 10 or 11 labels (5 hot + 5-6 residual) across
/// [`NUM_METRICS`] metrics.
fn series_fixture(num_series: usize) -> Vec<Series> {
    (0..num_series)
        .map(|s| {
            let metric = s % NUM_METRICS;
            let target = s / NUM_METRICS;
            let mut labels = vec![
                ("cluster", "prod-eu-west-1".to_owned()),
                ("code", ["200", "404", "500"][target / 3 % 3].to_owned()),
                ("container", format!("ctr-{}", metric % 5)),
                ("endpoint", "http-metrics".to_owned()),
                ("instance", format!("10.0.0.{target}:8080")),
                ("job", format!("job-{}", metric % 8)),
                ("method", ["GET", "POST", "PUT"][target % 3].to_owned()),
                ("namespace", format!("ns-{}", target % 10)),
                ("pod", format!("api-server-7d9f8b6c5-{target:05x}")),
                ("service", format!("svc-{}", metric % 8)),
            ];
            if metric.is_multiple_of(4) {
                labels.push(("le", format!("0.{}", target % 12)));
            }
            Series {
                name: format!("app_subsystem_metric_{metric:03}_total"),
                labels: labels.into_iter().map(|(k, v)| (k.to_owned(), v)).collect(),
            }
        })
        .collect()
}

fn build_batch(
    config: &SchemaConfig,
    series: &[Series],
    start_ts_ms: i64,
    samples_per_series: usize,
    value_offset: f64,
    include_stale: bool,
) -> RecordBatch {
    let mut builder = ChunkBatchBuilder::new(config.clone());
    let mut samples = Vec::with_capacity(samples_per_series);
    for (idx, s) in series.iter().enumerate() {
        samples.clear();
        for i in 0..samples_per_series {
            let ts = start_ts_ms + (i as i64) * SCRAPE_INTERVAL_MS;
            let val = if include_stale && i + 1 == samples_per_series && idx.is_multiple_of(64) {
                STALE_NAN
            } else {
                value_offset + (idx % 100) as f64 + (i as f64) * 1.5
            };
            samples.push(Sample::new(ts, val));
        }
        builder
            .push_series(
                &s.name,
                s.labels.iter().map(|(k, v)| (k.as_str(), v.as_str())),
                samples.iter().copied(),
            )
            .expect("push series");
    }
    builder.finish().expect("finish batch").batch
}

/// Builds `k` chronologically disjoint parts for the same series set (fast path: strictly
/// increasing timestamps across inputs).
fn build_disjoint_parts(
    config: &SchemaConfig,
    series: &[Series],
    k: usize,
    samples_per_part: usize,
) -> Vec<RecordBatch> {
    (0..k)
        .map(|part| {
            let start_ts = BASE_TS_MS + (part * samples_per_part) as i64 * SCRAPE_INTERVAL_MS;
            build_batch(
                config,
                series,
                start_ts,
                samples_per_part,
                (part * 1000) as f64,
                part + 1 == k,
            )
        })
        .collect()
}

/// Builds `k` parts with overlapping boundary timestamps and one out-of-order late-arrival part,
/// exercising sort + last-writer-wins deduplication for every series.
fn build_overlapping_parts(
    config: &SchemaConfig,
    series: &[Series],
    k: usize,
    samples_per_part: usize,
) -> Vec<RecordBatch> {
    assert!(k >= 2 && samples_per_part >= 2);
    let step = samples_per_part - 1;
    let mut parts: Vec<RecordBatch> = (0..k)
        .map(|part| {
            let start_ts = BASE_TS_MS + (part * step) as i64 * SCRAPE_INTERVAL_MS;
            build_batch(
                config,
                series,
                start_ts,
                samples_per_part,
                (part * 1000) as f64,
                part + 1 == k,
            )
        })
        .collect();
    // Move the earliest window to the end so every series needs re-sorting as well as dedup.
    parts.rotate_left(1);
    parts
}

/// Builds `k` parts over a `series` universe where each part covers a sliding window of
/// `active_per_part` series, exercising sparse K-way heap churn.
fn build_churn_parts(
    config: &SchemaConfig,
    series: &[Series],
    k: usize,
    active_per_part: usize,
    samples_per_part: usize,
) -> Vec<RecordBatch> {
    let max_offset = series.len().saturating_sub(active_per_part);
    let stride = if k > 1 { max_offset / (k - 1) } else { 0 };
    (0..k)
        .map(|part| {
            let start = (part * stride).min(max_offset);
            let slice = &series[start..start + active_per_part];
            let start_ts = BASE_TS_MS + (part * samples_per_part) as i64 * SCRAPE_INTERVAL_MS;
            build_batch(
                config,
                slice,
                start_ts,
                samples_per_part,
                (part * 1000) as f64,
                false,
            )
        })
        .collect()
}

/// Total Arrow buffer memory across input `RecordBatch`es (used as `set_bytes` for batch merge).
fn arrow_input_bytes(batches: &[RecordBatch]) -> u64 {
    batches
        .iter()
        .map(|b| b.get_array_memory_size() as u64)
        .sum()
}

fn encode_vortex_buffers(
    rt: &tokio::runtime::Runtime,
    batches: &[RecordBatch],
    preset: CompressionPreset,
) -> Vec<(ByteBuffer, SchemaRef)> {
    let session = default_session();
    rt.block_on(async {
        let mut out = Vec::with_capacity(batches.len());
        for batch in batches {
            let buf = write_batch_bytes(&session, batch, preset)
                .await
                .expect("encode vortex fixture");
            out.push((buf, batch.schema()));
        }
        out
    })
}

fn main() {
    let config = SchemaConfig::default();
    let series_10k = series_fixture(10_000);
    let series_5k = &series_10k[..5_000];
    let series_2k = &series_10k[..2_000];

    // 1. In-memory Arrow K-way batch merge cases.
    let batch_cases: Vec<(&str, Vec<RecordBatch>, Option<usize>)> = vec![
        // 6 disjoint parts x 2 samples/part at 15s cadence, 10k series (chronological fast path).
        (
            "wal_to_l0_disjoint",
            build_disjoint_parts(&config, &series_10k, 6, 2),
            None,
        ),
        // 6 overlapping parts x 2 samples/part at 15s cadence (7 unique/series) + late arrival,
        // 10k series.
        (
            "wal_to_l0_overlap",
            build_overlapping_parts(&config, &series_10k, 6, 2),
            None,
        ),
        // 12 disjoint parts x 20 samples/part at 15s cadence (1h, 240 samples/series), 5k series,
        // split into 120-sample chunks.
        (
            "l0_to_l1_split",
            build_disjoint_parts(&config, series_5k, 12, 20),
            Some(120),
        ),
        // 24 disjoint-timestamp parts with overlapping active-series windows (2.5k active per part
        // across the 10k universe, 4 samples/part).
        (
            "churn_k24",
            build_churn_parts(&config, &series_10k, 24, 2_500, 4),
            None,
        ),
    ];

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime");
    let mut suite = Suite::from_env("prometheus-vortex").with_alloc(&ALLOC);

    for (case, parts, max_samples_per_chunk) in batch_cases {
        let bytes = arrow_input_bytes(&parts);
        suite = suite.bench(format!("MergeOverlappingBatches/case={case}"), move |b| {
            b.report_allocs();
            b.set_bytes(bytes);
            b.reset_timer();
            while b.keep_running() {
                black_box(
                    merge_overlapping_batches(&parts, max_samples_per_chunk)
                        .expect("merge batches"),
                );
            }
        });
    }

    // 2. End-to-end `.vortex` buffer merge cases (Vortex decode + K-way merge + Vortex encode).
    let vortex_parts = build_overlapping_parts(&config, series_2k, 6, 4);
    // Measure throughput against uncompressed Arrow input bytes so `MB/s` stays comparable across
    // compression presets and against `MergeOverlappingBatches`.
    let vortex_input_bytes = arrow_input_bytes(&vortex_parts);

    for preset in [CompressionPreset::Compact, CompressionPreset::Default] {
        let buffers = encode_vortex_buffers(&rt, &vortex_parts, preset);
        let session = default_session();
        // Call `Runtime::block_on` rather than `Handle::block_on`: on a `current_thread` runtime,
        // `Handle::block_on` does not drive tasks spawned by Vortex and would deadlock.
        let rt_ref = &rt;
        suite = suite.bench(
            format!(
                "MergeOverlappingBuffers/case=overlap_2k_k6/preset={}",
                preset.as_str()
            ),
            move |b| {
                b.report_allocs();
                b.set_bytes(vortex_input_bytes);
                b.reset_timer();
                while b.keep_running() {
                    black_box(
                        rt_ref
                            .block_on(merge_overlapping_buffers(&session, &buffers, None, preset))
                            .expect("merge buffers"),
                    );
                }
            },
        );
    }

    suite.run();
}
