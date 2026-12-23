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

//! Benchmarks for `ChunkBatchBuilder` and `SeriesBatchBuilder`, from raw label and sample slices to a
//! finished batch.
//!
//! Recommended CLI invocation:
//! ```sh
//! mise run bench -p prometheus-schema --bench builder -- -- -benchtime 500ms -count 6 | tee schema.txt
//! ```

use std::hint::black_box;

use benchfmt::{CountingAlloc, Suite};
use prometheus_schema::{ChunkBatchBuilder, Sample, SchemaConfig, SeriesBatchBuilder};

#[global_allocator]
static ALLOC: CountingAlloc = CountingAlloc::new();

const NUM_SERIES: usize = 10_000;
const NUM_METRICS: usize = 50;

struct Series {
    name: String,
    labels: Vec<(String, String)>,
}

/// Kubernetes-like series with 10 or 11 labels across [`NUM_METRICS`] metrics.
///
/// `unique_label_names` adds a differently named label to every series, the worst case for sharing
/// Variant metadata between rows.
fn series_fixture(unique_label_names: bool) -> Vec<Series> {
    (0..NUM_SERIES)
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
            let mut labels: Vec<(String, String)> =
                labels.into_iter().map(|(k, v)| (k.to_owned(), v)).collect();
            if unique_label_names {
                labels.push((format!("label_{s}"), "x".to_owned()));
            }
            Series {
                name: format!("app_subsystem_metric_{metric:03}_total"),
                labels,
            }
        })
        .collect()
}

/// Bytes of raw input per iteration: names, label names and values, and samples.
fn input_bytes(series: &[Series], num_samples: usize) -> u64 {
    let sample_bytes = num_samples * size_of::<Sample>();
    series
        .iter()
        .map(|s| {
            let labels: usize = s.labels.iter().map(|(k, v)| k.len() + v.len()).sum();
            (s.name.len() + labels + sample_bytes) as u64
        })
        .sum()
}

fn push_all(config: &SchemaConfig, series: &[Series], samples: &[Sample]) -> ChunkBatchBuilder {
    let mut builder = ChunkBatchBuilder::new(config.clone());
    for s in series {
        builder
            .push_series(
                &s.name,
                s.labels.iter().map(|(k, v)| (k.as_str(), v.as_str())),
                samples.iter().copied(),
            )
            .expect("push series");
    }
    builder
}

fn main() {
    let shared = series_fixture(false);
    let unique = series_fixture(true);
    let mut suite = Suite::from_env("prometheus-schema").with_alloc(&ALLOC);

    for (case, series, num_samples, chunk_cap) in [
        ("l0_1m", &shared, 4usize, None),
        ("l1_2h", &shared, 480, None),
        ("l1_2h_split", &shared, 480, Some(120)),
        ("unique_label_names", &unique, 4, None),
    ] {
        let config = SchemaConfig::default()
            .with_max_samples_per_chunk(chunk_cap)
            .expect("config");
        let samples: Vec<Sample> = (0..num_samples)
            .map(|i| Sample::new(1_760_000_000_000 + i as i64 * 15_000, i as f64 * 3.0))
            .collect();
        let bytes = input_bytes(series, num_samples);

        // `finish` consumes the builder, so `op=build` includes pushing. Subtract `op=push` to
        // estimate `finish` alone.
        for finish in [false, true] {
            let op = if finish { "build" } else { "push" };
            let config = config.clone();
            let samples = samples.clone();
            suite = suite.bench(format!("ChunkBatchBuilder/case={case}/op={op}"), move |b| {
                b.report_allocs();
                b.set_bytes(bytes);
                b.reset_timer();
                while b.keep_running() {
                    let builder = push_all(&config, series, &samples);
                    if finish {
                        black_box(builder.finish().expect("finish batch"));
                    } else {
                        black_box(builder);
                    }
                }
            });
        }

        // Includes filling the sample columns.
        suite = suite.bench(
            format!("SeriesBatchBuilder/case={case}/op=build"),
            move |b| {
                b.report_allocs();
                b.set_bytes(bytes);
                b.reset_timer();
                while b.keep_running() {
                    let mut builder = SeriesBatchBuilder::new(config.clone());
                    for s in series {
                        let labels = s.labels.iter().map(|(k, v)| (k.as_str(), v.as_str()));
                        builder.push(&s.name, labels).expect("push series");
                    }
                    let sorted = builder.sort().expect("sort series");
                    let lengths = vec![samples.len(); series.len()];
                    let total = samples.len() * series.len();
                    let mut timestamps = Vec::with_capacity(total);
                    let mut values = Vec::with_capacity(total);
                    for _ in sorted.order() {
                        timestamps.extend(samples.iter().map(|s| s.timestamp_ms));
                        values.extend(samples.iter().map(|s| s.value));
                    }
                    let built = sorted.build(&lengths, timestamps, values);
                    black_box(built.expect("build batch"));
                }
            },
        );
    }

    suite.run();
}
