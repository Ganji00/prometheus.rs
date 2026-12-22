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

//! Benchmarks for `MemTable`: registering series, appending and committing samples, and building
//! batches.
//!
//! Recommended CLI invocation:
//! ```sh
//! mise run bench -p prometheus-storage --bench mem_table -- -- -benchtime 500ms -count 6 | tee mem_table.txt
//! ```

use std::hint::black_box;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use arrow_array::types::Int32Type;
use arrow_array::{
    ArrayRef, DictionaryArray, Float64Array, RecordBatch, StringViewArray,
    TimestampMillisecondArray,
};
use benchfmt::{ProcessAlloc, Suite};
use prometheus_schema::{ChunkBatchBuilder, Sample, SchemaConfig};
use prometheus_storage::{BatchLayout, Limits, MemTable, MetricName, SeriesRef};

// Counts all threads, because `Register` and `Commit` allocate on spawned ones.
#[global_allocator]
static ALLOC: ProcessAlloc = ProcessAlloc::new();

const NUM_SERIES: usize = 100_000;
const NUM_METRICS: usize = 50;
/// Samples committed per `Commit` iteration, over all threads.
const COMMIT_SAMPLES: usize = 1 << 20;
const THREADS: [usize; 3] = [1, 4, 8];

const LIMITS: Limits =
    Limits::new(64 << 20, 2 << 20, 128 << 20).with_series_idle_timeout(Duration::from_secs(900));

fn new_table() -> MemTable {
    MemTable::new(SchemaConfig::default(), LIMITS)
}

struct Series {
    name: String,
    labels: Vec<(&'static str, String)>,
}

impl Series {
    fn register(&self, table: &MemTable) -> SeriesRef {
        let labels = self.labels.iter().map(|(k, v)| (*k, v.as_str()));
        table.register(&self.name, labels).expect("register series")
    }
}

/// Kubernetes-like series with 10 sorted labels across [`NUM_METRICS`] metrics.
fn series_fixture() -> Vec<Series> {
    (0..NUM_SERIES)
        .map(|s| {
            let metric = s % NUM_METRICS;
            let target = s / NUM_METRICS;
            Series {
                name: format!("app_subsystem_metric_{metric:03}_total"),
                labels: vec![
                    ("cluster", "prod-eu-west-1".to_owned()),
                    ("code", ["200", "404", "500"][target / 3 % 3].to_owned()),
                    ("container", format!("ctr-{}", metric % 5)),
                    ("endpoint", "http-metrics".to_owned()),
                    (
                        "instance",
                        format!("10.0.{}.{}:8080", target / 256, target % 256),
                    ),
                    ("job", format!("job-{}", metric % 8)),
                    ("method", ["GET", "POST", "PUT"][target % 3].to_owned()),
                    ("namespace", format!("ns-{}", target % 10)),
                    ("pod", format!("api-server-7d9f8b6c5-{target:05x}")),
                    ("service", format!("svc-{}", metric % 8)),
                ],
            }
        })
        .collect()
}

/// Registers `series` split over `threads` threads.
fn register_all(table: &MemTable, series: &[Series], threads: usize) {
    thread::scope(|scope| {
        for part in series.chunks(series.len().div_ceil(threads)) {
            scope.spawn(move || {
                for s in part {
                    black_box(s.register(table));
                }
            });
        }
    });
}

/// Commits `samples` samples in appenders of `batch` samples each.
fn commit_all(table: &MemTable, refs: &[SeriesRef], batch: usize, samples: usize) {
    for first in (0..samples).step_by(batch) {
        let mut appender = table.appender();
        for i in first..(first + batch).min(samples) {
            let sample = Sample::new(1_760_000_000_000 + i as i64, i as f64);
            appender
                .append(refs[i % refs.len()], sample)
                .expect("append sample");
        }
        appender.commit();
    }
}

/// Batch with one row per sample, sorted by series, with names and labels as columns.
fn arrow_batch(series: &[Series], samples_per_series: usize, dictionary: bool) -> RecordBatch {
    let strings = |value: fn(&Series, usize) -> &str, column: usize| -> ArrayRef {
        let rows = series
            .iter()
            .flat_map(|s| std::iter::repeat_n(value(s, column), samples_per_series));
        if dictionary {
            Arc::new(rows.collect::<DictionaryArray<Int32Type>>())
        } else {
            Arc::new(StringViewArray::from_iter_values(rows))
        }
    };
    let rows = series.len() * samples_per_series;
    let timestamps = (0..rows).map(|row| (row % samples_per_series) as i64);
    let mut columns = vec![
        (
            "timestamp",
            Arc::new(TimestampMillisecondArray::from_iter_values(timestamps)) as ArrayRef,
        ),
        ("value", Arc::new(Float64Array::from(vec![1.0; rows]))),
        ("name", strings(|s, _| &s.name, 0)),
    ];
    for (i, (label, _)) in series[0].labels.iter().enumerate() {
        columns.push((label, strings(|s, i| &s.labels[i].1, i)));
    }
    RecordBatch::try_from_iter(columns).expect("build input batch")
}

/// Canonical `chunk_hot_variant_v1` batch with one row per series.
fn chunk_batch(series: &[Series], samples_per_series: usize) -> RecordBatch {
    let mut builder = ChunkBatchBuilder::new(SchemaConfig::default());
    for s in series {
        let labels = s.labels.iter().map(|(k, v)| (*k, v.as_str()));
        let samples = (0..samples_per_series).map(|ts| Sample::new(ts as i64, 1.0));
        builder
            .push_series(&s.name, labels, samples)
            .expect("push series");
    }
    builder.finish().expect("build chunk batch").batch
}

fn main() {
    let series = series_fixture();
    let series = series.as_slice();
    let mut suite = Suite::from_env("prometheus-storage").with_alloc(&ALLOC);

    // One op is one pass over all series.
    for threads in THREADS {
        suite = suite.bench(
            format!("Register/series=100k/case=new/threads={threads}"),
            move |b| {
                b.report_allocs();
                b.reset_timer();
                while b.keep_running() {
                    let table = new_table();
                    register_all(&table, series, threads);
                }
            },
        );
        suite = suite.bench(
            format!("Register/series=100k/case=existing/threads={threads}"),
            move |b| {
                let table = new_table();
                register_all(&table, series, 1);
                b.report_allocs();
                b.reset_timer();
                while b.keep_running() {
                    register_all(&table, series, threads);
                }
            },
        );
    }

    // One op is staging and committing `COMMIT_SAMPLES` samples to a new table.
    for batch in [1, 100, 10_000] {
        for threads in THREADS {
            suite = suite.bench(
                format!("Commit/samples=1Mi/batch={batch}/threads={threads}"),
                move |b| {
                    b.report_allocs();
                    b.set_bytes((COMMIT_SAMPLES * size_of::<Sample>()) as u64);
                    b.reset_timer();
                    while b.keep_running() {
                        let table = new_table();
                        let refs: Vec<_> =
                            series[..100].iter().map(|s| s.register(&table)).collect();
                        thread::scope(|scope| {
                            for _ in 0..threads {
                                scope.spawn(|| {
                                    commit_all(&table, &refs, batch, COMMIT_SAMPLES / threads);
                                });
                            }
                        });
                        assert_eq!(table.len(), COMMIT_SAMPLES);
                    }
                },
            );
        }
    }

    // One op is staging 10k rows, from columns that need no lookups or from a batch.
    suite = suite.bench("AppendColumns/rows=10k", move |b| {
        let table = new_table();
        let refs: Vec<_> = series[..10_000]
            .iter()
            .map(|s| s.register(&table))
            .collect();
        let (timestamps, values) = (vec![1; refs.len()], vec![1.0; refs.len()]);
        b.report_allocs();
        b.set_bytes((refs.len() * size_of::<Sample>()) as u64);
        b.reset_timer();
        while b.keep_running() {
            let mut appender = table.appender();
            appender
                .append_columns(&refs, &timestamps, &values)
                .expect("append columns");
            appender.rollback();
        }
    });
    for (kind, dictionary) in [("dictionary", true), ("utf8view", false)] {
        for per_series in [1, 10, 100] {
            suite = suite.bench(
                format!("AppendBatch/rows=10k/labels={kind}/samples_per_series={per_series}"),
                move |b| {
                    // Register the series up front: `rollback` keeps them, so otherwise only the
                    // first iteration would pay for registering.
                    let table = new_table();
                    register_all(&table, &series[..10_000 / per_series], 1);
                    let batch = arrow_batch(&series[..10_000 / per_series], per_series, dictionary);
                    let name = MetricName::Column("name".to_owned());
                    let layout = BatchLayout::new(name, "timestamp", "value");
                    b.report_allocs();
                    b.set_bytes((batch.num_rows() * size_of::<Sample>()) as u64);
                    b.reset_timer();
                    while b.keep_running() {
                        let mut appender = table.appender();
                        appender
                            .append_batch(&batch, &layout)
                            .expect("append batch");
                        appender.rollback();
                    }
                },
            );
        }
    }
    for per_series in [1, 10, 100] {
        suite = suite.bench(
            format!("AppendChunkBatch/samples=10k/samples_per_series={per_series}"),
            move |b| {
                // Register the series up front, as for `AppendBatch`.
                let table = new_table();
                register_all(&table, &series[..10_000 / per_series], 1);
                let batch = chunk_batch(&series[..10_000 / per_series], per_series);
                b.report_allocs();
                b.set_bytes((10_000 * size_of::<Sample>()) as u64);
                b.reset_timer();
                while b.keep_running() {
                    let mut appender = table.appender();
                    appender
                        .append_chunk_batch(&batch)
                        .expect("append chunk batch");
                    appender.rollback();
                }
            },
        );
    }

    for per_series in [1, 10] {
        suite = suite.bench(
            format!("Snapshot/series=100k/samples_per_series={per_series}"),
            move |b| {
                let table = new_table();
                let refs: Vec<_> = series.iter().map(|s| s.register(&table)).collect();
                let samples = NUM_SERIES * per_series;
                commit_all(&table, &refs, 10_000, samples);
                b.report_allocs();
                b.set_bytes((samples * size_of::<Sample>()) as u64);
                b.reset_timer();
                while b.keep_running() {
                    for table in table.snapshot() {
                        black_box(table.build().expect("build batch"));
                    }
                }
            },
        );
    }

    // One op is registering a series, flushing one sample of it, and evicting it again, in a table that
    // held `spike` other series before.
    for spike in [0, NUM_SERIES] {
        suite = suite.bench(format!("Flush/series=1/spike={spike}"), move |b| {
            let mut limits = LIMITS;
            limits.series_idle_timeout = Duration::ZERO;
            let table = MemTable::new(SchemaConfig::default(), limits);
            for s in &series[..spike] {
                s.register(&table);
            }
            // Evicts the series.
            table.rotate();
            b.report_allocs();
            b.reset_timer();
            while b.keep_running() {
                let up = series[0].register(&table);
                commit_all(&table, &[up], 1, 1);
                table.rotate();
                let sealed = table.next_flush().expect("a sealed table");
                black_box(sealed.build().expect("build batch"));
                sealed.finish();
            }
        });
    }

    suite.run();
}
