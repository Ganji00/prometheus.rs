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

//! Benchmarks for Remote Write 2.0 decompression and direct-to-Arrow decoding.
//!
//! Recommended CLI invocation:
//! ```sh
//! mise run bench -p prometheus-ingest --bench rw2_decode -- -- \
//!   -bench '^Rw2Decode' -benchtime 500ms -count 6 -benchmem | tee rw2_decode.txt
//! ```

use std::collections::HashMap;
use std::hint::black_box;

use benchfmt::{CountingAlloc, Suite};
use prometheus_ingest::proto::write_v2;
use prometheus_ingest::{Compression, IngestConfig, Rw2Config, Rw2Decoder};
use prost::Message;

#[global_allocator]
static ALLOC: CountingAlloc = CountingAlloc::new();

fn build_synthetic_rw2_request(num_series: usize, samples_per_series: usize) -> write_v2::Request {
    let mut symbols = vec![String::new()];
    let mut sym_map: HashMap<String, u32> = HashMap::new();
    sym_map.insert(String::new(), 0);

    let mut intern = |s: &str| -> u32 {
        if let Some(&id) = sym_map.get(s) {
            return id;
        }
        let id = symbols.len() as u32;
        symbols.push(s.to_owned());
        sym_map.insert(s.to_owned(), id);
        id
    };

    let k_name = intern("__name__");
    let k_job = intern("job");
    let k_ns = intern("namespace");
    let k_pod = intern("pod");
    let k_method = intern("method");
    let k_status = intern("status");
    let k_replica = intern("replica");

    let metrics = [
        intern("http_requests_total"),
        intern("http_request_duration_seconds_sum"),
        intern("process_cpu_seconds_total"),
        intern("go_memstats_alloc_bytes"),
    ];
    let jobs = [intern("api"), intern("checkout"), intern("billing")];
    let namespaces = [intern("prod-us"), intern("prod-eu")];
    let methods = [intern("GET"), intern("POST"), intern("PUT")];
    let statuses = [intern("200"), intern("201"), intern("500")];
    let replicas = [intern("ha-0"), intern("ha-1")];

    let mut timeseries = Vec::with_capacity(num_series);
    for i in 0..num_series {
        let pod_val = intern(&format!("pod-{i:05}"));
        // Sorted label keys: __name__, job, method, namespace, pod, replica, status.
        let labels_refs = vec![
            k_name,
            metrics[i % metrics.len()],
            k_job,
            jobs[i % jobs.len()],
            k_method,
            methods[i % methods.len()],
            k_ns,
            namespaces[i % namespaces.len()],
            k_pod,
            pod_val,
            k_replica,
            replicas[i % replicas.len()],
            k_status,
            statuses[i % statuses.len()],
        ];
        let mut samples = Vec::with_capacity(samples_per_series);
        for s in 0..samples_per_series {
            samples.push(write_v2::Sample {
                value: (i as f64) * 1.25 + (s as f64),
                timestamp: 1_700_000_000_000 + (s as i64) * 15_000,
                start_timestamp: 1_699_999_000_000,
            });
        }
        timeseries.push(write_v2::TimeSeries {
            labels_refs,
            samples,
            ..Default::default()
        });
    }

    write_v2::Request {
        symbols,
        timeseries,
    }
}

fn bench_config() -> Rw2Config {
    Rw2Config::default().with_ingest(
        IngestConfig::default()
            .with_replica_labels(["replica"])
            .unwrap(),
    )
}

fn main() {
    let mut suite = Suite::from_env("prometheus-ingest").with_alloc(&ALLOC);

    for &(num_series, samples_per_series) in &[(100usize, 1usize), (1_000, 1), (1_000, 4)] {
        let req = build_synthetic_rw2_request(num_series, samples_per_series);
        let raw = req.encode_to_vec();
        let raw_len = raw.len() as u64;
        let snappy = snap::raw::Encoder::new().compress_vec(&raw).unwrap();
        let zstd = ruzstd::encoding::compress_to_vec(
            raw.as_slice(),
            ruzstd::encoding::CompressionLevel::Fastest,
        );

        let req_bench_name =
            format!("Rw2DecodeRequest/series={num_series}/samples_per_series={samples_per_series}");
        suite = suite.bench(&req_bench_name, move |b| {
            let mut decoder = Rw2Decoder::new(bench_config());
            black_box(decoder.decode_request(black_box(&req)).unwrap());
            b.set_bytes(raw_len);
            b.report_allocs();
            b.reset_timer();
            while b.keep_running() {
                let out = decoder.decode_request(black_box(&req)).unwrap();
                black_box(out);
            }
        });

        let raw_bench_name = format!(
            "Rw2Decode/encoding=none/series={num_series}/samples_per_series={samples_per_series}"
        );
        suite = suite.bench(&raw_bench_name, move |b| {
            let mut decoder = Rw2Decoder::new(bench_config());
            // Warm reusable scratch buffers once so timed iterations measure steady-state cost.
            black_box(decoder.decode_protobuf(black_box(&raw)).unwrap());
            b.set_bytes(raw_len);
            b.report_allocs();
            b.reset_timer();
            while b.keep_running() {
                let out = decoder.decode_protobuf(black_box(&raw)).unwrap();
                black_box(out);
            }
        });

        for (enc_name, encoding, payload) in [
            ("snappy", Compression::Snappy, snappy),
            ("zstd", Compression::Zstd, zstd),
        ] {
            let bench_name = format!(
                "Rw2Decode/encoding={enc_name}/series={num_series}/samples_per_series={samples_per_series}"
            );
            suite = suite.bench(&bench_name, move |b| {
                let mut decoder = Rw2Decoder::new(bench_config());
                // Warm reusable scratch buffers once so timed iterations measure steady-state cost.
                black_box(
                    decoder
                        .decode_compressed(encoding, black_box(&payload))
                        .unwrap(),
                );
                // Measure throughput in decoded protobuf bytes so none, snappy, and zstd MB/s are
                // directly comparable.
                b.set_bytes(raw_len);
                b.report_allocs();
                b.reset_timer();
                while b.keep_running() {
                    let out = decoder
                        .decode_compressed(encoding, black_box(&payload))
                        .unwrap();
                    black_box(out);
                }
            });
        }
    }

    suite.run();
}
