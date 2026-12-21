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

//! Tests for canonical `chunk_hot_variant_v1` ingestion into `MemTable` and idle registry
//! shrinking after cardinality spikes.

use std::sync::Arc;
use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, TimestampMillisecondType};
use arrow_array::{ArrayRef, Float64Array, RecordBatch, StringArray};
use prometheus_schema::{
    COL_SAMPLES, ChunkBatchBuilder, STALE_NAN, STALE_NAN_BITS, Sample, SchemaConfig,
    hot_variant_schema,
};
use prometheus_storage::{Error, Limits, MemTable};

fn default_limits() -> Limits {
    Limits {
        max_sample_bytes: 4 << 20,
        max_table_samples: 65_536,
        max_series_bytes: 4 << 20,
        series_idle_timeout: Duration::from_secs(60),
    }
}

#[test]
fn append_chunk_batch_round_trips_hot_and_residual_labels_and_stale_nan() {
    let cfg = SchemaConfig::default();
    let mut b1 = ChunkBatchBuilder::new(cfg.clone());
    b1.push_series(
        "http_requests_total",
        [
            ("job", "api"),
            ("namespace", "prod"),
            ("handler", "/v1/write"),
            ("status", "200"),
        ],
        [Sample::new(1_000, 10.0), Sample::new(2_000, 20.0)],
    )
    .unwrap();
    b1.push_series(
        "up",
        [("job", "api"), ("instance", "a:9090")],
        [Sample::new(1_000, 1.0)],
    )
    .unwrap();
    let batch1 = b1.finish().unwrap();

    let mut b2 = ChunkBatchBuilder::new(cfg.clone());
    b2.push_series(
        "http_requests_total",
        [
            ("job", "api"),
            ("namespace", "prod"),
            ("handler", "/v1/write"),
            ("status", "200"),
        ],
        [Sample::new(2_000, 25.0), Sample::new(3_000, STALE_NAN)],
    )
    .unwrap();
    let batch2 = b2.finish().unwrap();

    let table = MemTable::new(cfg.clone(), default_limits());
    let mut app = table.appender();
    assert_eq!(app.append_chunk_batch(&batch1.batch).unwrap(), 3);
    assert_eq!(app.append_chunk_batch(&batch2.batch).unwrap(), 2);
    app.commit();

    assert!(table.rotate());
    let sealed = table.next_flush().unwrap();
    let built = sealed.build().unwrap();
    sealed.finish();

    let mut expected = ChunkBatchBuilder::new(cfg);
    expected
        .push_series(
            "http_requests_total",
            [
                ("job", "api"),
                ("namespace", "prod"),
                ("handler", "/v1/write"),
                ("status", "200"),
            ],
            [
                Sample::new(1_000, 10.0),
                Sample::new(2_000, 25.0),
                Sample::new(3_000, STALE_NAN),
            ],
        )
        .unwrap();
    expected
        .push_series(
            "up",
            [("job", "api"), ("instance", "a:9090")],
            [Sample::new(1_000, 1.0)],
        )
        .unwrap();
    let expected = expected.finish().unwrap();

    assert_eq!(built.meta, expected.meta);
    assert_eq!(built.batch.num_rows(), 2);

    let samples = built
        .batch
        .column_by_name(COL_SAMPLES)
        .unwrap()
        .as_list::<i32>();
    let inner = samples.values().as_struct();
    let ts = inner
        .column(0)
        .as_primitive::<TimestampMillisecondType>()
        .values();
    let vals = inner.column(1).as_primitive::<Float64Type>().values();
    assert_eq!(ts.as_ref(), &[1_000, 2_000, 3_000, 1_000]);
    assert_eq!(vals[0], 10.0);
    assert_eq!(vals[1], 25.0);
    assert_eq!(vals[2].to_bits(), STALE_NAN_BITS);
    assert_eq!(vals[3], 1.0);
}

#[test]
fn append_chunk_batch_handles_unshredded_empty_and_rejects_invalid_schema() {
    let cfg = SchemaConfig::new(Vec::<String>::new()).unwrap();
    let mut b = ChunkBatchBuilder::new(cfg.clone());
    b.push_series("cpu", [("host", "n1")], [Sample::new(100, 0.5)])
        .unwrap();
    let built = b.finish().unwrap();

    let table = MemTable::new(cfg.clone(), default_limits());
    let mut app = table.appender();
    let empty = RecordBatch::new_empty(hot_variant_schema(&cfg));
    assert_eq!(app.append_chunk_batch(&empty).unwrap(), 0);
    assert_eq!(app.append_chunk_batch(&built.batch).unwrap(), 1);
    app.commit();
    assert_eq!(table.len(), 1);

    // Non-canonical Arrow batch is rejected with Schema error.
    let wrong = RecordBatch::try_from_iter([
        ("host", Arc::new(StringArray::from(vec!["a"])) as ArrayRef),
        ("val", Arc::new(Float64Array::from(vec![1.0])) as ArrayRef),
    ])
    .unwrap();
    let mut app = table.appender();
    assert!(matches!(
        app.append_chunk_batch(&wrong),
        Err(Error::Schema(_))
    ));
}

#[test]
fn idle_registry_shrinks_after_churn_and_invalidates_stale_refs() {
    let limits = Limits {
        max_sample_bytes: 4 << 20,
        max_table_samples: 65_536,
        max_series_bytes: 512 << 10,
        series_idle_timeout: Duration::ZERO,
    };
    let table = MemTable::new(SchemaConfig::default(), limits);

    // Register a burst of 400 series, commit one sample each, and record the peak series bytes.
    let mut old_refs = Vec::with_capacity(400);
    {
        let mut app = table.appender();
        for i in 0..400usize {
            let inst = format!("pod-{i:04}");
            let r = table.register("up", [("instance", inst.as_str())]).unwrap();
            old_refs.push(r);
            app.append(r, Sample::new(1_000, 1.0)).unwrap();
        }
        app.commit();
    }
    let peak_bytes = table.series_bytes();
    assert!(
        peak_bytes > 400 * 256,
        "expected peak bytes > 400 * 256, got {peak_bytes}"
    );

    // Flush the batch, then run two idle rotations: first retires, second frees & shrinks.
    assert!(table.rotate());
    let sealed = table.next_flush().unwrap();
    let _ = sealed.build().unwrap();
    sealed.finish();
    assert!(!table.rotate());
    assert!(!table.rotate());

    let shrunk_bytes = table.series_bytes();
    // Only the permanent SlotStates budget (8 bytes/slot = 3,200 bytes) should remain.
    assert!(
        shrunk_bytes <= 400 * 8,
        "expected shrunk series_bytes <= {}, got {shrunk_bytes} (peak was {peak_bytes})",
        400 * 8
    );

    // Every pre-eviction SeriesRef must still fail lock-free check with UnknownSeries.
    let mut app = table.appender();
    for r in old_refs {
        assert!(matches!(
            app.append(r, Sample::new(2_000, 1.0)),
            Err(Error::UnknownSeries)
        ));
    }

    // Re-registering a fresh burst of 400 new series reuses the reclaimed budget cleanly.
    for i in 400..800usize {
        let inst = format!("pod-{i:04}");
        let r = table.register("up", [("instance", inst.as_str())]).unwrap();
        app.append(r, Sample::new(2_000, 1.0)).unwrap();
    }
    app.commit();
    assert_eq!(table.len(), 400);
}
