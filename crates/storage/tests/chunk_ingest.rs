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
use arrow_array::{
    Array, ArrayRef, BinaryArray, BinaryViewArray, Float64Array, ListArray, RecordBatch,
    StringArray, StringViewArray, StructArray,
};
use arrow_buffer::OffsetBuffer;
use arrow_schema::{DataType, Field, Fields, Schema};
use prometheus_schema::{
    COL_LABELS, COL_NAME, COL_SAMPLES, ChunkBatchBuilder, STALE_NAN, STALE_NAN_BITS, Sample,
    SchemaConfig, hot_variant_schema,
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

    // Malformed shredded hot-label fallback (`Binary` instead of `BinaryView`) must return an error
    // rather than panicking when casting.
    let hot_cfg = SchemaConfig::new(["job"]).unwrap();
    let mut hb = ChunkBatchBuilder::new(hot_cfg.clone());
    hb.push_series("up", [("job", "api")], [Sample::new(100, 1.0)])
        .unwrap();
    let good = hb.finish().unwrap().batch;
    let labels_idx = good.schema().index_of(COL_LABELS).unwrap();
    let labels_arr = good.column(labels_idx).as_struct();
    let typed_arr = labels_arr
        .column_by_name("typed_value")
        .unwrap()
        .as_struct();
    let job_arr = typed_arr.column_by_name("job").unwrap().as_struct();
    let bad_job_fields = Fields::from(vec![
        Field::new("value", DataType::Binary, true),
        Field::new("typed_value", DataType::Utf8View, true),
    ]);
    let bad_job = StructArray::try_new(
        bad_job_fields.clone(),
        vec![
            Arc::new(BinaryArray::from(vec![None::<&[u8]>])) as ArrayRef,
            Arc::clone(job_arr.column_by_name("typed_value").unwrap()),
        ],
        None,
    )
    .unwrap();
    let bad_typed_fields = Fields::from(vec![Field::new(
        "job",
        DataType::Struct(bad_job_fields),
        false,
    )]);
    let bad_typed =
        StructArray::try_new(bad_typed_fields.clone(), vec![Arc::new(bad_job)], None).unwrap();
    let bad_labels_fields = Fields::from(vec![
        Field::new("metadata", DataType::BinaryView, false),
        Field::new("value", DataType::BinaryView, true),
        Field::new("typed_value", DataType::Struct(bad_typed_fields), true),
    ]);
    let bad_labels = StructArray::try_new(
        bad_labels_fields.clone(),
        vec![
            Arc::clone(labels_arr.column_by_name("metadata").unwrap()),
            Arc::clone(labels_arr.column_by_name("value").unwrap()),
            Arc::new(bad_typed),
        ],
        None,
    )
    .unwrap();
    let mut fields: Vec<Field> = good
        .schema()
        .fields()
        .iter()
        .map(|f| f.as_ref().clone())
        .collect();
    fields[labels_idx] = Field::new(COL_LABELS, DataType::Struct(bad_labels_fields), false)
        .with_metadata(fields[labels_idx].metadata().clone());
    let mut cols = good.columns().to_vec();
    cols[labels_idx] = Arc::new(bad_labels);
    let bad_batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).unwrap();
    let hot_table = MemTable::new(hot_cfg, default_limits());
    let mut hot_app = hot_table.appender();
    assert!(matches!(
        hot_app.append_chunk_batch(&bad_batch),
        Err(Error::Schema(_))
    ));
}

#[test]
fn append_chunk_batch_handles_sliced_batches_and_empty_sample_rows() {
    let cfg = SchemaConfig::default();
    let mut b = ChunkBatchBuilder::new(cfg.clone());
    b.push_series(
        "m",
        [("job", "a")],
        [Sample::new(1, 1.0), Sample::new(2, 2.0)],
    )
    .unwrap();
    b.push_series("m", [("job", "b")], [Sample::new(3, 3.0)])
        .unwrap();
    b.push_series("m", [("job", "c")], [Sample::new(4, 4.0)])
        .unwrap();
    let batch = b.finish().unwrap().batch;

    // Sliced batch starts at a non-zero offset inside the flat sample arrays.
    let table = MemTable::new(cfg.clone(), default_limits());
    let mut app = table.appender();
    assert_eq!(app.append_chunk_batch(&batch.slice(1, 1)).unwrap(), 1);
    app.commit();
    assert!(table.rotate());
    let built = table.next_flush().unwrap().build().unwrap();
    assert_eq!(built.batch.num_rows(), 1);
    let inner = built
        .batch
        .column_by_name(COL_SAMPLES)
        .unwrap()
        .as_list::<i32>()
        .values()
        .as_struct();
    assert_eq!(
        inner
            .column(0)
            .as_primitive::<TimestampMillisecondType>()
            .values()
            .as_ref(),
        &[3]
    );

    // Replace the `samples` list with an empty middle row (`[0, 2, 2, 4]`) to verify skipping it
    // preserves the remaining rows and sample slices.
    let samples_idx = batch.schema().index_of(COL_SAMPLES).unwrap();
    let orig_list = batch.column(samples_idx).as_list::<i32>();
    let DataType::List(item_field) = orig_list.data_type().clone() else {
        unreachable!();
    };
    let with_empty_row = ListArray::try_new(
        item_field,
        OffsetBuffer::new(vec![0i32, 2, 2, 4].into()),
        Arc::clone(orig_list.values()),
        None,
    )
    .unwrap();
    let mut cols = batch.columns().to_vec();
    cols[samples_idx] = Arc::new(with_empty_row);
    let gapped = RecordBatch::try_new(batch.schema(), cols).unwrap();

    let table2 = MemTable::new(cfg, default_limits());
    let mut app2 = table2.appender();
    assert_eq!(app2.append_chunk_batch(&gapped).unwrap(), 4);
    app2.commit();
    assert!(table2.rotate());
    let built2 = table2.next_flush().unwrap().build().unwrap();
    assert_eq!(built2.batch.num_rows(), 2);
    let inner2 = built2
        .batch
        .column_by_name(COL_SAMPLES)
        .unwrap()
        .as_list::<i32>()
        .values()
        .as_struct();
    assert_eq!(
        inner2
            .column(0)
            .as_primitive::<TimestampMillisecondType>()
            .values()
            .as_ref(),
        &[1, 2, 3, 4]
    );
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

#[test]
fn append_chunk_batch_rejected_for_limits_registers_no_series() {
    let cfg = SchemaConfig::default();

    // `AppenderFull`: table holds at most one segment (1024 samples); a 1025-sample batch must
    // fail before registering any of its series.
    let appender_limited = MemTable::new(
        cfg.clone(),
        Limits {
            max_table_samples: 1024,
            ..default_limits()
        },
    );
    let make_batch = |samples_per_row: usize| {
        let mut b = ChunkBatchBuilder::new(cfg.clone());
        for row in 0..2 {
            let job = format!("job-{row}");
            let samples = (0..samples_per_row).map(|i| Sample::new(i as i64, 1.0));
            b.push_series("up", [("job", job.as_str()), ("extra", "v")], samples)
                .unwrap();
        }
        b.finish().unwrap().batch
    };
    let mut app = appender_limited.appender();
    assert!(matches!(
        app.append_chunk_batch(&make_batch(513)),
        Err(Error::AppenderFull)
    ));
    assert_eq!(
        (
            appender_limited.series_bytes(),
            appender_limited.sample_bytes()
        ),
        (0, 0)
    );
    assert_eq!(app.append_chunk_batch(&make_batch(512)).unwrap(), 1024);
    app.commit();
    assert_eq!(appender_limited.len(), 1024);

    // `SamplesFull`: sample budget allows only 1 segment; after reserving it, a chunk batch with
    // new series that needs another segment must fail without growing `series_bytes`.
    let samples_limited = MemTable::new(
        cfg.clone(),
        Limits {
            max_sample_bytes: 25_000,
            ..default_limits()
        },
    );
    let existing = samples_limited.register("existing", []).unwrap();
    let mut app = samples_limited.appender();
    for ts in 0..1024 {
        app.append(existing, Sample::new(ts, 1.0)).unwrap();
    }
    let series_bytes_before = samples_limited.series_bytes();
    assert!(matches!(
        app.append_chunk_batch(&make_batch(1)),
        Err(Error::SamplesFull)
    ));
    assert_eq!(samples_limited.series_bytes(), series_bytes_before);
}

#[test]
fn append_chunk_batch_malformed_later_row_registers_no_series() {
    let cfg = SchemaConfig::default();
    let mut b = ChunkBatchBuilder::new(cfg.clone());
    b.push_series(
        "m_a",
        [("job", "a"), ("extra", "1")],
        [Sample::new(1_000, 1.0)],
    )
    .unwrap();
    b.push_series(
        "m_b",
        [("job", "b"), ("extra", "2")],
        [Sample::new(2_000, 2.0)],
    )
    .unwrap();
    let good = b.finish().unwrap().batch;

    // Corrupt row 1's residual Variant bytes while row 0 remains valid.
    let labels_idx = good.schema().index_of(COL_LABELS).unwrap();
    let labels_arr = good.column(labels_idx).as_struct();
    let residual = labels_arr.column_by_name("value").unwrap().as_binary_view();
    let bad_residual = BinaryViewArray::from_iter_values([residual.value(0), &[0xff]]);
    let bad_labels = StructArray::try_new(
        labels_arr.fields().clone(),
        vec![
            Arc::clone(labels_arr.column_by_name("metadata").unwrap()),
            Arc::new(bad_residual) as ArrayRef,
            Arc::clone(labels_arr.column_by_name("typed_value").unwrap()),
        ],
        None,
    )
    .unwrap();
    let mut cols = good.columns().to_vec();
    cols[labels_idx] = Arc::new(bad_labels);
    let bad_variant_batch = RecordBatch::try_new(good.schema(), cols).unwrap();

    let table = MemTable::new(cfg.clone(), default_limits());
    let mut app = table.appender();
    assert!(matches!(
        app.append_chunk_batch(&bad_variant_batch),
        Err(Error::InvalidBatch(_))
    ));
    assert_eq!((table.series_bytes(), table.sample_bytes()), (0, 0));

    // Empty metric name at row 1 must also fail before row 0 is registered.
    let name_idx = good.schema().index_of(COL_NAME).unwrap();
    let mut cols = good.columns().to_vec();
    cols[name_idx] = Arc::new(StringViewArray::from(vec!["m_a", ""]));
    let empty_name_batch = RecordBatch::try_new(good.schema(), cols).unwrap();
    assert!(matches!(
        app.append_chunk_batch(&empty_name_batch),
        Err(Error::EmptyMetricName)
    ));
    assert_eq!((table.series_bytes(), table.sample_bytes()), (0, 0));
}
