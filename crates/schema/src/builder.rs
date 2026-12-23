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

//! Canonical `chunk_hot_variant_v1` `RecordBatch` builder with sort-order enforcement.

use std::ops::Range;
use std::sync::Arc;

use arrow_array::builder::StringViewBuilder;
use arrow_array::{
    ArrayRef, Float64Array, ListArray, NullArray, RecordBatch, StringViewArray, StructArray,
    TimestampMillisecondArray, UInt64Array,
};
use arrow_buffer::{OffsetBuffer, ScalarBuffer};
use arrow_schema::SchemaRef;

use crate::labels::build_labels_column;
use crate::pending_labels::{LabelSet, PendingLabels, sort_keep_last};
use crate::schema::sample_item_field;
use crate::series_id::hash_sorted_labels;
use crate::{
    COL_LABELS, ColumnBounds, Error, FileMeta, LAYOUT_CHUNK_HOT_VARIANT_V1, Result, SCHEMA_VERSION,
    SchemaConfig, hot_variant_schema, sample_struct_fields,
};

/// A single `(timestamp_ms, value)` float64 sample.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Sample {
    /// Sample timestamp in Unix milliseconds.
    pub timestamp_ms: i64,
    /// IEEE-754 float64 value (preserving exact `STALE_NAN` bit patterns).
    pub value: f64,
}

impl Sample {
    /// Creates a new sample.
    #[inline]
    pub const fn new(timestamp_ms: i64, value: f64) -> Self {
        Self {
            timestamp_ms,
            value,
        }
    }
}

/// Canonical `chunk_hot_variant_v1` Arrow `RecordBatch` paired with its summary [`FileMeta`].
///
/// Built by [`ChunkBatchBuilder::finish`] and [`SortedSeries::build`](crate::SortedSeries::build).
///
/// Rows are canonically sorted, not guaranteed unique or coalesced per `series_id`. Batches
/// from [`ChunkBatchBuilder`], including ingest output, can hold several rows for one series
/// with overlapping `[min_ts, max_ts]` ranges and duplicate timestamps. Only
/// [`SortedSeries::build`](crate::SortedSeries::build) and downstream merge coalesce and
/// deduplicate timestamps per series. Even then, [`SchemaConfig::max_samples_per_chunk`] can
/// split a series across multiple non-overlapping rows.
#[derive(Debug, Clone)]
pub struct PromBatch {
    /// Canonical `chunk_hot_variant_v1` Arrow `RecordBatch` in canonical sort order.
    pub batch: RecordBatch,
    /// Summary bounds and statistics computed during batch construction (`size_bytes == 0`).
    pub meta: FileMeta,
}

/// Returns an error if a batch cannot hold this many samples.
pub(crate) fn check_num_samples(num_samples: usize) -> Result<()> {
    if i32::try_from(num_samples).is_err() {
        return Err(Error::InvalidData(
            "total samples in a single batch exceed i32::MAX".to_owned(),
        ));
    }
    Ok(())
}

/// A pushed series. Its name and labels are in [`PendingLabels`] under the same index.
#[derive(Debug)]
struct PendingSeries {
    series_id: u64,
    /// Samples of all chunks, sorted by unique timestamp.
    samples: Vec<Sample>,
}

/// One output row: a range of a pending series' samples.
#[derive(Debug)]
struct PendingChunk {
    series: usize,
    samples: Range<usize>,
    min_ts: i64,
}

/// Accumulates time-series chunks, enforces canonical sort order, and builds a `chunk_hot_variant_v1`
/// [`RecordBatch`] alongside [`FileMeta`].
#[derive(Debug)]
pub struct ChunkBatchBuilder {
    config: SchemaConfig,
    labels: PendingLabels,
    series: Vec<PendingSeries>,
    chunks: Vec<PendingChunk>,
}

impl ChunkBatchBuilder {
    /// Creates a new builder configured by `config`.
    pub fn new(config: SchemaConfig) -> Self {
        Self {
            config,
            labels: PendingLabels::default(),
            series: Vec::new(),
            chunks: Vec::new(),
        }
    }

    /// Returns the builder's [`SchemaConfig`].
    #[inline]
    pub fn config(&self) -> &SchemaConfig {
        &self.config
    }

    /// Adds a series with its label set and samples.
    ///
    /// Samples are sorted by ascending timestamp and deduplicated (last sample wins on equal
    /// timestamps). Empty label values are stripped before hashing `series_id` and encoding
    /// `labels`. If [`SchemaConfig::max_samples_per_chunk`] is set, the series is split into
    /// chronological chunks of at most that size.
    pub fn push_series<'a, L, S>(&mut self, name: &str, labels: L, samples: S) -> Result<()>
    where
        L: IntoIterator<Item = (&'a str, &'a str)>,
        S: IntoIterator<Item = Sample>,
    {
        if name.is_empty() {
            return Err(Error::InvalidData(
                "metric name (`__name__`) must not be empty".to_owned(),
            ));
        }

        let mut samples: Vec<Sample> = samples.into_iter().collect();
        if samples.is_empty() {
            return Err(Error::InvalidData(format!(
                "series `{name}` must contain at least one sample"
            )));
        }
        sort_keep_last(&mut samples, 0, |s| s.timestamp_ms);
        // The builder keeps this allocation until the series is built.
        samples.shrink_to_fit();

        let series = self.labels.push(name, labels, self.config.hot_labels());
        let series_id = hash_sorted_labels(name, self.labels.labels(series).iter());

        let total = samples.len();
        let chunk_cap = self.config.max_samples_per_chunk().unwrap_or(total);
        for start in (0..total).step_by(chunk_cap) {
            self.chunks.push(PendingChunk {
                series,
                samples: start..total.min(start.saturating_add(chunk_cap)),
                min_ts: samples[start].timestamp_ms,
            });
        }
        self.series.push(PendingSeries { series_id, samples });
        Ok(())
    }

    /// Finalizes the accumulated chunks into a canonically sorted [`PromBatch`].
    ///
    /// Enforces sort order `(__name__ ASC, [hot_labels ASC], series_id ASC, min_ts ASC)`.
    pub fn finish(mut self) -> Result<PromBatch> {
        // Canonical sort order for optimal Vortex RLE/Dict compression and contiguous series scans.
        let (labels, series) = (&self.labels, &self.series);
        self.chunks.sort_by(|a, b| {
            if a.series == b.series {
                return a.min_ts.cmp(&b.min_ts);
            }
            let hot_values = |chunk: &PendingChunk| labels.labels(chunk.series).hot_values();
            labels
                .name(a.series)
                .cmp(labels.name(b.series))
                .then_with(|| hot_values(a).cmp(hot_values(b)))
                .then_with(|| series[a.series].series_id.cmp(&series[b.series].series_id))
                .then_with(|| a.min_ts.cmp(&b.min_ts))
        });

        let meta = self.file_meta();
        let num_rows = self.chunks.len();
        let num_samples: usize = self.chunks.iter().map(|c| c.samples.len()).sum();
        check_num_samples(num_samples)?;

        let mut names = StringViewBuilder::with_capacity(num_rows);
        let mut series_ids = Vec::with_capacity(num_rows);
        let mut min_ts = Vec::with_capacity(num_rows);
        let mut max_ts = Vec::with_capacity(num_rows);
        let mut labels: Vec<LabelSet<'_>> = Vec::with_capacity(num_rows);
        let mut sample_ts: Vec<i64> = Vec::with_capacity(num_samples);
        let mut sample_values: Vec<f64> = Vec::with_capacity(num_samples);
        let mut offsets = Vec::with_capacity(num_rows + 1);
        offsets.push(0i32);

        for chunk in &self.chunks {
            let series = &self.series[chunk.series];
            let samples = &series.samples[chunk.samples.clone()];
            names.append_value(self.labels.name(chunk.series));
            series_ids.push(series.series_id);
            min_ts.push(chunk.min_ts);
            max_ts.push(samples[samples.len() - 1].timestamp_ms);
            labels.push(self.labels.labels(chunk.series));
            sample_ts.extend(samples.iter().map(|s| s.timestamp_ms));
            sample_values.extend(samples.iter().map(|s| s.value));
            // Cannot truncate: `num_samples` fits in an i32.
            offsets.push(sample_ts.len() as i32);
        }
        // The samples are copied, so free them before building the labels.
        drop(self.series);

        let columns = BatchColumns {
            names: names.finish(),
            series_ids,
            min_ts,
            max_ts,
            labels,
            offsets,
            sample_ts,
            sample_values,
        };
        let batch = columns.into_batch(hot_variant_schema(&self.config))?;
        Ok(PromBatch { batch, meta })
    }

    /// Summarizes all chunks, which must already be sorted.
    fn file_meta(&self) -> FileMeta {
        let mut time_range = None;
        let mut sample_count = 0;
        for series in &self.series {
            // `push_series` rejects series without samples.
            let min_ts = series.samples[0].timestamp_ms;
            let max_ts = series.samples[series.samples.len() - 1].timestamp_ms;
            time_range = Some(extend_time_range(time_range, min_ts, max_ts));
            sample_count += series.samples.len();
        }
        file_meta(
            &self.config,
            &self.labels,
            self.chunks.iter().map(|chunk| chunk.series),
            self.chunks.len(),
            sample_count,
            time_range,
        )
    }
}

/// Widens `range` to include `min_ts` and `max_ts`.
pub(crate) fn extend_time_range(range: Option<(i64, i64)>, min_ts: i64, max_ts: i64) -> (i64, i64) {
    range.map_or((min_ts, max_ts), |(min, max)| {
        (min.min(min_ts), max.max(max_ts))
    })
}

/// Summarizes sorted rows. `sorted_series` yields the series of each row and may skip repetitions.
pub(crate) fn file_meta(
    config: &SchemaConfig,
    labels: &PendingLabels,
    sorted_series: impl Iterator<Item = usize>,
    row_count: usize,
    sample_count: usize,
    time_range: Option<(i64, i64)>,
) -> FileMeta {
    let hot_labels = config.hot_labels();
    let mut metric_names: Vec<String> = Vec::new();
    for series in sorted_series {
        // Rows are sorted by name, so equal names are adjacent.
        let name = labels.name(series);
        if metric_names.last().is_none_or(|last| last != name) {
            metric_names.push(name.to_owned());
        }
    }
    // Aligned with `hot_labels`; `None` when no row has the label.
    let mut hot_bounds: Vec<Option<ColumnBounds>> = vec![None; hot_labels.len()];
    for series in 0..labels.len() {
        let hot_values = labels.labels(series).hot_values();
        for (bounds, value) in hot_bounds.iter_mut().zip(hot_values) {
            match (bounds, value) {
                (_, None) => {}
                (Some(bounds), Some(value)) => bounds.observe(value),
                (bounds @ None, Some(value)) => *bounds = Some(ColumnBounds::single(value)),
            }
        }
    }

    let (min_ts, max_ts) = time_range.unwrap_or_default();
    FileMeta {
        min_ts,
        max_ts,
        row_count: row_count as u64,
        sample_count: sample_count as u64,
        size_bytes: 0,
        metric_names,
        hot_label_bounds: hot_labels
            .iter()
            .zip(hot_bounds)
            .filter_map(|(label, bounds)| Some((label.clone(), bounds?)))
            .collect(),
        schema_version: SCHEMA_VERSION.to_owned(),
        layout: LAYOUT_CHUNK_HOT_VARIANT_V1.to_owned(),
        hot_labels: hot_labels.to_vec(),
    }
}

/// Columns of a batch, with one entry per row unless noted otherwise.
#[derive(Debug)]
pub(crate) struct BatchColumns<'a> {
    pub(crate) names: StringViewArray,
    pub(crate) series_ids: Vec<u64>,
    pub(crate) min_ts: Vec<i64>,
    pub(crate) max_ts: Vec<i64>,
    pub(crate) labels: Vec<LabelSet<'a>>,
    /// Start of each row in the sample columns, followed by their length.
    pub(crate) offsets: Vec<i32>,
    pub(crate) sample_ts: Vec<i64>,
    pub(crate) sample_values: Vec<f64>,
}

impl BatchColumns<'_> {
    /// Wraps the columns in a batch without copying samples.
    pub(crate) fn into_batch(self, schema: SchemaRef) -> Result<RecordBatch> {
        let labels = build_labels_column(schema.field_with_name(COL_LABELS)?, &self.labels)?;
        let samples = StructArray::try_new(
            sample_struct_fields(),
            vec![
                Arc::new(TimestampMillisecondArray::from(self.sample_ts)) as ArrayRef,
                Arc::new(Float64Array::from(self.sample_values)) as ArrayRef,
            ],
            None,
        )?;
        let samples = ListArray::try_new(
            Arc::new(sample_item_field()),
            OffsetBuffer::new(ScalarBuffer::from(self.offsets)),
            Arc::new(samples),
            None,
        )?;
        let num_rows = self.labels.len();
        Ok(RecordBatch::try_new(
            schema,
            vec![
                Arc::new(self.names),
                Arc::new(UInt64Array::from(self.series_ids)),
                Arc::new(TimestampMillisecondArray::from(self.min_ts)),
                Arc::new(TimestampMillisecondArray::from(self.max_ts)),
                labels,
                Arc::new(samples),
                Arc::new(NullArray::new(num_rows)),
            ],
        )?)
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::cast::AsArray;
    use arrow_array::types::{Float64Type, TimestampMillisecondType, UInt64Type};

    use parquet_variant_compute::{VariantArray, unshred_variant};

    use super::*;
    use crate::{STALE_NAN, compute_series_id, is_stale_nan, validate_schema};

    /// Decodes the `labels` column of every row into `(name, value)` pairs.
    fn decode_labels(batch: &RecordBatch) -> Vec<Vec<(String, String)>> {
        let column = batch.column_by_name(COL_LABELS).unwrap();
        let labels = unshred_variant(&VariantArray::try_new(column).unwrap()).unwrap();
        (0..labels.len())
            .map(|row| {
                let value = labels.value(row);
                let object = value.as_object().unwrap();
                object
                    .iter()
                    .map(|(k, v)| (k.to_owned(), v.as_string().unwrap().to_owned()))
                    .collect()
            })
            .collect()
    }

    fn pairs(labels: &[(&str, &str)]) -> Vec<(String, String)> {
        labels
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    }

    #[test]
    fn builds_sorted_shredded_batch_with_stale_nan_and_meta() {
        let cfg = SchemaConfig::default()
            .with_max_samples_per_chunk(Some(2))
            .unwrap();
        let mut b = ChunkBatchBuilder::new(cfg.clone());
        b.push_series(
            "z_metric",
            [
                ("namespace", "prod"),
                ("handler", "/metrics"),
                ("replica", "a"),
            ],
            [
                Sample::new(3000, 3.0),
                Sample::new(1000, 1.0),
                Sample::new(2000, STALE_NAN),
            ],
        )
        .unwrap();
        b.push_series(
            "a_metric",
            [("namespace", "dev"), ("job", "api")],
            [Sample::new(1500, 42.5)],
        )
        .unwrap();

        let built = b.finish().unwrap();
        let hot = validate_schema(built.batch.schema().as_ref()).unwrap();
        assert_eq!(hot, cfg.hot_labels());
        // z_metric splits into 2 chunks (2 + 1 samples); a_metric is 1 chunk => 3 rows.
        assert_eq!(built.batch.num_rows(), 3);
        assert_eq!(built.meta.row_count, 3);
        assert_eq!(built.meta.sample_count, 4);
        assert_eq!(built.meta.schema_version, SCHEMA_VERSION);
        assert_eq!(built.meta.layout, LAYOUT_CHUNK_HOT_VARIANT_V1);
        assert_eq!(built.meta.min_ts, 1000);
        assert_eq!(built.meta.max_ts, 3000);
        assert_eq!(built.meta.metric_names, vec!["a_metric", "z_metric"]);
        assert_eq!(
            built.meta.hot_label_bounds.get("namespace").unwrap().min,
            "dev"
        );
        assert_eq!(
            built.meta.hot_label_bounds.get("namespace").unwrap().max,
            "prod"
        );

        // Verify sort order: a_metric first, then z_metric chunks in ascending min_ts order.
        let names = built.batch.column(0).as_string_view();
        assert_eq!(names.value(0), "a_metric");
        assert_eq!(names.value(1), "z_metric");
        assert_eq!(names.value(2), "z_metric");

        let min_ts = built
            .batch
            .column(2)
            .as_primitive::<TimestampMillisecondType>();
        assert_eq!(min_ts.value(0), 1500);
        assert_eq!(min_ts.value(1), 1000);
        assert_eq!(min_ts.value(2), 3000);

        let sids = built.batch.column(1).as_primitive::<UInt64Type>();
        assert_eq!(sids.value(1), sids.value(2));

        // Labels follow their rows through the sort, and both z_metric chunks carry the full set.
        let z_labels = pairs(&[
            ("handler", "/metrics"),
            ("namespace", "prod"),
            ("replica", "a"),
        ]);
        assert_eq!(
            decode_labels(&built.batch),
            [
                pairs(&[("job", "api"), ("namespace", "dev")]),
                z_labels.clone(),
                z_labels,
            ]
        );

        // Verify STALE_NAN bit pattern preserved in the second sample of row 1.
        let samples = built.batch.column(5).as_list::<i32>();
        let values = samples
            .values()
            .as_struct()
            .column(1)
            .as_primitive::<Float64Type>();
        assert!(is_stale_nan(values.value(2)));
    }

    #[test]
    fn empty_builder_produces_valid_empty_batch() {
        let cfg = SchemaConfig::default();
        let built = ChunkBatchBuilder::new(cfg.clone()).finish().unwrap();
        assert_eq!(built.batch.num_rows(), 0);
        assert_eq!(built.meta.row_count, 0);
        assert_eq!(built.batch.schema(), crate::hot_variant_schema(&cfg));
        assert!(validate_schema(built.batch.schema().as_ref()).is_ok());

        // Empty hot_labels also matches `hot_variant_schema`.
        let empty_hot = SchemaConfig::new(Vec::<String>::new()).unwrap();
        let mut b = ChunkBatchBuilder::new(empty_hot.clone());
        b.push_series("up", [("job", "api")], [Sample::new(1000, 1.0)])
            .unwrap();
        let built_empty_hot = b.finish().unwrap();
        assert_eq!(
            built_empty_hot.batch.schema(),
            crate::hot_variant_schema(&empty_hot)
        );
    }

    #[test]
    fn deduplicates_timestamps_rejects_empty_inputs_and_clears_empty_duplicate_labels() {
        let cfg = SchemaConfig::default();
        let mut b = ChunkBatchBuilder::new(cfg.clone());
        assert!(b.push_series("", [], [Sample::new(1000, 1.0)]).is_err());
        assert!(b.push_series("up", [], []).is_err());

        // Unsorted duplicate timestamps: last write wins (value 9.0 at ts=2000).
        // Duplicate labels cleared to `""` must be removed, both hot (`job`) and not (`handler`).
        b.push_series(
            "up",
            [
                ("job", "api"),
                ("job", ""),
                ("handler", "/metrics"),
                ("handler", ""),
                ("namespace", "prod"),
                ("zone", ""),
            ],
            [
                Sample::new(2000, 2.0),
                Sample::new(1000, 1.0),
                Sample::new(2000, 9.0),
            ],
        )
        .unwrap();
        let built = b.finish().unwrap();
        assert_eq!(built.batch.schema(), crate::hot_variant_schema(&cfg));
        assert_eq!(built.meta.sample_count, 2);
        assert_eq!(built.meta.min_ts, 1000);
        assert_eq!(built.meta.max_ts, 2000);
        assert!(!built.meta.hot_label_bounds.contains_key("job"));
        assert_eq!(
            decode_labels(&built.batch),
            [pairs(&[("namespace", "prod")])]
        );

        let samples = built.batch.column(5).as_list::<i32>();
        let values = samples
            .values()
            .as_struct()
            .column(1)
            .as_primitive::<Float64Type>();
        assert_eq!(values.values(), &[1.0, 9.0]);
    }

    #[test]
    fn sorts_rows_by_configured_hot_label_priority_order() {
        let cfg = SchemaConfig::default();
        let mut b = ChunkBatchBuilder::new(cfg);
        // Same __name__ and cluster; `instance` ("10.0.0.1") is lower than "10.0.0.9", but `job`
        // ("b_job" vs "a_job") comes before `instance` in DEFAULT_HOT_LABELS.
        b.push_series(
            "up",
            [
                ("cluster", "c1"),
                ("job", "b_job"),
                ("namespace", "ns1"),
                ("instance", "10.0.0.1"),
            ],
            [Sample::new(1000, 2.0)],
        )
        .unwrap();
        b.push_series(
            "up",
            [
                ("cluster", "c1"),
                ("job", "a_job"),
                ("namespace", "ns2"),
                ("instance", "10.0.0.9"),
            ],
            [Sample::new(1000, 1.0)],
        )
        .unwrap();

        let built = b.finish().unwrap();
        let samples = built.batch.column(5).as_list::<i32>();
        let values = samples
            .values()
            .as_struct()
            .column(1)
            .as_primitive::<Float64Type>();
        // `a_job` sorts before `b_job` even though its `instance` is lexicographically larger.
        assert_eq!(values.values(), &[1.0, 2.0]);
        assert_eq!(
            decode_labels(&built.batch),
            [
                pairs(&[
                    ("cluster", "c1"),
                    ("instance", "10.0.0.9"),
                    ("job", "a_job"),
                    ("namespace", "ns2"),
                ]),
                pairs(&[
                    ("cluster", "c1"),
                    ("instance", "10.0.0.1"),
                    ("job", "b_job"),
                    ("namespace", "ns1"),
                ]),
            ]
        );
    }

    #[test]
    fn interleaves_chunks_of_a_series_pushed_twice() {
        let cfg = SchemaConfig::default()
            .with_max_samples_per_chunk(Some(3))
            .unwrap();
        let mut b = ChunkBatchBuilder::new(cfg);
        let samples = |timestamps: &[i64]| -> Vec<Sample> {
            let sample = |&ts: &i64| Sample::new(ts, ts as f64);
            timestamps.iter().map(sample).collect()
        };
        let up = [("job", "api"), ("handler", "/")];
        b.push_series("up", up, samples(&[1, 2, 3, 7, 8, 9]))
            .unwrap();
        b.push_series("other", [("pod", "p-1")], samples(&[5]))
            .unwrap();
        b.push_series("up", up, samples(&[4, 5, 6, 10])).unwrap();

        let built = b.finish().unwrap();
        let samples = built.batch.column(5).as_list::<i32>();
        let values = samples.values().as_struct().column(1);
        assert_eq!(
            values.as_primitive::<Float64Type>().values(),
            &[5.0, 1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0, 10.0]
        );
    }

    #[test]
    fn series_id_column_matches_compute_series_id() {
        // `Zone` sorts before `__name__`; `job` is overwritten and `handler` is cleared.
        let messy = [
            ("job", "old"),
            ("handler", "/"),
            ("Zone", "a"),
            ("job", "new"),
            ("handler", ""),
            ("empty", ""),
            ("__name__", "ignored"),
        ];
        let mut b = ChunkBatchBuilder::new(SchemaConfig::default());
        for (name, labels) in [
            ("up", &messy[..]),
            ("down", &[("pod", "p-1")]),
            ("bare", &[]),
        ] {
            b.push_series(name, labels.iter().copied(), [Sample::new(1000, 1.0)])
                .unwrap();
        }

        let built = b.finish().unwrap();
        let series_ids = built.batch.column(1).as_primitive::<UInt64Type>();
        // Rows are sorted by name.
        assert_eq!(
            series_ids.values(),
            &[
                compute_series_id("bare", []),
                compute_series_id("down", [("pod", "p-1")]),
                compute_series_id("up", messy),
            ]
        );
        assert_eq!(
            series_ids.value(2),
            compute_series_id("up", [("Zone", "a"), ("job", "new")])
        );
    }

    #[test]
    fn rejects_more_samples_than_arrow_offsets_can_address() {
        let mut b = ChunkBatchBuilder::new(SchemaConfig::default());
        for name in ["a", "b"] {
            b.push_series(name, [], [Sample::new(1000, 1.0)]).unwrap();
        }
        // Fake the range, because that many real samples would need 32 GiB. With the other chunk
        // the total is one too many. `finish` must fail before it reads the samples.
        b.chunks[0].samples = 0..i32::MAX as usize;
        let err = b.finish().unwrap_err();
        assert!(
            matches!(&err, Error::InvalidData(msg) if msg.contains("i32::MAX")),
            "{err}"
        );
    }
}
