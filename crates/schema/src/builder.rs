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
    ArrayRef, Float64Array, ListArray, NullArray, RecordBatch, StructArray,
    TimestampMillisecondArray, UInt64Array,
};
use arrow_buffer::{OffsetBuffer, ScalarBuffer};
use arrow_schema::SchemaRef;

use crate::label_store::{LabelSet, LabelStore, sort_keep_last};
use crate::labels::build_labels_column;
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

/// Output of [`ChunkBatchBuilder::finish`], pairing the sorted `RecordBatch` with its [`FileMeta`].
#[derive(Debug, Clone)]
pub struct BuiltBatch {
    /// Canonical `chunk_hot_variant_v1` Arrow `RecordBatch` in canonical sort order.
    pub batch: RecordBatch,
    /// Summary bounds and statistics computed during batch construction (`size_bytes == 0`).
    pub meta: FileMeta,
}

/// Most samples or label bytes in one batch, since Arrow list and view offsets are 32-bit.
const MAX_BATCH_OFFSET: usize = i32::MAX as usize;

/// A pushed series. Its name and labels are in [`LabelStore`] under the same index.
#[derive(Debug)]
struct PendingSeries {
    series_id: u64,
    /// Samples of all chunks, sorted by unique timestamp. Freed once `chunks_left` is zero.
    samples: Vec<Sample>,
    /// Chunks not yet copied into a batch.
    chunks_left: usize,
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
    labels: LabelStore,
    series: Vec<PendingSeries>,
    chunks: Vec<PendingChunk>,
}

impl ChunkBatchBuilder {
    /// Creates a new builder configured by `config`.
    pub fn new(config: SchemaConfig) -> Self {
        Self {
            config,
            labels: LabelStore::default(),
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
        self.series.push(PendingSeries {
            series_id,
            samples,
            chunks_left: total.div_ceil(chunk_cap),
        });
        Ok(())
    }

    /// Finalizes the accumulated chunks into a canonically sorted [`BuiltBatch`].
    ///
    /// Enforces sort order `(__name__ ASC, [hot_labels ASC], series_id ASC, min_ts ASC)`.
    ///
    /// The pending samples and the whole batch are in memory at the same time. Use
    /// [`Self::finish_batches`] to lower that peak when there are many samples.
    pub fn finish(self) -> Result<BuiltBatch> {
        let (meta, mut batches) = self.sort(usize::MAX);
        let batch = batches.build(0..batches.chunks.len())?;
        Ok(BuiltBatch { batch, meta })
    }

    /// Like [`Self::finish`], but splits the rows into consecutive batches of at most
    /// `max_samples_per_batch` samples, built one at a time.
    ///
    /// A single row with more samples than that gets a batch of its own. Batches are also cut where
    /// their samples or labels could outgrow Arrow's 32-bit offsets, so any large limit means "as
    /// big as possible". The returned [`FileMeta`] covers all batches.
    ///
    /// The samples of a series are freed once its last row is built, so peak memory stays lower than
    /// with [`Self::finish`] as long as the caller drops each batch before taking the next. A series
    /// split across many batches stays in memory until the last of them.
    pub fn finish_batches(self, max_samples_per_batch: usize) -> Result<(FileMeta, SortedBatches)> {
        if max_samples_per_batch == 0 {
            return Err(Error::InvalidConfig(
                "max_samples_per_batch must be greater than zero".to_owned(),
            ));
        }
        Ok(self.sort(max_samples_per_batch.min(MAX_BATCH_OFFSET)))
    }

    fn sort(mut self, max_samples_per_batch: usize) -> (FileMeta, SortedBatches) {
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
        let batches = SortedBatches {
            schema: hot_variant_schema(&self.config),
            labels: self.labels,
            series: self.series,
            chunks: self.chunks,
            next: 0,
            max_samples_per_batch,
            max_label_bytes_per_batch: MAX_BATCH_OFFSET,
        };
        (meta, batches)
    }

    /// Summarizes all chunks, which must already be sorted.
    fn file_meta(&self) -> FileMeta {
        let mut min_ts = i64::MAX;
        let mut max_ts = i64::MIN;
        let mut sample_count = 0;
        for series in &self.series {
            // `push_series` rejects series without samples.
            min_ts = min_ts.min(series.samples[0].timestamp_ms);
            max_ts = max_ts.max(series.samples[series.samples.len() - 1].timestamp_ms);
            sample_count += series.samples.len() as u64;
        }

        let hot_labels = self.config.hot_labels();
        let mut metric_names: Vec<String> = Vec::new();
        // Aligned with `hot_labels`; `None` when no row has the label.
        let mut hot_bounds: Vec<Option<ColumnBounds>> = vec![None; hot_labels.len()];
        for chunk in &self.chunks {
            // Chunks are sorted by name, so equal names are adjacent.
            let name = self.labels.name(chunk.series);
            if metric_names.last().is_none_or(|last| last != name) {
                metric_names.push(name.to_owned());
            }
        }
        for series in 0..self.series.len() {
            let hot_values = self.labels.labels(series).hot_values();
            for (bounds, value) in hot_bounds.iter_mut().zip(hot_values) {
                match (bounds, value) {
                    (_, None) => {}
                    (Some(bounds), Some(value)) => bounds.observe(value),
                    (bounds @ None, Some(value)) => *bounds = Some(ColumnBounds::single(value)),
                }
            }
        }

        let is_empty = self.series.is_empty();
        FileMeta {
            min_ts: if is_empty { 0 } else { min_ts },
            max_ts: if is_empty { 0 } else { max_ts },
            row_count: self.chunks.len() as u64,
            sample_count,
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
}

/// Iterator over canonically sorted batches, returned by [`ChunkBatchBuilder::finish_batches`].
///
/// Yields nothing when no series were pushed, and stops after the first error.
#[derive(Debug)]
pub struct SortedBatches {
    schema: SchemaRef,
    labels: LabelStore,
    series: Vec<PendingSeries>,
    /// All rows in canonical order.
    chunks: Vec<PendingChunk>,
    /// First row that is not built yet.
    next: usize,
    max_samples_per_batch: usize,
    /// Limit on the summed [`LabelSet::max_encoded_len`]. Always [`MAX_BATCH_OFFSET`] outside tests.
    max_label_bytes_per_batch: usize,
}

impl SortedBatches {
    /// Returns the schema shared by all batches.
    pub fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    /// Returns the rows of the next batch.
    fn next_rows(&self) -> Range<usize> {
        let mut num_samples = 0usize;
        let mut label_bytes = 0usize;
        let len = self.chunks[self.next..]
            .iter()
            .take_while(|chunk| {
                num_samples = num_samples.saturating_add(chunk.samples.len());
                label_bytes =
                    label_bytes.saturating_add(self.labels.labels(chunk.series).max_encoded_len());
                num_samples <= self.max_samples_per_batch
                    && label_bytes <= self.max_label_bytes_per_batch
            })
            .count();
        // Always make progress, even if one row exceeds a limit.
        let end = (self.next + len.max(1)).min(self.chunks.len());
        self.next..end
    }

    /// Builds a batch from `rows` and frees the samples of every series it completes.
    fn build(&mut self, rows: Range<usize>) -> Result<RecordBatch> {
        let chunks = &self.chunks[rows];
        let num_rows = chunks.len();
        let num_samples: usize = chunks.iter().map(|c| c.samples.len()).sum();
        if i32::try_from(num_samples).is_err() {
            return Err(Error::InvalidData(
                "total samples in a single batch exceed i32::MAX".to_owned(),
            ));
        }

        let mut names = StringViewBuilder::with_capacity(num_rows);
        let mut series_ids = Vec::with_capacity(num_rows);
        let mut min_ts = Vec::with_capacity(num_rows);
        let mut max_ts = Vec::with_capacity(num_rows);
        let mut labels: Vec<LabelSet<'_>> = Vec::with_capacity(num_rows);
        let mut sample_ts: Vec<i64> = Vec::with_capacity(num_samples);
        let mut sample_values: Vec<f64> = Vec::with_capacity(num_samples);
        let mut offsets = Vec::with_capacity(num_rows + 1);
        offsets.push(0i32);

        for chunk in chunks {
            let series = &mut self.series[chunk.series];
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

            series.chunks_left -= 1;
            if series.chunks_left == 0 {
                series.samples = Vec::new();
            }
        }

        let labels = build_labels_column(self.schema.field_with_name(COL_LABELS)?, &labels)?;
        let samples = StructArray::try_new(
            sample_struct_fields(),
            vec![
                Arc::new(TimestampMillisecondArray::from(sample_ts)) as ArrayRef,
                Arc::new(Float64Array::from(sample_values)) as ArrayRef,
            ],
            None,
        )?;
        let samples = ListArray::try_new(
            Arc::new(sample_item_field()),
            OffsetBuffer::new(ScalarBuffer::from(offsets)),
            Arc::new(samples),
            None,
        )?;
        Ok(RecordBatch::try_new(
            self.schema(),
            vec![
                Arc::new(names.finish()),
                Arc::new(UInt64Array::from(series_ids)),
                Arc::new(TimestampMillisecondArray::from(min_ts)),
                Arc::new(TimestampMillisecondArray::from(max_ts)),
                labels,
                Arc::new(samples),
                Arc::new(NullArray::new(num_rows)),
            ],
        )?)
    }
}

impl Iterator for SortedBatches {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.next == self.chunks.len() {
            return None;
        }
        let rows = self.next_rows();
        self.next = rows.end;
        let batch = self.build(rows);
        if batch.is_err() {
            self.next = self.chunks.len();
        }
        Some(batch)
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::cast::AsArray;
    use arrow_array::types::{Float64Type, TimestampMillisecondType, UInt64Type};

    use parquet_variant_compute::{VariantArray, unshred_variant};

    use super::*;
    use crate::{STALE_NAN, is_stale_nan, validate_schema};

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

    /// Splits into chunks of three samples and pushes one series twice with interleaved timestamps.
    fn interleaved_builder() -> ChunkBatchBuilder {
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
        b
    }

    #[test]
    fn interleaves_chunks_of_a_series_pushed_twice() {
        let built = interleaved_builder().finish().unwrap();
        let samples = built.batch.column(5).as_list::<i32>();
        let values = samples.values().as_struct().column(1);
        assert_eq!(
            values.as_primitive::<Float64Type>().values(),
            &[5.0, 1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0, 10.0]
        );
    }

    #[test]
    fn finish_batches_splits_the_finish_output() {
        let expected = interleaved_builder().finish().unwrap();
        for (max_samples, expected_rows) in [
            // Rows hold 1, 3, 3, 3 and 1 samples.
            (1, vec![1, 1, 1, 1, 1]),
            (4, vec![2, 1, 2]),
            (usize::MAX, vec![5]),
        ] {
            let (meta, batches) = interleaved_builder().finish_batches(max_samples).unwrap();
            assert_eq!(meta, expected.meta);
            assert_eq!(batches.schema(), expected.batch.schema());
            let batches: Vec<RecordBatch> = batches.map(|b| b.unwrap()).collect();
            let rows: Vec<usize> = batches.iter().map(RecordBatch::num_rows).collect();
            assert_eq!(rows, expected_rows);
            let mut offset = 0;
            for batch in batches {
                assert_eq!(batch, expected.batch.slice(offset, batch.num_rows()));
                offset += batch.num_rows();
            }
        }
    }

    #[test]
    fn finish_batches_splits_by_label_bytes() {
        let expected = interleaved_builder().finish().unwrap().batch;
        let (_, mut batches) = interleaved_builder().finish_batches(usize::MAX).unwrap();
        assert_eq!(batches.max_samples_per_batch, i32::MAX as usize);
        // Row 0 is `other`, rows 1 to 4 are `up`. Leave room for two `up` rows.
        batches.max_label_bytes_per_batch = 2 * batches.labels.labels(0).max_encoded_len();
        let rows: Vec<usize> = batches
            .by_ref()
            .scan(0, |offset, batch| {
                let batch = batch.unwrap();
                assert_eq!(batch, expected.slice(*offset, batch.num_rows()));
                *offset += batch.num_rows();
                Some(batch.num_rows())
            })
            .collect();
        assert_eq!(rows, [2, 2, 1]);

        // A row over the limit still gets a batch of its own.
        let (_, mut batches) = interleaved_builder().finish_batches(usize::MAX).unwrap();
        batches.max_label_bytes_per_batch = 1;
        assert_eq!(batches.map(|b| b.unwrap().num_rows()).sum::<usize>(), 5);
    }

    #[test]
    fn finish_batches_frees_samples_of_built_series() {
        let (_, mut batches) = interleaved_builder().finish_batches(1).unwrap();
        let held = |batches: &SortedBatches| -> Vec<usize> {
            batches.series.iter().map(|s| s.samples.len()).collect()
        };
        assert_eq!(held(&batches), [6, 1, 4]);
        batches.next().unwrap().unwrap();
        assert_eq!(held(&batches), [6, 0, 4]);
        assert!(batches.by_ref().all(|batch| batch.is_ok()));
        assert_eq!(held(&batches), [0, 0, 0]);
    }

    #[test]
    fn finish_batches_handles_empty_builder_and_rejects_zero_limit() {
        let builder = || ChunkBatchBuilder::new(SchemaConfig::default());
        assert!(builder().finish_batches(0).is_err());
        let (meta, mut batches) = builder().finish_batches(10).unwrap();
        assert_eq!(meta, builder().finish().unwrap().meta);
        assert!(batches.next().is_none());
    }
}
