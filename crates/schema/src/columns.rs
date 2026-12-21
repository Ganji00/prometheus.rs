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

//! Batch builder for callers that already have their samples in columns.

use arrow_array::builder::StringViewBuilder;

use crate::builder::{BatchColumns, check_num_samples, extend_time_range, file_meta};
use crate::pending_labels::{PendingLabels, sort_keep_last};
use crate::series_id::hash_sorted_labels;
use crate::{BuiltBatch, Error, Result, SchemaConfig, hot_variant_schema};

/// Builds a `chunk_hot_variant_v1` batch from whole sample columns, which become part of the batch
/// without being copied.
///
/// The columns have to be in row order, which depends on the labels of all series. So push the series
/// first, sort them, and then write the samples in the order of [`SortedSeries::order`].
///
/// Use [`ChunkBatchBuilder`](crate::ChunkBatchBuilder) if samples arrive one series at a time, or if a
/// series is added in several parts.
///
/// # Example
///
/// ```
/// use prometheus_schema::{SchemaConfig, SeriesBatchBuilder};
///
/// # fn main() -> prometheus_schema::Result<()> {
/// let mut builder = SeriesBatchBuilder::new(SchemaConfig::default());
/// builder.push("up", [("job", "web")])?;
/// builder.push("up", [("job", "api")])?;
///
/// let sorted = builder.sort()?;
/// assert_eq!(sorted.order(), [1, 0]);
///
/// // One sample of `api`, then two of `web`.
/// let built = sorted.build(&[1, 2], vec![1_000, 1_000, 2_000], vec![1.0, 0.0, 1.0])?;
/// assert_eq!(built.batch.num_rows(), 2);
/// # Ok(())
/// # }
/// ```
#[derive(Debug)]
pub struct SeriesBatchBuilder {
    config: SchemaConfig,
    labels: PendingLabels,
    series_ids: Vec<u64>,
}

impl SeriesBatchBuilder {
    /// Creates an empty builder for batches that follow `config`.
    pub fn new(config: SchemaConfig) -> Self {
        Self {
            config,
            labels: PendingLabels::default(),
            series_ids: Vec::new(),
        }
    }

    /// Adds a series. Labels are treated as in
    /// [`ChunkBatchBuilder::push_series`](crate::ChunkBatchBuilder::push_series).
    pub fn push<'a>(
        &mut self,
        name: &str,
        labels: impl IntoIterator<Item = (&'a str, &'a str)>,
    ) -> Result<()> {
        if name.is_empty() {
            return Err(Error::InvalidData(
                "metric name (`__name__`) must not be empty".to_owned(),
            ));
        }
        let series = self.labels.push(name, labels, self.config.hot_labels());
        let labels = self.labels.labels(series);
        self.series_ids
            .push(hash_sorted_labels(name, labels.iter()));
        Ok(())
    }

    /// Puts the series in canonical order: `(__name__ ASC, [hot_labels ASC], series_id ASC)`.
    ///
    /// Returns an error if a series was pushed twice.
    pub fn sort(self) -> Result<SortedSeries> {
        let Self {
            config,
            labels,
            series_ids,
        } = self;
        let order = labels.sort(&series_ids);
        for pair in order.windows(2) {
            if series_ids[pair[0]] == series_ids[pair[1]] {
                return Err(Error::InvalidData(format!(
                    "series `{}` with series_id {} was pushed twice",
                    labels.name(pair[0]),
                    series_ids[pair[0]]
                )));
            }
        }
        Ok(SortedSeries {
            config,
            labels,
            series_ids,
            order,
        })
    }
}

/// Series in row order that are waiting for their samples, from [`SeriesBatchBuilder::sort`].
#[derive(Debug)]
pub struct SortedSeries {
    config: SchemaConfig,
    labels: PendingLabels,
    series_ids: Vec<u64>,
    order: Vec<usize>,
}

impl SortedSeries {
    /// Returns the order in which [`build`](Self::build) expects the series. Each number says how many
    /// series were pushed before that one.
    pub fn order(&self) -> &[usize] {
        &self.order
    }

    /// Builds the batch from sample columns in which the series follow [`order`](Self::order).
    ///
    /// `lengths[i]` is the number of samples of the `i`th series in that order, and must not be zero.
    /// Samples of a series that are not sorted by timestamp are sorted in place. The last one wins when
    /// timestamps are equal. If [`SchemaConfig::max_samples_per_chunk`] is set, longer series take
    /// several rows.
    pub fn build(
        self,
        lengths: &[usize],
        mut timestamps_ms: Vec<i64>,
        mut values: Vec<f64>,
    ) -> Result<BuiltBatch> {
        self.check_lengths(lengths, timestamps_ms.len(), values.len())?;
        check_num_samples(values.len())?;

        // Without a chunk size, every series has exactly one row.
        let chunk_cap = self.config.max_samples_per_chunk().unwrap_or(usize::MAX);
        let max_rows = lengths.iter().map(|len| len.div_ceil(chunk_cap)).sum();
        let mut names = StringViewBuilder::with_capacity(max_rows);
        let mut series_ids = Vec::with_capacity(max_rows);
        let mut min_ts = Vec::with_capacity(max_rows);
        let mut max_ts = Vec::with_capacity(max_rows);
        let mut labels = Vec::with_capacity(max_rows);
        let mut offsets = Vec::with_capacity(max_rows + 1);
        offsets.push(0i32);

        let mut time_range = None;
        let mut scratch = Vec::new();
        let mut start = 0;
        // Samples before this have their final position. Falls behind `start` after duplicates.
        let mut kept = 0;
        for (&series, &len) in self.order.iter().zip(lengths) {
            let end = start + len;
            let unique = sort_samples(
                &mut timestamps_ms[start..end],
                &mut values[start..end],
                &mut scratch,
            );
            if kept < start {
                timestamps_ms.copy_within(start..start + unique, kept);
                values.copy_within(start..start + unique, kept);
            }
            let series_end = kept + unique;
            time_range = Some(extend_time_range(
                time_range,
                timestamps_ms[kept],
                timestamps_ms[series_end - 1],
            ));
            while kept < series_end {
                let row_end = series_end.min(kept.saturating_add(chunk_cap));
                names.append_value(self.labels.name(series));
                series_ids.push(self.series_ids[series]);
                min_ts.push(timestamps_ms[kept]);
                max_ts.push(timestamps_ms[row_end - 1]);
                labels.push(self.labels.labels(series));
                // Cannot truncate: `check_num_samples` passed.
                offsets.push(row_end as i32);
                kept = row_end;
            }
            start = end;
        }
        timestamps_ms.truncate(kept);
        values.truncate(kept);

        let meta = file_meta(
            &self.config,
            &self.labels,
            self.order.iter().copied(),
            labels.len(),
            kept,
            time_range,
        );
        let columns = BatchColumns {
            names: names.finish(),
            series_ids,
            min_ts,
            max_ts,
            labels,
            offsets,
            sample_ts: timestamps_ms,
            sample_values: values,
        };
        let batch = columns.into_batch(hot_variant_schema(&self.config))?;
        Ok(BuiltBatch { batch, meta })
    }

    fn check_lengths(&self, lengths: &[usize], timestamps: usize, values: usize) -> Result<()> {
        let error = |message| Err(Error::InvalidData(message));
        if lengths.len() != self.order.len() {
            return error(format!(
                "got {} lengths for {} series",
                lengths.len(),
                self.order.len()
            ));
        }
        if let Some(i) = lengths.iter().position(|&len| len == 0) {
            return error(format!(
                "series `{}` must contain at least one sample",
                self.labels.name(self.order[i])
            ));
        }
        let total = lengths
            .iter()
            .try_fold(0usize, |total, &len| total.checked_add(len));
        if total != Some(timestamps) || timestamps != values {
            return error(format!(
                "got {timestamps} timestamps and {values} values for series lengths that add up to \
                 {total:?}"
            ));
        }
        Ok(())
    }
}

/// Sorts samples by timestamp and moves the last one for each timestamp to the front. Returns how many
/// there are.
fn sort_samples(
    timestamps: &mut [i64],
    values: &mut [f64],
    scratch: &mut Vec<(i64, f64)>,
) -> usize {
    if timestamps.is_sorted_by(|a, b| a < b) {
        return timestamps.len();
    }
    scratch.clear();
    scratch.extend(timestamps.iter().copied().zip(values.iter().copied()));
    sort_keep_last(scratch, 0, |(timestamp, _)| timestamp);
    for (i, &(timestamp, value)) in scratch.iter().enumerate() {
        timestamps[i] = timestamp;
        values[i] = value;
    }
    scratch.len()
}

#[cfg(test)]
mod tests {
    use arrow_array::cast::AsArray;
    use arrow_array::types::{Float64Type, TimestampMillisecondType};

    use super::*;
    use crate::{ChunkBatchBuilder, STALE_NAN, Sample};

    type Series = (
        &'static str,
        &'static [(&'static str, &'static str)],
        &'static [(i64, f64)],
    );

    /// Out of canonical order, with unsorted and repeated labels and timestamps.
    const SERIES: &[Series] = &[
        ("z", &[("pod", "b"), ("job", "x")], &[(5, 1.0), (6, 2.0)]),
        (
            "up",
            &[("job", "x"), ("zone", "1"), ("job", "")],
            &[(3, 1.0), (1, 2.0), (3, 3.0), (2, STALE_NAN), (1, 4.0)],
        ),
        ("up", &[("job", "b")], &[(9, 1.0), (9, 2.0), (9, 3.0)]),
        ("up", &[("job", "a"), ("zone", "2")], &[(-7, 1.5)]),
        (
            "up",
            &[("job", "a"), ("zone", "1")],
            &[(1, 1.0), (2, 2.0), (3, 3.0), (4, 4.0)],
        ),
    ];

    fn sorted(config: &SchemaConfig, series: &[Series]) -> SortedSeries {
        let mut builder = SeriesBatchBuilder::new(config.clone());
        for (name, labels, _) in series {
            builder.push(name, labels.iter().copied()).unwrap();
        }
        builder.sort().unwrap()
    }

    #[test]
    fn matches_chunk_batch_builder() {
        let hot = SchemaConfig::default();
        let no_hot = SchemaConfig::new(Vec::<String>::new()).unwrap();
        for config in [hot, no_hot] {
            for chunk_cap in [None, Some(1), Some(2), Some(3)] {
                let config = config
                    .clone()
                    .with_max_samples_per_chunk(chunk_cap)
                    .unwrap();
                for series in [SERIES, &SERIES[..1], &[]] {
                    let mut expected = ChunkBatchBuilder::new(config.clone());
                    for (name, labels, samples) in series {
                        let samples = samples.iter().map(|&(ts, v)| Sample::new(ts, v));
                        expected
                            .push_series(name, labels.iter().copied(), samples)
                            .unwrap();
                    }
                    let expected = expected.finish().unwrap();

                    let sorted = sorted(&config, series);
                    let in_order = || sorted.order().iter().map(|&i| series[i].2);
                    let lengths: Vec<usize> = in_order().map(<[_]>::len).collect();
                    let (timestamps, values) = in_order().flatten().copied().unzip();
                    let built = sorted.build(&lengths, timestamps, values).unwrap();
                    assert_eq!(built.batch, expected.batch);
                    assert_eq!(built.meta, expected.meta);
                }
            }
        }
    }

    #[test]
    fn sorts_like_chunk_batch_builder() {
        let config = SchemaConfig::default();
        let mut expected = ChunkBatchBuilder::new(config.clone());
        let mut builder = SeriesBatchBuilder::new(config);
        // Empty values mean that the label is absent, which sorts before any value.
        for zone in ["2", "", "10"] {
            for pod in ["b", "", "ab", "a"] {
                for job in ["", "y", "x"] {
                    for name in ["up", "down", "upper"] {
                        let labels = [("zone", zone), ("pod", pod), ("job", job)];
                        builder.push(name, labels).unwrap();
                        let samples = [Sample::new(0, 1.0)];
                        expected.push_series(name, labels, samples).unwrap();
                    }
                }
            }
        }
        let sorted = builder.sort().unwrap();
        let len = sorted.order().len();
        let built = sorted
            .build(&vec![1; len], vec![0; len], vec![1.0; len])
            .unwrap();
        assert_eq!(built.batch, expected.finish().unwrap().batch);
    }

    #[test]
    fn keeps_the_allocations_of_the_columns() {
        let timestamps = vec![1, 2, 3];
        let values = vec![1.0, 2.0, 3.0];
        let expected = (timestamps.as_ptr(), values.as_ptr());
        let built = sorted(&SchemaConfig::default(), &SERIES[..1])
            .build(&[3], timestamps, values)
            .unwrap();
        let samples = built.batch.column(5).as_list::<i32>().values().as_struct();
        let timestamps = samples.column(0).as_primitive::<TimestampMillisecondType>();
        let values = samples.column(1).as_primitive::<Float64Type>();
        let actual = (timestamps.values().as_ptr(), values.values().as_ptr());
        assert_eq!(actual, expected);
    }

    #[test]
    fn rejects_invalid_series_and_columns() {
        let config = SchemaConfig::default();
        let mut builder = SeriesBatchBuilder::new(config.clone());
        assert!(builder.push("", []).is_err());
        builder.push("up", [("job", "a"), ("zone", "")]).unwrap();
        builder.push("up", [("job", "a")]).unwrap();
        assert!(builder.sort().is_err());

        for (lengths, timestamps, values) in [
            (&[2][..], 2, 2),
            (&[2, 0], 2, 2),
            (&[1, 1], 3, 3),
            (&[1, 1], 2, 1),
            (&[usize::MAX, 3], 2, 2),
        ] {
            let sorted = sorted(&config, &SERIES[..2]);
            let built = sorted.build(lengths, vec![0; timestamps], vec![0.0; values]);
            assert!(matches!(built, Err(Error::InvalidData(_))), "{lengths:?}");
        }
    }
}
