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

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::builder::{
    ArrayBuilder, Float64Builder, NullBuilder, StringViewBuilder, TimestampMillisecondBuilder,
    UInt64Builder,
};
use arrow_array::{ArrayRef, ListArray, RecordBatch, StructArray};
use arrow_buffer::{OffsetBuffer, ScalarBuffer};

use crate::labels::{RowLabels, build_labels_column};
use crate::schema::sample_item_field;
use crate::{
    COL_LABELS, COL_NAME, ColumnBounds, Error, FileMeta, LAYOUT_CHUNK_HOT_VARIANT_V1, Result,
    SCHEMA_VERSION, SchemaConfig, compute_series_id, hot_variant_schema, sample_struct_fields,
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

#[derive(Debug)]
struct PendingChunk {
    name: String,
    series_id: u64,
    /// Values aligned with `config.hot_labels()` (empty string when absent).
    hot_values: Vec<String>,
    /// All non-empty labels (excluding `__name__`), sorted by key.
    all_labels: Vec<(String, String)>,
    min_ts: i64,
    max_ts: i64,
    samples: Vec<Sample>,
}

/// Accumulates time-series chunks, enforces canonical sort order, and builds a `chunk_hot_variant_v1`
/// [`RecordBatch`] alongside [`FileMeta`].
#[derive(Debug)]
pub struct ChunkBatchBuilder {
    config: SchemaConfig,
    chunks: Vec<PendingChunk>,
}

impl ChunkBatchBuilder {
    /// Creates a new builder configured by `config`.
    pub fn new(config: SchemaConfig) -> Self {
        Self {
            config,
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

        let mut raw_samples: Vec<Sample> = samples.into_iter().collect();
        if raw_samples.is_empty() {
            return Err(Error::InvalidData(format!(
                "series `{name}` must contain at least one sample"
            )));
        }

        // Sort samples chronologically and deduplicate identical timestamps (last write wins).
        if !raw_samples
            .windows(2)
            .all(|w| w[0].timestamp_ms < w[1].timestamp_ms)
        {
            raw_samples.sort_by_key(|s| s.timestamp_ms);
            let mut write = 0usize;
            for read in 0..raw_samples.len() {
                if write > 0
                    && raw_samples[write - 1].timestamp_ms == raw_samples[read].timestamp_ms
                {
                    raw_samples[write - 1] = raw_samples[read];
                } else {
                    raw_samples[write] = raw_samples[read];
                    write += 1;
                }
            }
            raw_samples.truncate(write);
        }

        let mut canonical_labels: BTreeMap<String, String> = BTreeMap::new();
        for (k, v) in labels {
            if k.is_empty() || k == COL_NAME {
                continue;
            }
            if v.is_empty() {
                canonical_labels.remove(k);
            } else {
                canonical_labels.insert(k.to_owned(), v.to_owned());
            }
        }

        let series_id = compute_series_id(
            name,
            canonical_labels
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_str())),
        );

        let hot_values: Vec<String> = self
            .config
            .hot_labels()
            .iter()
            .map(|k| canonical_labels.get(k).cloned().unwrap_or_default())
            .collect();
        let all_labels: Vec<(String, String)> = canonical_labels.into_iter().collect();

        let chunk_cap = self
            .config
            .max_samples_per_chunk()
            .unwrap_or(raw_samples.len());
        let total = raw_samples.len();
        let mut offset = 0usize;
        while offset < total {
            let end = (offset + chunk_cap).min(total);
            let slice = raw_samples[offset..end].to_vec();
            let min_ts = slice[0].timestamp_ms;
            let max_ts = slice[slice.len() - 1].timestamp_ms;
            self.chunks.push(PendingChunk {
                name: name.to_owned(),
                series_id,
                hot_values: hot_values.clone(),
                all_labels: all_labels.clone(),
                min_ts,
                max_ts,
                samples: slice,
            });
            offset = end;
        }
        Ok(())
    }

    /// Finalizes the accumulated chunks into a canonically sorted [`BuiltBatch`].
    ///
    /// Enforces sort order `(__name__ ASC, [hot_labels ASC], series_id ASC, min_ts ASC)`.
    pub fn finish(mut self) -> Result<BuiltBatch> {
        // Canonical sort order for optimal Vortex RLE/Dict compression and contiguous series scans.
        self.chunks.sort_by(|a, b| {
            a.name
                .cmp(&b.name)
                .then_with(|| a.hot_values.cmp(&b.hot_values))
                .then_with(|| a.series_id.cmp(&b.series_id))
                .then_with(|| a.min_ts.cmp(&b.min_ts))
        });

        let num_rows = self.chunks.len();
        let total_samples: usize = self.chunks.iter().map(|c| c.samples.len()).sum();

        let mut name_b = StringViewBuilder::with_capacity(num_rows);
        let mut sid_b = UInt64Builder::with_capacity(num_rows);
        let mut min_ts_b = TimestampMillisecondBuilder::with_capacity(num_rows);
        let mut max_ts_b = TimestampMillisecondBuilder::with_capacity(num_rows);
        let mut sample_ts_b = TimestampMillisecondBuilder::with_capacity(total_samples);
        let mut sample_val_b = Float64Builder::with_capacity(total_samples);
        let mut offsets = Vec::with_capacity(num_rows + 1);
        offsets.push(0i32);
        let mut hist_b = NullBuilder::new();
        hist_b.append_nulls(num_rows);

        let mut file_min_ts = i64::MAX;
        let mut file_max_ts = i64::MIN;
        let mut metric_names: Vec<String> = Vec::new();
        // Aligned with `config.hot_labels()`; `None` when no row has the label.
        let mut hot_bounds: Vec<Option<ColumnBounds>> = vec![None; self.config.hot_labels().len()];

        for chunk in &self.chunks {
            name_b.append_value(&chunk.name);
            sid_b.append_value(chunk.series_id);
            min_ts_b.append_value(chunk.min_ts);
            max_ts_b.append_value(chunk.max_ts);

            file_min_ts = file_min_ts.min(chunk.min_ts);
            file_max_ts = file_max_ts.max(chunk.max_ts);
            // Chunks are sorted by name, so equal names are adjacent.
            if metric_names.last() != Some(&chunk.name) {
                metric_names.push(chunk.name.clone());
            }

            for (bounds, hot_val) in hot_bounds.iter_mut().zip(&chunk.hot_values) {
                if hot_val.is_empty() {
                    continue;
                }
                match bounds {
                    Some(b) => b.observe(hot_val),
                    None => *bounds = Some(ColumnBounds::single(hot_val)),
                }
            }

            for s in &chunk.samples {
                sample_ts_b.append_value(s.timestamp_ms);
                sample_val_b.append_value(s.value);
            }
            let next_offset = i32::try_from(sample_ts_b.len()).map_err(|_| {
                Error::InvalidData("total samples in a single batch exceed i32::MAX".to_owned())
            })?;
            offsets.push(next_offset);
        }

        let schema = hot_variant_schema(&self.config);
        let row_labels: Vec<RowLabels<'_>> = self
            .chunks
            .iter()
            .map(|chunk| RowLabels {
                hot_values: &chunk.hot_values,
                all_labels: &chunk.all_labels,
            })
            .collect();
        let labels_col = build_labels_column(
            schema.field_with_name(COL_LABELS)?,
            self.config.hot_labels(),
            &row_labels,
        )?;

        let sample_struct = StructArray::try_new(
            sample_struct_fields(),
            vec![
                Arc::new(sample_ts_b.finish()) as ArrayRef,
                Arc::new(sample_val_b.finish()) as ArrayRef,
            ],
            None,
        )?;
        let samples_col = ListArray::try_new(
            Arc::new(sample_item_field()),
            OffsetBuffer::new(ScalarBuffer::from(offsets)),
            Arc::new(sample_struct),
            None,
        )?;

        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(name_b.finish()),
                Arc::new(sid_b.finish()),
                Arc::new(min_ts_b.finish()),
                Arc::new(max_ts_b.finish()),
                labels_col,
                Arc::new(samples_col),
                Arc::new(hist_b.finish()),
            ],
        )?;

        let meta = FileMeta {
            min_ts: if num_rows == 0 { 0 } else { file_min_ts },
            max_ts: if num_rows == 0 { 0 } else { file_max_ts },
            row_count: num_rows as u64,
            sample_count: total_samples as u64,
            size_bytes: 0,
            metric_names,
            hot_label_bounds: self
                .config
                .hot_labels()
                .iter()
                .zip(hot_bounds)
                .filter_map(|(label, bounds)| Some((label.clone(), bounds?)))
                .collect(),
            schema_version: SCHEMA_VERSION.to_owned(),
            layout: LAYOUT_CHUNK_HOT_VARIANT_V1.to_owned(),
            hot_labels: self.config.hot_labels().to_vec(),
        };

        Ok(BuiltBatch { batch, meta })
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
}
