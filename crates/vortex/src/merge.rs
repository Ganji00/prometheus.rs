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

//! K-way overlapping chunk merge and timestamp deduplication for `chunk_hot_variant_v1` batches
//! and `.vortex` files.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BinaryHeap, HashSet};
use std::path::Path;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, TimestampMillisecondType, UInt64Type};
use arrow_array::{
    Array, ArrayRef, BinaryViewArray, Float64Array, ListArray, NullArray, RecordBatch,
    StringViewArray, StructArray, TimestampMillisecondArray, UInt64Array,
};
use arrow_buffer::{OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use parquet_variant::Variant;
use prometheus_schema::{
    BuiltBatch, COL_HISTOGRAM, COL_LABELS, COL_MAX_TS, COL_MIN_TS, COL_NAME, COL_SAMPLES,
    COL_SERIES_ID, ColumnBounds, FileMeta, LAYOUT_CHUNK_HOT_VARIANT_V1, META_LAYOUT,
    META_SCHEMA_VERSION, SCHEMA_VERSION, Sample, sample_struct_fields, validate_schema,
};
use vortex::buffer::ByteBuffer;
use vortex::session::VortexSession;

use crate::{
    CompressionPreset, Error, Result, open_vortex_buffer, open_vortex_file, read_all_batches,
    validate_matching_schema, write_vortex_bytes, write_vortex_file,
};

/// Typed column views into one validated, non-empty `chunk_hot_variant_v1` [`RecordBatch`].
struct BatchView<'a> {
    names: &'a StringViewArray,
    series_ids: &'a [u64],
    min_ts: &'a [i64],
    labels_arr: &'a dyn Array,
    label_metadata: &'a BinaryViewArray,
    label_value: &'a BinaryViewArray,
    /// Per-hot-label `typed_value` string column in schema sort-key order (parent `typed_value`
    /// and per-label field structs are validated non-null in [`BatchView::try_new`]).
    hot_cols: Vec<&'a StringViewArray>,
    sample_offsets: &'a [i32],
    sample_ts: &'a [i64],
    sample_vals: &'a [f64],
    num_rows: usize,
}

impl<'a> BatchView<'a> {
    fn try_new(
        batch: &'a RecordBatch,
        target_schema: &Schema,
        hot_labels: &[String],
        batch_idx: usize,
    ) -> Result<Self> {
        // `RecordBatch::try_new` uses `equals_datatype`, which ignores nested struct/list field
        // names and metadata. Require exact `DataType` equality so renamed nested fields cannot
        // bypass checks or trigger mismatched downcasts.
        if batch.num_columns() != target_schema.fields().len() {
            return Err(Error::InvalidMerge(format!(
                "batch {batch_idx} has {} columns, expected {}",
                batch.num_columns(),
                target_schema.fields().len()
            )));
        }
        for (i, field) in target_schema.fields().iter().enumerate() {
            let actual = batch.column(i).data_type();
            if actual != field.data_type() {
                return Err(Error::InvalidMerge(format!(
                    "batch {batch_idx} column `{}` data type {actual:?} does not match schema {:?}",
                    field.name(),
                    field.data_type()
                )));
            }
        }

        let col_type_err = |col: &str, expected: &str| {
            Error::InvalidMerge(format!("batch {batch_idx} `{col}` must be {expected}"))
        };
        let names = batch
            .column_by_name(COL_NAME)
            .ok_or_else(|| Error::InvalidMerge(format!("batch {batch_idx} missing `{COL_NAME}`")))?
            .as_string_view_opt()
            .ok_or_else(|| col_type_err(COL_NAME, "Utf8View"))?;
        let series_ids_arr = batch
            .column_by_name(COL_SERIES_ID)
            .ok_or_else(|| {
                Error::InvalidMerge(format!("batch {batch_idx} missing `{COL_SERIES_ID}`"))
            })?
            .as_primitive_opt::<UInt64Type>()
            .ok_or_else(|| col_type_err(COL_SERIES_ID, "UInt64"))?;
        let min_ts_arr = batch
            .column_by_name(COL_MIN_TS)
            .ok_or_else(|| {
                Error::InvalidMerge(format!("batch {batch_idx} missing `{COL_MIN_TS}`"))
            })?
            .as_primitive_opt::<TimestampMillisecondType>()
            .ok_or_else(|| col_type_err(COL_MIN_TS, "Timestamp(ms)"))?;
        let max_ts_arr = batch
            .column_by_name(COL_MAX_TS)
            .ok_or_else(|| {
                Error::InvalidMerge(format!("batch {batch_idx} missing `{COL_MAX_TS}`"))
            })?
            .as_primitive_opt::<TimestampMillisecondType>()
            .ok_or_else(|| col_type_err(COL_MAX_TS, "Timestamp(ms)"))?;
        let labels_col = batch.column_by_name(COL_LABELS).ok_or_else(|| {
            Error::InvalidMerge(format!("batch {batch_idx} missing `{COL_LABELS}`"))
        })?;
        let samples_list = batch
            .column_by_name(COL_SAMPLES)
            .ok_or_else(|| {
                Error::InvalidMerge(format!("batch {batch_idx} missing `{COL_SAMPLES}`"))
            })?
            .as_list_opt::<i32>()
            .ok_or_else(|| col_type_err(COL_SAMPLES, "List<i32>"))?;

        if names.null_count() > 0
            || series_ids_arr.null_count() > 0
            || min_ts_arr.null_count() > 0
            || max_ts_arr.null_count() > 0
            || labels_col.null_count() > 0
            || samples_list.null_count() > 0
        {
            return Err(Error::InvalidMerge(format!(
                "batch {batch_idx} contains unexpected nulls in non-nullable core columns"
            )));
        }

        let labels_struct = labels_col
            .as_struct_opt()
            .ok_or_else(|| col_type_err(COL_LABELS, "Struct"))?;
        let label_metadata = labels_struct
            .column_by_name("metadata")
            .ok_or_else(|| {
                Error::InvalidMerge(format!("batch {batch_idx} `labels` missing `metadata`"))
            })?
            .as_binary_view_opt()
            .ok_or_else(|| col_type_err("labels.metadata", "BinaryView"))?;
        if label_metadata.null_count() > 0 {
            return Err(Error::InvalidMerge(format!(
                "batch {batch_idx} `labels.metadata` contains null rows"
            )));
        }
        let label_value = labels_struct
            .column_by_name("value")
            .ok_or_else(|| {
                Error::InvalidMerge(format!("batch {batch_idx} `labels` missing `value`"))
            })?
            .as_binary_view_opt()
            .ok_or_else(|| col_type_err("labels.value", "BinaryView"))?;
        let hot_cols = if hot_labels.is_empty() {
            Vec::new()
        } else {
            let typed = labels_struct
                .column_by_name("typed_value")
                .ok_or_else(|| {
                    Error::InvalidMerge(format!(
                        "batch {batch_idx} `labels` missing shredded `typed_value` struct"
                    ))
                })?
                .as_struct_opt()
                .ok_or_else(|| col_type_err("labels.typed_value", "Struct"))?;
            // Fail closed on null `typed_value` rows so unshredded top-level Variant fallbacks
            // cannot masquerade as rows with all hot labels absent, and so child fallback null
            // counts below equal logical null counts.
            if typed.null_count() > 0 {
                return Err(Error::InvalidMerge(format!(
                    "batch {batch_idx} `labels.typed_value` contains null rows"
                )));
            }
            let mut cols = Vec::with_capacity(hot_labels.len());
            for key in hot_labels {
                let hot_struct = typed
                    .column_by_name(key)
                    .ok_or_else(|| {
                        Error::InvalidMerge(format!(
                            "batch {batch_idx} `labels.typed_value` missing hot label `{key}`"
                        ))
                    })?
                    .as_struct_opt()
                    .ok_or_else(|| {
                        Error::InvalidMerge(format!(
                            "batch {batch_idx} hot label `{key}` must be a Struct"
                        ))
                    })?;
                if hot_struct.null_count() > 0 {
                    return Err(Error::InvalidMerge(format!(
                        "batch {batch_idx} hot label `{key}` struct contains null rows"
                    )));
                }
                // Fail closed if a shredded hot label carries a non-string Variant fallback value
                // instead of `typed_value: Utf8View`, since canonical sort order compares strings.
                if let Some(fallback) = hot_struct.column_by_name("value")
                    && fallback.null_count() != fallback.len()
                {
                    return Err(Error::InvalidMerge(format!(
                        "batch {batch_idx} hot label `{key}` has non-null binary fallback value"
                    )));
                }
                let sv = hot_struct
                    .column_by_name("typed_value")
                    .ok_or_else(|| {
                        Error::InvalidMerge(format!(
                            "batch {batch_idx} hot label `{key}` missing `typed_value`"
                        ))
                    })?
                    .as_string_view_opt()
                    .ok_or_else(|| {
                        Error::InvalidMerge(format!(
                            "batch {batch_idx} hot label `{key}` `typed_value` must be Utf8View"
                        ))
                    })?;
                cols.push(sv);
            }
            cols
        };

        let sample_struct = samples_list
            .values()
            .as_struct_opt()
            .ok_or_else(|| col_type_err("samples.item", "Struct"))?;
        let ts_col = sample_struct
            .column_by_name("timestamp")
            .ok_or_else(|| {
                Error::InvalidMerge(format!(
                    "batch {batch_idx} sample struct missing `timestamp`"
                ))
            })?
            .as_primitive_opt::<TimestampMillisecondType>()
            .ok_or_else(|| col_type_err("samples.item.timestamp", "Timestamp(ms)"))?;
        let val_col = sample_struct
            .column_by_name("value")
            .ok_or_else(|| {
                Error::InvalidMerge(format!("batch {batch_idx} sample struct missing `value`"))
            })?
            .as_primitive_opt::<Float64Type>()
            .ok_or_else(|| col_type_err("samples.item.value", "Float64"))?;
        if sample_struct.null_count() > 0 || ts_col.null_count() > 0 || val_col.null_count() > 0 {
            return Err(Error::InvalidMerge(format!(
                "batch {batch_idx} contains null sample structs or fields"
            )));
        }
        let sample_ts = ts_col.values().as_ref();
        let sample_vals = val_col.values().as_ref();
        let sample_offsets = samples_list.value_offsets();

        let view = Self {
            names,
            series_ids: series_ids_arr.values().as_ref(),
            min_ts: min_ts_arr.values().as_ref(),
            labels_arr: labels_col.as_ref(),
            label_metadata,
            label_value,
            hot_cols,
            sample_offsets,
            sample_ts,
            sample_vals,
            num_rows: batch.num_rows(),
        };
        view.validate_sorted_and_non_empty(batch_idx)?;
        Ok(view)
    }

    #[inline]
    fn name(&self, row: usize) -> &'a str {
        self.names.value(row)
    }

    #[inline]
    fn hot_value(&self, row: usize, hot_idx: usize) -> Option<&'a str> {
        let sv = self.hot_cols[hot_idx];
        if sv.is_null(row) {
            return None;
        }
        // Prometheus treats empty label values as absent, matching `ChunkBatchBuilder` and
        // `compute_series_id`.
        let val = sv.value(row);
        (!val.is_empty()).then_some(val)
    }

    #[inline]
    fn cmp_series_key(&self, row: usize, other: &Self, other_row: usize) -> Ordering {
        self.name(row)
            .cmp(other.name(other_row))
            .then_with(|| {
                for i in 0..self.hot_cols.len() {
                    let ord = self.hot_value(row, i).cmp(&other.hot_value(other_row, i));
                    if ord != Ordering::Equal {
                        return ord;
                    }
                }
                Ordering::Equal
            })
            .then_with(|| self.series_ids[row].cmp(&other.series_ids[other_row]))
    }

    #[inline]
    fn cmp_row_key(&self, row: usize, other: &Self, other_row: usize) -> Ordering {
        self.cmp_series_key(row, other, other_row)
            .then_with(|| self.min_ts[row].cmp(&other.min_ts[other_row]))
    }

    #[inline]
    fn residual_value(&self, row: usize) -> Option<&'a [u8]> {
        (!self.label_value.is_null(row)).then(|| self.label_value.value(row))
    }

    /// Checks whether two rows with matching `(__name__, [hot_labels], series_id)` also carry the
    /// same residual Variant labels. Identical raw `(metadata, value)` bytes return immediately
    /// without decoding; mismatched encodings fall back to decoding and comparing the sorted
    /// non-empty `(key, value)` pairs.
    #[inline]
    fn residual_labels_equal(&self, row: usize, other: &Self, other_row: usize) -> Result<bool> {
        let a_val = self.residual_value(row);
        let b_val = other.residual_value(other_row);
        match (a_val, b_val) {
            (None, None) => Ok(true),
            (Some(av), Some(bv))
                if self.label_metadata.value(row) == other.label_metadata.value(other_row)
                    && av == bv =>
            {
                Ok(true)
            }
            _ => {
                let a = decode_residual_labels(self.label_metadata.value(row), a_val)?;
                let b = decode_residual_labels(other.label_metadata.value(other_row), b_val)?;
                Ok(a == b)
            }
        }
    }

    #[inline]
    fn sample_slice(&self, row: usize) -> (&'a [i64], &'a [f64]) {
        let start = self.sample_offsets[row] as usize;
        let end = self.sample_offsets[row + 1] as usize;
        (&self.sample_ts[start..end], &self.sample_vals[start..end])
    }

    fn validate_sorted_and_non_empty(&self, batch_idx: usize) -> Result<()> {
        for row in 0..self.num_rows {
            if self.name(row).is_empty() {
                return Err(Error::InvalidMerge(format!(
                    "batch {batch_idx} row {row} has empty `{COL_NAME}`"
                )));
            }
            let start = self.sample_offsets[row];
            let end = self.sample_offsets[row + 1];
            if start < 0 || end <= start {
                return Err(Error::InvalidMerge(format!(
                    "batch {batch_idx} row {row} must contain at least one sample"
                )));
            }
            if row > 0 && self.cmp_row_key(row - 1, self, row) == Ordering::Greater {
                return Err(Error::InvalidMerge(format!(
                    "batch {batch_idx} is not in canonical sort order at row {row}"
                )));
            }
        }
        Ok(())
    }
}

/// Min-heap cursor referencing `(batch_idx, row)` inside `views`.
struct HeapCursor<'a> {
    views: &'a [BatchView<'a>],
    batch_idx: usize,
    row: usize,
}

impl PartialEq for HeapCursor<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for HeapCursor<'_> {}

impl PartialOrd for HeapCursor<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for HeapCursor<'_> {
    fn cmp(&self, other: &Self) -> Ordering {
        // Reversed for `BinaryHeap` (max-heap -> min-heap on canonical key, then batch index).
        let ord = self.views[self.batch_idx]
            .cmp_row_key(self.row, &self.views[other.batch_idx], other.row)
            .then_with(|| self.batch_idx.cmp(&other.batch_idx))
            .then_with(|| self.row.cmp(&other.row));
        ord.reverse()
    }
}

/// Merges sorted `chunk_hot_variant_v1` Arrow [`RecordBatch`]es into one canonically sorted
/// [`BuiltBatch`], coalescing overlapping chunks per series and deduplicating equal timestamps.
///
/// Inputs must share the exact same validated `chunk_hot_variant_v1` schema (fields, hot labels,
/// and metadata) containing only the required core columns and an optional nullable `histogram`
/// column of type `Null` (duplicate field names and extra extension columns such as `tenant_id`
/// are rejected with [`Error::InvalidMerge`]). Each batch must already be in canonical sort order
/// `(__name__ ASC, [hot_labels ASC], series_id ASC, min_ts ASC)`. The merged output preserves the
/// input schema's column order by matching fields by name.
///
/// Chunks are grouped by `(__name__, [hot_labels], series_id)`. When multiple chunks share a
/// series key, their residual `ParquetVariant` labels are verified equal (fast-path raw byte
/// equality, falling back to Variant decoding when metadata dictionaries differ). If residual
/// labels differ (for example on an XXH3-64 hash collision or corrupted `series_id`), this returns
/// [`Error::InvalidMerge`] rather than silently merging distinct series; unlike Go Prometheus's
/// in-memory head (`tsdb/head.go#L1820-L1832`), which chains colliding series separately,
/// `chunk_hot_variant_v1` defines no canonical sort tie-breaker past `series_id`.
///
/// When two chunks for the same series contain identical timestamps, the sample from the later
/// input batch (or later row within the same batch) wins, preserving exact IEEE-754 `STALE_NAN`
/// bit patterns. Label rows are copied directly from the input `ParquetVariant` arrays via Arrow
/// `interleave` without decoding or re-shredding residual labels.
///
/// If `max_samples_per_chunk` is `Some(cap)`, merged series exceeding `cap` samples are split into
/// chronological chunk rows of at most `cap` samples.
///
/// Intended for small, bounded local merges (such as coalescing 10s WAL parts into a 1m/5m L0
/// file). All inputs stay in memory simultaneously and the merged output is materialized as a
/// single [`RecordBatch`], which cannot exceed `i32::MAX` total samples because `samples` uses a
/// 32-bit Arrow `ListArray`.
pub fn merge_overlapping_batches(
    batches: &[RecordBatch],
    max_samples_per_chunk: Option<usize>,
) -> Result<BuiltBatch> {
    merge_batches_with_groups(batches, "batch", None, max_samples_per_chunk)
}

fn merge_batches_with_groups(
    batches: &[RecordBatch],
    input_kind: &str,
    input_ids: Option<&[usize]>,
    max_samples_per_chunk: Option<usize>,
) -> Result<BuiltBatch> {
    if batches.is_empty() {
        return Err(Error::InvalidMerge(
            "at least one batch is required".to_owned(),
        ));
    }
    validate_max_samples(max_samples_per_chunk)?;

    let target_schema = batches[0].schema();
    let hot_labels = validate_schema(target_schema.as_ref())?;
    validate_merge_schema_fields(target_schema.as_ref())?;
    for (idx, batch) in batches.iter().enumerate().skip(1) {
        validate_matching_schema(
            target_schema.as_ref(),
            &hot_labels,
            batch.schema().as_ref(),
            "batch",
            idx,
        )?;
    }

    let mut views: Vec<BatchView<'_>> = Vec::with_capacity(batches.len());
    let mut prev_input_id: Option<usize> = None;
    for (idx, batch) in batches.iter().enumerate() {
        if batch.num_rows() == 0 {
            continue;
        }
        let view = BatchView::try_new(batch, target_schema.as_ref(), &hot_labels, idx)?;
        if let Some(ids) = input_ids {
            let cur_id = ids[idx];
            if prev_input_id == Some(cur_id)
                && views.last().is_some_and(|prev| {
                    prev.cmp_row_key(prev.num_rows - 1, &view, 0) == Ordering::Greater
                })
            {
                return Err(Error::InvalidMerge(format!(
                    "{input_kind} {cur_id} is not in canonical sort order across chunk boundary"
                )));
            }
            prev_input_id = Some(cur_id);
        }
        views.push(view);
    }

    if views.is_empty() {
        return Ok(empty_built_batch(target_schema, &hot_labels));
    }

    let estimated_rows: usize = views
        .iter()
        .fold(0usize, |acc, v| acc.saturating_add(v.num_rows));
    // Count only the active offset span so sliced `ListArray` batches (which keep the unsliced
    // backing `values` buffer) do not over-allocate. Cap at `i32::MAX`, the `ListArray` limit.
    let estimated_samples: usize = views
        .iter()
        .fold(0usize, |acc, v| {
            let active = (v.sample_offsets[v.num_rows] as usize) - (v.sample_offsets[0] as usize);
            acc.saturating_add(active)
        })
        .min(i32::MAX as usize);

    let mut heap = BinaryHeap::with_capacity(views.len());
    for batch_idx in 0..views.len() {
        heap.push(HeapCursor {
            views: &views,
            batch_idx,
            row: 0,
        });
    }

    let mut row_sources: Vec<(usize, usize)> = Vec::with_capacity(estimated_rows);
    let mut out_series_ids: Vec<u64> = Vec::with_capacity(estimated_rows);
    let mut out_min_ts: Vec<i64> = Vec::with_capacity(estimated_rows);
    let mut out_max_ts: Vec<i64> = Vec::with_capacity(estimated_rows);
    let mut out_sample_ts: Vec<i64> = Vec::with_capacity(estimated_samples);
    let mut out_sample_vals: Vec<f64> = Vec::with_capacity(estimated_samples);
    let mut out_offsets: Vec<i32> = Vec::with_capacity(estimated_rows + 1);
    out_offsets.push(0);

    let mut metric_names: Vec<String> = Vec::new();
    let mut hot_bounds: Vec<Option<ColumnBounds>> = vec![None; hot_labels.len()];
    let mut file_min_ts = i64::MAX;
    let mut file_max_ts = i64::MIN;

    let mut matching_chunks: Vec<(usize, usize)> = Vec::new();
    let mut series_samples: Vec<Sample> = Vec::new();

    while let Some(first) = heap.pop() {
        let rep_batch = first.batch_idx;
        let rep_row = first.row;

        matching_chunks.clear();
        matching_chunks.push((rep_batch, rep_row));
        if rep_row + 1 < views[rep_batch].num_rows {
            heap.push(HeapCursor {
                views: &views,
                batch_idx: rep_batch,
                row: rep_row + 1,
            });
        }

        // Drain every chunk belonging to this same series across all inputs.
        while let Some(top) = heap.peek() {
            if views[top.batch_idx].cmp_series_key(top.row, &views[rep_batch], rep_row)
                != Ordering::Equal
            {
                break;
            }
            let next = heap.pop().expect("peeked element exists");
            matching_chunks.push((next.batch_idx, next.row));
            if next.row + 1 < views[next.batch_idx].num_rows {
                heap.push(HeapCursor {
                    views: &views,
                    batch_idx: next.batch_idx,
                    row: next.row + 1,
                });
            }
        }

        // Process chunks in input precedence order `(batch_idx, row)` so a later input always
        // overwrites an earlier input on equal timestamps during stable deduplication.
        if matching_chunks.len() > 1 {
            matching_chunks.sort_unstable();
            let (first_b, first_r) = matching_chunks[0];
            for &(b_idx, r_idx) in &matching_chunks[1..] {
                if !views[first_b].residual_labels_equal(first_r, &views[b_idx], r_idx)? {
                    return Err(Error::InvalidMerge(format!(
                        "series_id collision for `{}` (series_id={}): residual labels differ",
                        views[first_b].name(first_r),
                        views[first_b].series_ids[first_r]
                    )));
                }
            }
        }

        series_samples.clear();
        for &(b_idx, r_idx) in &matching_chunks {
            let (ts, vals) = views[b_idx].sample_slice(r_idx);
            series_samples.extend(ts.iter().zip(vals.iter()).map(|(&t, &v)| Sample::new(t, v)));
        }
        sort_and_dedup_keep_last(&mut series_samples);

        // Use the latest matching chunk row as the representative source for labels and name.
        let &(src_batch, src_row) = matching_chunks
            .last()
            .expect("matching_chunks is non-empty");
        let src_view = &views[src_batch];
        let name = src_view.name(src_row);
        if metric_names.last().map(String::as_str) != Some(name) {
            metric_names.push(name.to_owned());
        }
        for (i, bounds) in hot_bounds.iter_mut().enumerate() {
            if let Some(val) = src_view.hot_value(src_row, i) {
                match bounds {
                    Some(b) => b.observe(val),
                    None => *bounds = Some(ColumnBounds::single(val)),
                }
            }
        }

        let sid = src_view.series_ids[src_row];
        let total = series_samples.len();
        let cap = max_samples_per_chunk.unwrap_or(total);

        file_min_ts = file_min_ts.min(series_samples[0].timestamp_ms);
        file_max_ts = file_max_ts.max(series_samples[total - 1].timestamp_ms);

        for chunk in series_samples.chunks(cap) {
            let next_offset = i32::try_from(out_sample_ts.len().saturating_add(chunk.len()))
                .map_err(|_| {
                    prometheus_schema::Error::InvalidData(
                        "total samples in merged batch exceed i32::MAX".to_owned(),
                    )
                })?;
            row_sources.push((src_batch, src_row));
            out_series_ids.push(sid);
            out_min_ts.push(chunk[0].timestamp_ms);
            out_max_ts.push(chunk[chunk.len() - 1].timestamp_ms);
            out_sample_ts.extend(chunk.iter().map(|s| s.timestamp_ms));
            out_sample_vals.extend(chunk.iter().map(|s| s.value));
            out_offsets.push(next_offset);
        }
    }

    let num_rows = row_sources.len();
    let sample_count = out_sample_ts.len() as u64;

    let name_arrays: Vec<&dyn Array> = views.iter().map(|v| v.names as &dyn Array).collect();
    let label_arrays: Vec<&dyn Array> = views.iter().map(|v| v.labels_arr).collect();
    let names_col = arrow_select::interleave::interleave(&name_arrays, &row_sources)?;
    let labels_col = arrow_select::interleave::interleave(&label_arrays, &row_sources)?;

    let sample_fields = sample_struct_fields();
    let sample_item_field = Arc::new(Field::new(
        "item",
        DataType::Struct(sample_fields.clone()),
        false,
    ));
    let sample_struct = StructArray::try_new(
        sample_fields,
        vec![
            Arc::new(TimestampMillisecondArray::from(out_sample_ts)) as ArrayRef,
            Arc::new(Float64Array::from(out_sample_vals)) as ArrayRef,
        ],
        None,
    )?;
    let samples_col = ListArray::try_new(
        sample_item_field,
        OffsetBuffer::new(ScalarBuffer::from(out_offsets)),
        Arc::new(sample_struct),
        None,
    )?;

    let mut names_col = Some(names_col);
    let mut series_ids_col: Option<ArrayRef> = Some(Arc::new(UInt64Array::from(out_series_ids)));
    let mut min_ts_col: Option<ArrayRef> =
        Some(Arc::new(TimestampMillisecondArray::from(out_min_ts)));
    let mut max_ts_col: Option<ArrayRef> =
        Some(Arc::new(TimestampMillisecondArray::from(out_max_ts)));
    let mut labels_col = Some(labels_col);
    let mut samples_col: Option<ArrayRef> = Some(Arc::new(samples_col));

    let mut columns = Vec::with_capacity(target_schema.fields().len());
    for field in target_schema.fields() {
        let name = field.name().as_str();
        let col = match name {
            COL_NAME => names_col.take(),
            COL_SERIES_ID => series_ids_col.take(),
            COL_MIN_TS => min_ts_col.take(),
            COL_MAX_TS => max_ts_col.take(),
            COL_LABELS => labels_col.take(),
            COL_SAMPLES => samples_col.take(),
            COL_HISTOGRAM => Some(Arc::new(NullArray::new(num_rows)) as ArrayRef),
            _ => {
                return Err(Error::InvalidMerge(format!(
                    "unsupported extension column `{name}` in merge schema"
                )));
            }
        }
        .ok_or_else(|| Error::InvalidMerge(format!("duplicate column `{name}` in merge schema")))?;
        columns.push(col);
    }

    let batch = RecordBatch::try_new(Arc::clone(&target_schema), columns)?;

    let meta = build_file_meta(
        target_schema.as_ref(),
        &hot_labels,
        file_min_ts,
        file_max_ts,
        num_rows as u64,
        sample_count,
        metric_names,
        hot_bounds,
    );

    Ok(BuiltBatch { batch, meta })
}

/// Merges overlapping `.vortex` buffers into one canonically sorted `.vortex` buffer and
/// finalized [`FileMeta`] (with `size_bytes` populated).
///
/// Later buffers in `buffers` win when two inputs contain the same
/// `(__name__, [hot_labels], series_id, timestamp_ms)`. Schema, sort-order, residual-label
/// collision, within-input precedence, and `max_samples_per_chunk` rules match
/// [`merge_overlapping_batches`].
///
/// All decoded input batches are held in memory at once and combined into a single output batch
/// (at most `i32::MAX` total samples), targeting small local merges rather than streaming
/// bounded-memory compaction.
///
/// Opening buffers, decoding Vortex chunks into Arrow, and running [`merge_overlapping_batches`]
/// execute synchronously on the calling async task. Callers on a latency-sensitive Tokio runtime
/// should offload large merges to `tokio::task::spawn_blocking` or a dedicated CPU pool.
pub async fn merge_overlapping_buffers(
    session: &VortexSession,
    buffers: &[(ByteBuffer, SchemaRef)],
    max_samples_per_chunk: Option<usize>,
    preset: CompressionPreset,
) -> Result<(ByteBuffer, FileMeta)> {
    if buffers.is_empty() {
        return Err(Error::InvalidMerge(
            "at least one buffer is required".to_owned(),
        ));
    }
    validate_max_samples(max_samples_per_chunk)?;
    let target_schema = &buffers[0].1;
    let target_hot = validate_schema(target_schema.as_ref())?;
    validate_merge_schema_fields(target_schema.as_ref())?;
    for (idx, (_, schema)) in buffers.iter().enumerate().skip(1) {
        validate_matching_schema(
            target_schema.as_ref(),
            &target_hot,
            schema.as_ref(),
            "buffer",
            idx,
        )?;
    }

    let mut all_batches = Vec::with_capacity(buffers.len());
    let mut input_ids = Vec::with_capacity(buffers.len());
    for (input_idx, (bytes, schema)) in buffers.iter().enumerate() {
        let file = open_vortex_buffer(session, bytes.clone())?;
        let batches = read_all_batches(&file, schema.as_ref()).await?;
        if batches.is_empty() {
            all_batches.push(RecordBatch::new_empty(Arc::clone(schema)));
            input_ids.push(input_idx);
        } else {
            let count = batches.len();
            all_batches.extend(batches);
            input_ids.extend(std::iter::repeat_n(input_idx, count));
        }
    }

    let built = merge_batches_with_groups(
        &all_batches,
        "buffer",
        Some(&input_ids),
        max_samples_per_chunk,
    )?;
    write_vortex_bytes(session, &built, preset).await
}

/// Reads and merges overlapping local `.vortex` files into an in-memory `.vortex` [`ByteBuffer`]
/// and finalized [`FileMeta`] (suitable for uploading directly to object storage).
///
/// Later files in `inputs` win when two files contain the same
/// `(__name__, [hot_labels], series_id, timestamp_ms)`. Schema, sort-order, residual-label
/// collision, within-input precedence, and `max_samples_per_chunk` rules match
/// [`merge_overlapping_batches`].
///
/// All decoded input files are held in memory at once and combined into a single output batch (at
/// most `i32::MAX` total samples), targeting small local merges rather than streaming
/// bounded-memory compaction.
///
/// Decoding Vortex chunks into Arrow and running [`merge_overlapping_batches`] execute
/// synchronously on the calling async task. Callers on a latency-sensitive Tokio runtime should
/// offload large merges to `tokio::task::spawn_blocking` or a dedicated CPU pool.
pub async fn merge_overlapping_files_to_bytes<P: AsRef<Path>>(
    session: &VortexSession,
    inputs: &[P],
    schema: &Schema,
    max_samples_per_chunk: Option<usize>,
    preset: CompressionPreset,
) -> Result<(ByteBuffer, FileMeta)> {
    let built = load_and_merge_files(session, inputs, schema, max_samples_per_chunk).await?;
    write_vortex_bytes(session, &built, preset).await
}

/// Reads and merges overlapping local `.vortex` files and atomically writes the merged output to
/// `output_path`, returning the finalized [`FileMeta`] with `size_bytes` populated.
///
/// Later files in `inputs` win when two files contain the same
/// `(__name__, [hot_labels], series_id, timestamp_ms)`. Schema, sort-order, residual-label
/// collision, within-input precedence, and `max_samples_per_chunk` rules match
/// [`merge_overlapping_batches`]. Parent-directory, rename, and post-rename `fsync` semantics
/// follow [`write_vortex_file`].
///
/// All decoded input files are held in memory at once and combined into a single output batch (at
/// most `i32::MAX` total samples), targeting small local merges rather than streaming
/// bounded-memory compaction.
///
/// Decoding Vortex chunks into Arrow and running [`merge_overlapping_batches`] execute
/// synchronously on the calling async task. Callers on a latency-sensitive Tokio runtime should
/// offload large merges to `tokio::task::spawn_blocking` or a dedicated CPU pool.
pub async fn merge_overlapping_files<P: AsRef<Path>>(
    session: &VortexSession,
    inputs: &[P],
    schema: &Schema,
    output_path: impl AsRef<Path>,
    max_samples_per_chunk: Option<usize>,
    preset: CompressionPreset,
) -> Result<FileMeta> {
    let built = load_and_merge_files(session, inputs, schema, max_samples_per_chunk).await?;
    write_vortex_file(session, output_path, &built, preset).await
}

async fn load_and_merge_files<P: AsRef<Path>>(
    session: &VortexSession,
    inputs: &[P],
    schema: &Schema,
    max_samples_per_chunk: Option<usize>,
) -> Result<BuiltBatch> {
    if inputs.is_empty() {
        return Err(Error::InvalidMerge(
            "at least one input file is required".to_owned(),
        ));
    }
    validate_max_samples(max_samples_per_chunk)?;
    validate_schema(schema)?;
    validate_merge_schema_fields(schema)?;
    let schema_ref = Arc::new(schema.clone());

    let mut all_batches = Vec::with_capacity(inputs.len());
    let mut input_ids = Vec::with_capacity(inputs.len());
    for (input_idx, path) in inputs.iter().enumerate() {
        let file = open_vortex_file(session, path).await?;
        let batches = read_all_batches(&file, schema).await?;
        if batches.is_empty() {
            all_batches.push(RecordBatch::new_empty(Arc::clone(&schema_ref)));
            input_ids.push(input_idx);
        } else {
            let count = batches.len();
            all_batches.extend(batches);
            input_ids.extend(std::iter::repeat_n(input_idx, count));
        }
    }

    merge_batches_with_groups(
        &all_batches,
        "file",
        Some(&input_ids),
        max_samples_per_chunk,
    )
}

fn validate_max_samples(max_samples_per_chunk: Option<usize>) -> Result<()> {
    if max_samples_per_chunk == Some(0) {
        return Err(Error::InvalidMerge(
            "max_samples_per_chunk must be greater than 0".to_owned(),
        ));
    }
    Ok(())
}

/// Decodes a row's residual Variant `labels.value` object into sorted non-empty `(key, value)`
/// pairs, excluding empty keys and `__name__`.
fn decode_residual_labels<'a>(
    metadata: &'a [u8],
    value: Option<&'a [u8]>,
) -> Result<Vec<(&'a str, String)>> {
    let Some(bytes) = value else {
        return Ok(Vec::new());
    };
    let variant = Variant::try_new(metadata, bytes)
        .map_err(|err| Error::InvalidMerge(format!("invalid residual Variant labels: {err}")))?;
    let Variant::Object(obj) = variant else {
        return Err(Error::InvalidMerge(
            "residual `labels.value` must be a Variant object".to_owned(),
        ));
    };
    let mut pairs = Vec::new();
    for (k, v) in obj.iter() {
        let Some(s) = v.as_string() else {
            return Err(Error::InvalidMerge(format!(
                "residual label `{k}` must be a Variant string"
            )));
        };
        if !k.is_empty() && k != COL_NAME && !s.is_empty() {
            pairs.push((k, s.to_owned()));
        }
    }
    pairs.sort_unstable();
    Ok(pairs)
}

/// Rejects duplicate top-level field names, unsupported extra extension columns, and non-`Null`
/// or non-nullable `histogram` columns so empty and non-empty merges share one strict contract.
fn validate_merge_schema_fields(schema: &Schema) -> Result<()> {
    let mut seen = HashSet::with_capacity(schema.fields().len());
    for field in schema.fields() {
        let name = field.name().as_str();
        if !seen.insert(name) {
            return Err(Error::InvalidMerge(format!(
                "duplicate column `{name}` in merge schema"
            )));
        }
        match name {
            COL_NAME | COL_SERIES_ID | COL_MIN_TS | COL_MAX_TS | COL_LABELS | COL_SAMPLES => {}
            COL_HISTOGRAM => {
                if *field.data_type() != DataType::Null || !field.is_nullable() {
                    return Err(Error::InvalidMerge(format!(
                        "column `{COL_HISTOGRAM}` must be nullable Null, got {:?} (nullable={})",
                        field.data_type(),
                        field.is_nullable()
                    )));
                }
            }
            _ => {
                return Err(Error::InvalidMerge(format!(
                    "unsupported extension column `{name}` in merge schema"
                )));
            }
        }
    }
    Ok(())
}

/// Sorts `samples` by ascending `timestamp_ms`, keeping the last sample on duplicate timestamps.
fn sort_and_dedup_keep_last(samples: &mut Vec<Sample>) {
    // Fast path: non-overlapping chronological chunks are already strictly increasing.
    if samples.is_sorted_by(|a, b| a.timestamp_ms < b.timestamp_ms) {
        return;
    }
    // Stable sort preserves input order for equal timestamps so the last input wins.
    samples.sort_by_key(|s| s.timestamp_ms);
    let mut write = 0;
    for read in 0..samples.len() {
        if write > 0 && samples[write - 1].timestamp_ms == samples[read].timestamp_ms {
            samples[write - 1] = samples[read];
        } else {
            samples[write] = samples[read];
            write += 1;
        }
    }
    samples.truncate(write);
}

fn empty_built_batch(schema: SchemaRef, hot_labels: &[String]) -> BuiltBatch {
    let meta = build_file_meta(
        schema.as_ref(),
        hot_labels,
        0,
        0,
        0,
        0,
        Vec::new(),
        vec![None; hot_labels.len()],
    );
    BuiltBatch {
        batch: RecordBatch::new_empty(schema),
        meta,
    }
}

#[allow(clippy::too_many_arguments)]
fn build_file_meta(
    schema: &Schema,
    hot_labels: &[String],
    min_ts: i64,
    max_ts: i64,
    row_count: u64,
    sample_count: u64,
    metric_names: Vec<String>,
    hot_bounds: Vec<Option<ColumnBounds>>,
) -> FileMeta {
    let schema_version = schema
        .metadata()
        .get(META_SCHEMA_VERSION)
        .cloned()
        .unwrap_or_else(|| SCHEMA_VERSION.to_owned());
    let layout = schema
        .metadata()
        .get(META_LAYOUT)
        .cloned()
        .unwrap_or_else(|| LAYOUT_CHUNK_HOT_VARIANT_V1.to_owned());
    let hot_label_bounds: BTreeMap<String, ColumnBounds> = hot_labels
        .iter()
        .zip(hot_bounds)
        .filter_map(|(label, bounds)| Some((label.clone(), bounds?)))
        .collect();
    FileMeta {
        min_ts: if row_count == 0 { 0 } else { min_ts },
        max_ts: if row_count == 0 { 0 } else { max_ts },
        row_count,
        sample_count,
        size_bytes: 0,
        metric_names,
        hot_label_bounds,
        schema_version,
        layout,
        hot_labels: hot_labels.to_vec(),
    }
}
