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

//! Resolving canonical `chunk_hot_variant_v1` batches directly into [`MemTable`](crate::MemTable)
//! series slots and sample slices.

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, TimestampMillisecondType};
use arrow_array::{Array, BinaryViewArray, RecordBatch, StringViewArray, StructArray};
use parquet_variant::{Variant, VariantMetadata};
use prometheus_schema::{COL_LABELS, COL_NAME, COL_SAMPLES, validate_schema};

use crate::{Error, Result};

/// One resolved non-empty chunk row ready for staging into [`Appender`](crate::Appender).
pub(crate) struct ResolvedChunk {
    pub(crate) slot: u32,
    pub(crate) len: usize,
}

/// Resolved series slots and flat sample columns borrowed from a `chunk_hot_variant_v1` batch.
pub(crate) struct ResolvedChunkBatch<'a> {
    pub(crate) chunks: Vec<ResolvedChunk>,
    pub(crate) timestamps: &'a [i64],
    pub(crate) values: &'a [f64],
}

type HotLabelColumn<'a> = (
    &'a str,
    &'a StructArray,
    Option<&'a BinaryViewArray>,
    &'a StringViewArray,
);

/// Validated `chunk_hot_variant_v1` batch ready for sample allocation and series registration.
///
/// [`open`](Self::open) validates the schema, offsets, sliced sample nulls, metric names, and all
/// non-empty rows' `Variant` buffers up front so callers can reserve sample memory before
/// registering any series.
pub(crate) struct ChunkBatch<'a> {
    rows: usize,
    non_empty_rows: usize,
    names: &'a StringViewArray,
    metadata: &'a BinaryViewArray,
    residual: &'a BinaryViewArray,
    typed_struct: Option<&'a StructArray>,
    hot_cols: Vec<HotLabelColumn<'a>>,
    offsets: &'a [i32],
    timestamps: &'a [i64],
    values: &'a [f64],
}

/// Returns `true` if `array` has any nulls within `start..start + len`.
///
/// Sliced `ListArray`s keep their full child arrays, so checking the full child `null_count()`
/// would reject valid slices whose unsliced rows contain nulls.
fn has_nulls_in_range(array: &dyn Array, start: usize, len: usize) -> bool {
    array.null_count() > 0
        && array
            .nulls()
            .is_some_and(|nulls| nulls.slice(start, len).null_count() > 0)
}

/// Extracts a string slice borrowing directly from the underlying `Variant` value buffer, avoiding
/// the `&self` lifetime tie on [`Variant::as_string`].
fn string_value<'v>(value: Variant<'_, 'v>) -> Option<&'v str> {
    match value {
        Variant::String(s) => Some(s),
        Variant::ShortString(s) => Some(s.as_str()),
        _ => None,
    }
}

impl<'a> ChunkBatch<'a> {
    /// Validates a `chunk_hot_variant_v1` [`RecordBatch`] without registering any series.
    ///
    /// Returns `Ok(None)` when the batch has zero samples across all rows.
    pub(crate) fn open(batch: &'a RecordBatch) -> Result<Option<Self>> {
        let hot_labels = validate_schema(batch.schema().as_ref())?;
        let rows = batch.num_rows();

        let names = batch
            .column_by_name(COL_NAME)
            .ok_or_else(|| Error::InvalidBatch(format!("missing `{COL_NAME}` column")))?
            .as_string_view();
        let labels_col = batch
            .column_by_name(COL_LABELS)
            .ok_or_else(|| Error::InvalidBatch(format!("missing `{COL_LABELS}` column")))?;
        let samples_list = batch
            .column_by_name(COL_SAMPLES)
            .ok_or_else(|| Error::InvalidBatch(format!("missing `{COL_SAMPLES}` column")))?
            .as_list::<i32>();

        if names.null_count() > 0 || labels_col.null_count() > 0 || samples_list.null_count() > 0 {
            return Err(Error::InvalidBatch(
                "core columns (`__name__`, `labels`, `samples`) must not contain nulls".to_owned(),
            ));
        }

        if rows == 0 {
            return Ok(None);
        }

        let sample_struct = samples_list.values().as_struct();
        let timestamps = sample_struct
            .column(0)
            .as_primitive::<TimestampMillisecondType>()
            .values()
            .as_ref();
        let values = sample_struct
            .column(1)
            .as_primitive::<Float64Type>()
            .values()
            .as_ref();

        let offsets: &'a [i32] = samples_list.value_offsets();
        for row in 0..rows {
            let start_i32 = offsets[row];
            let end_i32 = offsets[row + 1];
            if start_i32 < 0 || end_i32 < start_i32 || (end_i32 as usize) > timestamps.len() {
                return Err(Error::InvalidBatch(format!(
                    "invalid `samples` offsets [{start_i32}..{end_i32}] at row {row}"
                )));
            }
        }
        let slice_start = offsets[0] as usize;
        let slice_end = offsets[rows] as usize;
        let slice_len = slice_end - slice_start;
        if slice_len == 0 {
            return Ok(None);
        }
        if has_nulls_in_range(sample_struct, slice_start, slice_len)
            || has_nulls_in_range(sample_struct.column(0).as_ref(), slice_start, slice_len)
            || has_nulls_in_range(sample_struct.column(1).as_ref(), slice_start, slice_len)
        {
            return Err(Error::InvalidBatch(
                "`samples` struct and its fields must not contain nulls".to_owned(),
            ));
        }

        let labels_struct = labels_col.as_struct();
        let metadata = labels_struct
            .column_by_name("metadata")
            .ok_or_else(|| Error::InvalidBatch("`labels` missing `metadata` column".to_owned()))?
            .as_binary_view();
        if metadata.null_count() > 0 {
            return Err(Error::InvalidBatch(
                "`labels.metadata` must not contain nulls".to_owned(),
            ));
        }
        let residual = labels_struct
            .column_by_name("value")
            .ok_or_else(|| Error::InvalidBatch("`labels` missing `value` column".to_owned()))?
            .as_binary_view();
        let typed_struct = if hot_labels.is_empty() {
            None
        } else {
            Some(
                labels_struct
                    .column_by_name("typed_value")
                    .ok_or_else(|| {
                        Error::InvalidBatch(
                            "`labels` missing shredded `typed_value` struct".to_owned(),
                        )
                    })?
                    .as_struct(),
            )
        };

        // Borrow hot-label names from `typed_struct` fields so they keep lifetime `'a`.
        let hot_cols: Vec<HotLabelColumn<'a>> = match typed_struct {
            Some(typed) => {
                let mut cols = Vec::with_capacity(typed.num_columns());
                for (field, col) in typed.fields().iter().zip(typed.columns()) {
                    let key = field.name().as_str();
                    let s = col.as_struct();
                    let fallback = s.column_by_name("value").map(|c| c.as_binary_view());
                    let sv = s
                        .column_by_name("typed_value")
                        .ok_or_else(|| {
                            Error::InvalidBatch(format!(
                                "hot label `{key}` missing `typed_value` column"
                            ))
                        })?
                        .as_string_view();
                    cols.push((key, s, fallback, sv));
                }
                cols
            }
            None => Vec::new(),
        };

        // Validate every non-empty row's metric name and `Variant` payloads up front so a bad
        // later row never leaves earlier rows registered in the `SeriesRegistry`. Cache the last
        // validated `VariantMetadata` because consecutive rows typically share the same dictionary.
        let mut non_empty_rows = 0usize;
        let mut prev_meta: Option<(&'a [u8], VariantMetadata<'a>)> = None;
        let mut validated_meta = |row: usize| -> Result<VariantMetadata<'a>> {
            let bytes = metadata.value(row);
            if let Some((prev_bytes, ref vm)) = prev_meta
                && prev_bytes.len() == bytes.len()
                && (std::ptr::eq(prev_bytes.as_ptr(), bytes.as_ptr()) || prev_bytes == bytes)
            {
                return Ok(vm.clone());
            }
            let vm = VariantMetadata::try_new(bytes).map_err(|e| {
                Error::InvalidBatch(format!("invalid Variant metadata at row {row}: {e}"))
            })?;
            prev_meta = Some((bytes, vm.clone()));
            Ok(vm)
        };
        for row in 0..rows {
            if offsets[row] == offsets[row + 1] {
                continue;
            }
            if names.value(row).is_empty() {
                return Err(Error::EmptyMetricName);
            }
            // Follow `parquet-variant-compute::unshred_variant`: a null `typed_value` struct means
            // the row is unshredded and all labels are in the residual object.
            let shredded = typed_struct.is_some_and(|t| !t.is_null(row));
            if shredded {
                for &(key, hot_struct, fallback, sv) in &hot_cols {
                    if hot_struct.is_null(row) {
                        continue;
                    }
                    let fb = fallback.filter(|fb| !fb.is_null(row));
                    if !sv.is_null(row) {
                        // A string is never partially shredded, so only one of them may be set.
                        if fb.is_some() {
                            return Err(Error::InvalidBatch(format!(
                                "hot label `{key}` at row {row} has both `value` and `typed_value`"
                            )));
                        }
                        continue;
                    }
                    if let Some(fb) = fb {
                        let vm = validated_meta(row)?;
                        let v = Variant::try_new_with_metadata(vm, fb.value(row)).map_err(|e| {
                            Error::InvalidBatch(format!(
                                "invalid Variant fallback for hot label `{key}` at row {row}: {e}"
                            ))
                        })?;
                        string_value(v).ok_or_else(|| {
                            Error::InvalidBatch(format!(
                                "hot label `{key}` fallback at row {row} is not a string"
                            ))
                        })?;
                    }
                }
            }
            if residual.is_null(row) {
                // Only shredded rows may keep all their labels in `typed_value`.
                if !shredded {
                    return Err(Error::InvalidBatch(format!(
                        "residual labels at unshredded row {row} must not be null"
                    )));
                }
            } else {
                let vm = validated_meta(row)?;
                let v = Variant::try_new_with_metadata(vm, residual.value(row)).map_err(|e| {
                    Error::InvalidBatch(format!("invalid residual Variant at row {row}: {e}"))
                })?;
                match v {
                    Variant::Object(obj) => {
                        for (k, val) in obj.iter() {
                            if shredded && hot_cols.iter().any(|&(hot, ..)| hot == k) {
                                return Err(Error::InvalidBatch(format!(
                                    "label `{k}` at row {row} is in both `typed_value` and `value`"
                                )));
                            }
                            string_value(val).ok_or_else(|| {
                                Error::InvalidBatch(format!(
                                    "residual label `{k}` at row {row} is not a string"
                                ))
                            })?;
                        }
                    }
                    other => {
                        return Err(Error::InvalidBatch(format!(
                            "expected residual Variant object at row {row}, got {other:?}"
                        )));
                    }
                }
            }
            non_empty_rows += 1;
        }

        Ok(Some(Self {
            rows,
            non_empty_rows,
            names,
            metadata,
            residual,
            typed_struct,
            hot_cols,
            offsets,
            timestamps: &timestamps[slice_start..slice_end],
            values: &values[slice_start..slice_end],
        }))
    }

    /// Returns the total number of samples across all rows in this batch.
    pub(crate) fn num_samples(&self) -> usize {
        self.timestamps.len()
    }

    /// Registers each non-empty row's series once per chunk and returns the resolved slots and
    /// borrowed sample slices.
    pub(crate) fn resolve(
        self,
        mut register: impl FnMut(&str, &[(&str, &str)]) -> Result<u32>,
    ) -> Result<ResolvedChunkBatch<'a>> {
        let mut chunks = Vec::with_capacity(self.non_empty_rows);
        // Reusable scratch buffer; hot, fallback, and residual strings all borrow from `batch`
        // so no per-row allocation or copy is needed.
        let mut pairs: Vec<(&str, &str)> = Vec::with_capacity(self.hot_cols.len());
        let mut prev_meta: Option<(&'a [u8], VariantMetadata<'a>)> = None;
        let mut meta_for = |row: usize| -> VariantMetadata<'a> {
            let bytes = self.metadata.value(row);
            if let Some((prev_bytes, ref vm)) = prev_meta
                && prev_bytes.len() == bytes.len()
                && (std::ptr::eq(prev_bytes.as_ptr(), bytes.as_ptr()) || prev_bytes == bytes)
            {
                return vm.clone();
            }
            let vm = VariantMetadata::new(bytes);
            prev_meta = Some((bytes, vm.clone()));
            vm
        };

        for row in 0..self.rows {
            let len = (self.offsets[row + 1] - self.offsets[row]) as usize;
            if len == 0 {
                continue;
            }

            pairs.clear();
            if self.typed_struct.is_some_and(|t| !t.is_null(row)) {
                for &(key, hot_struct, fallback, sv) in &self.hot_cols {
                    if hot_struct.is_null(row) {
                        continue;
                    }
                    if !sv.is_null(row) {
                        pairs.push((key, sv.value(row)));
                    } else if let Some(fb) = fallback
                        && !fb.is_null(row)
                    {
                        // `ChunkBatch::open` already validated this Variant buffer and its string
                        // type against the immutable batch, so shallow decoding cannot fail.
                        let v = Variant::new_with_metadata(meta_for(row), fb.value(row));
                        let val = string_value(v).expect("validated in ChunkBatch::open");
                        pairs.push((key, val));
                    }
                }
            }

            if !self.residual.is_null(row) {
                // `ChunkBatch::open` already validated this residual Variant object and all field
                // string values against the immutable batch, so shallow decoding cannot fail.
                if let Variant::Object(obj) =
                    Variant::new_with_metadata(meta_for(row), self.residual.value(row))
                {
                    for (k, val) in obj.iter() {
                        let str_val = string_value(val).expect("validated in ChunkBatch::open");
                        pairs.push((k, str_val));
                    }
                }
            }

            let slot = register(self.names.value(row), &pairs)?;
            chunks.push(ResolvedChunk { slot, len });
        }

        Ok(ResolvedChunkBatch {
            chunks,
            timestamps: self.timestamps,
            values: self.values,
        })
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::TimestampMillisecondArray;

    use super::has_nulls_in_range;

    #[test]
    fn has_nulls_in_range_checks_only_requested_slice() {
        let arr = TimestampMillisecondArray::from(vec![None, Some(1), Some(2), None]);
        assert!(has_nulls_in_range(&arr, 0, 1));
        assert!(has_nulls_in_range(&arr, 0, 2));
        assert!(!has_nulls_in_range(&arr, 1, 2));
        assert!(!has_nulls_in_range(&arr, 1, 0));
        assert!(has_nulls_in_range(&arr, 2, 2));
        assert!(has_nulls_in_range(&arr, 3, 1));

        let no_nulls = TimestampMillisecondArray::from(vec![1, 2, 3]);
        assert!(!has_nulls_in_range(&no_nulls, 0, 3));
    }
}
