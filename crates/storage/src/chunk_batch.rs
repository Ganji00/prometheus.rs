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
use arrow_array::{Array, RecordBatch, StringViewArray, StructArray};
use parquet_variant::Variant;
use prometheus_schema::{COL_LABELS, COL_NAME, COL_SAMPLES, validate_schema};

use crate::{Error, Result};

/// One resolved chunk row ready for zero-copy slice staging into [`Appender`](crate::Appender).
pub(crate) struct ResolvedChunk {
    pub(crate) slot: u32,
    pub(crate) start: usize,
    pub(crate) end: usize,
}

/// Resolved series slots and flat sample columns borrowed from a `chunk_hot_variant_v1` batch.
pub(crate) struct ResolvedChunkBatch<'a> {
    pub(crate) chunks: Vec<ResolvedChunk>,
    pub(crate) total_samples: usize,
    pub(crate) timestamps: &'a [i64],
    pub(crate) values: &'a [f64],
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

/// Validates a `chunk_hot_variant_v1` [`RecordBatch`], registers each row's series once per chunk
/// (reading shredded hot labels directly from `Utf8View` and residual labels from `Variant`), and
/// returns the borrowed sample timestamp and value columns with per-row index ranges.
pub(crate) fn resolve_chunk_batch<'a>(
    batch: &'a RecordBatch,
    mut register: impl FnMut(&str, &[(&str, &str)]) -> Result<u32>,
) -> Result<ResolvedChunkBatch<'a>> {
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

    if rows == 0 {
        return Ok(ResolvedChunkBatch {
            chunks: Vec::new(),
            total_samples: 0,
            timestamps: &[],
            values: &[],
        });
    }

    let offsets = samples_list.value_offsets();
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
    let slice_len = offsets[rows] as usize - slice_start;
    if slice_len > 0
        && (has_nulls_in_range(sample_struct, slice_start, slice_len)
            || has_nulls_in_range(sample_struct.column(0).as_ref(), slice_start, slice_len)
            || has_nulls_in_range(sample_struct.column(1).as_ref(), slice_start, slice_len))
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
                    Error::InvalidBatch("`labels` missing shredded `typed_value` struct".to_owned())
                })?
                .as_struct(),
        )
    };

    let hot_cols: Vec<(
        &str,
        &StructArray,
        Option<&arrow_array::BinaryViewArray>,
        &StringViewArray,
    )> = match typed_struct {
        Some(typed) => {
            let mut cols = Vec::with_capacity(hot_labels.len());
            for key in &hot_labels {
                let s = typed
                    .column_by_name(key)
                    .ok_or_else(|| {
                        Error::InvalidBatch(format!(
                            "`labels.typed_value` missing hot label `{key}`"
                        ))
                    })?
                    .as_struct();
                let fallback = s.column_by_name("value").map(|c| c.as_binary_view());
                let sv = s
                    .column_by_name("typed_value")
                    .ok_or_else(|| {
                        Error::InvalidBatch(format!(
                            "hot label `{key}` missing `typed_value` column"
                        ))
                    })?
                    .as_string_view();
                cols.push((key.as_str(), s, fallback, sv));
            }
            cols
        }
        None => Vec::new(),
    };

    let mut chunks = Vec::with_capacity(rows);
    let mut total_samples = 0usize;
    // Reusable scratch buffer; hot, fallback, and residual strings all borrow from `hot_labels` or
    // `batch` so no per-row allocation or copy is needed.
    let mut pairs: Vec<(&str, &str)> = Vec::with_capacity(hot_labels.len());

    for row in 0..rows {
        let start = offsets[row] as usize;
        let end = offsets[row + 1] as usize;
        if start == end {
            continue;
        }

        pairs.clear();
        if typed_struct.is_some_and(|t| !t.is_null(row)) {
            for &(key, hot_struct, fallback, sv) in &hot_cols {
                if hot_struct.is_null(row) {
                    continue;
                }
                if !sv.is_null(row) {
                    pairs.push((key, sv.value(row)));
                } else if let Some(fb) = fallback
                    && !fb.is_null(row)
                {
                    let v = Variant::try_new(metadata.value(row), fb.value(row)).map_err(|e| {
                        Error::InvalidBatch(format!(
                            "invalid Variant fallback for hot label `{key}` at row {row}: {e}"
                        ))
                    })?;
                    let val = string_value(v).ok_or_else(|| {
                        Error::InvalidBatch(format!(
                            "hot label `{key}` fallback at row {row} is not a string"
                        ))
                    })?;
                    pairs.push((key, val));
                }
            }
        }

        if !residual.is_null(row) {
            let v = Variant::try_new(metadata.value(row), residual.value(row)).map_err(|e| {
                Error::InvalidBatch(format!("invalid residual Variant at row {row}: {e}"))
            })?;
            match v {
                Variant::Object(obj) => {
                    for (k, val) in obj.iter() {
                        let str_val = string_value(val).ok_or_else(|| {
                            Error::InvalidBatch(format!(
                                "residual label `{k}` at row {row} is not a string"
                            ))
                        })?;
                        pairs.push((k, str_val));
                    }
                }
                Variant::Null => {}
                other => {
                    return Err(Error::InvalidBatch(format!(
                        "expected residual Variant object at row {row}, got {other:?}"
                    )));
                }
            }
        }

        let slot = register(names.value(row), &pairs)?;
        total_samples = total_samples
            .checked_add(end - start)
            .ok_or(Error::LimitExceeded("batch samples"))?;
        chunks.push(ResolvedChunk { slot, start, end });
    }

    Ok(ResolvedChunkBatch {
        chunks,
        total_samples,
        timestamps,
        values,
    })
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
