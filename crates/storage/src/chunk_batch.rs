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
    if sample_struct.null_count() > 0
        || sample_struct.column(0).null_count() > 0
        || sample_struct.column(1).null_count() > 0
    {
        return Err(Error::InvalidBatch(
            "`samples` struct and its fields must not contain nulls".to_owned(),
        ));
    }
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
            timestamps,
            values,
        });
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

    let offsets = samples_list.value_offsets();
    let mut chunks = Vec::with_capacity(rows);
    let mut total_samples = 0usize;
    // Reusable scratch buffers so Variant strings borrow cleanly without per-row heap churn.
    let mut hot_pairs: Vec<(&str, &str)> = Vec::with_capacity(hot_labels.len());
    let mut owned_buf = String::new();
    let mut owned_spans: Vec<(usize, usize, usize)> = Vec::new();

    for row in 0..rows {
        let start_i32 = offsets[row];
        let end_i32 = offsets[row + 1];
        if start_i32 < 0 || end_i32 < start_i32 || (end_i32 as usize) > timestamps.len() {
            return Err(Error::InvalidBatch(format!(
                "invalid `samples` offsets [{start_i32}..{end_i32}] at row {row}"
            )));
        }
        let start = start_i32 as usize;
        let end = end_i32 as usize;
        if start == end {
            continue;
        }

        hot_pairs.clear();
        owned_buf.clear();
        owned_spans.clear();
        if typed_struct.is_some_and(|t| !t.is_null(row)) {
            for &(key, hot_struct, fallback, sv) in &hot_cols {
                if hot_struct.is_null(row) {
                    continue;
                }
                if !sv.is_null(row) {
                    hot_pairs.push((key, sv.value(row)));
                } else if let Some(fb) = fallback
                    && !fb.is_null(row)
                {
                    let v = Variant::try_new(metadata.value(row), fb.value(row)).map_err(|e| {
                        Error::InvalidBatch(format!(
                            "invalid Variant fallback for hot label `{key}` at row {row}: {e}"
                        ))
                    })?;
                    let val = v.as_string().ok_or_else(|| {
                        Error::InvalidBatch(format!(
                            "hot label `{key}` fallback at row {row} is not a string"
                        ))
                    })?;
                    let s = owned_buf.len();
                    owned_buf.push_str(key);
                    let k_end = owned_buf.len();
                    owned_buf.push_str(val);
                    owned_spans.push((s, k_end, owned_buf.len()));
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
                        let str_val = val.as_string().ok_or_else(|| {
                            Error::InvalidBatch(format!(
                                "residual label `{k}` at row {row} is not a string"
                            ))
                        })?;
                        let s = owned_buf.len();
                        owned_buf.push_str(k);
                        let k_end = owned_buf.len();
                        owned_buf.push_str(str_val);
                        owned_spans.push((s, k_end, owned_buf.len()));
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

        let slot = if owned_spans.is_empty() {
            register(names.value(row), &hot_pairs)?
        } else {
            let mut all_pairs = Vec::with_capacity(hot_pairs.len() + owned_spans.len());
            all_pairs.extend_from_slice(&hot_pairs);
            all_pairs.extend(
                owned_spans
                    .iter()
                    .map(|&(s, k_end, e)| (&owned_buf[s..k_end], &owned_buf[k_end..e])),
            );
            register(names.value(row), &all_pairs)?
        };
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
