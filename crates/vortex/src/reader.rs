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

//! Local `.vortex` reader and single-pass `hot_variant` chunk decoding.

use std::path::Path;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, TimestampMillisecondType, UInt64Type};
use arrow_array::{Array, RecordBatch, StringViewArray, StructArray};
use arrow_schema::{Field, Schema};
use futures_util::TryStreamExt;
use parquet_variant::Variant;
use parquet_variant_compute::VariantArray;
use prometheus_schema::{
    COL_LABELS, COL_MAX_TS, COL_MIN_TS, COL_NAME, COL_SAMPLES, COL_SERIES_ID, Sample,
    validate_schema,
};
use vortex::array::VortexSessionExecute;
use vortex::arrow::ExecuteArrowExt;
use vortex::buffer::ByteBuffer;
use vortex::file::{OpenOptionsSessionExt, VortexFile};
use vortex::session::VortexSession;

use crate::Result;

/// A decoded chunk row read from a `chunk_hot_variant_v1` `.vortex` file.
#[derive(Debug, Clone, PartialEq)]
pub struct DecodedChunk {
    /// Metric name (`__name__`).
    pub name: String,
    /// Canonical XXH3-64 series identifier.
    pub series_id: u64,
    /// First sample timestamp in the chunk (milliseconds).
    pub min_ts: i64,
    /// Last sample timestamp in the chunk (milliseconds).
    pub max_ts: i64,
    /// Sorted `(key, value)` label pairs (excluding `__name__` and empty values).
    pub labels: Vec<(String, String)>,
    /// Chronological samples with exact `STALE_NAN` bits preserved.
    pub samples: Vec<Sample>,
}

/// Opens a `.vortex` file from an in-memory [`ByteBuffer`].
pub fn open_vortex_buffer(session: &VortexSession, bytes: ByteBuffer) -> Result<VortexFile> {
    Ok(session.open_options().open_buffer(bytes)?)
}

/// Opens a local `.vortex` file lazily from disk so footer metadata, column projections, and
/// predicate pushdowns avoid reading untouched byte ranges.
pub async fn open_vortex_file(
    session: &VortexSession,
    path: impl AsRef<Path>,
) -> Result<VortexFile> {
    Ok(session.open_options().open_path(path.as_ref()).await?)
}

/// Scans all rows of a `.vortex` file into Arrow [`RecordBatch`]es matching `schema`.
pub async fn read_all_batches(
    session: &VortexSession,
    file: &VortexFile,
    schema: &Schema,
) -> Result<Vec<RecordBatch>> {
    let mut stream = file.scan()?.into_array_stream()?;
    let target_field = Field::new_struct("", schema.fields().clone(), false);
    let mut ctx = session.create_execution_ctx();
    let mut out = Vec::new();
    while let Some(arr) = stream.try_next().await? {
        if arr.is_empty() {
            continue;
        }
        let arrow = arr.execute_arrow(Some(&target_field), &mut ctx)?;
        out.push(RecordBatch::from(arrow.as_struct().clone()));
    }
    Ok(out)
}

/// Decodes every chunk row in `file` into [`DecodedChunk`] structs (combining shredded hot labels
/// and residual Variant labels in a single pass per row).
pub async fn read_chunks(
    session: &VortexSession,
    file: &VortexFile,
    schema: &Schema,
) -> Result<Vec<DecodedChunk>> {
    let hot_labels = validate_schema(schema)?;
    let batches = read_all_batches(session, file, schema).await?;
    let mut chunks = Vec::new();

    for batch in &batches {
        decode_batch_chunks(batch, &hot_labels, &mut chunks)?;
    }
    Ok(chunks)
}

fn decode_batch_chunks(
    batch: &RecordBatch,
    hot_labels: &[String],
    out: &mut Vec<DecodedChunk>,
) -> Result<()> {
    let rows = batch.num_rows();
    if rows == 0 {
        return Ok(());
    }

    let names = batch
        .column_by_name(COL_NAME)
        .expect("validated __name__")
        .as_string_view();
    let sids = batch
        .column_by_name(COL_SERIES_ID)
        .expect("validated series_id")
        .as_primitive::<UInt64Type>();
    let min_ts_col = batch
        .column_by_name(COL_MIN_TS)
        .expect("validated min_ts")
        .as_primitive::<TimestampMillisecondType>();
    let max_ts_col = batch
        .column_by_name(COL_MAX_TS)
        .expect("validated max_ts")
        .as_primitive::<TimestampMillisecondType>();
    let labels_col = batch.column_by_name(COL_LABELS).expect("validated labels");
    let samples_list = batch
        .column_by_name(COL_SAMPLES)
        .expect("validated samples")
        .as_list::<i32>();

    let va = VariantArray::try_new(labels_col.as_ref())?;
    let metadata = va.metadata_column().as_binary_view();
    let residual_val = va.value_column().as_binary_view();
    let typed_struct = va.typed_value_column().map(|t| t.as_struct());

    let hot_cols: Vec<(&str, &StructArray, &StringViewArray)> = if let Some(typed) = typed_struct {
        hot_labels
            .iter()
            .map(|key| {
                let hot_struct = typed
                    .column_by_name(key)
                    .expect("validated hot field")
                    .as_struct();
                let sv = hot_struct
                    .column_by_name("typed_value")
                    .expect("validated hot typed_value")
                    .as_string_view();
                (key.as_str(), hot_struct, sv)
            })
            .collect()
    } else {
        Vec::new()
    };

    let sample_inner = samples_list.values().as_struct();
    let ts_values = sample_inner
        .column(0)
        .as_primitive::<TimestampMillisecondType>()
        .values();
    let val_values = sample_inner
        .column(1)
        .as_primitive::<Float64Type>()
        .values();
    let offsets = samples_list.value_offsets();

    out.reserve(rows);
    for r in 0..rows {
        let mut labels = Vec::with_capacity(hot_cols.len() + 4);
        let typed_null = typed_struct.is_some_and(|t| t.is_null(r));
        if !typed_null {
            for &(k, hot_struct, sv) in &hot_cols {
                if !hot_struct.is_null(r) && !sv.is_null(r) {
                    let v = sv.value(r);
                    if !v.is_empty() {
                        labels.push((k.to_owned(), v.to_owned()));
                    }
                }
            }
        }
        if !residual_val.is_null(r) {
            let v = Variant::try_new(metadata.value(r), residual_val.value(r))?;
            if let Some(obj) = v.as_object() {
                for (k, val) in obj.iter() {
                    if k != COL_NAME
                        && let Some(s) = val.as_string()
                        && !s.is_empty()
                    {
                        labels.push((k.to_owned(), s.to_owned()));
                    }
                }
            }
        }
        labels.sort_by(|a, b| a.0.cmp(&b.0));

        let start = offsets[r] as usize;
        let end = offsets[r + 1] as usize;
        let mut samples = Vec::with_capacity(end - start);
        for i in start..end {
            samples.push(Sample::new(ts_values[i], val_values[i]));
        }

        out.push(DecodedChunk {
            name: names.value(r).to_owned(),
            series_id: sids.value(r),
            min_ts: min_ts_col.value(r),
            max_ts: max_ts_col.value(r),
            labels,
            samples,
        });
    }

    Ok(())
}
