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

//! Local `.vortex` reader returning Arrow [`RecordBatch`]es directly.

use std::path::Path;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, RecordBatch};
use arrow_schema::{Field, Schema};
use futures_util::TryStreamExt;
use prometheus_schema::{
    COL_LABELS, Error as SchemaError, LAYOUT_CHUNK_HOT_VARIANT_V1, META_HOT_LABELS, META_LAYOUT,
    META_SCHEMA_VERSION, SCHEMA_VERSION, validate_schema,
};
use vortex::array::arrays::struct_::StructArrayExt;
use vortex::array::arrays::variant::VariantArraySlotsExt;
use vortex::array::arrays::{Struct, Variant};
use vortex::array::{ArrayRef as VxArrayRef, VortexSessionExecute};
use vortex::arrow::ExecuteArrowExt;
use vortex::buffer::ByteBuffer;
use vortex::dtype::DType;
use vortex::encodings::parquet_variant::{ParquetVariant, ParquetVariantArraySlotsExt};
use vortex::file::{OpenOptionsSessionExt, VortexFile};
use vortex::session::VortexSession;

use crate::Result;

/// Opens a `.vortex` file from an in-memory [`ByteBuffer`].
pub fn open_vortex_buffer(session: &VortexSession, bytes: ByteBuffer) -> Result<VortexFile> {
    Ok(session
        .open_options()
        .include_metadata()
        .open_buffer(bytes)?)
}

/// Opens a local `.vortex` file lazily from disk so footer metadata, column projections, and
/// predicate pushdowns avoid reading untouched byte ranges.
pub async fn open_vortex_file(
    session: &VortexSession,
    path: impl AsRef<Path>,
) -> Result<VortexFile> {
    Ok(session
        .open_options()
        .include_metadata()
        .open_path(path.as_ref())
        .await?)
}

/// Scans all rows of a `.vortex` file into Arrow [`RecordBatch`]es matching `schema`.
///
/// Validates that `schema` conforms to `chunk_hot_variant_v1` and matches the file's top-level
/// column order and shredded `hot_labels` layout before converting to Arrow, because Vortex exports
/// struct targets positionally.
pub async fn read_all_batches(file: &VortexFile, schema: &Schema) -> Result<Vec<RecordBatch>> {
    let expected_hot = validate_schema(schema)?;
    validate_file_layout(file, schema, &expected_hot)?;

    let mut stream = file.scan()?.into_array_stream()?;
    let schema_ref = Arc::new(schema.clone());
    let target_field = Field::new_struct("", schema.fields().clone(), false);
    let mut ctx = file.session().create_execution_ctx();
    let mut out = Vec::new();
    while let Some(arr) = stream.try_next().await? {
        if arr.is_empty() {
            continue;
        }
        validate_chunk_hot_labels(&arr, &expected_hot)?;
        let arrow = arr.execute_arrow(Some(&target_field), &mut ctx)?;
        let Some(struct_arr) = arrow.as_struct_opt() else {
            return Err(SchemaError::InvalidSchema(format!(
                "vortex chunk must export to an Arrow StructArray, got {}",
                arrow.data_type()
            ))
            .into());
        };
        if struct_arr.null_count() > 0 {
            return Err(SchemaError::InvalidSchema(format!(
                "vortex root struct contains {} null row(s), which cannot be represented as a RecordBatch",
                struct_arr.null_count()
            ))
            .into());
        }
        out.push(RecordBatch::try_new(
            Arc::clone(&schema_ref),
            struct_arr.columns().to_vec(),
        )?);
    }
    Ok(out)
}

fn validate_file_layout(
    file: &VortexFile,
    schema: &Schema,
    expected_hot: &[String],
) -> Result<()> {
    let Some(file_fields) = file.dtype().as_struct_fields_opt() else {
        return Err(SchemaError::InvalidSchema(format!(
            "vortex file root dtype must be a struct, got {}",
            file.dtype()
        ))
        .into());
    };

    let expected_names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    let actual_names: Vec<&str> = file_fields.names().iter().map(|n| n.as_ref()).collect();
    if actual_names != expected_names {
        return Err(SchemaError::InvalidSchema(format!(
            "vortex file columns {actual_names:?} do not match target schema columns {expected_names:?}"
        ))
        .into());
    }

    let expected_version = schema
        .metadata()
        .get(META_SCHEMA_VERSION)
        .map(String::as_str)
        .unwrap_or(SCHEMA_VERSION);
    check_metadata_segment(file, META_SCHEMA_VERSION, expected_version)?;

    let expected_layout = schema
        .metadata()
        .get(META_LAYOUT)
        .map(String::as_str)
        .unwrap_or(LAYOUT_CHUNK_HOT_VARIANT_V1);
    check_metadata_segment(file, META_LAYOUT, expected_layout)?;

    let expected_hot_csv = expected_hot.join(",");
    check_metadata_segment(file, META_HOT_LABELS, &expected_hot_csv)?;

    Ok(())
}

fn check_metadata_segment(file: &VortexFile, key: &str, expected: &str) -> Result<()> {
    if let Some(raw) = file.metadata_segment(key) {
        let actual = std::str::from_utf8(raw.as_slice()).map_err(|err| {
            SchemaError::InvalidSchema(format!("vortex metadata `{key}` is not valid UTF-8: {err}"))
        })?;
        if actual != expected {
            return Err(SchemaError::InvalidSchema(format!(
                "vortex file metadata `{key}` is `{actual}`, expected `{expected}`"
            ))
            .into());
        }
    }
    Ok(())
}

/// Validates shredded hot-label field names/order on a Vortex chunk even for files written without
/// Prometheus metadata segments, preventing silent positional swaps during Arrow struct export.
fn validate_chunk_hot_labels(arr: &VxArrayRef, expected_hot: &[String]) -> Result<()> {
    let Some(struct_arr) = arr.as_opt::<Struct>() else {
        return Ok(());
    };
    let Ok(labels) = struct_arr.unmasked_field_by_name(COL_LABELS) else {
        return Ok(());
    };

    let shredded_dtype: Option<&DType> = if let Some(pv) = labels.as_opt::<ParquetVariant>() {
        pv.typed_value().map(|tv| tv.dtype())
    } else if let Some(va) = labels.as_opt::<Variant>() {
        va.shredded().map(|sh| sh.dtype())
    } else {
        return Ok(());
    };

    let actual_hot: Vec<&str> = match shredded_dtype {
        None => Vec::new(),
        Some(DType::Struct(fields, _)) => fields.names().iter().map(|n| n.as_ref()).collect(),
        Some(other) => {
            return Err(SchemaError::InvalidSchema(format!(
                "vortex `{COL_LABELS}` shredded dtype must be a struct, got {other}"
            ))
            .into());
        }
    };
    let expected: Vec<&str> = expected_hot.iter().map(String::as_str).collect();
    if actual_hot != expected {
        return Err(SchemaError::InvalidSchema(format!(
            "vortex file shredded hot_labels {actual_hot:?} do not match target schema {expected:?}"
        ))
        .into());
    }
    Ok(())
}
