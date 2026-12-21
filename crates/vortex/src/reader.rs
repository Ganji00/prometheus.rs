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
use prometheus_schema::{
    COL_LABELS, Error as SchemaError, LAYOUT_CHUNK_HOT_VARIANT_V1, META_HOT_LABELS, META_LAYOUT,
    META_SCHEMA_VERSION, SCHEMA_VERSION, validate_schema,
};
use vortex::array::arrays::chunked::ChunkedArrayExt;
use vortex::array::arrays::masked::MaskedArraySlotsExt;
use vortex::array::arrays::struct_::StructArrayExt;
use vortex::array::arrays::variant::VariantArraySlotsExt;
use vortex::array::arrays::{Chunked, Masked, StructArray, Variant};
use vortex::array::stream::ArrayStreamExt;
use vortex::array::{ArrayRef as VxArrayRef, ExecutionCtx, IntoArray, VortexSessionExecute};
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
///
/// Decoding each Vortex chunk into Arrow (`execute_arrow`) runs synchronously on the calling async
/// task. Callers on a latency-sensitive Tokio runtime should offload large scans to a blocking or
/// dedicated CPU pool.
pub async fn read_all_batches(file: &VortexFile, schema: &Schema) -> Result<Vec<RecordBatch>> {
    let expected_hot = validate_schema(schema)?;
    validate_file_layout(file, schema, &expected_hot)?;

    let all = file.scan()?.into_array_stream()?.read_all().await?;
    let chunks: Vec<VxArrayRef> = if let Some(chunked) = all.as_opt::<Chunked>() {
        chunked.iter_chunks().cloned().collect()
    } else {
        vec![all]
    };
    let schema_ref = Arc::new(schema.clone());
    let target_field = Field::new_struct("", schema.fields().clone(), false);
    let mut ctx = file.session().create_execution_ctx();
    let mut out = Vec::with_capacity(chunks.len());
    for arr in chunks {
        if arr.is_empty() {
            continue;
        }
        let arr = validate_chunk_hot_labels(arr, &expected_hot, &mut ctx)?;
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

fn validate_file_layout(file: &VortexFile, schema: &Schema, expected_hot: &[String]) -> Result<()> {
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
///
/// Fails closed if the chunk is not a struct, lacks [`COL_LABELS`], or carries `labels` in an
/// unrecognized encoding.
fn validate_chunk_hot_labels(
    arr: VxArrayRef,
    expected_hot: &[String],
    ctx: &mut ExecutionCtx,
) -> Result<VxArrayRef> {
    if !arr.dtype().is_struct() {
        return Err(SchemaError::InvalidSchema(format!(
            "vortex chunk root dtype must be a struct, got {}",
            arr.dtype()
        ))
        .into());
    }
    let struct_arr = arr.execute::<StructArray>(ctx)?;
    let labels = struct_arr.unmasked_field_by_name(COL_LABELS).map_err(|_| {
        SchemaError::InvalidSchema(format!(
            "vortex chunk struct missing required column `{COL_LABELS}`"
        ))
    })?;
    validate_labels_shredded(labels, expected_hot)?;
    Ok(struct_arr.into_array())
}

fn validate_labels_shredded(labels: &VxArrayRef, expected_hot: &[String]) -> Result<()> {
    if let Some(pv) = labels.as_opt::<ParquetVariant>() {
        return check_shredded_dtype(pv.typed_value().map(|tv| tv.dtype()), expected_hot);
    }
    if let Some(va) = labels.as_opt::<Variant>() {
        return match va.shredded() {
            Some(sh) => check_shredded_dtype(Some(sh.dtype()), expected_hot),
            None => validate_labels_shredded(va.core_storage(), expected_hot),
        };
    }
    if let Some(chunked) = labels.as_opt::<Chunked>() {
        let mut saw_non_empty = false;
        for chunk in chunked.iter_chunks() {
            if !chunk.is_empty() {
                saw_non_empty = true;
                validate_labels_shredded(chunk, expected_hot)?;
            }
        }
        if !saw_non_empty {
            return Err(SchemaError::InvalidSchema(format!(
                "vortex `{COL_LABELS}` chunked array has no non-empty chunks"
            ))
            .into());
        }
        return Ok(());
    }
    if let Some(masked) = labels.as_opt::<Masked>() {
        return validate_labels_shredded(masked.child(), expected_hot);
    }

    Err(SchemaError::InvalidSchema(format!(
        "unsupported Vortex encoding `{}` for `{COL_LABELS}` column",
        labels.encoding_id()
    ))
    .into())
}

fn check_shredded_dtype(shredded_dtype: Option<&DType>, expected_hot: &[String]) -> Result<()> {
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

#[cfg(test)]
mod tests {
    use arrow_array::UInt32Array;
    use arrow_array::cast::AsArray;
    use arrow_array::types::UInt64Type;
    use prometheus_schema::{COL_NAME, COL_SERIES_ID, ChunkBatchBuilder, Sample, SchemaConfig};
    use vortex::arrow::ArrowSessionExt;
    use vortex::buffer::ByteBufferMut;
    use vortex::file::{WriteOptionsSessionExt, WriteStrategyBuilder};

    use super::*;
    use crate::default_session;

    #[tokio::test]
    async fn read_all_batches_accumulates_multiple_vortex_blocks_and_preserves_metadata() {
        let session = default_session();
        let mut builder = ChunkBatchBuilder::new(SchemaConfig::default());
        builder
            .push_series(
                "metric_a",
                [("instance", "10.0.0.1:8080")],
                [Sample::new(1_000, 1.0)],
            )
            .unwrap();
        builder
            .push_series(
                "metric_b",
                [("instance", "10.0.0.2:8080")],
                [Sample::new(2_000, 2.0)],
            )
            .unwrap();
        let seed = builder.finish().unwrap();
        let schema = seed.batch.schema();

        // Build 16,384 alternating rows (2x Vortex's 8,192-row default min split span) without
        // repeating Variant construction 16K times, and disable byte coalescing so `read_all_batches`
        // yields multiple Arrow `RecordBatch`es.
        const TOTAL_ROWS: usize = 16_384;
        let indices = UInt32Array::from_iter_values((0..TOTAL_ROWS).map(|i| (i % 2) as u32));
        let large_batch = arrow_select::take::take_record_batch(&seed.batch, &indices).unwrap();

        let arr = session
            .arrow()
            .from_arrow_record_batch(large_batch, schema.as_ref())
            .unwrap();
        let strat = WriteStrategyBuilder::from_session(&session)
            .with_row_block_size(8_192)
            .with_data_block_target_bytes(None)
            .build();
        let mut buf = ByteBufferMut::empty();
        session
            .write_options()
            .with_strategy(strat)
            .write(&mut buf, arr.to_array_stream())
            .await
            .unwrap();

        let file = open_vortex_buffer(&session, buf.freeze()).unwrap();
        let batches = read_all_batches(&file, schema.as_ref()).await.unwrap();
        assert!(
            batches.len() > 1,
            "expected multiple Arrow batches for {TOTAL_ROWS} rows, got {}",
            batches.len()
        );

        let mut seen = 0usize;
        for batch in &batches {
            assert_eq!(batch.schema().as_ref(), schema.as_ref());
            let names = batch.column_by_name(COL_NAME).unwrap().as_string_view();
            let sids = batch
                .column_by_name(COL_SERIES_ID)
                .unwrap()
                .as_primitive::<UInt64Type>();
            for r in 0..batch.num_rows() {
                let expected_name = if (seen + r).is_multiple_of(2) {
                    "metric_a"
                } else {
                    "metric_b"
                };
                assert_eq!(names.value(r), expected_name);
                assert_ne!(sids.value(r), 0);
            }
            seen += batch.num_rows();
        }
        assert_eq!(seen, TOTAL_ROWS);
    }

    #[tokio::test]
    async fn read_all_batches_rejects_null_root_struct_rows_without_panicking() {
        let session = default_session();
        let mut builder = ChunkBatchBuilder::new(SchemaConfig::default());
        builder
            .push_series("up", [("job", "api")], [Sample::new(1_000, 1.0)])
            .unwrap();
        let built = builder.finish().unwrap();
        let schema = built.batch.schema();

        let nullable_root = arrow_array::StructArray::new_null(schema.fields().clone(), 1);
        let vx = session
            .arrow()
            .from_arrow_array(Arc::new(nullable_root), true)
            .unwrap();
        let mut buf = ByteBufferMut::empty();
        session
            .write_options()
            .write(&mut buf, vx.to_array_stream())
            .await
            .unwrap();

        let file = open_vortex_buffer(&session, buf.freeze()).unwrap();
        let err = read_all_batches(&file, schema.as_ref()).await.unwrap_err();
        assert!(
            matches!(err, crate::Error::Schema(_)),
            "expected Schema error on nullable root struct, got {err:?}"
        );
    }

    #[test]
    fn validate_chunk_hot_labels_handles_chunked_and_masked_and_fails_closed() {
        use vortex::array::arrays::{ChunkedArray, ConstantArray, MaskedArray};
        use vortex::array::validity::Validity;
        use vortex::dtype::{FieldNames, Nullability};
        use vortex::scalar::Scalar;

        let session = default_session();
        let mut ctx = session.create_execution_ctx();
        let cfg = SchemaConfig::new(["cluster", "job"]).unwrap();
        let mut builder = ChunkBatchBuilder::new(cfg);
        builder
            .push_series(
                "up",
                [("cluster", "prod-eu"), ("job", "api")],
                [Sample::new(1_000, 1.0)],
            )
            .unwrap();
        let built = builder.finish().unwrap();
        let schema = built.batch.schema();

        let vx = session
            .arrow()
            .from_arrow_record_batch(built.batch, schema.as_ref())
            .unwrap();
        let base_struct = vx.clone().execute::<StructArray>(&mut ctx).unwrap();
        let labels = base_struct
            .unmasked_field_by_name(COL_LABELS)
            .unwrap()
            .clone();

        let expected = vec!["cluster".to_owned(), "job".to_owned()];
        let swapped = vec!["job".to_owned(), "cluster".to_owned()];

        // Chunked root struct is executed and validated rather than skipped.
        let chunked_root = ChunkedArray::try_new(vec![vx.clone(), vx], base_struct.dtype().clone())
            .unwrap()
            .into_array();
        validate_chunk_hot_labels(chunked_root.clone(), &expected, &mut ctx).unwrap();
        let err = validate_chunk_hot_labels(chunked_root, &swapped, &mut ctx).unwrap_err();
        assert!(matches!(err, crate::Error::Schema(_)));

        // Chunked and Masked `labels` encodings are traversed and validated.
        let chunked_labels =
            ChunkedArray::try_new(vec![labels.clone(), labels.clone()], labels.dtype().clone())
                .unwrap()
                .into_array();
        validate_labels_shredded(&chunked_labels, &expected).unwrap();
        assert!(matches!(
            validate_labels_shredded(&chunked_labels, &swapped),
            Err(crate::Error::Schema(_))
        ));

        let masked_labels = MaskedArray::try_new(labels, Validity::AllValid, &mut ctx)
            .unwrap()
            .into_array();
        validate_labels_shredded(&masked_labels, &expected).unwrap();
        assert!(matches!(
            validate_labels_shredded(&masked_labels, &swapped),
            Err(crate::Error::Schema(_))
        ));

        // Non-struct chunk root must fail closed with `Error::Schema`.
        let non_struct = ConstantArray::new(Scalar::from(1u64), 1).into_array();
        assert!(matches!(
            validate_chunk_hot_labels(non_struct, &expected, &mut ctx),
            Err(crate::Error::Schema(_))
        ));

        // Struct missing `labels` column must fail closed with `Error::Schema`.
        let missing_labels = StructArray::try_new(
            FieldNames::from(["other"]),
            vec![ConstantArray::new(Scalar::from(1u64), 1).into_array()],
            1,
            Validity::NonNullable,
        )
        .unwrap()
        .into_array();
        assert!(matches!(
            validate_chunk_hot_labels(missing_labels, &expected, &mut ctx),
            Err(crate::Error::Schema(_))
        ));

        // Unrecognized `labels` encoding (Constant Variant) must fail closed with `Error::Schema`.
        let const_variant =
            ConstantArray::new(Scalar::null(DType::Variant(Nullability::Nullable)), 1).into_array();
        let bad_labels_struct = StructArray::try_new(
            FieldNames::from([COL_LABELS]),
            vec![const_variant],
            1,
            Validity::NonNullable,
        )
        .unwrap()
        .into_array();
        assert!(matches!(
            validate_chunk_hot_labels(bad_labels_struct, &expected, &mut ctx),
            Err(crate::Error::Schema(_))
        ));
    }
}
