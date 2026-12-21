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

//! Canonical Arrow schema definitions and validation for `chunk_hot_variant_v1`.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow_schema::{DataType, Field, Fields, Schema, SchemaRef, TimeUnit};

use crate::{Error, Result, SchemaConfig};

/// Top-level column holding the Prometheus metric name (`Utf8View`, non-null).
pub const COL_NAME: &str = "__name__";
/// Top-level column holding the canonical XXH3-64 series identity (`UInt64`, non-null).
pub const COL_SERIES_ID: &str = "series_id";
/// Top-level column holding the first sample timestamp in the chunk (`Timestamp(ms)`, non-null).
pub const COL_MIN_TS: &str = "min_ts";
/// Top-level column holding the last sample timestamp in the chunk (`Timestamp(ms)`, non-null).
pub const COL_MAX_TS: &str = "max_ts";
/// Top-level column holding shredded hot labels + residual binary Variant (`ParquetVariant`).
pub const COL_LABELS: &str = "labels";
/// Top-level column holding chronological samples (`List<Struct<timestamp, value>>`, non-null).
pub const COL_SAMPLES: &str = "samples";
/// Nullable placeholder column reserved for native histograms (`Null` in float64 MVP).
pub const COL_HISTOGRAM: &str = "histogram";

/// Arrow schema metadata key recording the Prometheus columnar schema version.
pub const META_SCHEMA_VERSION: &str = "prom.schema.version";
/// Current Prometheus columnar schema version.
pub const SCHEMA_VERSION: &str = "1";
/// Arrow schema metadata key recording the physical columnar layout identifier.
pub const META_LAYOUT: &str = "prom.layout";
/// Layout identifier for chunk-per-row fixed hot-label shredded `ParquetVariant`.
pub const LAYOUT_CHUNK_HOT_VARIANT_V1: &str = "chunk_hot_variant_v1";
/// Arrow schema metadata key recording the comma-separated hot label names in sort-key order.
pub const META_HOT_LABELS: &str = "prom.hot_labels";

/// Canonical Arrow extension type name metadata key.
pub const ARROW_EXT_NAME_KEY: &str = "ARROW:extension:name";
/// Canonical Arrow extension metadata key.
pub const ARROW_EXT_META_KEY: &str = "ARROW:extension:metadata";
/// Canonical Arrow extension name for Parquet Variant columns recognized by Vortex.
pub const PARQUET_VARIANT_EXT_NAME: &str = "arrow.parquet.variant";

/// Millisecond timestamp type used for `min_ts`, `max_ts`, and sample timestamps.
#[inline]
pub fn timestamp_ms_type() -> DataType {
    DataType::Timestamp(TimeUnit::Millisecond, None)
}

/// Inner `(timestamp, value)` fields of each element inside [`COL_SAMPLES`].
///
/// Matches `promql-engine::series::sample_fields()` exactly so `samples` passes into `promql-rs`
/// without copying or repacking.
pub fn sample_struct_fields() -> Fields {
    Fields::from(vec![
        Field::new("timestamp", timestamp_ms_type(), false),
        Field::new("value", DataType::Float64, false),
    ])
}

/// Non-null list element field of [`COL_SAMPLES`].
pub(crate) fn sample_item_field() -> Field {
    Field::new("item", DataType::Struct(sample_struct_fields()), false)
}

/// Canonical `samples: List<Struct<timestamp: Timestamp(ms), value: Float64>>` field.
pub fn samples_list_field() -> Field {
    Field::new(
        COL_SAMPLES,
        DataType::List(Arc::new(sample_item_field())),
        false,
    )
}

/// Nullable `histogram` placeholder field (zero physical bytes for float64 chunks).
pub fn histogram_field() -> Field {
    Field::new(COL_HISTOGRAM, DataType::Null, true)
}

/// Builds the shredded `ParquetVariant` `Field` for [`COL_LABELS`] matching `parquet-variant-compute`.
pub(crate) fn labels_variant_field(hot_labels: &[String]) -> Field {
    // Match `parquet-variant-compute`: `value` is non-null when unshredded and nullable when
    // shredded, and each shredded hot-label field struct is non-null.
    let mut struct_fields = vec![
        Field::new("metadata", DataType::BinaryView, false),
        Field::new("value", DataType::BinaryView, !hot_labels.is_empty()),
    ];
    if !hot_labels.is_empty() {
        let typed_fields: Fields = hot_labels
            .iter()
            .map(|name| {
                let inner = Fields::from(vec![
                    Field::new("value", DataType::BinaryView, true),
                    Field::new("typed_value", DataType::Utf8View, true),
                ]);
                Field::new(name, DataType::Struct(inner), false)
            })
            .collect();
        struct_fields.push(Field::new(
            "typed_value",
            DataType::Struct(typed_fields),
            true,
        ));
    }

    let mut meta = HashMap::with_capacity(2);
    meta.insert(
        ARROW_EXT_NAME_KEY.to_owned(),
        PARQUET_VARIANT_EXT_NAME.to_owned(),
    );
    meta.insert(ARROW_EXT_META_KEY.to_owned(), String::new());
    Field::new(
        COL_LABELS,
        DataType::Struct(Fields::from(struct_fields)),
        false,
    )
    .with_metadata(meta)
}

/// Builds the canonical `chunk_hot_variant_v1` Arrow schema for `config`.
pub fn hot_variant_schema(config: &SchemaConfig) -> SchemaRef {
    let fields = vec![
        Field::new(COL_NAME, DataType::Utf8View, false),
        Field::new(COL_SERIES_ID, DataType::UInt64, false),
        Field::new(COL_MIN_TS, timestamp_ms_type(), false),
        Field::new(COL_MAX_TS, timestamp_ms_type(), false),
        labels_variant_field(config.hot_labels()),
        samples_list_field(),
        histogram_field(),
    ];
    let mut metadata = HashMap::with_capacity(3);
    metadata.insert(META_SCHEMA_VERSION.to_owned(), SCHEMA_VERSION.to_owned());
    metadata.insert(
        META_LAYOUT.to_owned(),
        LAYOUT_CHUNK_HOT_VARIANT_V1.to_owned(),
    );
    metadata.insert(META_HOT_LABELS.to_owned(), config.hot_labels().join(","));
    Arc::new(Schema::new_with_metadata(fields, metadata))
}

/// Validates that `schema` conforms to `chunk_hot_variant_v1` and returns the shredded hot label
/// names in schema/sort-key order.
///
/// Extra extension columns beyond the required core columns are permitted so future components can
/// attach columns such as `tenant_id` without breaking readers.
pub fn validate_schema(schema: &Schema) -> Result<Vec<String>> {
    check_field(schema, COL_NAME, &DataType::Utf8View, false)?;
    check_field(schema, COL_SERIES_ID, &DataType::UInt64, false)?;
    check_field(schema, COL_MIN_TS, &timestamp_ms_type(), false)?;
    check_field(schema, COL_MAX_TS, &timestamp_ms_type(), false)?;

    let samples = schema
        .field_with_name(COL_SAMPLES)
        .map_err(|_| Error::InvalidSchema(format!("missing required column `{COL_SAMPLES}`")))?;
    let expected_samples = samples_list_field();
    if samples.data_type() != expected_samples.data_type() || samples.is_nullable() {
        return Err(Error::InvalidSchema(format!(
            "column `{COL_SAMPLES}` must be non-null {}, got {:?} (nullable={})",
            expected_samples.data_type(),
            samples.data_type(),
            samples.is_nullable()
        )));
    }

    let labels = schema
        .field_with_name(COL_LABELS)
        .map_err(|_| Error::InvalidSchema(format!("missing required column `{COL_LABELS}`")))?;
    if labels.is_nullable() {
        return Err(Error::InvalidSchema(format!(
            "column `{COL_LABELS}` must be non-null"
        )));
    }
    if labels
        .metadata()
        .get(ARROW_EXT_NAME_KEY)
        .map(String::as_str)
        != Some(PARQUET_VARIANT_EXT_NAME)
    {
        return Err(Error::InvalidSchema(format!(
            "column `{COL_LABELS}` must carry `{ARROW_EXT_NAME_KEY}={PARQUET_VARIANT_EXT_NAME}`"
        )));
    }
    let DataType::Struct(label_fields) = labels.data_type() else {
        return Err(Error::InvalidSchema(format!(
            "column `{COL_LABELS}` must be a Struct, got {:?}",
            labels.data_type()
        )));
    };
    match label_fields.find("metadata") {
        Some((_, mf)) if *mf.data_type() == DataType::BinaryView && !mf.is_nullable() => {}
        _ => {
            return Err(Error::InvalidSchema(
                "`labels.metadata` must be non-null BinaryView".to_owned(),
            ));
        }
    }
    match label_fields.find("value") {
        Some((_, vf)) if *vf.data_type() == DataType::BinaryView => {}
        _ => {
            return Err(Error::InvalidSchema(
                "`labels.value` must be BinaryView".to_owned(),
            ));
        }
    }

    let mut hot_labels = Vec::new();
    if let Some((_, typed_field)) = label_fields.find("typed_value") {
        let DataType::Struct(typed_children) = typed_field.data_type() else {
            return Err(Error::InvalidSchema(
                "`labels.typed_value` must be a Struct of shredded hot labels".to_owned(),
            ));
        };
        for child in typed_children {
            if child.name().is_empty() || child.name() == COL_NAME {
                return Err(Error::InvalidSchema(format!(
                    "invalid shredded hot label name `{}`",
                    child.name()
                )));
            }
            let DataType::Struct(sub) = child.data_type() else {
                return Err(Error::InvalidSchema(format!(
                    "shredded hot label `{}` must be a Variant field Struct",
                    child.name()
                )));
            };
            match sub.find("typed_value") {
                Some((_, tv)) if *tv.data_type() == DataType::Utf8View => {
                    hot_labels.push(child.name().clone());
                }
                _ => {
                    return Err(Error::InvalidSchema(format!(
                        "shredded hot label `{}` must have `typed_value: Utf8View`",
                        child.name()
                    )));
                }
            }
            if let Some((_, vf)) = sub.find("value")
                && *vf.data_type() != DataType::BinaryView
            {
                return Err(Error::InvalidSchema(format!(
                    "shredded hot label `{}` `value` must be BinaryView",
                    child.name()
                )));
            }
        }
    }

    let mut seen = HashSet::with_capacity(hot_labels.len());
    for label in &hot_labels {
        if !seen.insert(label.as_str()) {
            return Err(Error::InvalidSchema(format!(
                "shredded hot labels must be unique, got duplicate `{label}` in {hot_labels:?}"
            )));
        }
    }

    Ok(hot_labels)
}

fn check_field(schema: &Schema, name: &str, expected: &DataType, nullable: bool) -> Result<()> {
    let field = schema
        .field_with_name(name)
        .map_err(|_| Error::InvalidSchema(format!("missing required column `{name}`")))?;
    if field.data_type() != expected || field.is_nullable() != nullable {
        return Err(Error::InvalidSchema(format!(
            "column `{name}` must be {expected:?} (nullable={nullable}), got {:?} (nullable={})",
            field.data_type(),
            field.is_nullable()
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_schema_validates_and_extracts_hot_labels() {
        let cfg = SchemaConfig::default();
        let schema = hot_variant_schema(&cfg);
        let hot = validate_schema(&schema).unwrap();
        assert_eq!(hot, cfg.hot_labels());
        assert_eq!(
            schema.metadata().get(META_LAYOUT).map(String::as_str),
            Some(LAYOUT_CHUNK_HOT_VARIANT_V1)
        );
    }

    #[test]
    fn empty_hot_labels_schema_validates() {
        let cfg = SchemaConfig::new(Vec::<String>::new()).unwrap();
        let schema = hot_variant_schema(&cfg);
        let hot = validate_schema(&schema).unwrap();
        assert!(hot.is_empty());
    }

    #[test]
    fn accepts_extra_extension_columns() {
        let cfg = SchemaConfig::default();
        let base = hot_variant_schema(&cfg);
        let mut fields: Vec<Field> = base.fields().iter().map(|f| f.as_ref().clone()).collect();
        fields.push(Field::new("tenant_id", DataType::Utf8View, false));
        let extended = Schema::new(fields);
        assert_eq!(validate_schema(&extended).unwrap(), cfg.hot_labels());
    }

    #[test]
    fn rejects_invalid_schemas() {
        let cfg = SchemaConfig::default();
        let valid = hot_variant_schema(&cfg);

        // Missing required column (`__name__`).
        let missing_name = Schema::new(
            valid
                .fields()
                .iter()
                .skip(1)
                .map(|f| f.as_ref().clone())
                .collect::<Vec<_>>(),
        );
        assert!(validate_schema(&missing_name).is_err());

        // Missing `arrow.parquet.variant` extension metadata on `labels`.
        let mut no_ext_fields: Vec<Field> =
            valid.fields().iter().map(|f| f.as_ref().clone()).collect();
        no_ext_fields[4] = no_ext_fields[4].clone().with_metadata(HashMap::new());
        assert!(validate_schema(&Schema::new(no_ext_fields)).is_err());

        // Non-BinaryView `metadata` inside `labels`.
        let bad_variant = Field::new(
            COL_LABELS,
            DataType::Struct(Fields::from(vec![
                Field::new("metadata", DataType::Binary, false),
                Field::new("value", DataType::BinaryView, false),
            ])),
            false,
        )
        .with_metadata(HashMap::from([(
            ARROW_EXT_NAME_KEY.to_owned(),
            PARQUET_VARIANT_EXT_NAME.to_owned(),
        )]));
        let mut bad_meta_fields: Vec<Field> =
            valid.fields().iter().map(|f| f.as_ref().clone()).collect();
        bad_meta_fields[4] = bad_variant;
        assert!(validate_schema(&Schema::new(bad_meta_fields)).is_err());

        // Invalid shredded hot-label name (`__name__`) and duplicate hot labels.
        for bad_hot in [
            vec!["__name__".to_owned()],
            vec!["job".to_owned(), "job".to_owned()],
        ] {
            let mut fields: Vec<Field> =
                valid.fields().iter().map(|f| f.as_ref().clone()).collect();
            fields[4] = labels_variant_field(&bad_hot);
            assert!(validate_schema(&Schema::new(fields)).is_err());
        }

        // Non-BinaryView fallback `value` inside a shredded hot label.
        let bad_hot_field = Field::new(
            "job",
            DataType::Struct(Fields::from(vec![
                Field::new("value", DataType::Binary, true),
                Field::new("typed_value", DataType::Utf8View, true),
            ])),
            false,
        );
        let bad_shredded = Field::new(
            COL_LABELS,
            DataType::Struct(Fields::from(vec![
                Field::new("metadata", DataType::BinaryView, false),
                Field::new("value", DataType::BinaryView, true),
                Field::new(
                    "typed_value",
                    DataType::Struct(Fields::from(vec![bad_hot_field])),
                    true,
                ),
            ])),
            false,
        )
        .with_metadata(HashMap::from([(
            ARROW_EXT_NAME_KEY.to_owned(),
            PARQUET_VARIANT_EXT_NAME.to_owned(),
        )]));
        let mut bad_shredded_fields: Vec<Field> =
            valid.fields().iter().map(|f| f.as_ref().clone()).collect();
        bad_shredded_fields[4] = bad_shredded;
        assert!(validate_schema(&Schema::new(bad_shredded_fields)).is_err());
    }
}
