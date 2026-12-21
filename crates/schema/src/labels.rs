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

//! Builds the shredded `labels` Variant column directly from sorted label sets.
//!
//! The output matches encoding each label set with `VariantArrayBuilder` and passing the result to
//! `shred_variant`, but hot labels never round-trip through the binary Variant encoding.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::builder::{StringViewBuilder, make_view};
use arrow_array::{ArrayRef, BinaryViewArray, StructArray};
use arrow_buffer::{Buffer, NullBuffer, NullBufferBuilder, ScalarBuffer};
use arrow_schema::{ArrowError, DataType, Field, Fields};
use parquet_variant::{
    ObjectBuilder, ParentState, ReadOnlyMetadataBuilder, ValueBuilder, VariantMetadata,
    WritableMetadataBuilder,
};

use crate::{Error, Result};

/// Labels of one row, borrowed from a pending chunk.
#[derive(Debug, Clone, Copy)]
pub(crate) struct RowLabels<'a> {
    /// Values aligned with the configured hot labels (empty string when absent).
    pub(crate) hot_values: &'a [String],
    /// All non-empty labels (excluding `__name__`), sorted by unique key.
    pub(crate) all_labels: &'a [(String, String)],
}

/// Builds the array for `field`, which must come from `labels_variant_field(hot_labels)`.
pub(crate) fn build_labels_column(
    field: &Field,
    hot_labels: &[String],
    rows: &[RowLabels<'_>],
) -> Result<ArrayRef> {
    let DataType::Struct(fields) = field.data_type() else {
        return Err(Error::InvalidSchema(
            "`labels` must be a Variant Struct".to_owned(),
        ));
    };
    let metadata = MetadataColumn::build(rows)?;
    let mut columns = vec![
        Arc::new(metadata.to_array()?) as ArrayRef,
        Arc::new(build_residual_values(&metadata, hot_labels, rows)?) as ArrayRef,
    ];
    if let Some((_, typed_field)) = fields.find("typed_value") {
        let DataType::Struct(hot_fields) = typed_field.data_type() else {
            return Err(Error::InvalidSchema(
                "`labels.typed_value` must be a Struct of shredded hot labels".to_owned(),
            ));
        };
        columns.push(build_hot_values(hot_fields, rows)?);
    }
    Ok(Arc::new(StructArray::try_new(
        fields.clone(),
        columns,
        None,
    )?))
}

/// Variant metadata (label-name dictionaries), serialized once per distinct set of label names and
/// shared by every row with that set.
struct MetadataColumn {
    /// All serialized dictionaries, back to back.
    bytes: Buffer,
    /// End offset in `bytes` of each dictionary.
    ends: Vec<usize>,
    /// Index into `ends` for each row.
    row_dicts: Vec<usize>,
}

impl MetadataColumn {
    fn build(rows: &[RowLabels<'_>]) -> Result<Self> {
        let mut writer = WritableMetadataBuilder::default();
        let mut ends = Vec::new();
        let mut row_dicts: Vec<usize> = Vec::with_capacity(rows.len());
        let mut dict_by_names: HashMap<Vec<&str>, usize> = HashMap::new();
        let mut names: Vec<&str> = Vec::new();

        for (i, row) in rows.iter().enumerate() {
            // Sorted rows mostly repeat the label names of the row above, so skip hashing then.
            if i > 0 && same_names(rows[i - 1].all_labels, row.all_labels) {
                row_dicts.push(row_dicts[i - 1]);
                continue;
            }
            names.clear();
            names.extend(row.all_labels.iter().map(|(k, _)| k.as_str()));
            let dict = match dict_by_names.get(names.as_slice()) {
                Some(&dict) => dict,
                None => {
                    for name in &names {
                        writer.upsert_field_name(name);
                    }
                    let end = writer.finish();
                    check_view_buffer_len("label name dictionaries", end)?;
                    ends.push(end);
                    dict_by_names.insert(names.clone(), ends.len() - 1);
                    ends.len() - 1
                }
            };
            row_dicts.push(dict);
        }

        let bytes = Buffer::from_vec(writer.into_inner());
        Ok(Self {
            bytes,
            ends,
            row_dicts,
        })
    }

    /// Returns each distinct dictionary as `(offset, bytes)`.
    fn dicts(&self) -> impl Iterator<Item = (usize, &[u8])> {
        self.ends.iter().scan(0, |start, &end| {
            let offset = std::mem::replace(start, end);
            Some((offset, &self.bytes[offset..end]))
        })
    }

    fn to_array(&self) -> Result<BinaryViewArray> {
        let dict_views: Vec<u128> = self
            .dicts()
            .map(|(offset, dict)| make_view(dict, 0, offset as u32))
            .collect();
        let views: ScalarBuffer<u128> = self.row_dicts.iter().map(|&d| dict_views[d]).collect();
        binary_view_array(views, self.bytes.clone(), None)
    }
}

/// Longest value an Arrow view stores inline instead of pointing into a data buffer.
const MAX_INLINE_VIEW_LEN: u32 = 12;

/// Builds an array of `views` into `bytes`, dropping `bytes` when every view is inline.
fn binary_view_array(
    views: ScalarBuffer<u128>,
    bytes: Buffer,
    nulls: Option<NullBuffer>,
) -> Result<BinaryViewArray> {
    // The low 32 bits of a view hold the value length.
    let uses_buffer = views.iter().any(|&view| view as u32 > MAX_INLINE_VIEW_LEN);
    let buffers = if uses_buffer { vec![bytes] } else { Vec::new() };
    Ok(BinaryViewArray::try_new(views, buffers, nulls)?)
}

/// Arrow view offsets are 32-bit, so a buffer that views point into must not outgrow them.
fn check_view_buffer_len(what: &str, len: usize) -> Result<()> {
    if i32::try_from(len).is_err() {
        return Err(Error::InvalidData(format!(
            "{what} in a single batch exceed i32::MAX bytes"
        )));
    }
    Ok(())
}

fn same_names(a: &[(String, String)], b: &[(String, String)]) -> bool {
    a.iter().map(|(k, _)| k).eq(b.iter().map(|(k, _)| k))
}

/// Encodes labels that are not shredded as one Variant object per row.
///
/// When shredding, rows without such labels are null.
fn build_residual_values(
    metadata: &MetadataColumn,
    hot_labels: &[String],
    rows: &[RowLabels<'_>],
) -> Result<BinaryViewArray> {
    let dicts = metadata
        .dicts()
        .map(|(_, bytes)| VariantMetadata::try_new(bytes))
        .collect::<std::result::Result<Vec<_>, ArrowError>>()?;

    // `VariantValueArrayBuilder` panics when its buffer outgrows the view offsets and does not expose
    // the buffer length, so track the row boundaries here and return an error instead.
    let mut values = ValueBuilder::new();
    let mut ends = Vec::with_capacity(rows.len());
    let mut nulls = NullBufferBuilder::new(rows.len());
    for (row, &dict) in rows.iter().zip(&metadata.row_dicts) {
        let num_hot = row.hot_values.iter().filter(|v| !v.is_empty()).count();
        if !hot_labels.is_empty() && num_hot == row.all_labels.len() {
            ends.push(values.offset());
            nulls.append_null();
            continue;
        }
        let dict = &dicts[dict];
        let mut names = ReadOnlyMetadataBuilder::new(dict);
        let mut object = ObjectBuilder::new(ParentState::variant(&mut values, &mut names), false);
        // The dictionary holds exactly this row's label names in order. Passing its own strings
        // lets the builder resolve field IDs without hashing.
        for (name, (_, value)) in dict.iter().zip(row.all_labels) {
            if !hot_labels.iter().any(|hot| hot == name) {
                object.try_insert(name, value.as_str())?;
            }
        }
        object.finish();
        check_view_buffer_len("labels that are not shredded", values.offset())?;
        ends.push(values.offset());
        nulls.append_non_null();
    }

    let bytes = Buffer::from_vec(values.into_inner());
    let mut start = 0;
    let views: ScalarBuffer<u128> = ends
        .into_iter()
        .map(|end| {
            let offset = std::mem::replace(&mut start, end);
            make_view(&bytes[offset..end], 0, offset as u32)
        })
        .collect();
    binary_view_array(views, bytes, nulls.finish())
}

/// Builds `typed_value`: one `{value, typed_value}` struct per hot label.
fn build_hot_values(hot_fields: &Fields, rows: &[RowLabels<'_>]) -> Result<ArrayRef> {
    // Label values are always strings, so the binary fallback is null in every row. Share one array.
    let fallback: ArrayRef = Arc::new(BinaryViewArray::new_null(rows.len()));
    let columns = hot_fields
        .iter()
        .enumerate()
        .map(|(i, hot_field)| {
            let DataType::Struct(fields) = hot_field.data_type() else {
                return Err(Error::InvalidSchema(format!(
                    "shredded hot label `{}` must be a Variant field Struct",
                    hot_field.name()
                )));
            };
            let mut typed = StringViewBuilder::with_capacity(rows.len());
            for row in rows {
                let value = row.hot_values[i].as_str();
                typed.append_option((!value.is_empty()).then_some(value));
            }
            let columns = vec![Arc::clone(&fallback), Arc::new(typed.finish()) as ArrayRef];
            let array = StructArray::try_new(fields.clone(), columns, None)?;
            Ok(Arc::new(array) as ArrayRef)
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Arc::new(StructArray::try_new(
        hot_fields.clone(),
        columns,
        None,
    )?))
}

#[cfg(test)]
mod tests {
    use arrow_array::cast::AsArray;
    use parquet_variant::VariantBuilderExt;
    use parquet_variant_compute::{VariantArrayBuilder, shred_variant};

    use super::*;
    use crate::schema::labels_variant_field;

    type Labels = Vec<(String, String)>;

    fn labels(pairs: &[(&str, &str)]) -> Labels {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    }

    fn build(hot_labels: &[String], label_sets: &[Labels]) -> ArrayRef {
        let hot_values: Vec<Vec<String>> = label_sets
            .iter()
            .map(|set| {
                hot_labels
                    .iter()
                    .map(|hot| {
                        set.iter()
                            .find(|(k, _)| k == hot)
                            .map(|(_, v)| v.clone())
                            .unwrap_or_default()
                    })
                    .collect()
            })
            .collect();
        let rows: Vec<RowLabels<'_>> = label_sets
            .iter()
            .zip(&hot_values)
            .map(|(all_labels, hot_values)| RowLabels {
                hot_values,
                all_labels,
            })
            .collect();
        build_labels_column(&labels_variant_field(hot_labels), hot_labels, &rows).unwrap()
    }

    /// Reference implementation: encode every label, then shred with `parquet-variant-compute`.
    fn encode_then_shred(hot_labels: &[String], label_sets: &[Labels]) -> StructArray {
        let mut builder = VariantArrayBuilder::new(label_sets.len());
        for set in label_sets {
            let mut object = builder.new_object();
            for (k, v) in set {
                object.insert(k, v.as_str());
            }
            object.finish();
        }
        let unshredded = builder.build();
        if hot_labels.is_empty() {
            return unshredded.into_inner();
        }
        let shred_fields: Fields = hot_labels
            .iter()
            .map(|k| Field::new(k, DataType::Utf8View, true))
            .collect();
        shred_variant(&unshredded, &DataType::Struct(shred_fields))
            .unwrap()
            .into_inner()
    }

    #[test]
    fn matches_encode_then_shred() {
        let long = "v".repeat(300);
        let many: Labels = (0..300)
            .map(|i| (format!("label_{i:03}"), format!("value-{i}")))
            .collect();
        let label_sets = [
            labels(&[("handler", "/metrics"), ("job", "api"), ("pod", "p-1")]),
            labels(&[("handler", "/query"), ("job", "api"), ("pod", "p-2")]),
            labels(&[]),
            labels(&[("job", "only-hot")]),
            labels(&[("zone", "only-residual")]),
            labels(&[("a", "sorts-before-hot"), ("job", &long), ("z", &long)]),
            // Same names as the first row, but not adjacent to it.
            labels(&[("handler", "ü"), ("job", "api"), ("pod", "p-3")]),
            many,
        ];
        for hot in [&["pod", "job"][..], &["absent"], &[]] {
            let hot: Vec<String> = hot.iter().map(|h| (*h).to_owned()).collect();
            for sets in [&label_sets[..], &[]] {
                let actual = build(&hot, sets);
                assert_eq!(actual.as_struct(), &encode_then_shred(&hot, sets));
            }
        }
    }

    #[test]
    fn rejects_buffers_that_outgrow_view_offsets() {
        let max = i32::MAX as usize;
        assert!(check_view_buffer_len("labels", max).is_ok());
        let err = check_view_buffer_len("labels", max + 1).unwrap_err();
        assert!(matches!(err, Error::InvalidData(_)), "{err}");
    }

    #[test]
    fn shares_metadata_between_rows_with_the_same_label_names() {
        // Every row has different label values, so only the names can match.
        let column = build(
            &["job".to_owned()],
            &[
                labels(&[("handler", "/metrics"), ("job", "api")]),
                labels(&[("handler", "/query"), ("job", "web")]),
                labels(&[("handler", "/metrics"), ("region", "eu")]),
                labels(&[("handler", "/rules"), ("job", "db")]),
                labels(&[("handler", "/query"), ("region", "us")]),
            ],
        );
        let metadata = column.as_struct().column(0).as_binary_view();
        // These dictionaries are too long to inline, so equal views point at the same bytes.
        let views = metadata.views();
        assert_eq!(views[1], views[0]);
        assert_eq!(views[3], views[0]);
        assert_eq!(views[4], views[2]);
        assert_ne!(views[2], views[0]);
        let stored: usize = metadata.data_buffers().iter().map(|b| b.len()).sum();
        assert_eq!(stored, metadata.value(0).len() + metadata.value(2).len());
    }

    #[test]
    fn keeps_data_buffers_only_when_a_view_needs_them() {
        let hot = ["job".to_owned()];
        let num_buffers = |sets: &[Labels]| {
            let column = build(&hot, sets);
            assert_eq!(column.as_struct(), &encode_then_shred(&hot, sets));
            [0, 1].map(|i| {
                let array = column.as_struct().column(i).as_binary_view();
                array.data_buffers().len()
            })
        };
        // Short names and values are inlined, and rows with only hot labels are null.
        let inline = labels(&[("le", "0.005")]);
        let only_hot = labels(&[("job", "api")]);
        assert_eq!(num_buffers(&[inline.clone(), only_hot.clone()]), [0, 0]);
        assert_eq!(num_buffers(&[only_hot]), [0, 0]);

        // The encoded `le` object is 5 bytes of header, 1 byte of string header and the value.
        let residual_len = |value: &str| {
            let column = build(&hot, &[labels(&[("le", value)])]);
            column.as_struct().column(1).as_binary_view().value(0).len()
        };
        assert_eq!(residual_len("123456"), 12);
        assert_eq!(num_buffers(&[labels(&[("le", "123456")])]), [0, 0]);
        assert_eq!(residual_len("1234567"), 13);
        // One long value is enough to keep the buffer for the whole column.
        let long = labels(&[("le", "1234567")]);
        assert_eq!(num_buffers(&[inline.clone(), long]), [0, 1]);
        let long_name = labels(&[("a_long_label_name", "x")]);
        assert_eq!(num_buffers(&[inline, long_name]), [1, 0]);
    }
}
