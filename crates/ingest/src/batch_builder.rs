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

//! Canonical Arrow `RecordBatch` builder shared across ingestion protocols.
//!
//! Supports zero-copy dictionary reuse from a caller-provided symbol table
//! (such as Remote Write 2.0 `Request.symbols`) as well as on-the-fly string
//! interning for protocols without a single batch-wide symbol table.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::builder::{BooleanBufferBuilder, MapBuilder, StringBuilder};
use arrow_array::types::UInt32Type;
use arrow_array::{
    ArrayRef, DictionaryArray, Float64Array, RecordBatch, StringViewArray,
    TimestampMillisecondArray, UInt32Array, UInt64Array,
};
use arrow_buffer::{NullBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field, Schema};

use crate::error::IngestError;
use crate::schema::{
    EXTRA_LABELS_COLUMN, HISTOGRAM_COLUMN, METRIC_NAME_COLUMN, SERIES_ID_COLUMN, TIMESTAMP_COLUMN,
    VALUE_COLUMN, all_null_histogram_array, empty_ingest_record_batch, extra_labels_data_type,
    histogram_data_type, label_column_name, label_dict_data_type, timestamp_ms_data_type,
};

struct LabelColumnBuf {
    label_name: String,
    keys: Vec<u32>,
    valid: BooleanBufferBuilder,
}

impl LabelColumnBuf {
    fn new(label_name: String, row_capacity: usize) -> Self {
        Self {
            label_name,
            keys: Vec::with_capacity(row_capacity),
            valid: BooleanBufferBuilder::new(row_capacity),
        }
    }

    #[inline]
    fn pad_nulls_to(&mut self, target_len: usize) {
        let cur = self.keys.len();
        if target_len > cur {
            let missing = target_len - cur;
            self.keys.resize(target_len, 0);
            self.valid.append_n(missing, false);
        }
    }

    #[inline]
    fn push_value_at(&mut self, row_idx: usize, sym_idx: u32) {
        self.pad_nulls_to(row_idx);
        self.keys.push(sym_idx);
        self.valid.append(true);
    }

    fn finish(
        mut self,
        total_rows: usize,
        dict_values: &ArrayRef,
    ) -> Result<ArrayRef, IngestError> {
        self.pad_nulls_to(total_rows);
        let null_buf = NullBuffer::new(self.valid.finish());
        let nulls = (null_buf.null_count() > 0).then_some(null_buf);
        let key_arr = UInt32Array::new(ScalarBuffer::from(self.keys), nulls);
        let dict = DictionaryArray::<UInt32Type>::try_new(key_arr, Arc::clone(dict_values))?;
        Ok(Arc::new(dict))
    }
}

/// Assembles a canonical flat sample-per-row Arrow `RecordBatch`.
///
/// Callers supply dictionary symbol indices (`u32`) referencing a shared
/// `StringViewArray` dictionary, and invoke [`Self::append_sample`] once per
/// float sample row.
pub(crate) struct CanonicalBatchBuilder {
    max_label_columns: usize,
    row_capacity: usize,
    row_count: usize,
    name_keys: Vec<u32>,
    series_ids: Vec<u64>,
    timestamps: Vec<i64>,
    values: Vec<f64>,
    label_col_index: HashMap<String, usize>,
    label_cols: Vec<LabelColumnBuf>,
    /// Lazy overflow map builder, only allocated once `max_label_columns` is exceeded.
    extra_map: Option<MapBuilder<StringBuilder, StringBuilder>>,
    extra_map_rows: usize,
}

impl CanonicalBatchBuilder {
    /// Creates a new builder preallocated for `row_capacity` sample rows.
    pub(crate) fn new(row_capacity: usize, max_label_columns: usize) -> Self {
        Self {
            max_label_columns,
            row_capacity,
            row_count: 0,
            name_keys: Vec::with_capacity(row_capacity),
            series_ids: Vec::with_capacity(row_capacity),
            timestamps: Vec::with_capacity(row_capacity),
            values: Vec::with_capacity(row_capacity),
            label_col_index: HashMap::new(),
            label_cols: Vec::new(),
            extra_map: None,
            extra_map_rows: 0,
        }
    }

    /// Resolves (or registers) a promoted `lbl_<key>` column index for `label_name`.
    ///
    /// Returns `None` when the batch has already reached `max_label_columns`, signaling
    /// the caller to spill this label into `lbl__extra`.
    #[inline]
    pub(crate) fn resolve_label_column(&mut self, label_name: &str) -> Option<usize> {
        if let Some(&idx) = self.label_col_index.get(label_name) {
            return Some(idx);
        }
        if self.label_cols.len() >= self.max_label_columns {
            return None;
        }
        let idx = self.label_cols.len();
        self.label_cols.push(LabelColumnBuf::new(
            label_name.to_owned(),
            self.row_capacity,
        ));
        self.label_col_index.insert(label_name.to_owned(), idx);
        Some(idx)
    }

    /// Appends one float64 sample row with pre-resolved promoted `(col_idx, value_sym_idx)` pairs
    /// and any overflow `(label_key, label_val)` pairs for `lbl__extra`.
    pub(crate) fn append_sample(
        &mut self,
        name_sym: u32,
        series_id: u64,
        timestamp_ms: i64,
        value: f64,
        promoted_labels: &[(usize, u32)],
        overflow_labels: &[(&str, &str)],
    ) -> Result<(), IngestError> {
        let row_idx = self.row_count;
        self.name_keys.push(name_sym);
        self.series_ids.push(series_id);
        self.timestamps.push(timestamp_ms);
        self.values.push(value);

        for &(col_idx, val_sym) in promoted_labels {
            self.label_cols[col_idx].push_value_at(row_idx, val_sym);
        }

        if !overflow_labels.is_empty() {
            let map = self.extra_map.get_or_insert_with(|| {
                MapBuilder::new(None, StringBuilder::new(), StringBuilder::new())
            });
            while self.extra_map_rows < row_idx {
                map.append(false)?;
                self.extra_map_rows += 1;
            }
            for &(k, v) in overflow_labels {
                map.keys().append_value(k);
                map.values().append_value(v);
            }
            map.append(true)?;
            self.extra_map_rows += 1;
        }

        self.row_count += 1;
        Ok(())
    }

    /// Finalizes the accumulated rows into a canonical Arrow `RecordBatch` backed by `dict_values`.
    pub(crate) fn finish(
        mut self,
        dict_values: Arc<StringViewArray>,
    ) -> Result<RecordBatch, IngestError> {
        if self.row_count == 0 {
            return Ok(empty_ingest_record_batch());
        }

        let total_rows = self.row_count;
        let dict_ref: ArrayRef = dict_values;

        // Sort promoted label columns lexicographically for deterministic batch schemas.
        self.label_cols
            .sort_unstable_by(|a, b| a.label_name.cmp(&b.label_name));

        let has_extra = self.extra_map.is_some();
        let num_cols = 5 + self.label_cols.len() + usize::from(has_extra);
        let mut fields = Vec::with_capacity(num_cols);
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(num_cols);

        // 1. __name__ (Dictionary<UInt32, Utf8View>, non-null)
        let name_dict = DictionaryArray::<UInt32Type>::try_new(
            UInt32Array::new(ScalarBuffer::from(self.name_keys), None),
            Arc::clone(&dict_ref),
        )?;
        fields.push(Field::new(
            METRIC_NAME_COLUMN,
            label_dict_data_type(),
            false,
        ));
        columns.push(Arc::new(name_dict));

        // 2. series_id (UInt64, non-null)
        fields.push(Field::new(SERIES_ID_COLUMN, DataType::UInt64, false));
        columns.push(Arc::new(UInt64Array::new(
            ScalarBuffer::from(self.series_ids),
            None,
        )));

        // 3. timestamp_ms (Timestamp(Millisecond, None), non-null)
        fields.push(Field::new(
            TIMESTAMP_COLUMN,
            timestamp_ms_data_type(),
            false,
        ));
        columns.push(Arc::new(TimestampMillisecondArray::new(
            ScalarBuffer::from(self.timestamps),
            None,
        )));

        // 4. value (Float64, nullable; exact bit patterns including STALE_NAN preserved)
        fields.push(Field::new(VALUE_COLUMN, DataType::Float64, true));
        columns.push(Arc::new(Float64Array::new(
            ScalarBuffer::from(self.values),
            None,
        )));

        // 5. histogram (Struct, all-null for float-only MVP batches)
        fields.push(Field::new(HISTOGRAM_COLUMN, histogram_data_type(), true));
        columns.push(all_null_histogram_array(total_rows));

        // 6. lbl_<key> columns (sorted lexicographically, sharing the same dict_ref)
        for col in self.label_cols {
            let col_name = label_column_name(&col.label_name);
            let arr = col.finish(total_rows, &dict_ref)?;
            fields.push(Field::new(col_name, label_dict_data_type(), true));
            columns.push(arr);
        }

        // 7. lbl__extra overflow map (only present when max_label_columns was exceeded)
        if let Some(mut map) = self.extra_map {
            while self.extra_map_rows < total_rows {
                map.append(false)?;
                self.extra_map_rows += 1;
            }
            let arr = map.finish();
            fields.push(Field::new(
                EXTRA_LABELS_COLUMN,
                extra_labels_data_type(),
                true,
            ));
            columns.push(Arc::new(arr));
        }

        let schema = Arc::new(Schema::new(fields));
        Ok(RecordBatch::try_new(schema, columns)?)
    }
}
