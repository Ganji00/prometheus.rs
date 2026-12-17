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

//! Canonical Arrow schema, `STALE_NAN` constants, and batch assembly types.
//!
//! NOTE: This defines the canonical flat sample-per-row Arrow schema shared by
//! ingestion decoders. Once `crates/vortex` (#18) stabilizes its storage schema,
//! shared column constants can move there or be re-exported without breaking
//! ingestion callers.

use std::sync::{Arc, LazyLock};

use arrow_array::{ArrayRef, RecordBatch, new_null_array};
use arrow_schema::{DataType, Field, Fields, Schema, TimeUnit};

/// Column name holding the Prometheus metric name (`__name__`).
pub const METRIC_NAME_COLUMN: &str = "__name__";
/// Column name holding the canonical 64-bit XXH3 series identifier.
pub const SERIES_ID_COLUMN: &str = "series_id";
/// Column name holding millisecond Unix timestamps.
pub const TIMESTAMP_COLUMN: &str = "timestamp_ms";
/// Column name holding IEEE-754 float64 sample values (nullable for histogram rows).
pub const VALUE_COLUMN: &str = "value";
/// Column name holding Native Histogram structs (all-null for float-only batches).
pub const HISTOGRAM_COLUMN: &str = "histogram";
/// Prefix applied to promoted per-label columns to prevent collisions with system columns.
pub const LABEL_COLUMN_PREFIX: &str = "lbl_";
/// Safety-valve overflow column holding rare labels once `max_label_columns` is exceeded.
pub const EXTRA_LABELS_COLUMN: &str = "lbl__extra";

/// Default upper bound on promoted `lbl_<key>` columns per batch before spilling into `lbl__extra`.
pub const DEFAULT_MAX_LABEL_COLUMNS: usize = 1024;

/// Exact IEEE-754 bit pattern of Prometheus's staleness marker (`model/value/value.go`).
pub const STALE_NAN_BITS: u64 = 0x7ff0_0000_0000_0002;
/// Prometheus staleness NaN sentinel value.
pub const STALE_NAN: f64 = f64::from_bits(STALE_NAN_BITS);

/// Returns `true` if `value` carries the exact Prometheus `STALE_NAN` bit pattern.
#[inline]
#[must_use]
pub const fn is_stale_nan(value: f64) -> bool {
    value.to_bits() == STALE_NAN_BITS
}

/// Arrow data type for dictionary-encoded metric and label string columns.
#[must_use]
pub fn label_dict_data_type() -> DataType {
    DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8View))
}

/// Arrow data type for the `timestamp_ms` column.
#[must_use]
pub const fn timestamp_ms_data_type() -> DataType {
    DataType::Timestamp(TimeUnit::Millisecond, None)
}

static HISTOGRAM_DATA_TYPE: LazyLock<DataType> = LazyLock::new(|| {
    DataType::Struct(Fields::from(vec![
        Field::new("count", DataType::UInt64, false),
        Field::new("sum", DataType::Float64, false),
        Field::new("schema", DataType::Int8, false),
        Field::new("zero_threshold", DataType::Float64, false),
        Field::new("zero_count", DataType::UInt64, false),
        Field::new(
            "pos_spans",
            DataType::List(Arc::new(Field::new("item", DataType::Int32, false))),
            false,
        ),
        Field::new(
            "pos_deltas",
            DataType::List(Arc::new(Field::new("item", DataType::Int64, false))),
            false,
        ),
        Field::new(
            "neg_spans",
            DataType::List(Arc::new(Field::new("item", DataType::Int32, false))),
            false,
        ),
        Field::new(
            "neg_deltas",
            DataType::List(Arc::new(Field::new("item", DataType::Int64, false))),
            false,
        ),
    ]))
});

/// Arrow `Struct` data type for the nullable `histogram` column.
#[must_use]
pub fn histogram_data_type() -> DataType {
    HISTOGRAM_DATA_TYPE.clone()
}

/// Returns an all-null Arrow array matching [`histogram_data_type`] of length `len`.
#[must_use]
pub fn all_null_histogram_array(len: usize) -> ArrayRef {
    new_null_array(&HISTOGRAM_DATA_TYPE, len)
}

static EXTRA_LABELS_DATA_TYPE: LazyLock<DataType> = LazyLock::new(|| {
    let entries = Field::new(
        "entries",
        DataType::Struct(Fields::from(vec![
            Field::new("keys", DataType::Utf8, false),
            Field::new("values", DataType::Utf8, true),
        ])),
        false,
    );
    DataType::Map(Arc::new(entries), false)
});

/// Arrow `Map<Utf8, Utf8>` data type for the `lbl__extra` overflow column.
#[must_use]
pub fn extra_labels_data_type() -> DataType {
    EXTRA_LABELS_DATA_TYPE.clone()
}

/// Formats a Prometheus label key into its canonical Arrow column name (`lbl_<key>`).
#[must_use]
pub fn label_column_name(label_key: &str) -> String {
    let mut name = String::with_capacity(LABEL_COLUMN_PREFIX.len() + label_key.len());
    name.push_str(LABEL_COLUMN_PREFIX);
    name.push_str(label_key);
    name
}

/// Returns an empty canonical `RecordBatch` containing only the five fixed system columns.
#[must_use]
pub fn empty_ingest_record_batch() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new(METRIC_NAME_COLUMN, label_dict_data_type(), false),
        Field::new(SERIES_ID_COLUMN, DataType::UInt64, false),
        Field::new(TIMESTAMP_COLUMN, timestamp_ms_data_type(), false),
        Field::new(VALUE_COLUMN, DataType::Float64, true),
        Field::new(HISTOGRAM_COLUMN, histogram_data_type(), true),
    ]));
    RecordBatch::new_empty(schema)
}

/// Shared normalization configuration used across ingestion decoders.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IngestConfig {
    /// Maximum number of distinct `lbl_<key>` columns before overflowing into `lbl__extra`.
    pub max_label_columns: usize,
    /// Sorted, deduplicated list of HA replica label names stripped before hashing and output.
    replica_labels: Vec<String>,
}

impl Default for IngestConfig {
    fn default() -> Self {
        Self {
            max_label_columns: DEFAULT_MAX_LABEL_COLUMNS,
            replica_labels: Vec::new(),
        }
    }
}

impl IngestConfig {
    /// Configures HA replica label names (such as `replica` or `prometheus_replica`)
    /// to strip from `series_id` hashing and emitted label columns.
    #[must_use]
    pub fn with_replica_labels<I, S>(mut self, labels: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.replica_labels = labels.into_iter().map(Into::into).collect();
        self.replica_labels.sort();
        self.replica_labels.dedup();
        self
    }

    /// Sets the maximum number of promoted `lbl_<key>` columns before spilling into `lbl__extra`.
    #[must_use]
    pub const fn with_max_label_columns(mut self, max_label_columns: usize) -> Self {
        self.max_label_columns = max_label_columns;
        self
    }

    /// Returns the sorted HA replica label list.
    #[must_use]
    pub fn replica_labels(&self) -> &[String] {
        &self.replica_labels
    }
}

/// Accounting counters recorded while decoding an ingestion payload.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct IngestStats {
    /// Number of float64 sample rows written into the Arrow `RecordBatch`.
    pub written_samples: u64,
    /// Number of native histogram samples encountered (deferred behind extension hook in MVP).
    pub skipped_histograms: u64,
    /// Number of exemplars encountered (not stored in sample batches).
    pub skipped_exemplars: u64,
    /// Number of input series records decoded.
    pub series: u64,
}

/// Output of an ingestion decoder: a canonical Arrow `RecordBatch` plus write counters.
#[derive(Clone, Debug)]
pub struct IngestBatch {
    /// Decoded canonical Arrow `RecordBatch`.
    pub batch: RecordBatch,
    /// Accounting counters for response headers and metrics.
    pub stats: IngestStats,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stale_nan_preserves_exact_bits() {
        assert_eq!(STALE_NAN.to_bits(), 0x7ff0_0000_0000_0002);
        assert!(is_stale_nan(STALE_NAN));
        assert!(!is_stale_nan(f64::NAN));
        assert!(!is_stale_nan(0.0));
    }

    #[test]
    fn empty_batch_has_fixed_columns() {
        let batch = empty_ingest_record_batch();
        assert_eq!(batch.num_rows(), 0);
        assert_eq!(batch.num_columns(), 5);
        assert_eq!(batch.schema().field(0).name(), METRIC_NAME_COLUMN);
        assert_eq!(batch.schema().field(0).data_type(), &label_dict_data_type());
        assert_eq!(batch.schema().field(4).name(), HISTOGRAM_COLUMN);
    }
}
