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

//! Canonical columnar Apache Arrow data model for Prometheus.rs.
//!
//! Defines the `chunk_hot_variant_v1` layout: one row per chronological series chunk with
//! `__name__`, `series_id`, `min_ts`, `max_ts`, a `ParquetVariant` `labels` column shredded on a
//! fixed set of hot labels, a typed `samples` list matching `promql-rs`, and a nullable
//! `histogram` placeholder.

mod builder;
mod columns;
mod config;
mod labels;
mod meta;
mod pending_labels;
mod schema;
mod series_id;
mod stale;

pub use builder::{BuiltBatch, ChunkBatchBuilder, Sample};
pub use columns::{SeriesBatchBuilder, SortedSeries};
pub use config::{DEFAULT_HOT_LABELS, SchemaConfig};
pub use meta::{ColumnBounds, FileMeta};
pub use schema::{
    ARROW_EXT_META_KEY, ARROW_EXT_NAME_KEY, COL_HISTOGRAM, COL_LABELS, COL_MAX_TS, COL_MIN_TS,
    COL_NAME, COL_SAMPLES, COL_SERIES_ID, LAYOUT_CHUNK_HOT_VARIANT_V1, META_HOT_LABELS,
    META_LAYOUT, META_SCHEMA_VERSION, PARQUET_VARIANT_EXT_NAME, SCHEMA_VERSION, histogram_field,
    hot_variant_schema, sample_struct_fields, samples_list_field, timestamp_ms_type,
    validate_schema,
};
pub use series_id::compute_series_id;
pub use stale::{STALE_NAN, STALE_NAN_BITS, is_stale_nan};

use thiserror::Error;

/// Errors returned when constructing or validating Prometheus columnar schemas and batches.
#[derive(Debug, Error)]
pub enum Error {
    /// Invalid [`SchemaConfig`] parameter (such as an empty or duplicate label name).
    #[error("invalid schema config: {0}")]
    InvalidConfig(String),
    /// Input series or sample data violated an invariant (such as empty metric name or samples).
    #[error("invalid series data: {0}")]
    InvalidData(String),
    /// An Arrow [`arrow_schema::Schema`] did not match the canonical `chunk_hot_variant_v1` contract.
    #[error("invalid arrow schema: {0}")]
    InvalidSchema(String),
    /// Underlying Apache Arrow error.
    #[error(transparent)]
    Arrow(#[from] arrow_schema::ArrowError),
}

/// Convenience result alias for [`enum@Error`].
pub type Result<T> = std::result::Result<T, Error>;
