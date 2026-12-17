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

//! Direct-to-Arrow ingestion normalization for Prometheus.rs.
//!
//! Decodes wire metric payloads into canonical Apache Arrow `RecordBatch`es
//! without allocating per-series Go-style structs.

mod batch_builder;
pub mod decompress;
pub mod error;
pub mod hash;
pub mod proto;
pub mod rw2;
pub mod schema;

pub use decompress::{
    Compression, DEFAULT_MAX_BODY_BYTES, DEFAULT_MAX_ZSTD_WINDOW_BYTES, RW2_ACCEPT_ENCODING,
    RW2_CONTENT_TYPE, parse_content_encoding, parse_rw2_content_type,
};
pub use error::IngestError;
pub use hash::{hash_series_labels, hash_sorted_labels};
pub use rw2::{
    HEADER_WRITTEN_EXEMPLARS, HEADER_WRITTEN_HISTOGRAMS, HEADER_WRITTEN_SAMPLES, Rw2Config,
    Rw2Decoder, Rw2ResponseHeaders,
};
pub use schema::{
    DEFAULT_MAX_LABEL_COLUMNS, EXTRA_LABELS_COLUMN, HISTOGRAM_COLUMN, IngestBatch, IngestConfig,
    IngestStats, LABEL_COLUMN_PREFIX, METRIC_NAME_COLUMN, SERIES_ID_COLUMN, STALE_NAN,
    STALE_NAN_BITS, TIMESTAMP_COLUMN, VALUE_COLUMN, is_stale_nan,
};
