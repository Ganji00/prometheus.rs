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
//! Decodes wire metric payloads (currently Prometheus Remote Write `2.0-rc.7` via [`Rw2Decoder`])
//! into canonical `prometheus-schema` (`chunk_hot_variant_v1`) Apache Arrow `RecordBatch`es.

mod decompress;
mod error;
mod rw2;
mod schema;
mod wire;

pub use decompress::{
    Compression, DEFAULT_MAX_BODY_BYTES, DEFAULT_MAX_ZSTD_WINDOW_BYTES, RW2_ACCEPT,
    RW2_ACCEPT_ENCODING, RW2_CONTENT_TYPE, parse_content_encoding, parse_rw2_content_type,
};
pub use error::IngestError;
pub use prometheus_schema::{FileMeta, SchemaConfig};
pub use rw2::{
    DEFAULT_MAX_EXPANDED_LABEL_BYTES, HEADER_WRITTEN_EXEMPLARS, HEADER_WRITTEN_HISTOGRAMS,
    HEADER_WRITTEN_SAMPLES, Rw2Config, Rw2Decoder, Rw2ResponseHeaders,
};
pub use schema::{IngestBatch, IngestConfig, IngestStats};
