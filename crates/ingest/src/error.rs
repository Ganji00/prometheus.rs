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

//! Error types for ingestion framing, decoding, and Arrow batch assembly.

use thiserror::Error;

/// Error returned while validating or decoding an ingestion payload.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum IngestError {
    /// HTTP `Content-Type` is missing, malformed, or unsupported.
    #[error("unsupported content type: {0}")]
    UnsupportedContentType(String),

    /// HTTP `Content-Encoding` is malformed, repeated, or unsupported.
    #[error("unsupported content encoding: {0}")]
    UnsupportedContentEncoding(String),

    /// Compressed or decompressed request payload exceeded the configured byte limit.
    #[error("payload exceeds maximum size of {limit} bytes")]
    PayloadTooLarge {
        /// Configured byte limit that was exceeded.
        limit: usize,
    },

    /// Decompression of a compressed wire payload failed.
    #[error("decompression failed: {0}")]
    Decompress(String),

    /// Protobuf wire decoding failed.
    #[error("protobuf decode failed: {0}")]
    ProtoDecode(String),

    /// Payload violated protocol validation rules (for example invalid symbol index or missing `__name__`).
    #[error("invalid request: {0}")]
    InvalidRequest(String),

    /// Ingestion configuration is invalid (for example invalid or overlapping replica labels).
    #[error("invalid ingest config: {0}")]
    InvalidConfig(String),

    /// Canonical schema or batch construction error from [`prometheus_schema`].
    #[error("schema error: {0}")]
    Schema(#[from] prometheus_schema::Error),
}

impl IngestError {
    /// Maps this error to the corresponding HTTP status code for remote-write receivers.
    #[must_use]
    pub const fn http_status_code(&self) -> u16 {
        match self {
            Self::UnsupportedContentType(_) | Self::UnsupportedContentEncoding(_) => 415,
            Self::PayloadTooLarge { .. } => 413,
            Self::Decompress(_) | Self::ProtoDecode(_) | Self::InvalidRequest(_) => 400,
            Self::Schema(prometheus_schema::Error::InvalidData(_)) => 400,
            Self::InvalidConfig(_) | Self::Schema(_) => 500,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_every_variant_to_expected_http_status_code() {
        let cases = [
            (
                IngestError::UnsupportedContentType("text/plain".into()),
                415,
            ),
            (IngestError::UnsupportedContentEncoding("br".into()), 415),
            (IngestError::PayloadTooLarge { limit: 128 }, 413),
            (IngestError::Decompress("corrupt".into()), 400),
            (IngestError::ProtoDecode("bad wire".into()), 400),
            (IngestError::InvalidRequest("missing __name__".into()), 400),
            (IngestError::InvalidConfig("bad config".into()), 500),
            (
                IngestError::Schema(prometheus_schema::Error::InvalidData("empty".into())),
                400,
            ),
            (
                IngestError::Schema(prometheus_schema::Error::InvalidConfig("bad".into())),
                500,
            ),
            (
                IngestError::Schema(prometheus_schema::Error::InvalidSchema("bad".into())),
                500,
            ),
        ];
        for (err, expected) in cases {
            assert_eq!(err.http_status_code(), expected, "for error: {err}");
        }
    }
}
