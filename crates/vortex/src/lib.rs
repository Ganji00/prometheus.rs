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

//! Local Vortex columnar storage writer and reader.
//!
//! Stores Prometheus time-series chunks in the canonical `chunk_hot_variant_v1` layout defined by
//! [`prometheus_schema`], preserving exact IEEE-754 `STALE_NAN` bit patterns across Vortex
//! encodings.

mod merge;
mod reader;
mod writer;

pub use merge::{
    merge_overlapping_batches, merge_overlapping_buffers, merge_overlapping_files,
    merge_overlapping_files_to_bytes,
};
pub use reader::{open_vortex_buffer, open_vortex_file, read_all_batches};
pub use vortex::buffer::ByteBuffer;
pub use vortex::error::VortexError;
pub use vortex::file::VortexFile;
pub use vortex::session::VortexSession;
pub use writer::{merge_disjoint, write_batch_bytes, write_vortex_bytes, write_vortex_file};

use thiserror::Error;
use vortex::VortexSessionDefault;
use vortex::io::session::RuntimeSessionExt;

/// Vortex compression preset for `.vortex` file writes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum CompressionPreset {
    /// Compact preset (Pco for numerics + Zstd for strings and binary). Recommended default for
    /// Prometheus time-series blocks.
    #[default]
    Compact,
    /// Default Vortex BtrBlocks adaptive compressor (ALP, FastLanes, RunEnd, Dict, FSST).
    Default,
}

impl CompressionPreset {
    /// Returns a short identifier suitable for benchmark labels and metrics.
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Compact => "compact",
            Self::Default => "default",
        }
    }
}

/// Creates a default [`VortexSession`] configured with Vortex's standard encodings, Arrow
/// interoperability, and lazy Tokio runtime binding so sessions can be constructed outside an
/// active Tokio context.
pub fn default_session() -> VortexSession {
    VortexSession::default().with_tokio()
}

/// Errors returned by Vortex storage operations.
#[derive(Debug, Error)]
pub enum Error {
    /// Schema or data invariant error from [`prometheus_schema`].
    #[error(transparent)]
    Schema(#[from] prometheus_schema::Error),
    /// Underlying Apache Arrow error.
    #[error(transparent)]
    Arrow(#[from] arrow_schema::ArrowError),
    /// Underlying Vortex file or encoding error.
    #[error(transparent)]
    Vortex(#[from] VortexError),
    /// Local filesystem I/O error.
    #[error(transparent)]
    Io(#[from] std::io::Error),
    /// Invalid input or mismatched schemas during a merge operation.
    #[error("invalid merge input: {0}")]
    InvalidMerge(String),
}

/// Convenience result alias for [`enum@Error`].
pub type Result<T> = std::result::Result<T, Error>;

/// Validates that `candidate` conforms to `chunk_hot_variant_v1` and matches `target` on hot
/// labels, Arrow fields, and schema metadata.
pub(crate) fn validate_matching_schema(
    target: &arrow_schema::Schema,
    target_hot: &[String],
    candidate: &arrow_schema::Schema,
    kind: &str,
    idx: usize,
) -> Result<()> {
    if std::ptr::eq(target, candidate) {
        return Ok(());
    }
    let hot = prometheus_schema::validate_schema(candidate)?;
    if hot != target_hot {
        return Err(Error::InvalidMerge(format!(
            "{kind} {idx} hot labels {hot:?} do not match target {target_hot:?}"
        )));
    }
    if candidate.fields() != target.fields() {
        return Err(Error::InvalidMerge(format!(
            "{kind} {idx} Arrow schema fields do not match target schema"
        )));
    }
    if candidate.metadata() != target.metadata() {
        return Err(Error::InvalidMerge(format!(
            "{kind} {idx} Arrow schema metadata {:?} does not match target {:?}",
            candidate.metadata(),
            target.metadata()
        )));
    }
    Ok(())
}
