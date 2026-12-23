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

//! Ingestion configuration, statistics, and canonical `chunk_hot_variant_v1` batch wrappers.

use std::collections::BTreeSet;

use arrow_array::RecordBatch;
use prometheus_schema::{COL_NAME, FileMeta, SchemaConfig};

use crate::error::IngestError;

/// Shared configuration controlling canonical Arrow batch assembly across ingestion protocols.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct IngestConfig {
    /// Canonical `chunk_hot_variant_v1` schema settings (hot labels, chunk cap).
    schema: SchemaConfig,
    /// Optional sorted, deduplicated HA replica label names stripped before hashing and output.
    ///
    /// Empty by default so single-node ingestion preserves all labels unchanged.
    replica_labels: Vec<String>,
}

impl IngestConfig {
    /// Returns the canonical `chunk_hot_variant_v1` schema configuration.
    #[inline]
    #[must_use]
    pub const fn schema(&self) -> &SchemaConfig {
        &self.schema
    }

    /// Sets the [`SchemaConfig`], rejecting any overlap with configured [`Self::replica_labels`].
    pub fn with_schema(mut self, schema: SchemaConfig) -> Result<Self, IngestError> {
        for label in &self.replica_labels {
            if schema.is_hot_label(label) {
                return Err(IngestError::InvalidConfig(format!(
                    "label `{label}` cannot be in both hot_labels and replica_labels"
                )));
            }
        }
        self.schema = schema;
        Ok(self)
    }

    /// Sets HA replica label names stripped before hashing canonical `series_id` values and
    /// encoding output labels.
    pub fn with_replica_labels<I, S>(mut self, labels: I) -> Result<Self, IngestError>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let mut set = BTreeSet::new();
        for label in labels {
            let label = label.into();
            if label.is_empty() {
                return Err(IngestError::InvalidConfig(
                    "HA replica label name must not be empty".to_owned(),
                ));
            }
            if label == COL_NAME {
                return Err(IngestError::InvalidConfig(
                    "`__name__` must not be in replica_labels".to_owned(),
                ));
            }
            if self.schema.is_hot_label(&label) {
                return Err(IngestError::InvalidConfig(format!(
                    "label `{label}` cannot be in both hot_labels and replica_labels"
                )));
            }
            set.insert(label);
        }
        self.replica_labels = set.into_iter().collect();
        Ok(self)
    }

    /// Returns the sorted HA replica labels stripped during ingestion.
    #[must_use]
    pub fn replica_labels(&self) -> &[String] {
        &self.replica_labels
    }

    /// Returns `true` if `name` is configured as a stripped HA replica label.
    #[inline]
    #[must_use]
    pub fn is_replica_label(&self, name: &str) -> bool {
        self.replica_labels
            .binary_search_by(|s| s.as_str().cmp(name))
            .is_ok()
    }
}

/// Accounting counters for a decoded ingestion request.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct IngestStats {
    /// Number of float64 samples materialized into the output Arrow `RecordBatch`.
    pub written_samples: u64,
    /// Number of incoming time series processed from the request.
    pub series: u64,
    /// Number of native histogram samples skipped (MVP decodes float64 samples).
    pub skipped_histograms: u64,
    /// Number of exemplars skipped (MVP decodes float64 samples).
    pub skipped_exemplars: u64,
}

/// Output of decoding an ingestion payload into a canonical `chunk_hot_variant_v1` Arrow batch.
///
/// Decoders push each incoming series entry independently into `ChunkBatchBuilder`. When multiple
/// entries in the same request resolve to the same canonical label set (for example repeated
/// series entries or HA replica pairs after stripping [`IngestConfig::replica_labels`]),
/// [`Self::batch`] can contain multiple rows sharing a `series_id` with overlapping
/// `[min_ts, max_ts]` ranges and duplicate timestamps. Last-write-wins timestamp deduplication
/// runs within each entry; cross-entry and cross-request deduplication is left to downstream
/// storage or compaction layers.
#[derive(Clone, Debug)]
pub struct IngestBatch {
    /// Canonical `chunk_hot_variant_v1` Arrow `RecordBatch` in canonical sort order.
    ///
    /// May contain multiple rows sharing a `series_id` with overlapping time ranges or duplicate
    /// timestamps when a request carries repeated entries for the same canonical series.
    pub batch: RecordBatch,
    /// Summary bounds and statistics computed during batch construction.
    pub meta: FileMeta,
    /// Per-request ingestion accounting counters.
    pub stats: IngestStats,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_config_strips_no_replica_labels() {
        let cfg = IngestConfig::default();
        assert!(cfg.replica_labels().is_empty());
        assert!(!cfg.is_replica_label("replica"));
        assert!(!cfg.is_replica_label("prometheus_replica"));
    }

    #[test]
    fn replica_labels_deduplicate_sort_and_validate_boundaries() {
        let cfg = IngestConfig::default()
            .with_replica_labels(["replica", "prometheus_replica", "replica"])
            .unwrap();
        assert_eq!(cfg.replica_labels(), &["prometheus_replica", "replica"]);
        assert!(cfg.is_replica_label("replica"));
        assert!(cfg.is_replica_label("prometheus_replica"));
        assert!(!cfg.is_replica_label("job"));

        assert_eq!(
            IngestConfig::default()
                .with_replica_labels([""])
                .unwrap_err()
                .http_status_code(),
            500
        );
        assert_eq!(
            IngestConfig::default()
                .with_replica_labels(["__name__"])
                .unwrap_err()
                .http_status_code(),
            500
        );
        // Overlap with default hot_labels (`job`) must be rejected.
        assert_eq!(
            IngestConfig::default()
                .with_replica_labels(["job"])
                .unwrap_err()
                .http_status_code(),
            500
        );

        // Switching to a custom schema whose hot_labels overlap existing replica_labels must fail.
        let custom_schema = SchemaConfig::new(["replica", "job"]).unwrap();
        assert_eq!(
            cfg.clone()
                .with_schema(custom_schema)
                .unwrap_err()
                .http_status_code(),
            500
        );
        let non_overlapping = SchemaConfig::new(["tenant", "job"]).unwrap();
        let updated = cfg.with_schema(non_overlapping.clone()).unwrap();
        assert_eq!(updated.schema(), &non_overlapping);
    }
}
