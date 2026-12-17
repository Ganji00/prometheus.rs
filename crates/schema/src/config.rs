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

//! Configuration for the canonical `hot_variant` columnar schema.

use std::collections::BTreeSet;

use crate::{COL_NAME, Error, Result};

/// Default hot labels shredded into typed `Utf8View` columns inside `labels: ParquetVariant`.
pub const DEFAULT_HOT_LABELS: &[&str] = &["cluster", "instance", "job", "namespace", "pod"];

/// Default HA replica labels stripped before computing canonical `series_id` hashes.
pub const DEFAULT_HA_REPLICA_LABELS: &[&str] = &["prometheus_replica", "replica"];

/// Controls fixed hot-label shredding, HA replica label stripping, and chunk sizing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaConfig {
    /// Sorted, deduplicated hot label names shredded into typed `Utf8View` columns and used as
    /// routing sort keys after `__name__`.
    hot_labels: Vec<String>,
    /// Sorted, deduplicated HA replica label names excluded from `series_id` calculation.
    ha_replica_labels: Vec<String>,
    /// Optional cap on samples per chunk row. `None` keeps one chunk per series per batch.
    max_samples_per_chunk: Option<usize>,
}

impl Default for SchemaConfig {
    fn default() -> Self {
        Self {
            hot_labels: DEFAULT_HOT_LABELS.iter().map(|s| (*s).to_owned()).collect(),
            ha_replica_labels: DEFAULT_HA_REPLICA_LABELS
                .iter()
                .map(|s| (*s).to_owned())
                .collect(),
            max_samples_per_chunk: None,
        }
    }
}

impl SchemaConfig {
    /// Creates a new configuration with sorted, validated `hot_labels`.
    pub fn new(hot_labels: impl IntoIterator<Item = impl Into<String>>) -> Result<Self> {
        let mut set = BTreeSet::new();
        for label in hot_labels {
            let label = label.into();
            if label.is_empty() {
                return Err(Error::InvalidConfig(
                    "hot label name must not be empty".to_owned(),
                ));
            }
            if label == COL_NAME {
                return Err(Error::InvalidConfig(
                    "`__name__` is a dedicated top-level column and must not be in hot_labels"
                        .to_owned(),
                ));
            }
            set.insert(label);
        }
        let defaults = Self::default();
        for label in &set {
            if defaults.is_ha_replica_label(label) {
                return Err(Error::InvalidConfig(format!(
                    "label `{label}` cannot be in both hot_labels and ha_replica_labels"
                )));
            }
        }
        Ok(Self {
            hot_labels: set.into_iter().collect(),
            ..defaults
        })
    }

    /// Sets HA replica label names excluded when hashing canonical `series_id` values.
    pub fn with_ha_replica_labels(
        mut self,
        labels: impl IntoIterator<Item = impl Into<String>>,
    ) -> Result<Self> {
        let mut set = BTreeSet::new();
        for label in labels {
            let label = label.into();
            if label.is_empty() {
                return Err(Error::InvalidConfig(
                    "HA replica label name must not be empty".to_owned(),
                ));
            }
            if label == COL_NAME {
                return Err(Error::InvalidConfig(
                    "`__name__` must not be in ha_replica_labels".to_owned(),
                ));
            }
            if self.is_hot_label(&label) {
                return Err(Error::InvalidConfig(format!(
                    "label `{label}` cannot be in both hot_labels and ha_replica_labels"
                )));
            }
            set.insert(label);
        }
        self.ha_replica_labels = set.into_iter().collect();
        Ok(self)
    }

    /// Caps the number of samples placed in a single chunk row (`None` disables splitting).
    pub fn with_max_samples_per_chunk(mut self, max_samples: Option<usize>) -> Result<Self> {
        if let Some(0) = max_samples {
            return Err(Error::InvalidConfig(
                "max_samples_per_chunk must be greater than zero".to_owned(),
            ));
        }
        self.max_samples_per_chunk = max_samples;
        Ok(self)
    }

    /// Returns the sorted hot label names shredded into typed columns.
    #[inline]
    pub fn hot_labels(&self) -> &[String] {
        &self.hot_labels
    }

    /// Returns the sorted HA replica label names excluded from `series_id`.
    #[inline]
    pub fn ha_replica_labels(&self) -> &[String] {
        &self.ha_replica_labels
    }

    /// Returns the optional maximum number of samples per chunk row.
    #[inline]
    pub fn max_samples_per_chunk(&self) -> Option<usize> {
        self.max_samples_per_chunk
    }

    /// Returns `true` if `name` is configured as a shredded hot label.
    #[inline]
    pub fn is_hot_label(&self, name: &str) -> bool {
        self.hot_labels
            .binary_search_by(|s| s.as_str().cmp(name))
            .is_ok()
    }

    /// Returns `true` if `name` is configured as an HA replica label.
    #[inline]
    pub fn is_ha_replica_label(&self, name: &str) -> bool {
        self.ha_replica_labels
            .binary_search_by(|s| s.as_str().cmp(name))
            .is_ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sorts_and_deduplicates_hot_labels() {
        let cfg = SchemaConfig::new(["pod", "job", "pod", "cluster"]).unwrap();
        assert_eq!(cfg.hot_labels(), &["cluster", "job", "pod"]);
        assert!(cfg.is_hot_label("job"));
        assert!(!cfg.is_hot_label("handler"));
    }

    #[test]
    fn rejects_invalid_config_values() {
        assert!(SchemaConfig::new([""]).is_err());
        assert!(SchemaConfig::new(["__name__"]).is_err());
        assert!(
            SchemaConfig::default()
                .with_ha_replica_labels([""])
                .is_err()
        );
        assert!(
            SchemaConfig::default()
                .with_ha_replica_labels(["__name__"])
                .is_err()
        );
        assert!(
            SchemaConfig::default()
                .with_max_samples_per_chunk(Some(0))
                .is_err()
        );
        // Overlapping hot_labels and ha_replica_labels are rejected.
        assert!(SchemaConfig::new(["replica"]).is_err());
        assert!(
            SchemaConfig::default()
                .with_ha_replica_labels(["namespace"])
                .is_err()
        );
    }
}
