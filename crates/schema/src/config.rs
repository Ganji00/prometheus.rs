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

use crate::{COL_NAME, Error, Result};

/// Default hot labels shredded into typed `Utf8View` columns inside `labels: ParquetVariant`,
/// ordered from lower to higher cardinality for optimal sort clustering and prefix pruning.
pub const DEFAULT_HOT_LABELS: &[&str] = &["cluster", "job", "namespace", "instance", "pod"];

/// Controls fixed hot-label shredding and chunk sizing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaConfig {
    /// Deduplicated hot label names in sort-key priority order, shredded into typed `Utf8View`
    /// columns and used as routing sort keys after `__name__`.
    hot_labels: Vec<String>,
    /// Optional cap on samples per chunk row. `None` keeps one chunk per series per batch.
    max_samples_per_chunk: Option<usize>,
}

impl Default for SchemaConfig {
    fn default() -> Self {
        Self {
            hot_labels: DEFAULT_HOT_LABELS.iter().map(|s| (*s).to_owned()).collect(),
            max_samples_per_chunk: None,
        }
    }
}

impl SchemaConfig {
    /// Creates a new configuration with validated, deduplicated `hot_labels`, preserving caller
    /// order as the routing sort-key priority after `__name__`.
    pub fn new(hot_labels: impl IntoIterator<Item = impl Into<String>>) -> Result<Self> {
        let mut deduped: Vec<String> = Vec::new();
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
            if !deduped.iter().any(|existing| existing == &label) {
                deduped.push(label);
            }
        }
        Ok(Self {
            hot_labels: deduped,
            max_samples_per_chunk: None,
        })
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

    /// Returns the hot label names shredded into typed columns in sort-key priority order.
    #[inline]
    pub fn hot_labels(&self) -> &[String] {
        &self.hot_labels
    }

    /// Returns the optional maximum number of samples per chunk row.
    #[inline]
    pub fn max_samples_per_chunk(&self) -> Option<usize> {
        self.max_samples_per_chunk
    }

    /// Returns `true` if `name` is configured as a shredded hot label.
    #[inline]
    pub fn is_hot_label(&self, name: &str) -> bool {
        self.hot_labels.iter().any(|s| s == name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preserves_order_and_deduplicates_hot_labels() {
        let cfg = SchemaConfig::new(["pod", "job", "pod", "cluster"]).unwrap();
        assert_eq!(cfg.hot_labels(), &["pod", "job", "cluster"]);
        assert!(cfg.is_hot_label("job"));
        assert!(!cfg.is_hot_label("handler"));
        assert_eq!(
            SchemaConfig::default().hot_labels(),
            &["cluster", "job", "namespace", "instance", "pod"]
        );
    }

    #[test]
    fn rejects_invalid_config_values() {
        assert!(SchemaConfig::new([""]).is_err());
        assert!(SchemaConfig::new(["__name__"]).is_err());
        assert!(
            SchemaConfig::default()
                .with_max_samples_per_chunk(Some(0))
                .is_err()
        );
    }
}
