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

//! File-level metadata and column pruning statistics for columnar storage files.

use std::collections::BTreeMap;

/// Inclusive UTF-8 string min/max bounds for a single column in a file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnBounds {
    /// Minimum non-empty value observed in the file.
    pub min: String,
    /// Maximum non-empty value observed in the file.
    pub max: String,
}

impl ColumnBounds {
    /// Creates bounds initialized to a single value.
    pub fn single(value: impl Into<String>) -> Self {
        let v = value.into();
        Self {
            min: v.clone(),
            max: v,
        }
    }

    /// Expands bounds in place to include `value`.
    pub fn observe(&mut self, value: &str) {
        if value < self.min.as_str() {
            self.min.clear();
            self.min.push_str(value);
        }
        if value > self.max.as_str() {
            self.max.clear();
            self.max.push_str(value);
        }
    }

    /// Returns `true` if `value` falls within `[min, max]` inclusive.
    #[inline]
    pub fn contains(&self, value: &str) -> bool {
        value >= self.min.as_str() && value <= self.max.as_str()
    }
}

/// Summary descriptor returned by columnar writers and used by catalogs and queriers for pruning.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileMeta {
    /// Minimum sample timestamp across all rows in the file (milliseconds, inclusive).
    pub min_ts: i64,
    /// Maximum sample timestamp across all rows in the file (milliseconds, inclusive).
    pub max_ts: i64,
    /// Number of chunk rows in the file.
    pub row_count: u64,
    /// Total number of individual `(timestamp, value)` samples across all chunk rows.
    pub sample_count: u64,
    /// Encoded file size in bytes (0 until persisted by a storage writer).
    pub size_bytes: u64,
    /// Sorted unique metric names (`__name__`) present in the file.
    pub metric_names: Vec<String>,
    /// Per-hot-label inclusive min/max value bounds for non-empty values in the file.
    pub hot_label_bounds: BTreeMap<String, ColumnBounds>,
    /// Columnar schema version identifier matching [`crate::META_SCHEMA_VERSION`] (for example `"1"`).
    pub schema_version: String,
    /// Physical layout identifier (for example `chunk_hot_variant_v1`).
    pub layout: String,
    /// Shredded hot label names stored in the file's `labels` Variant column (in sort-key order).
    pub hot_labels: Vec<String>,
}

impl FileMeta {
    /// Returns `true` if the file contains at least one sample and overlaps `[start_ms, end_ms]`.
    #[inline]
    pub fn overlaps_time(&self, start_ms: i64, end_ms: i64) -> bool {
        self.row_count > 0 && self.max_ts >= start_ms && self.min_ts <= end_ms
    }

    /// Returns `true` if `metric_name` is present in [`Self::metric_names`].
    #[inline]
    pub fn may_match_name(&self, metric_name: &str) -> bool {
        self.metric_names
            .binary_search_by(|m| m.as_str().cmp(metric_name))
            .is_ok()
    }

    /// Returns `true` if `label = value` is possible given [`Self::hot_label_bounds`].
    ///
    /// Returns `true` when `label` is not a hot label tracked in `hot_label_bounds`, or when
    /// `value` is empty (since absent labels compare equal to `""` in PromQL).
    #[inline]
    pub fn may_match_hot_label_eq(&self, label: &str, value: &str) -> bool {
        if value.is_empty() {
            return true;
        }
        if !self.hot_labels.iter().any(|h| h == label) {
            return true;
        }
        self.hot_label_bounds
            .get(label)
            .is_some_and(|bounds| bounds.contains(value))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pruning_helpers_check_time_name_and_hot_bounds() {
        let mut bounds = BTreeMap::new();
        let mut ns = ColumnBounds::single("ns-2");
        ns.observe("ns-3");
        ns.observe("ns-1");
        assert_eq!(ns.min, "ns-1");
        assert_eq!(ns.max, "ns-3");
        bounds.insert("namespace".to_owned(), ns);

        let meta = FileMeta {
            min_ts: 1000,
            max_ts: 2000,
            row_count: 2,
            sample_count: 10,
            size_bytes: 512,
            metric_names: vec!["http_requests_total".to_owned(), "up".to_owned()],
            hot_label_bounds: bounds,
            schema_version: crate::SCHEMA_VERSION.to_owned(),
            layout: crate::LAYOUT_CHUNK_HOT_VARIANT_V1.to_owned(),
            hot_labels: vec!["namespace".to_owned(), "pod".to_owned()],
        };

        assert!(meta.overlaps_time(500, 1000));
        assert!(meta.overlaps_time(2000, 3000));
        assert!(!meta.overlaps_time(2001, 3000));
        assert!(meta.may_match_name("up"));
        assert!(!meta.may_match_name("missing"));
        assert!(meta.may_match_hot_label_eq("namespace", "ns-2"));
        assert!(!meta.may_match_hot_label_eq("namespace", "ns-9"));
        // Hot label absent from all rows in this file cannot match a non-empty equality.
        assert!(!meta.may_match_hot_label_eq("pod", "p-1"));
        assert!(meta.may_match_hot_label_eq("pod", ""));
        // Non-hot label is not pruned by hot_label_bounds.
        assert!(meta.may_match_hot_label_eq("handler", "promql"));
    }
}
