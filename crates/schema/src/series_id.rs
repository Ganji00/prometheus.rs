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

//! Canonical XXH3-64 `series_id` hashing.

use xxhash_rust::xxh3::Xxh3;

use crate::COL_NAME;

/// Separator byte matching Prometheus `labels.Hash` (`0xff` never appears in valid UTF-8).
const LABEL_SEP: u8 = 0xff;

/// Computes the canonical 64-bit XXH3 `series_id` for a metric name and label set.
///
/// Labels are canonicalized by:
/// - Including `__name__ = name` if `name` is non-empty.
/// - Dropping labels with empty values (equivalent to absent in Prometheus).
/// - Dropping any label whose key is listed in `ha_replica_labels`.
/// - Sorting remaining `(key, value)` pairs lexicographically by key (deduplicating identical keys
///   by keeping the last occurrence if callers pass unsorted duplicates).
pub fn compute_series_id<'a, I>(name: &str, labels: I, ha_replica_labels: &[String]) -> u64
where
    I: IntoIterator<Item = (&'a str, &'a str)>,
{
    let mut pairs: Vec<(&str, &str)> = Vec::new();
    if !name.is_empty() {
        pairs.push((COL_NAME, name));
    }
    for (k, v) in labels {
        if k.is_empty() || k == COL_NAME {
            // Empty keys are invalid; `__name__` is supplied explicitly via `name`.
            continue;
        }
        if ha_replica_labels.iter().any(|r| r == k) {
            continue;
        }
        pairs.push((k, v));
    }
    pairs.sort_by(|a, b| a.0.cmp(b.0));

    let mut hasher = Xxh3::new();
    let sep = [LABEL_SEP];
    for i in 0..pairs.len() {
        // If duplicate keys were supplied, skip earlier occurrences so last write wins.
        if i + 1 < pairs.len() && pairs[i].0 == pairs[i + 1].0 {
            continue;
        }
        let (k, v) = pairs[i];
        if v.is_empty() {
            continue;
        }
        hasher.update(k.as_bytes());
        hasher.update(&sep);
        hasher.update(v.as_bytes());
        hasher.update(&sep);
    }
    hasher.digest()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn order_independent_and_strips_ha_and_empty_labels() {
        let ha = vec!["replica".to_owned()];
        let id_a = compute_series_id(
            "http_requests_total",
            [
                ("pod", "p-1"),
                ("job", "api"),
                ("replica", "prom-0"),
                ("empty", ""),
            ],
            &ha,
        );
        let id_b = compute_series_id(
            "http_requests_total",
            [("job", "api"), ("replica", "prom-1"), ("pod", "p-1")],
            &ha,
        );
        assert_eq!(id_a, id_b);
    }

    #[test]
    fn separator_prevents_boundary_collisions() {
        let id_a = compute_series_id("m", [("a", "bc")], &[]);
        let id_b = compute_series_id("m", [("ab", "c")], &[]);
        assert_ne!(id_a, id_b);
    }

    #[test]
    fn duplicate_keys_last_write_wins_and_name_in_labels_ignored() {
        let id_cleared = compute_series_id("m", [("job", "api"), ("job", "")], &[]);
        let id_absent = compute_series_id("m", [("", "ignored"), ("__name__", "other")], &[]);
        assert_eq!(id_cleared, id_absent);

        let id_overwritten = compute_series_id("m", [("job", "old"), ("job", "new")], &[]);
        let id_new = compute_series_id("m", [("job", "new")], &[]);
        assert_eq!(id_overwritten, id_new);
    }
}
