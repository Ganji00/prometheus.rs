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

//! Canonical 64-bit XXH3 series identity hashing.

use xxhash_rust::xxh3::Xxh3;

/// Separator byte between label names, label values, and label pairs.
///
/// `0xff` cannot appear in valid UTF-8 strings, preventing boundary collisions
/// such as `("a", "bc")` versus `("ab", "c")`, matching Prometheus's `labels.Hash`.
const LABEL_HASH_SEP: [u8; 1] = [0xff];

/// Computes the canonical 64-bit XXH3 `series_id` for a series label set.
///
/// Configured HA `replica_labels` (assumed sorted) and labels with empty values
/// are excluded before hashing so duplicate streams from HA collector pairs
/// produce identical `series_id` values.
///
/// The caller passes a reusable `scratch` buffer to avoid per-series heap
/// allocations when input labels arrive unsorted.
pub fn hash_series_labels<'a, I>(
    labels: I,
    replica_labels: &[String],
    scratch: &mut Vec<(&'a str, &'a str)>,
) -> u64
where
    I: IntoIterator<Item = (&'a str, &'a str)>,
{
    scratch.clear();
    let mut is_sorted = true;
    let mut prev_key: Option<&'a str> = None;

    for (k, v) in labels {
        if v.is_empty() || is_replica_label(replica_labels, k) {
            continue;
        }
        if let Some(prev) = prev_key
            && k < prev
        {
            is_sorted = false;
        }
        prev_key = Some(k);
        scratch.push((k, v));
    }

    if !is_sorted {
        scratch.sort_unstable_by(|a, b| a.0.cmp(b.0));
    }

    hash_sorted_labels(scratch.iter().copied())
}

/// Computes the canonical 64-bit XXH3 `series_id` over an already-sorted,
/// replica-filtered label iterator with zero allocations.
pub fn hash_sorted_labels<'a, I>(labels: I) -> u64
where
    I: IntoIterator<Item = (&'a str, &'a str)>,
{
    let mut hasher = Xxh3::new();
    for (k, v) in labels {
        hasher.update(k.as_bytes());
        hasher.update(&LABEL_HASH_SEP);
        hasher.update(v.as_bytes());
        hasher.update(&LABEL_HASH_SEP);
    }
    hasher.digest()
}

/// Checks whether `name` is in the sorted `replica_labels` slice.
#[inline]
pub(crate) fn is_replica_label(sorted_replica_labels: &[String], name: &str) -> bool {
    if sorted_replica_labels.is_empty() {
        return false;
    }
    sorted_replica_labels
        .binary_search_by(|probe| probe.as_str().cmp(name))
        .is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hash_is_order_independent_and_strips_replica_labels() {
        let mut replica = vec!["prometheus_replica".to_owned(), "replica".to_owned()];
        replica.sort();
        let mut scratch = Vec::new();

        let h1 = hash_series_labels(
            [
                ("__name__", "http_requests_total"),
                ("job", "api"),
                ("replica", "a"),
                ("status", "200"),
            ],
            &replica,
            &mut scratch,
        );
        let h2 = hash_series_labels(
            [
                ("status", "200"),
                ("prometheus_replica", "b"),
                ("__name__", "http_requests_total"),
                ("job", "api"),
            ],
            &replica,
            &mut scratch,
        );
        assert_eq!(h1, h2);
    }

    #[test]
    fn hash_ignores_empty_values_and_separates_boundaries() {
        let mut scratch = Vec::new();
        let h_with_empty = hash_series_labels(
            [("__name__", "up"), ("empty", ""), ("job", "a")],
            &[],
            &mut scratch,
        );
        let h_without_empty =
            hash_series_labels([("__name__", "up"), ("job", "a")], &[], &mut scratch);
        assert_eq!(h_with_empty, h_without_empty);

        let h_a = hash_series_labels([("a", "bc")], &[], &mut scratch);
        let h_b = hash_series_labels([("ab", "c")], &[], &mut scratch);
        assert_ne!(h_a, h_b);
    }
}
