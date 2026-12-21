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
use crate::pending_labels::sort_keep_last;

/// Separator byte matching Prometheus `labels.Hash` (`0xff` never appears in valid UTF-8).
const LABEL_SEP: u8 = 0xff;

/// Computes the canonical 64-bit XXH3 `series_id` for a metric name and label set.
///
/// Labels are canonicalized by:
/// - Including `__name__ = name` if `name` is non-empty.
/// - Dropping labels with empty values (equivalent to absent in Prometheus).
/// - Sorting remaining `(key, value)` pairs lexicographically by key (deduplicating identical keys
///   by keeping the last occurrence if callers pass unsorted duplicates).
pub fn compute_series_id<'a, I>(name: &str, labels: I) -> u64
where
    I: IntoIterator<Item = (&'a str, &'a str)>,
{
    // Empty keys are invalid; `__name__` is supplied explicitly via `name`.
    let mut pairs: Vec<(&str, &str)> = labels
        .into_iter()
        .filter(|(k, _)| !k.is_empty() && *k != COL_NAME)
        .collect();
    // Drop empty values only after deduplication, because they clear earlier values of the key.
    sort_keep_last(&mut pairs, 0, |(k, _)| k);
    hash_sorted_labels(name, pairs.into_iter().filter(|(_, v)| !v.is_empty()))
}

/// Hashes `name` and `labels` like [`compute_series_id`] without allocating.
///
/// `labels` must be sorted by unique key and contain no empty keys, empty values, or `__name__`.
pub(crate) fn hash_sorted_labels<'a>(
    name: &str,
    labels: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> u64 {
    let mut hasher = Xxh3::new();
    let mut update = |k: &str, v: &str| {
        hasher.update(k.as_bytes());
        hasher.update(&[LABEL_SEP]);
        hasher.update(v.as_bytes());
        hasher.update(&[LABEL_SEP]);
    };
    // `__name__` is hashed at its sorted position, after keys such as `Zone`.
    let mut name = Some(name).filter(|name| !name.is_empty());
    for (k, v) in labels {
        if k > COL_NAME
            && let Some(name) = name.take()
        {
            update(COL_NAME, name);
        }
        update(k, v);
    }
    if let Some(name) = name {
        update(COL_NAME, name);
    }
    hasher.digest()
}

#[cfg(test)]
mod tests {
    use xxhash_rust::xxh3::xxh3_64;

    use super::*;

    #[test]
    fn hashes_name_at_its_sorted_position() {
        assert_eq!(
            compute_series_id("m", [("job", "api"), ("Zone", "a")]),
            xxh3_64(b"Zone\xffa\xff__name__\xffm\xffjob\xffapi\xff")
        );
        assert_eq!(
            compute_series_id("m", [("Zone", "a")]),
            xxh3_64(b"Zone\xffa\xff__name__\xffm\xff")
        );
        assert_eq!(
            compute_series_id("", [("job", "api")]),
            xxh3_64(b"job\xffapi\xff")
        );
    }

    #[test]
    fn order_independent_and_drops_empty_labels() {
        let id_a = compute_series_id(
            "http_requests_total",
            [("pod", "p-1"), ("job", "api"), ("empty", "")],
        );
        let id_b = compute_series_id("http_requests_total", [("job", "api"), ("pod", "p-1")]);
        assert_eq!(id_a, id_b);
    }

    #[test]
    fn separator_prevents_boundary_collisions() {
        let id_a = compute_series_id("m", [("a", "bc")]);
        let id_b = compute_series_id("m", [("ab", "c")]);
        assert_ne!(id_a, id_b);
    }

    #[test]
    fn duplicate_keys_last_write_wins_and_name_in_labels_ignored() {
        let id_cleared = compute_series_id("m", [("job", "api"), ("job", "")]);
        let id_absent = compute_series_id("m", [("", "ignored"), ("__name__", "other")]);
        assert_eq!(id_cleared, id_absent);

        let id_overwritten = compute_series_id("m", [("job", "old"), ("job", "new")]);
        let id_new = compute_series_id("m", [("job", "new")]);
        assert_eq!(id_overwritten, id_new);
    }
}
