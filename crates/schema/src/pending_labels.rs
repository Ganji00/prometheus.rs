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

//! Names and labels of the series pushed to a builder but not yet written to Arrow.
//!
//! Rows can only be written once every series is known, because they are sorted first.

use std::collections::HashMap;

use crate::COL_NAME;

/// Metric names and label sets of pending series, with all text in one buffer.
#[derive(Debug, Default)]
pub(crate) struct PendingLabels {
    text: String,
    labels: Vec<LabelSpan>,
    /// Position of each hot label within its series' labels, `None` when absent.
    hot: Vec<Option<usize>>,
    series: Vec<SeriesSpan>,
    /// Reused by `push` to rewrite the text of a series with dropped labels.
    scratch: String,
}

/// One label in `PendingLabels::text`: the key directly followed by the value.
#[derive(Debug, Clone, Copy)]
struct LabelSpan {
    start: usize,
    key_end: usize,
    end: usize,
}

impl LabelSpan {
    fn key(self, text: &str) -> &str {
        &text[self.start..self.key_end]
    }

    fn value(self, text: &str) -> &str {
        &text[self.key_end..self.end]
    }
}

/// Where one series starts and ends in each `PendingLabels` buffer.
#[derive(Debug)]
struct SeriesSpan {
    name: (usize, usize),
    labels: (usize, usize),
    hot: (usize, usize),
}

impl PendingLabels {
    /// Stores a series and returns its index.
    ///
    /// Labels are sorted by key. The last value of a repeated key wins, and labels whose final value
    /// is empty are dropped, as are empty keys and `__name__`.
    pub(crate) fn push<'a>(
        &mut self,
        name: &str,
        labels: impl IntoIterator<Item = (&'a str, &'a str)>,
        hot_labels: &[String],
    ) -> usize {
        let name_start = self.text.len();
        self.text.push_str(name);
        let name_end = self.text.len();

        let first = self.labels.len();
        for (key, value) in labels {
            if key.is_empty() || key == COL_NAME {
                continue;
            }
            let start = self.text.len();
            self.text.push_str(key);
            let key_end = self.text.len();
            self.text.push_str(value);
            self.labels.push(LabelSpan {
                start,
                key_end,
                end: self.text.len(),
            });
        }
        let num_pushed = self.labels.len();
        let text = self.text.as_str();
        sort_keep_last(&mut self.labels, first, |label| label.key(text));
        // Empty values only go after deduplication, because they clear earlier values of the key.
        let mut kept = first;
        for i in first..self.labels.len() {
            let label = self.labels[i];
            if !label.value(text).is_empty() {
                self.labels[kept] = label;
                kept += 1;
            }
        }
        self.labels.truncate(kept);
        if kept < num_pushed {
            // Rewrite the text of this series, so that dropped labels do not stay in memory.
            self.scratch.clear();
            for label in &mut self.labels[first..] {
                let start = name_end + self.scratch.len();
                self.scratch.push_str(&text[label.start..label.end]);
                *label = LabelSpan {
                    start,
                    key_end: start + (label.key_end - label.start),
                    end: name_end + self.scratch.len(),
                };
            }
            self.text.truncate(name_end);
            self.text.push_str(&self.scratch);
        }

        let text = self.text.as_str();
        let hot_start = self.hot.len();
        let labels = &self.labels[first..];
        self.hot.extend(hot_labels.iter().map(|hot| {
            labels
                .binary_search_by(|label| label.key(text).cmp(hot))
                .ok()
        }));

        self.series.push(SeriesSpan {
            name: (name_start, name_end),
            labels: (first, kept),
            hot: (hot_start, self.hot.len()),
        });
        self.series.len() - 1
    }

    /// Returns the number of series.
    pub(crate) fn len(&self) -> usize {
        self.series.len()
    }

    /// Returns all series sorted by name, then by hot label values, then by `series_ids`.
    pub(crate) fn sort(&self, series_ids: &[u64]) -> Vec<usize> {
        // Names and hot values repeat a lot and often share long prefixes. Replace them by their rank
        // first, so that sorting the series only compares integers.
        let num_hot = self.hot.len().checked_div(self.len()).unwrap_or(0);
        let width = 1 + num_hot;
        let mut keys = vec![0u32; self.len() * width];
        rank(
            (0..self.len()).map(|s| Some(self.name(s))),
            &mut keys,
            width,
            0,
        );
        for i in 0..num_hot {
            let values = (0..self.len()).map(|s| self.labels(s).hot_value(i));
            rank(values, &mut keys, width, 1 + i);
        }
        let key = |series: usize| &keys[series * width..][..width];
        let mut order: Vec<usize> = (0..self.len()).collect();
        order.sort_unstable_by(|&a, &b| {
            key(a)
                .cmp(key(b))
                .then_with(|| series_ids[a].cmp(&series_ids[b]))
        });
        order
    }

    /// Returns the metric name of `series`.
    pub(crate) fn name(&self, series: usize) -> &str {
        let (start, end) = self.series[series].name;
        &self.text[start..end]
    }

    /// Returns the labels of `series`.
    pub(crate) fn labels(&self, series: usize) -> LabelSet<'_> {
        let span = &self.series[series];
        LabelSet {
            text: &self.text,
            labels: &self.labels[span.labels.0..span.labels.1],
            hot: &self.hot[span.hot.0..span.hot.1],
        }
    }
}

/// Labels of one series (excluding `__name__`): non-empty values, sorted by unique key.
#[derive(Debug, Clone, Copy)]
pub(crate) struct LabelSet<'a> {
    text: &'a str,
    labels: &'a [LabelSpan],
    hot: &'a [Option<usize>],
}

impl<'a> LabelSet<'a> {
    /// Iterates over all `(key, value)` pairs in key order.
    pub(crate) fn iter(self) -> impl Iterator<Item = (&'a str, &'a str)> {
        self.labels
            .iter()
            .map(move |label| (label.key(self.text), label.value(self.text)))
    }

    /// Iterates over the keys in order.
    pub(crate) fn names(self) -> impl Iterator<Item = &'a str> {
        self.labels.iter().map(move |label| label.key(self.text))
    }

    /// Returns `true` if both sets have the same keys.
    pub(crate) fn same_names(self, other: Self) -> bool {
        // Chunks of one series borrow the same labels.
        std::ptr::eq(self.labels, other.labels) || self.names().eq(other.names())
    }

    /// Iterates over the hot label values in configured order, `None` when absent.
    pub(crate) fn hot_values(self) -> impl Iterator<Item = Option<&'a str>> {
        (0..self.hot.len()).map(move |i| self.hot_value(i))
    }

    /// Returns the value of the `i`th configured hot label.
    pub(crate) fn hot_value(self, i: usize) -> Option<&'a str> {
        self.hot[i].map(|label| self.labels[label].value(self.text))
    }

    /// Iterates over `(position, value)` of the labels that are not hot.
    pub(crate) fn residual(self) -> impl Iterator<Item = (usize, &'a str)> {
        self.labels
            .iter()
            .enumerate()
            .filter(move |(i, _)| !self.hot.contains(&Some(*i)))
            .map(move |(i, label)| (i, label.value(self.text)))
    }

    /// Returns `true` if any hot labels are configured, whether or not this set has them.
    pub(crate) fn is_shredded(&self) -> bool {
        !self.hot.is_empty()
    }

    /// Returns `true` if every label is hot.
    pub(crate) fn all_hot(&self) -> bool {
        self.hot.iter().flatten().count() == self.labels.len()
    }
}

/// Writes the rank of each value among all distinct ones to column `column` of `keys`, which has `width`
/// columns.
fn rank<'a>(
    values: impl Iterator<Item = Option<&'a str>>,
    keys: &mut [u32],
    width: usize,
    column: usize,
) {
    let mut ids: HashMap<Option<&str>, u32> = HashMap::new();
    let mut distinct = Vec::new();
    let mut previous = None;
    for (key, value) in keys.chunks_exact_mut(width).zip(values) {
        // Neighbours often have the same value, so skip hashing then.
        let id = match previous {
            Some((previous, id)) if previous == value => id,
            _ => *ids.entry(value).or_insert_with(|| {
                distinct.push(value);
                distinct.len() as u32 - 1
            }),
        };
        previous = Some((value, id));
        key[column] = id;
    }
    let mut sorted: Vec<usize> = (0..distinct.len()).collect();
    sorted.sort_unstable_by_key(|&id| distinct[id]);
    let mut ranks = vec![0; distinct.len()];
    for (rank, id) in (0..).zip(sorted) {
        ranks[id] = rank;
    }
    for key in keys.chunks_exact_mut(width) {
        key[column] = ranks[key[column] as usize];
    }
}

/// Sorts `items[start..]` by `key`, keeping the last item of each run of equal keys.
pub(crate) fn sort_keep_last<T: Copy, K: Ord>(
    items: &mut Vec<T>,
    start: usize,
    key: impl Fn(T) -> K,
) {
    let tail = &mut items[start..];
    if tail.is_sorted_by(|a, b| key(*a) < key(*b)) {
        return;
    }
    tail.sort_by_key(|item| key(*item));
    let mut kept = 0;
    for read in 0..tail.len() {
        if kept > 0 && key(tail[kept - 1]) == key(tail[read]) {
            tail[kept - 1] = tail[read];
        } else {
            tail[kept] = tail[read];
            kept += 1;
        }
    }
    items.truncate(start + kept);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonicalizes_each_series_independently() {
        let hot = ["job".to_owned(), "pod".to_owned()];
        let mut pending = PendingLabels::default();
        let a = pending.push(
            "a",
            [
                ("pod", "p-1"),
                ("job", "old"),
                ("", "no key"),
                ("__name__", "ignored"),
                ("cleared", "x"),
                ("job", "new"),
                ("cleared", ""),
                ("handler", "/"),
            ],
            &hot,
        );
        let b = pending.push("b", [("empty", ""), ("pod", "p-2")], &hot);
        let c = pending.push("c", [], &hot);

        // Text of dropped labels is not kept.
        assert_eq!(pending.text, "ahandler/jobnewpodp-1bpodp-2c");

        assert_eq!(
            [pending.name(a), pending.name(b), pending.name(c)],
            ["a", "b", "c"]
        );
        assert_eq!(
            pending.labels(a).iter().collect::<Vec<_>>(),
            [("handler", "/"), ("job", "new"), ("pod", "p-1")]
        );
        assert_eq!(
            pending.labels(a).hot_values().collect::<Vec<_>>(),
            [Some("new"), Some("p-1")]
        );
        assert_eq!(pending.labels(a).residual().collect::<Vec<_>>(), [(0, "/")]);
        assert!(!pending.labels(a).all_hot());

        assert_eq!(
            pending.labels(b).iter().collect::<Vec<_>>(),
            [("pod", "p-2")]
        );
        assert_eq!(
            pending.labels(b).hot_values().collect::<Vec<_>>(),
            [None, Some("p-2")]
        );
        assert!(pending.labels(b).all_hot());
        assert_eq!(pending.labels(c).iter().count(), 0);
    }

    #[test]
    fn sort_keep_last_only_touches_items_from_start() {
        // The prefix is unsorted, repeats a key, and ends with a key that the tail also has.
        let prefix = [(9, 'x'), (9, 'y'), (1, 'z')];
        let sorted = |tail: &[(i32, char)]| {
            let mut items = [&prefix, tail].concat();
            sort_keep_last(&mut items, prefix.len(), |(key, _)| key);
            assert_eq!(items[..prefix.len()], prefix);
            items.split_off(prefix.len())
        };

        assert_eq!(sorted(&[]), []);
        assert_eq!(sorted(&[(1, 'a'), (2, 'b')]), [(1, 'a'), (2, 'b')]);
        // Already sorted, but with adjacent duplicates.
        assert_eq!(
            sorted(&[(1, 'a'), (1, 'b'), (2, 'c'), (2, 'd'), (2, 'e')]),
            [(1, 'b'), (2, 'e')]
        );
        assert_eq!(
            sorted(&[(2, 'a'), (1, 'b'), (2, 'c')]),
            [(1, 'b'), (2, 'c')]
        );
    }

    #[test]
    fn sort_keep_last_keeps_the_last_pushed_of_many_duplicates() {
        // Long enough that an unstable sort would reorder equal keys.
        let mut items: Vec<(usize, usize)> = (0..1000).map(|i| (i * 7 % 10, i)).collect();
        sort_keep_last(&mut items, 100, |(key, _)| key);
        assert_eq!(items.len(), 110);
        for (key, item) in items[100..].iter().enumerate() {
            let last = (0..1000).rfind(|i| i * 7 % 10 == key).unwrap();
            assert_eq!(*item, (key, last));
        }
    }
}
