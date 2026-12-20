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

//! Compact storage for the label sets of pending series.

use crate::COL_NAME;

/// Metric names and label sets of pending series, with all text in one buffer.
#[derive(Debug, Default)]
pub(crate) struct LabelStore {
    text: String,
    labels: Vec<LabelSpan>,
    /// Position of each hot label within its series' labels, `None` when absent.
    hot: Vec<Option<usize>>,
    series: Vec<SeriesSpan>,
}

/// One label in `LabelStore::text`: the key directly followed by the value.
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

/// Where one series starts and ends in each `LabelStore` buffer.
#[derive(Debug)]
struct SeriesSpan {
    name: (usize, usize),
    labels: (usize, usize),
    hot: (usize, usize),
}

impl LabelStore {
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

    /// Returns an upper bound on the Variant metadata and value bytes of this set.
    ///
    /// It counts hot labels and assumes that no other row shares the metadata, so it stays cheap.
    pub(crate) fn max_encoded_len(self) -> usize {
        // Metadata and object each have a header byte, a count and one offset more than labels.
        const PER_SET: usize = 2 * (1 + 4 + 4);
        // Offset of the name, then field ID, offset, header byte and length of the value.
        const PER_LABEL: usize = 4 + (4 + 4 + 1 + 4);
        let text: usize = self.labels.iter().map(|l| l.end - l.start).sum();
        PER_SET + PER_LABEL * self.labels.len() + text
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
        let mut store = LabelStore::default();
        let a = store.push(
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
        let b = store.push("b", [("empty", ""), ("pod", "p-2")], &hot);
        let c = store.push("c", [], &hot);

        assert_eq!(
            [store.name(a), store.name(b), store.name(c)],
            ["a", "b", "c"]
        );
        assert_eq!(
            store.labels(a).iter().collect::<Vec<_>>(),
            [("handler", "/"), ("job", "new"), ("pod", "p-1")]
        );
        assert_eq!(
            store.labels(a).hot_values().collect::<Vec<_>>(),
            [Some("new"), Some("p-1")]
        );
        assert_eq!(store.labels(a).residual().collect::<Vec<_>>(), [(0, "/")]);
        assert!(!store.labels(a).all_hot());

        assert_eq!(store.labels(b).iter().collect::<Vec<_>>(), [("pod", "p-2")]);
        assert_eq!(
            store.labels(b).hot_values().collect::<Vec<_>>(),
            [None, Some("p-2")]
        );
        assert!(store.labels(b).all_hot());
        assert_eq!(store.labels(c).iter().count(), 0);
    }
}
