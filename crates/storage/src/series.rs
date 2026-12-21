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

//! Series registry that maps label sets to small integer indexes.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap};
use std::hash::{BuildHasherDefault, Hasher};
use std::mem;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use prometheus_schema::{COL_NAME, compute_series_id};

use crate::budget::{Budget, Exceeded};
use crate::{Error, Result};

/// Cheap, copyable handle to a series registered with
/// [`MemTable::register`](crate::MemTable::register).
///
/// Valid until the table evicts the series, see
/// [`Limits::series_idle_timeout`](crate::Limits::series_idle_timeout). Stale references and those of
/// other tables are rejected, never mistaken for another series.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SeriesRef {
    pub(crate) table: u32,
    pub(crate) index: u32,
    /// State of the slot when the reference was issued.
    pub(crate) state: u32,
}

/// Borrowed label set in canonical form: non-empty values, sorted by unique key, no `__name__`.
#[derive(Debug)]
pub(crate) struct CanonicalLabels<'n, 'l> {
    name: &'n str,
    labels: Vec<(&'l str, &'l str)>,
    series_id: u64,
}

impl<'n, 'l> CanonicalLabels<'n, 'l> {
    /// Applies the rules of `SeriesBatchBuilder::push`: the last value of a repeated key wins,
    /// and empty values remove the label.
    pub(crate) fn new(
        name: &'n str,
        labels: impl IntoIterator<Item = (&'l str, &'l str)>,
    ) -> Result<Self> {
        if name.is_empty() {
            return Err(Error::EmptyMetricName);
        }
        let input = labels.into_iter();
        // `filter` hides the length from `collect`, so reserve up front.
        let mut labels = Vec::with_capacity(input.size_hint().0);
        labels.extend(input.filter(|(key, _)| !key.is_empty() && *key != COL_NAME));
        if !labels.is_sorted_by(|a, b| a.0 < b.0) {
            labels.sort_by_key(|(key, _)| *key);
            labels.dedup_by(|next, kept| {
                let repeated = next.0 == kept.0;
                if repeated {
                    kept.1 = next.1;
                }
                repeated
            });
        }
        // Only after deduplication, because an empty value clears earlier values of the key.
        labels.retain(|(_, value)| !value.is_empty());
        let series_id = compute_series_id(name, labels.iter().copied());
        Ok(Self {
            name,
            labels,
            series_id,
        })
    }

    /// Returns the name, then each key and value.
    fn parts(&self) -> impl Iterator<Item = &str> {
        let labels = self.labels.iter().flat_map(|&(k, v)| [k, v]);
        std::iter::once(self.name).chain(labels)
    }

    /// Returns the length of all parts together.
    fn text_len(&self) -> usize {
        self.parts().map(str::len).sum()
    }

    /// Returns the memory that [`SeriesLabels::new`] will use, or an error if the text is too long.
    fn owned_bytes(&self) -> Result<usize> {
        let text_len = self.text_len();
        if u32::try_from(text_len).is_err() {
            return Err(Error::LimitExceeded("label set size"));
        }
        Ok(SeriesLabels::size(text_len, 1 + 2 * self.labels.len()))
    }
}

/// Owned canonical label set, with all strings back to back in one allocation.
#[derive(Debug)]
pub(crate) struct SeriesLabels {
    text: Box<str>,
    /// End offsets in `text` of the metric name, then of each key and value.
    ends: Box<[u32]>,
}

impl SeriesLabels {
    /// Copies labels for which [`CanonicalLabels::owned_bytes`] has succeeded.
    fn new(canonical: &CanonicalLabels<'_, '_>) -> Self {
        let mut text = String::with_capacity(canonical.text_len());
        let mut ends = Vec::with_capacity(1 + 2 * canonical.labels.len());
        for part in canonical.parts() {
            text.push_str(part);
            ends.push(text.len() as u32);
        }
        Self {
            text: text.into_boxed_str(),
            ends: ends.into_boxed_slice(),
        }
    }

    pub(crate) fn name(&self) -> &str {
        &self.text[..self.ends[0] as usize]
    }

    /// Iterates over `(key, value)` pairs in key order.
    pub(crate) fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        let mut start = self.ends[0] as usize;
        self.ends[1..]
            .as_chunks()
            .0
            .iter()
            .map(move |&[key_end, end]| {
                let (key_end, end) = (key_end as usize, end as usize);
                let label = (&self.text[start..key_end], &self.text[key_end..end]);
                start = end;
                label
            })
    }

    /// Returns the memory of this label set.
    fn bytes(&self) -> usize {
        Self::size(self.text.len(), self.ends.len())
    }

    fn size(text_len: usize, num_ends: usize) -> usize {
        text_len + num_ends * size_of::<u32>() + LABELS_OVERHEAD_BYTES
    }

    fn matches(&self, other: &CanonicalLabels<'_, '_>) -> bool {
        self.name() == other.name && self.iter().eq(other.labels.iter().copied())
    }
}

/// Upper bound on what a label set costs besides its text and offsets: 48 bytes for the `Arc`, plus
/// allocator rounding.
const LABELS_OVERHEAD_BYTES: usize = 96;

/// Upper bound on what a slot costs across all collections of the registry.
///
/// That is up to 96 bytes in `slots`, 117 in `by_id`, 8 in `states`, and 12 each in `free` and
/// `retired`. The sizes are for the worst moment, when a collection has just grown and its old
/// allocation still exists. Free slots are charged too, until [`SeriesRegistry::shrink`] removes them.
const SLOT_BYTES: usize = 256;

/// The part of [`SLOT_BYTES`] that is for the slot's state, which is never freed.
const STATE_BYTES: usize = 8;

/// Set in a slot's state while its series is retired. The other bits count how often the slot was
/// freed.
const RETIRED: u32 = 1;

/// State of every slot, readable without a lock.
///
/// A reference is valid while the state of its slot is the one it was issued with. States outlive their
/// slots, so that old references stay invalid when a slot is removed and added again.
#[derive(Debug)]
pub(crate) struct SlotStates {
    /// Each bucket is twice as long as the one before, so growing never moves a state.
    buckets: [OnceLock<Box<[AtomicU32]>>; 27],
}

impl SlotStates {
    const FIRST_BUCKET_LEN: u64 = 64;

    fn new() -> Self {
        Self {
            buckets: [const { OnceLock::new() }; 27],
        }
    }

    /// Returns the bucket of a slot and the position in it.
    #[inline]
    fn locate(index: u32) -> (usize, usize) {
        let n = u64::from(index) + Self::FIRST_BUCKET_LEN;
        let bucket = n.ilog2() - Self::FIRST_BUCKET_LEN.ilog2();
        let offset = n - (Self::FIRST_BUCKET_LEN << bucket);
        (bucket as usize, offset as usize)
    }

    fn allocate(&self, index: u32) {
        let (bucket, _) = Self::locate(index);
        self.buckets[bucket].get_or_init(|| {
            let len = Self::FIRST_BUCKET_LEN << bucket;
            (0..len).map(|_| AtomicU32::new(0)).collect()
        });
    }

    #[inline]
    fn slot(&self, index: u32) -> &AtomicU32 {
        let (bucket, offset) = Self::locate(index);
        let bucket = self.buckets[bucket].get();
        &bucket.expect("slots have a state before they are used")[offset]
    }

    /// Returns the state of an allocated slot.
    #[inline]
    pub(crate) fn get(&self, index: u32) -> u32 {
        // Relaxed is enough, because the log lock orders retiring series with starting appenders.
        self.slot(index).load(Ordering::Relaxed)
    }

    /// Changes a state. Callers hold the registry exclusively, so updates do not race.
    fn set(&self, index: u32, state: u32) {
        self.slot(index).store(state, Ordering::Relaxed);
    }
}

#[derive(Debug)]
struct Slot {
    /// `None` while the slot is free.
    labels: Option<Arc<SeriesLabels>>,
    series_id: u64,
    /// Last time the series was registered or had samples, in milliseconds of the table's clock.
    last_used: AtomicU64,
}

impl Slot {
    fn touch(&self, now_ms: u64) {
        // Usually nothing changes, and loading is cheaper than `fetch_max`.
        if self.last_used.load(Ordering::Relaxed) < now_ms {
            self.last_used.fetch_max(now_ms, Ordering::Relaxed);
        }
    }
}

/// Series in numbered slots, indexed by `series_id`.
///
/// Evicting a series takes two steps. Retiring it makes references stop working, but the labels stay,
/// and registering the series again revives it. Its slot is freed later, once nothing can refer to it
/// anymore.
#[derive(Debug)]
pub(crate) struct SeriesRegistry {
    by_id: HashMap<u64, u32, BuildHasherDefault<SeriesIdHasher>>,
    slots: Vec<Slot>,
    states: Arc<SlotStates>,
    /// Number of slots that have a state, including removed ones.
    num_states: usize,
    /// Free slots. The lowest is reused first, so that the last ones stay free and can be removed.
    free: BinaryHeap<Reverse<u32>>,
    /// Slots that were retired together. Some may have been revived since.
    retired: Vec<u32>,
    /// Last, so that it is dropped after everything that it counts is freed.
    budget: Budget,
}

impl SeriesRegistry {
    pub(crate) fn new(budget: Budget) -> Self {
        Self {
            by_id: HashMap::default(),
            slots: Vec::new(),
            states: Arc::new(SlotStates::new()),
            num_states: 0,
            free: BinaryHeap::new(),
            retired: Vec::new(),
            budget,
        }
    }

    pub(crate) fn states(&self) -> &Arc<SlotStates> {
        &self.states
    }

    /// Returns the slot and state of a registered series, unless it is retired.
    pub(crate) fn get(
        &self,
        labels: &CanonicalLabels<'_, '_>,
        now_ms: u64,
    ) -> Result<Option<(u32, u32)>> {
        let Some(index) = self.find(labels)? else {
            return Ok(None);
        };
        let state = self.states.get(index);
        if state & RETIRED != 0 {
            return Ok(None);
        }
        self.slots[index as usize].touch(now_ms);
        Ok(Some((index, state)))
    }

    /// Returns the slot and state of a series, adding or reviving it if necessary.
    pub(crate) fn get_or_insert(
        &mut self,
        labels: &CanonicalLabels<'_, '_>,
        now_ms: u64,
    ) -> Result<(u32, u32)> {
        let index = match self.find(labels)? {
            Some(index) => index,
            None => self.insert(labels)?,
        };
        self.slots[index as usize].touch(now_ms);
        let state = self.states.get(index) & !RETIRED;
        self.states.set(index, state);
        Ok((index, state))
    }

    fn find(&self, labels: &CanonicalLabels<'_, '_>) -> Result<Option<u32>> {
        let Some(&index) = self.by_id.get(&labels.series_id) else {
            return Ok(None);
        };
        if self.labels(index).matches(labels) {
            Ok(Some(index))
        } else {
            Err(Error::SeriesIdCollision {
                name: labels.name.to_owned(),
                series_id: labels.series_id,
            })
        }
    }

    fn insert(&mut self, labels: &CanonicalLabels<'_, '_>) -> Result<u32> {
        let slot_bytes = if !self.free.is_empty() {
            0
        } else if self.slots.len() < self.num_states {
            SLOT_BYTES - STATE_BYTES
        } else {
            SLOT_BYTES
        };
        if self.free.is_empty() && self.slots.len() >= u32::MAX as usize {
            return Err(Error::LimitExceeded("number of series"));
        }
        // Reserve before copying the labels, so that a full table rejects series without allocating.
        self.budget
            .reserve(labels.owned_bytes()? + slot_bytes)
            .map_err(|exceeded| match exceeded {
                Exceeded::Own => Error::SeriesFull,
                Exceeded::Parent => Error::TotalFull,
            })?;
        let slot = Slot {
            labels: Some(Arc::new(SeriesLabels::new(labels))),
            series_id: labels.series_id,
            last_used: AtomicU64::new(0),
        };
        let index = if let Some(Reverse(index)) = self.free.pop() {
            self.slots[index as usize] = slot;
            index
        } else {
            let index = self.slots.len() as u32;
            self.states.allocate(index);
            self.slots.push(slot);
            self.num_states = self.num_states.max(self.slots.len());
            index
        };
        self.by_id.insert(labels.series_id, index);
        Ok(index)
    }

    /// Records that series had samples at `now_ms`.
    pub(crate) fn touch(&self, indexes: impl Iterator<Item = u32>, now_ms: u64) {
        for index in indexes {
            self.slots[index as usize].touch(now_ms);
        }
    }

    /// Returns true if there are retired slots that still have to be freed.
    pub(crate) fn has_retired(&self) -> bool {
        !self.retired.is_empty()
    }

    /// Retires series that had been idle for `idle_timeout` at `now_ms`. Returns true if there are any.
    pub(crate) fn retire_idle(&mut self, now_ms: u64, idle_timeout: Duration) -> bool {
        debug_assert!(!self.has_retired());
        for (slot, index) in self.slots.iter_mut().zip(0..) {
            let idle_ms = now_ms.saturating_sub(*slot.last_used.get_mut());
            if slot.labels.is_some() && Duration::from_millis(idle_ms) >= idle_timeout {
                self.states.set(index, self.states.get(index) | RETIRED);
                self.retired.push(index);
            }
        }
        self.has_retired()
    }

    /// Frees all retired slots that have not been revived, and shrinks the registry if few are left.
    ///
    /// Nothing may hold samples from before the slots were retired.
    pub(crate) fn free_retired(&mut self) {
        for index in mem::take(&mut self.retired) {
            let state = self.states.get(index);
            if state & RETIRED == 0 {
                continue;
            }
            let slot = &mut self.slots[index as usize];
            if let Some(labels) = slot.labels.take() {
                let bytes = labels.bytes();
                drop(labels);
                self.budget.release(bytes);
                self.by_id.remove(&slot.series_id);
                // The new state invalidates all references to the slot.
                self.states.set(index, (state & !RETIRED).wrapping_add(2));
                self.free.push(Reverse(index));
            }
        }
        self.shrink();
    }

    /// Removes the free slots at the end if they are at least half of all slots.
    ///
    /// Waiting for half of them keeps the cost of moving the others low compared to the evictions
    /// that led to it.
    fn shrink(&mut self) {
        let last_used = self.slots.iter().rposition(|slot| slot.labels.is_some());
        let len = last_used.map_or(0, |last| last + 1);
        let removed = self.slots.len() - len;
        if removed == 0 || removed < len {
            return;
        }
        self.slots.truncate(len);
        self.slots.shrink_to_fit();
        self.free.retain(|&Reverse(index)| (index as usize) < len);
        self.free.shrink_to_fit();
        self.by_id.shrink_to_fit();
        self.budget.release(removed * (SLOT_BYTES - STATE_BYTES));
    }

    /// Returns the memory held by the registry, never more than the limit.
    pub(crate) fn bytes(&self) -> usize {
        self.budget.used()
    }

    /// Returns true if there are no series. Free slots may remain.
    pub(crate) fn is_empty(&self) -> bool {
        self.by_id.is_empty()
    }

    /// Returns the number of slots, including free ones.
    pub(crate) fn num_slots(&self) -> usize {
        self.slots.len()
    }

    /// Returns the labels of a slot that is not free.
    pub(crate) fn labels(&self, index: u32) -> &Arc<SeriesLabels> {
        let labels = &self.slots[index as usize].labels;
        labels.as_ref().expect("slot is in use")
    }
}

/// Passes `series_id` through, because it already is a hash.
#[derive(Debug, Default)]
struct SeriesIdHasher(u64);

impl Hasher for SeriesIdHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, _bytes: &[u8]) {
        unreachable!("series ids are hashed with `write_u64`");
    }

    fn write_u64(&mut self, series_id: u64) {
        self.0 = series_id;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonicalizes_like_the_schema() {
        let raw = [
            ("pod", "p-1"),
            ("job", "old"),
            ("", "no key"),
            ("__name__", "ignored"),
            ("cleared", "x"),
            ("job", "new"),
            ("cleared", ""),
        ];
        let canonical = CanonicalLabels::new("up", raw).unwrap();
        assert_eq!(canonical.series_id, compute_series_id("up", raw));

        let owned = SeriesLabels::new(&canonical);
        assert_eq!(owned.bytes(), canonical.owned_bytes().unwrap());
        assert_eq!(owned.name(), "up");
        assert_eq!(
            owned.iter().collect::<Vec<_>>(),
            [("job", "new"), ("pod", "p-1")]
        );
        assert!(owned.matches(&canonical));
    }

    fn labels(name: &str) -> CanonicalLabels<'_, 'static> {
        CanonicalLabels::new(name, [("job", "api")]).unwrap()
    }

    #[test]
    fn rejects_series_id_collisions() {
        let mut registry = SeriesRegistry::new(Budget::new(usize::MAX, None));
        let a = labels("a");
        let mut b = labels("b");
        b.series_id = a.series_id;

        assert_eq!(registry.get_or_insert(&a, 0).unwrap(), (0, 0));
        assert!(matches!(
            registry.get_or_insert(&b, 0),
            Err(Error::SeriesIdCollision { .. })
        ));
        assert_eq!(registry.num_slots(), 1);
    }

    #[test]
    fn stops_adding_series_at_the_limit() {
        let label_bytes = labels("a").owned_bytes().unwrap();
        let limit = 2 * (label_bytes + SLOT_BYTES);
        let mut registry = SeriesRegistry::new(Budget::new(limit, None));
        registry.get_or_insert(&labels("a"), 0).unwrap();
        registry.get_or_insert(&labels("b"), 0).unwrap();
        assert_eq!(registry.bytes(), limit);

        assert!(matches!(
            registry.get_or_insert(&labels("c"), 0),
            Err(Error::SeriesFull)
        ));
        assert_eq!((registry.num_slots(), registry.bytes()), (2, limit));
        assert_eq!(registry.get_or_insert(&labels("b"), 0).unwrap(), (1, 0));

        // The state of a removed slot stays charged, and only a label set that fits can add it again.
        registry.touch([0].into_iter(), 1_000);
        registry.retire_idle(1_000, Duration::from_secs(1));
        registry.free_retired();
        assert_eq!(registry.num_slots(), 1);
        assert_eq!(
            registry.bytes(),
            limit - label_bytes - (SLOT_BYTES - STATE_BYTES)
        );
        assert!(matches!(
            registry.get_or_insert(&labels("longer"), 0),
            Err(Error::SeriesFull)
        ));
        assert_eq!(registry.get_or_insert(&labels("c"), 0).unwrap(), (1, 2));
        assert_eq!(registry.bytes(), limit);
    }

    /// Evicts all series except those in the slots of `used`.
    fn evict_except(registry: &mut SeriesRegistry, used: &[u32], now_ms: u64) {
        registry.touch(used.iter().copied(), now_ms);
        registry.retire_idle(now_ms, Duration::from_millis(1));
        registry.free_retired();
    }

    #[test]
    fn shrinks_after_a_spike_without_reviving_old_references() {
        let names: Vec<String> = (0..1_000).map(|i| format!("m{i:03}")).collect();
        let label_bytes = labels(&names[0]).owned_bytes().unwrap();
        let mut registry = SeriesRegistry::new(Budget::new(usize::MAX, None));
        let add = |registry: &mut SeriesRegistry, name: usize| {
            registry.get_or_insert(&labels(&names[name]), 0).unwrap()
        };
        for i in 0..1_000 {
            assert_eq!(add(&mut registry, i), (i as u32, 0));
        }
        let peak = registry.bytes();
        assert_eq!(peak, 1_000 * (label_bytes + SLOT_BYTES));

        // Less than half can be removed, so free slots stay charged. The lowest one is reused first.
        evict_except(&mut registry, &[3, 500], 1);
        assert_eq!(registry.num_slots(), 1_000);
        assert_eq!(registry.bytes(), 2 * label_bytes + 1_000 * SLOT_BYTES);
        assert_eq!(add(&mut registry, 7), (0, 2));

        evict_except(&mut registry, &[0, 3], 2);
        assert_eq!(registry.num_slots(), 4);
        assert!(registry.slots.capacity() < 10 && registry.by_id.capacity() < 10);
        assert!(registry.free.capacity() < 10);
        let small = 2 * label_bytes + 4 * SLOT_BYTES + 996 * STATE_BYTES;
        assert_eq!(registry.bytes(), small);
        assert_eq!(registry.get(&labels("m003"), 2).unwrap(), Some((3, 0)));

        // Slots that are added again continue with their old state.
        assert_eq!(add(&mut registry, 10), (1, 2));
        assert_eq!(add(&mut registry, 11), (2, 2));
        assert_eq!(add(&mut registry, 12), (4, 2));
        for i in 0..1_000 {
            add(&mut registry, i);
        }
        assert_eq!(registry.num_slots(), 1_000);
        assert_eq!(registry.bytes(), peak);

        evict_except(&mut registry, &[], 3);
        assert_eq!(registry.num_slots(), 0);
        assert_eq!(registry.bytes(), 1_000 * STATE_BYTES);
    }

    #[test]
    fn evicts_series_after_the_idle_timeout() {
        let timeout = Duration::from_millis(60);
        let mut registry = SeriesRegistry::new(Budget::new(usize::MAX, None));
        registry.get_or_insert(&labels("idle"), 100).unwrap();
        registry.get_or_insert(&labels("busy"), 100).unwrap();
        assert!(!registry.retire_idle(159, timeout));
        registry.touch([1, 1].into_iter(), 150);
        registry.touch([1].into_iter(), 120);

        assert!(registry.retire_idle(160, timeout));
        assert_eq!(registry.get(&labels("idle"), 160).unwrap(), None);
        assert_eq!(registry.get(&labels("busy"), 160).unwrap(), Some((1, 0)));
        // Registering a retired series makes old references work again.
        let revived = registry.get_or_insert(&labels("idle"), 160).unwrap();
        assert_eq!(revived, (0, 0));
        registry.free_retired();
        assert_eq!(registry.get(&labels("idle"), 160).unwrap(), Some((0, 0)));

        registry.touch([1].into_iter(), 200);
        assert!(registry.retire_idle(220, timeout));
        registry.free_retired();
        assert_eq!(registry.get(&labels("idle"), 220).unwrap(), None);
        let reused = registry.get_or_insert(&labels("new"), 220).unwrap();
        assert_eq!(reused, (0, 2));
        assert_eq!(registry.get(&labels("busy"), 220).unwrap(), Some((1, 0)));
    }

    #[test]
    fn locates_every_state_once() {
        let mut expected = (0, 0);
        for index in 0..10_000 {
            assert_eq!(SlotStates::locate(index), expected);
            expected.1 += 1;
            if expected.1 == 64 << expected.0 {
                expected = (expected.0 + 1, 0);
            }
        }
        assert_eq!(SlotStates::locate(u32::MAX), (26, 63));
    }
}
