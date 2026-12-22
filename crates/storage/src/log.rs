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

//! Commit log of an active table and sealed ones, made of fixed-size segments from a bounded budget.

use std::collections::{BTreeMap, VecDeque};
use std::mem;
use std::sync::Arc;

use prometheus_schema::Sample;

use crate::budget::{Budget, Exceeded};
use crate::{Error, Result};

/// Samples per segment. An appender holds at least one segment once it has staged a sample, so this
/// trades the cost of many small appenders against the number of allocations.
pub(crate) const SEGMENT_LEN: usize = 1024;

/// Budget charged per segment: its columns, plus 256 bytes for the `Arc`, the pointers to it, and
/// allocator rounding.
pub(crate) const SEGMENT_BYTES: usize = SEGMENT_LEN * SAMPLE_BYTES + 256;

const SAMPLE_BYTES: usize = size_of::<u32>() + size_of::<i64>() + size_of::<f64>();

/// Up to [`SEGMENT_LEN`] samples in columns of equal length. Never reallocates, and returns its budget
/// when dropped.
///
/// The default value is an unallocated placeholder that holds no budget.
#[derive(Debug, Default)]
pub(crate) struct Segment {
    /// Registry slot of the series of each sample.
    series: Vec<u32>,
    timestamps: Vec<i64>,
    values: Vec<f64>,
    budget: Option<Arc<Budget>>,
}

impl Segment {
    pub(crate) fn new(budget: &Arc<Budget>) -> Result<Self> {
        budget
            .reserve(SEGMENT_BYTES)
            .map_err(|exceeded| match exceeded {
                Exceeded::Own => Error::SamplesFull,
                Exceeded::Parent => Error::TotalFull,
            })?;
        Ok(Self {
            series: Vec::with_capacity(SEGMENT_LEN),
            timestamps: Vec::with_capacity(SEGMENT_LEN),
            values: Vec::with_capacity(SEGMENT_LEN),
            budget: Some(Arc::clone(budget)),
        })
    }

    pub(crate) fn len(&self) -> usize {
        self.series.len()
    }

    /// Returns how many samples still fit.
    #[inline]
    pub(crate) fn room(&self) -> usize {
        SEGMENT_LEN - self.series.len()
    }

    pub(crate) fn series(&self) -> &[u32] {
        &self.series
    }

    pub(crate) fn timestamps(&self) -> &[i64] {
        &self.timestamps
    }

    pub(crate) fn values(&self) -> &[f64] {
        &self.values
    }

    /// Adds a sample to a segment that is not full.
    #[inline]
    pub(crate) fn push(&mut self, series: u32, sample: Sample) {
        debug_assert!(self.budget.is_some() && self.room() > 0);
        self.series.push(series);
        self.timestamps.push(sample.timestamp_ms);
        self.values.push(sample.value);
    }

    /// Adds columns of equal length that fit.
    pub(crate) fn extend(
        &mut self,
        series: impl Iterator<Item = u32>,
        timestamps: &[i64],
        values: &[f64],
    ) {
        debug_assert!(self.budget.is_some() && self.room() >= values.len());
        self.series.extend(series);
        self.timestamps.extend_from_slice(timestamps);
        self.values.extend_from_slice(values);
    }

    /// Moves samples from the front of `other` until this segment is full or `other` is empty.
    fn fill_from(&mut self, other: &mut Self) {
        let fits = other.len().min(self.room());
        self.series.extend(other.series.drain(..fits));
        self.timestamps.extend(other.timestamps.drain(..fits));
        self.values.extend(other.values.drain(..fits));
    }

    /// Copies all samples of `other`, which must fit, in front of the ones in this segment.
    fn prepend(&mut self, other: &Self) {
        debug_assert!(self.budget.is_some() && self.room() >= other.len());
        self.series.extend_from_slice(&other.series);
        self.series.rotate_right(other.len());
        self.timestamps.extend_from_slice(&other.timestamps);
        self.timestamps.rotate_right(other.len());
        self.values.extend_from_slice(&other.values);
        self.values.rotate_right(other.len());
    }
}

impl Drop for Segment {
    fn drop(&mut self) {
        if let Some(budget) = self.budget.take() {
            // Free the columns before others can use the budget.
            drop(mem::take(self));
            budget.release(SEGMENT_BYTES);
        }
    }
}

/// Samples in commit order, with consecutive ids between tables.
#[derive(Debug, Clone)]
pub(crate) struct Table {
    id: u64,
    /// Time when the table became active.
    started_ms: u64,
    /// Every segment has samples, and any two neighbors have more than [`SEGMENT_LEN`] together. So
    /// no matter how snapshots and commits overlap, segments are at least half full on average, except
    /// for a single one.
    segments: Vec<Arc<Segment>>,
    len: usize,
}

impl Table {
    fn new(id: u64, started_ms: u64) -> Self {
        Self {
            id,
            started_ms,
            segments: Vec::new(),
            len: 0,
        }
    }

    pub(crate) fn id(&self) -> u64 {
        self.id
    }

    /// Returns the number of samples.
    pub(crate) fn len(&self) -> usize {
        self.len
    }

    pub(crate) fn segments(&self) -> impl Iterator<Item = &Segment> {
        self.segments.iter().map(Arc::as_ref)
    }

    /// Appends the samples of `segment`, without allocating any segment.
    ///
    /// The table either copies the samples or keeps `segment` itself. What is left in `segment` can be
    /// dropped after releasing the log.
    fn append(&mut self, segment: &mut Segment) {
        if segment.len() == 0 {
            return;
        }
        self.len += segment.len();
        if let Some(last) = self.segments.last_mut() {
            if let Some(last) = Arc::get_mut(last) {
                last.fill_from(segment);
            } else if last.len() <= segment.room() {
                // A snapshot shares the last segment, so it cannot change. Replace it instead of
                // leaving it partly filled, or frequent snapshots would use up the budget.
                segment.prepend(last);
                *last = Arc::new(mem::take(segment));
            }
        }
        if segment.len() > 0 {
            self.segments.push(Arc::new(mem::take(segment)));
        }
    }
}

#[derive(Debug)]
struct QueuedTable {
    table: Arc<Table>,
    /// When the table was sealed.
    sealed_ms: u64,
    /// Set while a [`SealedTable`](crate::SealedTable) exists for it.
    claimed: bool,
}

/// All committed samples, and who may still refer to them.
#[derive(Debug)]
pub(crate) struct Log {
    max_table_len: usize,
    /// The table that commits write to.
    active: Table,
    /// Sealed tables that have not been flushed, oldest first.
    sealed: VecDeque<QueuedTable>,
    /// Number of running snapshots by the id of the oldest table they hold.
    snapshots: BTreeMap<u64, usize>,
    /// Number of calls to [`start_epoch`](Self::start_epoch).
    epoch: u64,
    /// Running appenders that started in this epoch.
    appenders: usize,
    /// Running appenders that started in the previous epoch. There are no older ones.
    old_appenders: usize,
    /// Last table that can hold samples from before this epoch. `None` while that is unknown, because
    /// there are old appenders.
    last_old_table: Option<u64>,
}

impl Log {
    /// Creates an empty log whose first table gets the id `first_table`.
    pub(crate) fn new(max_table_len: usize, first_table: u64) -> Self {
        Self {
            max_table_len,
            active: Table::new(first_table, 0),
            sealed: VecDeque::new(),
            snapshots: BTreeMap::new(),
            epoch: 0,
            appenders: 0,
            old_appenders: 0,
            last_old_table: None,
        }
    }

    /// Returns the number of samples in all tables.
    pub(crate) fn len(&self) -> usize {
        self.sealed.iter().map(|q| q.table.len).sum::<usize>() + self.active.len
    }

    /// Returns the id of the active table, which is higher than that of every sealed one so far.
    pub(crate) fn active_id(&self) -> u64 {
        self.active.id
    }

    /// Registers a new appender and returns its epoch.
    pub(crate) fn start_appender(&mut self) -> u64 {
        self.appenders += 1;
        self.epoch
    }

    /// Removes an appender that started in `epoch`, after it has committed.
    pub(crate) fn finish_appender(&mut self, epoch: u64) {
        if epoch == self.epoch {
            self.appenders -= 1;
            return;
        }
        self.old_appenders -= 1;
        if self.old_appenders == 0 {
            self.last_old_table = Some(self.active.id);
        }
    }

    /// Returns true if no appender, table, or snapshot can hold samples from before this epoch.
    pub(crate) fn old_samples_gone(&self) -> bool {
        self.last_old_table.is_some_and(|last_old| {
            let in_log = self.oldest_table().map(Table::id);
            let in_snapshots = self.snapshots.keys().next().copied();
            in_log
                .into_iter()
                .chain(in_snapshots)
                .all(|id| id > last_old)
        })
    }

    /// Starts a new epoch. Entries from before the current one must be gone.
    pub(crate) fn start_epoch(&mut self) {
        debug_assert_eq!(self.old_appenders, 0);
        self.old_appenders = mem::take(&mut self.appenders);
        self.epoch += 1;
        self.last_old_table = (self.old_appenders == 0).then_some(self.active.id);
    }

    /// Returns the oldest table with samples.
    fn oldest_table(&self) -> Option<&Table> {
        let oldest = self.sealed.front().map_or(&self.active, |q| &*q.table);
        (oldest.len > 0).then_some(oldest)
    }

    /// Returns a time before which all commits have been flushed.
    pub(crate) fn flushed_until_ms(&self, now_ms: u64) -> u64 {
        self.oldest_table().map_or(now_ms, |table| table.started_ms)
    }

    /// Appends all `segments`, which hold `len` samples, to one table.
    ///
    /// `len` must not exceed the table size. `now_ms` is only called to seal a table.
    pub(crate) fn commit(
        &mut self,
        segments: &mut [Segment],
        len: usize,
        now_ms: impl Fn() -> u64,
    ) {
        debug_assert!(len <= self.max_table_len);
        if self.active.len + len > self.max_table_len {
            self.rotate(now_ms());
        }
        for segment in segments {
            self.active.append(segment);
        }
        if self.active.len == self.max_table_len {
            self.rotate(now_ms());
        }
    }

    /// Seals the active table. Returns false if it is empty.
    pub(crate) fn rotate(&mut self, now_ms: u64) -> bool {
        if self.active.len == 0 {
            return false;
        }
        let next = Table::new(self.active.id + 1, now_ms);
        self.sealed.push_back(QueuedTable {
            table: Arc::new(mem::replace(&mut self.active, next)),
            sealed_ms: now_ms,
            claimed: false,
        });
        true
    }

    /// Claims the oldest sealed table that nobody has claimed, and returns when it was sealed.
    pub(crate) fn claim(&mut self) -> Option<(Arc<Table>, u64)> {
        let queued = self.sealed.iter_mut().find(|q| !q.claimed)?;
        queued.claimed = true;
        Some((Arc::clone(&queued.table), queued.sealed_ms))
    }

    /// Lets others claim a table again. Does nothing if the table was removed.
    pub(crate) fn unclaim(&mut self, id: u64) {
        if let Some(queued) = self.sealed.iter_mut().find(|q| q.table.id == id) {
            queued.claimed = false;
        }
    }

    /// Removes a sealed table.
    pub(crate) fn remove(&mut self, id: u64) {
        self.sealed.retain(|q| q.table.id != id);
    }

    /// Returns all tables with samples, oldest first, without copying samples.
    ///
    /// The caller must pass the id of the first one to [`finish_snapshot`](Self::finish_snapshot).
    pub(crate) fn start_snapshot(&mut self) -> Vec<Arc<Table>> {
        let mut tables: Vec<_> = self.sealed.iter().map(|q| Arc::clone(&q.table)).collect();
        if self.active.len > 0 {
            tables.push(Arc::new(self.active.clone()));
        }
        if let Some(oldest) = tables.first() {
            *self.snapshots.entry(oldest.id).or_default() += 1;
        }
        tables
    }

    pub(crate) fn finish_snapshot(&mut self, oldest: u64) {
        if let Some(count) = self.snapshots.get_mut(&oldest) {
            *count -= 1;
            if *count == 0 {
                self.snapshots.remove(&oldest);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn segment(budget: &Arc<Budget>, timestamps: std::ops::Range<usize>) -> Segment {
        let mut segment = Segment::new(budget).unwrap();
        for i in timestamps {
            segment.push(i as u32, Sample::new(i as i64, i as f64));
        }
        segment
    }

    /// Returns the `(series, timestamp, value)` of every sample, which [`segment`] makes all equal.
    fn samples(tables: &[Arc<Table>]) -> Vec<(u32, i64, f64)> {
        let segments = tables.iter().flat_map(|table| table.segments());
        let samples = segments.flat_map(|s| {
            let columns = s.series.iter().zip(&s.timestamps).zip(&s.values);
            columns.map(|((&series, &timestamp), &value)| (series, timestamp, value))
        });
        samples.collect()
    }

    fn expected(timestamps: std::ops::Range<usize>) -> Vec<(u32, i64, f64)> {
        timestamps.map(|i| (i as u32, i as i64, i as f64)).collect()
    }

    fn commit(log: &mut Log, budget: &Arc<Budget>, timestamps: std::ops::Range<usize>) {
        let len = timestamps.len();
        log.commit(&mut [segment(budget, timestamps)], len, || 0);
    }

    #[test]
    fn appends_densely_in_order_without_new_segments() {
        let budget = Arc::new(Budget::new(100 * SEGMENT_BYTES, None));
        let mut table = Table::new(0, 0);
        let mut next = 0;
        for len in [1, 700, 700, SEGMENT_LEN, 0, SEGMENT_LEN, 648, 5] {
            let mut segment = segment(&budget, next..next + len);
            next += len;
            let before = budget.used();
            table.append(&mut segment);
            assert_eq!(budget.used(), before);
            drop(segment);
            assert_eq!(table.len(), next);
            assert_eq!(budget.used(), next.div_ceil(SEGMENT_LEN) * SEGMENT_BYTES);
        }
        assert_eq!(samples(&[Arc::new(table)]), expected(0..next));
        assert_eq!(budget.used(), 0);
    }

    #[test]
    fn snapshots_do_not_change_and_only_hold_a_segment_while_they_exist() {
        let budget = Arc::new(Budget::new(100 * SEGMENT_BYTES, None));
        let mut log = Log::new(SEGMENT_LEN, 0);
        commit(&mut log, &budget, 0..1);
        let snapshot = log.start_snapshot();
        commit(&mut log, &budget, 1..2);
        assert_eq!(samples(&snapshot), expected(0..1));
        assert_eq!(budget.used(), 2 * SEGMENT_BYTES);

        log.finish_snapshot(snapshot[0].id());
        drop(snapshot);
        assert_eq!(budget.used(), SEGMENT_BYTES);
        commit(&mut log, &budget, 2..3);
        assert_eq!(budget.used(), SEGMENT_BYTES);
        assert_eq!(samples(&log.start_snapshot()), expected(0..3));
    }

    #[test]
    fn snapshots_during_commits_leave_segments_at_least_half_full() {
        // Half a segment is the longest commit that still fits next to a shared segment of its length.
        for len in [1, 7, 400, SEGMENT_LEN / 2, 513, 1000, SEGMENT_LEN] {
            let budget = Arc::new(Budget::new(200 * SEGMENT_BYTES, None));
            let mut log = Log::new(100 * SEGMENT_LEN, 0);
            let mut committed = 0;
            for _ in 0..90 {
                // Every commit finds its last segment shared.
                let snapshot = log.start_snapshot();
                commit(&mut log, &budget, committed..committed + len);
                assert_eq!(samples(&snapshot), expected(0..committed));
                committed += len;
                if let Some(oldest) = snapshot.first() {
                    log.finish_snapshot(oldest.id());
                }
            }
            let max_segments = (2 * committed).div_ceil(SEGMENT_LEN) + 1;
            assert!(budget.used() <= max_segments * SEGMENT_BYTES, "{len}");
            let tables = log.start_snapshot();
            assert_eq!(samples(&tables), expected(0..committed));
            for table in &tables {
                let lens: Vec<_> = table.segments().map(Segment::len).collect();
                assert!(
                    lens.windows(2).all(|w| w[0] + w[1] > SEGMENT_LEN),
                    "{len}: {lens:?}"
                );
            }
        }
    }

    #[test]
    fn rotates_before_a_commit_that_does_not_fit_and_when_full() {
        let budget = Arc::new(Budget::new(100 * SEGMENT_BYTES, None));
        let mut log = Log::new(SEGMENT_LEN, 0);
        assert!(!log.rotate(0));
        commit(&mut log, &budget, 0..1000);
        assert!(log.claim().is_none());
        commit(&mut log, &budget, 1000..1100);
        let (first, _) = log.claim().unwrap();
        assert_eq!((first.id(), first.len()), (0, 1000));
        commit(&mut log, &budget, 1100..1100 + SEGMENT_LEN - 100);
        let (second, _) = log.claim().unwrap();
        assert_eq!((second.id(), second.len()), (1, SEGMENT_LEN));
        assert!(log.claim().is_none());

        log.unclaim(0);
        assert_eq!(log.claim().unwrap().0.id(), 0);
        log.remove(1);
        log.remove(0);
        assert_eq!(log.len(), 0);
    }

    #[test]
    fn commits_are_flushed_until_the_oldest_table_started() {
        let budget = Arc::new(Budget::new(100 * SEGMENT_BYTES, None));
        let mut log = Log::new(SEGMENT_LEN, 0);
        assert_eq!(log.flushed_until_ms(5), 5);
        commit(&mut log, &budget, 0..1);
        assert_eq!(log.flushed_until_ms(5), 0);

        log.rotate(10);
        commit(&mut log, &budget, 1..2);
        log.rotate(20);
        assert_eq!(log.flushed_until_ms(30), 0);
        // A newer table does not count while an older one is left.
        log.remove(1);
        assert_eq!(log.flushed_until_ms(30), 0);
        log.remove(0);
        assert_eq!(log.flushed_until_ms(30), 30);

        // The active table started when the one before it was sealed, not at its first commit.
        commit(&mut log, &budget, 2..3);
        assert_eq!(log.flushed_until_ms(30), 20);
    }

    #[test]
    fn old_samples_are_gone_after_appenders_tables_and_snapshots() {
        let budget = Arc::new(Budget::new(100 * SEGMENT_BYTES, None));
        let mut log = Log::new(SEGMENT_LEN, 0);
        let old = log.start_appender();
        log.start_epoch();
        let new = log.start_appender();
        assert!(!log.old_samples_gone());

        // The old appender commits to table 1, after the epoch started during table 0.
        commit(&mut log, &budget, 0..1);
        log.rotate(0);
        log.remove(0);
        commit(&mut log, &budget, 1..2);
        log.finish_appender(old);
        assert!(!log.old_samples_gone());

        let snapshot = log.start_snapshot();
        log.rotate(0);
        commit(&mut log, &budget, 2..3);
        assert!(!log.old_samples_gone());
        log.remove(1);
        assert!(!log.old_samples_gone());
        log.finish_snapshot(snapshot[0].id());
        // Newer appenders and tables do not matter.
        assert!(log.old_samples_gone());
        log.finish_appender(new);
    }
}
