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

//! In-memory table with transactional appends.
//!
//! `chunk_hot_variant_v1` stores one row per series chunk, and Arrow arrays are immutable, so samples
//! cannot be added to existing rows. Commits therefore go to a log with one column each for
//! series, timestamps, and values, and the table only groups them into rows when it builds a batch.

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::time::{Duration, Instant};

use arrow_array::RecordBatch;
use prometheus_schema::{BuiltBatch, Sample, SchemaConfig, SeriesBatchBuilder};

use crate::batch::BatchLayout;
use crate::budget::Budget;
use crate::build::SeriesCounts;
use crate::chunk_batch::ChunkBatch;
use crate::log::{Log, SEGMENT_LEN, Segment, Table};
use crate::series::{CanonicalLabels, SeriesRef, SeriesRegistry, SlotStates};
use crate::{Error, Result, SealedTable, Snapshot};

static NEXT_TABLE_ID: AtomicU32 = AtomicU32::new(0);

/// Most segments that a table can have, because a batch cannot hold more than `i32::MAX` samples.
const MAX_TABLE_SEGMENTS: usize = i32::MAX as usize / SEGMENT_LEN;

/// Hard memory limits of a [`MemTable`], and when it seals tables and evicts series to stay below them.
///
/// Work that would exceed a limit fails with an error. The table never blocks or discards committed
/// samples to make room.
///
/// Create it with [`new`](Self::new), so that adding a limit later does not break callers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct Limits {
    /// Bytes for samples, whether staged in an appender, committed, sealed, or held by a snapshot.
    ///
    /// Samples take 20 bytes each and are allocated about 20 KiB at a time, so every appender with
    /// staged samples uses at least that much. A smaller limit rejects all samples. Committing while a
    /// snapshot exists can leave allocations partly filled, but on average at least half full.
    ///
    /// Leave room for several tables, so that writers can continue while one is flushed.
    pub max_sample_bytes: usize,
    /// Samples per table, rounded down to a multiple of 1024 and at least 1024. Values above
    /// [`i32::MAX`] are lowered to it, because a batch cannot hold more samples.
    ///
    /// A table that is full gets sealed. No table exceeds this, which bounds the size of a batch and
    /// the memory for building it. It also limits the size of a single commit.
    pub max_table_samples: usize,
    /// Bytes for the label sets of registered series. Expect about 450 bytes per series with ten
    /// labels, plus its text.
    pub max_series_bytes: usize,
    /// How long a series may go without being registered or having samples committed before it is
    /// evicted.
    ///
    /// Use several times the longest scrape interval. Shorter timeouts only cost more calls to
    /// [`MemTable::register`]. [`Duration::MAX`], the default, disables eviction.
    pub series_idle_timeout: Duration,
}

impl Limits {
    /// Returns limits that never evict series. Use
    /// [`with_series_idle_timeout`](Self::with_series_idle_timeout) to change that.
    pub const fn new(
        max_sample_bytes: usize,
        max_table_samples: usize,
        max_series_bytes: usize,
    ) -> Self {
        Self {
            max_sample_bytes,
            max_table_samples,
            max_series_bytes,
            series_idle_timeout: Duration::MAX,
        }
    }

    /// Sets [`series_idle_timeout`](Self::series_idle_timeout).
    #[must_use]
    pub const fn with_series_idle_timeout(mut self, timeout: Duration) -> Self {
        self.series_idle_timeout = timeout;
        self
    }
}

/// In-memory table of float samples that is written through [`Appender`]s and read as Arrow batches.
///
/// It is structured like the memory part of an LSM tree. Commits go to an active table. Rotating seals
/// it and starts a new one, and sealed tables wait to be flushed to storage, oldest first. Samples stay
/// visible to [`snapshot`](Self::snapshot) until their flush is finished.
///
/// All methods take `&self`, so threads can share it by reference or in an [`Arc`]. [`SealedTable`]s and
/// [`Snapshot`]s do not borrow the table, so they can be moved to other threads or into streams. They
/// keep its memory alive if they outlive it.
///
/// # Example
///
/// ```
/// use std::time::Duration;
///
/// use prometheus_schema::{Sample, SchemaConfig};
/// use prometheus_storage::{Limits, MemTable};
///
/// # fn store(_: prometheus_schema::BuiltBatch) -> prometheus_storage::Result<()> { Ok(()) }
/// # fn main() -> prometheus_storage::Result<()> {
/// let limits = Limits::new(256 << 20, 1 << 20, 64 << 20)
///     .with_series_idle_timeout(Duration::from_secs(15 * 60));
/// let table = MemTable::new(SchemaConfig::default(), limits);
///
/// // Register each series once and keep the reference.
/// let up = table.register("up", [("job", "api"), ("instance", "10.0.0.1:8080")])?;
///
/// let mut appender = table.appender();
/// appender.append(up, Sample::new(1_000, 1.0))?;
/// appender.append(up, Sample::new(2_000, 1.0))?;
/// appender.commit();
///
/// // In a background thread, on a timer:
/// table.rotate();
/// while let Some(sealed) = table.next_flush() {
///     // If this fails, the table stays readable and is returned again next time.
///     store(sealed.build()?)?;
///     sealed.finish();
/// }
/// assert!(table.is_empty());
/// # Ok(())
/// # }
/// ```
///
/// # Consistency
///
/// Commits and snapshots of a table happen one after the other in a single order. Once
/// [`Appender::commit`] returns, every later snapshot on any thread has its samples, so reads are never
/// stale. A snapshot has each commit completely or not at all, and does not change afterwards.
///
/// There is no such order between tables, and none for [`register`](Self::register), which takes effect
/// at once and is not undone by a rollback.
///
/// Readers that also query flushed batches have to take the snapshot first and look up what is in
/// storage second. The other way around, they miss a table that is flushed in between. They may see a
/// table in both places. [`SnapshotTable::id`](crate::SnapshotTable::id) tells which, so that they can
/// skip building it.
///
/// Snapshots are meant for occasional reads, not for serving queries regularly. There is no index:
/// building a table copies all of its series and samples, and only one build runs at a time, across all
/// tenants of a [`Tenants`](crate::Tenants) collection and together with flushes.
///
/// # Sample order
///
/// Samples may be committed in any order. Rows hold them sorted by timestamp, and the most recently
/// committed sample wins when a series has several with the same timestamp. This only applies within
/// one batch. Between batches of the same table, use [`SealedTable::id`] and
/// [`SnapshotTable::id`](crate::SnapshotTable::id) to find the most recent one.
///
/// # Memory
///
/// [`Limits`] bounds what the table, its appenders, and its snapshots hold, regardless of how many
/// threads write or how fast. When samples run out of room, [`Appender::append`] fails until a flush
/// finishes.
///
/// Building a batch is not covered by the limits. It allocates the finished batch, plus working memory
/// for:
///
/// - the labels of the series that have samples in the table,
/// - 8 bytes for every slot of the series registry, whether its series has samples or not,
/// - sorting samples, if some were committed out of order or with equal timestamps. This is done one
///   series at a time, and takes up to about 48 bytes per sample of the largest such series.
///
/// Only one batch is built at a time, so the working memory does not add up. This includes all tenants
/// of a [`Tenants`](crate::Tenants) collection. Finished batches belong to the caller.
///
/// # Eviction
///
/// Finishing a flush evicts series that have been idle for [`Limits::series_idle_timeout`], and so does
/// [`rotate`](Self::rotate) when there is nothing to seal. References to evicted series become stale,
/// and [`Appender::append`] rejects them with [`Error::UnknownSeries`]. Writers that keep references
/// should then register the series again and retry.
///
/// The memory of evicted series is released at once if there is no appender, table, or snapshot from
/// before the eviction. Otherwise a later flush or `rotate` releases it, once they are gone. One that
/// stays around for long therefore delays further evictions.
///
/// After a spike of series, the bookkeeping shrinks as well, except for 8 bytes per series of the
/// peak. A long-lived series that was added during the spike can delay that, because series do not move.
#[derive(Debug)]
pub struct MemTable {
    inner: Arc<Inner>,
}

/// The table itself, shared with its sealed tables and snapshots.
#[derive(Debug)]
pub(crate) struct Inner {
    id: u32,
    config: SchemaConfig,
    max_table_segments: usize,
    series_idle_timeout: Duration,
    created: Instant,
    /// Added to the time since `created`, so that tests can make time pass without depending on how
    /// long the host has been up.
    #[cfg(test)]
    skipped: Duration,
    /// Shared with `registry`, so that appending does not need its lock. Declared before it, so that
    /// the registry drops the last reference and then releases the budget for it.
    states: Arc<SlotStates>,
    /// When both locks are needed, this one is taken before `log`.
    registry: RwLock<SeriesRegistry>,
    budget: Arc<Budget>,
    log: Mutex<Log>,
    /// Held while building a batch, so that the working memory of builds does not add up. Tables of
    /// different tenants share it.
    build: Arc<Mutex<()>>,
}

impl MemTable {
    /// Creates an empty table whose batches follow `config`.
    #[must_use]
    pub fn new(config: SchemaConfig, limits: Limits) -> Self {
        Self::with_shared(config, limits, None, Arc::default(), 0)
    }

    /// Creates a table that shares a budget and a build lock with others, and whose first sealed table
    /// gets the id `first_table`.
    pub(crate) fn with_shared(
        config: SchemaConfig,
        limits: Limits,
        total: Option<Arc<Budget>>,
        build: Arc<Mutex<()>>,
        first_table: u64,
    ) -> Self {
        let registry = SeriesRegistry::new(Budget::new(limits.max_series_bytes, total.clone()));
        let max_table_segments =
            (limits.max_table_samples / SEGMENT_LEN).clamp(1, MAX_TABLE_SEGMENTS);
        let inner = Inner {
            id: NEXT_TABLE_ID.fetch_add(1, Ordering::Relaxed),
            config,
            max_table_segments,
            series_idle_timeout: limits.series_idle_timeout,
            created: Instant::now(),
            #[cfg(test)]
            skipped: Duration::ZERO,
            states: Arc::clone(registry.states()),
            registry: RwLock::new(registry),
            budget: Arc::new(Budget::new(limits.max_sample_bytes, total)),
            log: Mutex::new(Log::new(max_table_segments * SEGMENT_LEN, first_table)),
            build,
        };
        Self {
            inner: Arc::new(inner),
        }
    }

    /// Returns the table's [`SchemaConfig`].
    #[inline]
    pub fn config(&self) -> &SchemaConfig {
        &self.inner.config
    }

    /// Returns the reference for a series, adding the series if the table does not have it yet.
    ///
    /// Labels may come in any order. Empty values are dropped and the last value of a repeated key
    /// wins, matching [`SeriesBatchBuilder::push`]. Registering takes effect immediately, but a
    /// series without committed samples never shows up in a batch.
    ///
    /// This hashes the whole label set, so callers that write the same series repeatedly should keep
    /// the reference.
    ///
    /// Returns [`Error::SeriesFull`] if a new series does not fit in [`Limits::max_series_bytes`].
    pub fn register<'a>(
        &self,
        name: &str,
        labels: impl IntoIterator<Item = (&'a str, &'a str)>,
    ) -> Result<SeriesRef> {
        self.inner.register(name, labels)
    }

    /// Starts a group of appends that become visible together on [`Appender::commit`].
    pub fn appender(&self) -> Appender<'_> {
        Appender {
            epoch: Some(self.inner.log().start_appender()),
            table: &self.inner,
            staged: Vec::new(),
        }
    }

    /// Returns the number of samples that are committed and not flushed, counting duplicates.
    pub fn len(&self) -> usize {
        self.inner.log().len()
    }

    /// Returns `true` if all committed samples have been flushed.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Returns the memory used by samples, including those staged in appenders or held by snapshots.
    /// Never exceeds [`Limits::max_sample_bytes`].
    pub fn sample_bytes(&self) -> usize {
        self.inner.budget.used()
    }

    /// Returns the memory used by registered series. Never exceeds [`Limits::max_series_bytes`].
    pub fn series_bytes(&self) -> usize {
        self.inner.registry().bytes()
    }

    /// Returns true if the table holds neither samples nor series, and no sealed table or snapshot
    /// refers to it.
    pub(crate) fn is_unused(&mut self) -> bool {
        Arc::get_mut(&mut self.inner).is_some_and(|inner| {
            let registry = inner.registry.get_mut();
            let registry = registry.unwrap_or_else(PoisonError::into_inner);
            inner.budget.used() == 0 && registry.is_empty()
        })
    }

    /// Returns an id that is higher than that of every table sealed so far.
    pub(crate) fn next_sealed_id(&self) -> u64 {
        self.inner.log().active_id()
    }

    /// Returns all committed samples that have not been flushed.
    ///
    /// This neither copies samples nor builds batches yet, and does not block writers.
    pub fn snapshot(&self) -> Snapshot {
        let tables = self.inner.log().start_snapshot();
        Snapshot::new(&self.inner, tables)
    }

    /// Seals the active table, so that [`next_flush`](Self::next_flush) returns it.
    ///
    /// Returns `false` if there are no samples to seal. Commits also seal tables that reach
    /// [`Limits::max_table_samples`], so this is only needed to limit how long samples stay in memory.
    pub fn rotate(&self) -> bool {
        let sealed = self.inner.log().rotate(self.inner.now_ms());
        if !sealed {
            // Without samples there are no flushes that would do it.
            self.inner.evict_idle();
        }
        sealed
    }

    /// Returns the oldest sealed table that no other [`SealedTable`] exists for.
    ///
    /// Several threads can flush different tables at the same time.
    pub fn next_flush(&self) -> Option<SealedTable> {
        let (table, sealed_ms) = self.inner.log().claim()?;
        Some(SealedTable::new(Arc::clone(&self.inner), table, sealed_ms))
    }
}

impl Inner {
    /// See [`MemTable::register`].
    fn register<'a>(
        &self,
        name: &str,
        labels: impl IntoIterator<Item = (&'a str, &'a str)>,
    ) -> Result<SeriesRef> {
        let labels = CanonicalLabels::new(name, labels)?;
        let now_ms = self.now_ms();
        // The read guard must be gone before taking the write lock.
        let found = self.registry().get(&labels, now_ms)?;
        let (index, state) = match found {
            Some(found) => found,
            None => self.registry_mut().get_or_insert(&labels, now_ms)?,
        };
        Ok(SeriesRef {
            table: self.id,
            index,
            state,
        })
    }

    pub(crate) fn finish_flush(&self, table: Arc<Table>, sealed_ms: u64) {
        // Record usage before removing the table, because eviction relies on it from then on. Lock for
        // one segment at a time to let writers register series in between.
        for segment in table.segments() {
            let indexes = segment.series().iter().copied();
            self.registry().touch(indexes, sealed_ms);
        }
        self.log().remove(table.id());
        // Free the samples without holding the log, but before eviction, which may have to wait.
        drop(table);
        self.evict_idle();
    }

    /// Frees the series that were retired last time, if possible. Then retires idle ones, and frees
    /// those as well if nothing can refer to them.
    ///
    /// The log lock orders this with appenders. Those that start after the new epoch see that a series
    /// is retired and reject its references. Nothing is freed until the samples of all others are gone.
    fn evict_idle(&self) {
        let mut registry = self.registry_mut();
        let (old_samples_gone, flushed_until_ms) = {
            let log = self.log();
            (log.old_samples_gone(), log.flushed_until_ms(self.now_ms()))
        };
        if registry.has_retired() {
            if !old_samples_gone {
                return;
            }
            registry.free_retired();
        }
        // Only flushed samples count as use so far, so measure idle time up to the last flush.
        if registry.retire_idle(flushed_until_ms, self.series_idle_timeout) {
            let old_samples_gone = {
                let mut log = self.log();
                log.start_epoch();
                log.old_samples_gone()
            };
            // Without anything from before the epoch, there is no need to wait for the next call.
            if old_samples_gone {
                registry.free_retired();
            }
        }
    }

    pub(crate) fn build(&self, table: &Table) -> Result<BuiltBatch> {
        let _build = self.build.lock().unwrap_or_else(PoisonError::into_inner);
        let num_slots = self.registry().num_slots();
        let counts = SeriesCounts::new(table, num_slots);
        let labels: Vec<_> = {
            let registry = self.registry();
            let slots = counts.slots().iter();
            slots.map(|&i| Arc::clone(registry.labels(i))).collect()
        };
        let mut builder = SeriesBatchBuilder::new(self.config.clone());
        for labels in labels {
            builder.push(labels.name(), labels.iter())?;
        }
        // Order the series first, so that samples are only copied once.
        let series = builder.sort()?;
        let samples = counts.group(table, series.order());
        Ok(series.build(&samples.lengths, samples.timestamps, samples.values)?)
    }

    fn now_ms(&self) -> u64 {
        let elapsed = self.created.elapsed();
        #[cfg(test)]
        let elapsed = elapsed + self.skipped;
        elapsed.as_millis() as u64
    }

    // No lock is held while calling code that can panic halfway through an update, so the data behind
    // a poisoned lock is still consistent.

    pub(crate) fn log(&self) -> MutexGuard<'_, Log> {
        self.log.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn registry(&self) -> RwLockReadGuard<'_, SeriesRegistry> {
        self.registry.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn registry_mut(&self) -> RwLockWriteGuard<'_, SeriesRegistry> {
        self.registry
            .write()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

/// Stages samples for a [`MemTable`] and commits them atomically.
///
/// Readers see either all samples of an appender or none, and they are always flushed together.
/// Staging takes no locks, and dropping the appender without calling [`commit`](Self::commit) discards
/// its samples.
#[derive(Debug)]
#[must_use = "dropping an appender discards its samples"]
pub struct Appender<'t> {
    /// Not the [`MemTable`], because appending would have to follow another pointer for every sample.
    table: &'t Inner,
    /// Epoch of the log in which the appender started, `None` once committed.
    epoch: Option<u64>,
    /// All segments but the last are full.
    staged: Vec<Segment>,
}

impl Appender<'_> {
    /// Stages one sample.
    ///
    /// Returns [`Error::SamplesFull`] if the table has no room left, [`Error::AppenderFull`] if the
    /// commit would not fit in one table, and [`Error::UnknownSeries`] if `series` has been evicted or
    /// belongs to another table. After an error the appender still holds the samples staged before, and
    /// can stage more, be committed, or be dropped to reject them all.
    #[inline]
    pub fn append(&mut self, series: SeriesRef, sample: Sample) -> Result<()> {
        self.check(series)?;
        match self.staged.last_mut() {
            Some(segment) if segment.room() > 0 => segment.push(series.index, sample),
            _ => self.push_segment(series.index, sample)?,
        }
        Ok(())
    }

    /// Stages columns of samples, where `series[i]` has `values[i]` at `timestamps_ms[i]`.
    ///
    /// Fails like [`append`](Self::append), but stages either all samples or none.
    ///
    /// # Panics
    ///
    /// Panics if the columns have different lengths.
    pub fn append_columns(
        &mut self,
        series: &[SeriesRef],
        timestamps_ms: &[i64],
        values: &[f64],
    ) -> Result<()> {
        assert_eq!(
            series.len(),
            timestamps_ms.len(),
            "columns differ in length"
        );
        assert_eq!(series.len(), values.len(), "columns differ in length");
        series.iter().try_for_each(|&series| self.check(series))?;
        let indexes = series.iter().map(|series| series.index);
        let segments = self.allocate(values.len())?;
        self.stage(segments, indexes, timestamps_ms, values);
        Ok(())
    }

    /// Stages the samples of an Arrow batch with any schema that `layout` can describe, and returns how
    /// many there were.
    ///
    /// Registers the series it finds. Rows with a null value have no sample and are skipped, whatever
    /// their timestamp is. Fails like [`append`](Self::append) and [`MemTable::register`], or with
    /// [`Error::InvalidBatch`], but stages either all samples or none.
    /// Series are only registered once there is room for all samples, but they stay registered if a
    /// later one fails.
    ///
    /// Timestamps and values are copied as whole columns. Consecutive rows of the same series need a
    /// single lookup, so batches that are sorted by series are the fastest.
    pub fn append_batch(&mut self, batch: &RecordBatch, layout: &BatchLayout) -> Result<usize> {
        let columns = layout.columns(batch)?;
        // Reserve memory before registering, so that rejected batches do not leave series behind.
        let segments = self.allocate(columns.num_samples())?;
        let table = self.table;
        let samples = columns.resolve(|name, labels| {
            // This reference needs no check: while this appender runs, the slot is not freed.
            table
                .register(name, labels.iter().copied())
                .map(|series| series.index)
        })?;
        self.stage(
            segments,
            samples.series.iter().copied(),
            &samples.timestamps,
            &samples.values,
        );
        Ok(samples.series.len())
    }

    /// Stages the samples of a canonical `chunk_hot_variant_v1` [`RecordBatch`], and returns how
    /// many samples were staged.
    ///
    /// Validates the schema, sample offsets, and every non-empty row's `Variant` labels before
    /// reserving sample capacity, then registers each non-empty row's series once (reading shredded
    /// hot labels directly from `Utf8View` and residual labels from `Variant`) and copies sample
    /// slices into staged segments. Fails like [`append`](Self::append) and
    /// [`MemTable::register`], or with [`Error::Schema`] / [`Error::InvalidBatch`], staging either
    /// all samples or none. Series are only registered once the batch is validated and there is
    /// room for all samples, but stay registered if a later registration fails.
    pub fn append_chunk_batch(&mut self, batch: &RecordBatch) -> Result<usize> {
        let Some(chunks) = ChunkBatch::open(batch)? else {
            return Ok(0);
        };
        // Reserve memory before registering, so that rejected batches do not leave series behind.
        let segments = self.allocate(chunks.num_samples())?;
        let table = self.table;
        let resolved = chunks.resolve(|name, labels| {
            // This reference needs no check: while this appender runs, the slot is not freed.
            table
                .register(name, labels.iter().copied())
                .map(|series| series.index)
        })?;
        self.stage(
            segments,
            resolved
                .chunks
                .iter()
                .flat_map(|c| std::iter::repeat_n(c.slot, c.len)),
            resolved.timestamps,
            resolved.values,
        );
        Ok(resolved.timestamps.len())
    }

    #[inline]
    fn check(&self, series: SeriesRef) -> Result<()> {
        if series.table != self.table.id || series.state != self.table.states.get(series.index) {
            return Err(Error::UnknownSeries);
        }
        Ok(())
    }

    #[cold]
    fn push_segment(&mut self, series: u32, sample: Sample) -> Result<()> {
        let mut segments = self.allocate(1)?;
        for mut segment in segments.drain(..) {
            segment.push(series, sample);
            self.staged.push(segment);
        }
        Ok(())
    }

    /// Returns enough empty segments for `additional` samples after the staged ones.
    fn allocate(&self, additional: usize) -> Result<Vec<Segment>> {
        let room = self.staged.last().map_or(0, Segment::room);
        let count = additional.saturating_sub(room).div_ceil(SEGMENT_LEN);
        if count > self.table.max_table_segments - self.staged.len() {
            return Err(Error::AppenderFull);
        }
        (0..count)
            .map(|_| Segment::new(&self.table.budget))
            .collect()
    }

    /// Copies columns of equal length to the staged segments, and then to `segments` from
    /// [`allocate`](Self::allocate).
    fn stage(
        &mut self,
        segments: Vec<Segment>,
        mut series: impl Iterator<Item = u32>,
        mut timestamps: &[i64],
        mut values: &[f64],
    ) {
        let mut segments = segments.into_iter();
        while !values.is_empty() {
            if self.staged.last().is_none_or(|last| last.room() == 0) {
                self.staged.extend(segments.next());
            }
            let Some(last) = self.staged.last_mut() else {
                unreachable!("allocated enough segments");
            };
            let fits = last.room().min(values.len());
            let (now_timestamps, later_timestamps) = timestamps.split_at(fits);
            let (now_values, later_values) = values.split_at(fits);
            last.extend(series.by_ref().take(fits), now_timestamps, now_values);
            (timestamps, values) = (later_timestamps, later_values);
        }
    }

    /// Returns the number of staged samples.
    pub fn len(&self) -> usize {
        self.staged.iter().map(|s| s.len()).sum()
    }

    /// Returns `true` if no samples are staged.
    pub fn is_empty(&self) -> bool {
        self.staged.is_empty()
    }

    /// Makes all staged samples visible to readers.
    ///
    /// This cannot fail, because [`append`](Self::append) already reserved the memory.
    pub fn commit(mut self) {
        let len = self.len();
        let table = self.table;
        let mut log = table.log();
        log.commit(&mut self.staged, len, || table.now_ms());
        if let Some(epoch) = self.epoch.take() {
            log.finish_appender(epoch);
        }
        // Unlock before `self` frees the segments that the log did not keep.
        drop(log);
    }

    /// Discards all staged samples. Same as dropping the appender.
    pub fn rollback(self) {}
}

impl Drop for Appender<'_> {
    fn drop(&mut self) {
        if let Some(epoch) = self.epoch {
            self.table.log().finish_appender(epoch);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::atomic::AtomicBool;
    use std::thread;

    use arrow_array::cast::AsArray;
    use arrow_array::types::{Float64Type, TimestampMillisecondType};
    use arrow_array::{ArrayRef, Float64Array, Int64Array, StringArray};
    use prometheus_schema::{ChunkBatchBuilder, STALE_NAN, hot_variant_schema, is_stale_nan};

    use super::*;
    use crate::log::SEGMENT_BYTES;
    use crate::{MetricName, SnapshotTable};

    const LIMITS: Limits = Limits {
        max_sample_bytes: 16 << 20,
        max_table_samples: 100 * SEGMENT_LEN,
        max_series_bytes: 1 << 20,
        series_idle_timeout: Duration::MAX,
    };
    const EVICT_AT_ONCE: Limits = Limits {
        series_idle_timeout: Duration::ZERO,
        ..LIMITS
    };

    type Row = (String, Vec<(i64, f64)>);

    fn table(limits: Limits) -> MemTable {
        MemTable::new(SchemaConfig::default(), limits)
    }

    fn commit(table: &MemTable, samples: &[(SeriesRef, i64, f64)]) {
        let mut appender = table.appender();
        for &(series, ts, value) in samples {
            appender.append(series, Sample::new(ts, value)).unwrap();
        }
        appender.commit();
    }

    /// Returns `(metric name, samples)` of each row.
    fn rows(built: &BuiltBatch) -> Vec<Row> {
        let names = built.batch.column_by_name("__name__").unwrap();
        let samples = built.batch.column_by_name("samples").unwrap();
        let names = names.as_string_view();
        let samples = samples.as_list::<i32>();
        (0..built.batch.num_rows())
            .map(|row| {
                let chunk = samples.value(row);
                let chunk = chunk.as_struct();
                let ts = chunk.column(0).as_primitive::<TimestampMillisecondType>();
                let values = chunk.column(1).as_primitive::<Float64Type>();
                let pairs = ts.values().iter().copied();
                (
                    names.value(row).to_owned(),
                    pairs.zip(values.values().iter().copied()).collect(),
                )
            })
            .collect()
    }

    fn snapshot_rows(table: &MemTable) -> Vec<Vec<Row>> {
        table
            .snapshot()
            .map(|t| rows(&t.build().unwrap()))
            .collect()
    }

    /// Flushes all sealed tables and returns the rows of each.
    fn flush_sealed(table: &MemTable) -> Vec<Vec<Row>> {
        std::iter::from_fn(|| {
            let sealed = table.next_flush()?;
            let rows = rows(&sealed.build().unwrap());
            sealed.finish();
            Some(rows)
        })
        .collect()
    }

    fn flush_all(table: &MemTable) -> Vec<Vec<Row>> {
        table.rotate();
        flush_sealed(table)
    }

    fn row(name: &str, samples: &[(i64, f64)]) -> Row {
        (name.to_owned(), samples.to_vec())
    }

    #[test]
    fn commits_become_one_sorted_row_per_series() {
        let table = table(LIMITS);
        let z = table.register("z", [("job", "api")]).unwrap();
        let a = table.register("a", [("pod", "p"), ("le", "1")]).unwrap();
        let _idle = table.register("idle", []).unwrap();
        commit(&table, &[(z, 3, 3.0), (a, 1, 10.0), (z, 1, 1.0)]);
        commit(&table, &[(z, 2, 2.0), (z, 3, 30.0)]);
        assert_eq!(table.len(), 5);

        table.rotate();
        let sealed = table.next_flush().unwrap();
        assert_eq!(sealed.sample_count(), 5);
        let built = sealed.build().unwrap();
        assert_eq!(built.batch.schema(), hot_variant_schema(table.config()));
        let z_samples = [(1, 1.0), (2, 2.0), (3, 30.0)];
        assert_eq!(rows(&built), [row("a", &[(1, 10.0)]), row("z", &z_samples)]);

        let mut expected = ChunkBatchBuilder::new(SchemaConfig::default());
        expected
            .push_series("a", [("le", "1"), ("pod", "p")], [Sample::new(1, 10.0)])
            .unwrap();
        let z_samples = z_samples.map(|(ts, value)| Sample::new(ts, value));
        expected
            .push_series("z", [("job", "api")], z_samples)
            .unwrap();
        assert_eq!(built.batch, expected.finish().unwrap().batch);
    }

    #[test]
    fn uncommitted_samples_stay_invisible_and_are_discarded() {
        let table = table(LIMITS);
        let up = table.register("up", []).unwrap();
        let mut dropped = table.appender();
        dropped.append(up, Sample::new(1, 1.0)).unwrap();
        assert_eq!(dropped.len(), 1);
        assert!(table.is_empty());
        drop(dropped);

        let mut rolled_back = table.appender();
        rolled_back.append(up, Sample::new(2, 2.0)).unwrap();
        rolled_back.rollback();

        table.appender().commit();
        assert!(table.is_empty());
        assert_eq!(table.snapshot().len(), 0);
        assert!(!table.rotate());
        assert!(table.next_flush().is_none());
    }

    #[test]
    fn samples_stay_readable_until_their_flush_is_finished() {
        let table = table(LIMITS);
        let up = table.register("up", [("job", "api")]).unwrap();
        commit(&table, &[(up, 1, 1.0)]);
        assert!(table.rotate());
        commit(&table, &[(up, 2, STALE_NAN)]);
        let before = table.snapshot();

        // The write fails, so the table is returned again.
        let failed = table.next_flush().unwrap();
        assert!(table.next_flush().is_none(), "already claimed");
        let id = failed.id();
        drop(failed);
        let sealed = table.next_flush().unwrap();
        assert_eq!(sealed.id(), id);
        assert_eq!(snapshot_rows(&table).len(), 2);
        sealed.finish();

        let after = snapshot_rows(&table);
        assert_eq!(after.len(), 1);
        assert_eq!(after[0][0].1[0].0, 2);
        assert!(is_stale_nan(after[0][0].1[0].1));

        // References survive flushes, and so do older snapshots.
        assert_eq!(table.register("up", [("job", "api")]).unwrap(), up);
        let before: Vec<_> = before.map(|t| rows(&t.build().unwrap())).collect();
        assert_eq!(before[0], [row("up", &[(1, 1.0)])]);
        assert_eq!(before.len(), 2);
        assert_eq!(flush_all(&table).len(), 1);
        assert!(table.is_empty());
    }

    #[test]
    fn rejects_references_of_other_tables_and_empty_names() {
        let (one, other) = (table(LIMITS), table(LIMITS));
        let foreign = other.register("up", []).unwrap();
        let mut appender = one.appender();
        assert!(matches!(
            appender.append(foreign, Sample::new(1, 1.0)),
            Err(Error::UnknownSeries)
        ));
        assert!(appender.is_empty());
        assert!(matches!(one.register("", []), Err(Error::EmptyMetricName)));
    }

    /// Stages samples until an error.
    fn fill(appender: &mut Appender<'_>, series: SeriesRef) -> (usize, Error) {
        for staged in 0.. {
            if let Err(err) = appender.append(series, Sample::new(staged, 1.0)) {
                return (staged as usize, err);
            }
        }
        unreachable!("appenders are bounded")
    }

    #[test]
    fn full_table_rejects_samples_until_flushed() {
        let table = table(Limits {
            max_sample_bytes: 3 * SEGMENT_BYTES + 1,
            ..LIMITS
        });
        let up = table.register("up", []).unwrap();

        // Staged samples count, and a rejected append leaves the appender usable.
        let mut first = table.appender();
        let (staged, err) = fill(&mut first, up);
        assert_eq!(staged, 3 * SEGMENT_LEN);
        assert!(matches!(err, Error::SamplesFull));
        let mut second = table.appender();
        assert_eq!(fill(&mut second, up).0, 0);
        assert_eq!(first.len(), 3 * SEGMENT_LEN);
        first.commit();

        // So do samples that are being flushed, and those held by a snapshot.
        table.rotate();
        let sealed = table.next_flush().unwrap();
        assert_eq!(fill(&mut second, up).0, 0);
        let snapshot = table.snapshot();
        sealed.finish();
        assert!(table.is_empty());
        assert_eq!(table.sample_bytes(), 3 * SEGMENT_BYTES);
        assert_eq!(fill(&mut second, up).0, 0);
        drop(snapshot);

        assert_eq!(table.sample_bytes(), 0);
        assert_eq!(fill(&mut second, up).0, 3 * SEGMENT_LEN);
        second.rollback();
        assert_eq!(table.sample_bytes(), 0);
    }

    #[test]
    fn commits_seal_full_tables_and_are_never_split() {
        let table = table(Limits {
            max_table_samples: 3 * SEGMENT_LEN - 1,
            ..LIMITS
        });
        let max = 2 * SEGMENT_LEN;
        let up = table.register("up", []).unwrap();
        let mut appender = table.appender();
        let (staged, err) = fill(&mut appender, up);
        assert_eq!(staged, max);
        assert!(matches!(err, Error::AppenderFull));
        appender.commit();

        let batch: Vec<_> = (0..max as i64 - 1).map(|ts| (up, ts, 2.0)).collect();
        commit(&table, &batch);
        commit(&table, &[(up, 0, 3.0), (up, 1, 3.0)]);
        let sealed = flush_sealed(&table);
        let lens: Vec<_> = sealed.iter().map(|rows| rows[0].1.len()).collect();
        assert_eq!(lens, [max, max - 1]);
        assert_eq!(table.len(), 2);
    }

    #[test]
    fn tables_never_outgrow_a_batch() {
        for max_table_samples in [i32::MAX as usize + 1, usize::MAX] {
            let table = table(Limits {
                max_table_samples,
                ..LIMITS
            });
            let max = table.inner.max_table_segments * SEGMENT_LEN;
            assert!(i32::try_from(max).is_ok());
            assert!(i32::try_from(max + SEGMENT_LEN).is_err());
        }
    }

    #[test]
    fn evicted_series_make_room_and_stale_references_are_rejected() {
        let table = table(Limits {
            max_series_bytes: 1_000,
            ..EVICT_AT_ONCE
        });
        // Far more series than fit at once, half of them without samples.
        for i in 0..200 {
            let name = format!("m{i}");
            // The labels are borrowed for longer than the name.
            const LABELS: &[(&str, &str)] = &[("job", "api")];
            let labels = LABELS.iter().copied();
            let series = table.register(&name, labels).unwrap();
            if i % 2 == 0 {
                commit(&table, &[(series, 1, 1.0)]);
                assert_eq!(flush_all(&table), [[row(&name, &[(1, 1.0)])]]);
            }
            table.rotate();
            assert!(matches!(
                table.appender().append(series, Sample::new(2, 0.0)),
                Err(Error::UnknownSeries)
            ));
        }
    }

    #[test]
    fn appenders_tables_and_snapshots_keep_their_series() {
        let table = table(EVICT_AT_ONCE);
        let a = table.register("a", []).unwrap();
        let mut appender = table.appender();
        appender.append(a, Sample::new(1, 1.0)).unwrap();
        // Retires `a`. From here on its slot must not go to another series.
        table.rotate();
        let reuse = |name: &str| {
            for _ in 0..3 {
                table.rotate();
            }
            table.register(name, []).unwrap()
        };
        assert!(appender.append(a, Sample::new(2, 2.0)).is_err());
        let b = reuse("b");
        appender.append(b, Sample::new(1, 10.0)).unwrap();
        appender.commit();
        reuse("c");
        let expected = [row("a", &[(1, 1.0)]), row("b", &[(1, 10.0)])];

        let snapshot = table.snapshot();
        assert_eq!(flush_all(&table), std::slice::from_ref(&expected));
        reuse("d");
        let built: Vec<_> = snapshot.map(|t| rows(&t.build().unwrap())).collect();
        assert_eq!(built, [expected]);
    }

    /// Writers hold on to references while flushers evict as aggressively as possible. Every sample
    /// carries the number of its series, so that mixing up series shows.
    #[test]
    fn eviction_never_loses_or_misattributes_samples() {
        const WRITERS: usize = 6;
        const ROUNDS: usize = 3000;
        const SERIES: usize = 40;
        let table = table(Limits {
            max_table_samples: SEGMENT_LEN,
            ..EVICT_AT_ONCE
        });
        let names: Vec<String> = (0..SERIES).map(|i| format!("m{i:02}")).collect();
        let check = |rows: Vec<Row>| {
            let mut count = 0;
            for (name, samples) in rows {
                for (_, value) in samples {
                    assert_eq!(name, names[value as usize]);
                    count += 1;
                }
            }
            count
        };
        let done = &AtomicBool::new(false);
        let (flushed, stale) = thread::scope(|scope| {
            let writers: Vec<_> = (0..WRITERS)
                .map(|writer| {
                    let (table, names) = (&table, &names);
                    scope.spawn(move || {
                        let register = |series: usize| table.register(&names[series], []).unwrap();
                        let mut refs: Vec<_> = (0..SERIES).map(register).collect();
                        let mut stale = 0;
                        for round in 0..ROUNDS {
                            let mut appender = table.appender();
                            for i in 0..3 {
                                // Moves through the series slowly, so that most are idle.
                                let series = (round / 50 * 7 + writer + i) % SERIES;
                                let ts = (round * WRITERS + writer) as i64;
                                let sample = Sample::new(ts, series as f64);
                                while let Err(err) = appender.append(refs[series], sample) {
                                    assert!(matches!(err, Error::UnknownSeries));
                                    refs[series] = register(series);
                                    stale += 1;
                                }
                                if i == 1 {
                                    thread::yield_now();
                                }
                            }
                            appender.commit();
                        }
                        stale
                    })
                })
                .collect();
            let flushers: Vec<_> = (0..2)
                .map(|_| {
                    let (table, check) = (&table, &check);
                    scope.spawn(move || {
                        let mut flushed = 0;
                        // Build snapshots long after taking them.
                        let mut snapshots = VecDeque::new();
                        while !done.load(Ordering::Relaxed) {
                            snapshots.push_back(table.snapshot());
                            if snapshots.len() > 5 {
                                for table in snapshots.pop_front().into_iter().flatten() {
                                    check(rows(&table.build().unwrap()));
                                }
                            }
                            flushed += flush_all(table).into_iter().map(check).sum::<usize>();
                        }
                        flushed
                    })
                })
                .collect();
            let stale: usize = writers.into_iter().map(|w| w.join().unwrap()).sum();
            done.store(true, Ordering::Relaxed);
            let flushed: usize = flushers.into_iter().map(|f| f.join().unwrap()).sum();
            (flushed, stale)
        });
        assert!(
            stale > 0,
            "the test must evict series that are still written"
        );
        let rest: usize = flush_all(&table).into_iter().map(check).sum();
        assert_eq!(flushed + rest, WRITERS * ROUNDS * 3);
    }

    #[test]
    fn columns_and_batches_are_staged_completely_or_not_at_all() {
        let table = table(Limits {
            max_sample_bytes: 3 * SEGMENT_BYTES,
            ..LIMITS
        });
        let up = table.register("up", []).unwrap();
        let stale = SeriesRef { state: 2, ..up };
        let columns = |n: usize| (vec![up; n], (0..n as i64).collect(), vec![1.0; n]);
        let (mut series, timestamps, values): (_, Vec<_>, _) = columns(2 * SEGMENT_LEN);
        let mut appender = table.appender();
        appender.append(up, Sample::new(-1, 1.0)).unwrap();
        appender
            .append_columns(&series, &timestamps, &values)
            .unwrap();
        assert_eq!(appender.len(), 2 * SEGMENT_LEN + 1);

        let full = appender.append_columns(&series, &timestamps, &values);
        assert!(matches!(full, Err(Error::SamplesFull)));
        series[5] = stale;
        let unknown = appender.append_columns(&series[..6], &timestamps[..6], &values[..6]);
        assert!(matches!(unknown, Err(Error::UnknownSeries)));
        assert_eq!(appender.len(), 2 * SEGMENT_LEN + 1);
        appender.append_columns(&[], &[], &[]).unwrap();
        appender.commit();
        table.rotate();

        let batch = RecordBatch::try_from_iter([
            ("ts", Arc::new(Int64Array::from(vec![7, 8])) as ArrayRef),
            ("job", Arc::new(StringArray::from(vec!["a", "b"]))),
            ("value", Arc::new(Float64Array::from(vec![1.5, 2.5]))),
        ])
        .unwrap();
        let layout = BatchLayout::new(MetricName::Constant("m".to_owned()), "ts", "value");
        let series_bytes = table.series_bytes();
        let full = table.appender().append_batch(&batch, &layout);
        assert!(matches!(full, Err(Error::SamplesFull)));
        assert_eq!(table.series_bytes(), series_bytes, "registered a series");
        let flushed = flush_sealed(&table);
        let expected: Vec<_> = (-1..2 * SEGMENT_LEN as i64).map(|ts| (ts, 1.0)).collect();
        assert_eq!(flushed, [[row("up", &expected)]]);

        let mut appender = table.appender();
        assert_eq!(appender.append_batch(&batch, &layout).unwrap(), 2);
        appender.commit();
        let flushed = flush_all(&table);
        assert_eq!(flushed, [[row("m", &[(7, 1.5)]), row("m", &[(8, 2.5)])]]);
    }

    #[test]
    fn batches_that_do_not_fit_register_no_series() {
        let table = table(Limits {
            max_table_samples: SEGMENT_LEN,
            ..LIMITS
        });
        // Every row has another series, and only those with a value count.
        let batch = |samples: usize| {
            let rows = 2 * samples;
            let hosts = (0..rows).map(|row| row.to_string());
            let values = (0..rows).map(|row| (row % 2 == 1).then_some(1.0));
            RecordBatch::try_from_iter_with_nullable([
                (
                    "ts",
                    Arc::new(Int64Array::from(vec![1; rows])) as ArrayRef,
                    true,
                ),
                ("host", Arc::new(StringArray::from_iter_values(hosts)), true),
                ("value", Arc::new(Float64Array::from_iter(values)), true),
            ])
            .unwrap()
        };
        let layout = BatchLayout::new(MetricName::Constant("m".to_owned()), "ts", "value");
        let mut appender = table.appender();
        let full = appender.append_batch(&batch(SEGMENT_LEN + 1), &layout);
        assert!(matches!(full, Err(Error::AppenderFull)));
        assert_eq!((table.series_bytes(), table.sample_bytes()), (0, 0));
        let staged = appender.append_batch(&batch(SEGMENT_LEN), &layout).unwrap();
        assert_eq!((staged, appender.len()), (SEGMENT_LEN, SEGMENT_LEN));
    }

    #[test]
    #[should_panic(expected = "columns differ in length")]
    fn column_lengths_are_checked_before_references() {
        let table = table(LIMITS);
        let up = table.register("up", []).unwrap();
        let stale = SeriesRef { state: 2, ..up };
        let _ = table.appender().append_columns(&[stale], &[1], &[]);
    }

    /// Makes `duration` pass for a table that nothing else refers to.
    fn advance(table: &mut MemTable, duration: Duration) {
        Arc::get_mut(&mut table.inner).unwrap().skipped += duration;
    }

    #[test]
    fn flushed_samples_keep_series_from_being_evicted() {
        const SECOND: Duration = Duration::from_secs(1);
        let mut table = table(Limits {
            series_idle_timeout: 100 * SECOND,
            ..LIMITS
        });
        let idle = table.register("idle", []).unwrap();
        let busy = table.register("busy", []).unwrap();
        advance(&mut table, 60 * SECOND);
        commit(&table, &[(busy, 1, 1.0)]);
        assert_eq!(flush_all(&table).len(), 1);

        // `idle` was last used 110 seconds ago, and `busy` 50 seconds ago.
        advance(&mut table, 50 * SECOND);
        table.rotate();
        let mut appender = table.appender();
        assert!(matches!(
            appender.append(idle, Sample::new(2, 2.0)),
            Err(Error::UnknownSeries)
        ));
        appender.append(busy, Sample::new(2, 2.0)).unwrap();
        drop(appender);

        advance(&mut table, 60 * SECOND);
        table.rotate();
        assert!(table.appender().append(busy, Sample::new(3, 3.0)).is_err());
    }

    #[test]
    fn eviction_frees_series_at_once_unless_something_older_is_left() {
        let mut table = table(EVICT_AT_ONCE);
        table.register("a", []).unwrap();
        table.rotate();
        assert!(table.is_unused());

        table.register("b", []).unwrap();
        let appender = table.appender();
        table.rotate();
        assert!(!table.inner.registry().is_empty());
        drop(appender);
        table.rotate();
        assert!(table.is_unused());

        // The same goes for finishing a flush.
        let up = table.register("up", []).unwrap();
        commit(&table, &[(up, 1, 1.0)]);
        assert_eq!(flush_all(&table).len(), 1);
        assert!(table.is_unused());
    }

    #[test]
    fn limits_never_evict_unless_a_timeout_is_set() {
        let limits = Limits::new(1, 2, 3);
        let expected = Limits {
            max_sample_bytes: 1,
            max_table_samples: 2,
            max_series_bytes: 3,
            series_idle_timeout: Duration::MAX,
        };
        assert_eq!(limits, expected);
        let limits = limits.with_series_idle_timeout(Duration::from_secs(4));
        assert_eq!(limits.series_idle_timeout, Duration::from_secs(4));
    }

    #[test]
    fn idle_time_counts_until_the_oldest_unflushed_table_was_sealed() {
        const SECOND: Duration = Duration::from_secs(1);
        let mut table = table(Limits {
            series_idle_timeout: 100 * SECOND,
            ..LIMITS
        });
        let flushed = table.register("flushed", []).unwrap();
        let waiting = table.register("waiting", []).unwrap();
        commit(&table, &[(flushed, 1, 1.0)]);
        table.rotate();
        advance(&mut table, 150 * SECOND);

        // The table sealed 150 seconds ago is not flushed yet and could hold samples of either
        // series, so neither is idle.
        table.rotate();
        let mut appender = table.appender();
        appender.append(waiting, Sample::new(2, 2.0)).unwrap();
        drop(appender);

        // `flushed` was last used when its table was sealed, not when the flush finished.
        table.next_flush().unwrap().finish();
        assert!(matches!(
            table.appender().append(flushed, Sample::new(2, 2.0)),
            Err(Error::UnknownSeries)
        ));
    }

    #[test]
    fn only_tables_that_nothing_else_refers_to_are_unused() {
        let mut table = table(EVICT_AT_ONCE);
        // An empty snapshot does not refer to the table.
        let empty = table.snapshot();
        assert!(table.is_unused());
        drop(empty);

        // Like a sealed table whose flush is still finishing.
        let finishing = Arc::clone(&table.inner);
        assert!(!table.is_unused());
        drop(finishing);
        assert!(table.is_unused());
    }

    #[test]
    fn snapshots_let_go_of_series_once_they_return_their_last_table() {
        let mut table = table(EVICT_AT_ONCE);
        let up = table.register("up", []).unwrap();
        commit(&table, &[(up, 1, 1.0)]);
        table.rotate();
        commit(&table, &[(up, 2, 2.0)]);
        let mut snapshot = table.snapshot();
        assert_eq!(snapshot.len(), 2);
        assert_eq!(flush_all(&table).len(), 2);

        // `up` is retired, but the snapshot can still build its samples, and keeps them after
        // returning a table that is not its last.
        let first = snapshot.next().unwrap();
        assert_eq!(rows(&first.build().unwrap()), [row("up", &[(1, 1.0)])]);
        drop(first);
        table.rotate();
        assert!(!table.is_unused());

        let last = snapshot.next().unwrap();
        assert_eq!(rows(&last.build().unwrap()), [row("up", &[(2, 2.0)])]);
        drop(last);
        table.rotate();
        assert!(table.is_unused());
        assert!(snapshot.next().is_none());
    }

    #[test]
    fn finishing_a_flush_frees_samples_before_waiting_for_eviction() {
        let table = table(LIMITS);
        let up = table.register("up", []).unwrap();
        commit(&table, &[(up, 1, 1.0)]);
        table.rotate();
        let sealed = table.next_flush().unwrap();
        // Eviction needs the registry exclusively, and has to wait for this guard.
        let registry = table.inner.registry();
        let flusher = thread::spawn(move || sealed.finish());
        let deadline = Instant::now() + Duration::from_secs(10);
        while table.sample_bytes() > 0 && Instant::now() < deadline {
            thread::yield_now();
        }
        let sample_bytes = table.sample_bytes();
        drop(registry);
        flusher.join().unwrap();
        assert_eq!(sample_bytes, 0);
    }

    #[test]
    fn snapshot_tables_have_the_ids_of_sealed_tables() {
        let table = table(EVICT_AT_ONCE);
        let register = |name| table.register(name, []).unwrap();
        commit(&table, &[(register("a"), 1, 1.0)]);
        table.rotate();
        commit(&table, &[(register("b"), 2, 2.0)]);
        let tables: Vec<_> = table.snapshot().collect();
        table.rotate();
        let sealed: Vec<_> = std::iter::from_fn(|| table.next_flush()).collect();
        let sealed_ids: Vec<_> = sealed.iter().map(SealedTable::id).collect();
        let ids: Vec<_> = tables.iter().map(SnapshotTable::id).collect();
        assert_eq!(ids, sealed_ids);
        assert!(ids.is_sorted_by(|a, b| a < b));
        assert_eq!(tables[1].sample_count(), 1);

        // Tables keep their series after the snapshot is gone, and can outlive the `MemTable`.
        sealed.into_iter().for_each(SealedTable::finish);
        table.rotate();
        table.register("c", []).unwrap();
        drop(table);
        let built = thread::spawn(move || {
            let built = tables.iter().map(|table| rows(&table.build().unwrap()));
            built.collect::<Vec<_>>()
        });
        let expected = [[row("a", &[(1, 1.0)])], [row("b", &[(2, 2.0)])]];
        assert_eq!(built.join().unwrap(), expected);
    }

    /// Eight writers overload a small table. Limits hold at all times, snapshots only see whole
    /// commits, and every accepted sample is flushed.
    #[test]
    fn overload_respects_limits_and_keeps_commits_whole() {
        const BATCH: i64 = 1500;
        let limits = Limits {
            max_sample_bytes: 20 * SEGMENT_BYTES,
            max_table_samples: 4 * SEGMENT_LEN,
            max_series_bytes: 10_000,
            ..LIMITS
        };
        let table = table(limits);
        let check = || {
            assert!(table.sample_bytes() <= limits.max_sample_bytes);
            assert!(table.series_bytes() <= limits.max_series_bytes);
        };
        let count = |built: Result<BuiltBatch>| {
            let count = built.unwrap().meta.sample_count;
            assert_eq!(count % BATCH as u64, 0, "a commit was split");
            count
        };
        let flush = || {
            let mut flushed = 0;
            table.rotate();
            while let Some(sealed) = table.next_flush() {
                flushed += count(sealed.build());
                sealed.finish();
            }
            flushed
        };
        let (accepted, rejected, flushed) = thread::scope(|scope| {
            let writers: Vec<_> = (0..8)
                .map(|writer| {
                    let (table, check) = (&table, &check);
                    scope.spawn(move || {
                        let up = table.register("up", []).unwrap();
                        let (mut accepted, mut rejected) = (0, 0);
                        for i in 0..500 {
                            // More new series than fit.
                            let _ = table.register(&format!("m{writer}_{i}"), []);
                            let mut appender = table.appender();
                            let staged = (0..BATCH).try_for_each(|j| {
                                let ts = (writer * 500 + i) * BATCH + j;
                                appender.append(up, Sample::new(ts, 1.0))
                            });
                            check();
                            if staged.is_ok() {
                                appender.commit();
                                accepted += BATCH as u64;
                            } else {
                                rejected += 1;
                            }
                        }
                        (accepted, rejected)
                    })
                })
                .collect();
            let mut flushed = 0;
            while !writers.iter().all(|writer| writer.is_finished()) {
                check();
                table.snapshot().for_each(|t| {
                    count(t.build());
                });
                flushed += flush();
            }
            let counts = writers.into_iter().map(|writer| writer.join().unwrap());
            let (accepted, rejected) =
                counts.fold((0, 0), |sum: (u64, u64), n| (sum.0 + n.0, sum.1 + n.1));
            (accepted, rejected, flushed)
        });
        assert!(rejected > 0, "the test must reach the limit");
        assert_eq!(flushed + flush(), accepted, "no accepted sample is lost");
        assert_eq!(table.sample_bytes(), 0);
    }
}
