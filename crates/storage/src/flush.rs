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

//! Read access to committed samples: sealed tables on their way to storage, and snapshots.

use std::sync::Arc;
use std::vec;

use prometheus_schema::BuiltBatch;

use crate::Result;
use crate::log::Table;
use crate::mem_table::Inner;

/// A sealed table that is ready to be flushed, from [`MemTable::next_flush`](crate::MemTable::next_flush).
///
/// Its samples stay visible to snapshots until [`finish`](Self::finish). Dropping it without finishing
/// puts the table back in line, so a failed write is retried by a later call to
/// [`MemTable::next_flush`](crate::MemTable::next_flush).
///
/// It owns what it needs, so it can be moved to another thread, for example to build the batch there.
#[derive(Debug)]
#[must_use = "a table is flushed again unless it is finished"]
pub struct SealedTable {
    owner: Arc<Inner>,
    /// `None` once finished.
    table: Option<Arc<Table>>,
    sealed_ms: u64,
}

impl SealedTable {
    pub(crate) fn new(owner: Arc<Inner>, table: Arc<Table>, sealed_ms: u64) -> Self {
        Self {
            owner,
            table: Some(table),
            sealed_ms,
        }
    }

    fn table(&self) -> &Table {
        self.table.as_ref().expect("only `finish` takes the table")
    }

    /// Returns a number that increases with every sealed table.
    ///
    /// When two tables have a sample for the same series and timestamp, the one in the table with the
    /// higher id was committed later.
    ///
    /// Only compare ids from the same [`MemTable`](crate::MemTable), or from the same tenant of a
    /// [`Tenants`](crate::Tenants) collection, where they keep increasing even if the tenant is removed
    /// and created again. Ids start over at 0 with a new `MemTable` or `Tenants`, so also after a
    /// restart: they are only unique and ordered until the process restarts.
    pub fn id(&self) -> u64 {
        self.table().id()
    }

    /// Returns the number of samples, counting duplicates.
    pub fn sample_count(&self) -> usize {
        self.table().len()
    }

    /// Builds the batch to write to storage.
    ///
    /// Waits for other builds of the same [`MemTable`](crate::MemTable), and for those of all other tenants if it belongs
    /// to a [`Tenants`](crate::Tenants) collection. Does not block writers.
    ///
    /// # Errors
    ///
    /// Fails if the labels do not fit in one batch, which can hold 2 GiB of those that are not shredded.
    /// Trying again does not help then, and [`MemTable::next_flush`](crate::MemTable::next_flush) keeps
    /// returning this table first once it is dropped. Call [`finish`](Self::finish) to give up its samples. A lower
    /// [`Limits::max_table_samples`](crate::Limits::max_table_samples) avoids this, because it also
    /// limits the number of series per table.
    pub fn build(&self) -> Result<BuiltBatch> {
        self.owner.build(self.table())
    }

    /// Removes the samples from memory, then evicts idle series.
    ///
    /// Call this once the batch is stored and readers can find it there.
    pub fn finish(mut self) {
        if let Some(table) = self.table.take() {
            self.owner.finish_flush(table, self.sealed_ms);
        }
    }
}

impl Drop for SealedTable {
    fn drop(&mut self) {
        if let Some(table) = &self.table {
            self.owner.log().unclaim(table.id());
        }
    }
}

/// All samples that were committed when [`MemTable::snapshot`](crate::MemTable::snapshot) was called.
///
/// Iterating returns one [`SnapshotTable`] per table, oldest first. Build and drop them one after the
/// other, so that only one batch has to be in memory at a time. A series can appear in several batches.
/// When they have samples with the same timestamp, the later batch wins.
///
/// The samples of a table count towards [`Limits::max_sample_bytes`](crate::Limits::max_sample_bytes),
/// even if they are flushed in the meantime, until its [`SnapshotTable`] is dropped, or the snapshot if
/// the table was never returned. Series that are evicted in the meantime stay in memory until the
/// snapshot and every [`SnapshotTable`] it returned are dropped. The snapshot lets go of them as soon
/// as it returns its last table.
///
/// Neither the snapshot nor its tables borrow the [`MemTable`](crate::MemTable), so they can be moved to
/// other threads or into streams.
#[derive(Debug)]
pub struct Snapshot {
    tables: vec::IntoIter<Arc<Table>>,
    /// `None` without tables, and once the last one is returned.
    registration: Option<Arc<Registration>>,
}

impl Snapshot {
    /// Registers the snapshot with `owner` if there are `tables`. Takes `owner` by reference, so
    /// that an empty snapshot does not keep the table alive.
    pub(crate) fn new(owner: &Arc<Inner>, tables: Vec<Arc<Table>>) -> Self {
        let registration = tables.first().map(|table| {
            Arc::new(Registration {
                owner: Arc::clone(owner),
                oldest: table.id(),
            })
        });
        Self {
            tables: tables.into_iter(),
            registration,
        }
    }
}

impl Iterator for Snapshot {
    type Item = SnapshotTable;

    fn next(&mut self) -> Option<Self::Item> {
        let table = self.tables.next()?;
        let registration = if self.tables.len() == 0 {
            self.registration.take()
        } else {
            self.registration.clone()
        };
        Some(SnapshotTable {
            table,
            registration: registration.expect("a snapshot with tables is registered"),
        })
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.tables.size_hint()
    }
}

impl ExactSizeIterator for Snapshot {}

/// One table of a [`Snapshot`].
///
/// Nothing is built until [`build`](Self::build), so tables that are not needed cost nothing.
#[derive(Debug)]
pub struct SnapshotTable {
    table: Arc<Table>,
    registration: Arc<Registration>,
}

impl SnapshotTable {
    /// Returns the id that [`SealedTable::id`] returns for the same table.
    ///
    /// A table that was not sealed yet has the id it will be sealed with, and may get more samples until
    /// then. So if storage already has a batch with this id from the same table, written since the
    /// process started, that batch has all samples of this table, and there is no need to build it.
    ///
    /// Ids are only unique and ordered until the process restarts, when they start over at 0. Storage
    /// that keeps batches across restarts must not compare them with ids from before.
    pub fn id(&self) -> u64 {
        self.table.id()
    }

    /// Returns the number of samples, counting duplicates.
    pub fn sample_count(&self) -> usize {
        self.table.len()
    }

    /// Builds the batch with the samples of this table.
    ///
    /// Waits for other builds and fails like [`SealedTable::build`].
    pub fn build(&self) -> Result<BuiltBatch> {
        self.registration.owner.build(&self.table)
    }
}

/// Keeps the series of a snapshot from being freed while it or any of its tables exists.
#[derive(Debug)]
struct Registration {
    owner: Arc<Inner>,
    /// Id of the first table.
    oldest: u64,
}

impl Drop for Registration {
    fn drop(&mut self) {
        self.owner.log().finish_snapshot(self.oldest);
    }
}
