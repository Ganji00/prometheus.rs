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

use crate::log::Table;
use crate::{MemTable, Result};

/// A sealed table that is ready to be flushed, from [`MemTable::next_flush`].
///
/// Its samples stay visible to snapshots until [`finish`](Self::finish). Dropping it without finishing
/// puts the table back in line, so a failed write is retried by a later call to
/// [`MemTable::next_flush`].
#[derive(Debug)]
#[must_use = "a table is flushed again unless it is finished"]
pub struct SealedTable<'t> {
    owner: &'t MemTable,
    table: Arc<Table>,
    sealed_ms: u64,
}

impl<'t> SealedTable<'t> {
    pub(crate) fn new(owner: &'t MemTable, table: Arc<Table>, sealed_ms: u64) -> Self {
        Self {
            owner,
            table,
            sealed_ms,
        }
    }

    /// Returns a number that increases with every sealed table.
    ///
    /// When two tables have a sample for the same series and timestamp, the one in the table with the
    /// higher id was committed later.
    ///
    /// Only compare ids from the same [`MemTable`], or from the same tenant of a
    /// [`Tenants`](crate::Tenants) collection, where they keep increasing even if the tenant is removed
    /// and created again. Ids start over with a new `MemTable` or `Tenants`, so also after a restart.
    pub fn id(&self) -> u64 {
        self.table.id()
    }

    /// Returns the number of samples, counting duplicates.
    pub fn sample_count(&self) -> usize {
        self.table.len()
    }

    /// Builds the batch to write to storage.
    ///
    /// Waits for other builds of the same [`MemTable`], and for those of all other tenants if it belongs
    /// to a [`Tenants`](crate::Tenants) collection. Does not block writers.
    ///
    /// # Errors
    ///
    /// Fails if the labels do not fit in one batch, which can hold 2 GiB of those that are not shredded.
    /// Trying again does not help then, and [`MemTable::next_flush`] keeps returning this table first
    /// once it is dropped. Call [`finish`](Self::finish) to give up its samples. A lower
    /// [`Limits::max_table_samples`](crate::Limits::max_table_samples) avoids this, because it also
    /// limits the number of series per table.
    pub fn build(&self) -> Result<BuiltBatch> {
        self.owner.build(&self.table)
    }

    /// Removes the samples from memory, then evicts idle series.
    ///
    /// Call this once the batch is stored and readers can find it there.
    pub fn finish(self) {
        self.owner.finish_flush(&self.table, self.sealed_ms);
    }
}

impl Drop for SealedTable<'_> {
    fn drop(&mut self) {
        self.owner.log().unclaim(self.table.id());
    }
}

/// All samples that were committed when [`MemTable::snapshot`] was called.
///
/// Iterating builds one batch per table, oldest first, so that only one has to be in memory at a time.
/// A series can appear in several batches. When they have samples with the same timestamp, the later
/// batch wins.
///
/// Building waits for other builds like [`SealedTable::build`], including those of all other tenants in
/// a [`Tenants`](crate::Tenants) collection.
///
/// The samples count towards [`Limits::max_sample_bytes`](crate::Limits::max_sample_bytes) until their
/// batch is built or the snapshot is dropped, even if they are flushed in the meantime.
#[derive(Debug)]
pub struct Snapshot<'t> {
    owner: &'t MemTable,
    /// Id of the first table, `None` if there were no samples.
    oldest: Option<u64>,
    tables: vec::IntoIter<Arc<Table>>,
}

impl<'t> Snapshot<'t> {
    pub(crate) fn new(owner: &'t MemTable, tables: Vec<Arc<Table>>) -> Self {
        Self {
            owner,
            oldest: tables.first().map(|table| table.id()),
            tables: tables.into_iter(),
        }
    }
}

impl Iterator for Snapshot<'_> {
    type Item = Result<BuiltBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        let table = self.tables.next()?;
        Some(self.owner.build(&table))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.tables.size_hint()
    }
}

impl ExactSizeIterator for Snapshot<'_> {}

impl Drop for Snapshot<'_> {
    fn drop(&mut self) {
        if let Some(oldest) = self.oldest {
            self.owner.log().finish_snapshot(oldest);
        }
    }
}
