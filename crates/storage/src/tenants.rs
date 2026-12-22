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

//! Separate tables for tenants that share one memory limit.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError, RwLock};

use prometheus_schema::SchemaConfig;

use crate::budget::Budget;
use crate::{Error, Limits, MemTable, Result};

/// Hard limits of a [`Tenants`] collection.
///
/// Create it with [`new`](Self::new), so that adding a limit later does not break callers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct TenantLimits {
    /// Bytes for the samples and series of all tenants together.
    ///
    /// Tenants are fully isolated if this covers the sum of their own limits. With less, one tenant
    /// can use up memory that another one could still claim.
    pub max_total_bytes: usize,
    /// Number of tenants. Each takes about 2 KiB on top of `max_total_bytes`.
    pub max_tenants: usize,
    /// Limits of each tenant, unless it is created with
    /// [`table_with_limits`](Tenants::table_with_limits).
    pub per_tenant: Limits,
}

impl TenantLimits {
    /// Returns limits for up to `max_tenants` tenants with `per_tenant` limits each, which use at most
    /// `max_total_bytes` together.
    pub const fn new(max_total_bytes: usize, max_tenants: usize, per_tenant: Limits) -> Self {
        Self {
            max_total_bytes,
            max_tenants,
            per_tenant,
        }
    }
}

/// One [`MemTable`] per tenant, each with its own limits, below a shared limit for all of them.
///
/// Tenants share neither series nor locks for writing, so one that hits its limits or floods its table
/// with commits does not slow down the writes of others. Building batches is the exception: only one
/// is built at a time over all tenants, so that its working memory does not multiply.
///
/// # Example
///
/// ```
/// use std::time::Duration;
///
/// use prometheus_schema::{Sample, SchemaConfig};
/// use prometheus_storage::{Limits, TenantLimits, Tenants};
///
/// # fn main() -> prometheus_storage::Result<()> {
/// let tenants = Tenants::new(
///     SchemaConfig::default(),
///     TenantLimits::new(
///         1 << 30,
///         1_000,
///         Limits::new(64 << 20, 1 << 19, 32 << 20)
///             .with_series_idle_timeout(Duration::from_secs(15 * 60)),
///     ),
/// );
///
/// let table = tenants.table("team-a")?;
/// let up = table.register("up", [("job", "api")])?;
/// let mut appender = table.appender();
/// appender.append(up, Sample::new(1_000, 1.0))?;
/// appender.commit();
///
/// // In a background thread, on a timer:
/// for (tenant, table) in tenants.tables() {
///     table.rotate();
///     while let Some(sealed) = table.next_flush() {
///         let _batch = sealed.build()?; // Write it to the storage of `tenant`.
///         sealed.finish();
///     }
/// }
/// tenants.remove_unused();
/// # Ok(())
/// # }
/// ```
#[derive(Debug)]
pub struct Tenants {
    config: SchemaConfig,
    limits: TenantLimits,
    total: Arc<Budget>,
    build: Arc<Mutex<()>>,
    tables: RwLock<Tables>,
}

#[derive(Debug, Default)]
struct Tables {
    by_tenant: BTreeMap<Arc<str>, Arc<MemTable>>,
    /// Higher than the id of every table that removed tenants have sealed. New tenants start here, so
    /// that ids keep increasing for one that comes back.
    first_table: u64,
}

impl Tenants {
    /// Creates a collection without tenants, whose batches all follow `config`.
    #[must_use]
    pub fn new(config: SchemaConfig, limits: TenantLimits) -> Self {
        Self {
            config,
            limits,
            total: Arc::new(Budget::new(limits.max_total_bytes, None)),
            build: Arc::default(),
            tables: RwLock::default(),
        }
    }

    /// Returns the table of a tenant, creating it with the default limits if necessary.
    ///
    /// Returns [`Error::TooManyTenants`] if there is no room for a new one.
    pub fn table(&self, tenant: &str) -> Result<Arc<MemTable>> {
        self.table_with_limits(tenant, self.limits.per_tenant)
    }

    /// Like [`table`](Self::table), but with specific limits for a new tenant.
    ///
    /// The limits of a tenant that already exists do not change.
    pub fn table_with_limits(&self, tenant: &str, limits: Limits) -> Result<Arc<MemTable>> {
        if let Some(table) = self.get(tenant) {
            return Ok(table);
        }
        let mut tables = self.tables.write().unwrap_or_else(PoisonError::into_inner);
        if let Some(table) = tables.by_tenant.get(tenant) {
            return Ok(Arc::clone(table));
        }
        if tables.by_tenant.len() >= self.limits.max_tenants {
            return Err(Error::TooManyTenants);
        }
        let table = Arc::new(MemTable::with_shared(
            self.config.clone(),
            limits,
            Some(Arc::clone(&self.total)),
            Arc::clone(&self.build),
            tables.first_table,
        ));
        tables.by_tenant.insert(tenant.into(), Arc::clone(&table));
        Ok(table)
    }

    /// Returns the table of a tenant that already exists.
    pub fn get(&self, tenant: &str) -> Option<Arc<MemTable>> {
        let tables = self.tables.read().unwrap_or_else(PoisonError::into_inner);
        tables.by_tenant.get(tenant).map(Arc::clone)
    }

    /// Returns all tenants and their tables, sorted by tenant.
    pub fn tables(&self) -> Vec<(Arc<str>, Arc<MemTable>)> {
        let tables = self.tables.read().unwrap_or_else(PoisonError::into_inner);
        tables
            .by_tenant
            .iter()
            .map(|(tenant, table)| (Arc::clone(tenant), Arc::clone(table)))
            .collect()
    }

    /// Returns the memory used by the samples and series of all tenants. Never exceeds
    /// [`TenantLimits::max_total_bytes`].
    pub fn total_bytes(&self) -> usize {
        self.total.used()
    }

    /// Removes tenants whose table has neither samples nor series left and is not in use elsewhere.
    ///
    /// Series only go away after [`Limits::series_idle_timeout`].
    pub fn remove_unused(&self) {
        let mut tables = self.tables.write().unwrap_or_else(PoisonError::into_inner);
        let Tables {
            by_tenant,
            first_table,
        } = &mut *tables;
        by_tenant.retain(|_, table| {
            // Nobody can get at a table while the map is locked, so an unshared one stays unshared.
            let unused = Arc::get_mut(table).is_some_and(|table| table.is_unused());
            if unused {
                *first_table = table.next_sealed_id().max(*first_table);
            }
            !unused
        });
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use prometheus_schema::Sample;

    use super::*;
    use crate::SeriesRef;
    use crate::log::{SEGMENT_BYTES, SEGMENT_LEN};

    const PER_TENANT: Limits = Limits {
        max_sample_bytes: 4 * SEGMENT_BYTES,
        max_table_samples: 100 * SEGMENT_LEN,
        max_series_bytes: SEGMENT_BYTES,
        series_idle_timeout: Duration::ZERO,
    };

    fn tenants(max_total_bytes: usize) -> Tenants {
        let limits = TenantLimits {
            max_total_bytes,
            max_tenants: 2,
            per_tenant: PER_TENANT,
        };
        Tenants::new(SchemaConfig::default(), limits)
    }

    /// Commits as many full segments as possible.
    fn fill(table: &MemTable, up: SeriesRef) -> (usize, Error) {
        for segments in 0.. {
            let mut appender = table.appender();
            let (series, ts, values) = ([up; SEGMENT_LEN], [1; SEGMENT_LEN], [1.0; SEGMENT_LEN]);
            if let Err(err) = appender.append_columns(&series, &ts, &values) {
                return (segments, err);
            }
            appender.commit();
        }
        unreachable!("tables are bounded")
    }

    #[test]
    fn a_full_tenant_does_not_affect_others() {
        let tenants = tenants(usize::MAX);
        let (a, b) = (tenants.table("a").unwrap(), tenants.table("b").unwrap());
        let up_a = a.register("up", []).unwrap();
        let up_b = b.register("up", []).unwrap();
        assert!(matches!(fill(&a, up_a), (4, Error::SamplesFull)));
        assert!(matches!(
            b.appender().append(up_a, Sample::new(1, 1.0)),
            Err(Error::UnknownSeries)
        ));
        assert!(matches!(fill(&b, up_b), (4, Error::SamplesFull)));
        assert!(matches!(tenants.table("c"), Err(Error::TooManyTenants)));
        assert!(Arc::ptr_eq(&tenants.table("a").unwrap(), &a));
        assert_eq!(
            tenants.total_bytes(),
            8 * SEGMENT_BYTES + a.series_bytes() + b.series_bytes()
        );
    }

    #[test]
    fn all_tenants_share_the_total_limit_and_return_what_they_used() {
        let tenants = tenants(6 * SEGMENT_BYTES);
        let a = tenants.table("a").unwrap();
        let limits = Limits {
            max_sample_bytes: usize::MAX,
            ..PER_TENANT
        };
        let b = tenants.table_with_limits("b", limits).unwrap();
        let up_a = a.register("up", []).unwrap();
        let up_b = b.register("up", []).unwrap();
        assert!(matches!(fill(&a, up_a), (4, Error::SamplesFull)));
        // The series of both take a part of the sixth segment.
        assert!(matches!(fill(&b, up_b), (1, Error::TotalFull)));
        assert!(tenants.total_bytes() <= 6 * SEGMENT_BYTES);

        a.rotate();
        a.next_flush().unwrap().finish();
        assert!(matches!(fill(&b, up_b), (4, Error::TotalFull)));

        // `a` is empty, but in use.
        tenants.remove_unused();
        assert_eq!(tenants.tables().len(), 2);
        drop(a);
        tenants.remove_unused();
        let left: Vec<_> = tenants.tables().into_iter().map(|(t, _)| t).collect();
        assert_eq!(left, [Arc::from("b")]);
        assert_eq!(tenants.total_bytes(), b.sample_bytes() + b.series_bytes());
        drop((b, tenants));
    }

    #[test]
    fn tenants_with_series_or_samples_are_not_removed() {
        let tenants = tenants(usize::MAX);
        let is_kept = || {
            tenants.remove_unused();
            tenants.get("a").is_some()
        };
        // No reference to the table is left at any check.
        let table = || tenants.table("a").unwrap();
        let up = table().register("up", []).unwrap();
        assert!(is_kept(), "has a series");

        let table_a = table();
        let mut appender = table_a.appender();
        appender.append(up, Sample::new(1, 1.0)).unwrap();
        appender.commit();
        drop(table_a);
        assert!(is_kept(), "has samples");

        let snapshot = table().snapshot();
        table().rotate();
        table().next_flush().unwrap().finish();
        assert!(table().is_empty());
        assert!(is_kept(), "has samples in a snapshot");
        drop(snapshot);
        table().rotate();
        assert!(!is_kept());
        assert_eq!(tenants.total_bytes(), 0);
    }

    #[test]
    fn table_ids_keep_increasing_when_a_tenant_comes_back() {
        let tenants = tenants(usize::MAX);
        let flush = |tenant: &str| {
            let table = tenants.table(tenant).unwrap();
            let up = table.register("up", []).unwrap();
            fill(&table, up);
            table.rotate();
            let sealed = table.next_flush().unwrap();
            let id = sealed.id();
            sealed.finish();
            id
        };
        assert_eq!([flush("a"), flush("a"), flush("b")], [0, 1, 0]);
        tenants.remove_unused();
        assert!(tenants.tables().is_empty());
        assert_eq!([flush("b"), flush("a"), flush("a")], [2, 2, 3]);
    }
}
