//! Experimental in-memory sample storage for Prometheus in Rust.
//!
//! [`MemTable`] collects samples in memory and returns them as Arrow batches in the
//! `chunk_hot_variant_v1` layout of [`prometheus_schema`]. WAL, persistent storage, and block formats
//! will follow SIG design docs for
//! [PROM-116](https://github.com/prometheus/proposals/blob/main/proposals/0116-horizontally-scalable-prometheus.md).

mod batch;
mod budget;
mod build;
mod chunk_batch;
mod error;
mod flush;
mod log;
mod mem_table;
mod series;
mod tenants;

pub use batch::{BatchLayout, MetricName};
pub use error::{Error, Result};
pub use flush::{SealedTable, Snapshot, SnapshotTable};
pub use mem_table::{Appender, Limits, MemTable};
pub use series::SeriesRef;
pub use tenants::{TenantLimits, Tenants};
