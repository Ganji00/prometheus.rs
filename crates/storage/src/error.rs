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

use thiserror::Error;

/// Errors returned by [`MemTable`](crate::MemTable) and [`Appender`](crate::Appender).
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum Error {
    /// A series was registered without a metric name.
    #[error("metric name (`__name__`) must not be empty")]
    EmptyMetricName,
    /// A [`SeriesRef`](crate::SeriesRef) is stale because its series was evicted, or another table
    /// issued it.
    ///
    /// Registering the series again returns a valid reference.
    #[error("series reference is stale or belongs to a different table")]
    UnknownSeries,
    /// Taking the sample would exceed [`Limits::max_sample_bytes`](crate::Limits::max_sample_bytes).
    ///
    /// Flushing sealed tables makes room. If there are none, rotate first.
    #[error("table has reached its sample memory limit")]
    SamplesFull,
    /// The appender already holds [`Limits::max_table_samples`](crate::Limits::max_table_samples).
    ///
    /// A commit is never split between tables, so it has to fit in one.
    #[error("appender holds as many samples as a table can take")]
    AppenderFull,
    /// Adding the series would exceed [`Limits::max_series_bytes`](crate::Limits::max_series_bytes).
    ///
    /// Series that are already registered keep working. Flushing makes room by evicting series that
    /// have been idle for [`Limits::series_idle_timeout`](crate::Limits::series_idle_timeout).
    #[error("table has reached its series memory limit")]
    SeriesFull,
    /// The limit shared by all tenants is reached, see
    /// [`TenantLimits::max_total_bytes`](crate::TenantLimits::max_total_bytes).
    #[error("memory limit shared by all tenants is reached")]
    TotalFull,
    /// There are already [`TenantLimits::max_tenants`](crate::TenantLimits::max_tenants) tenants.
    #[error("too many tenants")]
    TooManyTenants,
    /// An Arrow batch does not match its [`BatchLayout`](crate::BatchLayout), or a batch passed to
    /// [`Appender::append_chunk_batch`](crate::Appender::append_chunk_batch) is a malformed
    /// `chunk_hot_variant_v1` batch.
    #[error("invalid batch: {0}")]
    InvalidBatch(String),
    /// Two different label sets hash to the same `series_id`, so the schema cannot tell them apart.
    #[error("label set of `{name}` collides with another series on series_id {series_id:#018x}")]
    SeriesIdCollision {
        /// Metric name of the rejected series.
        name: String,
        /// The shared hash.
        series_id: u64,
    },
    /// The table cannot address more series, or the label set of one series is larger than 4 GiB.
    #[error("{0} exceeds the u32 limit")]
    LimitExceeded(&'static str),
    /// Building the Arrow batch failed, or the schema of a batch passed to
    /// [`Appender::append_chunk_batch`](crate::Appender::append_chunk_batch) is not
    /// `chunk_hot_variant_v1`.
    #[error(transparent)]
    Schema(#[from] prometheus_schema::Error),
}

/// Convenience result alias for [`enum@Error`].
pub type Result<T> = std::result::Result<T, Error>;
