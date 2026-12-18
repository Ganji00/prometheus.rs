//! PLACEHOLDER(#38): generated data until the remote-read `SeriesSource` lands.
//!
//! A fake in-memory store that makes up its samples on demand.
//!
//! [`FakeSource`] holds a fixed set of series, each described by a function
//! of time instead of stored samples. Every `select` generates the samples
//! that fall in the requested range on a fixed scrape grid and hands them to
//! promql-rs's [`MemorySeriesSource`], which already satisfies the
//! series-source contract (matcher filtering, stable IDs, blocks).
//!
//! Generating per `select` means a query at any evaluation time, including
//! "now", finds data, and the same query always returns the same values.
//! A real store replaces this type behind the same [`SeriesSource`] trait.

use std::f64::consts::TAU;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::error::{DataFusionError, Result};
use datafusion::physical_plan::ExecutionPlan;
use promql_engine::{MemorySeriesSource, SelectHints, Series, SeriesSource};
use promql_parser::ast::LabelMatcher;

/// Spacing of generated samples, like a 15s scrape interval.
pub const DEFAULT_INTERVAL_MS: i64 = 15_000;

/// The most samples one series may generate for one `select`. A selector
/// such as `up[10y]` would otherwise allocate without bound.
pub const MAX_SAMPLES_PER_SERIES: i64 = 1_000_000;

/// How a fake series' value depends on time.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Shape {
    /// The same value at every timestamp.
    Constant(f64),
    /// A counter that grows by `per_second` every second since the Unix
    /// epoch and never resets, so `rate()` over it is exactly `per_second`
    /// on grid-aligned evaluation times.
    Counter {
        /// Increase per second.
        per_second: f64,
    },
    /// A gauge that follows `mean + amplitude * sin(2π t / period)`.
    Sine {
        /// Centre of the wave.
        mean: f64,
        /// Distance from the centre to a peak.
        amplitude: f64,
        /// Length of one full wave in milliseconds.
        period_ms: i64,
    },
}

impl Shape {
    /// The value at `t_ms`.
    #[must_use]
    pub fn value_at(&self, t_ms: i64) -> f64 {
        match *self {
            Shape::Constant(v) => v,
            Shape::Counter { per_second } => per_second * (t_ms as f64 / 1000.0),
            Shape::Sine {
                mean,
                amplitude,
                period_ms,
            } => {
                let phase = t_ms.rem_euclid(period_ms) as f64 / period_ms as f64;
                mean + amplitude * (TAU * phase).sin()
            }
        }
    }
}

/// One fake series: a full label set and how its value moves.
#[derive(Debug, Clone, PartialEq)]
pub struct FakeSeries {
    /// Label pairs, including `__name__`.
    pub labels: Vec<(String, String)>,
    /// The value as a function of time.
    pub shape: Shape,
}

impl FakeSeries {
    /// A series from borrowed label pairs.
    #[must_use]
    pub fn new(labels: &[(&str, &str)], shape: Shape) -> Self {
        Self {
            labels: labels
                .iter()
                .map(|(n, v)| ((*n).to_owned(), (*v).to_owned()))
                .collect(),
            shape,
        }
    }
}

/// A [`SeriesSource`] over [`FakeSeries`], sampled on a fixed grid.
#[derive(Debug, Clone)]
pub struct FakeSource {
    series: Vec<FakeSeries>,
    interval_ms: i64,
}

impl Default for FakeSource {
    fn default() -> Self {
        Self::new(demo_series(), DEFAULT_INTERVAL_MS)
    }
}

impl FakeSource {
    /// A source over `series`, sampled every `interval_ms` milliseconds on
    /// a grid aligned to the Unix epoch.
    ///
    /// # Panics
    ///
    /// If `interval_ms` is not positive.
    #[must_use]
    pub fn new(series: Vec<FakeSeries>, interval_ms: i64) -> Self {
        assert!(interval_ms > 0, "interval must be positive");
        Self {
            series,
            interval_ms,
        }
    }

    /// The grid timestamps in the inclusive range `[start_ms, end_ms]`.
    fn grid(&self, start_ms: i64, end_ms: i64) -> Result<Vec<i64>> {
        if start_ms > end_ms {
            return Ok(Vec::new());
        }
        // First multiple of the interval at or after `start_ms`.
        let offset = start_ms.rem_euclid(self.interval_ms);
        let first = if offset == 0 {
            start_ms
        } else {
            start_ms.saturating_add(self.interval_ms - offset)
        };
        if first > end_ms {
            return Ok(Vec::new());
        }
        let count = (end_ms - first) / self.interval_ms + 1;
        if count > MAX_SAMPLES_PER_SERIES {
            return Err(DataFusionError::Execution(format!(
                "fake store: selecting {count} samples per series exceeds the limit of {MAX_SAMPLES_PER_SERIES}"
            )));
        }
        Ok((0..count).map(|i| first + i * self.interval_ms).collect())
    }

    /// Every series sampled over `[start_ms, end_ms]`. Matcher filtering is
    /// left to [`MemorySeriesSource`].
    fn sample(&self, start_ms: i64, end_ms: i64) -> Result<Vec<Series>> {
        let timestamps = self.grid(start_ms, end_ms)?;
        if timestamps.is_empty() {
            return Ok(Vec::new());
        }
        self.series
            .iter()
            .map(|s| {
                let labels: Vec<(&str, &str)> = s
                    .labels
                    .iter()
                    .map(|(n, v)| (n.as_str(), v.as_str()))
                    .collect();
                let values = timestamps.iter().map(|&t| s.shape.value_at(t)).collect();
                Series::new(&labels, timestamps.clone(), values)
                    .map_err(|e| DataFusionError::External(Box::new(e)))
            })
            .collect()
    }
}

#[async_trait]
impl SeriesSource for FakeSource {
    async fn select(
        &self,
        state: &dyn Session,
        matchers: &[LabelMatcher],
        hints: SelectHints,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let series = self.sample(hints.start_ms, hints.end_ms)?;
        let memory = MemorySeriesSource::try_new(series)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        memory.select(state, matchers, hints).await
    }
}

/// The series the binary serves: target health, request counters and two
/// room temperatures.
#[must_use]
pub fn demo_series() -> Vec<FakeSeries> {
    const HOUR_MS: i64 = 3_600_000;
    vec![
        FakeSeries::new(
            &[
                ("__name__", "up"),
                ("job", "prometheus"),
                ("instance", "localhost:9090"),
            ],
            Shape::Constant(1.0),
        ),
        FakeSeries::new(
            &[
                ("__name__", "up"),
                ("job", "node"),
                ("instance", "localhost:9100"),
            ],
            Shape::Constant(0.0),
        ),
        FakeSeries::new(
            &[
                ("__name__", "http_requests_total"),
                ("job", "api"),
                ("instance", "localhost:8080"),
                ("code", "200"),
            ],
            Shape::Counter { per_second: 10.0 },
        ),
        FakeSeries::new(
            &[
                ("__name__", "http_requests_total"),
                ("job", "api"),
                ("instance", "localhost:8080"),
                ("code", "500"),
            ],
            Shape::Counter { per_second: 0.5 },
        ),
        FakeSeries::new(
            &[
                ("__name__", "http_requests_total"),
                ("job", "api"),
                ("instance", "localhost:8081"),
                ("code", "200"),
            ],
            Shape::Counter { per_second: 4.0 },
        ),
        FakeSeries::new(
            &[("__name__", "temperature_celsius"), ("room", "kitchen")],
            Shape::Sine {
                mean: 21.0,
                amplitude: 2.0,
                period_ms: HOUR_MS,
            },
        ),
        FakeSeries::new(
            &[("__name__", "temperature_celsius"), ("room", "office")],
            Shape::Sine {
                mean: 23.0,
                amplitude: 1.0,
                period_ms: HOUR_MS / 2,
            },
        ),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    fn source() -> FakeSource {
        FakeSource::new(demo_series(), 15_000)
    }

    #[test]
    fn grid_is_aligned_and_inclusive() {
        let s = source();
        assert_eq!(
            s.grid(15_000, 45_000).unwrap(),
            vec![15_000, 30_000, 45_000]
        );
        assert_eq!(s.grid(1, 30_000).unwrap(), vec![15_000, 30_000]);
        assert_eq!(s.grid(-20_000, 0).unwrap(), vec![-15_000, 0]);
        assert!(s.grid(1, 14_999).unwrap().is_empty());
        assert!(s.grid(10, 5).unwrap().is_empty());
    }

    #[test]
    fn grid_refuses_unbounded_ranges() {
        assert!(source().grid(0, i64::MAX / 2).is_err());
    }

    #[test]
    fn shapes() {
        assert_eq!(Shape::Constant(3.0).value_at(123), 3.0);
        assert_eq!(Shape::Counter { per_second: 0.5 }.value_at(30_000), 15.0);
        let sine = Shape::Sine {
            mean: 10.0,
            amplitude: 2.0,
            period_ms: 4_000,
        };
        assert_eq!(sine.value_at(0), 10.0);
        assert!((sine.value_at(1_000) - 12.0).abs() < 1e-12);
        assert!((sine.value_at(-3_000) - 12.0).abs() < 1e-12);
    }

    #[test]
    fn empty_ranges_sample_nothing() {
        assert!(source().sample(1, 14_999).unwrap().is_empty());
    }
}
