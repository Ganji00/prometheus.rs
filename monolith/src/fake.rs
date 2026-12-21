// PLACEHOLDER(#38): generated data until the remote-read `SeriesSource` lands.
//! A fake in-memory store that makes up its samples on demand.
//!
//! [`FakeSource`] holds a fixed set of series, each described by a function
//! of time instead of stored samples. Every `select` filters the series by
//! the query's matchers up front, generates the samples that fall in the
//! requested range on a fixed scrape grid, and hands them to promql-rs's
//! [`MemorySeriesSource`], which already satisfies the series-source
//! contract (stable IDs, blocks).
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
use promql_engine::{
    CompiledMatcher, EngineError, MemorySeriesSource, SelectHints, Series, SeriesSource,
};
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

    fn matches(&self, matchers: &[(&str, CompiledMatcher)]) -> bool {
        matchers.iter().all(|(name, matcher)| {
            // Absent labels compare as "" per PromQL matcher semantics.
            let value = self
                .labels
                .iter()
                .find(|(n, _)| n == name)
                .map_or("", |(_, v)| v.as_str());
            matcher.matches(value)
        })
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
            let Some(first) = start_ms.checked_add(self.interval_ms - offset) else {
                return Ok(Vec::new());
            };
            first
        };
        if first > end_ms {
            return Ok(Vec::new());
        }
        let interval = i128::from(self.interval_ms);
        let count = (i128::from(end_ms) - i128::from(first)) / interval + 1;
        if count > i128::from(MAX_SAMPLES_PER_SERIES) {
            return Err(engine_err(EngineError::Query(format!(
                "fake store: selecting {count} samples per series exceeds the limit of {MAX_SAMPLES_PER_SERIES}"
            ))));
        }
        Ok((0..count)
            .map(|i| (i128::from(first) + i * interval) as i64)
            .collect())
    }

    /// Matching series sampled over `[start_ms, end_ms]`.
    fn sample(&self, matchers: &[LabelMatcher], start_ms: i64, end_ms: i64) -> Result<Vec<Series>> {
        // Compile and filter before running `grid` so invalid regexes fail as
        // `EngineError::Regex` and unmatched wide ranges skip sample allocation.
        let compiled: Vec<(&str, CompiledMatcher)> = matchers
            .iter()
            .map(|m| Ok((m.name.as_str(), CompiledMatcher::compile(m)?)))
            .collect::<std::result::Result<_, EngineError>>()
            .map_err(engine_err)?;
        let matched: Vec<&FakeSeries> = self
            .series
            .iter()
            .filter(|s| s.matches(&compiled))
            .collect();
        if matched.is_empty() {
            return Ok(Vec::new());
        }
        let timestamps = self.grid(start_ms, end_ms)?;
        if timestamps.is_empty() {
            return Ok(Vec::new());
        }
        matched
            .into_iter()
            .map(|s| {
                let labels: Vec<(&str, &str)> = s
                    .labels
                    .iter()
                    .map(|(n, v)| (n.as_str(), v.as_str()))
                    .collect();
                let values = timestamps.iter().map(|&t| s.shape.value_at(t)).collect();
                Series::new(&labels, timestamps.clone(), values).map_err(engine_err)
            })
            .collect()
    }
}

/// Carry an [`EngineError`] across DataFusion's error boundary so
/// `promql-engine` unwraps it with its variant intact.
fn engine_err(e: impl Into<EngineError>) -> DataFusionError {
    DataFusionError::External(Box::new(e.into()))
}

#[async_trait]
impl SeriesSource for FakeSource {
    async fn select(
        &self,
        state: &dyn Session,
        matchers: &[LabelMatcher],
        hints: SelectHints,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let series = self.sample(matchers, hints.start_ms, hints.end_ms)?;
        let memory = MemorySeriesSource::try_new(series).map_err(engine_err)?;
        // Matchers were already compiled and applied in `sample`.
        memory.select(state, &[], hints).await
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
        for (start, end) in [(0, i64::MAX / 2), (i64::MIN, i64::MAX)] {
            let err = source().grid(start, end).unwrap_err();
            assert!(
                matches!(EngineError::from(err), EngineError::Query(_)),
                "range [{start}, {end}] should unwrap to EngineError::Query"
            );
        }
    }

    #[test]
    fn grid_handles_i64_bounds_without_overflow_or_off_grid_clamp() {
        let s = source();
        // `i64::MAX` is not a multiple of 15_000, so a range past the last
        // grid point must stay empty rather than clamping to `i64::MAX`.
        assert!(s.grid(i64::MAX - 10, i64::MAX).unwrap().is_empty());

        let step = 1_i64 << 62;
        let wide = FakeSource::new(Vec::new(), step);
        assert_eq!(wide.grid(-step, step).unwrap(), vec![-step, 0, step]);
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
        assert!(source().sample(&[], 1, 14_999).unwrap().is_empty());
    }

    #[test]
    fn sample_validates_regex_and_filters_before_grid() {
        use promql_parser::ast::MatchOp;
        use promql_parser::posrange::PositionRange;

        let bad_regex = [LabelMatcher {
            name: "job".into(),
            op: MatchOp::RegexEqual,
            value: "[".into(),
            pos_range: PositionRange::default(),
        }];
        let err = source().sample(&bad_regex, i64::MIN, i64::MAX).unwrap_err();
        assert!(matches!(EngineError::from(err), EngineError::Regex { .. }));

        let unmatched = [LabelMatcher {
            name: "__name__".into(),
            op: MatchOp::Equal,
            value: "does_not_exist".into(),
            pos_range: PositionRange::default(),
        }];
        assert!(
            source()
                .sample(&unmatched, i64::MIN, i64::MAX)
                .unwrap()
                .is_empty()
        );
    }
}
