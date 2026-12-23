//! Experimental single-node Prometheus.
//!
//! For now this serves PromQL instant queries, evaluated by
//! [promql-rs](https://github.com/prometheus-community/promql-rs), over a
//! fake in-memory store. The store sits behind promql-rs's `SeriesSource`
//! trait, so a real store (the `prometheus-storage` crate, or remote read)
//! replaces [`fake::FakeSource`] without touching the API.

pub mod api;
pub mod fake;
