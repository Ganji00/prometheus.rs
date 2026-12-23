# prometheus.rs

> Status: Experimental (Work in Progress)

Modular, reusable Rust crates for the next generation of Prometheus, following [PROM-116](https://github.com/prometheus/proposals/blob/main/proposals/0116-horizontally-scalable-prometheus.md) under the Prometheus.rs SIG.

## Scope

This repository hosts core Rust crates that compose both a drop-in single-node Prometheus monolith and opt-in horizontally scalable, distributed components under Prometheus governance.

A few principles guide the layout from day one:

- Monolith first. Single-node Prometheus is the default UX and ships as its own lean binary with local storage and zero external coordination services. Core crates and `monolith/` never depend on `distributed/` crates or cloud object-store SDKs. When trade-offs conflict, single-node Prometheus wins.
- Minimize dependencies. Rust compile times are slow and dependency sprawl creates real maintenance and supply-chain cost. Prefer writing small, focused code directly over adding a third-party crate so these crates stay fast to build and easy to audit.
- Not every crate lives here. Standalone crates used widely by non-Prometheus projects stay in their own repositories where that makes sense. For example, [prometheus/scrape.rs](https://github.com/prometheus/scrape.rs) is used by OpenTelemetry and stays outside this monorepo for now, alongside [prometheus-community/promql-rs](https://github.com/prometheus-community/promql-rs).
- Coexistence with Go Prometheus. Go [prometheus/prometheus](https://github.com/prometheus/prometheus) remains a single-node server and agent with its own release cadence. Shared wire protocols, PromQL semantics, and HTTP APIs are validated through [prometheus/compliance](https://github.com/prometheus/compliance).

## Repository layout

This is an early skeleton and folder layout may evolve as crates land.

| Path | Scope |
| :--- | :--- |
| [`crates/ingest`](./crates/ingest) | `prometheus-ingest` crate: direct-to-Arrow ingestion decoders (Remote Write 2.0). |
| [`crates/schema`](./crates/schema) | `prometheus-schema` canonical columnar Arrow data model (`chunk_hot_variant_v1`). |
| [`crates/storage`](./crates/storage) | `prometheus-storage` crate with `MemTable`, an in-memory columnar table with atomic commits, hard memory limits, and tenants. No persistent storage yet. |
| [`crates/vortex`](./crates/vortex) | `prometheus-vortex` local `.vortex` columnar writer and reader. |
| [`monolith`](./monolith) | Single-node Prometheus binary, `prometheus-monolith`. Currently serves PromQL instant queries via [promql-rs](https://github.com/prometheus-community/promql-rs) over a fake in-memory store. |
| [`distributed`](./distributed) | Opt-in horizontally scalable components such as ingester, querier, compactor, and ruler (placeholder). |
| [`testdata`](./testdata) | Shared test fixtures and reference data (placeholder). |
| [`scripts`](./scripts) | Repository checks, including dependency direction enforcement (`check-deps.sh`). |

## Development and testing

Install [mise](https://mise.jdx.dev/) 2026.11.14 or newer, the version CI pins and [`mise.toml`](mise.toml) requires, then run from the repository root:

```sh
mise trust
mise install
mise run build
mise run test
```

[`rust-toolchain.toml`](rust-toolchain.toml) pins the compiler and components for both rustup and mise; [`Cargo.toml`](Cargo.toml) records the minimum supported Rust version, which CI checks separately. [`mise.lock`](mise.lock) locks tool downloads. After changing a tool version, run `mise lock` explicitly and commit the updated lockfile.

The tasks in [`mise.toml`](mise.toml) compile through [mbx](https://mr-boxington.jdx.dev/), which caches compiler outputs across checkouts. Plain Cargo remains supported, but does not use mbx's shared cache.

Use `mise tasks` to list tasks. `mise run fmt-check`, `mise run lint`, `mise run lint-no-default`, `mise run build`, `mise run doc`, `mise run doc-no-default`, `mise run test`, `mise run test-no-default`, and `mise run check-deps` run the corresponding CI checks, and `mise run ci` runs all of them in CI order; `mise run fmt` formats in place. Extra arguments are forwarded to Cargo, and mise consumes the first `--`, so test-binary and benchmark flags need two separators:

```sh
mise run test -p prometheus-storage
mise run test -p prometheus-storage -- -- --nocapture
```

See [CONTRIBUTING.md](./CONTRIBUTING.md) for contribution rules, AI accountability expectations, and how to become a maintainer, and [AGENTS.md](./AGENTS.md) for coding agent instructions.
