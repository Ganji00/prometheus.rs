# AGENTS.md

Modular Rust crates for single-node and horizontally scalable Prometheus. See [README.md](README.md) for scope and layout and [CONTRIBUTING.md](CONTRIBUTING.md) for contributor rules.

## Build tools

Builds and checks run through the root [`mise.toml`](mise.toml) tasks, which compile with
[mbx](https://mr-boxington.jdx.dev/)'s shared compiler cache. `rust-toolchain.toml` owns the
compiler pin for rustup, mise, and CI; `Cargo.toml` records the MSRV. Set up a checkout with:

```sh
mise trust
mise install
```

Use `mise tasks` to list tasks. Plain Cargo still works, it just misses mbx's cache. After
changing a tool version, run `mise lock` and commit the updated `mise.lock`.

## Verify your change

Run these before you push. CI runs the same tasks, see [.github/workflows/ci.yml](.github/workflows/ci.yml).

```sh
mise run fmt-check
mise run lint
mise run lint-no-default
mise run build
mise run doc
mise run doc-no-default
mise run test
mise run test-no-default
mise run check-deps
```

`mise run ci` runs all of them in CI order.

Do not use Rust language or std features newer than `rust-version` in `Cargo.toml`. The pinned
toolchain is far newer than the MSRV, so a feature that compiles locally can still break the
`msrv` CI job.

## Architecture and dependency rules

- **Human accountability**: Every change made by a bot or coding agent must be reviewed, understood, and owned by a human. Do not open unreviewed PRs.
- **Monolith priority**: Single-node Prometheus has priority when trade-offs conflict. Core crates under `crates/` and `monolith/` must never depend on `distributed/` crates or cloud object-store SDKs.
- **Minimize dependencies**: Do not add third-party dependencies unless clearly necessary and justified. Prefer small, focused implementations over pulling in new crates.

## Placeholder code

Introduce placeholder code, such as fake data or a stand-in API, only when the human scoped that part
out of the change. Mark it with a plain `//` comment, `PLACEHOLDER(#<issue>)` followed by what replaces it:

```rust
// PLACEHOLDER(#123): generated data until a storage-backed `SeriesSource` lands.
```

`#<issue>` is a separate open issue that tracks the replacement; when none exists, ask the human to
create or name one. For a whole module, put the comment at the top of the file, above any `//!` module
docs; otherwise put it above the item. A plain `//` keeps the marker out of `cargo doc` and the
`missing_docs` lint. List the placeholders in the PR body so reviewers know which code is temporary.

## Test data

Do not edit generated files under `testdata/` by hand once fixtures are added. Regenerate them from the reference Go tooling and keep `testdata/` in sync with CI.

## Go is the reference

The Go code in `prometheus/prometheus` and the suites in `prometheus/compliance` are the reference for PromQL, HTTP APIs, TSDB block compatibility, and ingestion semantics. If Rust and Go disagree, fix the Rust code, not the fixture.

If Rust must differ from Go on purpose, explain each difference in the PR body with a permalink to the Go code.

## Performance and benchmarks

- Write all benchmarks with [`benchfmt.rs`](https://github.com/bwplotka/benchfmt.rs) using `benchfmt::Suite` and `benchfmt::CountingAlloc` (or `benchfmt::ProcessAlloc` if the benchmark allocates on spawned threads) in `harness = false` `[[bench]]` targets so every benchmark emits Go [Benchmark Data Format](https://go.googlesource.com/proposal/+/master/design/14313-benchmark-format.md) lines with `ns/op`, `MB/s`, `B/op`, and `allocs/op` for [`benchstat`](https://pkg.go.dev/golang.org/x/perf/cmd/benchstat). Do not use Criterion or custom benchmark output formats.
- Name benchmarks with `/key=value` sub-benchmark dimensions such as `Append/case=100k_series/mode=noop`, call `b.report_allocs()` and `while b.keep_running()`, and include a `Recommended CLI invocation:` doc comment at the top of each benchmark file.
- Performance improvements and hot-path changes require running benchmarks before and after the change and comparing with `benchstat before.txt after.txt`.
- Always output benchmark results in raw `benchstat` format in the PR body and review comments, and always include links to the exact `before` and `after` commits that the benchmark refers to. Rerun benchmarks and update the commit links whenever addressing review comments that touch benchmarked code or benchmarks.
- If a subset of benchmark results shows a regression, address it or explain in the PR body why that case is not important.
- Reuse allocations in hot paths where possible, such as `Vec::clear`, scratch buffers, and interner arenas. When reusing buffers exposed through APIs or traits, document lifetime and copy requirements on the trait or type definition.

## Commits and PRs

- Sign off every commit with `git commit -s` (DCO).
- PR titles use `<area>: <summary>`, for example `tsdb: add block reader skeleton`.
- Link the GitHub issue the PR closes.
