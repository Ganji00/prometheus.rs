# Contributing to prometheus.rs

Contributions are welcome. This repository incubates modular Rust crates for single-node and horizontally scalable Prometheus under [PROM-116](https://github.com/prometheus/proposals/blob/main/proposals/0116-horizontally-scalable-prometheus.md) and the [Prometheus Code of Conduct](./CODE_OF_CONDUCT.md).

## Core rules

### Human understanding and AI accountability

- All code must be reviewed and understood by a human before opening a PR. No vibe coding.
- AI tools are welcome and expected, but human understanding has to stay. Humans are accountable for every line they submit.
- Slop PRs that dump unreviewed generated code waste maintainer time and cause loss of trust. They will be closed.
- Every bot or coding agent opening or updating a change must have a named human accountable for that change.

### Monolith priority

- Whenever single-node Prometheus and horizontally scalable distributed requirements conflict, the single-node monolith has priority.
- Monolith maintainers hold the final decision on default behavior, single-node flags, and shared crate interfaces.
- Dependency direction is strictly one-way: core crates under `crates/` and `monolith/` must never depend on `distributed/` crates or cloud object-store SDKs.

### Minimize dependencies

- Rust compilation is slow and dependency hell is real. Prefer rewriting small, focused code directly over adding a new crate dependency for a small functionality.
- Keep our crates lean on dependencies so they act as reusable foundations. Many dependencies slow us down, given the low auditability and high maintenance cost every dependency carries. In this AI era we want to provide trust that our code can move fast and be dependable.
- Any new third-party dependency must be justified in the PR description.

### Mark placeholders

- Early PRs often need stand-in code, such as fake data or a temporary API, to wire real pieces together. Mark it with a plain comment, `PLACEHOLDER(#<issue>)` and what replaces it, for example `// PLACEHOLDER(#123): generated data until a storage-backed SeriesSource lands.`
- `#<issue>` is a separate open issue that tracks the replacement. For a whole module, put the comment at the top of the file, above any `//!` module docs; otherwise put it above the item. A plain `//` keeps the marker out of `cargo doc` and the `missing_docs` lint.
- List the placeholders in the PR description, so reviewers know which code is temporary.

### Monorepo boundaries

- Not every Prometheus Rust crate belongs in this monorepo. Crates used directly by non-Prometheus projects (such as [prometheus/scrape.rs](https://github.com/prometheus/scrape.rs) for OpenTelemetry) stay in their own repositories so downstream users can adopt them without extra coupling.

## Becoming a maintainer

If you want to help maintain this project, you are welcome.

We expect 1 to 2 months of active contributions (code, reviews, tests, or design discussions) to build trust. After that, an existing maintainer can propose you to join the team, following [Prometheus Community Roles](https://github.com/prometheus/governance/blob/main/ROLES.md) and [GOVERNANCE.md](https://github.com/prometheus/governance/blob/main/GOVERNANCE.md).

## Pull request checklist

- Sign off every commit with `git commit -s` for the Developer Certificate of Origin (DCO).
- Use `<area>: <summary>` for PR titles, for example `tsdb: add block reader skeleton`.
- Link the GitHub issue or proposal the PR addresses.
- Run the local checks before pushing (see [README.md](./README.md#development-and-testing) for `mise` setup):

```sh
mise run ci
```

- For hot-path or performance changes, include raw `benchstat` output comparing before and after commits using [`benchfmt.rs`](https://github.com/bwplotka/benchfmt.rs). See [AGENTS.md](./AGENTS.md) for details.
