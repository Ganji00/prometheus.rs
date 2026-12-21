# monolith

Experimental single-node Prometheus binary, `prometheus-monolith`.

Per [PROM-116](https://github.com/prometheus/proposals/blob/main/proposals/0116-horizontally-scalable-prometheus.md), single-node Prometheus is the default UX and ships as its own lean binary with local storage and zero external coordination dependencies. Crates here must never depend on `distributed/`.

## Current state

The binary serves the Prometheus instant query API, `GET|POST /api/v1/query`, over fake data. [promql-rs](https://github.com/prometheus-community/promql-rs) evaluates the PromQL. There is no ingestion and no storage yet.

These three files are placeholders, marked with `PLACEHOLDER(#<issue>)` as [CONTRIBUTING.md](../CONTRIBUTING.md#mark-placeholders) describes:

- `src/fake.rs`: `FakeSource`, a promql-rs `SeriesSource` that generates samples on a 15s grid for exactly the range each selector asks for, then delegates to promql-rs's `MemorySeriesSource`. Queries therefore find data at any evaluation time, including now, and the same query always gives the same answer. The remote-read `SeriesSource` in [#38](https://github.com/prometheus-community/prometheus.rs/issues/38) replaces it behind the same trait.
- `src/api.rs`: the HTTP API. It reads `query` and `time` like Go's `Request.FormValue` and writes the JSON body the way Go Prometheus does, with known gaps. It moves into `crates/http-api` with [#19](https://github.com/prometheus-community/prometheus.rs/issues/19), which owns Go parity.
- `src/main.rs`: flag parsing and the server, until the binary skeleton in [#12](https://github.com/prometheus-community/prometheus.rs/issues/12).

## Run it

```sh
cargo run -p prometheus-monolith -- --web.listen-address=127.0.0.1:9095
curl -sG --data-urlencode 'query=sum by (job) (rate(http_requests_total[5m]))' http://127.0.0.1:9095/api/v1/query
```

The fake series are:

| Series | Value |
| :--- | :--- |
| `up{job="prometheus",instance="localhost:9090"}` | `1` |
| `up{job="node",instance="localhost:9100"}` | `0` |
| `http_requests_total{job="api",instance="localhost:8080",code="200"}` | counter, `10`/s |
| `http_requests_total{job="api",instance="localhost:8080",code="500"}` | counter, `0.5`/s |
| `http_requests_total{job="api",instance="localhost:8081",code="200"}` | counter, `4`/s |
| `temperature_celsius{room="kitchen"}` | `21 ± 2`, 1h sine |
| `temperature_celsius{room="office"}` | `23 ± 1`, 30m sine |

## Known gaps

- Only `/api/v1/query`. No `query_range`, `series`, `labels` or other endpoints.
- No `warnings` or `infos` in responses, and no `timeout`, `limit` or `stats` parameters.
- Error types: parse errors are `bad_data` (400). promql-rs reports type errors such as `rate(up)` as query errors, so they come back as `execution` (422), where Go returns `bad_data`. Parse error messages also differ from Go's; both come from promql-rs.
- PromQL coverage is whatever promql-rs supports. Unsupported features return `execution` errors that say so.
