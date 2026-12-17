# prometheus-ingest

Direct-to-Arrow ingestion decoders for Prometheus.rs.

Decodes incoming wire metric payloads into canonical flat Apache Arrow `RecordBatch`es (`__name__`, `series_id`, `timestamp_ms`, `value`, `histogram`, `lbl_<key>`, and overflow `lbl__extra`) without allocating per-series Go-style structs.

Per [PROM-116](https://github.com/prometheus/proposals/blob/main/proposals/0116-horizontally-scalable-prometheus.md), this core crate never depends on `distributed/` crates or cloud object-store SDKs.

## Supported protocols

- **Prometheus Remote Write 2.0** (`io.prometheus.write.v2.Request`): Snappy and Zstd decompression with bounded decode and zstd window limits, single-pass symbol-table mapping into shared `Dictionary(UInt32, Utf8View)` arrays, canonical 64-bit XXH3 `series_id` hashing with HA replica label stripping, and exact `STALE_NAN` bit preservation.

## Regenerating Go fixtures

Reference fixtures under [`testdata/ingest/rw2`](../../testdata/ingest/rw2) are generated from Go Prometheus (`github.com/prometheus/prometheus/prompb/io/prometheus/write/v2`):

```sh
cd crates/ingest/tools/rw2-fixtures
go run . -out ../../../../testdata/ingest/rw2
```
