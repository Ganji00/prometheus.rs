# prometheus-ingest

Direct-to-Arrow ingestion decoders for Prometheus.rs.

Decodes wire metric payloads (Remote Write `2.0-rc.7`, and OTAP in #21) directly into canonical `prometheus-schema` (`chunk_hot_variant_v1`) Apache Arrow `RecordBatch`es without depending on `distributed/`, `vortex`, `datafusion`, or cloud object-store SDKs.

## Remote Write 2.0 version

`Rw2Decoder` targets [Prometheus Remote-Write `2.0-rc.7`](https://prometheus.io/docs/specs/prw/remote_write_spec_2_0/) (experimental, [`prometheus/docs@6d452728`](https://github.com/prometheus/docs/blob/6d4527289f73d3d94e9e4807589b481cb2155f92/docs/specs/prw/remote_write_spec_2_0.md)):

- Protobuf schema: [`io.prometheus.write.v2.Request`](https://buf.build/prometheus/prometheus/docs/main:io.prometheus.write.v2), marked `Version: v2.0-rc.5` in upstream [`types.proto`](https://github.com/prometheus/prometheus/blob/f7088f164c024ac947f507fdd0e8a76dc49681da/prompb/io/prometheus/write/v2/types.proto) (unchanged in `rc.6` and `rc.7`).
- Go reference: `prometheus/prometheus` [`f7088f16`](https://github.com/prometheus/prometheus/commit/f7088f164c024ac947f507fdd0e8a76dc49681da) for HTTP framing (includes `rc.7` `zstd` receiver support from [`prometheus/prometheus#20819`](https://github.com/prometheus/prometheus/pull/20819)). `types.proto` is identical in Prometheus `v3.17.0` (Go module `v0.317.0`, pinned by `tools/rw2-fixtures`).
- Supported framing: `io.prometheus.write.v2.Request` only (no RW 1.0 `prometheus.WriteRequest`), optional `;mode=none`, `;mode=stateless`, or `;mode=stateless-st` accepted without restricting payloads to a stricter mode, and `Content-Encoding` `snappy` (raw block) or `zstd` (without dictionaries). Optional `gzip` is not supported and returns HTTP 415 with `Accept-Encoding: snappy, zstd`.

## Verification

```sh
mise run test -p prometheus-ingest
mise run bench -p prometheus-ingest --bench rw2_decode -- -- -benchtime 200ms -count 6
```
