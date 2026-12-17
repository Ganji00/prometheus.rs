# prometheus-ingest

Direct-to-Arrow ingestion decoders for Prometheus.rs.

Decodes wire metric payloads (Remote Write 2.0, and OTAP in #21) directly into canonical `prometheus-schema` (`chunk_hot_variant_v1`) Apache Arrow `RecordBatch`es without depending on `distributed/`, `vortex`, `datafusion`, or cloud object-store SDKs.

## Verification

```sh
mise run test -p prometheus-ingest
mise run bench -p prometheus-ingest --bench rw2_decode -- -- -benchtime 200ms -count 6
```
