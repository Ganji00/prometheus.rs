# prometheus-schema

Canonical Apache Arrow columnar data model for Prometheus.rs ingestion, compaction, and storage.

This crate stays free of storage engine, query engine, and cloud SDK dependencies so `crates/ingest`, `crates/vortex`, `distributed/catalog`, and `monolith` can share one schema definition cheaply.

## Layout (`chunk_hot_variant_v1`)

Each row holds one chronological sample chunk for a single time series:

| Column | Arrow type | Notes |
| :--- | :--- | :--- |
| `__name__` | `Utf8View` (non-null) | Metric name. |
| `series_id` | `UInt64` (non-null) | Canonical XXH3-64 hash of sorted non-empty labels. |
| `min_ts` | `Timestamp(Millisecond, None)` (non-null) | First sample timestamp in the chunk. |
| `max_ts` | `Timestamp(Millisecond, None)` (non-null) | Last sample timestamp in the chunk. |
| `labels` | `ParquetVariant` (`arrow.parquet.variant`) | Shredded strictly on configured sorted hot labels; remaining labels stay in the residual Variant binary blob. |
| `samples` | `List<Struct<timestamp: Timestamp(Millisecond, None), value: Float64>>` (non-null) | Ascending chronological samples; preserves Prometheus `STALE_NAN` (`0x7ff0_0000_0000_0002`) bit patterns. |
| `histogram` | `Null` (nullable) | Placeholder column for future native histogram support. |

## Building batches

- `ChunkBatchBuilder` takes the samples of one series at a time and splits long series into multiple chunk rows within a batch.
- `SeriesBatchBuilder` takes whole sample columns and moves them into the batch without copying. Push the labels of all series first, then write the samples in the order that `sort` returns.
