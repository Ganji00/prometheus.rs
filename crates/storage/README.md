# prometheus-storage

Experimental in-memory sample storage for Prometheus in Rust.

## `MemTable`

Collects samples in memory and returns them as Arrow batches in the `chunk_hot_variant_v1` layout of [`prometheus-schema`](../schema). It is structured like the memory part of an LSM tree:

```text
Appender --commit--> active table --rotate--> sealed tables --next_flush, build, finish--> storage
                          \________ snapshot ________/
```

```rust
// Bytes for samples, samples per table, bytes for series.
let limits = Limits::new(256 << 20, 1 << 20, 64 << 20)
    .with_series_idle_timeout(Duration::from_secs(15 * 60));
let table = MemTable::new(SchemaConfig::default(), limits);
let up = table.register("up", [("job", "api")])?;

let mut appender = table.appender();
appender.append(up, Sample::new(1_000, 1.0))?;
appender.commit(); // Dropping the appender instead discards its samples.

table.rotate();
while let Some(sealed) = table.next_flush() {
    store(sealed.build()?)?; // On failure, the table stays readable and is returned again.
    sealed.finish();
}
```

### Writing

- `register` hashes the label set and returns a small copyable `SeriesRef`. Keep it for later appends.
- `append` stages one sample, `append_columns` stages slices, `append_batch` stages an Arrow batch of another schema that a `BatchLayout` describes, and `append_chunk_batch` stages a canonical `chunk_hot_variant_v1` Arrow batch directly.
- `commit` moves the staged columns to the active table under one short lock. It cannot fail, and is never split between tables.

### Consistency

Commits are visible to every snapshot that starts after `commit` returns. Snapshots see each commit completely or not at all, and do not change.

A snapshot returns one `SnapshotTable` per table, with the same `id` as the `SealedTable` it is flushed from. Readers that also query storage can use it to skip tables that are already there, and to let the newer of two samples with the same timestamp win. Ids start over at 0 when the process restarts, so they only identify tables written since then.

Snapshots are meant for occasional reads, not for serving queries regularly. There is no index: building a table copies all of its series and samples, and only one build runs at a time, across all tenants and together with flushes.

### Limits

`Limits` is a hard bound on the memory of samples (staged, committed, sealed, or held by snapshots) and of series labels. Nothing blocks, and committed samples are never discarded. Instead:

| Error | Meaning | What to do |
| :--- | :--- | :--- |
| `SamplesFull` | No room for samples. | Reject the write, or flush and retry. |
| `AppenderFull` | The commit would not fit in one table. | Commit, then use another appender. |
| `SeriesFull` | No room for new series. Existing ones keep working. | Reject the new series. Idle ones are evicted over time. |
| `UnknownSeries` | The series was evicted after `series_idle_timeout`. | Register it again and retry. |
| `TotalFull` | All tenants together have reached their limit. | Reject the write, or flush and retry. |

Building a batch allocates the finished batch on top, plus working memory for the labels of the series in one table, 8 bytes per slot of the series registry, and up to about 48 bytes per sample of the largest series that has to be sorted. Only one batch is built at a time, over all tenants.

## `Tenants`

Keeps one `MemTable` per tenant, each with its own limits and locks, below a limit for all of them. Set `max_total_bytes` to at least the sum of the tenants' limits to fully isolate them.

Nothing is written to disk, so samples that have not been flushed are lost when the process exits.
