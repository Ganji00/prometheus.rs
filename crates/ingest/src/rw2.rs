// Copyright The Prometheus Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Direct-to-Arrow decoder for Prometheus Remote Write 2.0 (`io.prometheus.write.v2.Request`).

use prometheus_schema::{COL_NAME, ChunkBatchBuilder, Sample};
use prost::Message;

use crate::decompress::{
    Compression, DEFAULT_MAX_BODY_BYTES, DEFAULT_MAX_ZSTD_WINDOW_BYTES, Decompressor,
    parse_content_encoding, parse_rw2_content_type,
};
use crate::error::IngestError;
use crate::proto::write_v2;
use crate::schema::{IngestBatch, IngestConfig, IngestStats};

/// HTTP response header reporting written float samples per Remote Write 2.0.
pub const HEADER_WRITTEN_SAMPLES: &str = "X-Prometheus-Remote-Write-Samples-Written";
/// HTTP response header reporting written native histograms per Remote Write 2.0.
pub const HEADER_WRITTEN_HISTOGRAMS: &str = "X-Prometheus-Remote-Write-Histograms-Written";
/// HTTP response header reporting written exemplars per Remote Write 2.0.
pub const HEADER_WRITTEN_EXEMPLARS: &str = "X-Prometheus-Remote-Write-Exemplars-Written";

/// Maximum symbol-table `Vec` capacity retained between calls on [`Rw2Decoder`].
const MAX_RETAINED_SYMBOLS: usize = 4096;
/// Maximum `TimeSeries` `Vec` capacity retained between calls on [`Rw2Decoder`].
const MAX_RETAINED_SERIES: usize = 4096;
/// Maximum per-series label scratch capacity retained between calls on [`Rw2Decoder`].
const MAX_RETAINED_LABELS: usize = 128;

/// Standard Remote Write 2.0 response accounting headers derived from [`IngestStats`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Rw2ResponseHeaders {
    /// Count written to `X-Prometheus-Remote-Write-Samples-Written`.
    pub written_samples: u64,
    /// Count written to `X-Prometheus-Remote-Write-Histograms-Written`.
    pub written_histograms: u64,
    /// Count written to `X-Prometheus-Remote-Write-Exemplars-Written`.
    pub written_exemplars: u64,
}

impl From<IngestStats> for Rw2ResponseHeaders {
    fn from(stats: IngestStats) -> Self {
        Self {
            written_samples: stats.written_samples,
            // Native histograms and exemplars are not yet materialized into Arrow rows in MVP.
            written_histograms: 0,
            written_exemplars: 0,
        }
    }
}

impl Rw2ResponseHeaders {
    /// Returns the three RW 2.0 response header `(name, value)` pairs.
    #[must_use]
    pub fn header_pairs(self) -> [(&'static str, String); 3] {
        [
            (HEADER_WRITTEN_SAMPLES, self.written_samples.to_string()),
            (
                HEADER_WRITTEN_HISTOGRAMS,
                self.written_histograms.to_string(),
            ),
            (HEADER_WRITTEN_EXEMPLARS, self.written_exemplars.to_string()),
        ]
    }
}

/// Configuration for [`Rw2Decoder`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Rw2Config {
    /// Shared canonical schema and HA replica label settings.
    pub ingest: IngestConfig,
    /// Maximum allowed compressed HTTP request body size in bytes.
    pub max_compressed_bytes: usize,
    /// Maximum allowed decompressed protobuf payload size in bytes.
    pub max_decoded_bytes: usize,
    /// Maximum allowed zstd decoder window size in bytes.
    pub max_zstd_window_bytes: u64,
}

impl Default for Rw2Config {
    fn default() -> Self {
        Self {
            ingest: IngestConfig::default(),
            max_compressed_bytes: DEFAULT_MAX_BODY_BYTES,
            max_decoded_bytes: DEFAULT_MAX_BODY_BYTES,
            max_zstd_window_bytes: DEFAULT_MAX_ZSTD_WINDOW_BYTES,
        }
    }
}

impl Rw2Config {
    /// Sets the shared [`IngestConfig`].
    #[must_use]
    pub fn with_ingest(mut self, ingest: IngestConfig) -> Self {
        self.ingest = ingest;
        self
    }

    /// Sets both compressed and decoded byte limits.
    #[must_use]
    pub const fn with_max_body_bytes(mut self, max_bytes: usize) -> Self {
        self.max_compressed_bytes = max_bytes;
        self.max_decoded_bytes = max_bytes;
        self
    }
}

/// Reusable Remote Write 2.0 decoder converting HTTP/protobuf payloads directly
/// into canonical `chunk_hot_variant_v1` Apache Arrow `RecordBatch`es.
pub struct Rw2Decoder {
    config: Rw2Config,
    decompressor: Decompressor,
    /// Reusable prost message buffer so `Vec` allocations inside `Request` are recycled.
    proto_req: write_v2::Request,
    /// Reusable per-series scratch for validated `(key_sym, val_sym)` pairs.
    label_pairs: Vec<(u32, u32)>,
}

impl Default for Rw2Decoder {
    fn default() -> Self {
        Self::new(Rw2Config::default())
    }
}

impl Rw2Decoder {
    /// Creates a new decoder with the provided configuration.
    #[must_use]
    pub fn new(config: Rw2Config) -> Self {
        Self {
            config,
            decompressor: Decompressor::new(),
            proto_req: write_v2::Request::default(),
            label_pairs: Vec::new(),
        }
    }

    /// Returns a reference to the decoder configuration.
    #[must_use]
    pub const fn config(&self) -> &Rw2Config {
        &self.config
    }

    /// Validates HTTP framing headers, decompresses `body` with size limits, decodes the
    /// RW 2.0 protobuf message, and emits a canonical [`IngestBatch`].
    pub fn decode_http<'a, I>(
        &mut self,
        content_type: &str,
        content_encodings: I,
        body: &[u8],
    ) -> Result<IngestBatch, IngestError>
    where
        I: IntoIterator<Item = &'a str>,
    {
        // Validate Content-Type before Content-Encoding and before decompressing so unsupported
        // media types fail fast with 415 per RW 2.0.
        parse_rw2_content_type(content_type)?;
        let encoding = parse_content_encoding(content_encodings)?;
        self.decode_compressed(encoding, body)
    }

    /// Decompresses a Snappy- or Zstd-encoded RW 2.0 protobuf body and converts it into Arrow.
    pub fn decode_compressed(
        &mut self,
        encoding: Compression,
        compressed: &[u8],
    ) -> Result<IngestBatch, IngestError> {
        let merge_res = {
            let raw = self.decompressor.decompress(
                encoding,
                compressed,
                self.config.max_compressed_bytes,
                self.config.max_decoded_bytes,
                self.config.max_zstd_window_bytes,
            )?;
            self.proto_req.clear();
            self.proto_req.merge(raw)
        };
        // Release raw wire bytes immediately and trim oversized buffers after spikes.
        self.decompressor.trim_buffers();
        if let Err(e) = merge_res {
            self.reset_scratch();
            return Err(IngestError::ProtoDecode(e.to_string()));
        }
        self.decode_merged_request()
    }

    /// Decodes an uncompressed protobuf `io.prometheus.write.v2.Request` byte slice.
    pub fn decode_protobuf(&mut self, protobuf: &[u8]) -> Result<IngestBatch, IngestError> {
        if protobuf.len() > self.config.max_decoded_bytes {
            return Err(IngestError::PayloadTooLarge {
                limit: self.config.max_decoded_bytes,
            });
        }
        self.proto_req.clear();
        if let Err(e) = self.proto_req.merge(protobuf) {
            self.reset_scratch();
            return Err(IngestError::ProtoDecode(e.to_string()));
        }
        self.decode_merged_request()
    }

    fn decode_merged_request(&mut self) -> Result<IngestBatch, IngestError> {
        // Move the recycled request out briefly to avoid borrow conflicts with scratch buffers,
        // then clear and trim it so payloads are never retained while idle and spikes cannot pin
        // multi-gigabyte capacities.
        let req = std::mem::take(&mut self.proto_req);
        let result = self.decode_request(&req);
        self.proto_req = req;
        self.reset_scratch();
        result
    }

    fn reset_scratch(&mut self) {
        self.proto_req.clear();
        if self.proto_req.symbols.capacity() > MAX_RETAINED_SYMBOLS {
            self.proto_req.symbols.shrink_to(MAX_RETAINED_SYMBOLS);
        }
        if self.proto_req.timeseries.capacity() > MAX_RETAINED_SERIES {
            self.proto_req.timeseries.shrink_to(MAX_RETAINED_SERIES);
        }
        self.label_pairs.clear();
        if self.label_pairs.capacity() > MAX_RETAINED_LABELS {
            self.label_pairs.shrink_to(MAX_RETAINED_LABELS);
        }
    }

    /// Converts an already-decoded [`write_v2::Request`] directly into a canonical [`IngestBatch`].
    pub fn decode_request(&mut self, req: &write_v2::Request) -> Result<IngestBatch, IngestError> {
        let symbols = &req.symbols;
        if !symbols.is_empty() && !symbols[0].is_empty() {
            return Err(IngestError::InvalidRequest(
                "symbols[0] must be the empty string per RW 2.0 specification".to_owned(),
            ));
        }

        let mut stats = IngestStats {
            series: req.timeseries.len() as u64,
            ..IngestStats::default()
        };

        for (ts_idx, ts) in req.timeseries.iter().enumerate() {
            // Mirror Go storage/remote/write_handler.go: every TimeSeries must carry at least one
            // float sample or native histogram (exemplar-only series are rejected, while mixed
            // samples + histograms are allowed).
            if ts.samples.is_empty() && ts.histograms.is_empty() {
                return Err(IngestError::InvalidRequest(format!(
                    "timeseries[{ts_idx}] must contain at least one sample or histogram"
                )));
            }
            stats.skipped_histograms += ts.histograms.len() as u64;
            stats.skipped_exemplars += ts.exemplars.len() as u64;
        }

        let mut builder = ChunkBatchBuilder::new(self.config.ingest.schema().clone());

        for (ts_idx, ts) in req.timeseries.iter().enumerate() {
            let name_sym = self.validate_and_prepare_labels(ts_idx, &ts.labels_refs, symbols)?;
            validate_metadata_and_exemplars(ts_idx, ts, symbols.len())?;

            if ts.samples.is_empty() {
                continue;
            }

            let name = symbols[name_sym as usize].as_str();
            builder.push_series(
                name,
                self.label_pairs.iter().map(|&(k_sym, v_sym)| {
                    (
                        symbols[k_sym as usize].as_str(),
                        symbols[v_sym as usize].as_str(),
                    )
                }),
                ts.samples.iter().map(|s| Sample::new(s.timestamp, s.value)),
            )?;
        }

        let built = builder.finish()?;
        // Derive written_samples from the finalized batch because ChunkBatchBuilder deduplicates
        // identical timestamps within a series.
        stats.written_samples = built.meta.sample_count;
        Ok(IngestBatch {
            batch: built.batch,
            meta: built.meta,
            stats,
        })
    }

    /// Validates `labels_refs`, checks for duplicate label names and missing `__name__`,
    /// strips configured HA replica labels and empty values, and leaves canonical
    /// `(key_sym, val_sym)` pairs (excluding `__name__`) in `self.label_pairs`.
    fn validate_and_prepare_labels(
        &mut self,
        ts_idx: usize,
        labels_refs: &[u32],
        symbols: &[String],
    ) -> Result<u32, IngestError> {
        let (pairs, rem) = labels_refs.as_chunks::<2>();
        if !rem.is_empty() {
            return Err(IngestError::InvalidRequest(format!(
                "timeseries[{ts_idx}] has odd labels_refs length {}",
                labels_refs.len()
            )));
        }
        let sym_len = symbols.len();

        self.label_pairs.clear();
        let mut prev_raw_key: Option<&str> = None;
        let mut name_sym: Option<u32> = None;

        // Validate all symbol indices, empty label names, and detect duplicates even on stripped
        // replica/empty labels.
        let mut seen_all_sorted = true;
        for &[k_sym, v_sym] in pairs {
            let k_idx = k_sym as usize;
            let v_idx = v_sym as usize;
            if k_idx >= sym_len || v_idx >= sym_len {
                return Err(IngestError::InvalidRequest(format!(
                    "timeseries[{ts_idx}] label symbol ref ({k_sym}, {v_sym}) out of bounds (symbols len {sym_len})"
                )));
            }
            let key = symbols[k_idx].as_str();
            let val = symbols[v_idx].as_str();
            if key.is_empty() {
                return Err(IngestError::InvalidRequest(format!(
                    "timeseries[{ts_idx}] contains an empty label name"
                )));
            }
            if let Some(prev) = prev_raw_key {
                match key.cmp(prev) {
                    std::cmp::Ordering::Equal => {
                        return Err(IngestError::InvalidRequest(format!(
                            "timeseries[{ts_idx}] contains duplicate label name {key:?}"
                        )));
                    }
                    std::cmp::Ordering::Less => {
                        seen_all_sorted = false;
                    }
                    std::cmp::Ordering::Greater => {}
                }
            }
            prev_raw_key = Some(key);

            if key == COL_NAME {
                if val.is_empty() {
                    return Err(IngestError::InvalidRequest(format!(
                        "timeseries[{ts_idx}] has empty {COL_NAME} value"
                    )));
                }
                name_sym = Some(v_sym);
                continue;
            }

            if !val.is_empty() && !self.config.ingest.is_replica_label(key) {
                self.label_pairs.push((k_sym, v_sym));
            }
        }

        // If labels arrived unsorted, sort and re-check for duplicate keys across all pairs.
        if !seen_all_sorted {
            let mut all_keys: Vec<&str> = pairs
                .iter()
                .map(|&[k_sym, _]| symbols[k_sym as usize].as_str())
                .collect();
            all_keys.sort_unstable();
            for win in all_keys.windows(2) {
                if win[0] == win[1] {
                    return Err(IngestError::InvalidRequest(format!(
                        "timeseries[{ts_idx}] contains duplicate label name {:?}",
                        win[0]
                    )));
                }
            }
        }

        name_sym.ok_or_else(|| {
            IngestError::InvalidRequest(format!(
                "timeseries[{ts_idx}] is missing required {COL_NAME} label"
            ))
        })
    }
}

/// Validates symbol-table references in `metadata` and `exemplars` matching Go
/// `storage/remote/write_handler.go`, even while metadata and exemplars are not yet materialized.
fn validate_metadata_and_exemplars(
    ts_idx: usize,
    ts: &write_v2::TimeSeries,
    sym_len: usize,
) -> Result<(), IngestError> {
    if let Some(meta) = &ts.metadata {
        if (meta.help_ref as usize) >= sym_len {
            return Err(IngestError::InvalidRequest(format!(
                "timeseries[{ts_idx}] metadata help_ref {} out of bounds (symbols len {sym_len})",
                meta.help_ref
            )));
        }
        if (meta.unit_ref as usize) >= sym_len {
            return Err(IngestError::InvalidRequest(format!(
                "timeseries[{ts_idx}] metadata unit_ref {} out of bounds (symbols len {sym_len})",
                meta.unit_ref
            )));
        }
    }
    for (ex_idx, ex) in ts.exemplars.iter().enumerate() {
        let (pairs, rem) = ex.labels_refs.as_chunks::<2>();
        if !rem.is_empty() {
            return Err(IngestError::InvalidRequest(format!(
                "timeseries[{ts_idx}] exemplar[{ex_idx}] has odd labels_refs length {}",
                ex.labels_refs.len()
            )));
        }
        for &[k_sym, v_sym] in pairs {
            if (k_sym as usize) >= sym_len || (v_sym as usize) >= sym_len {
                return Err(IngestError::InvalidRequest(format!(
                    "timeseries[{ts_idx}] exemplar[{ex_idx}] symbol ref ({k_sym}, {v_sym}) out of bounds (symbols len {sym_len})"
                )));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use arrow_array::Array;
    use arrow_array::cast::AsArray;
    use arrow_array::types::{Float64Type, TimestampMillisecondType, UInt64Type};
    use parquet_variant::Variant;
    use parquet_variant_compute::VariantArray;
    use prometheus_schema::{STALE_NAN, hot_variant_schema, is_stale_nan, validate_schema};

    use super::*;
    use crate::decompress::RW2_CONTENT_TYPE;

    fn make_req(symbols: &[&str], timeseries: Vec<write_v2::TimeSeries>) -> write_v2::Request {
        write_v2::Request {
            symbols: symbols.iter().map(|s| (*s).to_owned()).collect(),
            timeseries,
        }
    }

    fn decode_row_labels(
        batch: &arrow_array::RecordBatch,
        hot_labels: &[String],
        row: usize,
    ) -> BTreeMap<String, String> {
        let va = VariantArray::try_new(batch.column(4).as_ref()).unwrap();
        let metadata = va.metadata_column().as_binary_view();
        let residual_val = va.value_column().as_binary_view();
        let mut labels = BTreeMap::new();
        if let Some(typed) = va.typed_value_column() {
            let typed_struct = typed.as_struct();
            if !typed_struct.is_null(row) {
                for key in hot_labels {
                    let hot_struct = typed_struct.column_by_name(key).unwrap().as_struct();
                    let sv = hot_struct
                        .column_by_name("typed_value")
                        .unwrap()
                        .as_string_view();
                    if !hot_struct.is_null(row) && !sv.is_null(row) && !sv.value(row).is_empty() {
                        labels.insert(key.clone(), sv.value(row).to_owned());
                    }
                }
            }
        }
        if !residual_val.is_null(row) {
            let v = Variant::try_new(metadata.value(row), residual_val.value(row)).unwrap();
            if let Some(obj) = v.as_object() {
                for (k, val) in obj.iter() {
                    if let Some(s) = val.as_string()
                        && !s.is_empty()
                    {
                        labels.insert(k.to_owned(), s.to_owned());
                    }
                }
            }
        }
        labels
    }

    #[test]
    fn decodes_symbol_table_stale_nan_and_replica_stripping() {
        let req = make_req(
            &[
                "",
                "__name__",
                "http_requests_total",
                "job",
                "api",
                "handler",
                "/query",
                "replica",
                "a",
                "b",
            ],
            vec![
                write_v2::TimeSeries {
                    labels_refs: vec![1, 2, 3, 4, 5, 6, 7, 8],
                    samples: vec![
                        write_v2::Sample {
                            value: 10.0,
                            timestamp: 1_000,
                            start_timestamp: 0,
                        },
                        write_v2::Sample {
                            value: STALE_NAN,
                            timestamp: 2_000,
                            start_timestamp: 0,
                        },
                    ],
                    ..Default::default()
                },
                write_v2::TimeSeries {
                    // Unsorted labels + different HA replica -> must match series_id.
                    labels_refs: vec![7, 9, 5, 6, 3, 4, 1, 2],
                    samples: vec![write_v2::Sample {
                        value: 10.0,
                        timestamp: 1_000,
                        start_timestamp: 0,
                    }],
                    ..Default::default()
                },
            ],
        );

        let raw = req.encode_to_vec();
        let compressed = snap::raw::Encoder::new().compress_vec(&raw).unwrap();

        let ingest_cfg = IngestConfig::default()
            .with_replica_labels(["replica"])
            .unwrap();
        let cfg = Rw2Config::default().with_ingest(ingest_cfg.clone());
        let mut decoder = Rw2Decoder::new(cfg);
        let out = decoder
            .decode_http(RW2_CONTENT_TYPE, ["snappy"], &compressed)
            .unwrap();

        assert_eq!(out.stats.written_samples, 3);
        assert_eq!(out.batch.num_rows(), 2);
        assert_eq!(out.batch.schema(), hot_variant_schema(ingest_cfg.schema()));
        let hot = validate_schema(out.batch.schema().as_ref()).unwrap();

        let names = out.batch.column(0).as_string_view();
        assert_eq!(names.value(0), "http_requests_total");
        assert_eq!(names.value(1), "http_requests_total");

        let ids = out.batch.column(1).as_primitive::<UInt64Type>();
        assert_eq!(ids.value(0), ids.value(1));

        // Replica label must be stripped; hot `job` and residual `handler` survive.
        let expected_labels = BTreeMap::from([
            ("handler".to_owned(), "/query".to_owned()),
            ("job".to_owned(), "api".to_owned()),
        ]);
        assert_eq!(decode_row_labels(&out.batch, &hot, 0), expected_labels);
        assert_eq!(decode_row_labels(&out.batch, &hot, 1), expected_labels);

        let samples = out.batch.column(5).as_list::<i32>();
        let inner = samples.values().as_struct();
        let ts = inner.column(0).as_primitive::<TimestampMillisecondType>();
        let vals = inner.column(1).as_primitive::<Float64Type>();
        let offs = samples.value_offsets();
        let mut all_pts: Vec<(i64, u64)> = Vec::new();
        for r in 0..out.batch.num_rows() {
            for i in (offs[r] as usize)..(offs[r + 1] as usize) {
                all_pts.push((ts.value(i), vals.value(i).to_bits()));
            }
        }
        assert_eq!(all_pts.len(), 3);
        assert!(
            all_pts
                .iter()
                .any(|&(t, bits)| t == 2_000 && is_stale_nan(f64::from_bits(bits)))
        );

        let hist = out.batch.column(6);
        assert_eq!(hist.logical_null_count(), 2);
    }

    #[test]
    fn rejects_invalid_rw2_requests_with_400() {
        let mut decoder = Rw2Decoder::default();

        // symbols[0] != ""
        let bad_sym0 = make_req(&["not_empty"], vec![]);
        assert_eq!(
            decoder
                .decode_request(&bad_sym0)
                .unwrap_err()
                .http_status_code(),
            400
        );

        // Odd labels_refs
        let odd_refs = make_req(
            &["", "__name__", "up"],
            vec![write_v2::TimeSeries {
                labels_refs: vec![1, 2, 1],
                samples: vec![write_v2::Sample {
                    value: 1.0,
                    timestamp: 1,
                    start_timestamp: 0,
                }],
                ..Default::default()
            }],
        );
        assert_eq!(
            decoder
                .decode_request(&odd_refs)
                .unwrap_err()
                .http_status_code(),
            400
        );

        // Duplicate label names (even when unsorted)
        let dup_labels = make_req(
            &["", "__name__", "up", "job", "a", "b"],
            vec![write_v2::TimeSeries {
                labels_refs: vec![3, 4, 1, 2, 3, 5],
                samples: vec![write_v2::Sample {
                    value: 1.0,
                    timestamp: 1,
                    start_timestamp: 0,
                }],
                ..Default::default()
            }],
        );
        assert_eq!(
            decoder
                .decode_request(&dup_labels)
                .unwrap_err()
                .http_status_code(),
            400
        );

        // Missing __name__
        let no_name = make_req(
            &["", "job", "a"],
            vec![write_v2::TimeSeries {
                labels_refs: vec![1, 2],
                samples: vec![write_v2::Sample {
                    value: 1.0,
                    timestamp: 1,
                    start_timestamp: 0,
                }],
                ..Default::default()
            }],
        );
        assert_eq!(
            decoder
                .decode_request(&no_name)
                .unwrap_err()
                .http_status_code(),
            400
        );

        // Empty TimeSeries and exemplar-only TimeSeries are rejected per Go write_handler.go.
        for bad_ts in [
            write_v2::TimeSeries {
                labels_refs: vec![1, 2],
                ..Default::default()
            },
            write_v2::TimeSeries {
                labels_refs: vec![1, 2],
                exemplars: vec![write_v2::Exemplar {
                    labels_refs: vec![],
                    value: 1.0,
                    timestamp: 1,
                }],
                ..Default::default()
            },
        ] {
            let req = make_req(&["", "__name__", "up"], vec![bad_ts]);
            assert_eq!(
                decoder.decode_request(&req).unwrap_err().http_status_code(),
                400
            );
        }

        // Mixed samples and histograms on the same TimeSeries are accepted per Go write_handler.go.
        let mixed = make_req(
            &["", "__name__", "up"],
            vec![write_v2::TimeSeries {
                labels_refs: vec![1, 2],
                samples: vec![write_v2::Sample {
                    value: 1.0,
                    timestamp: 1,
                    start_timestamp: 0,
                }],
                histograms: vec![write_v2::Histogram::default()],
                ..Default::default()
            }],
        );
        let out = decoder.decode_request(&mixed).unwrap();
        assert_eq!(out.stats.written_samples, 1);
        assert_eq!(out.stats.skipped_histograms, 1);

        // Out-of-bounds metadata refs and invalid exemplar labels_refs are rejected with 400.
        for bad_ts in [
            write_v2::TimeSeries {
                labels_refs: vec![1, 2],
                samples: vec![write_v2::Sample {
                    value: 1.0,
                    timestamp: 1,
                    start_timestamp: 0,
                }],
                metadata: Some(write_v2::Metadata {
                    r#type: 1,
                    help_ref: 99,
                    unit_ref: 0,
                }),
                ..Default::default()
            },
            write_v2::TimeSeries {
                labels_refs: vec![1, 2],
                samples: vec![write_v2::Sample {
                    value: 1.0,
                    timestamp: 1,
                    start_timestamp: 0,
                }],
                metadata: Some(write_v2::Metadata {
                    r#type: 1,
                    help_ref: 0,
                    unit_ref: 99,
                }),
                ..Default::default()
            },
            write_v2::TimeSeries {
                labels_refs: vec![1, 2],
                samples: vec![write_v2::Sample {
                    value: 1.0,
                    timestamp: 1,
                    start_timestamp: 0,
                }],
                exemplars: vec![write_v2::Exemplar {
                    labels_refs: vec![1],
                    value: 1.0,
                    timestamp: 1,
                }],
                ..Default::default()
            },
            write_v2::TimeSeries {
                labels_refs: vec![1, 2],
                samples: vec![write_v2::Sample {
                    value: 1.0,
                    timestamp: 1,
                    start_timestamp: 0,
                }],
                exemplars: vec![write_v2::Exemplar {
                    labels_refs: vec![1, 99],
                    value: 1.0,
                    timestamp: 1,
                }],
                ..Default::default()
            },
        ] {
            let req = make_req(&["", "__name__", "up"], vec![bad_ts]);
            assert_eq!(
                decoder.decode_request(&req).unwrap_err().http_status_code(),
                400
            );
        }
    }

    #[test]
    fn written_samples_matches_deduplicated_sample_count() {
        let req = make_req(
            &["", "__name__", "up", "job", "api"],
            vec![write_v2::TimeSeries {
                labels_refs: vec![1, 2, 3, 4],
                samples: vec![
                    write_v2::Sample {
                        value: 1.0,
                        timestamp: 1_000,
                        start_timestamp: 0,
                    },
                    write_v2::Sample {
                        value: 2.0,
                        timestamp: 1_000,
                        start_timestamp: 0,
                    },
                ],
                ..Default::default()
            }],
        );
        let mut decoder = Rw2Decoder::default();
        let out = decoder.decode_request(&req).unwrap();
        assert_eq!(out.stats.written_samples, 1);
        assert_eq!(out.meta.sample_count, 1);
        let samples = out.batch.column(5).as_list::<i32>();
        let values = samples
            .values()
            .as_struct()
            .column(1)
            .as_primitive::<Float64Type>();
        assert_eq!(values.values(), &[2.0]);
    }

    #[test]
    fn clears_and_trims_scratch_buffers_after_large_or_failed_requests() {
        let mut decoder = Rw2Decoder::default();

        // Repeated 2-byte empty TimeSeries entries grow proto_req.timeseries past
        // MAX_RETAINED_SERIES before failing validation with 400.
        let mut spike_pb = Vec::with_capacity((MAX_RETAINED_SERIES + 512) * 2);
        for _ in 0..(MAX_RETAINED_SERIES + 512) {
            spike_pb.extend_from_slice(&[0x2a, 0x00]);
        }
        assert_eq!(
            decoder
                .decode_protobuf(&spike_pb)
                .unwrap_err()
                .http_status_code(),
            400
        );
        assert!(decoder.proto_req.timeseries.is_empty());
        assert!(decoder.proto_req.symbols.is_empty());
        assert!(decoder.proto_req.timeseries.capacity() <= MAX_RETAINED_SERIES * 2);

        // Successful decode must also clear live proto_req payload before returning.
        let ok_req = make_req(
            &["", "__name__", "up"],
            vec![write_v2::TimeSeries {
                labels_refs: vec![1, 2],
                samples: vec![write_v2::Sample {
                    value: 1.0,
                    timestamp: 1_000,
                    start_timestamp: 0,
                }],
                ..Default::default()
            }],
        );
        let ok_pb = ok_req.encode_to_vec();
        let _ = decoder.decode_protobuf(&ok_pb).unwrap();
        assert!(decoder.proto_req.symbols.is_empty());
        assert!(decoder.proto_req.timeseries.is_empty());
    }

    #[test]
    fn default_config_preserves_replica_label_and_distinct_series_ids() {
        let req = make_req(
            &["", "__name__", "up", "replica", "ha-0", "ha-1"],
            vec![
                write_v2::TimeSeries {
                    labels_refs: vec![1, 2, 3, 4],
                    samples: vec![write_v2::Sample {
                        value: 1.0,
                        timestamp: 1_000,
                        start_timestamp: 0,
                    }],
                    ..Default::default()
                },
                write_v2::TimeSeries {
                    labels_refs: vec![1, 2, 3, 5],
                    samples: vec![write_v2::Sample {
                        value: 1.0,
                        timestamp: 1_000,
                        start_timestamp: 0,
                    }],
                    ..Default::default()
                },
            ],
        );
        let mut decoder = Rw2Decoder::default();
        let out = decoder.decode_request(&req).unwrap();
        assert_eq!(out.batch.num_rows(), 2);

        let hot = validate_schema(out.batch.schema().as_ref()).unwrap();
        let ids = out.batch.column(1).as_primitive::<UInt64Type>();
        assert_ne!(ids.value(0), ids.value(1));
        let lbls: Vec<_> = (0..2)
            .map(|r| decode_row_labels(&out.batch, &hot, r))
            .collect();
        assert!(
            lbls.iter()
                .any(|m| m.get("replica").map(String::as_str) == Some("ha-0"))
        );
        assert!(
            lbls.iter()
                .any(|m| m.get("replica").map(String::as_str) == Some("ha-1"))
        );
    }

    #[test]
    fn covers_protobuf_empty_histogram_only_labels_headers_and_reuse_after_errors() {
        // Response header formatting uses canonical RW 2.0 `*-Written` names.
        let hdrs = Rw2ResponseHeaders {
            written_samples: 7,
            written_histograms: 2,
            written_exemplars: 1,
        };
        assert_eq!(
            hdrs.header_pairs(),
            [
                ("X-Prometheus-Remote-Write-Samples-Written", "7".to_owned()),
                (
                    "X-Prometheus-Remote-Write-Histograms-Written",
                    "2".to_owned()
                ),
                (
                    "X-Prometheus-Remote-Write-Exemplars-Written",
                    "1".to_owned()
                ),
            ]
        );
        assert_eq!(
            Rw2ResponseHeaders::default().header_pairs(),
            [
                ("X-Prometheus-Remote-Write-Samples-Written", "0".to_owned()),
                (
                    "X-Prometheus-Remote-Write-Histograms-Written",
                    "0".to_owned()
                ),
                (
                    "X-Prometheus-Remote-Write-Exemplars-Written",
                    "0".to_owned()
                ),
            ]
        );

        let ingest_cfg = IngestConfig::default()
            .with_replica_labels(["replica"])
            .unwrap();
        let mut cfg = Rw2Config::default().with_ingest(ingest_cfg);
        cfg.max_decoded_bytes = 256;
        let mut decoder = Rw2Decoder::new(cfg);
        assert_eq!(decoder.config().max_decoded_bytes, 256);

        // Empty protobuf decodes cleanly to an empty batch.
        let empty = decoder.decode_protobuf(&[]).unwrap();
        assert_eq!(empty.batch.num_rows(), 0);
        assert_eq!(empty.stats.series, 0);
        assert_eq!(empty.meta.row_count, 0);
        assert_eq!(empty.meta.min_ts, 0);
        assert_eq!(empty.meta.max_ts, 0);

        // Histogram-only request yields 0 rows while recording skipped_histograms, and still
        // validates labels on histogram-only series.
        let hist_only = make_req(
            &["", "__name__", "rpc_duration_seconds"],
            vec![write_v2::TimeSeries {
                labels_refs: vec![1, 2],
                histograms: vec![write_v2::Histogram::default()],
                ..Default::default()
            }],
        );
        let hist_out = decoder.decode_request(&hist_only).unwrap();
        assert_eq!(hist_out.batch.num_rows(), 0);
        assert_eq!(hist_out.stats.written_samples, 0);
        assert_eq!(hist_out.stats.skipped_histograms, 1);

        let bad_hist_labels = make_req(
            &["", "job", "api"],
            vec![write_v2::TimeSeries {
                labels_refs: vec![1, 2],
                histograms: vec![write_v2::Histogram::default()],
                ..Default::default()
            }],
        );
        assert_eq!(
            decoder
                .decode_request(&bad_hist_labels)
                .unwrap_err()
                .http_status_code(),
            400
        );

        // Additional label validation branches: OOB key/value, empty key, empty __name__,
        // adjacent sorted duplicate, duplicate stripped replica label, duplicate empty-value label.
        for bad_req in [
            make_req(
                &["", "__name__", "up"],
                vec![write_v2::TimeSeries {
                    labels_refs: vec![99, 2],
                    samples: vec![write_v2::Sample {
                        value: 1.0,
                        timestamp: 1,
                        start_timestamp: 0,
                    }],
                    ..Default::default()
                }],
            ),
            make_req(
                &["", "__name__", "up"],
                vec![write_v2::TimeSeries {
                    labels_refs: vec![1, 99],
                    samples: vec![write_v2::Sample {
                        value: 1.0,
                        timestamp: 1,
                        start_timestamp: 0,
                    }],
                    ..Default::default()
                }],
            ),
            make_req(
                &["", "__name__", "up"],
                vec![write_v2::TimeSeries {
                    labels_refs: vec![0, 2, 1, 2],
                    samples: vec![write_v2::Sample {
                        value: 1.0,
                        timestamp: 1,
                        start_timestamp: 0,
                    }],
                    ..Default::default()
                }],
            ),
            make_req(
                &["", "__name__"],
                vec![write_v2::TimeSeries {
                    labels_refs: vec![1, 0],
                    samples: vec![write_v2::Sample {
                        value: 1.0,
                        timestamp: 1,
                        start_timestamp: 0,
                    }],
                    ..Default::default()
                }],
            ),
            make_req(
                &["", "__name__", "up", "job", "a", "b"],
                vec![write_v2::TimeSeries {
                    labels_refs: vec![1, 2, 3, 4, 3, 5],
                    samples: vec![write_v2::Sample {
                        value: 1.0,
                        timestamp: 1,
                        start_timestamp: 0,
                    }],
                    ..Default::default()
                }],
            ),
            make_req(
                &["", "__name__", "up", "replica", "a", "b"],
                vec![write_v2::TimeSeries {
                    labels_refs: vec![1, 2, 3, 4, 3, 5],
                    samples: vec![write_v2::Sample {
                        value: 1.0,
                        timestamp: 1,
                        start_timestamp: 0,
                    }],
                    ..Default::default()
                }],
            ),
            make_req(
                &["", "__name__", "up", "job", "a"],
                vec![write_v2::TimeSeries {
                    labels_refs: vec![1, 2, 3, 0, 3, 4],
                    samples: vec![write_v2::Sample {
                        value: 1.0,
                        timestamp: 1,
                        start_timestamp: 0,
                    }],
                    ..Default::default()
                }],
            ),
        ] {
            assert_eq!(
                decoder
                    .decode_request(&bad_req)
                    .unwrap_err()
                    .http_status_code(),
                400
            );
        }

        // Reuse the same decoder through 415 -> 413 -> 400 decompress -> 400 corrupt proto ->
        // 400 mid-batch invalid series -> valid decode with empty-value label dropped and
        // multi-series min_ts sorting.
        assert_eq!(
            decoder
                .decode_http("application/json", ["gzip"], &[0xff; 512])
                .unwrap_err()
                .http_status_code(),
            415
        );
        assert_eq!(
            decoder
                .decode_http(RW2_CONTENT_TYPE, ["gzip"], &[0xff; 512])
                .unwrap_err()
                .http_status_code(),
            415
        );
        assert_eq!(
            decoder
                .decode_protobuf(&[0u8; 257])
                .unwrap_err()
                .http_status_code(),
            413
        );
        assert_eq!(
            decoder
                .decode_compressed(Compression::Snappy, &[0xff, 0xff])
                .unwrap_err()
                .http_status_code(),
            400
        );
        let corrupt_pb = [
            0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01,
        ];
        assert_eq!(
            decoder
                .decode_protobuf(&corrupt_pb)
                .unwrap_err()
                .http_status_code(),
            400
        );
        let corrupt_snappy = snap::raw::Encoder::new().compress_vec(&corrupt_pb).unwrap();
        assert_eq!(
            decoder
                .decode_compressed(Compression::Snappy, &corrupt_snappy)
                .unwrap_err()
                .http_status_code(),
            400
        );
        let partial_bad = make_req(
            &["", "__name__", "up", "job", "api"],
            vec![
                write_v2::TimeSeries {
                    labels_refs: vec![1, 2, 3, 4],
                    samples: vec![write_v2::Sample {
                        value: 1.0,
                        timestamp: 100,
                        start_timestamp: 0,
                    }],
                    ..Default::default()
                },
                write_v2::TimeSeries {
                    labels_refs: vec![3, 4], // missing __name__
                    samples: vec![write_v2::Sample {
                        value: 2.0,
                        timestamp: 200,
                        start_timestamp: 0,
                    }],
                    ..Default::default()
                },
            ],
        );
        assert_eq!(
            decoder
                .decode_request(&partial_bad)
                .unwrap_err()
                .http_status_code(),
            400
        );

        // Final valid decode on the same decoder confirms no stale state leaked across errors.
        let valid_req = make_req(
            &["", "__name__", "up", "job", "api", "empty_lbl"],
            vec![
                write_v2::TimeSeries {
                    labels_refs: vec![1, 2, 3, 4, 5, 0],
                    samples: vec![write_v2::Sample {
                        value: 2.0,
                        timestamp: 2_000,
                        start_timestamp: 0,
                    }],
                    ..Default::default()
                },
                write_v2::TimeSeries {
                    labels_refs: vec![1, 2, 3, 4],
                    samples: vec![write_v2::Sample {
                        value: 1.0,
                        timestamp: 1_000,
                        start_timestamp: 0,
                    }],
                    ..Default::default()
                },
            ],
        );
        let pb = valid_req.encode_to_vec();
        let out = decoder.decode_protobuf(&pb).unwrap();
        assert_eq!(out.batch.num_rows(), 2);
        let ids = out.batch.column(1).as_primitive::<UInt64Type>();
        assert_eq!(ids.value(0), ids.value(1));
        let min_ts = out
            .batch
            .column(2)
            .as_primitive::<TimestampMillisecondType>();
        assert_eq!(min_ts.value(0), 1_000);
        assert_eq!(min_ts.value(1), 2_000);
        let hot = validate_schema(out.batch.schema().as_ref()).unwrap();
        assert!(!decode_row_labels(&out.batch, &hot, 0).contains_key("empty_lbl"));
        assert!(!decode_row_labels(&out.batch, &hot, 1).contains_key("empty_lbl"));
    }
}
