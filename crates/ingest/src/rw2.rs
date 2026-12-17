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

use std::sync::Arc;

use arrow_array::StringViewArray;
use prost::Message;

use crate::batch_builder::CanonicalBatchBuilder;
use crate::decompress::{
    Compression, DEFAULT_MAX_BODY_BYTES, DEFAULT_MAX_ZSTD_WINDOW_BYTES, Decompressor,
    parse_content_encoding, parse_rw2_content_type,
};
use crate::error::IngestError;
use crate::hash::{hash_sorted_labels, is_replica_label};
use crate::proto::write_v2;
use crate::schema::{IngestBatch, IngestConfig, IngestStats, METRIC_NAME_COLUMN};

/// HTTP response header reporting written float samples per Remote Write 2.0.
pub const HEADER_WRITTEN_SAMPLES: &str = "X-Prometheus-Remote-Write-Written-Samples";
/// HTTP response header reporting written native histograms per Remote Write 2.0.
pub const HEADER_WRITTEN_HISTOGRAMS: &str = "X-Prometheus-Remote-Write-Written-Histograms";
/// HTTP response header reporting written exemplars per Remote Write 2.0.
pub const HEADER_WRITTEN_EXEMPLARS: &str = "X-Prometheus-Remote-Write-Written-Exemplars";

/// Standard Remote Write 2.0 response accounting headers derived from [`IngestStats`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Rw2ResponseHeaders {
    /// Count written to `X-Prometheus-Remote-Write-Written-Samples`.
    pub written_samples: u64,
    /// Count written to `X-Prometheus-Remote-Write-Written-Histograms`.
    pub written_histograms: u64,
    /// Count written to `X-Prometheus-Remote-Write-Written-Exemplars`.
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
/// into canonical Apache Arrow `RecordBatch`es.
///
/// Maps `Request.symbols` once into a shared `StringViewArray` referenced by
/// `DictionaryArray<UInt32Type>` columns without per-sample string copies.
pub struct Rw2Decoder {
    config: Rw2Config,
    decompressor: Decompressor,
    /// Reusable prost message buffer so `Vec` allocations inside `Request` are recycled.
    proto_req: write_v2::Request,
    /// Reusable per-series scratch for `(key_sym, val_sym)` pairs.
    label_pairs: Vec<(u32, u32)>,
    /// Reusable per-series scratch for promoted `(col_idx, val_sym)` pairs.
    promoted_scratch: Vec<(usize, u32)>,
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
            promoted_scratch: Vec::new(),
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
        let raw = self.decompressor.decompress(
            encoding,
            compressed,
            self.config.max_compressed_bytes,
            self.config.max_decoded_bytes,
            self.config.max_zstd_window_bytes,
        )?;
        self.proto_req.clear();
        self.proto_req
            .merge(raw)
            .map_err(|e| IngestError::ProtoDecode(e.to_string()))?;

        // Move the recycled request out briefly to avoid borrow conflicts with scratch buffers,
        // then restore it so its backing Vec capacities stay warm across calls.
        let req = std::mem::take(&mut self.proto_req);
        let result = self.decode_request(&req);
        self.proto_req = req;
        result
    }

    /// Decodes an uncompressed protobuf `io.prometheus.write.v2.Request` byte slice.
    pub fn decode_protobuf(&mut self, protobuf: &[u8]) -> Result<IngestBatch, IngestError> {
        if protobuf.len() > self.config.max_decoded_bytes {
            return Err(IngestError::PayloadTooLarge {
                limit: self.config.max_decoded_bytes,
            });
        }
        self.proto_req.clear();
        self.proto_req
            .merge(protobuf)
            .map_err(|e| IngestError::ProtoDecode(e.to_string()))?;

        let req = std::mem::take(&mut self.proto_req);
        let result = self.decode_request(&req);
        self.proto_req = req;
        result
    }

    /// Converts an already-decoded [`write_v2::Request`] directly into a canonical [`IngestBatch`].
    pub fn decode_request(&mut self, req: &write_v2::Request) -> Result<IngestBatch, IngestError> {
        let symbols = &req.symbols;
        if !symbols.is_empty() && !symbols[0].is_empty() {
            return Err(IngestError::InvalidRequest(
                "symbols[0] must be the empty string per RW 2.0 specification".to_owned(),
            ));
        }

        let mut total_samples: usize = 0;
        let mut stats = IngestStats {
            series: req.timeseries.len() as u64,
            ..IngestStats::default()
        };

        for (ts_idx, ts) in req.timeseries.iter().enumerate() {
            if !ts.samples.is_empty() && !ts.histograms.is_empty() {
                return Err(IngestError::InvalidRequest(format!(
                    "timeseries[{ts_idx}] specifies both float samples and histograms"
                )));
            }
            if ts.samples.is_empty() && ts.histograms.is_empty() && ts.exemplars.is_empty() {
                return Err(IngestError::InvalidRequest(format!(
                    "timeseries[{ts_idx}] has no samples, histograms, or exemplars"
                )));
            }
            total_samples = total_samples
                .checked_add(ts.samples.len())
                .ok_or_else(|| IngestError::InvalidRequest("sample count overflow".to_owned()))?;
            stats.skipped_histograms += ts.histograms.len() as u64;
            stats.skipped_exemplars += ts.exemplars.len() as u64;
        }

        let symbol_values = Arc::new(StringViewArray::from_iter_values(
            symbols.iter().map(String::as_str),
        ));

        let mut builder =
            CanonicalBatchBuilder::new(total_samples, self.config.ingest.max_label_columns);
        let mut overflow_scratch: Vec<(&str, &str)> = Vec::new();

        for (ts_idx, ts) in req.timeseries.iter().enumerate() {
            let name_sym = self.validate_and_prepare_labels(ts_idx, &ts.labels_refs, symbols)?;

            if ts.samples.is_empty() {
                continue;
            }

            let series_id = hash_sorted_labels(self.label_pairs.iter().map(|&(k_sym, v_sym)| {
                (
                    symbols[k_sym as usize].as_str(),
                    symbols[v_sym as usize].as_str(),
                )
            }));

            self.promoted_scratch.clear();
            overflow_scratch.clear();
            for &(k_sym, v_sym) in &self.label_pairs {
                let key = symbols[k_sym as usize].as_str();
                if key == METRIC_NAME_COLUMN {
                    continue;
                }
                if let Some(col_idx) = builder.resolve_label_column(key) {
                    self.promoted_scratch.push((col_idx, v_sym));
                } else {
                    overflow_scratch.push((key, symbols[v_sym as usize].as_str()));
                }
            }

            for sample in &ts.samples {
                builder.append_sample(
                    name_sym,
                    series_id,
                    sample.timestamp,
                    sample.value,
                    &self.promoted_scratch,
                    &overflow_scratch,
                )?;
                stats.written_samples += 1;
            }
        }

        let batch = builder.finish(symbol_values)?;
        Ok(IngestBatch { batch, stats })
    }

    /// Validates `labels_refs`, checks for duplicate label names and missing `__name__`,
    /// strips configured HA replica labels and empty values, and leaves canonical sorted
    /// `(key_sym, val_sym)` pairs in `self.label_pairs`.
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
        let replica_labels = self.config.ingest.replica_labels();

        self.label_pairs.clear();
        let mut raw_pairs_sorted = true;
        let mut prev_raw_key: Option<&str> = None;
        let mut name_sym: Option<u32> = None;

        // First validate all symbol indices, empty label names, and detect duplicates even
        // on stripped replica/empty labels.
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
                        raw_pairs_sorted = false;
                        seen_all_sorted = false;
                    }
                    std::cmp::Ordering::Greater => {}
                }
            }
            prev_raw_key = Some(key);

            if key == METRIC_NAME_COLUMN {
                if val.is_empty() {
                    return Err(IngestError::InvalidRequest(format!(
                        "timeseries[{ts_idx}] has empty {METRIC_NAME_COLUMN} value"
                    )));
                }
                name_sym = Some(v_sym);
            }

            if !val.is_empty() && !is_replica_label(replica_labels, key) {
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
        if !raw_pairs_sorted {
            self.label_pairs
                .sort_unstable_by(|a, b| symbols[a.0 as usize].cmp(&symbols[b.0 as usize]));
        }

        name_sym.ok_or_else(|| {
            IngestError::InvalidRequest(format!(
                "timeseries[{ts_idx}] is missing required {METRIC_NAME_COLUMN} label"
            ))
        })
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::cast::AsArray;
    use arrow_array::types::UInt32Type;
    use arrow_array::{Array, MapArray, StringViewArray};

    use super::*;
    use crate::decompress::RW2_CONTENT_TYPE;
    use crate::schema::{EXTRA_LABELS_COLUMN, STALE_NAN, is_stale_nan, label_column_name};

    fn make_req(symbols: &[&str], timeseries: Vec<write_v2::TimeSeries>) -> write_v2::Request {
        write_v2::Request {
            symbols: symbols.iter().map(|s| (*s).to_owned()).collect(),
            timeseries,
        }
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
                "replica",
                "a",
                "b",
            ],
            vec![
                write_v2::TimeSeries {
                    labels_refs: vec![1, 2, 3, 4, 5, 6],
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
                    labels_refs: vec![5, 7, 3, 4, 1, 2],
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

        let cfg = Rw2Config::default()
            .with_ingest(IngestConfig::default().with_replica_labels(["replica"]));
        let mut decoder = Rw2Decoder::new(cfg);
        let out = decoder
            .decode_http(RW2_CONTENT_TYPE, ["snappy"], &compressed)
            .unwrap();

        assert_eq!(out.stats.written_samples, 3);
        assert_eq!(out.batch.num_rows(), 3);
        // Replica column must be stripped; only `lbl_job` remains alongside 5 system columns.
        assert_eq!(out.batch.num_columns(), 6);
        assert!(
            out.batch
                .column_by_name(&label_column_name("replica"))
                .is_none()
        );

        let ids = out
            .batch
            .column(1)
            .as_primitive::<arrow_array::types::UInt64Type>();
        assert_eq!(ids.value(0), ids.value(1));
        assert_eq!(ids.value(0), ids.value(2));

        let vals = out
            .batch
            .column(3)
            .as_primitive::<arrow_array::types::Float64Type>();
        assert_eq!(vals.value(0), 10.0);
        assert!(is_stale_nan(vals.value(1)));
        assert_eq!(vals.value(2), 10.0);

        let hist = out.batch.column(4);
        assert_eq!(hist.null_count(), 3);

        // Verify __name__ and lbl_job share the exact symbol dictionary values.
        let name_dict = out.batch.column(0).as_dictionary::<UInt32Type>();
        let job_dict = out
            .batch
            .column_by_name(&label_column_name("job"))
            .unwrap()
            .as_dictionary::<UInt32Type>();
        let name_vals = name_dict
            .values()
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap();
        assert_eq!(
            name_vals.value(name_dict.keys().value(0) as usize),
            "http_requests_total"
        );
        assert!(Arc::ptr_eq(name_dict.values(), job_dict.values()));
    }

    #[test]
    fn spills_labels_beyond_max_label_columns_into_extra_map() {
        let req = make_req(
            &["", "__name__", "m", "a", "1", "b", "2", "c", "3"],
            vec![write_v2::TimeSeries {
                labels_refs: vec![1, 2, 3, 4, 5, 6, 7, 8],
                samples: vec![write_v2::Sample {
                    value: 1.0,
                    timestamp: 100,
                    start_timestamp: 0,
                }],
                ..Default::default()
            }],
        );
        let cfg =
            Rw2Config::default().with_ingest(IngestConfig::default().with_max_label_columns(2));
        let mut decoder = Rw2Decoder::new(cfg);
        let out = decoder.decode_request(&req).unwrap();

        assert!(out.batch.column_by_name(&label_column_name("a")).is_some());
        assert!(out.batch.column_by_name(&label_column_name("b")).is_some());
        assert!(out.batch.column_by_name(&label_column_name("c")).is_none());

        let extra = out
            .batch
            .column_by_name(EXTRA_LABELS_COLUMN)
            .unwrap()
            .as_any()
            .downcast_ref::<MapArray>()
            .unwrap();
        assert_eq!(extra.len(), 1);
        assert_eq!(extra.value_length(0), 1);
        let entry = extra.value(0);
        let keys = entry.column(0).as_string::<i32>();
        let vals = entry.column(1).as_string::<i32>();
        assert_eq!(keys.value(0), "c");
        assert_eq!(vals.value(0), "3");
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

        // Both samples and histograms on the same TimeSeries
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
        assert_eq!(
            decoder
                .decode_request(&mixed)
                .unwrap_err()
                .http_status_code(),
            400
        );
    }
}
