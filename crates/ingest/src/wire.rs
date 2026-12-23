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

//! Zero-copy Protobuf 3 wire parser for Prometheus Remote Write `2.0-rc.7`
//! ([`io.prometheus.write.v2`](https://buf.build/prometheus/prometheus/docs/main:io.prometheus.write.v2)).
//!
//! Decodes wire bytes matching upstream
//! [`io/prometheus/write/v2/types.proto`](https://buf.build/prometheus/prometheus/file/main:io/prometheus/write/v2/types.proto)
//! (`Version: v2.0-rc.5`, unchanged in `rc.6` and `rc.7`; verified against `prometheus/prometheus`
//! [`f7088f16`](https://github.com/prometheus/prometheus/blob/f7088f164c024ac947f507fdd0e8a76dc49681da/prompb/io/prometheus/write/v2/types.proto),
//! identical in `v3.17.0` / Go module `v0.317.0`)
//! directly into reusable scratch buffers so steady-state decoding avoids per-symbol `String` and
//! per-series `Vec` allocations without requiring `prost` or build-time protobuf codegen.

use prometheus_schema::Sample;

use crate::error::IngestError;

const WIRE_VARINT: u8 = 0;
const WIRE_I64: u8 = 1;
const WIRE_LEN: u8 = 2;
const WIRE_SGROUP: u8 = 3;
const WIRE_EGROUP: u8 = 4;
const WIRE_I32: u8 = 5;

/// Recursion depth limit matching `prost::RECURSION_LIMIT` for unknown group skipping.
const MAX_GROUP_DEPTH: usize = 100;

#[inline]
fn proto_err(msg: impl Into<String>) -> IngestError {
    IngestError::ProtoDecode(msg.into())
}

#[inline]
fn check_wire_type(expected: u8, actual: u8) -> Result<(), IngestError> {
    if actual != expected {
        return Err(proto_err(format!(
            "unexpected wire type {actual}, expected {expected}"
        )));
    }
    Ok(())
}

/// Decodes a Protobuf LEB128 varint (at most 10 bytes, rejecting `u64` overflow).
#[inline]
fn decode_varint(buf: &mut &[u8]) -> Result<u64, IngestError> {
    let bytes = *buf;
    let Some(&b0) = bytes.first() else {
        return Err(proto_err("unexpected EOF while decoding varint"));
    };
    if b0 < 0x80 {
        *buf = &bytes[1..];
        return Ok(u64::from(b0));
    }
    let Some(&b1) = bytes.get(1) else {
        return Err(proto_err("truncated varint"));
    };
    let low = u64::from(b0 & 0x7f) | (u64::from(b1 & 0x7f) << 7);
    if b1 < 0x80 {
        *buf = &bytes[2..];
        return Ok(low);
    }
    decode_varint_rest(buf, low)
}

#[inline]
fn decode_varint_rest(buf: &mut &[u8], mut val: u64) -> Result<u64, IngestError> {
    let bytes = *buf;
    for (offset, &b) in bytes[2..].iter().take(8).enumerate() {
        let i = offset + 2;
        // 10th byte may carry only bit 63 (0x00 or 0x01); anything else overflows u64 or >10 bytes.
        if i == 9 && b >= 0x02 {
            return Err(proto_err("varint overflow"));
        }
        val |= u64::from(b & 0x7f) << (i * 7);
        if b < 0x80 {
            *buf = &bytes[i + 1..];
            return Ok(val);
        }
    }
    Err(proto_err("truncated varint"))
}

#[inline]
fn decode_key(buf: &mut &[u8]) -> Result<(u32, u8), IngestError> {
    let key = decode_varint(buf)?;
    if key > u64::from(u32::MAX) {
        return Err(proto_err("field key exceeds u32"));
    }
    let wire_type = (key & 0x07) as u8;
    let tag = (key >> 3) as u32;
    if tag == 0 || wire_type > WIRE_I32 {
        return Err(proto_err("invalid field tag or wire type"));
    }
    Ok((tag, wire_type))
}

#[inline]
fn read_fixed64(buf: &mut &[u8]) -> Result<u64, IngestError> {
    let Some((chunk, rest)) = buf.split_first_chunk::<8>() else {
        return Err(proto_err("truncated 64-bit value"));
    };
    *buf = rest;
    Ok(u64::from_le_bytes(*chunk))
}

#[inline]
fn read_len_delimited<'a>(buf: &mut &'a [u8]) -> Result<&'a [u8], IngestError> {
    let len_u64 = decode_varint(buf)?;
    let len = usize::try_from(len_u64).map_err(|_| proto_err("length delimiter exceeds usize"))?;
    let Some((slice, rest)) = buf.split_at_checked(len) else {
        return Err(proto_err("truncated length-delimited field"));
    };
    *buf = rest;
    Ok(slice)
}

fn skip_field(buf: &mut &[u8], tag: u32, wire_type: u8, depth: usize) -> Result<(), IngestError> {
    match wire_type {
        WIRE_VARINT => {
            decode_varint(buf)?;
            Ok(())
        }
        WIRE_I64 => {
            read_fixed64(buf)?;
            Ok(())
        }
        WIRE_LEN => {
            read_len_delimited(buf)?;
            Ok(())
        }
        WIRE_I32 => {
            let Some((_, rest)) = buf.split_first_chunk::<4>() else {
                return Err(proto_err("truncated 32-bit value"));
            };
            *buf = rest;
            Ok(())
        }
        WIRE_SGROUP => {
            if depth == 0 {
                return Err(proto_err("group recursion limit reached"));
            }
            loop {
                if buf.is_empty() {
                    return Err(proto_err("unterminated group"));
                }
                let (inner_tag, inner_wt) = decode_key(buf)?;
                if inner_wt == WIRE_EGROUP {
                    if inner_tag == tag {
                        return Ok(());
                    }
                    return Err(proto_err("mismatched end group tag"));
                }
                skip_field(buf, inner_tag, inner_wt, depth - 1)?;
            }
        }
        WIRE_EGROUP => Err(proto_err("unexpected end group")),
        _ => Err(proto_err("invalid wire type")),
    }
}

/// Contiguous UTF-8 arena storing decoded symbol strings across calls without per-symbol `String`
/// or per-request `Vec<&str>` allocations.
#[derive(Default)]
pub(crate) struct SymbolArena {
    text: String,
    /// Monotonic byte offsets into `text`; length is `num_symbols + 1` while populated.
    offsets: Vec<usize>,
}

impl SymbolArena {
    pub(crate) fn prepare(&mut self) {
        self.text.clear();
        self.offsets.clear();
        self.offsets.push(0);
    }

    pub(crate) fn reset(&mut self, max_bytes: usize, max_symbols: usize) {
        self.text.clear();
        if self.text.capacity() > max_bytes {
            self.text.shrink_to(max_bytes);
        }
        self.offsets.clear();
        if self.offsets.capacity() > max_symbols + 1 {
            self.offsets.shrink_to(max_symbols + 1);
        }
    }

    #[inline]
    pub(crate) fn push(&mut self, sym: &str) {
        self.text.push_str(sym);
        self.offsets.push(self.text.len());
    }

    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.offsets.len().saturating_sub(1)
    }

    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    pub(crate) fn get(&self, idx: usize) -> &str {
        let start = self.offsets[idx];
        let end = self.offsets[idx + 1];
        &self.text[start..end]
    }

    #[cfg(test)]
    pub(crate) fn text_capacity(&self) -> usize {
        self.text.capacity()
    }

    #[cfg(test)]
    pub(crate) fn offsets_capacity(&self) -> usize {
        self.offsets.capacity()
    }
}

/// Scans top-level fields of `io.prometheus.write.v2.Request`, copying validated UTF-8 `symbols`
/// into a reusable [`SymbolArena`] and recording `(start, end)` byte spans for each `timeseries`.
///
/// Scanning top-level frames first handles arbitrary Protobuf field orderings (including `symbols`
/// emitted after `timeseries`) without allocating per-series structures.
pub(crate) fn scan_request(
    mut raw: &[u8],
    symbols: &mut SymbolArena,
    ts_spans: &mut Vec<(usize, usize)>,
) -> Result<(), IngestError> {
    let total_len = raw.len();
    while !raw.is_empty() {
        let (tag, wire_type) = decode_key(&mut raw)?;
        match tag {
            4 => {
                check_wire_type(WIRE_LEN, wire_type)?;
                let bytes = read_len_delimited(&mut raw)?;
                let sym = std::str::from_utf8(bytes)
                    .map_err(|e| proto_err(format!("invalid UTF-8 in symbols: {e}")))?;
                symbols.push(sym);
            }
            5 => {
                check_wire_type(WIRE_LEN, wire_type)?;
                let slice = read_len_delimited(&mut raw)?;
                let end = total_len - raw.len();
                let start = end - slice.len();
                ts_spans.push((start, end));
            }
            _ => skip_field(&mut raw, tag, wire_type, MAX_GROUP_DEPTH)?,
        }
    }
    Ok(())
}

/// Non-sample accounting and validation state produced while parsing one wire `TimeSeries`.
pub(crate) struct ParsedTimeSeries {
    pub(crate) histograms: u64,
    pub(crate) exemplars: u64,
    /// Present when at least one `Metadata` submessage appeared; holds `(help_ref, unit_ref)`.
    pub(crate) metadata: Option<(u32, u32)>,
    /// First semantic exemplar validation error encountered (checked after label validation).
    pub(crate) exemplar_err: Option<IngestError>,
}

/// Parses a single `io.prometheus.write.v2.TimeSeries` wire frame directly into reusable
/// `label_refs` and `samples` scratch buffers.
pub(crate) fn parse_timeseries(
    ts_idx: usize,
    mut buf: &[u8],
    sym_len: usize,
    label_refs: &mut Vec<u32>,
    samples: &mut Vec<Sample>,
) -> Result<ParsedTimeSeries, IngestError> {
    label_refs.clear();
    samples.clear();

    let mut histograms = 0u64;
    let mut exemplars = 0u64;
    let mut metadata: Option<(u32, u32)> = None;
    let mut exemplar_err: Option<IngestError> = None;

    while !buf.is_empty() {
        let (tag, wire_type) = decode_key(&mut buf)?;
        match tag {
            1 => match wire_type {
                WIRE_LEN => {
                    let mut packed = read_len_delimited(&mut buf)?;
                    while !packed.is_empty() {
                        label_refs.push(decode_varint(&mut packed)? as u32);
                    }
                }
                WIRE_VARINT => {
                    label_refs.push(decode_varint(&mut buf)? as u32);
                }
                other => return Err(proto_err(format!("invalid labels_refs wire type {other}"))),
            },
            2 => {
                check_wire_type(WIRE_LEN, wire_type)?;
                let sample_bytes = read_len_delimited(&mut buf)?;
                samples.push(parse_sample(sample_bytes)?);
            }
            3 => {
                check_wire_type(WIRE_LEN, wire_type)?;
                let hist_bytes = read_len_delimited(&mut buf)?;
                validate_histogram(hist_bytes)?;
                histograms += 1;
            }
            4 => {
                check_wire_type(WIRE_LEN, wire_type)?;
                let ex_bytes = read_len_delimited(&mut buf)?;
                let err = validate_exemplar(ts_idx, exemplars as usize, ex_bytes, sym_len)?;
                if exemplar_err.is_none() {
                    exemplar_err = err;
                }
                exemplars += 1;
            }
            5 => {
                check_wire_type(WIRE_LEN, wire_type)?;
                let meta_bytes = read_len_delimited(&mut buf)?;
                let (help_ref, unit_ref) = metadata.get_or_insert((0, 0));
                parse_metadata_into(meta_bytes, help_ref, unit_ref)?;
            }
            _ => skip_field(&mut buf, tag, wire_type, MAX_GROUP_DEPTH)?,
        }
    }

    Ok(ParsedTimeSeries {
        histograms,
        exemplars,
        metadata,
        exemplar_err,
    })
}

#[inline]
fn parse_sample(mut buf: &[u8]) -> Result<Sample, IngestError> {
    let mut value = 0.0f64;
    let mut timestamp = 0i64;
    while !buf.is_empty() {
        let (tag, wire_type) = decode_key(&mut buf)?;
        match tag {
            1 => {
                check_wire_type(WIRE_I64, wire_type)?;
                value = f64::from_bits(read_fixed64(&mut buf)?);
            }
            2 => {
                check_wire_type(WIRE_VARINT, wire_type)?;
                timestamp = decode_varint(&mut buf)? as i64;
            }
            3 => {
                check_wire_type(WIRE_VARINT, wire_type)?;
                let _start_timestamp = decode_varint(&mut buf)?;
            }
            _ => skip_field(&mut buf, tag, wire_type, MAX_GROUP_DEPTH)?,
        }
    }
    Ok(Sample::new(timestamp, value))
}

fn parse_metadata_into(
    mut buf: &[u8],
    help_ref: &mut u32,
    unit_ref: &mut u32,
) -> Result<(), IngestError> {
    while !buf.is_empty() {
        let (tag, wire_type) = decode_key(&mut buf)?;
        match tag {
            1 => {
                check_wire_type(WIRE_VARINT, wire_type)?;
                let _metric_type = decode_varint(&mut buf)?;
            }
            3 => {
                check_wire_type(WIRE_VARINT, wire_type)?;
                *help_ref = decode_varint(&mut buf)? as u32;
            }
            4 => {
                check_wire_type(WIRE_VARINT, wire_type)?;
                *unit_ref = decode_varint(&mut buf)? as u32;
            }
            _ => skip_field(&mut buf, tag, wire_type, MAX_GROUP_DEPTH)?,
        }
    }
    Ok(())
}

// PLACEHOLDER(#58): wire-validates exemplars without materializing them until Arrow exemplar
// encoding lands.
/// Validates wire encoding and symbol-table bounds for an `Exemplar` without allocating.
///
/// Returns `Err(ProtoDecode)` for malformed wire bytes, `Ok(Some(InvalidRequest))` for invalid
/// `labels_refs` length or out-of-bounds symbol indices, and `Ok(None)` when valid.
fn validate_exemplar(
    ts_idx: usize,
    ex_idx: usize,
    mut buf: &[u8],
    sym_len: usize,
) -> Result<Option<IngestError>, IngestError> {
    let mut ref_count = 0usize;
    let mut first_oob: Option<u32> = None;

    while !buf.is_empty() {
        let (tag, wire_type) = decode_key(&mut buf)?;
        match tag {
            1 => match wire_type {
                WIRE_LEN => {
                    let mut packed = read_len_delimited(&mut buf)?;
                    while !packed.is_empty() {
                        let sym = decode_varint(&mut packed)? as u32;
                        if (sym as usize) >= sym_len && first_oob.is_none() {
                            first_oob = Some(sym);
                        }
                        ref_count += 1;
                    }
                }
                WIRE_VARINT => {
                    let sym = decode_varint(&mut buf)? as u32;
                    if (sym as usize) >= sym_len && first_oob.is_none() {
                        first_oob = Some(sym);
                    }
                    ref_count += 1;
                }
                other => {
                    return Err(proto_err(format!(
                        "invalid exemplar labels_refs wire type {other}"
                    )));
                }
            },
            2 => {
                check_wire_type(WIRE_I64, wire_type)?;
                let _value = read_fixed64(&mut buf)?;
            }
            3 => {
                check_wire_type(WIRE_VARINT, wire_type)?;
                let _timestamp = decode_varint(&mut buf)?;
            }
            _ => skip_field(&mut buf, tag, wire_type, MAX_GROUP_DEPTH)?,
        }
    }

    if !ref_count.is_multiple_of(2) {
        return Ok(Some(IngestError::InvalidRequest(format!(
            "timeseries[{ts_idx}] exemplar[{ex_idx}] has odd labels_refs length {ref_count}"
        ))));
    }
    if let Some(bad_sym) = first_oob {
        return Ok(Some(IngestError::InvalidRequest(format!(
            "timeseries[{ts_idx}] exemplar[{ex_idx}] symbol ref {bad_sym} out of bounds (symbols len {sym_len})"
        ))));
    }
    Ok(None)
}

// PLACEHOLDER(#58): wire-validates native histograms without materializing them until Arrow
// histogram encoding lands.
/// Validates wire structure of a native `Histogram` submessage while histograms are skipped in MVP.
fn validate_histogram(mut buf: &[u8]) -> Result<(), IngestError> {
    while !buf.is_empty() {
        let (tag, wire_type) = decode_key(&mut buf)?;
        match tag {
            1 | 4 | 6 | 14 | 15 | 17 => {
                check_wire_type(WIRE_VARINT, wire_type)?;
                decode_varint(&mut buf)?;
            }
            2 | 3 | 5 | 7 => {
                check_wire_type(WIRE_I64, wire_type)?;
                read_fixed64(&mut buf)?;
            }
            8 | 11 => {
                check_wire_type(WIRE_LEN, wire_type)?;
                let span_bytes = read_len_delimited(&mut buf)?;
                validate_bucket_span(span_bytes)?;
            }
            9 | 12 => match wire_type {
                WIRE_LEN => {
                    let mut packed = read_len_delimited(&mut buf)?;
                    while !packed.is_empty() {
                        decode_varint(&mut packed)?;
                    }
                }
                WIRE_VARINT => {
                    decode_varint(&mut buf)?;
                }
                other => {
                    return Err(proto_err(format!(
                        "invalid histogram deltas wire type {other}"
                    )));
                }
            },
            10 | 13 | 16 => match wire_type {
                WIRE_LEN => {
                    let packed = read_len_delimited(&mut buf)?;
                    if !packed.len().is_multiple_of(8) {
                        return Err(proto_err("truncated packed double field in histogram"));
                    }
                }
                WIRE_I64 => {
                    read_fixed64(&mut buf)?;
                }
                other => {
                    return Err(proto_err(format!(
                        "invalid histogram double field wire type {other}"
                    )));
                }
            },
            _ => skip_field(&mut buf, tag, wire_type, MAX_GROUP_DEPTH)?,
        }
    }
    Ok(())
}

fn validate_bucket_span(mut buf: &[u8]) -> Result<(), IngestError> {
    while !buf.is_empty() {
        let (tag, wire_type) = decode_key(&mut buf)?;
        match tag {
            1 | 2 => {
                check_wire_type(WIRE_VARINT, wire_type)?;
                decode_varint(&mut buf)?;
            }
            _ => skip_field(&mut buf, tag, wire_type, MAX_GROUP_DEPTH)?,
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn push_varint(buf: &mut Vec<u8>, mut val: u64) {
        while val >= 0x80 {
            buf.push((val as u8 & 0x7f) | 0x80);
            val >>= 7;
        }
        buf.push(val as u8);
    }

    fn push_key(buf: &mut Vec<u8>, tag: u32, wire_type: u8) {
        push_varint(buf, (u64::from(tag) << 3) | u64::from(wire_type));
    }

    fn push_len(buf: &mut Vec<u8>, tag: u32, data: &[u8]) {
        push_key(buf, tag, WIRE_LEN);
        push_varint(buf, data.len() as u64);
        buf.extend_from_slice(data);
    }

    fn push_f64(buf: &mut Vec<u8>, tag: u32, val: f64) {
        push_key(buf, tag, WIRE_I64);
        buf.extend_from_slice(&val.to_le_bytes());
    }

    #[test]
    fn validates_populated_integer_and_float_histograms_and_rejects_malformed() {
        // BucketSpan with offset (tag 1), length (tag 2), and an unknown varint field (tag 9).
        let mut span = Vec::new();
        push_key(&mut span, 1, WIRE_VARINT);
        push_varint(&mut span, 4);
        push_key(&mut span, 2, WIRE_VARINT);
        push_varint(&mut span, 2);
        push_key(&mut span, 9, WIRE_VARINT);
        push_varint(&mut span, 1);

        // Populated integer native histogram (packed & unpacked deltas, spans, scalar fields, unknown).
        let mut int_hist = Vec::new();
        push_key(&mut int_hist, 1, WIRE_VARINT);
        push_varint(&mut int_hist, 42); // count_int
        push_f64(&mut int_hist, 3, 12.5); // sum
        push_key(&mut int_hist, 4, WIRE_VARINT);
        push_varint(&mut int_hist, 2); // schema
        push_f64(&mut int_hist, 5, 0.001); // zero_threshold
        push_key(&mut int_hist, 6, WIRE_VARINT);
        push_varint(&mut int_hist, 5); // zero_count_int
        push_len(&mut int_hist, 8, &span); // negative_spans
        push_len(&mut int_hist, 9, &[0x02, 0x04]); // packed negative_deltas
        push_key(&mut int_hist, 9, WIRE_VARINT);
        push_varint(&mut int_hist, 1); // unpacked negative_deltas
        push_len(&mut int_hist, 11, &span); // positive_spans
        push_len(&mut int_hist, 12, &[0x06, 0x08]); // packed positive_deltas
        push_key(&mut int_hist, 12, WIRE_VARINT);
        push_varint(&mut int_hist, 3); // unpacked positive_deltas
        push_key(&mut int_hist, 14, WIRE_VARINT);
        push_varint(&mut int_hist, 1); // reset_hint
        push_key(&mut int_hist, 15, WIRE_VARINT);
        push_varint(&mut int_hist, 1_700_000_000_000); // timestamp
        push_key(&mut int_hist, 17, WIRE_VARINT);
        push_varint(&mut int_hist, 1_699_999_000_000); // start_timestamp
        push_key(&mut int_hist, 99, WIRE_VARINT);
        push_varint(&mut int_hist, 7); // unknown field
        validate_histogram(&int_hist).unwrap();

        // Populated float / custom-bucket native histogram (packed & unpacked double fields).
        let mut float_hist = Vec::new();
        push_f64(&mut float_hist, 2, 10.5); // count_float
        push_f64(&mut float_hist, 7, 1.5); // zero_count_float
        let mut packed_f64 = Vec::new();
        packed_f64.extend_from_slice(&1.0f64.to_le_bytes());
        packed_f64.extend_from_slice(&2.0f64.to_le_bytes());
        push_len(&mut float_hist, 10, &packed_f64); // packed negative_counts
        push_f64(&mut float_hist, 10, 3.0); // unpacked negative_counts
        push_len(&mut float_hist, 13, &packed_f64); // packed positive_counts
        push_f64(&mut float_hist, 13, 4.0); // unpacked positive_counts
        push_len(&mut float_hist, 16, &packed_f64); // packed custom_values
        push_f64(&mut float_hist, 16, 0.5); // unpacked custom_values
        validate_histogram(&float_hist).unwrap();

        // Malformed histogram and BucketSpan payloads must return ProtoDecode.
        let mut bad_span_wt = Vec::new();
        push_key(&mut bad_span_wt, 8, WIRE_VARINT);
        push_varint(&mut bad_span_wt, 1);

        let mut bad_delta_wt = Vec::new();
        push_f64(&mut bad_delta_wt, 9, 1.0);

        let mut bad_count_wt = Vec::new();
        push_key(&mut bad_count_wt, 10, WIRE_VARINT);
        push_varint(&mut bad_count_wt, 1);

        let mut bad_packed_custom = Vec::new();
        push_len(&mut bad_packed_custom, 16, &[1, 2, 3, 4, 5]); // not % 8

        let mut bad_inner_span_wt = Vec::new();
        let mut bad_span = Vec::new();
        push_f64(&mut bad_span, 1, 1.0); // offset expects varint
        push_len(&mut bad_inner_span_wt, 11, &bad_span);

        let mut bad_inner_span_trunc = Vec::new();
        push_len(&mut bad_inner_span_trunc, 8, &[0x10, 0x80]); // truncated length varint

        for bad in [
            bad_span_wt,
            bad_delta_wt,
            bad_count_wt,
            bad_packed_custom,
            bad_inner_span_wt,
            bad_inner_span_trunc,
        ] {
            let err = validate_histogram(&bad).unwrap_err();
            assert!(
                matches!(err, IngestError::ProtoDecode(_)),
                "expected ProtoDecode for {bad:02x?}, got {err:?}"
            );
        }
    }

    #[test]
    fn covers_varint_key_skip_field_group_depth_and_metadata_wire_guardrails() {
        // Varint boundaries: EOF, 1-byte, 2-byte, 3-byte truncation, 10-byte u64::MAX / i64::MIN,
        // and 10th-byte overflow (0x02).
        let mut empty: &[u8] = &[];
        assert!(matches!(
            decode_varint(&mut empty),
            Err(IngestError::ProtoDecode(_))
        ));

        let mut trunc3: &[u8] = &[0x80, 0x80, 0x80];
        assert!(matches!(
            decode_varint(&mut trunc3),
            Err(IngestError::ProtoDecode(_))
        ));

        let mut overflow10: &[u8] = &[0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x02];
        assert!(matches!(
            decode_varint(&mut overflow10),
            Err(IngestError::ProtoDecode(_))
        ));

        // 10-byte negative int64 timestamps (-1 and i64::MIN) decode cleanly through parse_sample.
        for neg_ts in [-1i64, i64::MIN] {
            let mut sb = Vec::new();
            push_key(&mut sb, 2, WIRE_VARINT);
            push_varint(&mut sb, neg_ts as u64);
            let s = parse_sample(&sb).unwrap();
            assert_eq!(s.timestamp_ms, neg_ts);
        }

        // Key > u32::MAX must fail with ProtoDecode.
        let mut big_key = Vec::new();
        push_varint(
            &mut big_key,
            (u64::from(u32::MAX) + 1) | u64::from(WIRE_VARINT),
        );
        let mut big_key_slice = big_key.as_slice();
        assert!(matches!(
            decode_key(&mut big_key_slice),
            Err(IngestError::ProtoDecode(_))
        ));

        // Unknown fields on Request, TimeSeries, and Metadata across all wire types (varint,
        // fixed64, len-delimited, fixed32, and 2-level nested groups).
        let mut unknown_all = Vec::new();
        push_key(&mut unknown_all, 10, WIRE_VARINT);
        push_varint(&mut unknown_all, 12345);
        push_f64(&mut unknown_all, 11, 9.5);
        push_len(&mut unknown_all, 12, b"opaque");
        push_key(&mut unknown_all, 13, WIRE_I32);
        unknown_all.extend_from_slice(&[1, 2, 3, 4]);
        // Outer group tag 14 containing inner group tag 15 containing a varint.
        push_key(&mut unknown_all, 14, WIRE_SGROUP);
        push_key(&mut unknown_all, 15, WIRE_SGROUP);
        push_key(&mut unknown_all, 1, WIRE_VARINT);
        push_varint(&mut unknown_all, 7);
        push_key(&mut unknown_all, 15, WIRE_EGROUP);
        push_key(&mut unknown_all, 14, WIRE_EGROUP);

        let mut arena = SymbolArena::default();
        arena.prepare();
        let mut spans = Vec::new();
        scan_request(&unknown_all, &mut arena, &mut spans).unwrap();
        assert!(arena.is_empty());
        assert!(spans.is_empty());

        let (mut help_ref, mut unit_ref) = (0u32, 0u32);
        parse_metadata_into(&unknown_all, &mut help_ref, &mut unit_ref).unwrap();
        assert_eq!((help_ref, unit_ref), (0, 0));

        // Truncated 32-bit unknown field -> ProtoDecode.
        let mut trunc_i32 = Vec::new();
        push_key(&mut trunc_i32, 13, WIRE_I32);
        trunc_i32.extend_from_slice(&[1, 2, 3]);
        assert!(matches!(
            scan_request(&trunc_i32, &mut arena, &mut spans),
            Err(IngestError::ProtoDecode(_))
        ));

        // Mismatched EndGroup tag -> ProtoDecode.
        let mut mismatch_group = Vec::new();
        push_key(&mut mismatch_group, 14, WIRE_SGROUP);
        push_key(&mut mismatch_group, 15, WIRE_EGROUP);
        assert!(matches!(
            scan_request(&mismatch_group, &mut arena, &mut spans),
            Err(IngestError::ProtoDecode(_))
        ));

        // Exceeding MAX_GROUP_DEPTH nested groups -> ProtoDecode.
        let mut deep_groups = Vec::new();
        for _ in 0..=MAX_GROUP_DEPTH {
            push_key(&mut deep_groups, 14, WIRE_SGROUP);
        }
        for _ in 0..=MAX_GROUP_DEPTH {
            push_key(&mut deep_groups, 14, WIRE_EGROUP);
        }
        assert!(matches!(
            scan_request(&deep_groups, &mut arena, &mut spans),
            Err(IngestError::ProtoDecode(_))
        ));

        // Invalid wire type (fixed64) on TimeSeries.labels_refs -> ProtoDecode.
        let mut bad_labels_wt = Vec::new();
        push_f64(&mut bad_labels_wt, 1, 1.0);
        let mut label_refs = Vec::new();
        let mut samples = Vec::new();
        assert!(matches!(
            parse_timeseries(0, &bad_labels_wt, 4, &mut label_refs, &mut samples),
            Err(IngestError::ProtoDecode(_))
        ));
    }
}
