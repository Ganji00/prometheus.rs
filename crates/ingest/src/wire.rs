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

//! Zero-copy Protobuf 3 wire parser for Prometheus Remote Write 2.0 (`io.prometheus.write.v2`).
//!
//! Decodes wire bytes matching the vendored `proto/io/prometheus/write/v2/types.proto` schema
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
