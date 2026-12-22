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

//! HTTP framing validation and bounded decompression for Remote Write `2.0-rc.7` payloads
//! (`snappy` raw block and `zstd` without dictionaries; optional `gzip` is rejected with 415).

use ruzstd::decoding::{BlockDecodingStrategy, FrameDecoder};

use crate::error::IngestError;

/// Canonical `Content-Type` header value for Prometheus Remote Write 2.0 requests.
pub const RW2_CONTENT_TYPE: &str = "application/x-protobuf;proto=io.prometheus.write.v2.Request";
/// `Accept` header value advertised on 415 responses for unsupported `Content-Type`, matching
/// Go `client_golang/exp/api/remote`.
pub const RW2_ACCEPT: &str = "application/x-protobuf;proto=io.prometheus.write.v2.Request, application/x-protobuf;proto=io.prometheus.write.v2.Request;mode=none, application/x-protobuf;proto=io.prometheus.write.v2.Request;mode=stateless, application/x-protobuf;proto=io.prometheus.write.v2.Request;mode=stateless-st";
/// `Accept-Encoding` header value advertised on 415 responses for unsupported `Content-Encoding`
/// (unsupported `Content-Type` 415 responses advertise [`RW2_ACCEPT`] instead per RW 2.0).
pub const RW2_ACCEPT_ENCODING: &str = "snappy, zstd";
/// Default upper bound for compressed and decompressed Remote Write 2.0 request bodies (32 MiB),
/// matching Go Prometheus `maxDecodedSize`.
pub const DEFAULT_MAX_BODY_BYTES: usize = 32 * 1024 * 1024;
/// Default upper bound for zstd decoder window allocations (8 MiB), matching Go Prometheus
/// `zstdMaxWindowSize` per RFC 8878 / RFC 9659.
pub const DEFAULT_MAX_ZSTD_WINDOW_BYTES: u64 = 8 * 1024 * 1024;
/// Strict upper bound on raw Snappy block expansion (`Copy-2` emits at most 64 bytes per 3 input
/// bytes, so no valid Snappy stream can exceed 22x its compressed length).
const MAX_SNAPPY_EXPANSION_RATIO: usize = 22;
/// Maximum decompressed scratch buffer capacity kept warm across calls (1 MiB).
const MAX_RETAINED_BUF_BYTES: usize = 1024 * 1024;

/// Supported compression codings for Remote Write 2.0 request bodies.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Compression {
    /// Raw Snappy block compression (`Content-Encoding: snappy`).
    Snappy,
    /// Zstandard frame compression without dictionaries (`Content-Encoding: zstd`).
    Zstd,
}

fn trim_ows(s: &str) -> &str {
    s.trim_matches(|c| c == ' ' || c == '\t')
}

/// Validates a Remote Write 2.0 `Content-Type` header.
///
/// Mirrors Go `client_golang/exp/api/remote.ParseContentType`: accepts `application/x-protobuf`
/// (ASCII case-insensitive) with a single `proto=io.prometheus.write.v2.Request` parameter and an
/// optional `mode` parameter (`none`, `stateless`, or `stateless-st`), trimming HTTP OWS
/// (`' '` / `'\t'`) and allowing a trailing semicolon while rejecting unknown, duplicate, or
/// malformed parameters with 415.
pub fn parse_rw2_content_type(header: &str) -> Result<(), IngestError> {
    let mut parts = header.split(';').peekable();
    let media_type = trim_ows(parts.next().unwrap_or(""));
    if !media_type.eq_ignore_ascii_case("application/x-protobuf") {
        return Err(IngestError::UnsupportedContentType(header.to_owned()));
    }

    let mut proto_param: Option<&str> = None;
    let mut mode_param: Option<&str> = None;
    while let Some(raw_param) = parts.next() {
        let param = trim_ows(raw_param);
        // Match Go `mime.ParseMediaType` / RFC 9110 §5.6.6: accept a single trailing `;` with OWS,
        // but reject empty parameters before another segment (such as `;;`).
        if param.is_empty() && parts.peek().is_none() {
            break;
        }
        let Some((raw_key, raw_val)) = param.split_once('=') else {
            return Err(IngestError::UnsupportedContentType(header.to_owned()));
        };
        let key = trim_ows(raw_key);
        let val = unquote_media_param(trim_ows(raw_val))
            .ok_or_else(|| IngestError::UnsupportedContentType(header.to_owned()))?;
        if key.eq_ignore_ascii_case("proto") {
            if proto_param.is_some() {
                return Err(IngestError::UnsupportedContentType(header.to_owned()));
            }
            proto_param = Some(val);
        } else if key.eq_ignore_ascii_case("mode") {
            if mode_param.is_some() || !matches!(val, "none" | "stateless" | "stateless-st") {
                return Err(IngestError::UnsupportedContentType(header.to_owned()));
            }
            mode_param = Some(val);
        } else {
            return Err(IngestError::UnsupportedContentType(header.to_owned()));
        }
    }

    match proto_param {
        Some("io.prometheus.write.v2.Request") => Ok(()),
        _ => Err(IngestError::UnsupportedContentType(header.to_owned())),
    }
}

fn unquote_media_param(val: &str) -> Option<&str> {
    if val.is_empty() {
        return None;
    }
    if val.starts_with('"') || val.ends_with('"') {
        let inner = val.strip_prefix('"')?.strip_suffix('"')?;
        if inner.is_empty() || inner.contains('"') {
            return None;
        }
        return Some(inner);
    }
    Some(val)
}

/// Parses HTTP `Content-Encoding` header values into a single [`Compression`] token.
///
/// Mirrors Prometheus Go `storage/remote/write_handler.go`: defaults to [`Compression::Snappy`]
/// when the header is absent or a single empty string, rejects multiple or non-ASCII tokens, and
/// matches `snappy` or `zstd` case-insensitively.
pub fn parse_content_encoding<'a, I>(values: I) -> Result<Compression, IngestError>
where
    I: IntoIterator<Item = &'a str>,
{
    let mut iter = values.into_iter();
    let Some(first_header) = iter.next() else {
        return Ok(Compression::Snappy);
    };
    let second_header = iter.next();
    if second_header.is_none() && first_header.is_empty() {
        return Ok(Compression::Snappy);
    }

    let mut token: Option<&str> = None;
    for header in std::iter::once(first_header)
        .chain(second_header)
        .chain(iter)
    {
        for part in header.split(',') {
            let enc = trim_ows(part);
            if enc.is_empty() {
                continue;
            }
            if let Some(prev) = token {
                return Err(IngestError::UnsupportedContentEncoding(format!(
                    "{prev}, {enc}"
                )));
            }
            token = Some(enc);
        }
    }

    let Some(enc) = token else {
        return Err(IngestError::UnsupportedContentEncoding("empty".to_owned()));
    };
    if !enc.is_ascii() {
        return Err(IngestError::UnsupportedContentEncoding(enc.to_owned()));
    }

    if enc.eq_ignore_ascii_case("snappy") {
        Ok(Compression::Snappy)
    } else if enc.eq_ignore_ascii_case("zstd") {
        Ok(Compression::Zstd)
    } else {
        Err(IngestError::UnsupportedContentEncoding(enc.to_owned()))
    }
}

/// Parsed Zstandard frame header fields (RFC 8878 §3.1.1.1) used to enforce limits before
/// `ruzstd::FrameDecoder::init()` allocates or reserves a RingBuffer.
#[derive(Clone, Copy, Debug)]
enum ZstdFrameStart {
    Skippable {
        total_len: usize,
    },
    Data {
        window_size: u64,
        fcs: Option<u64>,
        dict_id: u32,
        reserved_bit: bool,
    },
}

const ZSTD_MAGIC: u32 = 0xFD2F_B528;
const ZSTD_SKIPPABLE_MAGIC_MASK: u32 = 0xFFFF_FFF0;
const ZSTD_SKIPPABLE_MAGIC_BASE: u32 = 0x184D_2A50;

fn peek_zstd_frame_header(input: &[u8]) -> Result<ZstdFrameStart, IngestError> {
    let Some((magic_bytes, rest)) = input.split_first_chunk::<4>() else {
        return Err(IngestError::Decompress(
            "zstd header: truncated frame magic".to_owned(),
        ));
    };
    let magic = u32::from_le_bytes(*magic_bytes);
    if (magic & ZSTD_SKIPPABLE_MAGIC_MASK) == ZSTD_SKIPPABLE_MAGIC_BASE {
        let Some((len_bytes, payload)) = rest.split_first_chunk::<4>() else {
            return Err(IngestError::Decompress(
                "truncated zstd skippable frame".to_owned(),
            ));
        };
        let skip = usize::try_from(u32::from_le_bytes(*len_bytes))
            .map_err(|_| IngestError::Decompress("truncated zstd skippable frame".to_owned()))?;
        if payload.len() < skip {
            return Err(IngestError::Decompress(
                "truncated zstd skippable frame".to_owned(),
            ));
        }
        return Ok(ZstdFrameStart::Skippable {
            total_len: 8 + skip,
        });
    }
    if magic != ZSTD_MAGIC {
        return Err(IngestError::Decompress(format!(
            "zstd header: invalid magic 0x{magic:08x}"
        )));
    }

    let Some((&fhd, mut tail)) = rest.split_first() else {
        return Err(IngestError::Decompress(
            "zstd header: missing frame header descriptor".to_owned(),
        ));
    };
    let fcs_flag = fhd >> 6;
    let single_segment = (fhd & 0x20) != 0;
    let reserved_bit = (fhd & 0x08) != 0;
    let dict_id_flag = fhd & 0x03;

    let mut window_size = if single_segment {
        0u64
    } else {
        let Some((&wd, next)) = tail.split_first() else {
            return Err(IngestError::Decompress(
                "zstd header: missing window descriptor".to_owned(),
            ));
        };
        tail = next;
        let window_log = 10 + u32::from(wd >> 3);
        let window_base = 1u64 << window_log;
        window_base + (window_base / 8) * u64::from(wd & 0x07)
    };

    let dict_id = match dict_id_flag {
        0 => 0u32,
        1 => {
            let Some((&b, next)) = tail.split_first() else {
                return Err(IngestError::Decompress(
                    "zstd header: truncated dictionary id".to_owned(),
                ));
            };
            tail = next;
            u32::from(b)
        }
        2 => {
            let Some((chunk, next)) = tail.split_first_chunk::<2>() else {
                return Err(IngestError::Decompress(
                    "zstd header: truncated dictionary id".to_owned(),
                ));
            };
            tail = next;
            u32::from(u16::from_le_bytes(*chunk))
        }
        _ => {
            let Some((chunk, next)) = tail.split_first_chunk::<4>() else {
                return Err(IngestError::Decompress(
                    "zstd header: truncated dictionary id".to_owned(),
                ));
            };
            tail = next;
            u32::from_le_bytes(*chunk)
        }
    };

    let fcs = match (fcs_flag, single_segment) {
        (0, false) => None,
        (0, true) => {
            let Some((&b, _)) = tail.split_first() else {
                return Err(IngestError::Decompress(
                    "zstd header: truncated frame content size".to_owned(),
                ));
            };
            Some(u64::from(b))
        }
        (1, _) => {
            let Some((chunk, _)) = tail.split_first_chunk::<2>() else {
                return Err(IngestError::Decompress(
                    "zstd header: truncated frame content size".to_owned(),
                ));
            };
            Some(u64::from(u16::from_le_bytes(*chunk)) + 256)
        }
        (2, _) => {
            let Some((chunk, _)) = tail.split_first_chunk::<4>() else {
                return Err(IngestError::Decompress(
                    "zstd header: truncated frame content size".to_owned(),
                ));
            };
            Some(u64::from(u32::from_le_bytes(*chunk)))
        }
        _ => {
            let Some((chunk, _)) = tail.split_first_chunk::<8>() else {
                return Err(IngestError::Decompress(
                    "zstd header: truncated frame content size".to_owned(),
                ));
            };
            Some(u64::from_le_bytes(*chunk))
        }
    };

    if single_segment {
        window_size = fcs.unwrap_or(0);
    }

    Ok(ZstdFrameStart::Data {
        window_size,
        fcs,
        dict_id,
        reserved_bit,
    })
}

/// Reusable bounded decompressor for Snappy and Zstandard Remote Write payloads.
///
/// Retains the output scratch buffer and `ruzstd` frame state across calls so steady-state
/// request decoding avoids repeated large buffer allocations.
pub(crate) struct Decompressor {
    snap: snap::raw::Decoder,
    zstd: FrameDecoder,
    /// Tracks whether the active `FrameDecoder` decoded a frame with a window larger than
    /// `MAX_RETAINED_BUF_BYTES` so `trim_buffers` releases its RingBuffer even on small outputs.
    zstd_oversized: bool,
    buf: Vec<u8>,
}

impl Default for Decompressor {
    fn default() -> Self {
        Self::new()
    }
}

impl Decompressor {
    /// Creates a new decompressor with empty reusable buffers.
    pub(crate) fn new() -> Self {
        Self {
            snap: snap::raw::Decoder::new(),
            zstd: FrameDecoder::new(),
            zstd_oversized: false,
            buf: Vec::new(),
        }
    }

    /// Clears the output scratch buffer and trims oversized capacities after spikes or errors.
    pub(crate) fn trim_buffers(&mut self) {
        let oversized = self.buf.capacity() > MAX_RETAINED_BUF_BYTES;
        self.buf.clear();
        if oversized {
            self.buf.shrink_to(MAX_RETAINED_BUF_BYTES);
        }
        if oversized || self.zstd_oversized {
            // Release any multi-MiB RingBuffer retained by ruzstd after an oversized frame.
            self.zstd = FrameDecoder::new();
            self.zstd_oversized = false;
        }
    }

    /// Decompresses `compressed` into the internal reusable buffer, enforcing compressed,
    /// decompressed, and zstd window size limits before allocating.
    pub(crate) fn decompress(
        &mut self,
        encoding: Compression,
        compressed: &[u8],
        max_compressed_bytes: usize,
        max_decoded_bytes: usize,
        max_zstd_window_bytes: u64,
    ) -> Result<&[u8], IngestError> {
        let res = self.decompress_inner(
            encoding,
            compressed,
            max_compressed_bytes,
            max_decoded_bytes,
            max_zstd_window_bytes,
        );
        if res.is_err() {
            if encoding == Compression::Zstd {
                self.zstd_oversized = true;
            }
            self.trim_buffers();
        }
        res.map(|()| self.buf.as_slice())
    }

    fn decompress_inner(
        &mut self,
        encoding: Compression,
        compressed: &[u8],
        max_compressed_bytes: usize,
        max_decoded_bytes: usize,
        max_zstd_window_bytes: u64,
    ) -> Result<(), IngestError> {
        if compressed.len() > max_compressed_bytes {
            return Err(IngestError::PayloadTooLarge {
                limit: max_compressed_bytes,
            });
        }

        self.buf.clear();
        match encoding {
            Compression::Snappy => {
                if compressed.is_empty() {
                    return Err(IngestError::Decompress("empty snappy payload".to_owned()));
                }
                let decoded_len = snap::raw::decompress_len(compressed)
                    .map_err(|e| IngestError::Decompress(format!("invalid snappy header: {e}")))?;
                // Reject impossible expansion ratios before allocating so a tiny forged varint
                // header cannot force a multi-MiB resize and zero-fill.
                if decoded_len > compressed.len().saturating_mul(MAX_SNAPPY_EXPANSION_RATIO) {
                    return Err(IngestError::Decompress(format!(
                        "snappy header declares {decoded_len} bytes from {} compressed bytes",
                        compressed.len()
                    )));
                }
                if decoded_len > max_decoded_bytes {
                    return Err(IngestError::PayloadTooLarge {
                        limit: max_decoded_bytes,
                    });
                }
                self.buf.resize(decoded_len, 0);
                let actual = self
                    .snap
                    .decompress(compressed, &mut self.buf)
                    .map_err(|e| IngestError::Decompress(format!("snappy decode: {e}")))?;
                self.buf.truncate(actual);
            }
            Compression::Zstd => {
                if compressed.is_empty() {
                    return Err(IngestError::Decompress("empty zstd payload".to_owned()));
                }
                self.zstd.set_max_window_size(max_zstd_window_bytes);
                let mut cursor = compressed;
                // Support both single-frame and concatenated multi-frame zstd streams.
                while !cursor.is_empty() {
                    let (frame_window_size, declared_fcs) = match peek_zstd_frame_header(cursor)? {
                        ZstdFrameStart::Skippable { total_len } => {
                            // Per RFC 8878 §3.1.2, decoders must skip skippable frames.
                            cursor = &cursor[total_len..];
                            continue;
                        }
                        ZstdFrameStart::Data {
                            window_size,
                            fcs,
                            dict_id,
                            reserved_bit,
                        } => {
                            if reserved_bit {
                                return Err(IngestError::Decompress(
                                    "zstd header: reserved bit set".to_owned(),
                                ));
                            }
                            if dict_id != 0 {
                                return Err(IngestError::Decompress(format!(
                                    "zstd header: unsupported dictionary id {dict_id}"
                                )));
                            }
                            if window_size > max_zstd_window_bytes {
                                return Err(IngestError::Decompress(format!(
                                    "zstd header: window size {window_size} exceeds limit {max_zstd_window_bytes}"
                                )));
                            }
                            (window_size, fcs)
                        }
                    };

                    let remaining_bytes = max_decoded_bytes.saturating_sub(self.buf.len());
                    // Reject frames whose declared Frame_Content_Size exceeds the remaining
                    // budget before initializing ruzstd or allocating a window RingBuffer.
                    if let Some(declared_size) = declared_fcs
                        && declared_size > remaining_bytes as u64
                    {
                        return Err(IngestError::PayloadTooLarge {
                            limit: max_decoded_bytes,
                        });
                    }

                    // ruzstd's FrameDecoderState::reset eagerly reserves the full window_size on
                    // reused decoders, whereas FrameDecoder::new grows lazily on actual bytes.
                    // Reset before init for windows above MAX_RETAINED_BUF_BYTES to avoid 8 MiB
                    // amplification on small payloads and ensure trim_buffers drops it afterwards.
                    if frame_window_size > MAX_RETAINED_BUF_BYTES as u64 {
                        self.zstd = FrameDecoder::new();
                        self.zstd.set_max_window_size(max_zstd_window_bytes);
                        self.zstd_oversized = true;
                    }
                    self.zstd
                        .init(&mut cursor)
                        .map_err(|e| IngestError::Decompress(format!("zstd header: {e}")))?;

                    if let Some(declared_size) = declared_fcs
                        && declared_size > 0
                    {
                        // Cap speculative reserve so a tiny forged FCS cannot preallocate 32 MiB
                        // before block decoding detects truncation.
                        let reserve = (declared_size as usize)
                            .min(cursor.len().saturating_mul(16))
                            .min(remaining_bytes);
                        self.buf.reserve(reserve);
                    }

                    // Decode block by block and drain directly via `collect_to_writer` to avoid
                    // `Read::read_to_end` zero-filling spare capacity while still bounding memory.
                    let frame_start = self.buf.len();
                    let window_usize = usize::try_from(frame_window_size).unwrap_or(usize::MAX);
                    let mut known_decoded_in_frame = 0usize;
                    loop {
                        let avail = self.zstd.can_collect();
                        if avail > 0 {
                            let finished = self.zstd.is_finished();
                            // While decoding, `can_collect()` withholds `window_size` bytes still
                            // buffered in `ruzstd`, so include them in the decoded-byte check.
                            let total_decoded = if finished {
                                self.buf.len().saturating_add(avail)
                            } else {
                                self.buf
                                    .len()
                                    .saturating_add(avail)
                                    .saturating_add(window_usize)
                            };
                            if total_decoded > max_decoded_bytes {
                                return Err(IngestError::PayloadTooLarge {
                                    limit: max_decoded_bytes,
                                });
                            }
                            self.zstd.collect_to_writer(&mut self.buf).map_err(|e| {
                                IngestError::Decompress(format!("zstd decode: {e}"))
                            })?;
                            known_decoded_in_frame =
                                known_decoded_in_frame.max(self.buf.len() - frame_start);
                        }
                        if self.zstd.is_finished() {
                            break;
                        }
                        // Peek the 3-byte Zstd block header (RFC 8878 §3.1.1.2) so Raw/RLE blocks
                        // cannot expand past `max_decoded_bytes` while hidden inside a larger window.
                        if let Some((hdr, _)) = cursor.split_first_chunk::<3>() {
                            let bh = u32::from_le_bytes([hdr[0], hdr[1], hdr[2], 0]);
                            let block_type = (bh >> 1) & 0x03;
                            if block_type == 0 || block_type == 1 {
                                let block_size = (bh >> 3) as usize;
                                known_decoded_in_frame =
                                    known_decoded_in_frame.saturating_add(block_size);
                                if frame_start.saturating_add(known_decoded_in_frame)
                                    > max_decoded_bytes
                                {
                                    return Err(IngestError::PayloadTooLarge {
                                        limit: max_decoded_bytes,
                                    });
                                }
                            }
                        }
                        self.zstd
                            .decode_blocks(&mut cursor, BlockDecodingStrategy::UptoBlocks(1))
                            .map_err(|e| IngestError::Decompress(format!("zstd decode: {e}")))?;
                    }

                    // Per RFC 8878 §3.1.1.1.4, reject frames whose actual decoded byte count
                    // disagrees with a declared Frame_Content_Size (ruzstd does not verify this).
                    if let Some(expected_fcs) = declared_fcs {
                        let actual = (self.buf.len() - frame_start) as u64;
                        if actual != expected_fcs {
                            return Err(IngestError::Decompress(format!(
                                "zstd frame content size mismatch: decoded {actual} bytes, header declared {expected_fcs}"
                            )));
                        }
                    }

                    // ruzstd records and hashes the optional 4-byte content checksum but never
                    // compares them, so verify integrity explicitly after draining the frame.
                    if let Some(expected) = self.zstd.get_checksum_from_data()
                        && self.zstd.get_calculated_checksum() != Some(expected)
                    {
                        return Err(IngestError::Decompress(
                            "zstd content checksum mismatch".to_owned(),
                        ));
                    }
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn content_type_validation() {
        for valid in [
            RW2_CONTENT_TYPE,
            "APPLICATION/X-PROTOBUF; proto=\"io.prometheus.write.v2.Request\"",
            "application/x-protobuf; PROTO = io.prometheus.write.v2.Request; mode=none",
            "application/x-protobuf;proto=io.prometheus.write.v2.Request;mode=stateless",
            "application/x-protobuf;mode=\"stateless-st\";proto=io.prometheus.write.v2.Request",
            "application/x-protobuf;proto=io.prometheus.write.v2.Request;",
            "application/x-protobuf;\tproto=io.prometheus.write.v2.Request; \t",
        ] {
            assert!(
                parse_rw2_content_type(valid).is_ok(),
                "expected ok: {valid}"
            );
        }
        let accept_types: Vec<&str> = RW2_ACCEPT.split(',').map(str::trim).collect();
        assert_eq!(accept_types.len(), 4);
        for media_type in accept_types {
            assert!(
                parse_rw2_content_type(media_type).is_ok(),
                "RW2_ACCEPT entry must be accepted: {media_type}"
            );
        }

        for invalid in [
            "",
            "application/json",
            "application/x-protobuf",
            "application/x-protobuf;proto=prometheus.WriteRequest",
            "application/x-protobuf;proto=io.prometheus.write.v2.Request;foo=bar",
            "application/x-protobuf;proto=io.prometheus.write.v2.Request;mode=unknown",
            "application/x-protobuf;proto=io.prometheus.write.v2.Request;mode=",
            "application/x-protobuf;proto=prometheus.WriteRequest;proto=io.prometheus.write.v2.Request",
            "application/x-protobuf;proto=io.prometheus.write.v2.Request;mode=none;mode=stateless",
            "application/x-protobuf;;proto=io.prometheus.write.v2.Request",
            "application/x-protobuf;proto=io.prometheus.write.v2.Request;;",
            "application/x-protobuf\u{00a0};proto=io.prometheus.write.v2.Request",
            "application/x-protobuf;proto=io.prometheus.write.v2.Request\r\n",
            "application/x-protobuf;proto=\"\"",
            "application/x-protobuf;proto=io.prometheus.write.v2.Request\"",
            "application/x-protobuf;proto=\"io.prometheus.\"write.v2.Request\"",
            "application/x-protobuf;proto=\"io.prometheus.write.v2.Request",
            "application/x-protobuf;proto",
        ] {
            let err = parse_rw2_content_type(invalid).unwrap_err();
            assert_eq!(err.http_status_code(), 415, "expected 415: {invalid}");
        }
    }

    #[test]
    fn content_encoding_validation() {
        assert_eq!(parse_content_encoding([]).unwrap(), Compression::Snappy);
        assert_eq!(parse_content_encoding([""]).unwrap(), Compression::Snappy);
        assert_eq!(
            parse_content_encoding(["SNAPPY"]).unwrap(),
            Compression::Snappy
        );
        assert_eq!(
            parse_content_encoding(["  zstd\t"]).unwrap(),
            Compression::Zstd
        );
        assert_eq!(
            parse_content_encoding(["", "snappy"]).unwrap(),
            Compression::Snappy
        );
        assert_eq!(
            parse_content_encoding(["zstd", ""]).unwrap(),
            Compression::Zstd
        );

        for invalid in [
            vec!["snappy, zstd"],
            vec!["gzip"],
            vec![" , "],
            vec!["   "],
            vec!["snappÿ"],
            vec!["", ""],
            vec!["snappy", "zstd"],
            vec!["snappy", "snappy"],
        ] {
            let err = parse_content_encoding(invalid.iter().copied()).unwrap_err();
            assert_eq!(err.http_status_code(), 415, "expected 415 for {invalid:?}");
        }
    }

    #[test]
    fn snappy_enforces_size_limits() {
        let payload = vec![b'a'; 1024];
        let compressed = snap::raw::Encoder::new().compress_vec(&payload).unwrap();

        let mut dec = Decompressor::new();
        let err = dec
            .decompress(
                Compression::Snappy,
                &compressed,
                DEFAULT_MAX_BODY_BYTES,
                512,
                DEFAULT_MAX_ZSTD_WINDOW_BYTES,
            )
            .unwrap_err();
        assert_eq!(err.http_status_code(), 413);

        let out = dec
            .decompress(
                Compression::Snappy,
                &compressed,
                DEFAULT_MAX_BODY_BYTES,
                1024,
                DEFAULT_MAX_ZSTD_WINDOW_BYTES,
            )
            .unwrap();
        assert_eq!(out, payload.as_slice());
    }

    #[test]
    fn snappy_rejects_forged_header_without_allocating() {
        // 5-byte payload whose varint header claims 32 MiB of decoded output.
        let forged = [0x80, 0x80, 0x80, 0x10, 0xff];
        let mut dec = Decompressor::new();
        let err = dec
            .decompress(
                Compression::Snappy,
                &forged,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_ZSTD_WINDOW_BYTES,
            )
            .unwrap_err();
        assert_eq!(err.http_status_code(), 400);
        assert_eq!(dec.buf.capacity(), 0);
    }

    #[test]
    fn zstd_rejects_bad_content_checksum() {
        // Minimal valid single-segment zstd frame containing raw block "hello" with
        // Content_Checksum_flag = 1 and a corrupted 4-byte checksum trailer.
        let mut frame = vec![
            0x28, 0xb5, 0x2f, 0xfd, // Zstd magic
            0x24, // FHD: Single_Segment=1, Content_Checksum=1, 1-byte FCS
            0x05, // FCS = 5
            0x29, 0x00, 0x00, // Last raw block of length 5: (5 << 3) | 1
        ];
        frame.extend_from_slice(b"hello");
        frame.extend_from_slice(&[0xde, 0xad, 0xbe, 0xef]);

        let mut dec = Decompressor::new();
        let err = dec
            .decompress(
                Compression::Zstd,
                &frame,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_ZSTD_WINDOW_BYTES,
            )
            .unwrap_err();
        assert_eq!(err.http_status_code(), 400);
        assert!(err.to_string().contains("checksum"), "got: {err}");
    }

    #[test]
    fn zstd_prechecks_fcs_and_handles_skippable_frames() {
        let mut dec = Decompressor::new();

        // Header-only frame declaring Window=1 KiB and 4-byte FCS = 10 MiB (no block data).
        // Must fail immediately with 413 from the FCS pre-check rather than 400 truncated block.
        let mut fcs_bomb = vec![
            0x28, 0xb5, 0x2f, 0xfd, // Zstd magic
            0x80, // FHD: Single_Segment=0, FCS_Flag=2 (4-byte FCS)
            0x00, // Window_Descriptor: 1 KiB
        ];
        fcs_bomb.extend_from_slice(&(10u32 * 1024 * 1024).to_le_bytes());
        let err = dec
            .decompress(
                Compression::Zstd,
                &fcs_bomb,
                DEFAULT_MAX_BODY_BYTES,
                1024,
                DEFAULT_MAX_ZSTD_WINDOW_BYTES,
            )
            .unwrap_err();
        assert_eq!(err.http_status_code(), 413);

        // RFC 8878 skippable frame followed by a normal compressed frame.
        let payload = b"prometheus rw2 zstd payload";
        let mut with_skip = vec![
            0x50, 0x2a, 0x4d, 0x18, // Skippable magic 0x184D2A50
            0x04, 0x00, 0x00, 0x00, // Skippable frame length = 4
            0xde, 0xad, 0xbe, 0xef, // Skippable payload
        ];
        with_skip.extend_from_slice(&ruzstd::encoding::compress_to_vec(
            payload.as_slice(),
            ruzstd::encoding::CompressionLevel::Fastest,
        ));
        let out = dec
            .decompress(
                Compression::Zstd,
                &with_skip,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_ZSTD_WINDOW_BYTES,
            )
            .unwrap();
        assert_eq!(out, payload);

        // Truncated skippable frame must return 400.
        let truncated_skip = [0x50, 0x2a, 0x4d, 0x18, 0x10, 0x00, 0x00, 0x00, 0x01, 0x02];
        let err = dec
            .decompress(
                Compression::Zstd,
                &truncated_skip,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_ZSTD_WINDOW_BYTES,
            )
            .unwrap_err();
        assert_eq!(err.http_status_code(), 400);
    }

    #[test]
    fn decompressor_enforces_compressed_window_corrupt_and_recovers_on_reuse() {
        let payload = b"remote write 2.0 recovery payload repeated repeated repeated";
        let valid_snappy = snap::raw::Encoder::new()
            .compress_vec(payload.as_slice())
            .unwrap();
        let valid_zstd = ruzstd::encoding::compress_to_vec(
            payload.as_slice(),
            ruzstd::encoding::CompressionLevel::Fastest,
        );

        let mut dec = Decompressor::new();

        // Compressed size limit -> 413 for both Snappy and Zstd.
        for (enc, wire) in [
            (Compression::Snappy, valid_snappy.as_slice()),
            (Compression::Zstd, valid_zstd.as_slice()),
        ] {
            let err = dec
                .decompress(
                    enc,
                    wire,
                    wire.len() - 1,
                    DEFAULT_MAX_BODY_BYTES,
                    DEFAULT_MAX_ZSTD_WINDOW_BYTES,
                )
                .unwrap_err();
            assert_eq!(err.http_status_code(), 413);
        }

        // Empty and corrupt Snappy inputs -> 400.
        for bad_snappy in [&[][..], &[0x80][..], &[0x04, 0x00][..]] {
            let err = dec
                .decompress(
                    Compression::Snappy,
                    bad_snappy,
                    DEFAULT_MAX_BODY_BYTES,
                    DEFAULT_MAX_BODY_BYTES,
                    DEFAULT_MAX_ZSTD_WINDOW_BYTES,
                )
                .unwrap_err();
            assert_eq!(err.http_status_code(), 400);
        }

        // Empty, bad magic, trailing garbage, and truncated Zstd inputs -> 400.
        let mut with_trailing_garbage = valid_zstd.clone();
        with_trailing_garbage.extend_from_slice(&[0x00, 0x01, 0x02, 0x03]);
        let truncated_zstd = &valid_zstd[..valid_zstd.len() - 2];
        for bad_zstd in [
            &[][..],
            &[0x00, 0x01, 0x02, 0x03][..],
            with_trailing_garbage.as_slice(),
            truncated_zstd,
        ] {
            let err = dec
                .decompress(
                    Compression::Zstd,
                    bad_zstd,
                    DEFAULT_MAX_BODY_BYTES,
                    DEFAULT_MAX_BODY_BYTES,
                    DEFAULT_MAX_ZSTD_WINDOW_BYTES,
                )
                .unwrap_err();
            assert_eq!(err.http_status_code(), 400);
        }

        // Zstd window size limit exceeded -> 400.
        let window_frame = [
            0x28, 0xb5, 0x2f, 0xfd, // Zstd magic
            0x00, // FHD: Single_Segment=0, no FCS
            0x00, // Window_Descriptor: 1024 bytes
        ];
        let err = dec
            .decompress(
                Compression::Zstd,
                &window_frame,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_BODY_BYTES,
                512,
            )
            .unwrap_err();
        assert!(matches!(err, IngestError::Decompress(_)), "got: {err:?}");
        assert!(err.to_string().contains("window size"), "got: {err}");
        assert_eq!(err.http_status_code(), 400);

        // Same Decompressor instance recovers cleanly for both encodings after errors.
        assert_eq!(
            dec.decompress(
                Compression::Snappy,
                &valid_snappy,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_ZSTD_WINDOW_BYTES,
            )
            .unwrap(),
            payload
        );
        assert_eq!(
            dec.decompress(
                Compression::Zstd,
                &valid_zstd,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_ZSTD_WINDOW_BYTES,
            )
            .unwrap(),
            payload
        );
    }

    #[test]
    fn zstd_preparses_header_rejects_dict_and_releases_oversized_window() {
        let mut dec = Decompressor::new();

        // Dictionary_ID = 42 must fail cleanly with 400 before initializing ruzstd.
        let dict_frame = [
            0x28, 0xb5, 0x2f, 0xfd, // Zstd magic
            0x01, // FHD: Dict_ID_Flag = 1 (1-byte dict ID), no FCS
            0x00, // Window_Descriptor: 1 KiB
            0x2a, // Dict ID = 42
        ];
        let err = dec
            .decompress(
                Compression::Zstd,
                &dict_frame,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_ZSTD_WINDOW_BYTES,
            )
            .unwrap_err();
        assert!(matches!(err, IngestError::Decompress(_)), "got: {err}");
        assert!(err.to_string().contains("dictionary"), "got: {err}");

        // Valid tiny payload declaring an 8 MiB window (Window_Descriptor = (13 << 3) = 0x68).
        // Must decode cleanly, mark zstd_oversized, and reset on trim_buffers() even though
        // self.buf stayed well below MAX_RETAINED_BUF_BYTES.
        let mut big_win_frame = vec![
            0x28, 0xb5, 0x2f, 0xfd, // Zstd magic
            0x00, // FHD: Single_Segment=0, no FCS
            0x68, // Window_Descriptor: 1 << (10 + 13) = 8 MiB
            0x29, 0x00, 0x00, // Last raw block of length 5: (5 << 3) | 1
        ];
        big_win_frame.extend_from_slice(b"hello");
        assert_eq!(
            dec.decompress(
                Compression::Zstd,
                &big_win_frame,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_ZSTD_WINDOW_BYTES,
            )
            .unwrap(),
            b"hello"
        );
        assert!(dec.zstd_oversized);
        dec.trim_buffers();
        assert!(!dec.zstd_oversized);
    }

    #[test]
    fn zstd_rejects_rle_bomb_under_larger_window_before_decoding() {
        let mut dec = Decompressor::new();
        // Streaming frame (no FCS) with 8 MiB window and a single 64 KiB RLE block (type=1, last=1).
        let rle_size = 64u32 * 1024;
        let bh = (rle_size << 3) | (1 << 1) | 1;
        let bh_bytes = bh.to_le_bytes();
        let rle_bomb = [
            0x28,
            0xb5,
            0x2f,
            0xfd, // Zstd magic
            0x00, // FHD: Single_Segment=0, no FCS
            0x68, // Window_Descriptor: 8 MiB
            bh_bytes[0],
            bh_bytes[1],
            bh_bytes[2],
            b'A', // RLE repeated byte
        ];
        let err = dec
            .decompress(
                Compression::Zstd,
                &rle_bomb,
                DEFAULT_MAX_BODY_BYTES,
                4096,
                DEFAULT_MAX_ZSTD_WINDOW_BYTES,
            )
            .unwrap_err();
        assert!(
            matches!(err, IngestError::PayloadTooLarge { limit: 4096 }),
            "got: {err}"
        );
        assert_eq!(dec.buf.capacity(), 0);
    }

    #[test]
    fn zstd_rejects_reserved_header_bit_and_fcs_mismatch() {
        let mut dec = Decompressor::new();

        // Reserved_Bit (bit 3 = 0x08) set in Frame_Header_Descriptor -> 400 Decompress.
        let mut reserved_frame = vec![
            0x28, 0xb5, 0x2f, 0xfd, // Zstd magic
            0x28, // FHD: Single_Segment=1, Reserved_Bit=1, 1-byte FCS
            0x05, // FCS = 5
            0x29, 0x00, 0x00, // Last raw block of length 5
        ];
        reserved_frame.extend_from_slice(b"hello");
        let err = dec
            .decompress(
                Compression::Zstd,
                &reserved_frame,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_ZSTD_WINDOW_BYTES,
            )
            .unwrap_err();
        assert!(matches!(err, IngestError::Decompress(_)), "got: {err}");
        assert!(err.to_string().contains("reserved"), "got: {err}");

        // FCS mismatch: non-single-segment frame with 1 KiB window declares 4-byte FCS of 0, 4, or
        // 10 bytes while the raw block emits 5 bytes.
        for declared in [0u32, 4, 10] {
            let mut mismatch = vec![
                0x28, 0xb5, 0x2f, 0xfd, // Zstd magic
                0x80, // FHD: Single_Segment=0, FCS_Flag=2 (4-byte FCS), no checksum
                0x00, // Window_Descriptor: 1 KiB
            ];
            mismatch.extend_from_slice(&declared.to_le_bytes());
            mismatch.extend_from_slice(&[0x29, 0x00, 0x00]); // Last raw block of length 5
            mismatch.extend_from_slice(b"hello");
            let err = dec
                .decompress(
                    Compression::Zstd,
                    &mismatch,
                    DEFAULT_MAX_BODY_BYTES,
                    DEFAULT_MAX_BODY_BYTES,
                    DEFAULT_MAX_ZSTD_WINDOW_BYTES,
                )
                .unwrap_err();
            assert!(matches!(err, IngestError::Decompress(_)), "got: {err}");
            assert!(
                err.to_string().contains("content size mismatch"),
                "declared={declared}, got: {err}"
            );
        }
    }

    #[test]
    fn trim_buffers_shrinks_oversized_decompressed_buffer_and_reuses_cleanly() {
        let mut dec = Decompressor::new();
        let large = vec![b'x'; MAX_RETAINED_BUF_BYTES + 512 * 1024];
        let compressed = snap::raw::Encoder::new().compress_vec(&large).unwrap();

        let out = dec
            .decompress(
                Compression::Snappy,
                &compressed,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_ZSTD_WINDOW_BYTES,
            )
            .unwrap();
        assert_eq!(out.len(), large.len());
        assert!(dec.buf.capacity() > MAX_RETAINED_BUF_BYTES);

        dec.trim_buffers();
        assert!(dec.buf.is_empty());
        assert!(dec.buf.capacity() <= MAX_RETAINED_BUF_BYTES);

        let small = b"small payload after trim";
        let small_snappy = snap::raw::Encoder::new().compress_vec(small).unwrap();
        assert_eq!(
            dec.decompress(
                Compression::Snappy,
                &small_snappy,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_ZSTD_WINDOW_BYTES,
            )
            .unwrap(),
            small
        );
    }

    #[test]
    fn zstd_multiblock_midframe_drain_limit_checksum_and_forged_fcs_reserve_cap() {
        let mut dec = Decompressor::new();

        // Build a 4-block Zstd frame with a 1 KiB window (Window_Descriptor = 0x00) and no FCS:
        // 4 raw blocks of 768 bytes each (3072 bytes total), guaranteeing can_collect() > 0 while
        // !is_finished() so mid-frame draining and window-aware budget checks execute.
        let mut expected = Vec::with_capacity(4 * 768);
        let mut multiblock = vec![
            0x28, 0xb5, 0x2f, 0xfd, // Zstd magic
            0x00, // FHD: Single_Segment=0, no FCS, no checksum
            0x00, // Window_Descriptor: 1 KiB
        ];
        for blk_idx in 0u8..4 {
            let last = u32::from(blk_idx == 3);
            let bh = (768u32 << 3) | last; // Raw block (type 0)
            let bh_bytes = bh.to_le_bytes();
            multiblock.extend_from_slice(&bh_bytes[..3]);
            let chunk = vec![b'a' + blk_idx; 768];
            multiblock.extend_from_slice(&chunk);
            expected.extend_from_slice(&chunk);
        }

        let decoded = dec
            .decompress(
                Compression::Zstd,
                &multiblock,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_ZSTD_WINDOW_BYTES,
            )
            .unwrap();
        assert_eq!(decoded, expected.as_slice());

        // Mid-frame PayloadTooLarge without FCS (limit = 2000 < 3072 total).
        let err = dec
            .decompress(
                Compression::Zstd,
                &multiblock,
                DEFAULT_MAX_BODY_BYTES,
                2000,
                DEFAULT_MAX_ZSTD_WINDOW_BYTES,
            )
            .unwrap_err();
        assert!(
            matches!(err, IngestError::PayloadTooLarge { limit: 2000 }),
            "got: {err:?}"
        );

        // Multi-block compressed stream (> 256 KiB -> multiple 128 KiB compressed blocks) exercises
        // mid-frame draining on compressed blocks (not only raw blocks) and mid-frame 413.
        let mut large_payload = Vec::with_capacity(300 * 1024);
        for i in 0..(300 * 1024usize) {
            large_payload.push(((i.wrapping_mul(31) ^ (i >> 5)) & 0xff) as u8);
        }
        let large_zstd = ruzstd::encoding::compress_to_vec(
            large_payload.as_slice(),
            ruzstd::encoding::CompressionLevel::Fastest,
        );
        let decoded_large = dec
            .decompress(
                Compression::Zstd,
                &large_zstd,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_ZSTD_WINDOW_BYTES,
            )
            .unwrap();
        assert_eq!(decoded_large, large_payload.as_slice());

        // Same multi-block frame with Content_Checksum=1 and a bad trailing checksum fails after
        // mid-frame drains with checksum mismatch.
        let mut multiblock_bad_cksum = multiblock.clone();
        multiblock_bad_cksum[4] = 0x04; // Content_Checksum_flag = 1
        multiblock_bad_cksum.extend_from_slice(&[0xde, 0xad, 0xbe, 0xef]);
        let err = dec
            .decompress(
                Compression::Zstd,
                &multiblock_bad_cksum,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_ZSTD_WINDOW_BYTES,
            )
            .unwrap_err();
        assert!(matches!(err, IngestError::Decompress(_)), "got: {err:?}");
        assert!(err.to_string().contains("checksum"), "got: {err}");

        // Header-only frame declaring 10 MiB FCS under DEFAULT_MAX_BODY_BYTES (32 MiB) reaches the
        // speculative reserve cap, fails on truncated blocks with 400 Decompress, and never
        // preallocates multi-MiB capacity.
        let mut fresh_dec = Decompressor::new();
        let mut forged_fcs = vec![
            0x28, 0xb5, 0x2f, 0xfd, // Zstd magic
            0x80, // FHD: Single_Segment=0, FCS_Flag=2 (4-byte FCS)
            0x00, // Window_Descriptor: 1 KiB
        ];
        forged_fcs.extend_from_slice(&(10u32 * 1024 * 1024).to_le_bytes());
        let err = fresh_dec
            .decompress(
                Compression::Zstd,
                &forged_fcs,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_ZSTD_WINDOW_BYTES,
            )
            .unwrap_err();
        assert!(matches!(err, IngestError::Decompress(_)), "got: {err:?}");
        assert!(fresh_dec.buf.capacity() <= 1024);
    }
}
