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

//! HTTP framing validation and bounded decompression for Remote Write 2.0 payloads.

use ruzstd::decoding::errors::{FrameDecoderError, ReadFrameHeaderError};
use ruzstd::decoding::{BlockDecodingStrategy, FrameDecoder};

use crate::error::IngestError;

/// Canonical `Content-Type` header value for Prometheus Remote Write 2.0 requests.
pub const RW2_CONTENT_TYPE: &str = "application/x-protobuf;proto=io.prometheus.write.v2.Request";
/// `Accept-Encoding` header value advertised on 415 responses for unsupported `Content-Encoding`
/// (unsupported `Content-Type` 415 responses advertise `Accept` instead per RW 2.0).
pub const RW2_ACCEPT_ENCODING: &str = "snappy, zstd";
/// Default upper bound for compressed and decompressed Remote Write 2.0 request bodies (32 MiB),
/// matching Go Prometheus `maxRemoteWriteDecodedSize`.
pub const DEFAULT_MAX_BODY_BYTES: usize = 32 * 1024 * 1024;
/// Default upper bound for zstd decoder window allocations (8 MiB), matching Go Prometheus
/// `rwZstdMaxWindowSize` per RFC 8878 / RFC 9659.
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

/// Validates a Remote Write 2.0 `Content-Type` header.
///
/// Mirrors Go `client_golang/exp/api/remote.ParseContentType`: accepts `application/x-protobuf`
/// (ASCII case-insensitive) with a single `proto=io.prometheus.write.v2.Request` parameter and an
/// optional `mode` parameter (`none`, `stateless`, or `stateless-st`), rejecting unknown, empty,
/// malformed, or duplicate parameters with 415.
pub fn parse_rw2_content_type(header: &str) -> Result<(), IngestError> {
    let mut parts = header.split(';');
    let media_type = parts.next().unwrap_or("").trim();
    if !media_type.eq_ignore_ascii_case("application/x-protobuf") {
        return Err(IngestError::UnsupportedContentType(header.to_owned()));
    }

    let mut proto_param: Option<&str> = None;
    let mut mode_param: Option<&str> = None;
    for param in parts {
        let param = param.trim();
        let Some((raw_key, raw_val)) = param.split_once('=') else {
            return Err(IngestError::UnsupportedContentType(header.to_owned()));
        };
        let key = raw_key.trim();
        let val = unquote_media_param(raw_val.trim())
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
            let enc = part.trim_matches(|c| c == ' ' || c == '\t');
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

/// Reusable bounded decompressor for Snappy and Zstandard Remote Write payloads.
///
/// Retains the output scratch buffer and `ruzstd` frame state across calls so steady-state
/// request decoding avoids repeated large buffer allocations.
pub(crate) struct Decompressor {
    snap: snap::raw::Decoder,
    zstd: FrameDecoder,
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
            buf: Vec::new(),
        }
    }

    /// Clears the output scratch buffer and trims oversized capacities after spikes or errors.
    pub(crate) fn trim_buffers(&mut self) {
        let oversized = self.buf.capacity() > MAX_RETAINED_BUF_BYTES;
        self.buf.clear();
        if oversized {
            self.buf.shrink_to(MAX_RETAINED_BUF_BYTES);
            // Release any multi-MiB RingBuffer retained by ruzstd after an oversized frame.
            self.zstd = FrameDecoder::new();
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
            self.trim_buffers();
            if encoding == Compression::Zstd {
                self.zstd = FrameDecoder::new();
            }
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
                    match self.zstd.init(&mut cursor) {
                        Ok(()) => {}
                        Err(FrameDecoderError::ReadFrameHeaderError(
                            ReadFrameHeaderError::SkipFrame { length, .. },
                        )) => {
                            // Per RFC 8878 §3.1.2, decoders must skip skippable frames.
                            let skip = usize::try_from(length).map_err(|_| {
                                IngestError::Decompress("truncated zstd skippable frame".to_owned())
                            })?;
                            cursor = cursor.get(skip..).ok_or_else(|| {
                                IngestError::Decompress("truncated zstd skippable frame".to_owned())
                            })?;
                            continue;
                        }
                        Err(e) => {
                            return Err(IngestError::Decompress(format!("zstd header: {e}")));
                        }
                    }

                    let remaining_bytes = max_decoded_bytes.saturating_sub(self.buf.len());
                    let declared_size = self.zstd.content_size();
                    // Reject frames whose declared Frame_Content_Size exceeds the remaining
                    // budget before decoding any blocks.
                    if declared_size > remaining_bytes as u64 {
                        return Err(IngestError::PayloadTooLarge {
                            limit: max_decoded_bytes,
                        });
                    }
                    if declared_size > 0 {
                        // Cap speculative reserve so a tiny forged FCS cannot preallocate 32 MiB
                        // before block decoding detects truncation.
                        let reserve = (declared_size as usize)
                            .min(cursor.len().saturating_mul(16))
                            .min(remaining_bytes);
                        self.buf.reserve(reserve);
                    }

                    // Decode block by block and drain directly via `collect_to_writer` to avoid
                    // `Read::read_to_end` zero-filling spare capacity while still bounding memory.
                    loop {
                        let avail = self.zstd.can_collect();
                        if avail > 0 {
                            if self.buf.len().saturating_add(avail) > max_decoded_bytes {
                                return Err(IngestError::PayloadTooLarge {
                                    limit: max_decoded_bytes,
                                });
                            }
                            self.zstd.collect_to_writer(&mut self.buf).map_err(|e| {
                                IngestError::Decompress(format!("zstd decode: {e}"))
                            })?;
                        }
                        if self.zstd.is_finished() {
                            break;
                        }
                        self.zstd
                            .decode_blocks(&mut cursor, BlockDecodingStrategy::UptoBlocks(1))
                            .map_err(|e| IngestError::Decompress(format!("zstd decode: {e}")))?;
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
        ] {
            assert!(
                parse_rw2_content_type(valid).is_ok(),
                "expected ok: {valid}"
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
            "application/x-protobuf;proto=io.prometheus.write.v2.Request;",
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
}
