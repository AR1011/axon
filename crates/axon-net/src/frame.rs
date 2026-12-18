//! Pure wire codec, public so it can be fuzzed and reused.
//!
//! 32-byte big-endian header, then the payload:
//! `len u32 | sequence u32 | kind u16 | schema u16 | codec u8 | control u8 | 0 u16 | protocol u64 | id u64`.
//! A compressed payload is `decoded_len u32` followed by one independent block. A frame's [`Prefix`] is sent as the
//! payload's first bytes.

use bytes::{Buf, Bytes, BytesMut};

use crate::FrameError;

pub const HEADER_LEN: usize = 32;
/// Bounded rolling output slab for decompressed payloads: amortizes allocation and zero-fill while keeping any
/// retained slice pinned to at most 32 KiB.
const DECOMP_SLAB: usize = 32 << 10;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Frame {
    pub kind: u16,
    pub schema: u16,
    pub protocol: u64,
    pub id: u64,
    /// Received from a read that filled half the session's read buffer or more, a slice of that buffer (64 KiB or
    /// more), which it keeps alive; otherwise its own bytes. A holder that keeps a small payload long copies it.
    pub payload: Bytes,
    /// Compress this frame even when the session's codec is none, with the best codec the
    /// peer accepts. Not carried on the wire: a received frame always has it unset.
    pub compress: bool,
    /// The payload is already `decoded_len u32 | block` in this codec, as [`pack`] makes it,
    /// and is written as is: one compression shared by every session it is sent on. It takes no prefix.
    pub packed: Compression,
    /// Sent in front of the payload, as its first bytes, so a small header needs no copy of the payload. A received
    /// frame has none.
    pub prefix: Prefix,
}

/// The most bytes a [`Prefix`] holds.
pub const PREFIX_MAX: usize = 48;

/// Up to [`PREFIX_MAX`] bytes a frame sends in front of its payload.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Prefix {
    len: u8,
    bytes: [u8; PREFIX_MAX],
}

impl Default for Prefix {
    fn default() -> Self {
        Self { len: 0, bytes: [0; PREFIX_MAX] }
    }
}

impl Prefix {
    /// Appends `data`; panics past [`PREFIX_MAX`] bytes.
    pub fn put(&mut self, data: &[u8]) {
        let at = self.len as usize;
        self.bytes[at..at + data.len()].copy_from_slice(data);
        self.len += data.len() as u8;
    }

    pub fn as_slice(&self) -> &[u8] {
        &self.bytes[..self.len as usize]
    }
}

impl Frame {
    /// The bytes it takes on the wire after the header, prefix and payload.
    pub fn wire_len(&self) -> usize {
        self.prefix.len as usize + self.payload.len()
    }

    /// The payload's length once decoded, its prefix included; `None` for a packed payload without its length.
    pub fn decoded_len(&self) -> Option<usize> {
        match self.packed {
            Compression::None => Some(self.wire_len()),
            _ => self.payload.first_chunk::<4>().map(|len| u32::from_be_bytes(*len) as usize),
        }
    }

    /// Whether a side whose limit is `max_frame` will take this frame. A packed one with a prefix it never takes.
    pub fn fits(&self, max_frame: usize) -> bool {
        if self.packed != Compression::None && self.prefix.len != 0 {
            return false;
        }
        let prefix = if self.packed == Compression::None { 0 } else { 4 };
        self.wire_len() <= max_frame + prefix && self.decoded_len().is_some_and(|len| len <= max_frame)
    }
}

/// Compresses `payload` once, for frames that set [`Frame::packed`] to zstd.
pub fn pack(payload: &[u8], zstd_level: i32) -> std::io::Result<Bytes> {
    use std::cell::RefCell;

    struct PackScratch {
        level: i32,
        zstd: zstd::bulk::Compressor<'static>,
        buf: Vec<u8>,
    }

    thread_local! {
        static PACK: RefCell<Option<PackScratch>> = const { RefCell::new(None) };
    }

    let bound = payload.len().saturating_add(payload.len() >> 7).saturating_add(128);
    let write_direct = |zstd: &mut zstd::bulk::Compressor<'static>, scratch: &mut Vec<u8>| -> std::io::Result<Bytes> {
        if scratch.len() < bound {
            scratch.resize(bound, 0);
        }
        match zstd.compress_to_buffer(payload, &mut scratch[..bound]) {
            Ok(n) => {
                let mut out = Vec::with_capacity(4 + n);
                out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
                out.extend_from_slice(&scratch[..n]);
                Ok(out.into())
            }
            Err(_) => {
                let compressed = zstd.compress(payload)?;
                let mut out = Vec::with_capacity(4 + compressed.len());
                out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
                out.extend_from_slice(&compressed);
                Ok(out.into())
            }
        }
    };

    PACK.try_with(|cell| {
        let mut guard = cell.borrow_mut();
        let reuse = guard.as_ref().is_some_and(|s| s.level == zstd_level);
        if !reuse {
            *guard = Some(PackScratch {
                level: zstd_level,
                zstd: zstd::bulk::Compressor::new(zstd_level)?,
                buf: Vec::new(),
            });
        }
        let s = guard.as_mut().expect("initialized above");
        let res = write_direct(&mut s.zstd, &mut s.buf);
        if s.buf.capacity() > (256 << 10) {
            s.buf = Vec::new();
        }
        res
    })
    .unwrap_or_else(|_| {
        let compressed = zstd::bulk::compress(payload, zstd_level)?;
        let mut out = Vec::with_capacity(4 + compressed.len());
        out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        out.extend_from_slice(&compressed);
        Ok(out.into())
    })
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(u8)]
pub enum Compression {
    #[default]
    None = 0,
    Lz4 = 1,
    Zstd = 2,
}

/// Set of codecs a side will decode. `None` is always a member.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Codecs(u8);

impl Codecs {
    pub const ALL: Self = Self(0b111);
    pub const NONE: Self = Self(0b001);

    pub fn with(self, codec: Compression) -> Self {
        Self(self.0 | 1 << codec as u8)
    }

    pub fn contains(self, codec: Compression) -> bool {
        self.0 & (1 << codec as u8) != 0
    }

    pub(crate) fn bits(self) -> u8 {
        self.0
    }

    pub(crate) fn from_bits(bits: u8) -> Self {
        Self(bits & Self::ALL.0 | Self::NONE.0)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Control {
    Data = 0,
    Ping = 1,
    Pong = 2,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Header {
    pub encoded_len: u32,
    pub sequence: u32,
    pub kind: u16,
    pub schema: u16,
    pub codec: Compression,
    pub control: Control,
    pub protocol: u64,
    pub id: u64,
}

impl Header {
    #[inline]
    fn to_bytes(self) -> [u8; HEADER_LEN] {
        let mut h = [0u8; HEADER_LEN];
        h[0..4].copy_from_slice(&self.encoded_len.to_be_bytes());
        h[4..8].copy_from_slice(&self.sequence.to_be_bytes());
        h[8..10].copy_from_slice(&self.kind.to_be_bytes());
        h[10..12].copy_from_slice(&self.schema.to_be_bytes());
        h[12] = self.codec as u8;
        h[13] = self.control as u8;
        h[16..24].copy_from_slice(&self.protocol.to_be_bytes());
        h[24..32].copy_from_slice(&self.id.to_be_bytes());
        h
    }

    #[inline]
    fn put(self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.to_bytes());
    }

    #[inline]
    fn parse(b: &[u8; HEADER_LEN]) -> Result<Self, FrameError> {
        let encoded_len = u32::from_be_bytes([b[0], b[1], b[2], b[3]]);
        let sequence = u32::from_be_bytes([b[4], b[5], b[6], b[7]]);
        let kind = u16::from_be_bytes([b[8], b[9]]);
        let schema = u16::from_be_bytes([b[10], b[11]]);
        let codec = match b[12] {
            0 => Compression::None,
            1 => Compression::Lz4,
            2 => Compression::Zstd,
            _ => return Err(FrameError::Codec),
        };
        let control = match b[13] {
            0 => Control::Data,
            1 => Control::Ping,
            2 => Control::Pong,
            _ => return Err(FrameError::Reserved),
        };
        if b[14] != 0 || b[15] != 0 {
            return Err(FrameError::Reserved);
        }
        let protocol = u64::from_be_bytes([b[16], b[17], b[18], b[19], b[20], b[21], b[22], b[23]]);
        let id = u64::from_be_bytes([b[24], b[25], b[26], b[27], b[28], b[29], b[30], b[31]]);
        Ok(Self { encoded_len, sequence, kind, schema, codec, control, protocol, id })
    }
}

fn new_zstd_compressor(level: i32) -> std::io::Result<zstd::bulk::Compressor<'static>> {
    zstd::bulk::Compressor::new(level)
}

/// Fast high-entropy pre-check: samples 64 bytes from the start and end of `src` and counts distinct byte values.
/// Uniformly random, encrypted, or already-compressed payloads exhibit ~57 distinct bytes per 64-byte sample, whereas
/// structured, text, or repetitive payloads use far fewer. Skips wasted compression work on incompressible frames.
#[inline]
fn likely_incompressible(src: &[u8]) -> bool {
    let len = src.len();
    if len < 192 {
        return false;
    }
    let mid = len >> 1;
    if src[..4] == src[mid..mid + 4] {
        return false;
    }
    let mut seen = [0u64; 4];
    for &b in &src[..32] {
        seen[(b >> 6) as usize] |= 1u64 << (b & 63);
    }
    for &b in &src[len - 32..] {
        seen[(b >> 6) as usize] |= 1u64 << (b & 63);
    }
    let distinct = seen[0].count_ones() + seen[1].count_ones() + seen[2].count_ones() + seen[3].count_ones();
    distinct >= 51
}

#[derive(Default)]
struct EncodeScratch {
    zstd: Option<zstd::bulk::Compressor<'static>>,
    scratch: Vec<u8>,
    /// A prefix and its payload made one, for a compressor that takes one slice.
    joined: Vec<u8>,
}

pub struct Encoder {
    codec: Compression,
    on_request: Compression,
    accepted: Codecs,
    zstd_level: i32,
    threshold: u32,
    min_savings: u32,
    max_frame: u32,
    sequence: u32,
    bufs: Option<Box<EncodeScratch>>,
}

impl Encoder {
    pub fn new(
        codec: Compression,
        zstd_level: i32,
        threshold: usize,
        min_savings: usize,
        max_frame: usize,
    ) -> std::io::Result<Self> {
        let bufs = if codec == Compression::Zstd {
            Some(Box::new(EncodeScratch {
                zstd: Some(new_zstd_compressor(zstd_level)?),
                scratch: Vec::new(),
                joined: Vec::new(),
            }))
        } else {
            None
        };
        let on_request = codec;
        Ok(Self {
            codec,
            on_request,
            accepted: Codecs::ALL,
            zstd_level,
            threshold: threshold.min(u32::MAX as usize) as u32,
            min_savings: min_savings.min(u32::MAX as usize) as u32,
            max_frame: max_frame.min(u32::MAX as usize) as u32,
            sequence: 0,
            bufs,
        })
    }

    /// The codec for frames that ask for compression on a session whose codec is none.
    pub fn on_request(mut self, accepted: Codecs) -> Self {
        self.accepted = accepted;
        if self.codec == Compression::None {
            let best = [Compression::Zstd, Compression::Lz4].into_iter().find(|c| accepted.contains(*c));
            self.on_request = best.unwrap_or_default();
        }
        self
    }

    #[inline]
    fn next_sequence(&mut self) -> u32 {
        let s = self.sequence;
        self.sequence = s.wrapping_add(1);
        s
    }

    /// Returns `Ok(true)` when `frame` is valid and can be written uncompressed without copying its payload.
    #[inline]
    pub(crate) fn can_vectored(&self, frame: &Frame) -> Result<bool, FrameError> {
        if !frame.fits(self.max_frame as usize) {
            return Err(FrameError::Oversized);
        }
        let packed = frame.packed != Compression::None;
        if packed && !self.accepted.contains(frame.packed) {
            return Err(FrameError::Codec);
        }
        let wire_len = frame.wire_len();
        let max_compressed = wire_len.saturating_sub(4 + self.min_savings as usize);
        let no_compress = packed
            || wire_len < self.threshold as usize
            || max_compressed == 0
            || (!frame.compress && self.codec == Compression::None)
            || (frame.compress && self.on_request == Compression::None);
        Ok(no_compress)
    }

    /// Appends only the frame header and inline prefix into `out`, leaving `frame.payload` for vectored I/O.
    /// Caller must have checked `can_vectored(frame) == Ok(true)`. Returns whether the frame was pre-packed.
    #[inline]
    pub(crate) fn encode_header_only(&mut self, frame: &Frame, out: &mut Vec<u8>) -> bool {
        let prefix = frame.prefix.as_slice();
        out.reserve(HEADER_LEN + prefix.len());
        Header {
            encoded_len: frame.wire_len() as u32,
            sequence: self.next_sequence(),
            kind: frame.kind,
            schema: frame.schema,
            codec: frame.packed,
            control: Control::Data,
            protocol: frame.protocol,
            id: frame.id,
        }
        .put(out);
        if !prefix.is_empty() {
            out.extend_from_slice(prefix);
        }
        frame.packed != Compression::None
    }

    /// Appends one frame; `out` is untouched on error. Returns whether it was compressed.
    pub fn encode(&mut self, frame: &Frame, out: &mut Vec<u8>) -> Result<bool, FrameError> {
        let (prefix, payload) = (frame.prefix.as_slice(), &frame.payload[..]);
        if !frame.fits(self.max_frame as usize) {
            return Err(FrameError::Oversized);
        }
        let packed = frame.packed != Compression::None;
        if packed && !self.accepted.contains(frame.packed) {
            return Err(FrameError::Codec);
        }
        let wire_len = frame.wire_len();
        let max_compressed = wire_len.saturating_sub(4 + self.min_savings as usize);
        let try_codec = if packed || wire_len < self.threshold as usize || max_compressed == 0 {
            Compression::None
        } else if frame.compress {
            self.on_request
        } else if prefix.is_empty()
            && ((self.codec == Compression::Zstd && wire_len >= 192)
                || (self.codec == Compression::Lz4 && wire_len >= 256))
            && likely_incompressible(payload)
        {
            Compression::None
        } else {
            self.codec
        };

        if try_codec == Compression::None {
            out.reserve(HEADER_LEN + wire_len);
            Header {
                encoded_len: wire_len as u32,
                sequence: self.next_sequence(),
                kind: frame.kind,
                schema: frame.schema,
                codec: frame.packed,
                control: Control::Data,
                protocol: frame.protocol,
                id: frame.id,
            }
            .put(out);
            if !prefix.is_empty() {
                out.extend_from_slice(prefix);
            }
            out.extend_from_slice(payload);
            return Ok(packed);
        }

        let zstd_level = self.zstd_level;
        let bufs = self.bufs.get_or_insert_with(|| Box::new(EncodeScratch::default()));
        let src: &[u8] = if prefix.is_empty() {
            payload
        } else {
            bufs.joined.clear();
            bufs.joined.reserve(wire_len);
            bufs.joined.extend_from_slice(prefix);
            bufs.joined.extend_from_slice(payload);
            &bufs.joined
        };

        match try_codec {
            Compression::Zstd => {
                if bufs.zstd.is_none() {
                    bufs.zstd = new_zstd_compressor(zstd_level).ok();
                }
                if let Some(z) = &mut bufs.zstd {
                    if bufs.scratch.len() < max_compressed {
                        bufs.scratch.resize(max_compressed, 0);
                    }
                    if let Ok(n) = z.compress_to_buffer(src, &mut bufs.scratch[..max_compressed]) {
                        let sequence = self.sequence;
                        self.sequence = sequence.wrapping_add(1);
                        out.reserve(HEADER_LEN + 4 + n);
                        Header {
                            encoded_len: (n + 4) as u32,
                            sequence,
                            kind: frame.kind,
                            schema: frame.schema,
                            codec: Compression::Zstd,
                            control: Control::Data,
                            protocol: frame.protocol,
                            id: frame.id,
                        }
                        .put(out);
                        out.extend_from_slice(&(wire_len as u32).to_be_bytes());
                        out.extend_from_slice(&bufs.scratch[..n]);
                        return Ok(true);
                    }
                }
            }
            Compression::Lz4 => {
                let bound = lz4_flex::block::get_maximum_output_size(wire_len);
                if bufs.scratch.len() < bound {
                    bufs.scratch.resize(bound, 0);
                }
                if let Ok(n) = lz4_flex::block::compress_into(src, &mut bufs.scratch[..bound])
                    && n <= max_compressed
                {
                    let sequence = self.sequence;
                    self.sequence = sequence.wrapping_add(1);
                    out.reserve(HEADER_LEN + 4 + n);
                    Header {
                        encoded_len: (n + 4) as u32,
                        sequence,
                        kind: frame.kind,
                        schema: frame.schema,
                        codec: Compression::Lz4,
                        control: Control::Data,
                        protocol: frame.protocol,
                        id: frame.id,
                    }
                    .put(out);
                    out.extend_from_slice(&(wire_len as u32).to_be_bytes());
                    out.extend_from_slice(&bufs.scratch[..n]);
                    return Ok(true);
                }
            }
            Compression::None => {}
        }

        out.reserve(HEADER_LEN + wire_len);
        Header {
            encoded_len: wire_len as u32,
            sequence: self.next_sequence(),
            kind: frame.kind,
            schema: frame.schema,
            codec: Compression::None,
            control: Control::Data,
            protocol: frame.protocol,
            id: frame.id,
        }
        .put(out);
        if !prefix.is_empty() {
            out.extend_from_slice(prefix);
        }
        out.extend_from_slice(payload);
        Ok(false)
    }

    #[inline]
    pub(crate) fn control_bytes(&mut self, control: Control, id: u64) -> [u8; HEADER_LEN] {
        let sequence = self.next_sequence();
        Header { encoded_len: 0, sequence, kind: 0, schema: 0, codec: Compression::None, control, protocol: 0, id }
            .to_bytes()
    }

    pub fn control(&mut self, control: Control, id: u64, out: &mut Vec<u8>) {
        let hdr = self.control_bytes(control, id);
        out.extend_from_slice(&hdr);
    }
}

pub struct Decoder {
    accept: Codecs,
    max_frame: usize,
    sequence: u32,
    zstd: Option<zstd::bulk::Decompressor<'static>>,
    slab: BytesMut,
}

impl Decoder {
    pub fn new(accept: Codecs, max_frame: usize) -> Self {
        Self { accept, max_frame, sequence: 0, zstd: None, slab: BytesMut::new() }
    }

    /// Takes one whole frame off the front of `buf`, or `None` if more bytes are needed.
    /// Everything is validated against local limits before any allocation or decompression.
    pub fn decode(&mut self, buf: &mut BytesMut) -> Result<Option<(Header, Bytes)>, FrameError> {
        self.decode_with_sparse(buf, false)
    }

    /// Like [`decode`](Self::decode), but when `sparse` is true copies uncompressed payloads out of `buf` via
    /// `buf.advance` instead of `buf.split_to().freeze()`, keeping `buf` uniquely owned for in-place reuse and
    /// preventing retained small payloads from pinning a large read buffer.
    pub(crate) fn decode_with_sparse(
        &mut self,
        buf: &mut BytesMut,
        sparse: bool,
    ) -> Result<Option<(Header, Bytes)>, FrameError> {
        let Some(head) = buf.first_chunk::<HEADER_LEN>() else {
            return Ok(None);
        };
        let header = Header::parse(head)?;
        let len = header.encoded_len as usize;
        let compressed = header.codec != Compression::None;
        if header.sequence != self.sequence {
            return Err(FrameError::Sequence);
        }
        if !self.accept.contains(header.codec) {
            return Err(FrameError::Codec);
        }
        if len > self.max_frame + 4 * compressed as usize {
            return Err(FrameError::Oversized);
        }
        if header.control != Control::Data && len != 0 {
            return Err(FrameError::Reserved);
        }
        if buf.len() < HEADER_LEN + len {
            buf.reserve(HEADER_LEN + len - buf.len());
            return Ok(None);
        }
        if compressed {
            let res = self.decompress(header.codec, &buf[HEADER_LEN..HEADER_LEN + len]);
            buf.advance(HEADER_LEN + len);
            self.sequence = self.sequence.wrapping_add(1);
            Ok(Some((header, res?)))
        } else if len == 0 {
            buf.advance(HEADER_LEN);
            self.sequence = self.sequence.wrapping_add(1);
            Ok(Some((header, Bytes::new())))
        } else if sparse {
            let src = &buf[HEADER_LEN..HEADER_LEN + len];
            let payload = if len <= 512 && self.slab.is_empty() && self.slab.capacity() <= 4096 {
                if self.slab.capacity() < len {
                    self.slab.reserve(4096);
                }
                self.slab.extend_from_slice(src);
                self.slab.split_to(len).freeze()
            } else {
                Bytes::copy_from_slice(src)
            };
            buf.advance(HEADER_LEN + len);
            self.sequence = self.sequence.wrapping_add(1);
            Ok(Some((header, payload)))
        } else {
            buf.advance(HEADER_LEN);
            let payload = buf.split_to(len).freeze();
            self.sequence = self.sequence.wrapping_add(1);
            Ok(Some((header, payload)))
        }
    }

    fn decompress(&mut self, codec: Compression, body: &[u8]) -> Result<Bytes, FrameError> {
        let Some((len_bytes, block)) = body.split_first_chunk::<4>() else {
            return Err(FrameError::Corrupt);
        };
        let decoded_len = u32::from_be_bytes(*len_bytes) as usize;
        if decoded_len > self.max_frame {
            return Err(FrameError::Oversized);
        }
        if decoded_len == 0 {
            let n = match codec {
                Compression::Zstd => {
                    let zstd = match &mut self.zstd {
                        Some(zstd) => zstd,
                        slot => slot.insert(zstd::bulk::Decompressor::new().map_err(|_| FrameError::Corrupt)?),
                    };
                    zstd.decompress_to_buffer(block, &mut [][..]).ok()
                }
                _ => lz4_flex::block::decompress_into(block, &mut []).ok(),
            };
            return if n == Some(0) { Ok(Bytes::new()) } else { Err(FrameError::Corrupt) };
        }
        if decoded_len <= DECOMP_SLAB / 2 {
            if self.slab.len() < decoded_len {
                self.slab.clear();
                self.slab.reserve(DECOMP_SLAB);
                self.slab.resize(DECOMP_SLAB, 0);
            }
            let n = match codec {
                Compression::Zstd => {
                    let zstd = match &mut self.zstd {
                        Some(zstd) => zstd,
                        slot => slot.insert(zstd::bulk::Decompressor::new().map_err(|_| FrameError::Corrupt)?),
                    };
                    zstd.decompress_to_buffer(block, &mut self.slab[..decoded_len]).ok()
                }
                _ => lz4_flex::block::decompress_into(block, &mut self.slab[..decoded_len]).ok(),
            };
            if n != Some(decoded_len) {
                return Err(FrameError::Corrupt);
            }
            return Ok(self.slab.split_to(decoded_len).freeze());
        }
        match codec {
            Compression::Zstd => {
                let zstd = match &mut self.zstd {
                    Some(zstd) => zstd,
                    slot => slot.insert(zstd::bulk::Decompressor::new().map_err(|_| FrameError::Corrupt)?),
                };
                let mut out = Vec::with_capacity(decoded_len);
                let n = zstd.decompress_to_buffer(block, &mut out).ok();
                if n != Some(decoded_len) {
                    return Err(FrameError::Corrupt);
                }
                Ok(out.into())
            }
            _ => {
                let mut out = vec![0; decoded_len];
                let n = lz4_flex::block::decompress_into(block, &mut out).ok();
                if n != Some(decoded_len) {
                    return Err(FrameError::Corrupt);
                }
                Ok(out.into())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sparse_decode_handles_mixed_compressed_and_uncompressed_without_pinning_large_buf() {
        let mut enc = Encoder::new(Compression::Lz4, 1, 64, 8, 1 << 16).expect("encoder");
        let mut wire = Vec::new();

        let small_a = Bytes::from(vec![0xaa; 128]);
        let comp = Bytes::from(b"repetitive-compressible-block-".repeat(40));
        let large_plain: Bytes = {
            let mut state = 0x1234_5678_9abc_def0_u64;
            let mut v = vec![0u8; 3000];
            for b in &mut v {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                *b = state as u8;
            }
            v.into()
        };
        let small_b = Bytes::from(vec![0xbb; 256]);

        let expected = [small_a, comp, large_plain, small_b];
        for (id, payload) in expected.iter().enumerate() {
            let frame = Frame { id: id as u64, payload: payload.clone(), ..Frame::default() };
            enc.encode(&frame, &mut wire).expect("encode");
        }

        let mut buf = BytesMut::with_capacity(64 << 10);
        buf.extend_from_slice(&wire);
        let mut dec = Decoder::new(Codecs::ALL, 1 << 16);
        for (id, want) in expected.iter().enumerate() {
            let (hdr, got) = dec.decode_with_sparse(&mut buf, true).expect("decode").expect("frame");
            assert_eq!(hdr.id, id as u64);
            assert_eq!(&got[..], &want[..]);
            if hdr.codec == Compression::None {
                assert!(BytesMut::from(got).capacity() < 6000, "sparse frame pinned large buffer");
            }
        }
        assert!(buf.is_empty());
    }

    #[test]
    fn entropy_precheck_distinguishes_structured_and_random_payloads() {
        let structured = b"{\"kind\":\"event\",\"node\":\"alpha-1\",\"seq\":12345}".repeat(8);
        assert!(!likely_incompressible(&structured));

        let mut state = 0x2545_f491_4f6c_dd1d_u64;
        let mut random = vec![0u8; 256];
        for b in &mut random {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            *b = state as u8;
        }
        assert!(likely_incompressible(&random));
    }
}
