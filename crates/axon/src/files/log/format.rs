//! On-disk segment header, frame encoding/decoding, and range-read helpers for [`super::Log`].

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

use bytes::{BufMut, Bytes, BytesMut};

use super::super::{FileFuture, FileOp, Files, crc32};
use super::{Address, Entry, Loc};

pub(super) const MAGIC: &[u8; 4] = b"AXLG";
pub(super) const VERSION: u16 = 1;
pub(super) const ZERO_FILLED: u16 = 1;
/// A segment's header: magic, version, flags, log id, first LSN, created ms, zero-filled length, CRC, zeros.
pub(super) const HEADER: u64 = 64;
/// A frame's bytes besides its key and body: length, CRC, LSN, kind, key length, epoch, seq.
pub(super) const FRAME: usize = 35;
/// What a frame's length counts and its CRC covers, besides its key and body.
pub(super) const AFTER_CRC: usize = FRAME - 8;
/// The longest key or metadata slot name.
pub(super) const MAX_KEY: usize = u16::MAX as usize;
/// Frames of one segment closer than this are read in one read.
pub(super) const READ_GAP: u64 = 64 << 10;
pub(super) const OPEN_READ_CONCURRENCY: usize = 8;

pub(super) const RECORD: u8 = 1;
pub(super) const CHECKPOINT: u8 = 2;
pub(super) const FENCE: u8 = 3;
pub(super) const TRIM: u8 = 4;
pub(super) const REMOVE: u8 = 5;
pub(super) const TRUNCATE: u8 = 6;
pub(super) const META: u8 = 7;

/// Metadata frame `seq` values: `1` stores a slot value (which may be empty), `0` deletes the slot.
pub(super) const META_DELETE: u64 = 0;
pub(super) const META_SET: u64 = 1;

/// Polls a bounded batch of [`FileFuture`] reads concurrently and returns results in exact input order.
/// Completes in one poll when all inner futures are immediately ready (e.g. `MemoryFiles`).
pub(super) struct ReadBatch {
    slots: Vec<ReadSlot>,
}

enum ReadSlot {
    Pending(FileFuture<Vec<u8>>),
    Done(io::Result<Vec<u8>>),
}

impl ReadBatch {
    pub(super) fn new(futures: Vec<FileFuture<Vec<u8>>>) -> Self {
        Self { slots: futures.into_iter().map(ReadSlot::Pending).collect() }
    }
}

impl Future for ReadBatch {
    type Output = Vec<io::Result<Vec<u8>>>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut ready = true;
        for slot in &mut self.slots {
            if let ReadSlot::Pending(fut) = slot {
                match fut.as_mut().poll(cx) {
                    Poll::Ready(out) => *slot = ReadSlot::Done(out),
                    Poll::Pending => ready = false,
                }
            }
        }
        if !ready {
            return Poll::Pending;
        }
        let out = self
            .slots
            .drain(..)
            .map(|slot| match slot {
                ReadSlot::Done(out) => out,
                ReadSlot::Pending(_) => unreachable!("checked all ready"),
            })
            .collect();
        Poll::Ready(out)
    }
}

pub(super) struct CopyRead {
    /// Where the copy goes in the write's bytes.
    pub(super) at: usize,
    /// The segment it is read from.
    pub(super) from: u64,
    pub(super) offset: u64,
    pub(super) len: u32,
    pub(super) lsn: u64,
}

/// The frames from `items[i]` on that one read covers: of one segment, in offset order, each less than `READ_GAP`
/// after the last. Their segment, the read's start and end offsets, and the index after them.
pub(super) fn read_run<T>(items: &[T], i: usize, place: impl Fn(&T) -> (u64, u64, u32)) -> (u64, u64, u64, usize) {
    let (segment, start, len) = place(&items[i]);
    let (mut end, mut j) = (start + u64::from(len), i + 1);
    while let Some((next, offset, len)) = items.get(j).map(&place)
        && next == segment
        && offset >= end
        && offset - end <= READ_GAP
    {
        (end, j) = (offset + u64::from(len), j + 1);
    }
    (segment, start, end, j)
}

/// Reads the frames a write copies forward, each run of a segment in one read, and gives each its new LSN.
pub(super) async fn copy_forward(
    files: &dyn Files,
    log: &str,
    buf: &mut BytesMut,
    reads: &[CopyRead],
) -> io::Result<()> {
    let mut i = 0;
    while i < reads.len() {
        let (segment, start, end, j) = read_run(reads, i, |r| (r.from, r.offset, r.len));
        let source = segment_name(log, segment);
        let data = files.read_range(&source, start, (end - start) as usize).await?;
        for read in &reads[i..j] {
            let from = (read.offset - start) as usize;
            let len = read.len as usize;
            let frame = data.get(from..).and_then(Parsed::read).filter(|f| f.len == len).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("{source}: a frame to copy that does not read back at offset {}", read.offset),
                )
            })?;
            let to = &mut buf[read.at..read.at + frame.len];
            to.copy_from_slice(&data[from..from + len]);
            to[8..16].copy_from_slice(&read.lsn.to_le_bytes());
            let crc = crc32(&to[8..]);
            to[4..8].copy_from_slice(&crc.to_le_bytes());
        }
        i = j;
    }
    Ok(())
}

/// Executes a planned list of `(segment, loc, kind, at)` frame reads against `files`.
pub(super) async fn execute_read_plan(
    files: &dyn Files,
    log: &str,
    key: &Bytes,
    plan: &[(u64, Loc, u8, Address)],
) -> io::Result<Vec<Entry>> {
    if plan.is_empty() {
        return Ok(Vec::new());
    }
    let mut runs = Vec::new();
    let mut i = 0;
    while i < plan.len() {
        let (segment, start, end, j) = read_run(plan, i, |(segment, loc, ..)| (*segment, loc.offset, loc.len));
        runs.push((segment, start, end, i, j));
        i = j;
    }
    let mut entries = Vec::with_capacity(plan.len());
    let mut last_seg: Option<(u64, String)> = None;
    let mut seg_name = |segment: u64| -> String {
        if let Some((prev, name)) = &last_seg
            && *prev == segment
        {
            return name.clone();
        }
        let name = segment_name(log, segment);
        last_seg = Some((segment, name.clone()));
        name
    };
    if runs.len() == 1 {
        let (segment, start, end, i, j) = runs[0];
        let name = seg_name(segment);
        let data = Bytes::from(files.read_range(&name, start, (end - start) as usize).await?);
        decode_read_run(&data, &name, start, &plan[i..j], key, &mut entries)?;
        return Ok(entries);
    }
    let mut ranges = Vec::with_capacity(runs.len());
    let mut names = Vec::with_capacity(runs.len());
    for &(segment, start, end, ..) in &runs {
        let name = seg_name(segment);
        ranges.push((name.clone(), start, (end - start) as usize));
        names.push(name);
    }
    let buffers = files.read_ranges(ranges).await?;
    for ((&(_, start, _, i, j), name), data) in runs.iter().zip(names).zip(buffers) {
        let data = Bytes::from(data);
        decode_read_run(&data, &name, start, &plan[i..j], key, &mut entries)?;
    }
    Ok(entries)
}

pub(super) fn decode_read_run(
    data: &Bytes,
    name: &str,
    start: u64,
    items: &[(u64, Loc, u8, Address)],
    key: &Bytes,
    entries: &mut Vec<Entry>,
) -> io::Result<()> {
    for (_, loc, kind, at) in items {
        let offset = (loc.offset - start) as usize;
        let frame = data
            .get(offset..)
            .and_then(Parsed::read)
            .filter(|f| f.len == loc.len as usize && f.lsn == loc.lsn && f.kind == *kind)
            .filter(|f| f.key == key && f.at == *at)
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("{name}: a frame that does not read back at offset {}", loc.offset),
                )
            })?;
        let body = data.slice_ref(frame.body);
        entries.push(match *kind {
            CHECKPOINT => Entry::Checkpoint { through: *at, state: body },
            _ => Entry::Record { at: *at, body },
        });
    }
    Ok(())
}

/// Where the last non-zero byte after `from` ends.
pub(super) fn data_end(data: &[u8], from: usize) -> Option<usize> {
    let slice = data.get(from..)?;
    let mut end = slice.len();
    while end >= 8 {
        if slice[end - 8..end] != [0u8; 8] {
            break;
        }
        end -= 8;
    }
    while end > 0 && slice[end - 1] == 0 {
        end -= 1;
    }
    (end > 0).then_some(from + end)
}

pub(super) fn segment_name(name: &str, first: u64) -> String {
    format!("{name}.{first:020}")
}

pub(super) fn segment_first(name: &str, file: &str) -> Option<u64> {
    let digits = file.strip_prefix(name)?.strip_prefix('.')?;
    (digits.len() == 20 && digits.bytes().all(|b| b.is_ascii_digit())).then(|| digits.parse().ok()).flatten()
}

pub(super) struct Header {
    pub(super) id: u64,
    pub(super) first: u64,
    pub(super) created_ms: u64,
    pub(super) size: u64,
}

impl Header {
    pub(super) fn bytes(&self) -> [u8; HEADER as usize] {
        let mut h = [0u8; HEADER as usize];
        h[0..4].copy_from_slice(MAGIC);
        h[4..6].copy_from_slice(&VERSION.to_le_bytes());
        h[6..8].copy_from_slice(&if self.size > 0 { ZERO_FILLED } else { 0 }.to_le_bytes());
        h[8..16].copy_from_slice(&self.id.to_le_bytes());
        h[16..24].copy_from_slice(&self.first.to_le_bytes());
        h[24..32].copy_from_slice(&self.created_ms.to_le_bytes());
        h[32..40].copy_from_slice(&self.size.to_le_bytes());
        let crc = crc32(&h[..40]);
        h[40..44].copy_from_slice(&crc.to_le_bytes());
        h
    }

    pub(super) fn parse(data: &[u8]) -> Option<Header> {
        let h = data.get(..HEADER as usize)?;
        let flags = u16::from_le_bytes(h[6..8].try_into().ok()?);
        let header = Header { id: le64(h, 8)?, first: le64(h, 16)?, created_ms: le64(h, 24)?, size: le64(h, 32)? };
        let ok = &h[0..4] == MAGIC
            && u16::from_le_bytes(h[4..6].try_into().ok()?) == VERSION
            && u32::from_le_bytes(h[40..44].try_into().ok()?) == crc32(&h[..40])
            && flags == if header.size > 0 { ZERO_FILLED } else { 0 }
            && (header.size == 0 || header.size >= HEADER)
            && header.id != 0;
        ok.then_some(header)
    }
}

pub(super) fn le64(data: &[u8], at: usize) -> Option<u64> {
    Some(u64::from_le_bytes(data.get(at..at + 8)?.try_into().ok()?))
}

pub(super) fn encode_into(f: &mut BytesMut, lsn: u64, kind: u8, key: &[u8], at: Address, body: &[u8]) {
    let start = f.len();
    f.reserve(FRAME + key.len() + body.len());
    f.put_u32_le((AFTER_CRC + key.len() + body.len()) as u32);
    f.put_u32_le(0);
    f.put_u64_le(lsn);
    f.put_u8(kind);
    f.put_u16_le(key.len() as u16);
    f.put_u64_le(at.epoch);
    f.put_u64_le(at.seq);
    f.put_slice(key);
    f.put_slice(body);
    let crc = crc32(&f[start + 8..]);
    f[start + 4..start + 8].copy_from_slice(&crc.to_le_bytes());
}

#[cfg(test)]
pub(super) fn encode(lsn: u64, kind: u8, key: &[u8], at: Address, body: &[u8]) -> Bytes {
    let mut f = BytesMut::with_capacity(FRAME + key.len() + body.len());
    encode_into(&mut f, lsn, kind, key, at, body);
    f.freeze()
}

/// A frame that reads back: its length in range, its CRC, a known kind and the body that kind has.
pub(super) struct Parsed<'a> {
    pub(super) len: usize,
    pub(super) lsn: u64,
    pub(super) kind: u8,
    pub(super) key: &'a [u8],
    pub(super) at: Address,
    pub(super) body: &'a [u8],
}

impl<'a> Parsed<'a> {
    pub(super) fn read(data: &'a [u8]) -> Option<Self> {
        let n = u32::from_le_bytes(data.get(0..4)?.try_into().ok()?) as usize;
        let rest = data.get(8..8usize.checked_add(n)?).filter(|_| n >= AFTER_CRC)?;
        if u32::from_le_bytes(data[4..8].try_into().ok()?) != crc32(rest) {
            return None;
        }
        let (kind, key_len) = (rest[8], usize::from(u16::from_le_bytes(rest[9..11].try_into().ok()?)));
        let at = Address { epoch: le64(rest, 11)?, seq: le64(rest, 19)? };
        let key = rest.get(AFTER_CRC..AFTER_CRC + key_len)?;
        let body = &rest[AFTER_CRC + key_len..];
        let known = match kind {
            RECORD | CHECKPOINT => true,
            FENCE => at.seq == 0 && body.is_empty(),
            TRIM | TRUNCATE => body.is_empty(),
            REMOVE => body.len() == 8,
            META => at.epoch == 0 && (at.seq == META_SET || (at.seq == META_DELETE && body.is_empty())),
            _ => false,
        };
        known.then_some(Parsed { len: 8 + n, lsn: le64(rest, 0)?, kind, key, at, body })
    }

    pub(super) fn fence(&self) -> u64 {
        if self.kind == REMOVE { le64(self.body, 0).unwrap_or(0) } else { 0 }
    }
}

/// Unused helper import check avoidance.
#[allow(dead_code)]
fn _assert_op(_: &FileOp) {}
