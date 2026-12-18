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

pub(super) const INLINE_PLAN: usize = 32;
const EMPTY_PLAN_ITEM: (u64, Loc, u8, Address) =
    (0, Loc { lsn: 0, offset: 0, len: 0 }, 0, Address { epoch: 0, seq: 0 });

/// Stack-backed read plan that avoids heap allocation for typical pages (up to 32 frames).
#[expect(clippy::large_enum_variant, reason = "stack-backed inline fast path avoids heap allocation for <= 32 frames")]
pub(super) enum PlanBuf {
    Inline { items: [(u64, Loc, u8, Address); INLINE_PLAN], len: usize },
    Heap(Vec<(u64, Loc, u8, Address)>),
}

impl PlanBuf {
    pub(super) fn new() -> Self {
        Self::Inline { items: [EMPTY_PLAN_ITEM; INLINE_PLAN], len: 0 }
    }

    pub(super) fn is_empty(&self) -> bool {
        match self {
            Self::Inline { len, .. } => *len == 0,
            Self::Heap(v) => v.is_empty(),
        }
    }

    pub(super) fn push(&mut self, item: (u64, Loc, u8, Address)) {
        match self {
            Self::Inline { items, len } if *len < INLINE_PLAN => {
                items[*len] = item;
                *len += 1;
            }
            Self::Inline { items, len } => {
                let mut v = Vec::with_capacity(INLINE_PLAN * 2);
                v.extend_from_slice(&items[..*len]);
                v.push(item);
                *self = Self::Heap(v);
            }
            Self::Heap(v) => v.push(item),
        }
    }

    pub(super) fn as_slice(&self) -> &[(u64, Loc, u8, Address)] {
        match self {
            Self::Inline { items, len } => &items[..*len],
            Self::Heap(v) => v.as_slice(),
        }
    }

    pub(super) fn into_vec(self) -> Vec<(u64, Loc, u8, Address)> {
        match self {
            Self::Inline { items, len } => items[..len].to_vec(),
            Self::Heap(v) => v,
        }
    }
}

/// Stack-formatted segment file name for short log names (avoids per-read `String` allocation).
pub(super) enum SegName {
    Stack { buf: [u8; 96], len: usize },
    Heap(String),
}

impl SegName {
    pub(super) fn new(log: &str, first: u64) -> Self {
        let prefix = log.as_bytes();
        let total = prefix.len() + 21;
        if total <= 96 {
            let mut buf = [0u8; 96];
            buf[..prefix.len()].copy_from_slice(prefix);
            buf[prefix.len()] = b'.';
            let mut n = first;
            for i in (0..20).rev() {
                buf[prefix.len() + 1 + i] = b'0' + (n % 10) as u8;
                n /= 10;
            }
            Self::Stack { buf, len: total }
        } else {
            Self::Heap(segment_name(log, first))
        }
    }

    pub(super) fn as_str(&self) -> &str {
        match self {
            Self::Stack { buf, len } => std::str::from_utf8(&buf[..*len]).expect("ascii digits"),
            Self::Heap(s) => s.as_str(),
        }
    }
}

/// Reads the frames a write copies forward, each run of a segment in one read, and gives each its new LSN.
pub(super) async fn copy_forward(
    files: &dyn Files,
    log: &str,
    buf: &mut BytesMut,
    reads: &[CopyRead],
) -> io::Result<()> {
    if !reads.is_empty() {
        let mut unique_segs: Vec<(u64, SegName)> = Vec::new();
        let mut ranges: Vec<(&str, u64, usize)> = Vec::with_capacity(reads.len());
        for read in reads {
            if !unique_segs.iter().any(|(s, _)| *s == read.from) {
                unique_segs.push((read.from, SegName::new(log, read.from)));
            }
        }
        for read in reads {
            let name = unique_segs.iter().find(|(s, _)| *s == read.from).expect("inserted").1.as_str();
            ranges.push((name, read.offset, read.len as usize));
        }
        let mut raw = BytesMut::new();
        let mut lens = vec![0usize; reads.len()];
        if let Some(res) = files.read_ranges_sync(&ranges, &mut raw, &mut lens) {
            res?;
            let mut pos = 0usize;
            for (read, actual_len) in reads.iter().zip(lens) {
                let slice = &raw[pos..pos + actual_len];
                let len = read.len as usize;
                let frame = Parsed::read(slice).filter(|f| f.len == len).ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "{}: a frame to copy that does not read back at offset {}",
                            segment_name(log, read.from),
                            read.offset
                        ),
                    )
                })?;
                let to = &mut buf[read.at..read.at + frame.len];
                to.copy_from_slice(&slice[..len]);
                to[8..16].copy_from_slice(&read.lsn.to_le_bytes());
                let crc = crc32(&to[8..]);
                to[4..8].copy_from_slice(&crc.to_le_bytes());
                pos += actual_len;
            }
            return Ok(());
        }
    }
    let mut i = 0;
    while i < reads.len() {
        let (segment, start, end, j) = read_run(reads, i, |r| (r.from, r.offset, r.len));
        let source = SegName::new(log, segment);
        let data = files.read_range(source.as_str(), start, (end - start) as usize).await?;
        for read in &reads[i..j] {
            let from = (read.offset - start) as usize;
            let len = read.len as usize;
            let frame = data.get(from..).and_then(Parsed::read).filter(|f| f.len == len).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("{}: a frame to copy that does not read back at offset {}", source.as_str(), read.offset),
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

/// Fast synchronous path for in-memory [`Files`] backends: reads exact frames into one contiguous `BytesMut`
/// without copying inter-frame gaps or allocating per-frame buffers.
pub(super) fn execute_read_plan_sync(
    files: &dyn Files,
    log: &str,
    key: &[u8],
    plan: &[(u64, Loc, u8, Address)],
) -> Option<io::Result<Vec<Entry>>> {
    if plan.is_empty() {
        return Some(Ok(Vec::new()));
    }
    let mut seg_ids = [0u64; 4];
    let mut seg_names: [Option<SegName>; 4] = [None, None, None, None];
    let mut seg_count = 0usize;
    let mut extra_segs: Vec<(u64, SegName)> = Vec::new();
    for &(seg, ..) in plan {
        if seg_ids[..seg_count].contains(&seg) || extra_segs.iter().any(|(s, _)| *s == seg) {
            continue;
        }
        let name = SegName::new(log, seg);
        if seg_count < 4 {
            seg_ids[seg_count] = seg;
            seg_names[seg_count] = Some(name);
            seg_count += 1;
        } else {
            extra_segs.push((seg, name));
        }
    }
    let lookup_name = |seg: u64| -> &str {
        for i in 0..seg_count {
            if seg_ids[i] == seg {
                return seg_names[i].as_ref().expect("present").as_str();
            }
        }
        extra_segs.iter().find(|(s, _)| *s == seg).expect("present").1.as_str()
    };

    let mut out = BytesMut::new();
    let mut inline_lens = [0usize; INLINE_PLAN];
    let mut heap_lens = Vec::new();
    let lens_slice: &mut [usize] = if plan.len() <= INLINE_PLAN {
        let mut ranges = [("", 0u64, 0usize); INLINE_PLAN];
        for (idx, &(seg, loc, ..)) in plan.iter().enumerate() {
            ranges[idx] = (lookup_name(seg), loc.offset, loc.len as usize);
        }
        match files.read_ranges_sync(&ranges[..plan.len()], &mut out, &mut inline_lens[..plan.len()])? {
            Ok(()) => &mut inline_lens[..plan.len()],
            Err(e) => return Some(Err(e)),
        }
    } else {
        let mut ranges = Vec::with_capacity(plan.len());
        for &(seg, loc, ..) in plan {
            ranges.push((lookup_name(seg), loc.offset, loc.len as usize));
        }
        heap_lens.resize(plan.len(), 0);
        match files.read_ranges_sync(&ranges, &mut out, &mut heap_lens)? {
            Ok(()) => &mut heap_lens,
            Err(e) => return Some(Err(e)),
        }
    };

    let data = out.freeze();
    let mut entries = Vec::with_capacity(plan.len());
    let mut pos = 0usize;
    for (&(seg, loc, kind, at), &actual_len) in plan.iter().zip(lens_slice.iter()) {
        let slice = &data[pos..pos + actual_len];
        let frame = match Parsed::read(slice)
            .filter(|f| f.len == loc.len as usize && f.lsn == loc.lsn && f.kind == kind && f.key == key && f.at == at)
        {
            Some(f) => f,
            None => {
                return Some(Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("{}: a frame that does not read back at offset {}", lookup_name(seg), loc.offset),
                )));
            }
        };
        let body = data.slice_ref(frame.body);
        entries.push(match kind {
            CHECKPOINT => Entry::Checkpoint { through: at, state: body },
            _ => Entry::Record { at, body },
        });
        pos += actual_len;
    }
    Some(Ok(entries))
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
    if let Some(res) = execute_read_plan_sync(files, log, key, plan) {
        return res;
    }
    let mut runs = Vec::new();
    let mut i = 0;
    while i < plan.len() {
        let (segment, start, end, j) = read_run(plan, i, |(segment, loc, ..)| (*segment, loc.offset, loc.len));
        runs.push((segment, start, end, i, j));
        i = j;
    }
    let mut entries = Vec::with_capacity(plan.len());
    if runs.len() == 1 {
        let (segment, start, end, i, j) = runs[0];
        let name = SegName::new(log, segment);
        let data = Bytes::from(files.read_range(name.as_str(), start, (end - start) as usize).await?);
        decode_read_run(&data, name.as_str(), start, &plan[i..j], key, &mut entries)?;
        return Ok(entries);
    }
    let mut last_seg: Option<(u64, String)> = None;
    let mut ranges = Vec::with_capacity(runs.len());
    for &(segment, start, end, ..) in &runs {
        let name = if let Some((prev, name)) = &last_seg
            && *prev == segment
        {
            name.clone()
        } else {
            let name = segment_name(log, segment);
            last_seg = Some((segment, name.clone()));
            name
        };
        ranges.push((name, start, (end - start) as usize));
    }
    let buffers = files.read_ranges(ranges).await?;
    for (&(segment, start, _, i, j), data) in runs.iter().zip(buffers) {
        let data = Bytes::from(data);
        let name = SegName::new(log, segment);
        decode_read_run(&data, name.as_str(), start, &plan[i..j], key, &mut entries)?;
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
    let mut s = String::with_capacity(name.len() + 21);
    s.push_str(name);
    s.push('.');
    let mut digits = [b'0'; 20];
    let mut n = first;
    for i in (0..20).rev() {
        digits[i] = b'0' + (n % 10) as u8;
        n /= 10;
    }
    s.push_str(std::str::from_utf8(&digits).expect("ascii digits"));
    s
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
    encode_into_parts(f, lsn, kind, key, at, body, &[]);
}

pub(super) fn encode_into_parts(
    f: &mut BytesMut,
    lsn: u64,
    kind: u8,
    key: &[u8],
    at: Address,
    head: &[u8],
    tail: &[u8],
) {
    let body_len = head.len() + tail.len();
    let start = f.len();
    f.reserve(FRAME + key.len() + body_len);
    f.put_u32_le((AFTER_CRC + key.len() + body_len) as u32);
    f.put_u32_le(0);
    f.put_u64_le(lsn);
    f.put_u8(kind);
    f.put_u16_le(key.len() as u16);
    f.put_u64_le(at.epoch);
    f.put_u64_le(at.seq);
    f.put_slice(key);
    if !head.is_empty() {
        f.put_slice(head);
    }
    if !tail.is_empty() {
        f.put_slice(tail);
    }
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
