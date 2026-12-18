//! The frames stream nodes exchange. Decoding is bounds-checked: bodies come from peers.

use std::sync::Arc;

#[cfg(test)]
use bytes::BufMut;
use bytes::{Buf, Bytes, BytesMut};

use crate::core::{Answer, Interest, Item, MAX_PATH, Push, PushAnswer, Status, Want};
use crate::hub::{EndReason, ResetReason, StartPosition};
use crate::recovery::{Cursor, Payload, SequencedBatch, Snapshot, StreamKey};

pub const INTEREST: u8 = 1;
pub const PUSH: u8 = 2;
pub const ADVERT: u8 = 3;

/// The first byte of an interest's reply: the answers follow, or the interest was refused, or it was built on a
/// revision the parent does not hold.
pub(crate) const ANSWERS: u8 = 0;
pub(crate) const REFUSED: u8 = 1;
pub(crate) const OUT_OF_SYNC: u8 = 2;

const RESETS: [ResetReason; 6] = [
    ResetReason::GenerationChanged,
    ResetReason::SlowConsumer,
    ResetReason::HistoryUnavailable,
    ResetReason::Gap,
    ResetReason::InvalidRecovery,
    ResetReason::GlobalCapacity,
];
const ENDS: [EndReason; 7] = [
    EndReason::Unsubscribed,
    EndReason::SessionReplaced,
    EndReason::SessionExpired,
    EndReason::Revoked,
    EndReason::SlowConsumer,
    EndReason::StreamClosed,
    EndReason::UpstreamLost,
];
/// `Loop` is a child's own verdict and is refused from a peer.
const STATUS: [Status; 7] = [
    Status::Ok,
    Status::Forbidden,
    Status::UnknownStream,
    Status::HistoryUnavailable,
    Status::GenerationMismatch,
    Status::Unavailable,
    Status::LimitExceeded,
];

#[inline]
fn key_wire_len(key: &StreamKey) -> usize {
    4 + key.namespace().len() + key.name().len()
}

#[inline]
fn put_u16(out: &mut Vec<u8>, v: u16) {
    out.extend_from_slice(&v.to_be_bytes());
}

#[inline]
fn put_u32(out: &mut Vec<u8>, v: u32) {
    out.extend_from_slice(&v.to_be_bytes());
}

#[inline]
fn put_u64(out: &mut Vec<u8>, v: u64) {
    out.extend_from_slice(&v.to_be_bytes());
}

#[inline]
fn put_key(out: &mut Vec<u8>, key: &StreamKey) {
    put_str(out, key.namespace());
    put_str(out, key.name());
}

#[inline]
fn put_str(out: &mut Vec<u8>, text: &str) {
    put_u16(out, text.len() as u16);
    out.extend_from_slice(text.as_bytes());
}

#[inline]
fn put_cursor(out: &mut Vec<u8>, cursor: Cursor) {
    let mut buf = [0u8; 16];
    buf[..8].copy_from_slice(&cursor.generation.to_be_bytes());
    buf[8..16].copy_from_slice(&cursor.sequence.to_be_bytes());
    out.extend_from_slice(&buf);
}

struct Reader<'a> {
    buf: &'a [u8],
}

impl<'a> Reader<'a> {
    #[inline]
    fn new(buf: &'a [u8]) -> Self {
        Self { buf }
    }

    #[inline]
    fn remaining(&self) -> usize {
        self.buf.len()
    }

    #[inline]
    fn get_u8(&mut self) -> Option<u8> {
        let (&b, rest) = self.buf.split_first()?;
        self.buf = rest;
        Some(b)
    }

    #[inline]
    fn get_u16(&mut self) -> Option<u16> {
        let (chunk, rest) = self.buf.split_first_chunk::<2>()?;
        self.buf = rest;
        Some(u16::from_be_bytes(*chunk))
    }

    #[inline]
    fn get_u32(&mut self) -> Option<u32> {
        let (chunk, rest) = self.buf.split_first_chunk::<4>()?;
        self.buf = rest;
        Some(u32::from_be_bytes(*chunk))
    }

    #[inline]
    fn get_u64(&mut self) -> Option<u64> {
        let (chunk, rest) = self.buf.split_first_chunk::<8>()?;
        self.buf = rest;
        Some(u64::from_be_bytes(*chunk))
    }

    #[inline]
    fn get_slice(&mut self, len: usize) -> Option<&'a [u8]> {
        let (head, rest) = self.buf.split_at_checked(len)?;
        self.buf = rest;
        Some(head)
    }

    #[inline]
    fn get_str_bytes(&mut self) -> Option<&'a [u8]> {
        let len = self.get_u16()? as usize;
        self.get_slice(len)
    }

    #[inline]
    fn get_str(&mut self) -> Option<Arc<str>> {
        let raw = self.get_str_bytes()?;
        std::str::from_utf8(raw).ok().map(Arc::from)
    }

    #[inline]
    fn get_cursor(&mut self) -> Option<Cursor> {
        let (chunk, rest) = self.buf.split_first_chunk::<16>()?;
        self.buf = rest;
        let generation =
            u64::from_be_bytes([chunk[0], chunk[1], chunk[2], chunk[3], chunk[4], chunk[5], chunk[6], chunk[7]]);
        let sequence =
            u64::from_be_bytes([chunk[8], chunk[9], chunk[10], chunk[11], chunk[12], chunk[13], chunk[14], chunk[15]]);
        Some(Cursor { generation, sequence })
    }
}

#[inline]
fn key_slot(ns: &[u8], name: &[u8], mask: usize) -> usize {
    let mut h = ((ns.len() as u32) << 8) ^ (name.len() as u32);
    if let Some(&b) = name.last() {
        h = h.wrapping_mul(31).wrapping_add(u32::from(b));
    }
    if name.len() >= 2 {
        h = h.wrapping_mul(31).wrapping_add(u32::from(name[name.len() - 2]));
    }
    if name.len() >= 3 {
        h = h.wrapping_mul(31).wrapping_add(u32::from(name[name.len() - 3]));
    }
    if let Some(&b) = ns.last() {
        h = h.wrapping_mul(31).wrapping_add(u32::from(b));
    }
    ((h.wrapping_mul(0x9e37_79b1)) >> 25) as usize & mask
}

/// Per-frame compact namespace hash + key dedup cache for `decode_interest`.
struct NsCache {
    ns_entries: [([u8; 24], u8, u64); 8],
    ns_len: usize,
    /// Direct-mapped index into `wants` (offset +2; 0 = whole.0, 1 = whole.1, u16::MAX = empty).
    key_slots: [u16; 64],
}

impl NsCache {
    #[inline]
    fn new() -> Self {
        Self { ns_entries: [([0u8; 24], 0, 0); 8], ns_len: 0, key_slots: [u16::MAX; 64] }
    }

    #[inline]
    fn get_ns_acc(&mut self, ns_raw: &[u8]) -> Option<u64> {
        for &(ref buf, len, acc) in &self.ns_entries[..self.ns_len] {
            if &buf[..usize::from(len)] == ns_raw {
                return Some(acc);
            }
        }
        let _ = std::str::from_utf8(ns_raw).ok()?;
        let acc = StreamKey::hash_ns(ns_raw);
        if ns_raw.len() <= 24 && self.ns_len < self.ns_entries.len() {
            let mut buf = [0u8; 24];
            buf[..ns_raw.len()].copy_from_slice(ns_raw);
            self.ns_entries[self.ns_len] = (buf, ns_raw.len() as u8, acc);
            self.ns_len += 1;
        }
        Some(acc)
    }

    #[inline]
    fn get_key_with_dedup(
        &mut self,
        r: &mut Reader<'_>,
        whole: &Option<(Option<StreamKey>, Option<StreamKey>)>,
        wants: &[Want],
        register_id: Option<u16>,
    ) -> Option<StreamKey> {
        let ns_raw = r.get_str_bytes()?;
        let name_raw = r.get_str_bytes()?;
        let slot = key_slot(ns_raw, name_raw, 63);
        let prev = self.key_slots[slot];
        if prev != u16::MAX {
            let existing: Option<&StreamKey> = match prev {
                0 => whole.as_ref().and_then(|(from, _)| from.as_ref()),
                1 => whole.as_ref().and_then(|(_, to)| to.as_ref()),
                idx => wants.get((idx - 2) as usize).map(|w| &w.key),
            };
            if let Some(cached) = existing
                && cached.namespace().as_bytes() == ns_raw
                && cached.name().as_bytes() == name_raw
            {
                return Some(cached.clone());
            }
        }
        let acc = self.get_ns_acc(ns_raw)?;
        let key = StreamKey::from_raw_hashed(ns_raw, name_raw, acc)?;
        if let Some(id) = register_id {
            self.key_slots[slot] = id;
        }
        Some(key)
    }
}

/// Zero-drop per-frame key/namespace index table referencing already-decoded push items.
struct PushKeyIndex {
    key_slots: [u16; 64],
    ns_slots: [(u16, u64); 8],
    ns_len: usize,
}

impl PushKeyIndex {
    #[inline]
    fn new() -> Self {
        Self { key_slots: [u16::MAX; 64], ns_slots: [(0, 0); 8], ns_len: 0 }
    }

    #[inline]
    fn get_key(&mut self, r: &mut Reader<'_>, items: &[(StreamKey, u32, Item)]) -> Option<StreamKey> {
        let ns_raw = r.get_str_bytes()?;
        let name_raw = r.get_str_bytes()?;
        let idx = key_slot(ns_raw, name_raw, 63);
        let prev = self.key_slots[idx] as usize;
        if let Some((cached, _, _)) = items.get(prev)
            && cached.namespace().as_bytes() == ns_raw
            && cached.name().as_bytes() == name_raw
        {
            return Some(cached.clone());
        }
        let next_idx = items.len();
        for &(item_idx, acc) in &self.ns_slots[..self.ns_len] {
            if items[item_idx as usize].0.namespace().as_bytes() == ns_raw {
                let key = StreamKey::from_raw_hashed(ns_raw, name_raw, acc)?;
                if next_idx < usize::from(u16::MAX) {
                    self.key_slots[idx] = next_idx as u16;
                }
                return Some(key);
            }
        }
        let _ = std::str::from_utf8(ns_raw).ok()?;
        let acc = StreamKey::hash_ns(ns_raw);
        let key = StreamKey::from_raw_hashed(ns_raw, name_raw, acc)?;
        if next_idx < usize::from(u16::MAX) {
            self.key_slots[idx] = next_idx as u16;
            if self.ns_len < self.ns_slots.len() {
                self.ns_slots[self.ns_len] = (next_idx as u16, acc);
                self.ns_len += 1;
            }
        }
        Some(key)
    }
}

/// Small open-addressed per-frame string cache for repeated node names in path tables.
struct StrCache {
    entries: [Option<Arc<str>>; 16],
    len: usize,
}

impl StrCache {
    fn new() -> Self {
        Self { entries: [const { None }; 16], len: 0 }
    }

    #[inline]
    fn slot(raw: &[u8]) -> usize {
        let mut h = raw.len();
        if let Some(&b) = raw.first() {
            h ^= usize::from(b).wrapping_mul(13);
        }
        if let Some(&b) = raw.last() {
            h ^= usize::from(b).wrapping_mul(31);
        }
        h & 15
    }

    #[inline]
    fn get_str(&mut self, r: &mut Reader<'_>) -> Option<Arc<str>> {
        let raw = r.get_str_bytes()?;
        let start = Self::slot(raw);
        for step in 0..16 {
            let idx = (start + step) & 15;
            match &self.entries[idx] {
                Some(s) if s.as_bytes() == raw => return Some(s.clone()),
                Some(_) => continue,
                None => {
                    let s: Arc<str> = std::str::from_utf8(raw).ok()?.into();
                    if self.len < 14 {
                        self.entries[idx] = Some(s.clone());
                        self.len += 1;
                    }
                    return Some(s);
                }
            }
        }
        std::str::from_utf8(raw).ok().map(Arc::from)
    }
}

/// Bytes of an interest before its bounds, wants and drops.
pub const INTEREST_HEADER: usize = 26;

/// Bytes of a want, drop or bound of an interest besides its key's names.
pub const WANT_HEADER: usize = 25;

/// An upper bound on one encoded want, drop or bound of an interest.
pub fn want_len(key: &StreamKey) -> usize {
    WANT_HEADER + key.namespace().len() + key.name().len()
}

pub fn encode_interest(interest: &Interest) -> Bytes {
    let bounds = interest.whole.as_ref().map(|(from, to)| [from, to]);
    let mut exact = INTEREST_HEADER;
    for key in bounds.into_iter().flatten().flatten() {
        exact += key_wire_len(key);
    }
    for want in &interest.wants {
        exact += key_wire_len(&want.key) + 5;
        if matches!(want.start, StartPosition::After(_) | StartPosition::FollowAfter(_)) {
            exact += 16;
        }
    }
    for key in &interest.drops {
        exact += key_wire_len(key);
    }
    let mut out = Vec::with_capacity(exact);
    out.push(INTEREST);
    put_u64(&mut out, interest.revision);
    put_u64(&mut out, interest.base);
    let flag = |i: usize| bounds.is_some_and(|b| b[i].is_some()) as u8;
    out.push(bounds.is_some() as u8 | flag(0) << 1 | flag(1) << 2);
    for key in bounds.into_iter().flatten().flatten() {
        put_key(&mut out, key);
    }
    put_u32(&mut out, interest.wants.len() as u32);
    for want in &interest.wants {
        put_key(&mut out, &want.key);
        put_u32(&mut out, want.epoch);
        let snapshot = if want.snapshot { 0x80 } else { 0 };
        match want.start {
            // `SnapshotThenLive` is never asked of a parent: `snapshot` is.
            StartPosition::Live | StartPosition::SnapshotThenLive => out.push(snapshot),
            // Wants are asked `upstream`: a `FollowAfter` never reaches the wire, and would be its `After`.
            StartPosition::After(after) | StartPosition::FollowAfter(after) => {
                out.push(snapshot | 1);
                put_cursor(&mut out, after);
            }
            StartPosition::First => out.push(snapshot | 2),
        }
    }
    put_u32(&mut out, interest.drops.len() as u32);
    interest.drops.iter().for_each(|key| put_key(&mut out, key));
    Bytes::from(out)
}

pub fn decode_interest(body: &mut Bytes) -> Option<Interest> {
    let orig_len = body.len();
    let mut r = Reader::new(body);
    let (revision, base, flags) = (r.get_u64()?, r.get_u64()?, r.get_u8()?);
    if flags > 7 || (flags & 1 == 0 && flags != 0) {
        return None;
    }
    let mut ns_cache = NsCache::new();
    let mut whole: Option<(Option<StreamKey>, Option<StreamKey>)> = None;
    if flags & 1 != 0 {
        let from = if flags & 2 != 0 { Some(ns_cache.get_key_with_dedup(&mut r, &whole, &[], Some(0))?) } else { None };
        whole = Some((from, None));
        if flags & 4 != 0 {
            let to = ns_cache.get_key_with_dedup(&mut r, &whole, &[], Some(1))?;
            if let Some((_, slot_to)) = &mut whole {
                *slot_to = Some(to);
            }
        }
    }
    let count = r.get_u32()? as usize;
    let mut wants = Vec::with_capacity(count.min(4096).min(r.remaining() / 9));
    for i in 0..count {
        let reg = (i + 2 < usize::from(u16::MAX)).then_some((i + 2) as u16);
        let key = ns_cache.get_key_with_dedup(&mut r, &whole, &wants, reg)?;
        let (epoch, start) = (r.get_u32()?, r.get_u8()?);
        let snapshot = start & 0x80 != 0;
        let start = match start & 0x7f {
            0 => StartPosition::Live,
            1 => StartPosition::After(r.get_cursor()?),
            2 => StartPosition::First,
            _ => return None,
        };
        wants.push(Want { key, epoch, start, snapshot });
    }
    let count = r.get_u32()? as usize;
    let mut drops = Vec::with_capacity(count.min(4096).min(r.remaining() / 4));
    for _ in 0..count {
        drops.push(ns_cache.get_key_with_dedup(&mut r, &whole, &wants, None)?);
    }
    let consumed = orig_len - r.remaining();
    body.advance(consumed);
    Some(Interest { revision, base, whole, wants, drops })
}

#[inline]
fn path_eq(a: &[Arc<str>], b: &[Arc<str>]) -> bool {
    a.len() == b.len() && a.iter().zip(b).all(|(x, y)| Arc::ptr_eq(x, y) || x == y)
}

/// Each distinct `(path, origin, origin_epoch)` once, then a status and a path index per answer: streams from one parent share a path.
pub fn encode_answers(answers: &[Answer]) -> Bytes {
    let mut inline_paths: [(&[Arc<str>], bool, u64); 16] = [(&[], false, 0); 16];
    let mut inline_len = 0usize;
    let mut extra_paths: Vec<(&[Arc<str>], bool, u64)> = Vec::new();
    let mut paths_bytes = 0usize;
    let mut inline_idx = [0u16; 64];
    let mut extra_idx: Vec<u16> =
        if answers.len() > inline_idx.len() { Vec::with_capacity(answers.len()) } else { Vec::new() };
    for (i, answer) in answers.iter().enumerate() {
        let entry = (&answer.path[..], answer.origin, answer.origin_epoch);
        let found = inline_paths[..inline_len]
            .iter()
            .position(|&(p, o, e)| o == entry.1 && e == entry.2 && path_eq(p, entry.0))
            .or_else(|| {
                extra_paths
                    .iter()
                    .position(|&(p, o, e)| o == entry.1 && e == entry.2 && path_eq(p, entry.0))
                    .map(|j| inline_len + j)
            });
        let index = found.unwrap_or_else(|| {
            paths_bytes += path_len_with_epoch(entry.0, entry.2);
            if inline_len < inline_paths.len() {
                let idx = inline_len;
                inline_paths[idx] = entry;
                inline_len += 1;
                idx
            } else {
                let idx = inline_len + extra_paths.len();
                extra_paths.push(entry);
                idx
            }
        }) as u16;
        if answers.len() <= inline_idx.len() {
            inline_idx[i] = index;
        } else {
            extra_idx.push(index);
        }
    }
    let total_paths = inline_len + extra_paths.len();
    let mut out = Vec::with_capacity(2 + paths_bytes + answers.len() * 3);
    put_u16(&mut out, total_paths as u16);
    for &(path, origin, origin_epoch) in &inline_paths[..inline_len] {
        put_path(&mut out, path, origin, origin_epoch);
    }
    for (path, origin, origin_epoch) in extra_paths {
        put_path(&mut out, path, origin, origin_epoch);
    }
    let indices: &[u16] = if answers.len() <= inline_idx.len() { &inline_idx[..answers.len()] } else { &extra_idx };
    for (answer, &index) in answers.iter().zip(indices) {
        let [hi, lo] = index.to_be_bytes();
        out.extend_from_slice(&[answer.status as u8, hi, lo]);
    }
    Bytes::from(out)
}

/// The encoded length of a path with `origin_epoch == 0`.
pub fn path_len(path: &[Arc<str>]) -> usize {
    1 + path.iter().map(|node| 2 + node.len()).sum::<usize>()
}

/// The encoded length of a path carrying an optional non-zero `origin_epoch`.
pub fn path_len_with_epoch(path: &[Arc<str>], origin_epoch: u64) -> usize {
    path_len(path) + if origin_epoch != 0 { 8 } else { 0 }
}

fn put_path(out: &mut Vec<u8>, path: &[Arc<str>], origin: bool, origin_epoch: u64) {
    let flag = (if origin { 0x80 } else { 0 }) | (if origin_epoch != 0 { 0x40 } else { 0 });
    out.push(flag | (path.len() as u8));
    path.iter().for_each(|node| put_str(out, node));
    if origin_epoch != 0 {
        put_u64(out, origin_epoch);
    }
}

type DecodedPath = (Vec<Arc<str>>, bool, u64);

fn get_path(r: &mut Reader<'_>, str_cache: Option<&mut StrCache>) -> Option<DecodedPath> {
    let raw = r.get_u8()?;
    let origin = (raw & 0x80) != 0;
    let has_epoch = (raw & 0x40) != 0;
    let hops = (raw & 0x3f) as usize;
    if hops > MAX_PATH || (origin && hops == 0) {
        return None;
    }
    let mut path = Vec::with_capacity(hops);
    match str_cache {
        Some(cache) => {
            for _ in 0..hops {
                path.push(cache.get_str(r)?);
            }
        }
        None => {
            for _ in 0..hops {
                path.push(r.get_str()?);
            }
        }
    }
    let origin_epoch = if has_epoch { r.get_u64()? } else { 0 };
    Some((path, origin, origin_epoch))
}

pub fn decode_answers(body: &mut Bytes) -> Option<Vec<Answer>> {
    let orig_len = body.len();
    let mut r = Reader::new(body);
    let path_count = r.get_u16()? as usize;
    let mut str_cache = StrCache::new();
    if path_count <= 16 {
        let mut paths: [Option<DecodedPath>; 16] = [const { None }; 16];
        for slot in &mut paths[..path_count] {
            *slot = Some(get_path(&mut r, Some(&mut str_cache))?);
        }
        let (chunks, rem) = r.buf.as_chunks::<3>();
        if !rem.is_empty() {
            return None;
        }
        let mut uses = [0u32; 16];
        for &[status, hi, lo] in chunks {
            if (status as usize) >= STATUS.len() {
                return None;
            }
            let index = u16::from_be_bytes([hi, lo]) as usize;
            if index >= path_count {
                return None;
            }
            uses[index] += 1;
        }
        let mut answers = Vec::with_capacity(chunks.len());
        for &[status, hi, lo] in chunks {
            let status = STATUS[status as usize];
            let index = u16::from_be_bytes([hi, lo]) as usize;
            uses[index] -= 1;
            let (path, origin, origin_epoch) = if uses[index] == 0 {
                paths[index].take().expect("last use takes path")
            } else {
                let (path_ref, origin, origin_epoch) = paths[index].as_ref().expect("path present");
                let path = if path_ref.is_empty() { Vec::new() } else { path_ref.clone() };
                (path, *origin, *origin_epoch)
            };
            answers.push(Answer { status, path, origin, origin_epoch });
        }
        body.advance(orig_len);
        return Some(answers);
    }
    let mut paths = Vec::with_capacity(path_count.min(r.remaining()));
    for _ in 0..path_count {
        paths.push(get_path(&mut r, Some(&mut str_cache))?);
    }
    let (chunks, rem) = r.buf.as_chunks::<3>();
    if !rem.is_empty() {
        return None;
    }
    let mut answers = Vec::with_capacity(chunks.len());
    for &[status, hi, lo] in chunks {
        let status = *STATUS.get(status as usize)?;
        let index = u16::from_be_bytes([hi, lo]) as usize;
        let (path_ref, origin, origin_epoch) = paths.get(index)?;
        let path = if path_ref.is_empty() { Vec::new() } else { path_ref.clone() };
        answers.push(Answer { status, path, origin: *origin, origin_epoch: *origin_epoch });
    }
    body.advance(orig_len);
    Some(answers)
}

/// Bytes before the first item of a push: its kind, channel, seq and item count.
pub const PUSH_HEADER: usize = 21;

/// Bytes of a push item besides its key's names, its payload and each record's length.
pub const ITEM_FIXED: usize = 54;

/// An upper bound on one encoded push item carrying `bytes` in `records`; exact for a traced batch.
pub fn item_len(key: &StreamKey, bytes: usize, records: usize) -> usize {
    ITEM_FIXED + key.namespace().len() + key.name().len() + bytes + 4 * records
}

pub(crate) fn exact_push_len(push: &Push) -> usize {
    let mut total = PUSH_HEADER;
    for (key, _, item) in &push.items {
        total += key_wire_len(key) + 5;
        total += match item {
            Item::Ready(_) => 16,
            Item::Batch(batch) => {
                let trace_len = if batch.trace().is_some() { axon::TraceContext::WIRE_LEN } else { 0 };
                trace_len + 16 + 4 + 4 * batch.len() + batch.bytes()
            }
            Item::Snapshot(snapshot) => 16 + 4 + snapshot.bytes(),
            Item::CaughtUp => 0,
            Item::Reset(_) | Item::End(_) => 1,
            Item::Path { path, origin_epoch, .. } => path_len_with_epoch(path, *origin_epoch),
        };
    }
    total
}

/// Encodes an origin-epoch advertisement sent when a node opens a continuing stream with `origin_epoch > 0`.
pub fn encode_advert(key: &StreamKey, origin_epoch: u64, origin_node: &str) -> Bytes {
    let mut out = Vec::with_capacity(1 + key_wire_len(key) + 8 + 2 + origin_node.len());
    out.push(ADVERT);
    put_key(&mut out, key);
    put_u64(&mut out, origin_epoch);
    put_str(&mut out, origin_node);
    Bytes::from(out)
}

/// Decodes an origin-epoch advertisement after the kind byte.
pub fn decode_advert(body: &mut Bytes) -> Option<(StreamKey, u64, Arc<str>)> {
    let orig_len = body.len();
    let mut r = Reader::new(body);
    let ns_raw = r.get_str_bytes()?;
    let name_raw = r.get_str_bytes()?;
    let _ = std::str::from_utf8(ns_raw).ok()?;
    let ns_acc = StreamKey::hash_ns(ns_raw);
    let key = StreamKey::from_raw_hashed(ns_raw, name_raw, ns_acc)?;
    let origin_epoch = r.get_u64()?;
    let origin_node = r.get_str()?;
    if r.remaining() != 0 {
        return None;
    }
    body.advance(orig_len);
    Some((key, origin_epoch, origin_node))
}

/// Push `seq` of `channel`, both numbered from 1.
pub fn encode_push(channel: u64, seq: u64, push: &Push) -> Bytes {
    encode_push_with_len(channel, seq, push, exact_push_len(push))
}

/// `exact_len` is [`exact_push_len`] of `push`, which the channel's window counts before the push is encoded.
pub(crate) fn encode_push_with_len(channel: u64, seq: u64, push: &Push, exact_len: usize) -> Bytes {
    let mut out = BytesMut::with_capacity(exact_len);
    encode_push_into(channel, seq, push, exact_len, &mut out)
}

/// Encodes `push` into `out` and splits off the encoded slice, letting callers reclaim `out`'s
/// backing pages once transport writes finish instead of hitting `mmap`/`munmap` on large pushes.
pub(crate) fn encode_push_into(channel: u64, seq: u64, push: &Push, exact_len: usize, out: &mut BytesMut) -> Bytes {
    use bytes::BufMut;
    out.reserve(exact_len);
    let start_len = out.len();
    out.put_u8(PUSH);
    out.put_u64(channel);
    out.put_u64(seq);
    out.put_u32(push.items.len() as u32);
    for (key, epoch, item) in &push.items {
        let (ns, name) = (key.namespace().as_bytes(), key.name().as_bytes());
        out.put_u16(ns.len() as u16);
        out.put_slice(ns);
        out.put_u16(name.len() as u16);
        out.put_slice(name);
        out.put_u32(*epoch);
        match item {
            Item::Ready(start) => {
                out.put_u8(0);
                out.put_u64(start.generation);
                out.put_u64(start.sequence);
            }
            Item::Batch(batch) => {
                match batch.trace() {
                    Some(trace) => {
                        out.put_u8(5);
                        out.put_slice(&trace.to_bytes());
                    }
                    None => out.put_u8(1),
                }
                out.put_u64(batch.generation());
                out.put_u64(batch.first());
                let records = batch.records();
                out.put_u32(records.len() as u32);
                for record in records {
                    out.put_u32(record.len() as u32);
                    out.put_slice(record);
                }
            }
            Item::Snapshot(snapshot) => {
                out.put_u8(7);
                let through = snapshot.through();
                out.put_u64(through.generation);
                out.put_u64(through.sequence);
                let records = snapshot.records();
                out.put_u32(records.len() as u32);
                for record in records {
                    out.put_u32(record.len() as u32);
                    out.put_slice(record);
                }
            }
            Item::CaughtUp => out.put_u8(2),
            Item::Reset(reason) => out.put_slice(&[3, *reason as u8]),
            Item::End(reason) => out.put_slice(&[4, *reason as u8]),
            Item::Path { path, origin, origin_epoch } => {
                out.put_u8(6);
                let flag = (if *origin { 0x80 } else { 0 }) | (if *origin_epoch != 0 { 0x40 } else { 0 });
                out.put_u8(flag | (path.len() as u8));
                for hop in path {
                    let b = hop.as_bytes();
                    out.put_u16(b.len() as u16);
                    out.put_slice(b);
                }
                if *origin_epoch != 0 {
                    out.put_u64(*origin_epoch);
                }
            }
        }
    }
    debug_assert_eq!(out.len() - start_len, exact_len, "the window counted another length");
    out.split().freeze()
}

/// Decodes length-prefixed records from `r`. When `source` is `Some` (a large single-stream push
/// whose items share one ring lifetime), records are zero-copy sliced from `source`; otherwise they
/// are copied into a packed block so a small record cannot pin a larger transport read buffer.
///
/// Returns `(records, payload_bytes, wire_bytes)` where `wire_bytes == payload_bytes + 4 * records.len()`.
fn get_records(r: &mut Reader<'_>, source: Option<&Bytes>) -> Option<(Arc<[Payload]>, usize, usize)> {
    let n = r.get_u32()? as usize;
    if n == 0 {
        return Some((Arc::from([]), 0, 0));
    }
    let slice = r.buf;
    let mut end = 0usize;
    let mut inline_lens = [0u32; 16];
    let use_inline = n <= inline_lens.len();
    if use_inline {
        for slot in &mut inline_lens[..n] {
            let len_bytes: [u8; 4] = slice.get(end..end + 4)?.try_into().ok()?;
            let len = u32::from_be_bytes(len_bytes);
            *slot = len;
            end = end.checked_add(4 + len as usize).filter(|&next| next <= slice.len())?;
        }
    } else {
        for _ in 0..n {
            let len_bytes: [u8; 4] = slice.get(end..end + 4)?.try_into().ok()?;
            let len = u32::from_be_bytes(len_bytes);
            end = end.checked_add(4 + len as usize).filter(|&next| next <= slice.len())?;
        }
    }
    r.buf = &slice[end..];
    let payload_bytes = end - 4 * n;
    if let Some(src) = source {
        if n == 1 {
            let rec = src.slice_ref(&slice[4..end]);
            return Some((Arc::from([rec]), payload_bytes, end));
        }
        let mut off = 0usize;
        let records: Arc<[Payload]> = (0..n)
            .map(|i| {
                let len = if use_inline {
                    inline_lens[i] as usize
                } else {
                    u32::from_be_bytes([slice[off], slice[off + 1], slice[off + 2], slice[off + 3]]) as usize
                };
                let rec = src.slice_ref(&slice[off + 4..off + 4 + len]);
                off += 4 + len;
                rec
            })
            .collect();
        return Some((records, payload_bytes, end));
    }
    if n == 1 {
        let rec = Bytes::copy_from_slice(&slice[4..end]);
        return Some((Arc::from([rec]), payload_bytes, end));
    }
    let mut block = BytesMut::with_capacity(payload_bytes);
    let mut off = 0usize;
    if use_inline {
        for &len in &inline_lens[..n] {
            let len = len as usize;
            block.extend_from_slice(&slice[off + 4..off + 4 + len]);
            off += 4 + len;
        }
    } else {
        for _ in 0..n {
            let len = u32::from_be_bytes([slice[off], slice[off + 1], slice[off + 2], slice[off + 3]]) as usize;
            block.extend_from_slice(&slice[off + 4..off + 4 + len]);
            off += 4 + len;
        }
    }
    let packed = block.freeze();
    let mut pos = 0usize;
    let mut scan_off = 0usize;
    let records: Arc<[Payload]> = (0..n)
        .map(|i| {
            let len = if use_inline {
                inline_lens[i] as usize
            } else {
                let l = u32::from_be_bytes([
                    slice[scan_off],
                    slice[scan_off + 1],
                    slice[scan_off + 2],
                    slice[scan_off + 3],
                ]) as usize;
                scan_off += 4 + l;
                l
            };
            let rec = packed.slice(pos..pos + len);
            pos += len;
            rec
        })
        .collect();
    Some((records, payload_bytes, end))
}

fn detach_records(records: &[Payload], payload_bytes: usize) -> Arc<[Payload]> {
    if records.is_empty() {
        return Arc::from([]);
    }
    if records.len() == 1 {
        return Arc::from([Bytes::copy_from_slice(&records[0])]);
    }
    let mut block = BytesMut::with_capacity(payload_bytes);
    for rec in records {
        block.extend_from_slice(rec);
    }
    let packed = block.freeze();
    let mut pos = 0usize;
    records
        .iter()
        .map(|rec| {
            let len = rec.len();
            let out = packed.slice(pos..pos + len);
            pos += len;
            out
        })
        .collect()
}

fn detach_items(items: &mut [(StreamKey, u32, Item)]) {
    for (_, _, item) in items {
        match item {
            Item::Batch(batch) => {
                let records = detach_records(batch.records(), batch.bytes());
                if let Ok(detached) = SequencedBatch::from_arc_parts(
                    batch.generation(),
                    batch.first(),
                    records,
                    batch.bytes(),
                    batch.trace(),
                ) {
                    *batch = detached;
                }
            }
            Item::Snapshot(snapshot) => {
                let payload_bytes: usize = snapshot.records().iter().map(Bytes::len).sum();
                let wire_bytes = payload_bytes + 4 * snapshot.records().len();
                let records = detach_records(snapshot.records(), payload_bytes);
                *snapshot = Snapshot::from_arc_parts(snapshot.through(), records, wire_bytes);
            }
            _ => {}
        }
    }
}

/// `(channel, seq, push)`, after the kind byte.
pub fn decode_push(body: &mut Bytes) -> Option<(u64, u64, Push)> {
    const ZERO_COPY_MIN_PUSH: usize = 32 << 10;
    let orig_len = body.len();
    let mut r = Reader::new(body);
    let (channel, seq, count) = (r.get_u64()?, r.get_u64()?, r.get_u32()? as usize);
    let mut items = Vec::with_capacity(count.min(4096).min(r.remaining() / 9));
    let mut key_index = PushKeyIndex::new();
    let mut zero_copy = orig_len >= ZERO_COPY_MIN_PUSH;
    for _ in 0..count {
        let key = key_index.get_key(&mut r, &items)?;
        if zero_copy
            && let Some((first_key, _, _)) = items.first()
            && *first_key != key
        {
            zero_copy = false;
            detach_items(&mut items);
        }
        let (epoch, kind) = (r.get_u32()?, r.get_u8()?);
        let item = match kind {
            0 => Item::Ready(r.get_cursor()?),
            1 | 5 => {
                const CONTEXT: usize = axon::TraceContext::WIRE_LEN;
                let trace = match kind {
                    5 => {
                        let raw: [u8; CONTEXT] = r.get_slice(CONTEXT)?.try_into().ok()?;
                        Some(axon::TraceContext::from_bytes(raw)?)
                    }
                    _ => None,
                };
                let (generation, first) = (r.get_u64()?, r.get_u64()?);
                let (records, payload_bytes, _) = get_records(&mut r, zero_copy.then_some(&*body))?;
                Item::Batch(SequencedBatch::from_arc_parts(generation, first, records, payload_bytes, trace).ok()?)
            }
            7 => {
                let through = r.get_cursor()?;
                let (records, _, wire_bytes) = get_records(&mut r, zero_copy.then_some(&*body))?;
                Item::Snapshot(Snapshot::from_arc_parts(through, records, wire_bytes))
            }
            2 => Item::CaughtUp,
            3 | 4 => {
                let code = r.get_u8()? as usize;
                if kind == 3 { Item::Reset(*RESETS.get(code)?) } else { Item::End(*ENDS.get(code)?) }
            }
            6 => {
                let (path, origin, origin_epoch) = get_path(&mut r, None)?;
                Item::Path { path, origin, origin_epoch }
            }
            _ => return None,
        };
        items.push((key, epoch, item));
    }
    let consumed = orig_len - r.remaining();
    body.advance(consumed);
    Some((channel, seq, Push { items }))
}

/// `status u8 | applied u64 | unwanted u16…`, the unwanted only after `Applied`.
pub fn encode_answer(answer: &PushAnswer) -> Bytes {
    let (status, applied, unwanted) = match answer {
        PushAnswer::Applied { applied, unwanted } => (0, *applied, &unwanted[..]),
        PushAnswer::Skipped { applied } => (1, *applied, &[][..]),
        PushAnswer::Retired => (2, 0, &[][..]),
    };
    let mut out = Vec::with_capacity(9 + 2 * unwanted.len());
    out.push(status);
    put_u64(&mut out, applied);
    unwanted.iter().for_each(|index| put_u16(&mut out, *index));
    Bytes::from(out)
}

pub fn decode_answer(body: &[u8]) -> Option<PushAnswer> {
    let (&status, rest) = body.split_first()?;
    let (applied, unwanted) = rest.split_first_chunk::<8>()?;
    let (pairs, odd) = unwanted.as_chunks::<2>();
    if !odd.is_empty() || (status != 0 && !pairs.is_empty()) {
        return None;
    }
    let applied = u64::from_be_bytes(*applied);
    match status {
        0 => Some(PushAnswer::Applied { applied, unwanted: pairs.iter().map(|c| u16::from_be_bytes(*c)).collect() }),
        1 => Some(PushAnswer::Skipped { applied }),
        2 => Some(PushAnswer::Retired),
        _ => None,
    }
}

#[cfg(test)]
mod tests;
