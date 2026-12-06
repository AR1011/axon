//! The two state machines of seed discovery. No I/O and no clock: every call is handed the
//! time, and answers with what to send. `now` is monotonic, `unix_ms` is the wall clock.

use std::collections::{BTreeMap, BTreeSet};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use axon_net::frame::pack;
use axon_net::{Compression, Frame};
use bytes::{Buf, BufMut, Bytes, BytesMut};

use super::SeedTimings;
use crate::discovery::{MAX_KEY, MAX_METADATA, MAX_VALUE};
use crate::wire::{get_map, get_str, put_map, put_str, take};
use crate::{DiscoveryError, NodeRecord};

/// 2: `SYNCED` carries the seed's timings.
pub(crate) const VERSION: u16 = 2;

pub(crate) const REGISTER: u16 = 1;
pub(crate) const LEAVE: u16 = 2;
pub(crate) const CHANGES: u16 = 3;
pub(crate) const SYNCED: u16 = 4;
pub(crate) const REFUSED: u16 = 5;

const PUT: u8 = 1;
const REMOVE: u8 = 2;

const STALE: u8 = 1;
const FULL: u8 = 2;
const INVALID: u8 = 3;

pub(crate) const MAX_FRAME: usize = 64 << 10;
pub(crate) const MAX_LIST: usize = 4 << 20;
pub(crate) const MAX_MEMBERS: usize = 4096;
pub(crate) const MAX_OBSERVERS: usize = 64;
const MAX_SEEDS: usize = 16;
const BATCH: Duration = Duration::from_millis(20);
const OBSERVER_AFTER: Duration = Duration::from_secs(10);
const WITHDRAW_AFTER: Duration = Duration::from_secs(4);
const RETRY: Duration = Duration::from_secs(2);
const AHEAD_MS: u64 = 60_000;
const PACK_FROM: usize = 512;

fn record_wire_len(r: &NodeRecord) -> usize {
    let ip_len = match r.address.ip() {
        IpAddr::V4(_) => 5,
        IpAddr::V6(_) => 17,
    };
    let meta_len: usize = r.metadata.iter().map(|(k, v)| 4 + k.len() + v.len()).sum();
    2 + r.id.len() + 16 + ip_len + 2 + 8 + 2 + meta_len
}

pub(crate) fn put_record(out: &mut BytesMut, r: &NodeRecord) {
    put_str(out, &r.id);
    out.put_u128(r.incarnation);
    match r.address.ip() {
        IpAddr::V4(ip) => {
            out.put_u8(4);
            out.put_slice(&ip.octets());
        }
        IpAddr::V6(ip) => {
            out.put_u8(6);
            out.put_slice(&ip.octets());
        }
    }
    out.put_u16(r.address.port());
    out.put_u64(r.version);
    put_map(out, &r.metadata);
}

pub(crate) fn get_record(body: &mut Bytes) -> Option<NodeRecord> {
    let id = get_str(body)?;
    let incarnation = take(body, 16)?.get_u128();
    let ip = match take(body, 1)?.get_u8() {
        4 => IpAddr::V4(Ipv4Addr::from(take(body, 4)?.get_u32())),
        6 => IpAddr::V6(Ipv6Addr::from(take(body, 16)?.get_u128())),
        _ => return None,
    };
    let address = SocketAddr::new(ip, take(body, 2)?.get_u16());
    let version = take(body, 8)?.get_u64();
    let metadata = get_map(body)?;
    Some(NodeRecord { id, incarnation, address, metadata, version })
}

struct RawRecord<'a> {
    id: &'a str,
    incarnation: u128,
    address: SocketAddr,
    version: u64,
    meta_count: usize,
    meta_slice: &'a [u8],
    consumed: usize,
    canonical: bool,
    meta_valid: bool,
}

impl RawRecord<'_> {
    #[inline]
    fn valid(&self) -> bool {
        axon::valid_text(self.id, axon::MAX_NAME)
            && self.address.port() != 0
            && self.meta_count <= MAX_METADATA
            && self.meta_valid
    }

    fn to_node_record(&self) -> Option<NodeRecord> {
        let mut metadata = BTreeMap::new();
        let mut cur = self.meta_slice;
        for _ in 0..self.meta_count {
            let (k, r1) = read_raw_str(cur)?;
            let (v, r2) = read_raw_str(r1)?;
            cur = r2;
            metadata.insert(k.to_owned(), v.to_owned());
        }
        Some(NodeRecord {
            id: self.id.to_owned(),
            incarnation: self.incarnation,
            address: self.address,
            metadata,
            version: self.version,
        })
    }
}

#[inline]
fn read_raw_str(buf: &[u8]) -> Option<(&str, &[u8])> {
    let (len_bytes, rest) = buf.split_first_chunk::<2>()?;
    let len = u16::from_be_bytes(*len_bytes) as usize;
    let (raw, tail) = rest.split_at_checked(len)?;
    let s = std::str::from_utf8(raw).ok()?;
    Some((s, tail))
}

fn parse_record_raw(src: &[u8]) -> Option<RawRecord<'_>> {
    let (id, rest) = read_raw_str(src)?;
    let (inc_bytes, rest) = rest.split_first_chunk::<16>()?;
    let incarnation = u128::from_be_bytes(*inc_bytes);
    let (&ip_ver, rest) = rest.split_first()?;
    let (ip, rest) = match ip_ver {
        4 => {
            let (octets, rest) = rest.split_first_chunk::<4>()?;
            (IpAddr::V4(Ipv4Addr::from(*octets)), rest)
        }
        6 => {
            let (octets, rest) = rest.split_first_chunk::<16>()?;
            (IpAddr::V6(Ipv6Addr::from(*octets)), rest)
        }
        _ => return None,
    };
    let (port_bytes, rest) = rest.split_first_chunk::<2>()?;
    let address = SocketAddr::new(ip, u16::from_be_bytes(*port_bytes));
    let (ver_bytes, rest) = rest.split_first_chunk::<8>()?;
    let version = u64::from_be_bytes(*ver_bytes);
    let (cnt_bytes, meta_start) = rest.split_first_chunk::<2>()?;
    let meta_count = u16::from_be_bytes(*cnt_bytes) as usize;
    let mut cur = meta_start;
    let mut canonical = true;
    let mut meta_valid = true;
    let mut prev_key: Option<&str> = None;
    for _ in 0..meta_count {
        let (k, r1) = read_raw_str(cur)?;
        let (v, r2) = read_raw_str(r1)?;
        cur = r2;
        if prev_key.is_some_and(|p| p >= k) {
            canonical = false;
        }
        prev_key = Some(k);
        if meta_valid && (!axon::valid_text(k, MAX_KEY) || v.len() > MAX_VALUE) {
            meta_valid = false;
        }
    }
    let meta_len = meta_start.len() - cur.len();
    let consumed = src.len() - cur.len();
    Some(RawRecord {
        id,
        incarnation,
        address,
        version,
        meta_count,
        meta_slice: &meta_start[..meta_len],
        consumed,
        canonical,
        meta_valid,
    })
}

#[inline]
fn raw_meta_eq(map: &BTreeMap<String, String>, count: usize, mut cur: &[u8]) -> bool {
    if map.len() != count {
        return false;
    }
    for (mk, mv) in map {
        let Some((k_len_b, r1)) = cur.split_first_chunk::<2>() else { return false };
        let k_len = u16::from_be_bytes(*k_len_b) as usize;
        let Some((k_raw, r2)) = r1.split_at_checked(k_len) else { return false };
        if k_raw != mk.as_bytes() {
            return false;
        }
        let Some((v_len_b, r3)) = r2.split_first_chunk::<2>() else { return false };
        let v_len = u16::from_be_bytes(*v_len_b) as usize;
        let Some((v_raw, r4)) = r3.split_at_checked(v_len) else { return false };
        if v_raw != mv.as_bytes() {
            return false;
        }
        cur = r4;
    }
    cur.is_empty()
}

fn put_entry(r: &NodeRecord) -> Bytes {
    let mut out = BytesMut::with_capacity(1 + record_wire_len(r));
    out.put_u8(PUT);
    put_record(&mut out, r);
    out.freeze()
}

fn remove_entry(id: &str, incarnation: u128) -> Bytes {
    let mut out = BytesMut::with_capacity(1 + 2 + id.len() + 16);
    out.put_u8(REMOVE);
    put_str(&mut out, id);
    out.put_u128(incarnation);
    out.freeze()
}

pub(crate) fn register_frame(r: &NodeRecord) -> Frame {
    let mut body = BytesMut::with_capacity(record_wire_len(r));
    put_record(&mut body, r);
    frame(REGISTER, body.freeze())
}

pub(crate) fn frame(kind: u16, payload: Bytes) -> Frame {
    Frame { kind, schema: VERSION, payload, ..Frame::default() }
}

/// The body of `SYNCED`: each timing in ms, a u32, saturating.
pub(crate) fn put_timings(t: &SeedTimings) -> Bytes {
    let mut out = BytesMut::with_capacity(16);
    for d in [t.idle, t.idle_hold, t.closed_grace, t.warm_up] {
        out.put_u32(u32::try_from(d.as_millis()).unwrap_or(u32::MAX));
    }
    out.freeze()
}

fn get_timings(mut body: Bytes) -> Option<SeedTimings> {
    let mut ms = || take(&mut body, 4).map(|mut b| Duration::from_millis(b.get_u32().into()));
    let timings = SeedTimings { idle: ms()?, idle_hold: ms()?, closed_grace: ms()?, warm_up: ms()? };
    body.is_empty().then_some(timings)
}

/// `CHANGES` frames of at most `MAX_FRAME`, each compressed once for every session it goes to.
fn changes<'a>(entries: impl IntoIterator<Item = &'a Bytes>, size_hint: usize) -> Vec<Frame> {
    let mut frames = Vec::with_capacity(size_hint / MAX_FRAME + 1);
    let mut chunk = BytesMut::with_capacity(size_hint.min(MAX_FRAME));
    let mut close = |chunk: &mut BytesMut| {
        let body = chunk.split().freeze();
        // Only when it pays: a block that grew would not fit the frame limit.
        let packed = (body.len() >= PACK_FROM).then(|| pack(&body, 1).ok()).flatten().filter(|p| p.len() < body.len());
        frames.push(match packed {
            Some(packed) => Frame { packed: Compression::Zstd, ..frame(CHANGES, packed) },
            None => frame(CHANGES, body),
        });
    };
    for entry in entries {
        if !chunk.is_empty() && chunk.len() + entry.len() > MAX_FRAME {
            close(&mut chunk);
        }
        chunk.extend_from_slice(entry);
    }
    if !chunk.is_empty() {
        close(&mut chunk);
    }
    frames
}

enum PendingChanges {
    One(Bytes),
    Two(Bytes, Bytes),
    Many(Vec<Bytes>),
}

impl PendingChanges {
    #[inline]
    fn push_replacing_put(&mut self, entry: Bytes) {
        match self {
            Self::One(a) => {
                if a.first() == Some(&PUT) {
                    *a = entry;
                } else {
                    let prev = std::mem::replace(a, Bytes::new());
                    *self = Self::Two(prev, entry);
                }
            }
            Self::Two(_, b) => {
                if b.first() == Some(&PUT) {
                    *b = entry;
                } else {
                    let Self::Two(a, b) = std::mem::replace(self, Self::Many(Vec::new())) else { unreachable!() };
                    *self = Self::Many(vec![a, b, entry]);
                }
            }
            Self::Many(v) => {
                if v.last().is_some_and(|last| last.first() == Some(&PUT)) {
                    v.pop();
                }
                v.push(entry);
            }
        }
    }

    #[inline]
    fn total_bytes(&self) -> usize {
        match self {
            Self::One(a) => a.len(),
            Self::Two(a, b) => a.len() + b.len(),
            Self::Many(v) => v.iter().map(Bytes::len).sum(),
        }
    }

    #[inline]
    fn as_slices(&self) -> (&[Bytes], Option<&Bytes>) {
        match self {
            Self::One(a) => (std::slice::from_ref(a), None),
            Self::Two(a, b) => (std::slice::from_ref(a), Some(b)),
            Self::Many(v) => (v.as_slice(), None),
        }
    }
}

fn ahead(incarnation: u128, unix_ms: u64) -> bool {
    (incarnation >> 64) as u64 > unix_ms.saturating_add(AHEAD_MS)
}

pub(crate) type SessionId = u64;

#[derive(Debug)]
pub(crate) enum Out {
    To(SessionId, Frame),
    All(Frame),
    Close(SessionId),
}

struct Member {
    incarnation: u128,
    version: u64,
    entry: Bytes,
    /// The session that last registered it; only that one ending starts a removal.
    session: SessionId,
    remove_at: Option<Duration>,
}

struct Session {
    id: String,
    incarnation: u128,
}

pub(crate) struct Server {
    timings: SeedTimings,
    synced: Bytes,
    started: Duration,
    warm: bool,
    members: BTreeMap<String, Member>,
    /// Members currently awaiting grace expiry, ordered by `(remove_at, id)` for O(1) idle ticks.
    pending_removals: BTreeSet<(Duration, String)>,
    bytes: usize,
    sessions: BTreeMap<SessionId, Session>,
    /// Sessions without a registration, mapped to their insertion sequence, and ordered by sequence.
    observer_seq: BTreeMap<SessionId, u64>,
    observer_order: BTreeMap<u64, (SessionId, Duration)>,
    next_observer_seq: u64,
    /// Cached compressed base snapshot frames and incremental delta entries since `list_base` was built.
    list_base: Vec<Frame>,
    list_base_bytes: usize,
    list_delta: Vec<Bytes>,
    list_delta_bytes: usize,
    list_delta_frames: Option<Vec<Frame>>,
    /// What changed since the last send, per id, without the `Put`s a later change made redundant.
    batch: BTreeMap<String, PendingChanges>,
    sent_at: Option<Duration>,
    /// By reason: stale, full, invalid.
    pub refusals: [u64; 3],
}

impl Server {
    pub fn new(now: Duration, timings: SeedTimings) -> Self {
        Self {
            timings,
            synced: put_timings(&timings),
            started: now,
            warm: false,
            members: BTreeMap::new(),
            pending_removals: BTreeSet::new(),
            bytes: 0,
            sessions: BTreeMap::new(),
            observer_seq: BTreeMap::new(),
            observer_order: BTreeMap::new(),
            next_observer_seq: 0,
            list_base: Vec::new(),
            list_base_bytes: 0,
            list_delta: Vec::new(),
            list_delta_bytes: 0,
            list_delta_frames: None,
            batch: BTreeMap::new(),
            sent_at: None,
            refusals: [0; 3],
        }
    }

    pub fn members(&self) -> usize {
        self.members.len()
    }

    pub fn sessions(&self) -> usize {
        self.sessions.len()
    }

    pub fn observers(&self) -> usize {
        self.observer_seq.len()
    }

    pub fn list_bytes(&self) -> usize {
        self.bytes
    }

    pub fn warm_up_left(&self, now: Duration) -> Duration {
        if self.warm { Duration::ZERO } else { (self.started + self.timings.warm_up).saturating_sub(now) }
    }

    /// The earliest monotonic time at which a non-empty pending batch becomes eligible to flush.
    pub fn next_flush(&self) -> Option<Duration> {
        (!self.batch.is_empty()).then(|| self.sent_at.map_or(Duration::ZERO, |at| at + BATCH))
    }

    fn push_observer(&mut self, session: SessionId, now: Duration) {
        self.remove_observer(session);
        self.next_observer_seq += 1;
        let seq = self.next_observer_seq;
        self.observer_seq.insert(session, seq);
        self.observer_order.insert(seq, (session, now));
    }

    fn remove_observer(&mut self, session: SessionId) {
        if let Some(seq) = self.observer_seq.remove(&session) {
            self.observer_order.remove(&seq);
        }
    }

    pub fn open(&mut self, session: SessionId, id: String, incarnation: u128, now: Duration, out: &mut Vec<Out>) {
        if self.list_base.is_empty() && !self.members.is_empty() {
            self.list_base = changes(self.members.values().map(|m| &m.entry), self.bytes);
            self.list_base_bytes = self.bytes;
            self.list_delta.clear();
            self.list_delta_bytes = 0;
            self.list_delta_frames = None;
        }
        out.extend(self.list_base.iter().map(|f| Out::To(session, f.clone())));
        if !self.list_delta.is_empty() {
            let delta_bytes = self.list_delta_bytes;
            let delta = self.list_delta_frames.get_or_insert_with(|| changes(self.list_delta.iter(), delta_bytes));
            out.extend(delta.iter().map(|f| Out::To(session, f.clone())));
        }
        if self.warm {
            out.push(Out::To(session, frame(SYNCED, self.synced.clone())));
        }
        self.sessions.insert(session, Session { id, incarnation });
        self.push_observer(session, now);
    }

    pub fn frame(&mut self, session: SessionId, frame: Frame, now: Duration, unix_ms: u64, out: &mut Vec<Out>) {
        match frame.kind {
            _ if frame.schema != VERSION => out.push(Out::Close(session)),
            REGISTER => self.register(session, frame.payload, now, unix_ms, out),
            LEAVE => self.leave(session, now, out),
            _ => out.push(Out::Close(session)),
        }
    }

    fn register(&mut self, session: SessionId, body: Bytes, now: Duration, unix_ms: u64, out: &mut Vec<Out>) {
        let Some(sess) = self.sessions.get(&session) else { return };
        let Some(raw) = parse_record_raw(&body).filter(|r| r.consumed == body.len()) else {
            return out.push(Out::Close(session));
        };
        if !raw.canonical {
            self.register_noncanonical(session, body, now, unix_ms, out);
            return;
        }
        let own = raw.id == sess.id && raw.incarnation == sess.incarnation;
        let old = self.members.get(raw.id);
        let entry_len = 1 + body.len();
        let bytes = self.bytes - old.map_or(0, |m| m.entry.len()) + entry_len;
        let refusal = if !own || !raw.valid() || ahead(raw.incarnation, unix_ms) {
            Some(INVALID)
        } else if old.is_some_and(|m| m.incarnation > raw.incarnation) {
            Some(STALE)
        } else if bytes > MAX_LIST || old.is_none() && self.members.len() >= MAX_MEMBERS {
            Some(FULL)
        } else {
            None
        };
        if let Some(reason) = refusal {
            self.refusals[reason as usize - 1] += 1;
            return out.push(Out::To(session, frame(REFUSED, Bytes::copy_from_slice(&[reason]))));
        }
        let same_boot = old.filter(|m| m.incarnation == raw.incarnation);
        if same_boot.is_some_and(|m| raw.version < m.version) {
            return;
        }
        if let Some(m) = old.filter(|m| m.incarnation < raw.incarnation && m.session != session) {
            out.push(Out::Close(m.session));
        }
        let known = same_boot.is_some_and(|m| raw.version == m.version);
        let old_remove_at = old.and_then(|m| m.remove_at);
        if !self.observer_seq.is_empty() {
            self.remove_observer(session);
        }
        if known {
            let m = self.members.get_mut(raw.id).expect("known says so");
            if let Some(at) = m.remove_at.take() {
                self.pending_removals.remove(&(at, raw.id.to_owned()));
            }
            m.session = session;
            return;
        }
        if let Some(at) = old_remove_at {
            self.pending_removals.remove(&(at, raw.id.to_owned()));
        }
        let mut entry_buf = BytesMut::with_capacity(entry_len);
        entry_buf.put_u8(PUT);
        entry_buf.put_slice(&body);
        let entry = entry_buf.freeze();
        self.bytes = bytes;
        self.change(raw.id, entry.clone(), now, out);
        let member = Member { incarnation: raw.incarnation, version: raw.version, entry, session, remove_at: None };
        if let Some(slot) = self.members.get_mut(raw.id) {
            *slot = member;
        } else {
            self.members.insert(raw.id.to_owned(), member);
        }
    }

    #[cold]
    fn register_noncanonical(
        &mut self,
        session: SessionId,
        mut body: Bytes,
        now: Duration,
        unix_ms: u64,
        out: &mut Vec<Out>,
    ) {
        let Some(sess) = self.sessions.get(&session) else { return };
        let Some(record) = get_record(&mut body).filter(|_| body.is_empty()) else {
            return out.push(Out::Close(session));
        };
        let own = record.id == sess.id && record.incarnation == sess.incarnation;
        let old = self.members.get(&record.id);
        let entry = put_entry(&record);
        let bytes = self.bytes - old.map_or(0, |m| m.entry.len()) + entry.len();
        let refusal = if !own || record.validate().is_err() || ahead(record.incarnation, unix_ms) {
            Some(INVALID)
        } else if old.is_some_and(|m| m.incarnation > record.incarnation) {
            Some(STALE)
        } else if bytes > MAX_LIST || old.is_none() && self.members.len() >= MAX_MEMBERS {
            Some(FULL)
        } else {
            None
        };
        if let Some(reason) = refusal {
            self.refusals[reason as usize - 1] += 1;
            return out.push(Out::To(session, frame(REFUSED, Bytes::copy_from_slice(&[reason]))));
        }
        let same_boot = old.filter(|m| m.incarnation == record.incarnation);
        if same_boot.is_some_and(|m| record.version < m.version) {
            return;
        }
        if let Some(m) = old.filter(|m| m.incarnation < record.incarnation && m.session != session) {
            out.push(Out::Close(m.session));
        }
        let known = same_boot.is_some_and(|m| record.version == m.version);
        let old_remove_at = old.and_then(|m| m.remove_at);
        if !self.observer_seq.is_empty() {
            self.remove_observer(session);
        }
        if known {
            // The version it already has, on a new session: the record is that session's now.
            let m = self.members.get_mut(&record.id).expect("known says so");
            if let Some(at) = m.remove_at.take() {
                self.pending_removals.remove(&(at, record.id.clone()));
            }
            m.session = session;
            return;
        }
        if let Some(at) = old_remove_at {
            self.pending_removals.remove(&(at, record.id.clone()));
        }
        self.bytes = bytes;
        self.change(&record.id, entry.clone(), now, out);
        let member =
            Member { incarnation: record.incarnation, version: record.version, entry, session, remove_at: None };
        self.members.insert(record.id, member);
    }

    fn leave(&mut self, session: SessionId, now: Duration, out: &mut Vec<Out>) {
        let Some(sess) = self.sessions.get(&session) else { return };
        if self.members.get(&sess.id).is_some_and(|m| m.session == session) {
            let id = sess.id.clone();
            self.remove(&id, now, out);
            self.push_observer(session, now);
        }
    }

    /// `idle`: the session timed out, so the node may still be running behind a dead link.
    pub fn closed(&mut self, session: SessionId, idle: bool, now: Duration) {
        let Some(sess) = self.sessions.remove(&session) else { return };
        if !self.observer_seq.is_empty() {
            self.remove_observer(session);
        }
        if let Some(m) = self.members.get_mut(&sess.id).filter(|m| m.session == session) {
            let at = now + if idle { self.timings.idle_hold } else { self.timings.closed_grace };
            if let Some(old_at) = m.remove_at.replace(at) {
                self.pending_removals.remove(&(old_at, sess.id.clone()));
            }
            self.pending_removals.insert((at, sess.id));
        }
    }

    pub fn tick(&mut self, now: Duration, out: &mut Vec<Out>) {
        if !self.warm && now >= self.started + self.timings.warm_up {
            self.warm = true;
            out.extend(self.sessions.keys().map(|id| Out::To(*id, frame(SYNCED, self.synced.clone()))));
        }
        while let Some((at, _)) = self.pending_removals.first() {
            if *at > now {
                break;
            }
            let (_, id) = self.pending_removals.pop_first().expect("first above");
            self.remove(&id, now, out);
        }
        while self.observer_order.len() > MAX_OBSERVERS
            && self.observer_order.values().nth(MAX_OBSERVERS).is_some_and(|(_, at)| *at + OBSERVER_AFTER <= now)
        {
            let (_, (oldest, _)) = self.observer_order.pop_first().expect("len above");
            self.observer_seq.remove(&oldest);
            out.push(Out::Close(oldest));
        }
        self.flush(now, out);
    }

    fn remove(&mut self, id: &str, now: Duration, out: &mut Vec<Out>) {
        let Some(m) = self.members.remove(id) else { return };
        if let Some(at) = m.remove_at {
            self.pending_removals.remove(&(at, id.to_owned()));
        }
        self.bytes -= m.entry.len();
        self.change(id, remove_entry(id, m.incarnation), now, out);
    }

    fn change(&mut self, id: &str, entry: Bytes, now: Duration, out: &mut Vec<Out>) {
        if !self.list_base.is_empty() {
            self.list_delta_bytes += entry.len();
            self.list_delta.push(entry.clone());
            self.list_delta_frames = None;
            if self.members.is_empty()
                || self.list_delta.len() >= 64
                || self.list_delta_bytes * 2 >= self.list_base_bytes
                || self.list_base_bytes + self.list_delta_bytes > MAX_LIST
            {
                self.list_base.clear();
                self.list_base_bytes = 0;
                self.list_delta.clear();
                self.list_delta_bytes = 0;
            }
        }
        // A later change makes a `Put` redundant. A `Remove` stays: what follows may be an older boot.
        if let Some(changes) = self.batch.get_mut(id) {
            changes.push_replacing_put(entry);
        } else {
            self.batch.insert(id.to_owned(), PendingChanges::One(entry));
        }
        self.flush(now, out);
    }

    /// At once when quiet, otherwise one frame per `BATCH`.
    fn flush(&mut self, now: Duration, out: &mut Vec<Out>) {
        if !self.batch.is_empty() && self.sent_at.is_none_or(|at| now >= at + BATCH) {
            let batch = std::mem::take(&mut self.batch);
            let total: usize = batch.values().map(PendingChanges::total_bytes).sum();
            let entries = batch.values().flat_map(|p| {
                let (head, tail) = p.as_slices();
                head.iter().chain(tail)
            });
            out.extend(changes(entries, total).into_iter().map(Out::All));
            self.sent_at = Some(now);
        }
    }
}

/// `host:port` or `id@host:port`: the expected identity, and what to dial.
pub(crate) fn parse_seed(entry: &str) -> Option<(Option<&str>, &str)> {
    let (id, target) = match entry.rsplit_once('@') {
        Some((id, target)) => (Some(id), target),
        None => (None, entry),
    };
    let (host, port) = target.rsplit_once(':')?;
    let ok = id != Some("") && !host.is_empty() && port.parse::<u16>().is_ok_and(|p| p != 0);
    ok.then_some((id, target))
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum NodeOut {
    Send(String, Frame),
    Close(String),
    /// Stop dialing this seed.
    Retire(String),
    /// The seed runs these timings, not the node's: it does not count.
    Timings(String, SeedTimings),
}

#[derive(Default)]
struct Slot {
    expect: Option<String>,
    /// Dropped from the seed list, kept until the node is live without it.
    retired: bool,
    /// The seed's handshake id, while a session is open.
    peer: Option<String>,
    synced: bool,
    /// A `SYNCED` came in this session: a second one closes it.
    answered: bool,
    /// The timings of a seed whose last `SYNCED` showed others: it is not counted, and not told the record, in later
    /// sessions too until one shows ours.
    odd: Option<SeedTimings>,
    list: BTreeMap<String, Arc<NodeRecord>>,
    /// Cached `(incarnation, version)` of `Node::id` in `list` to avoid BTree lookups on every heartbeat/tick.
    own_boot: Option<(u128, u64)>,
    /// The record version this session was last sent.
    sent: Option<u64>,
    refused: Option<DiscoveryError>,
    retry_at: Duration,
}

/// A node attached again stays frozen while the others cut off with it register again: until `warm_up` has passed, or
/// every member of its last view is listed again.
#[derive(Clone, Copy)]
enum Thaw {
    Done,
    /// Not attached at the last tick: not live either, though `set_seeds` attached it since.
    Owed,
    /// The deadline, and the first member of the view not yet seen listed: the view stays as it is while frozen.
    Until(Duration, usize),
}

pub(crate) struct Node {
    id: String,
    incarnation: u128,
    timings: SeedTimings,
    synced: Bytes,
    /// Sorted by seed entry string (at most `MAX_SEEDS` active plus any retiring seeds).
    slots: Vec<(String, Slot)>,
    record: Option<NodeRecord>,
    version: u64,
    minority_since: Option<Duration>,
    thaw: Thaw,
    dirty: bool,
    revision: u64,
    view: Vec<Arc<NodeRecord>>,
    pub refusals: u64,
}

impl Node {
    pub fn new(id: String, incarnation: u128, seeds: &[String], timings: SeedTimings) -> Result<Self, DiscoveryError> {
        let mut node = Self {
            id,
            incarnation,
            timings,
            synced: put_timings(&timings),
            slots: Vec::with_capacity(seeds.len()),
            record: None,
            version: 0,
            minority_since: None,
            thaw: Thaw::Done,
            dirty: true,
            revision: 1,
            view: Vec::new(),
            refusals: 0,
        };
        node.set_seeds(seeds)?;
        Ok(node)
    }

    fn slot_index(&self, entry: &str) -> Result<usize, usize> {
        self.slots.binary_search_by(|(e, _)| e.as_str().cmp(entry))
    }

    fn slot(&self, entry: &str) -> Option<&Slot> {
        self.slot_index(entry).ok().map(|i| &self.slots[i].1)
    }

    fn slot_mut(&mut self, entry: &str) -> Option<&mut Slot> {
        self.slot_index(entry).ok().map(|i| &mut self.slots[i].1)
    }

    /// The majority is counted over the new list at once. Seeds that were dropped stay in the
    /// union until the node is live without them.
    pub fn set_seeds(&mut self, seeds: &[String]) -> Result<(), DiscoveryError> {
        if seeds.is_empty() || seeds.len() > MAX_SEEDS {
            return Err(DiscoveryError::Invalid("1 to 16 seeds"));
        }
        if seeds.iter().any(|s| parse_seed(s).is_none()) {
            return Err(DiscoveryError::Invalid("a seed is host:port or id@host:port"));
        }
        for (entry, slot) in &mut self.slots {
            slot.retired = !seeds.contains(entry);
        }
        for entry in seeds {
            if let Err(at) = self.slot_index(entry) {
                let expect = parse_seed(entry).and_then(|(id, _)| id).map(str::to_owned);
                self.slots.insert(at, (entry.clone(), Slot { expect, ..Slot::default() }));
            }
        }
        Ok(())
    }

    /// Every seed to keep a session to.
    pub fn seeds(&self) -> impl Iterator<Item = &str> {
        self.slots.iter().map(|(e, _)| e.as_str())
    }

    /// Per seed: the entry, the identity it answered with, and its state.
    pub fn states(&self) -> impl Iterator<Item = (&str, Option<&str>, &'static str)> {
        self.slots.iter().map(|(entry, s)| {
            let state = match s {
                _ if s.peer.is_none() => "connecting",
                _ if s.retired => "retired",
                _ if s.odd.is_some() => "timings",
                _ if !s.synced => "open",
                _ if s.refused.is_some() => "refused",
                _ => "synced",
            };
            (entry.as_str(), s.peer.as_deref(), state)
        })
    }

    pub fn version(&self) -> u64 {
        self.version
    }

    /// Whether the seed counts: its session is open and its `SYNCED` showed this node's timings.
    pub fn synced(&self, entry: &str) -> bool {
        self.slot(entry).is_some_and(|s| s.synced)
    }

    /// The seeds that run other timings, and theirs.
    pub fn odd(&self) -> impl Iterator<Item = (&str, SeedTimings)> {
        self.slots.iter().filter_map(|(entry, s)| s.odd.map(|t| (entry.as_str(), t)))
    }

    /// Members of the last view built.
    pub fn members(&self) -> usize {
        self.view.len()
    }

    fn count(&self, holds: impl Fn(&Slot) -> bool) -> (usize, usize) {
        let mut seen = [""; MAX_SEEDS];
        let mut distinct = 0usize;
        let mut seeds = 0usize;
        for (_, s) in &self.slots {
            if s.retired {
                continue;
            }
            seeds += 1;
            if s.synced
                && holds(s)
                && let Some(peer) = s.peer.as_deref()
                && !seen[..distinct].contains(&peer)
            {
                seen[distinct] = peer;
                distinct += 1;
            }
        }
        (distinct, seeds)
    }

    fn lists(&self, slot: &Slot, version: u64) -> bool {
        slot.own_boot.is_some_and(|(inc, ver)| inc == self.incarnation && ver >= version)
    }

    fn attached(&self) -> bool {
        let (attached, seeds) = self.count(|_| true);
        attached * 2 > seeds
    }

    /// Whether more than half of the seeds list this boot at `version` or later.
    pub fn listed(&self, version: u64) -> bool {
        let (listing, seeds) = self.count(|s| self.lists(s, version));
        listing * 2 > seeds
    }

    /// A seed that still lists a greater boot of this id keeps that boot in the view, so a boot under a
    /// lower incarnation is not live until it is gone. Nor is one attached again while it thaws.
    pub fn live(&self) -> bool {
        let superseded =
            || self.slots.iter().any(|(_, s)| s.synced && s.own_boot.is_some_and(|(inc, _)| inc > self.incarnation));
        matches!(self.thaw, Thaw::Done) && self.attached() && (self.record.is_none() || self.listed(0) && !superseded())
    }

    /// Current lifecycle state: `Live` once attached and thawed, `Thawing` when quorum is attached
    /// while waiting for `warm_up` or own registration, and `Frozen` when detached from seed quorum.
    pub fn status(&self) -> crate::DiscoveryStatus {
        if self.live() {
            crate::DiscoveryStatus::Live
        } else if self.attached() {
            crate::DiscoveryStatus::Thawing
        } else {
            crate::DiscoveryStatus::Frozen
        }
    }

    /// Sessions that reach a seed another entry already reached; they count once.
    pub fn duplicates(&self) -> usize {
        let mut seen = [""; MAX_SEEDS];
        let mut distinct = 0usize;
        let mut open = 0usize;
        for (_, s) in &self.slots {
            if s.retired {
                continue;
            }
            if let Some(peer) = s.peer.as_deref() {
                open += 1;
                if !seen[..distinct].contains(&peer) {
                    seen[distinct] = peer;
                    distinct += 1;
                }
            }
        }
        open - distinct
    }

    pub fn refusal(&self) -> Option<DiscoveryError> {
        let mut first = None;
        for (_, s) in &self.slots {
            if let Some(r) = &s.refused {
                if *r == DiscoveryError::Stale {
                    return Some(r.clone());
                }
                if first.is_none() {
                    first = Some(r.clone());
                }
            }
        }
        first
    }

    #[cfg(test)]
    pub fn debug(&self) -> String {
        let slot = |(entry, s): &(String, Slot)| {
            let own = s.list.get(&self.id).map(|r| (r.incarnation as u64, r.version));
            format!(
                "  {entry}: peer={:?} synced={} sent={:?} own={own:?} retry={:?} members={}\n",
                s.peer,
                s.synced,
                s.sent,
                s.retry_at,
                s.list.len()
            )
        };
        format!(
            "  version={} minority_since={:?}\n{}",
            self.version,
            self.minority_since,
            self.slots.iter().map(slot).collect::<String>()
        )
    }

    /// `None` withdraws. Returns the record's version, which moves only when the record does.
    pub fn set_record(&mut self, record: Option<NodeRecord>, now: Duration, out: &mut Vec<NodeOut>) -> u64 {
        if record != self.record {
            self.version += 1;
            self.record = record.map(|r| NodeRecord { version: self.version, ..r });
        }
        self.tick(now, out);
        self.version
    }

    pub fn opened(&mut self, entry: &str, peer: String, now: Duration, out: &mut Vec<NodeOut>) {
        let Some(slot) = self.slot_mut(entry) else { return };
        if slot.expect.as_ref().is_some_and(|id| *id != peer) {
            return out.push(NodeOut::Close(entry.to_owned()));
        }
        slot.peer = Some(peer);
        self.tick(now, out);
    }

    pub fn lost(&mut self, entry: &str, now: Duration, out: &mut Vec<NodeOut>) {
        let Some(slot) = self.slot_mut(entry) else { return };
        *slot = Slot { expect: slot.expect.take(), retired: slot.retired, odd: slot.odd, ..Slot::default() };
        self.dirty = true;
        self.tick(now, out);
    }

    pub fn frame(&mut self, entry: &str, frame: Frame, now: Duration, unix_ms: u64, out: &mut Vec<NodeOut>) {
        let Ok(idx) = self.slot_index(entry) else { return };
        if self.slots[idx].1.peer.is_none() {
            return;
        }
        let (id, incarnation) = (&self.id, self.incarnation);
        let (left, rest) = self.slots.split_at_mut(idx);
        let ((entry_str, slot), right) = rest.split_first_mut().expect("idx in bounds");
        let (view, dirty, ours) = (&self.view, &mut self.dirty, &self.synced);
        // A change the view already shows, as when a second seed repeats it, asks for no rebuild.
        let shown = |id: &str, incarnation: u128, version: Option<u64>| {
            let at = view.binary_search_by(|r| r.id.as_str().cmp(id));
            at.is_ok_and(|i| view[i].incarnation == incarnation && version.is_none_or(|v| view[i].version == v))
        };
        let mut body = frame.payload;
        let ok = match frame.kind {
            _ if frame.schema != VERSION => false,
            // Nothing reads an odd seed's list.
            CHANGES if slot.odd.is_some() && slot.answered => true,
            CHANGES => {
                let mut apply = || {
                    while body.has_remaining() {
                        match body.get_u8() {
                            PUT => {
                                let raw = parse_record_raw(&body)?;
                                if raw.canonical {
                                    let consumed = raw.consumed;
                                    let usable = raw.valid() && !ahead(raw.incarnation, unix_ms);
                                    let skip = !usable
                                        || slot.list.get(raw.id).is_some_and(|old| {
                                            (old.incarnation, old.version) > (raw.incarnation, raw.version)
                                        });
                                    if !skip {
                                        if raw.id == *id {
                                            slot.own_boot = Some((raw.incarnation, raw.version));
                                            if raw.incarnation == incarnation {
                                                slot.refused = None;
                                            }
                                        }
                                        *dirty |= slot.synced && !shown(raw.id, raw.incarnation, Some(raw.version));
                                        let shared = left.iter().chain(right.iter()).find_map(|(_, s)| {
                                            s.list.get(raw.id).filter(|o| {
                                                o.incarnation == raw.incarnation
                                                    && o.version == raw.version
                                                    && o.address == raw.address
                                                    && raw_meta_eq(&o.metadata, raw.meta_count, raw.meta_slice)
                                            })
                                        });
                                        let rec = match shared {
                                            Some(existing) => existing.clone(),
                                            None => Arc::new(raw.to_node_record()?),
                                        };
                                        if let Some(entry) = slot.list.get_mut(raw.id) {
                                            *entry = rec;
                                        } else {
                                            slot.list.insert(rec.id.clone(), rec);
                                        }
                                    }
                                    body.advance(consumed);
                                    continue;
                                }
                                let r = get_record(&mut body)?;
                                let newer =
                                    |old: &Arc<NodeRecord>| (old.incarnation, old.version) > (r.incarnation, r.version);
                                let usable = r.validate().is_ok() && !ahead(r.incarnation, unix_ms);
                                if !usable || slot.list.get(&r.id).is_some_and(newer) {
                                    continue;
                                }
                                if r.id == *id {
                                    slot.own_boot = Some((r.incarnation, r.version));
                                    if r.incarnation == incarnation {
                                        slot.refused = None;
                                    }
                                }
                                *dirty |= slot.synced && !shown(&r.id, r.incarnation, Some(r.version));
                                let shared = left.iter().chain(right.iter()).find_map(|(_, s)| {
                                    s.list.get(&r.id).filter(|o| {
                                        o.incarnation == r.incarnation && o.version == r.version && ***o == r
                                    })
                                });
                                let r = shared.cloned().unwrap_or_else(|| Arc::new(r));
                                if let Some(entry) = slot.list.get_mut(&r.id) {
                                    *entry = r;
                                } else {
                                    slot.list.insert(r.id.clone(), r);
                                }
                            }
                            REMOVE => {
                                let (gone_id, rest) = read_raw_str(&body)?;
                                let (inc_bytes, tail) = rest.split_first_chunk::<16>()?;
                                let gone_inc = u128::from_be_bytes(*inc_bytes);
                                let consumed = body.len() - tail.len();
                                if slot.list.get(gone_id).is_some_and(|r| r.incarnation == gone_inc) {
                                    slot.list.remove(gone_id);
                                    if gone_id == *id {
                                        slot.own_boot = None;
                                    }
                                    *dirty |= slot.synced && shown(gone_id, gone_inc, None);
                                }
                                // Dropped by a seed this session still reaches: tell it again.
                                if gone_id == *id && gone_inc == incarnation {
                                    slot.sent = None;
                                }
                                body.advance(consumed);
                            }
                            _ => return None,
                        }
                    }
                    (slot.list.len() <= MAX_MEMBERS).then_some(())
                };
                apply().is_some()
            }
            SYNCED if slot.answered => false,
            SYNCED if body == *ours => {
                (slot.synced, slot.answered, slot.odd) = (true, true, None);
                *dirty = true;
                // The wait before withdrawing counts from the last seed gained.
                self.minority_since = None;
                true
            }
            SYNCED => match get_timings(body) {
                Some(theirs) => {
                    if slot.odd.replace(theirs) != Some(theirs) {
                        out.push(NodeOut::Timings(entry_str.clone(), theirs));
                    }
                    slot.answered = true;
                    slot.list.clear();
                    slot.own_boot = None;
                    true
                }
                _ => false,
            },
            REFUSED => {
                self.refusals += 1;
                slot.refused = Some(match body.first() {
                    Some(&STALE) => DiscoveryError::Stale,
                    Some(&FULL) => DiscoveryError::Capacity,
                    _ => DiscoveryError::Invalid("refused by a seed"),
                });
                slot.sent = None;
                slot.retry_at = now + RETRY;
                true
            }
            _ => false,
        };
        if !ok {
            out.push(NodeOut::Close(entry_str.clone()));
        } else {
            self.tick(now, out);
        }
    }

    /// Brings what each seed was told in line with what it should know.
    pub fn tick(&mut self, now: Duration, out: &mut Vec<NodeOut>) {
        // A node that reaches too few seeds for too long leaves the ones it reaches, so that
        // it is in nobody's view, not in some.
        let attached = self.attached();
        if attached {
            self.minority_since = None;
            if let Thaw::Owed = self.thaw {
                self.thaw = Thaw::Until(now + self.timings.warm_up, 0);
            }
        } else {
            self.thaw = Thaw::Owed;
        }
        if let Thaw::Until(until, mut from) = self.thaw {
            let known = |r: &Arc<NodeRecord>| self.slots.iter().any(|(_, s)| s.synced && s.list.contains_key(&r.id));
            while self.view.get(from).is_some_and(known) {
                from += 1;
            }
            self.thaw = if now >= until || from == self.view.len() { Thaw::Done } else { Thaw::Until(until, from) };
        }
        let withdrawn = !attached && now >= *self.minority_since.get_or_insert(now) + WITHDRAW_AFTER;
        let live = self.live();
        let record = self.record.as_ref();
        let dirty = &mut self.dirty;
        self.slots.retain_mut(|(entry, slot)| {
            let retire = slot.retired && (live || slot.peer.is_none());
            let wanted = record.filter(|_| !(retire || withdrawn && slot.synced || slot.odd.is_some()));
            match wanted {
                _ if slot.peer.is_none() => {}
                Some(r) if slot.sent != Some(r.version) && now >= slot.retry_at => {
                    out.push(NodeOut::Send(entry.clone(), register_frame(r)));
                    slot.sent = Some(r.version);
                }
                None => {
                    slot.refused = None;
                    if slot.sent.take().is_some() {
                        out.push(NodeOut::Send(entry.clone(), frame(LEAVE, Bytes::new())));
                    }
                }
                _ => {}
            }
            if retire {
                *dirty = true;
                out.push(NodeOut::Retire(entry.clone()));
            }
            !retire
        });
    }

    /// The union of the attached seeds' lists, or `None` while frozen. The revision moves only
    /// when a member, its boot or its version does.
    pub fn view(&mut self) -> Option<(u64, &[Arc<NodeRecord>])> {
        if !self.live() {
            return None;
        }
        if std::mem::take(&mut self.dirty) {
            type SlotIter<'a> = std::iter::Peekable<std::collections::btree_map::Values<'a, String, Arc<NodeRecord>>>;
            let mut stack_iters: [Option<SlotIter<'_>>; MAX_SEEDS] = [const { None }; MAX_SEEDS];
            let mut stack_len = 0usize;
            let mut overflow_iters: Vec<SlotIter<'_>> = Vec::new();
            for (_, s) in &self.slots {
                if !s.synced {
                    continue;
                }
                let it = s.list.values().peekable();
                if stack_len < MAX_SEEDS && overflow_iters.is_empty() {
                    stack_iters[stack_len] = Some(it);
                    stack_len += 1;
                } else {
                    if overflow_iters.is_empty() {
                        overflow_iters.reserve(self.slots.len());
                        for slot_it in &mut stack_iters[..stack_len] {
                            if let Some(prev) = slot_it.take() {
                                overflow_iters.push(prev);
                            }
                        }
                        stack_len = 0;
                    }
                    overflow_iters.push(it);
                }
            }
            let mut merged: Vec<Arc<NodeRecord>> = Vec::with_capacity(self.view.len());
            if overflow_iters.is_empty() {
                let active = &mut stack_iters[..stack_len];
                loop {
                    if let Some(first_it) = active.first_mut().and_then(Option::as_mut)
                        && let Some(&first_rec) = first_it.peek()
                    {
                        let all_same = active[1..].iter_mut().all(|slot| {
                            slot.as_mut().and_then(|it| it.peek().copied()).is_some_and(|r| Arc::ptr_eq(r, first_rec))
                        });
                        if all_same {
                            for slot in active.iter_mut() {
                                if let Some(it) = slot.as_mut() {
                                    it.next();
                                }
                            }
                            merged.push(first_rec.clone());
                            continue;
                        }
                    }
                    let mut best: Option<&Arc<NodeRecord>> = None;
                    for slot in active.iter_mut() {
                        if let Some(it) = slot.as_mut()
                            && let Some(&r) = it.peek()
                        {
                            match best {
                                None => best = Some(r),
                                Some(b) if r.id < b.id => best = Some(r),
                                _ => {}
                            }
                        }
                    }
                    let Some(min_rec) = best else { break };
                    let min_id = min_rec.id.as_str();
                    let mut winner = min_rec;
                    for slot in active.iter_mut() {
                        if let Some(it) = slot.as_mut()
                            && let Some(&r) = it.peek()
                            && r.id.as_str() == min_id
                        {
                            let r = it.next().expect("peeked");
                            if !Arc::ptr_eq(r, winner)
                                && (r.incarnation, r.version) > (winner.incarnation, winner.version)
                            {
                                winner = r;
                            }
                        }
                    }
                    merged.push(winner.clone());
                }
            } else {
                loop {
                    let mut best: Option<&Arc<NodeRecord>> = None;
                    for it in &mut overflow_iters {
                        if let Some(&r) = it.peek() {
                            match best {
                                None => best = Some(r),
                                Some(b) if r.id < b.id => best = Some(r),
                                _ => {}
                            }
                        }
                    }
                    let Some(min_rec) = best else { break };
                    let min_id = min_rec.id.as_str();
                    let mut winner = min_rec;
                    for it in &mut overflow_iters {
                        if let Some(&r) = it.peek()
                            && r.id.as_str() == min_id
                        {
                            let r = it.next().expect("peeked");
                            if !Arc::ptr_eq(r, winner)
                                && (r.incarnation, r.version) > (winner.incarnation, winner.version)
                            {
                                winner = r;
                            }
                        }
                    }
                    merged.push(winner.clone());
                }
            }
            let same = merged.len() == self.view.len()
                && merged.iter().zip(&self.view).all(|(a, b)| {
                    Arc::ptr_eq(a, b) || (a.id == b.id && a.incarnation == b.incarnation && a.version == b.version)
                });
            if !same {
                self.view = merged;
                self.revision += 1;
            }
        }
        Some((self.revision, &self.view))
    }
}
