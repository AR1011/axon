//! The two state machines of Paxos leases (spec/paxos-leases.md), and the acceptor's log. No clock: every call is
//! handed `now`, monotonic, and where an epoch is picked or a floor set, `unix_us`. The log is read at the start and
//! its writes handed out as `FileOp`s, their results handed back.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::hash::{BuildHasherDefault, Hasher};
use std::ops::Index;
use std::sync::Arc;
use std::time::Duration;

use axon::files::{FileOp, Files, crc32};
use bytes::{Buf, BufMut, Bytes, BytesMut};

use crate::ownership::MAX_LEASE_VALUE_BYTES;
use crate::wire::{get_str, put_str, take};
use crate::{Holder, OwnershipError};

/// Fast deterministic non-cryptographic hasher for O(1) point lookups (never iterated in hash order).
#[derive(Default)]
struct FxHasher(u64);

impl Hasher for FxHasher {
    #[inline]
    fn finish(&self) -> u64 {
        self.0
    }

    #[inline]
    fn write(&mut self, mut bytes: &[u8]) {
        const K: u64 = 0x517c_c1b7_2722_0a95;
        let mut h = self.0;
        while bytes.len() >= 8 {
            let word =
                u64::from_ne_bytes([bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7]]);
            h = (h.rotate_left(5) ^ word).wrapping_mul(K);
            bytes = &bytes[8..];
        }
        if bytes.len() >= 4 {
            let word = u32::from_ne_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) as u64;
            h = (h.rotate_left(5) ^ word).wrapping_mul(K);
            bytes = &bytes[4..];
        }
        for &b in bytes {
            h = (h.rotate_left(5) ^ u64::from(b)).wrapping_mul(K);
        }
        self.0 = h;
    }

    #[inline]
    fn write_usize(&mut self, i: usize) {
        const K: u64 = 0x517c_c1b7_2722_0a95;
        self.0 = (self.0.rotate_left(5) ^ (i as u64)).wrapping_mul(K);
    }
}

type FxBuildHasher = BuildHasherDefault<FxHasher>;
type FxHashMap<K, V> = HashMap<K, V, FxBuildHasher>;

#[inline]
fn take_slice<'a>(buf: &mut &'a [u8], n: usize) -> Option<&'a [u8]> {
    let (head, tail) = buf.split_at_checked(n)?;
    *buf = tail;
    Some(head)
}

#[inline]
fn take_u8(buf: &mut &[u8]) -> Option<u8> {
    Some(take_slice(buf, 1)?[0])
}

#[inline]
fn take_u16(buf: &mut &[u8]) -> Option<u16> {
    let b = take_slice(buf, 2)?;
    Some(u16::from_be_bytes([b[0], b[1]]))
}

#[inline]
fn take_u32(buf: &mut &[u8]) -> Option<u32> {
    let b = take_slice(buf, 4)?;
    Some(u32::from_be_bytes([b[0], b[1], b[2], b[3]]))
}

#[inline]
fn take_u64(buf: &mut &[u8]) -> Option<u64> {
    let b = take_slice(buf, 8)?;
    Some(u64::from_be_bytes([b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]]))
}

#[inline]
fn take_str_slice<'a>(buf: &mut &'a [u8]) -> Option<&'a str> {
    let len = take_u16(buf)? as usize;
    std::str::from_utf8(take_slice(buf, len)?).ok()
}

fn intern_node(nodes: &mut Vec<Arc<str>>, node: &str) -> Arc<str> {
    if let Some(existing) = nodes.iter().find(|n| &***n == node) {
        return existing.clone();
    }
    let arc: Arc<str> = Arc::from(node);
    if nodes.len() < 64 {
        nodes.push(arc.clone());
    }
    arc
}

/// The route's schema: `Cluster::serve` refuses any other, so bodies carry none.
pub(crate) const SCHEMA: u16 = 3;
/// The schema of `held_by`'s route, its own: 4 asks for lapsed leases with a tag, where 3 sent an empty node, which an
/// acceptor of an older build reads as a node of that name and answers with nothing.
pub(crate) const HELD_SCHEMA: u16 = 4;
/// The schema of `axon.lease.meta` (read-only quorum inspect and epoch-fenced metadata writes).
pub(crate) const META_SCHEMA: u16 = 1;
pub(crate) const MAX_ITEMS: usize = 512;
/// Requests one proposer has in flight to one acceptor in each lane for partial batches. What it asks meanwhile waits
/// and then leaves as one request, so a burst of keys costs a few requests, not one per key.
const IN_FLIGHT: usize = 1;
/// Max concurrent requests per acceptor in the quick lane when pipelining full batches (e.g. large renewals).
/// Kept to the quick lane so releases in the logged lane never overtake in-flight grants.
const PIPE_IN_FLIGHT: usize = 16;
/// The lanes of requests to one acceptor, so that one whose answers wait for its log never holds up one whose answers
/// do not, and a renewal waits for no other key's write. Prepares, and renewals of a ballot the acceptor accepted
/// (logged before it answered), go quick; grants, releases and renewals it may grant now are logged.
const QUICK: usize = 0;
const LOGGED: usize = 1;
const BATCH_BYTES: usize = 64 * 1024;
pub(crate) const MAX_LEASE: Duration = Duration::from_secs(300);
/// How far ahead of a node's clock, in µs, an epoch it admits, remembers or reads back may be: a day. A member picks
/// its clock or one above the highest epoch it saw, so an honest epoch is within the skew of some clock, and one
/// further ahead would park a key, or the floor, where no honest epoch could follow (spec/paxos-leases.md §2.3).
const MAX_AHEAD: u64 = 86_400_000_000;

/// Whether `epoch` is more than `MAX_AHEAD` ahead of `unix_us`.
pub(crate) fn too_far(epoch: u64, unix_us: u64) -> bool {
    epoch > unix_us.saturating_add(MAX_AHEAD)
}

const PREPARE: u8 = 1;
const PROPOSE: u8 = 2;
const RELEASE: u8 = 3;

const PROMISED: u8 = 1;
const ACCEPTED: u8 = 2;
const REFUSED: u8 = 3;
const WARMING: u8 = 4;
const FULL: u8 = 5;

/// `node` names one process: the node id and its incarnation, so a restarted node does not take
/// the leases of the process before it for its own.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Ballot {
    pub epoch: u64,
    pub node: Arc<str>,
}

impl Ballot {
    /// Only a larger epoch, or the very ballot promised: two nodes never win with one epoch, so
    /// the epoch alone fences. The model found the usual `(epoch, node)` order breaks that.
    #[inline]
    fn admits(&self, epoch: u64, node: &str) -> bool {
        epoch > self.epoch || (epoch == self.epoch && *self.node == *node)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Item {
    pub key: Arc<str>,
    pub ballot: Ballot,
    pub kind: Kind,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Kind {
    Prepare,
    /// For how long.
    Propose(Duration),
    Release,
}

impl Item {
    #[cfg(test)]
    #[allow(dead_code)]
    fn size(&self) -> usize {
        self.key.len() + self.ballot.node.len() + 24
    }
}

/// The node of a ballot's process, `node/incarnation`.
pub(crate) fn node_of(process: &str) -> &str {
    process.rsplit_once('/').map_or(process, |(node, _)| node)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Answer {
    /// The process of another node whose live lease the acceptor holds for the key, if any.
    Promised(Option<Arc<str>>),
    /// Also the answer to a release.
    Accepted,
    /// With the epoch it promised.
    Refused(u64),
    /// Restarted less than a lease time ago.
    Warming,
    Full,
}

/// One proposer sends the whole request, so its name goes once, ahead of the items.
pub(crate) fn encode_items(items: &[Item]) -> Bytes {
    let node = items.first().map_or("", |i| &i.ballot.node);
    debug_assert!(items.iter().all(|i| *i.ballot.node == *node), "one proposer per request");
    let cap = 4
        + node.len()
        + items
            .iter()
            .map(|i| 11 + i.key.len() + if matches!(i.kind, Kind::Propose(_)) { 4 } else { 0 })
            .sum::<usize>();
    let mut out = BytesMut::with_capacity(cap);
    out.put_u16(items.len() as u16);
    put_str(&mut out, node);
    for Item { key, ballot, kind } in items {
        out.put_u8(match kind {
            Kind::Prepare => PREPARE,
            Kind::Propose(_) => PROPOSE,
            Kind::Release => RELEASE,
        });
        put_str(&mut out, key);
        out.put_u64(ballot.epoch);
        if let Kind::Propose(lease) = kind {
            out.put_u32(lease.as_millis().min(u32::MAX as u128) as u32);
        }
    }
    out.freeze()
}

pub(crate) type BorrowedItem<'a> = (&'a str, u64, Kind);

/// Zero-copy decode of wire items into borrowed key slices for acceptor fast paths.
pub(crate) fn decode_items_borrowed(mut buf: &[u8]) -> Option<(&str, Vec<BorrowedItem<'_>>)> {
    let n = take_u16(&mut buf)? as usize;
    if n > MAX_ITEMS {
        return None;
    }
    let node = take_str_slice(&mut buf)?;
    let mut items = Vec::with_capacity(n);
    for _ in 0..n {
        let code = take_u8(&mut buf)?;
        let key = take_str_slice(&mut buf)?;
        let epoch = take_u64(&mut buf)?;
        let kind = match code {
            PREPARE => Kind::Prepare,
            PROPOSE => Kind::Propose(Duration::from_millis(take_u32(&mut buf)?.into())),
            RELEASE => Kind::Release,
            _ => return None,
        };
        items.push((key, epoch, kind));
    }
    buf.is_empty().then_some((node, items))
}

#[cfg(test)]
pub(crate) fn decode_items(body: Bytes) -> Option<Vec<Item>> {
    let (node, raw) = decode_items_borrowed(&body)?;
    let node: Arc<str> = Arc::from(node);
    Some(
        raw.into_iter()
            .map(|(key, epoch, kind)| Item { key: Arc::from(key), ballot: Ballot { epoch, node: node.clone() }, kind })
            .collect(),
    )
}

pub(crate) fn encode_answers(answers: &[Answer]) -> Bytes {
    let cap = 2 + answers
        .iter()
        .map(|a| match a {
            Answer::Promised(Some(other)) => 4 + other.len(),
            Answer::Promised(None) => 2,
            Answer::Refused(_) => 9,
            Answer::Accepted | Answer::Warming | Answer::Full => 1,
        })
        .sum::<usize>();
    let mut out = BytesMut::with_capacity(cap);
    out.put_u16(answers.len() as u16);
    for answer in answers {
        match answer {
            Answer::Promised(other) => {
                out.put_u8(PROMISED);
                out.put_u8(other.is_some().into());
                if let Some(other) = other {
                    put_str(&mut out, other);
                }
            }
            Answer::Accepted => out.put_u8(ACCEPTED),
            Answer::Refused(epoch) => {
                out.put_u8(REFUSED);
                out.put_u64(*epoch);
            }
            Answer::Warming => out.put_u8(WARMING),
            Answer::Full => out.put_u8(FULL),
        }
    }
    out.freeze()
}

pub(crate) fn decode_answers(body: Bytes) -> Option<Vec<Answer>> {
    let mut buf = &body[..];
    let n = take_u16(&mut buf)? as usize;
    if n > MAX_ITEMS {
        return None;
    }
    let mut answers = Vec::with_capacity(n);
    for _ in 0..n {
        answers.push(match take_u8(&mut buf)? {
            PROMISED => {
                let has = take_u8(&mut buf)?;
                if has > 1 {
                    return None;
                }
                Answer::Promised(if has == 1 { Some(Arc::from(take_str_slice(&mut buf)?)) } else { None })
            }
            ACCEPTED => Answer::Accepted,
            REFUSED => Answer::Refused(take_u64(&mut buf)?),
            WARMING => Answer::Warming,
            FULL => Answer::Full,
            _ => return None,
        });
    }
    buf.is_empty().then_some(answers)
}

/// Most bytes of keys in one answer to `held_by`, well inside a frame: a longer list is asked for page by page.
const HELD_PAGE: usize = 64 << 10;
/// How long a lease that ran out unreleased stays listed by `held_by`. A node is seen gone well within it, however
/// short the lease: the transport's idle timeout, a keepalive and `rebalance_settle`.
const LISTED: Duration = Duration::from_secs(60);

fn put_strs<'a>(out: &mut BytesMut, strs: impl IntoIterator<Item = &'a str>) {
    strs.into_iter().for_each(|s| put_str(out, s));
}

fn get_strs(mut body: Bytes) -> Option<Vec<String>> {
    let mut strs = Vec::new();
    while !body.is_empty() {
        strs.push(get_str(&mut body)?);
    }
    Some(strs)
}

/// Asks `held_by`: `0 | node` or `1` for lapsed leases, the key after which the page starts (empty for the first), then
/// each kind.
pub(crate) fn encode_held_ask(holder: Holder<'_>, after: &str, kinds: &[String]) -> Bytes {
    let mut out = BytesMut::new();
    match holder {
        Holder::Node(node) => {
            out.put_u8(0);
            put_str(&mut out, node);
        }
        Holder::Lapsed => out.put_u8(1),
    }
    put_strs(&mut out, [after].into_iter().chain(kinds.iter().map(String::as_str)));
    out.freeze()
}

/// The node asked about, `None` for lapsed leases, the key after which the page starts, and the kinds.
pub(crate) fn decode_held_ask(mut body: Bytes) -> Option<(Option<String>, String, Vec<String>)> {
    let node = match take(&mut body, 1)?.get_u8() {
        0 => Some(get_str(&mut body)?),
        1 => None,
        _ => return None,
    };
    let mut strs = get_strs(body)?.into_iter();
    Some((node, strs.next()?, strs.collect()))
}

/// The answer to `held_by`: whether another page follows, then each key.
pub(crate) fn encode_held(keys: &[Arc<str>], more: bool) -> Bytes {
    let cap = 1 + keys.iter().map(|k| 2 + k.len()).sum::<usize>();
    let mut out = BytesMut::with_capacity(cap);
    out.put_u8(more.into());
    put_strs(&mut out, keys.iter().map(|k| &**k));
    out.freeze()
}

pub(crate) fn decode_held(body: Bytes) -> Option<(Vec<String>, bool)> {
    let mut buf = &body[..];
    let more = take_u8(&mut buf)?;
    if more > 1 {
        return None;
    }
    let mut strs = Vec::with_capacity(buf.len() / 16);
    while !buf.is_empty() {
        strs.push(take_str_slice(&mut buf)?.to_owned());
    }
    Some((strs, more == 1))
}

const META_INSPECT: u8 = 1;
const META_PUT_VALUE: u8 = 2;
const META_TRANSFER: u8 = 3;
const META_WATCH: u8 = 4;

const META_INSPECTED: u8 = 1;
const META_ACCEPTED: u8 = 2;
const META_REFUSED: u8 = 3;
const META_WARMING: u8 = 4;
const META_FULL: u8 = 5;
const META_WATCHED: u8 = 6;

/// Committed opaque metadata payload bound to a lease key, ordered strictly by `(epoch, seq)`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct StoredValue {
    pub epoch: u64,
    pub seq: u64,
    pub data: Option<Bytes>,
}

/// Zero-copy borrowed request on the `axon.lease.meta` endpoint.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum MetaReqBorrowed<'a> {
    Inspect {
        key: &'a str,
    },
    PutValue {
        key: &'a str,
        epoch: u64,
        node: &'a str,
        seq: u64,
        value: Option<Bytes>,
    },
    Transfer {
        key: &'a str,
        epoch: u64,
        node: &'a str,
        target_node: &'a str,
        grace_ms: u32,
        value: Option<(u64, Bytes)>,
    },
    Watch {
        key: &'a str,
        since_version: u64,
        hold_ms: u32,
    },
}

/// Reply on the `axon.lease.meta` endpoint.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum MetaRep {
    Inspected { live_holder: Option<(u64, Arc<str>)>, promise_epoch: u64, value: Option<StoredValue> },
    Accepted,
    Refused(u64),
    Warming,
    Full,
    Watched(u64),
}

fn put_opt_bytes(out: &mut BytesMut, value: Option<&Bytes>) {
    match value {
        Some(data) => {
            out.put_u8(1);
            out.put_u16(data.len() as u16);
            out.put_slice(data);
        }
        None => out.put_u8(0),
    }
}

#[inline]
fn take_opt_bytes_ref(body: &Bytes, buf: &mut &[u8]) -> Option<Option<Bytes>> {
    match take_u8(buf)? {
        0 => Some(None),
        1 => {
            let len = take_u16(buf)? as usize;
            if len > MAX_LEASE_VALUE_BYTES {
                return None;
            }
            Some(Some(body.slice_ref(take_slice(buf, len)?)))
        }
        _ => None,
    }
}

pub(crate) fn encode_meta_inspect(key: &str) -> Bytes {
    let mut out = BytesMut::with_capacity(3 + key.len());
    out.put_u8(META_INSPECT);
    put_str(&mut out, key);
    out.freeze()
}

pub(crate) fn encode_meta_put_value(key: &str, epoch: u64, node: &str, seq: u64, value: Option<&Bytes>) -> Bytes {
    let val_len = value.map_or(1, |v| 3 + v.len());
    let cap = 1 + (2 + key.len()) + 8 + (2 + node.len()) + 8 + val_len;
    let mut out = BytesMut::with_capacity(cap);
    out.put_u8(META_PUT_VALUE);
    put_str(&mut out, key);
    out.put_u64(epoch);
    put_str(&mut out, node);
    out.put_u64(seq);
    put_opt_bytes(&mut out, value);
    out.freeze()
}

pub(crate) fn encode_meta_transfer(
    key: &str,
    epoch: u64,
    node: &str,
    target_node: &str,
    grace: Duration,
    value: Option<(u64, &Bytes)>,
) -> Bytes {
    let val_len = value.map_or(1, |(_, d)| 1 + 8 + 2 + d.len());
    let cap = 1 + (2 + key.len()) + 8 + (2 + node.len()) + (2 + target_node.len()) + 4 + val_len;
    let mut out = BytesMut::with_capacity(cap);
    out.put_u8(META_TRANSFER);
    put_str(&mut out, key);
    out.put_u64(epoch);
    put_str(&mut out, node);
    put_str(&mut out, target_node);
    out.put_u32(grace.as_millis().min(u32::MAX as u128) as u32);
    match value {
        Some((seq, data)) => {
            out.put_u8(1);
            out.put_u64(seq);
            out.put_u16(data.len() as u16);
            out.put_slice(data);
        }
        None => out.put_u8(0),
    }
    out.freeze()
}

pub(crate) fn encode_meta_watch(key: &str, since_version: u64, hold: Duration) -> Bytes {
    let mut out = BytesMut::with_capacity(1 + 2 + key.len() + 8 + 4);
    out.put_u8(META_WATCH);
    put_str(&mut out, key);
    out.put_u64(since_version);
    out.put_u32(hold.as_millis().min(u32::MAX as u128) as u32);
    out.freeze()
}

pub(crate) fn decode_meta_req_borrowed(body: &Bytes) -> Option<MetaReqBorrowed<'_>> {
    let mut buf = &body[..];
    let req = match take_u8(&mut buf)? {
        META_INSPECT => MetaReqBorrowed::Inspect { key: take_str_slice(&mut buf)? },
        META_PUT_VALUE => {
            let key = take_str_slice(&mut buf)?;
            let epoch = take_u64(&mut buf)?;
            let node = take_str_slice(&mut buf)?;
            let seq = take_u64(&mut buf)?;
            let value = take_opt_bytes_ref(body, &mut buf)?;
            MetaReqBorrowed::PutValue { key, epoch, node, seq, value }
        }
        META_TRANSFER => {
            let key = take_str_slice(&mut buf)?;
            let epoch = take_u64(&mut buf)?;
            let node = take_str_slice(&mut buf)?;
            let target_node = take_str_slice(&mut buf)?;
            let grace_ms = take_u32(&mut buf)?;
            let value = match take_u8(&mut buf)? {
                0 => None,
                1 => {
                    let seq = take_u64(&mut buf)?;
                    let len = take_u16(&mut buf)? as usize;
                    if len > MAX_LEASE_VALUE_BYTES {
                        return None;
                    }
                    let data = body.slice_ref(take_slice(&mut buf, len)?);
                    Some((seq, data))
                }
                _ => return None,
            };
            MetaReqBorrowed::Transfer { key, epoch, node, target_node, grace_ms, value }
        }
        META_WATCH => {
            let key = take_str_slice(&mut buf)?;
            let since_version = take_u64(&mut buf)?;
            let hold_ms = take_u32(&mut buf)?;
            MetaReqBorrowed::Watch { key, since_version, hold_ms }
        }
        _ => return None,
    };
    buf.is_empty().then_some(req)
}

pub(crate) fn encode_meta_rep(rep: &MetaRep) -> Bytes {
    match rep {
        MetaRep::Inspected { live_holder, promise_epoch, value } => {
            let holder_len = live_holder.as_ref().map_or(1, |(_, n)| 1 + 8 + 2 + n.len());
            let val_len = value.as_ref().map_or(1, |v| 1 + 8 + 8 + v.data.as_ref().map_or(1, |d| 3 + d.len()));
            let mut out = BytesMut::with_capacity(1 + holder_len + 8 + val_len);
            out.put_u8(META_INSPECTED);
            match live_holder {
                Some((epoch, node)) => {
                    out.put_u8(1);
                    out.put_u64(*epoch);
                    put_str(&mut out, node);
                }
                None => out.put_u8(0),
            }
            out.put_u64(*promise_epoch);
            match value {
                Some(v) => {
                    out.put_u8(1);
                    out.put_u64(v.epoch);
                    out.put_u64(v.seq);
                    put_opt_bytes(&mut out, v.data.as_ref());
                }
                None => out.put_u8(0),
            }
            out.freeze()
        }
        MetaRep::Accepted => Bytes::from_static(&[META_ACCEPTED]),
        MetaRep::Refused(epoch) => {
            let mut out = BytesMut::with_capacity(9);
            out.put_u8(META_REFUSED);
            out.put_u64(*epoch);
            out.freeze()
        }
        MetaRep::Warming => Bytes::from_static(&[META_WARMING]),
        MetaRep::Full => Bytes::from_static(&[META_FULL]),
        MetaRep::Watched(version) => {
            let mut out = BytesMut::with_capacity(9);
            out.put_u8(META_WATCHED);
            out.put_u64(*version);
            out.freeze()
        }
    }
}

pub(crate) fn decode_meta_rep(body: Bytes) -> Option<MetaRep> {
    let mut buf = &body[..];
    let rep = match take_u8(&mut buf)? {
        META_INSPECTED => {
            let live_holder = match take_u8(&mut buf)? {
                0 => None,
                1 => {
                    let epoch = take_u64(&mut buf)?;
                    let node = Arc::from(take_str_slice(&mut buf)?);
                    Some((epoch, node))
                }
                _ => return None,
            };
            let promise_epoch = take_u64(&mut buf)?;
            let value = match take_u8(&mut buf)? {
                0 => None,
                1 => {
                    let epoch = take_u64(&mut buf)?;
                    let seq = take_u64(&mut buf)?;
                    let data = take_opt_bytes_ref(&body, &mut buf)?;
                    Some(StoredValue { epoch, seq, data })
                }
                _ => return None,
            };
            MetaRep::Inspected { live_holder, promise_epoch, value }
        }
        META_ACCEPTED => MetaRep::Accepted,
        META_REFUSED => MetaRep::Refused(take_u64(&mut buf)?),
        META_WARMING => MetaRep::Warming,
        META_FULL => MetaRep::Full,
        META_WATCHED => MetaRep::Watched(take_u64(&mut buf)?),
        _ => return None,
    };
    buf.is_empty().then_some(rep)
}

struct Slot {
    promise: Ballot,
    lease: Option<(Ballot, Duration)>,
    value: Option<StoredValue>,
    /// Short directed-transfer reservation `(target_node_id, expires_at)`.
    preferred_next: Option<(Arc<str>, Duration)>,
    /// Monotonic acceptor-local change version bumped on ownership/value transitions.
    change_ver: u64,
    touched: Duration,
    /// The log's frame of its last grant, release, or value write: an answer about the key waits until it is synced.
    logged: u64,
}

impl Slot {
    fn live(&self, now: Duration) -> Option<&Ballot> {
        self.lease.as_ref().filter(|(_, until)| now < *until).map(|(b, _)| b)
    }

    fn preferred(&self, now: Duration) -> Option<&Arc<str>> {
        self.preferred_next.as_ref().filter(|(_, until)| now < *until).map(|(target, _)| target)
    }

    /// Whether its lease, live or run out, was granted under `(epoch, node)`.
    #[inline]
    fn held_under_parts(&self, epoch: u64, node: &str) -> bool {
        self.lease.as_ref().is_some_and(|(b, _)| b.epoch == epoch && *b.node == *node)
    }

    #[inline]
    fn has_live_value(&self) -> bool {
        self.value.as_ref().is_some_and(|v| v.data.is_some())
    }

    #[inline]
    fn evict_at(&self, wait: Duration) -> Duration {
        let touch_end = self.touched + wait;
        let pref_end = self.preferred_next.as_ref().map_or(Duration::ZERO, |(_, until)| *until + wait);
        let base = touch_end.max(pref_end);
        match &self.lease {
            Some((_, until)) => (*until + wait.max(LISTED)).max(base),
            None if self.has_live_value() => Duration::MAX,
            None => base,
        }
    }
}

/// Deterministic O(1)-lookup slot table: `index` is never iterated (only `entries` is).
struct SlotTable {
    entries: Vec<Option<(Arc<str>, Slot)>>,
    free: Vec<usize>,
    index: FxHashMap<Arc<str>, usize>,
}

impl SlotTable {
    fn new() -> Self {
        Self { entries: Vec::new(), free: Vec::new(), index: FxHashMap::default() }
    }

    fn with_capacity(cap: usize) -> Self {
        Self {
            entries: Vec::with_capacity(cap),
            free: Vec::new(),
            index: FxHashMap::with_capacity_and_hasher(cap, FxBuildHasher::default()),
        }
    }

    #[inline]
    fn len(&self) -> usize {
        self.index.len()
    }

    #[inline]
    fn get(&self, key: &str) -> Option<&Slot> {
        let &idx = self.index.get(key)?;
        self.entries[idx].as_ref().map(|(_, s)| s)
    }

    #[inline]
    fn get_mut(&mut self, key: &str) -> Option<&mut Slot> {
        let &idx = self.index.get(key)?;
        self.entries[idx].as_mut().map(|(_, s)| s)
    }

    fn insert_new(&mut self, key: Arc<str>, slot: Slot) -> &mut Slot {
        let idx = if let Some(idx) = self.free.pop() {
            self.entries[idx] = Some((key.clone(), slot));
            idx
        } else {
            let idx = self.entries.len();
            self.entries.push(Some((key.clone(), slot)));
            idx
        };
        self.index.insert(key, idx);
        &mut self.entries[idx].as_mut().expect("just inserted").1
    }

    fn remove(&mut self, key: &str) -> Option<Slot> {
        let idx = self.index.remove(key)?;
        self.free.push(idx);
        self.entries[idx].take().map(|(_, s)| s)
    }

    fn retain(&mut self, mut f: impl FnMut(&Arc<str>, &mut Slot) -> bool) {
        for idx in 0..self.entries.len() {
            let keep = match self.entries[idx].as_mut() {
                Some((key, slot)) => f(key, slot),
                None => continue,
            };
            if !keep && let Some((key, _)) = self.entries[idx].take() {
                self.index.remove(&key);
                self.free.push(idx);
            }
        }
    }

    fn iter(&self) -> impl Iterator<Item = (&Arc<str>, &Slot)> {
        self.entries.iter().filter_map(|e| e.as_ref().map(|(k, s)| (k, s)))
    }

    fn values(&self) -> impl Iterator<Item = &Slot> {
        self.entries.iter().filter_map(|e| e.as_ref().map(|(_, s)| s))
    }
}

impl Index<&str> for SlotTable {
    type Output = Slot;

    fn index(&self, key: &str) -> &Self::Output {
        self.get(key).expect("no slot for key")
    }
}

/// The acceptor's log: who holds each key, so that a restart of every acceptor at once still lists the keys a node
/// held. One file of frames `len u32 | crc u32 | body`, big-endian: a header (`AXLS`, the version, the configuration's
/// protocol id), then a frame per change of a key's holder (`GRANT` key, epoch, holder), per release (`RELEASE` key,
/// epoch) and per lapsed lease the sweep forgets (`FORGET` key). Renewals write nothing. A rewrite replaces the file
/// whole with the header, one `GRANT` per lease and `TOP` (the highest epoch granted), so the epochs of leases released
/// or forgotten still raise the floor of the next start. A build that does not know `TOP` reads up to it.
const LOG_FILE: &str = "leases.log";
const LOG_MAGIC: &[u8; 4] = b"AXLS";
/// Version 1 kept numbered files, `leases-<n>.log`: they are not read, and left where they are.
const LOG_VERSION: u16 = 2;
const LOG_HEADER: u8 = 0;
const LOG_GRANT: u8 = 1;
const LOG_RELEASE: u8 = 2;
const LOG_FORGET: u8 = 3;
const LOG_TOP: u8 = 4;
const LOG_VALUE: u8 = 5;
/// The log is rewritten once it holds this much and four times what its leases would take rewritten: three quarters
/// of it dead, released, forgotten or granted again, never because it holds more leases.
const COMPACT_AT: u64 = 1 << 20;
/// Bytes of frames not handed to a write yet past which a request that would grant a key is not answered.
const MAX_UNWRITTEN: usize = 4 << 20;

#[cfg(test)]
#[derive(Clone, Debug, PartialEq, Eq)]
enum Record {
    Grant(Arc<str>, Ballot),
    Release(Arc<str>, u64),
    Forget(Arc<str>),
    Top(u64),
    Value(Arc<str>, StoredValue),
}

#[inline]
fn put_frame(out: &mut BytesMut, body: impl FnOnce(&mut BytesMut)) {
    let at = out.len();
    out.put_u64(0);
    body(out);
    let len = (out.len() - at - 8) as u32;
    let crc = crc32(&out[at + 8..]);
    out[at..at + 4].copy_from_slice(&len.to_be_bytes());
    out[at + 4..at + 8].copy_from_slice(&crc.to_be_bytes());
}

fn put_log_header(out: &mut BytesMut, protocol: u64) {
    put_frame(out, |out| {
        out.put_u8(LOG_HEADER);
        out.put_slice(LOG_MAGIC);
        out.put_u16(LOG_VERSION);
        out.put_u64(protocol);
    });
}

#[inline]
fn put_grant(out: &mut BytesMut, key: &str, epoch: u64, node: &str) {
    put_frame(out, |out| {
        out.put_u8(LOG_GRANT);
        put_str(out, key);
        out.put_u64(epoch);
        put_str(out, node);
    });
}

#[inline]
fn put_release(out: &mut BytesMut, key: &str, epoch: u64) {
    put_frame(out, |out| {
        out.put_u8(LOG_RELEASE);
        put_str(out, key);
        out.put_u64(epoch);
    });
}

#[inline]
fn put_forget(out: &mut BytesMut, key: &str) {
    put_frame(out, |out| {
        out.put_u8(LOG_FORGET);
        put_str(out, key);
    });
}

#[inline]
fn put_top(out: &mut BytesMut, epoch: u64) {
    put_frame(out, |out| {
        out.put_u8(LOG_TOP);
        out.put_u64(epoch);
    });
}

#[inline]
fn put_value(out: &mut BytesMut, key: &str, value: &StoredValue) {
    let val_len = value.data.as_ref().map_or(1, |d| 3 + d.len());
    out.reserve(8 + 1 + 2 + key.len() + 16 + val_len);
    put_frame(out, |out| {
        out.put_u8(LOG_VALUE);
        put_str(out, key);
        out.put_u64(value.epoch);
        out.put_u64(value.seq);
        put_opt_bytes(out, value.data.as_ref());
    });
}

#[cfg(test)]
fn put_record(out: &mut BytesMut, record: &Record) {
    match record {
        Record::Grant(key, ballot) => put_grant(out, key, ballot.epoch, &ballot.node),
        Record::Release(key, epoch) => put_release(out, key, *epoch),
        Record::Forget(key) => put_forget(out, key),
        Record::Top(epoch) => put_top(out, *epoch),
        Record::Value(key, value) => put_value(out, key, value),
    }
}

/// Validated log header: returns `(written_for_protocol, remaining_bytes)` or `None`.
fn parse_log_header(mut data: &[u8]) -> Option<(u64, &[u8])> {
    let len = take_u32(&mut data)? as usize;
    let crc = take_u32(&mut data)?;
    let mut header = take_slice(&mut data, len)?;
    if crc32(header) != crc {
        return None;
    }
    if header.len() != 15
        || take_u8(&mut header)? != LOG_HEADER
        || take_slice(&mut header, 4)? != LOG_MAGIC
        || take_u16(&mut header)? != LOG_VERSION
    {
        return None;
    }
    let protocol = take_u64(&mut header)?;
    Some((protocol, data))
}

enum RawRecord<'a> {
    Grant(&'a str, u64, &'a str),
    Release(&'a str, u64),
    Forget(&'a str),
    Top(u64),
    Value(&'a str, u64, u64, Option<&'a [u8]>),
}

/// Streams valid frames after the header, calling `on_record` until a torn frame, bad CRC, or malformed body.
fn stream_log_records(mut data: &[u8], mut on_record: impl FnMut(RawRecord<'_>)) {
    while let Some(len) = take_u32(&mut data) {
        let Some(crc) = take_u32(&mut data) else { break };
        let Some(mut body) = take_slice(&mut data, len as usize) else { break };
        if crc32(body) != crc {
            break;
        }
        let Some(code) = take_u8(&mut body) else { break };
        let rec = match code {
            LOG_TOP => {
                let Some(epoch) = take_u64(&mut body) else { break };
                RawRecord::Top(epoch)
            }
            LOG_GRANT => {
                let Some(key) = take_str_slice(&mut body) else { break };
                let Some(epoch) = take_u64(&mut body) else { break };
                let Some(node) = take_str_slice(&mut body) else { break };
                RawRecord::Grant(key, epoch, node)
            }
            LOG_RELEASE => {
                let Some(key) = take_str_slice(&mut body) else { break };
                let Some(epoch) = take_u64(&mut body) else { break };
                RawRecord::Release(key, epoch)
            }
            LOG_FORGET => {
                let Some(key) = take_str_slice(&mut body) else { break };
                RawRecord::Forget(key)
            }
            LOG_VALUE => {
                let Some(key) = take_str_slice(&mut body) else { break };
                let Some(epoch) = take_u64(&mut body) else { break };
                let Some(seq) = take_u64(&mut body) else { break };
                let Some(has) = take_u8(&mut body) else { break };
                let data = match has {
                    0 => None,
                    1 => {
                        let Some(vlen) = take_u16(&mut body) else { break };
                        let vlen = vlen as usize;
                        if vlen > MAX_LEASE_VALUE_BYTES {
                            break;
                        }
                        let Some(slice) = take_slice(&mut body, vlen) else { break };
                        Some(slice)
                    }
                    _ => break,
                };
                RawRecord::Value(key, epoch, seq, data)
            }
            _ => break,
        };
        if !body.is_empty() {
            break;
        }
        on_record(rec);
    }
}

/// The protocol id the log was written for and its records, up to its first frame that is torn or fails its CRC, or
/// `None` when it does not begin with a header of this version.
#[cfg(test)]
fn decode_log(data: Bytes) -> Option<(u64, Vec<Record>)> {
    let (protocol, rest) = parse_log_header(&data)?;
    let mut records = Vec::new();
    let mut nodes = Vec::new();
    stream_log_records(rest, |rec| match rec {
        RawRecord::Grant(key, epoch, node) => {
            let node = intern_node(&mut nodes, node);
            records.push(Record::Grant(Arc::from(key), Ballot { epoch, node }));
        }
        RawRecord::Release(key, epoch) => records.push(Record::Release(Arc::from(key), epoch)),
        RawRecord::Forget(key) => records.push(Record::Forget(Arc::from(key))),
        RawRecord::Top(epoch) => records.push(Record::Top(epoch)),
        RawRecord::Value(key, epoch, seq, data) => records
            .push(Record::Value(Arc::from(key), StoredValue { epoch, seq, data: data.map(Bytes::copy_from_slice) })),
    });
    Some((protocol, records))
}

/// What an acceptor's log held when it started: the leases it accepted and that were not released, any durable
/// epoch-fenced metadata values, and the highest epoch it granted.
#[cfg(test)]
#[derive(Default)]
pub(crate) struct Stored {
    pub leases: BTreeMap<Arc<str>, Ballot>,
    pub values: BTreeMap<Arc<str>, StoredValue>,
    pub top: u64,
}

#[cfg(test)]
impl Stored {
    /// Replays the log written for `protocol`. One of another version holds nothing, and one of another configuration
    /// only its highest epoch: raising the floor only refuses more, so epochs grow across a change of `lease`, `drift`
    /// or acceptors too. A `leases.log` that cannot be read, or is a directory, fails the start, naming it: the
    /// rewrite could not replace it.
    pub async fn load(files: &dyn Files, protocol: u64) -> std::io::Result<Self> {
        let mut stored = Stored::default();
        if !files.list().await?.iter().any(|(name, _)| name == LOG_FILE) {
            return Ok(stored);
        }
        let data = files.read(LOG_FILE).await.map_err(|e| std::io::Error::new(e.kind(), format!("{LOG_FILE}: {e}")))?;
        let Some((written_for, rest)) = parse_log_header(&data) else {
            return Ok(stored);
        };
        let mut nodes = Vec::new();
        stream_log_records(rest, |rec| match rec {
            RawRecord::Grant(key, epoch, node) => {
                stored.top = stored.top.max(epoch);
                if written_for == protocol {
                    let node = intern_node(&mut nodes, node);
                    if let Some(existing) = stored.leases.get_mut(key) {
                        *existing = Ballot { epoch, node };
                    } else {
                        stored.leases.insert(Arc::from(key), Ballot { epoch, node });
                    }
                }
            }
            RawRecord::Release(key, epoch) => {
                if written_for == protocol && stored.leases.get(key).is_some_and(|b| b.epoch == epoch) {
                    stored.leases.remove(key);
                }
            }
            RawRecord::Forget(key) => {
                if written_for == protocol {
                    stored.leases.remove(key);
                }
            }
            RawRecord::Top(epoch) => {
                stored.top = stored.top.max(epoch);
            }
            RawRecord::Value(key, epoch, seq, data) => {
                stored.top = stored.top.max(epoch);
                if written_for == protocol {
                    let newer = stored.values.get(key).is_none_or(|cur| (epoch, seq) >= (cur.epoch, cur.seq));
                    if newer {
                        stored
                            .values
                            .insert(Arc::from(key), StoredValue { epoch, seq, data: data.map(Bytes::copy_from_slice) });
                    }
                }
            }
        });
        Ok(stored)
    }
}

/// Fast-path streaming log replay directly into a `SlotTable`, avoiding intermediate `Vec<Record>` and `BTreeMap`.
pub(crate) struct LoadedLog {
    slots: SlotTable,
    nodes: Vec<Arc<str>>,
    top: u64,
}

impl LoadedLog {
    pub async fn load(files: &dyn Files, protocol: u64) -> std::io::Result<Self> {
        let mut loaded = LoadedLog { slots: SlotTable::new(), nodes: Vec::new(), top: 0 };
        if !files.list().await?.iter().any(|(name, _)| name == LOG_FILE) {
            return Ok(loaded);
        }
        let data = files.read(LOG_FILE).await.map_err(|e| std::io::Error::new(e.kind(), format!("{LOG_FILE}: {e}")))?;
        let Some((written_for, rest)) = parse_log_header(&data) else {
            return Ok(loaded);
        };
        if written_for == protocol {
            loaded.slots = SlotTable::with_capacity(rest.len() / 48);
        }
        let placeholder_promise = Ballot { epoch: 0, node: Arc::from("") };
        let mut last_node: Option<Arc<str>> = None;
        stream_log_records(rest, |rec| match rec {
            RawRecord::Grant(key, epoch, node) => {
                loaded.top = loaded.top.max(epoch);
                if written_for != protocol {
                    return;
                }
                let node_arc = match &last_node {
                    Some(prev) if &**prev == node => prev.clone(),
                    _ => {
                        let interned = intern_node(&mut loaded.nodes, node);
                        last_node = Some(interned.clone());
                        interned
                    }
                };
                if let Some(slot) = loaded.slots.get_mut(key) {
                    slot.lease = Some((Ballot { epoch, node: node_arc }, Duration::ZERO));
                } else {
                    loaded.slots.insert_new(
                        Arc::from(key),
                        Slot {
                            promise: placeholder_promise.clone(),
                            lease: Some((Ballot { epoch, node: node_arc }, Duration::ZERO)),
                            value: None,
                            preferred_next: None,
                            change_ver: 0,
                            touched: Duration::ZERO,
                            logged: 0,
                        },
                    );
                }
            }
            RawRecord::Release(key, epoch) => {
                if written_for == protocol
                    && let Some(slot) = loaded.slots.get_mut(key)
                    && slot.lease.as_ref().is_some_and(|(b, _)| b.epoch == epoch)
                {
                    slot.lease = None;
                    if slot.value.is_none() {
                        loaded.slots.remove(key);
                    }
                }
            }
            RawRecord::Forget(key) => {
                if written_for == protocol
                    && let Some(slot) = loaded.slots.get_mut(key)
                {
                    slot.lease = None;
                    if slot.value.is_none() {
                        loaded.slots.remove(key);
                    }
                }
            }
            RawRecord::Top(epoch) => {
                loaded.top = loaded.top.max(epoch);
            }
            RawRecord::Value(key, epoch, seq, data) => {
                loaded.top = loaded.top.max(epoch);
                if written_for != protocol {
                    return;
                }
                let val = StoredValue { epoch, seq, data: data.map(Bytes::copy_from_slice) };
                if let Some(slot) = loaded.slots.get_mut(key) {
                    if slot.value.as_ref().is_none_or(|cur| (epoch, seq) >= (cur.epoch, cur.seq)) {
                        slot.value = Some(val);
                    }
                } else {
                    loaded.slots.insert_new(
                        Arc::from(key),
                        Slot {
                            promise: placeholder_promise.clone(),
                            lease: None,
                            value: Some(val),
                            preferred_next: None,
                            change_ver: 0,
                            touched: Duration::ZERO,
                            logged: 0,
                        },
                    );
                }
            }
        });
        Ok(loaded)
    }
}

/// A write handed out and not yet back: the frames it goes through and the bytes the log holds once it lands, and for
/// a rewrite the leases it holds.
struct Writing {
    through: u64,
    bytes: u64,
    rewrite: Option<usize>,
}

struct Log {
    protocol: u64,
    bytes: u64,
    /// Bytes a lease takes in a rewrite: the last rewrite's per lease, or the first grant's frame before one held any.
    per_lease: u64,
    unwritten: BytesMut,
    /// Frames appended, and through which the last write that landed went.
    appended: u64,
    synced: u64,
    /// The next write rewrites the whole log: after the start, a failed write, or a log grown large.
    compact: bool,
    /// The last write failed, or the one out has not landed within the round's patience.
    failing: bool,
    writing: Option<Writing>,
}

impl Log {
    fn record_grant(&mut self, key: &str, epoch: u64, node: &str) -> u64 {
        let at = self.unwritten.len();
        put_grant(&mut self.unwritten, key, epoch, node);
        if self.per_lease == 0 {
            self.per_lease = (self.unwritten.len() - at) as u64;
        }
        self.appended += 1;
        self.appended
    }

    fn record_release(&mut self, key: &str, epoch: u64) -> u64 {
        put_release(&mut self.unwritten, key, epoch);
        self.appended += 1;
        self.appended
    }

    fn record_forget(&mut self, key: &str) -> u64 {
        put_forget(&mut self.unwritten, key);
        self.appended += 1;
        self.appended
    }

    fn record_value(&mut self, key: &str, value: &StoredValue) -> u64 {
        put_value(&mut self.unwritten, key, value);
        self.appended += 1;
        self.appended
    }
}

#[inline]
fn value_wire_bytes(key: &str, v: &StoredValue) -> u64 {
    (28 + key.len() + v.data.as_ref().map_or(0, Bytes::len)) as u64
}

pub(crate) struct Acceptor {
    ready_at: Duration,
    /// The epoch every key without a slot has promised: the clock when the wait ends, then
    /// raised by each dropped slot's promise.
    floor: u64,
    /// The highest epoch granted, here or by the log this start read: each rewrite keeps it.
    top: u64,
    slots: SlotTable,
    /// Interned ballot process names (bounded to 64 entries) to avoid per-item allocations.
    nodes: Vec<Arc<str>>,
    /// Slots with a lease, live or not: what the log holds.
    stored: usize,
    /// Estimated log rewrite bytes for all stored metadata values across `slots`, maintained incrementally.
    value_bytes: u64,
    /// Earliest timestamp at which any slot can be evicted by `sweep`.
    min_evict_at: Duration,
    /// Incremented whenever any slot's lease holder is added, changed, released, or forgotten.
    held_gen: u64,
    /// Monotonic counter bumped whenever any key's lease state or value changes, driving watch notifications.
    change_seq: u64,
    max: usize,
    /// The restart wait; a slot without a live lease is kept this long after its last use.
    wait: Duration,
    log: Option<Log>,
    pub refused: u64,
    /// Prepares and proposes whose epoch was further ahead of this clock than the restart wait (refused past
    /// `MAX_AHEAD`), and a start that cut the log's highest epoch to `MAX_AHEAD`.
    pub clock_behind: u64,
    /// Proposes answered `Full` because they would grant a key while the log is `MAX_UNWRITTEN` behind.
    pub store_behind: u64,
}

impl Acceptor {
    /// Refuses everything for `wait`: whatever it accepted before this start has run out by then.
    /// The floor is its clock when the wait ends, so an epoch granted before the restart cannot
    /// win again however late its messages arrive, as long as clocks are less than `wait` apart.
    pub fn new(now: Duration, unix_us: u64, wait: Duration, max: usize) -> Self {
        Self {
            ready_at: now + wait,
            floor: unix_us.saturating_add(wait.as_micros() as u64),
            top: 0,
            slots: SlotTable::new(),
            nodes: Vec::new(),
            stored: 0,
            value_bytes: 0,
            min_evict_at: Duration::MAX,
            held_gen: 0,
            change_seq: 0,
            max,
            wait,
            log: None,
            refused: 0,
            clock_behind: 0,
            store_behind: 0,
        }
    }

    /// Keeps a log, starting from what the files held. The floor is at least the highest epoch they hold granted, so
    /// a key's epoch never goes back while the acceptor was down, unless its clock stepped back more than a day
    /// (`take_top`). Each lease they hold comes back for `held_by` and a release to match, already run out when the
    /// wait ends, and the key promises only the floor: the epoch it was granted under is not above the floor, and
    /// taken back as a promise it would admit that very ballot's late propose.
    #[cfg(test)]
    pub fn with_log(mut self, stored: Stored, protocol: u64, now: Duration) -> Self {
        let bound = self.take_top(stored.top);
        let (until, floor) = (self.ready_at, Ballot { epoch: self.floor, node: "".into() });
        let cap = stored.leases.len().max(stored.values.len());
        if cap > 0 {
            self.slots = SlotTable::with_capacity(cap);
            for (key, ballot) in stored.leases {
                let slot = Slot {
                    promise: floor.clone(),
                    lease: Some((Ballot { epoch: ballot.epoch.min(bound), ..ballot }, until)),
                    value: None,
                    preferred_next: None,
                    change_ver: 0,
                    touched: now,
                    logged: 0,
                };
                self.min_evict_at = self.min_evict_at.min(slot.evict_at(self.wait));
                self.slots.insert_new(key, slot);
            }
            for (key, mut val) in stored.values {
                val.epoch = val.epoch.min(bound);
                self.value_bytes += value_wire_bytes(&key, &val);
                if let Some(slot) = self.slots.get_mut(&key) {
                    slot.value = Some(val);
                } else {
                    let slot = Slot {
                        promise: floor.clone(),
                        lease: None,
                        value: Some(val),
                        preferred_next: None,
                        change_ver: 0,
                        touched: now,
                        logged: 0,
                    };
                    self.min_evict_at = self.min_evict_at.min(slot.evict_at(self.wait));
                    self.slots.insert_new(key, slot);
                }
            }
        }
        self.stored = self.slots.values().filter(|s| s.lease.is_some()).count();
        self.log = Some(Log {
            protocol,
            bytes: 0,
            per_lease: 0,
            unwritten: BytesMut::new(),
            appended: 0,
            synced: 0,
            compact: true,
            failing: false,
            writing: None,
        });
        self
    }

    /// Keeps a log loaded directly into a `SlotTable` via streaming replay.
    pub fn with_loaded_log(mut self, mut loaded: LoadedLog, protocol: u64, now: Duration) -> Self {
        let bound = self.take_top(loaded.top);
        let (until, floor) = (self.ready_at, Ballot { epoch: self.floor, node: Arc::from("") });
        let mut stored_leases = 0usize;
        let mut value_bytes = 0u64;
        for entry in loaded.slots.entries.iter_mut().flatten() {
            let key = &entry.0;
            let slot = &mut entry.1;
            slot.promise = floor.clone();
            if let Some((b, u)) = &mut slot.lease {
                b.epoch = b.epoch.min(bound);
                *u = until;
                stored_leases += 1;
            }
            if let Some(v) = &mut slot.value {
                v.epoch = v.epoch.min(bound);
                value_bytes += value_wire_bytes(key, v);
            }
            slot.touched = now;
            self.min_evict_at = self.min_evict_at.min(slot.evict_at(self.wait));
        }
        self.stored = stored_leases;
        self.value_bytes = value_bytes;
        self.slots = loaded.slots;
        self.nodes = loaded.nodes;
        self.log = Some(Log {
            protocol,
            bytes: 0,
            per_lease: 0,
            unwritten: BytesMut::new(),
            appended: 0,
            synced: 0,
            compact: true,
            failing: false,
            writing: None,
        });
        self
    }

    /// Takes the floor and `top` from the highest epoch the log holds, cut to `MAX_AHEAD` above the clock when the wait
    /// ends, and returns that bound, to which every epoch read back is cut too. A log an older build wrote with an
    /// epoch from further ahead, as far as `u64::MAX`, would otherwise refuse every honest epoch for good.
    fn take_top(&mut self, top: u64) -> u64 {
        let bound = self.floor.saturating_add(MAX_AHEAD);
        self.clock_behind += (top > bound) as u64;
        self.top = top.min(bound);
        self.floor = self.floor.max(self.top);
        bound
    }

    pub fn warming(&self, now: Duration) -> bool {
        now < self.ready_at
    }

    pub fn floor(&self) -> u64 {
        self.floor
    }

    pub fn held_gen(&self) -> u64 {
        self.held_gen
    }

    /// Monotonic acceptor-local change version for `key`, bumped on every grant, release,
    /// transfer, or metadata value write.
    pub fn key_version(&self, key: &str) -> u64 {
        self.slots.get(key).map_or(0, |s| s.change_ver)
    }

    /// Expiry timestamp of a currently live lease on `key`, if any (so watchers can wake on expiry).
    pub fn key_live_until(&self, key: &str, now: Duration) -> Option<Duration> {
        self.slots.get(key)?.lease.as_ref().filter(|(_, until)| now < *until).map(|(_, until)| *until)
    }

    pub fn leases(&self, now: Duration) -> usize {
        self.slots.values().filter(|s| s.live(now).is_some()).count()
    }

    /// Leases the log holds: accepted, not released and not forgotten.
    pub fn stored(&self) -> usize {
        self.stored
    }

    /// `stored`, counted again: what the simulation holds it to.
    #[cfg(test)]
    pub fn stored_counted(&self) -> usize {
        self.slots.values().filter(|s| s.lease.is_some()).count()
    }

    /// The frame the answers to `items` wait for, while it is not synced: the last grant or release of the keys they
    /// propose or release. A promise tells nothing the log holds. None without a log, or while it is failing.
    #[cfg(test)]
    pub fn waits_for(&self, items: &[Item]) -> Option<u64> {
        let log = self.log.as_ref().filter(|l| !l.failing && l.appended > l.synced)?;
        let proposed = items.iter().filter(|i| i.kind != Kind::Prepare);
        let logged = proposed.filter_map(|i| self.slots.get(&i.key)).map(|s| s.logged).max()?;
        (logged > log.synced).then_some(logged)
    }

    pub fn synced(&self) -> u64 {
        self.log.as_ref().map_or(0, |l| l.synced)
    }

    pub fn store_failing(&self) -> bool {
        self.log.as_ref().is_some_and(|l| l.failing)
    }

    #[cfg(test)]
    pub fn answer(&mut self, item: &Item, now: Duration, unix_us: u64) -> Answer {
        let mut node_arc = None;
        self.answer_raw(
            &item.key,
            Some(&item.key),
            item.ballot.epoch,
            &item.ballot.node,
            &mut node_arc,
            item.kind,
            now,
            unix_us,
        )
        .0
    }

    /// Answers each of `items`, and the frame the answers wait for while it is not synced: the last grant or release of
    /// the keys they propose or release, read as each is answered (`waits_for`). None without a log, or while it is
    /// failing.
    pub fn answer_all(&mut self, items: &[Item], now: Duration, unix_us: u64) -> (Vec<Answer>, Option<u64>) {
        if self.warming(now) {
            return (vec![Answer::Warming; items.len()], None);
        }
        let mut logged = 0;
        let mut answers = Vec::with_capacity(items.len());
        let mut node_arc: Option<Arc<str>> = None;
        let mut last_node = "";
        for item in items {
            if last_node != &*item.ballot.node {
                node_arc = None;
                last_node = &item.ballot.node;
            }
            let (answer, frame) = self.answer_raw(
                &item.key,
                Some(&item.key),
                item.ballot.epoch,
                &item.ballot.node,
                &mut node_arc,
                item.kind,
                now,
                unix_us,
            );
            if item.kind != Kind::Prepare {
                logged = logged.max(frame);
            }
            answers.push(answer);
        }
        let log = self.log.as_ref().filter(|l| !l.failing);
        (answers, log.and_then(|l| (logged > l.synced).then_some(logged)))
    }

    /// Zero-copy acceptor path for decoded wire batches where all items share `node`.
    pub fn answer_borrowed(
        &mut self,
        node: &str,
        items: &[(&str, u64, Kind)],
        now: Duration,
        unix_us: u64,
    ) -> (Vec<Answer>, Option<u64>) {
        if self.warming(now) {
            return (vec![Answer::Warming; items.len()], None);
        }
        let mut logged = 0;
        let mut answers = Vec::with_capacity(items.len());
        let mut node_arc: Option<Arc<str>> = None;
        for &(key, epoch, kind) in items {
            let (answer, frame) = self.answer_raw(key, None, epoch, node, &mut node_arc, kind, now, unix_us);
            if kind != Kind::Prepare {
                logged = logged.max(frame);
            }
            answers.push(answer);
        }
        let log = self.log.as_ref().filter(|l| !l.failing);
        (answers, log.and_then(|l| (logged > l.synced).then_some(logged)))
    }

    /// The answer, and the last frame logged of the key, 0 for none.
    #[allow(clippy::too_many_arguments)]
    fn answer_raw(
        &mut self,
        key: &str,
        key_arc: Option<&Arc<str>>,
        epoch: u64,
        node: &str,
        node_arc: &mut Option<Arc<str>>,
        kind: Kind,
        now: Duration,
        unix_us: u64,
    ) -> (Answer, u64) {
        if self.warming(now) {
            return (Answer::Warming, 0);
        }
        if kind == Kind::Release {
            let logged = match self.slots.get_mut(key) {
                Some(slot) if slot.held_under_parts(epoch, node) => {
                    slot.lease = None;
                    self.stored -= 1;
                    self.held_gen += 1;
                    self.change_seq += 1;
                    slot.change_ver = self.change_seq;
                    self.min_evict_at = self.min_evict_at.min(slot.touched + self.wait);
                    if let Some(log) = &mut self.log {
                        slot.logged = log.record_release(key, epoch);
                    }
                    slot.logged
                }
                Some(slot) => slot.logged,
                None => 0,
            };
            return (Answer::Accepted, logged);
        }
        if epoch > unix_us.saturating_add(self.wait.as_micros() as u64) {
            self.clock_behind += 1;
        }
        let far = too_far(epoch, unix_us);
        let behind = self.log.as_ref().is_some_and(|l| l.unwritten.len() >= MAX_UNWRITTEN);
        if let Some(slot) = self.slots.get_mut(key) {
            // The log stays a bounded distance behind: a propose that would grant waits for it, the others go through.
            let held_same = slot.held_under_parts(epoch, node);
            if behind && matches!(kind, Kind::Propose(_)) && !held_same {
                self.store_behind += 1;
                return (Answer::Full, 0);
            }
            // Too far ahead to take, unless it is the very ballot promised (all `admits` takes at that epoch), as a
            // renewal after the clock stepped back.
            if !slot.promise.admits(epoch, node) || (far && epoch != slot.promise.epoch) {
                self.refused += 1;
                return (Answer::Refused(slot.promise.epoch), slot.logged);
            }
            // The proposer gives up on a promise that reports another node's lease, so recording it
            // would only refuse the holder's renewals.
            if kind == Kind::Prepare
                && let Some(holder) = slot.live(now).filter(|b| *b.node != *node)
            {
                return (Answer::Promised(Some(holder.node.clone())), slot.logged);
            }
            // Enforce active directed-transfer preference for non-target contenders without
            // mutating the acceptor promise so the preferred target acquires immediately.
            if let Some(preferred) = slot.preferred(now).filter(|t| ***t != *node_of(node)) {
                return match kind {
                    Kind::Prepare => (Answer::Promised(Some(preferred.clone())), slot.logged),
                    Kind::Propose(_) => {
                        self.refused += 1;
                        (Answer::Refused(slot.promise.epoch), slot.logged)
                    }
                    Kind::Release => unreachable!(),
                };
            }
            if slot.promise.epoch != epoch || *slot.promise.node != *node {
                let n = node_arc.get_or_insert_with(|| intern_node(&mut self.nodes, node)).clone();
                slot.promise = Ballot { epoch, node: n };
            }
            let old_evict = slot.evict_at(self.wait);
            slot.touched = now;
            let answer = match kind {
                Kind::Propose(lease) => {
                    let until = now + lease.min(MAX_LEASE);
                    self.top = self.top.max(epoch);
                    slot.preferred_next = None;
                    if held_same {
                        if let Some((_, u)) = &mut slot.lease {
                            *u = until;
                        }
                    } else {
                        self.stored += slot.lease.is_none() as usize;
                        let n = node_arc.get_or_insert_with(|| intern_node(&mut self.nodes, node)).clone();
                        slot.lease = Some((Ballot { epoch, node: n }, until));
                        self.held_gen += 1;
                        self.change_seq += 1;
                        slot.change_ver = self.change_seq;
                        if let Some(log) = self.log.as_mut() {
                            slot.logged = log.record_grant(key, epoch, node);
                        }
                    }
                    let new_evict = slot.evict_at(self.wait);
                    if new_evict < old_evict {
                        self.min_evict_at = self.min_evict_at.min(new_evict);
                    }
                    Answer::Accepted
                }
                _ => Answer::Promised(None),
            };
            return (answer, slot.logged);
        }

        // Vacant slot.
        if behind && matches!(kind, Kind::Propose(_)) {
            self.store_behind += 1;
            return (Answer::Full, 0);
        }
        if self.slots.len() >= self.max {
            return (Answer::Full, 0);
        }
        if epoch <= self.floor || far {
            self.refused += 1;
            return (Answer::Refused(self.floor), 0);
        }
        let n = node_arc.get_or_insert_with(|| intern_node(&mut self.nodes, node)).clone();
        let promise = Ballot { epoch, node: n };
        let mut logged = 0;
        let mut change_ver = 0;
        let (lease, answer) = match kind {
            Kind::Propose(lease_dur) => {
                self.top = self.top.max(epoch);
                self.stored += 1;
                self.held_gen += 1;
                self.change_seq += 1;
                change_ver = self.change_seq;
                if let Some(log) = self.log.as_mut() {
                    logged = log.record_grant(key, epoch, node);
                }
                (Some((promise.clone(), now + lease_dur.min(MAX_LEASE))), Answer::Accepted)
            }
            _ => (None, Answer::Promised(None)),
        };
        let slot = Slot { promise, lease, value: None, preferred_next: None, change_ver, touched: now, logged };
        self.min_evict_at = self.min_evict_at.min(slot.evict_at(self.wait));
        let k = match key_arc {
            Some(k) => k.clone(),
            None => Arc::from(key),
        };
        self.slots.insert_new(k, slot);
        (answer, logged)
    }

    /// Read-only quorum inspect of `key`: returns the live holder (if any), highest promise epoch,
    /// and any committed metadata value without mutating promises or eviction timestamps.
    pub fn inspect_key(&self, key: &str, now: Duration) -> MetaRep {
        if self.warming(now) {
            return MetaRep::Warming;
        }
        match self.slots.get(key) {
            Some(slot) => MetaRep::Inspected {
                live_holder: slot.live(now).map(|b| (b.epoch, b.node.clone())),
                promise_epoch: slot.promise.epoch.max(self.floor),
                value: slot.value.clone(),
            },
            None => MetaRep::Inspected { live_holder: None, promise_epoch: self.floor, value: None },
        }
    }

    /// Directly encodes an inspect reply for `key` without cloning `Arc<str>` or `StoredValue`.
    pub fn encode_inspect_key(&self, key: &str, now: Duration) -> Bytes {
        if self.warming(now) {
            return Bytes::from_static(&[META_WARMING]);
        }
        match self.slots.get(key) {
            Some(slot) => {
                let live = slot.live(now);
                let holder_len = live.map_or(1, |b| 1 + 8 + 2 + b.node.len());
                let val_len = slot.value.as_ref().map_or(1, |v| 1 + 8 + 8 + v.data.as_ref().map_or(1, |d| 3 + d.len()));
                let mut out = BytesMut::with_capacity(1 + holder_len + 8 + val_len);
                out.put_u8(META_INSPECTED);
                match live {
                    Some(b) => {
                        out.put_u8(1);
                        out.put_u64(b.epoch);
                        put_str(&mut out, &b.node);
                    }
                    None => out.put_u8(0),
                }
                out.put_u64(slot.promise.epoch.max(self.floor));
                match &slot.value {
                    Some(v) => {
                        out.put_u8(1);
                        out.put_u64(v.epoch);
                        out.put_u64(v.seq);
                        put_opt_bytes(&mut out, v.data.as_ref());
                    }
                    None => out.put_u8(0),
                }
                out.freeze()
            }
            None => {
                let mut out = BytesMut::with_capacity(11);
                out.put_u8(META_INSPECTED);
                out.put_u8(0);
                out.put_u64(self.floor);
                out.put_u8(0);
                out.freeze()
            }
        }
    }

    /// Fenced write of an opaque metadata value bound to `key`. Requires a live lease held by
    /// `(epoch, node)`, an admitted promise, and a non-decreasing `(epoch, seq)` version.
    /// Returns the reply and the log frame that must be synced before answering, if any.
    pub fn put_value(
        &mut self,
        key: &str,
        epoch: u64,
        node: &str,
        seq: u64,
        value: Option<Bytes>,
        now: Duration,
    ) -> (MetaRep, Option<u64>) {
        if self.warming(now) {
            return (MetaRep::Warming, None);
        }
        if value.as_ref().is_some_and(|v| v.len() > MAX_LEASE_VALUE_BYTES) || seq == 0 {
            self.refused += 1;
            return (MetaRep::Refused(self.floor), None);
        }
        if self.log.as_ref().is_some_and(|l| l.unwritten.len() >= MAX_UNWRITTEN) {
            self.store_behind += 1;
            return (MetaRep::Full, None);
        }
        let Some(slot) = self.slots.get_mut(key) else {
            self.refused += 1;
            return (MetaRep::Refused(self.floor), None);
        };
        if !slot.promise.admits(epoch, node) {
            self.refused += 1;
            return (MetaRep::Refused(slot.promise.epoch), None);
        }
        let live_match = slot.live(now).is_some_and(|b| b.epoch == epoch && *b.node == *node);
        if !live_match {
            self.refused += 1;
            return (MetaRep::Refused(slot.promise.epoch.max(self.floor)), None);
        }
        if let Some(existing) = &slot.value {
            match (epoch, seq).cmp(&(existing.epoch, existing.seq)) {
                std::cmp::Ordering::Less => {
                    self.refused += 1;
                    return (MetaRep::Refused(existing.epoch), None);
                }
                std::cmp::Ordering::Equal => {
                    if existing.data == value {
                        let log = self.log.as_ref().filter(|l| !l.failing);
                        let wait = log.and_then(|l| (slot.logged > l.synced).then_some(slot.logged));
                        return (MetaRep::Accepted, wait);
                    }
                    self.refused += 1;
                    return (MetaRep::Refused(existing.epoch), None);
                }
                std::cmp::Ordering::Greater => {}
            }
        }
        let stored = StoredValue { epoch, seq, data: value };
        self.top = self.top.max(epoch);
        slot.touched = now;
        if let Some(log) = self.log.as_mut() {
            slot.logged = log.record_value(key, &stored);
        }
        if let Some(old) = &slot.value {
            self.value_bytes -= value_wire_bytes(key, old);
        }
        self.value_bytes += value_wire_bytes(key, &stored);
        slot.value = Some(stored);
        self.change_seq += 1;
        slot.change_ver = self.change_seq;
        let log = self.log.as_ref().filter(|l| !l.failing);
        let wait = log.and_then(|l| (slot.logged > l.synced).then_some(slot.logged));
        (MetaRep::Accepted, wait)
    }

    /// Atomically transfers `key` held by `(epoch, node)` to `target_node`: optionally updates
    /// the stored metadata value, installs a drift-bounded `preferred_next` reservation lasting
    /// `grace` (capped to `self.wait`), and releases the lease in one step.
    #[allow(clippy::too_many_arguments)]
    pub fn transfer_key(
        &mut self,
        key: &str,
        epoch: u64,
        node: &str,
        target_node: &str,
        value: Option<(u64, Bytes)>,
        grace: Duration,
        now: Duration,
    ) -> (MetaRep, Option<u64>) {
        if self.warming(now) {
            return (MetaRep::Warming, None);
        }
        if target_node.is_empty()
            || value.as_ref().is_some_and(|(seq, data)| *seq == 0 || data.len() > MAX_LEASE_VALUE_BYTES)
        {
            self.refused += 1;
            return (MetaRep::Refused(self.floor), None);
        }
        if self.log.as_ref().is_some_and(|l| l.unwritten.len() >= MAX_UNWRITTEN) {
            self.store_behind += 1;
            return (MetaRep::Full, None);
        }
        let Some(slot) = self.slots.get_mut(key) else {
            self.refused += 1;
            return (MetaRep::Refused(self.floor), None);
        };
        if !slot.promise.admits(epoch, node) {
            self.refused += 1;
            return (MetaRep::Refused(slot.promise.epoch), None);
        }
        let live_match = slot.live(now).is_some_and(|b| b.epoch == epoch && *b.node == *node);
        if !live_match {
            self.refused += 1;
            return (MetaRep::Refused(slot.promise.epoch.max(self.floor)), None);
        }
        if let Some((seq, data)) = value {
            if let Some(existing) = &slot.value
                && (epoch, seq) < (existing.epoch, existing.seq)
            {
                self.refused += 1;
                return (MetaRep::Refused(existing.epoch), None);
            }
            let stored = StoredValue { epoch, seq, data: Some(data) };
            self.top = self.top.max(epoch);
            if let Some(log) = self.log.as_mut() {
                slot.logged = log.record_value(key, &stored);
            }
            if let Some(old) = &slot.value {
                self.value_bytes -= value_wire_bytes(key, old);
            }
            self.value_bytes += value_wire_bytes(key, &stored);
            slot.value = Some(stored);
        }
        let clamped_grace = grace.min(self.wait).min(MAX_LEASE);
        let target_arc = intern_node(&mut self.nodes, target_node);
        slot.preferred_next = (!clamped_grace.is_zero()).then_some((target_arc, now + clamped_grace));
        slot.lease = None;
        self.stored -= 1;
        self.held_gen += 1;
        self.change_seq += 1;
        slot.change_ver = self.change_seq;
        slot.touched = now;
        if let Some(log) = self.log.as_mut() {
            slot.logged = log.record_release(key, epoch);
        }
        self.min_evict_at = self.min_evict_at.min(slot.evict_at(self.wait));
        let log = self.log.as_ref().filter(|l| !l.failing);
        let wait = log.and_then(|l| (slot.logged > l.synced).then_some(slot.logged));
        (MetaRep::Accepted, wait)
    }

    /// Collects all sorted keys matching `holder` and `kinds`, or `None` while warming.
    pub fn held_all(&self, holder: Holder<'_>, kinds: &[String], now: Duration) -> Option<Vec<Arc<str>>> {
        if self.warming(now) {
            return None;
        }
        let of = |slot: &Slot| match (&slot.lease, holder) {
            (Some(_), Holder::Lapsed) => slot.live(now).is_none(),
            (Some((b, _)), Holder::Node(node)) => node_of(&b.node) == node,
            (None, _) => false,
        };
        let wanted = |key: &str| key.split_once('/').is_some_and(|(kind, _)| kinds.iter().any(|k| k == kind));
        let mut keys: Vec<Arc<str>> =
            self.slots.iter().filter(|(key, slot)| of(slot) && wanted(key)).map(|(key, _)| key.clone()).collect();
        keys.sort_unstable();
        Some(keys)
    }

    /// The keys of `kinds` after `after` whose last lease went to a process of `Holder::Node` and was not released, or
    /// for `Holder::Lapsed` every such key whose lease ran out, whoever held it: what a node that starts restarts of a
    /// node none of its peers saw go. Up to `HELD_PAGE` bytes of them and whether more follow, or `None` while warming.
    pub fn held_by(
        &self,
        holder: Holder<'_>,
        kinds: &[String],
        after: &str,
        now: Duration,
    ) -> Option<(Vec<Arc<str>>, bool)> {
        if self.warming(now) {
            return None;
        }
        let of = |slot: &Slot| match (&slot.lease, holder) {
            (Some(_), Holder::Lapsed) => slot.live(now).is_none(),
            (Some((b, _)), Holder::Node(node)) => node_of(&b.node) == node,
            (None, _) => false,
        };
        let wanted = |key: &str| key.split_once('/').is_some_and(|(kind, _)| kinds.iter().any(|k| k == kind));
        let mut matched: Vec<&Arc<str>> = self
            .slots
            .iter()
            .filter(|(key, slot)| key.as_ref() > after && of(slot) && wanted(key))
            .map(|(key, _)| key)
            .collect();
        matched.sort_unstable();
        let (mut keys, mut bytes) = (Vec::new(), 0);
        for key in matched {
            if bytes >= HELD_PAGE {
                return Some((keys, true));
            }
            bytes += 2 + key.len();
            keys.push(key.clone());
        }
        Some((keys, false))
    }

    /// Slices one `HELD_PAGE` from a pre-sorted list of keys starting strictly after `after`.
    pub(crate) fn held_page(sorted: &[Arc<str>], after: &str) -> (Vec<Arc<str>>, bool) {
        let start = if after.is_empty() { 0 } else { sorted.partition_point(|k| k.as_ref() <= after) };
        let (mut keys, mut bytes) = (Vec::new(), 0);
        for key in &sorted[start..] {
            if bytes >= HELD_PAGE {
                return (keys, true);
            }
            bytes += 2 + key.len();
            keys.push(key.clone());
        }
        (keys, false)
    }

    /// Drops slots with neither a live lease nor recent use; their promises raise the floor,
    /// which only ever refuses more. A lease that ran out unreleased is kept `LISTED` longer, so that its holder's
    /// keys are still listed by `held_by` once the holder is seen gone, and then forgotten in the log too.
    pub fn sweep(&mut self, now: Duration) {
        if now < self.min_evict_at {
            return;
        }
        let Self { floor, slots, stored, value_bytes, held_gen, log, .. } = self;
        let wait = self.wait;
        let mut next_evict = Duration::MAX;
        slots.retain(|key, slot| {
            let evict = slot.evict_at(wait);
            let alive = now < evict;
            if alive {
                next_evict = next_evict.min(evict);
            } else {
                *floor = (*floor).max(slot.promise.epoch);
                if slot.lease.is_some() {
                    slot.lease = None;
                    *stored -= 1;
                    *held_gen += 1;
                    if let Some(log) = log.as_mut() {
                        log.record_forget(key);
                    }
                }
                if slot.has_live_value() {
                    return true;
                }
                if let Some(old) = &slot.value {
                    *value_bytes -= value_wire_bytes(key, old);
                }
            }
            alive
        });
        self.min_evict_at = next_evict;
    }

    /// The next write of the log, unless one is out or there is nothing to write: the whole log as one `GRANT` per
    /// lease, one `VALUE` per stored metadata value, and `TOP`, replacing the file, or the frames logged since the last.
    pub fn take_write(&mut self) -> Option<Vec<FileOp>> {
        let leases = self.stored;
        let value_bytes = self.value_bytes;
        debug_assert_eq!(
            value_bytes,
            self.slots.iter().filter_map(|(k, s)| s.value.as_ref().map(|v| value_wire_bytes(k, v))).sum::<u64>()
        );
        let log = self.log.as_mut().filter(|l| l.writing.is_none())?;
        let live = leases as u64 * log.per_lease;
        let (ops, writing) =
            if log.compact || log.bytes + log.unwritten.len() as u64 > COMPACT_AT.max(4 * (live + value_bytes)) {
                let cap = if live > 0 { live as usize + 64 } else { leases * 64 + 64 } + value_bytes as usize;
                let mut out = BytesMut::with_capacity(cap);
                put_log_header(&mut out, log.protocol);
                for (key, slot) in self.slots.iter() {
                    if let Some((ballot, _)) = &slot.lease {
                        put_grant(&mut out, key, ballot.epoch, &ballot.node);
                    }
                    if let Some(val) = &slot.value {
                        put_value(&mut out, key, val);
                    }
                }
                put_top(&mut out, self.top);
                log.unwritten.clear();
                let bytes = out.len() as u64;
                let ops = vec![FileOp::Replace(LOG_FILE.into(), out.freeze())];
                (ops, Writing { through: log.appended, bytes, rewrite: Some(leases) })
            } else if !log.unwritten.is_empty() {
                let bytes = log.bytes + log.unwritten.len() as u64;
                let ops = vec![FileOp::Append(LOG_FILE.into(), log.unwritten.split().freeze())];
                (ops, Writing { through: log.appended, bytes, rewrite: None })
            } else {
                return None;
            };
        log.writing = Some(writing);
        Some(ops)
    }

    /// The write `take_write` handed out landed, or failed. After a failure answers no longer wait, and the next write
    /// rewrites the whole log, which also holds what this one did not write.
    pub fn written(&mut self, ok: bool) {
        let Some(log) = self.log.as_mut() else { return };
        let Some(Writing { through, bytes, rewrite }) = log.writing.take() else { return };
        log.failing = !ok;
        if !ok {
            log.compact = true;
            log.unwritten.clear();
            return;
        }
        (log.synced, log.bytes, log.compact) = (through, bytes, false);
        if let Some(leases @ 1..) = rewrite {
            log.per_lease = bytes / leases as u64;
        }
    }

    /// The write out has not landed within the round's patience: until it does, answers no longer wait, as after a
    /// failed write, and grants stop once `MAX_UNWRITTEN` is logged behind it.
    pub fn stalled(&mut self) {
        if let Some(log) = self.log.as_mut().filter(|l| l.writing.is_some()) {
            log.failing = true;
        }
    }
}

#[derive(Debug)]
pub(crate) enum Out {
    Send {
        request: u64,
        acceptor: usize,
        items: Vec<Item>,
    },
    /// The end of an `acquire`, or of a key's renewal: the fencing epoch, or why not.
    Done {
        key: Arc<str>,
        renew: bool,
        result: Result<u64, OwnershipError>,
    },
}

struct Held {
    ballot_epoch: u64,
    epoch: u64,
    until: Duration,
    /// The acceptors heard accepting `ballot`, each once it had logged it: renewals go to them quick.
    accepted: Set,
    /// The round that granted or last renewed it, whose acceptances after the majority's still count in `accepted`.
    round: u64,
}

pub(crate) const MAX_ACCEPTORS: usize = 7;

/// Acceptors by index, as bits: `MAX_ACCEPTORS` fits a byte.
#[derive(Clone, Copy, Default)]
struct Set(u8);

impl Set {
    #[inline]
    fn insert(&mut self, acceptor: usize) {
        self.0 |= 1 << acceptor;
    }

    #[inline]
    fn contains(self, acceptor: usize) -> bool {
        self.0 & 1 << acceptor != 0
    }

    #[inline]
    fn len(self) -> usize {
        self.0.count_ones() as usize
    }
}

enum Stage {
    Prepare { promised: Set, holder: Option<Arc<str>> },
    Propose { sent: Duration, accepted: Set },
}

struct Round {
    id: u64,
    renew: bool,
    ballot_epoch: u64,
    stage: Stage,
    answered: Set,
    refused: bool,
    /// What tells the caller more than "no majority": what acceptors answered, or that some did not.
    why: Option<&'static str>,
    retried: bool,
    deadline: Duration,
}

#[derive(Default)]
struct Key {
    held: Option<Held>,
    round: Option<Round>,
}

struct KeyEntry {
    key: Arc<str>,
    state: Key,
}

const NO_ANSWER: &str = "acceptors did not answer";

fn no_majority(what: &str, why: Option<&str>) -> OwnershipError {
    OwnershipError::Unavailable(why.map_or(what.into(), |why| format!("{what}: {why}")))
}

/// Every change of a key's round goes through here, so `renewals` counts the renewals out.
#[inline]
fn set_round(renewals: &mut usize, k: &mut Key, round: Option<Round>) -> Option<Round> {
    let renew = |r: &Option<Round>| usize::from(r.as_ref().is_some_and(|r| r.renew));
    *renewals = *renewals + renew(&round) - renew(&k.round);
    std::mem::replace(&mut k.round, round)
}

/// Lightweight outbox item avoiding upfront `Item` / `Arc` clones across acceptors.
enum Queued {
    Round { slot: u32, generation: u32, round: u64, kind: Kind },
    Release { key: Arc<str>, epoch: u64, slot: u32, generation: u32 },
}

/// An item's slot handle and round id (round 0 for releases).
#[derive(Clone, Copy)]
struct Tag {
    slot: u32,
    generation: u32,
    round: u64,
}

pub(crate) struct Proposer {
    node: Arc<str>,
    /// Sent with every propose: how long acceptors keep the lease.
    lease: Duration,
    /// How long this node believes after sending a propose: less than `lease` by the drift
    /// allowance and a margin, so it stops first.
    hold: Duration,
    /// How long a round waits for its majority.
    round: Duration,
    seen: u64,
    entries: Vec<Option<KeyEntry>>,
    slot_gen: Vec<u32>,
    free: Vec<usize>,
    /// O(1) key -> slot index for point lookups (never iterated in hash order).
    index: FxHashMap<Arc<str>, usize>,
    /// Earliest timestamp at which any round deadline or held lease can expire.
    min_tick_at: Duration,
    renewals: usize,
    next: u64,
    /// Request id -> its acceptor, lane, and tags per item.
    requests: BTreeMap<u64, (usize, usize, Vec<Tag>)>,
    /// Queued items per acceptor and lane.
    outbox: Vec<[VecDeque<Queued>; 2]>,
    in_flight: Vec<[usize; 2]>,
}

impl Proposer {
    pub fn new(node: Arc<str>, acceptors: usize, lease: Duration, hold: Duration, round: Duration) -> Self {
        Self {
            node,
            lease,
            hold,
            round,
            seen: 0,
            entries: Vec::new(),
            slot_gen: Vec::new(),
            free: Vec::new(),
            index: FxHashMap::default(),
            min_tick_at: Duration::MAX,
            renewals: 0,
            next: 0,
            requests: BTreeMap::new(),
            outbox: (0..acceptors).map(|_| Default::default()).collect(),
            in_flight: vec![[0; 2]; acceptors],
        }
    }

    #[inline]
    fn majority(&self) -> usize {
        self.outbox.len() / 2 + 1
    }

    /// The fencing epoch of `key` while this node believes it holds it.
    pub fn holds(&self, key: &str, now: Duration) -> Option<u64> {
        let &slot = self.index.get(key)?;
        self.entries[slot].as_ref()?.state.held.as_ref().filter(|h| now < h.until).map(|h| h.epoch)
    }

    /// Current Paxos renewal ballot epoch for a locally held lease at `epoch`.
    pub fn holds_ballot(&self, key: &str, epoch: u64, now: Duration) -> Option<u64> {
        let &slot = self.index.get(key)?;
        self.entries[slot]
            .as_ref()?
            .state
            .held
            .as_ref()
            .filter(|h| now < h.until && h.epoch == epoch)
            .map(|h| h.ballot_epoch)
    }

    /// Process ballot identifier (`node/incarnation`) used by this proposer.
    pub fn ballot_node(&self) -> Arc<str> {
        self.node.clone()
    }

    /// Whether a renewal is still waiting for its majority.
    pub fn renewing(&self) -> bool {
        debug_assert_eq!(
            self.renewals,
            self.entries.iter().flatten().filter(|e| e.state.round.as_ref().is_some_and(|r| r.renew)).count()
        );
        self.renewals > 0
    }

    pub fn held(&self, now: Duration) -> usize {
        self.entries.iter().flatten().filter(|e| e.state.held.as_ref().is_some_and(|h| now < h.until)).count()
    }

    fn alloc_slot(&mut self, key: Arc<str>) -> (usize, u32) {
        if let Some(&slot) = self.index.get(&key) {
            return (slot, self.slot_gen[slot]);
        }
        let slot = if let Some(slot) = self.free.pop() {
            self.entries[slot] = Some(KeyEntry { key: key.clone(), state: Key::default() });
            slot
        } else {
            let slot = self.entries.len();
            self.entries.push(Some(KeyEntry { key: key.clone(), state: Key::default() }));
            self.slot_gen.push(0);
            slot
        };
        self.index.insert(key, slot);
        (slot, self.slot_gen[slot])
    }

    fn free_slot(&mut self, slot: usize) {
        if let Some(entry) = self.entries[slot].take() {
            self.index.remove(&entry.key);
            self.slot_gen[slot] = self.slot_gen[slot].wrapping_add(1);
            self.free.push(slot);
        }
    }

    fn end_slot(&mut self, slot: usize, result: Result<u64, OwnershipError>, out: &mut Vec<Out>) {
        let Some(entry) = self.entries[slot].as_mut() else { return };
        let renew = set_round(&mut self.renewals, &mut entry.state, None).is_some_and(|r| r.renew);
        if matches!(result, Err(OwnershipError::Lost)) {
            entry.state.held = None;
        }
        // Renewals are many and the caller only needs to hear of those that failed.
        if !(renew && result.is_ok()) {
            out.push(Out::Done { key: entry.key.clone(), renew, result });
        }
        if entry.state.held.is_none() && entry.state.round.is_none() {
            self.free_slot(slot);
        }
    }

    pub fn acquire(&mut self, key: Arc<str>, now: Duration, unix_us: u64, out: &mut Vec<Out>) {
        if let Some(epoch) = self.holds(&key, now) {
            out.push(Out::Done { key, renew: false, result: Ok(epoch) });
            return;
        }
        let (slot, generation) = self.alloc_slot(key);
        self.cancel_slot(slot, out);
        self.prepare_slot(slot, generation, false, false, now, unix_us);
        self.flush(out, false);
    }

    /// Extends every lease this node holds, batched per acceptor. A lease that ran out ends in
    /// `Done` with `Lost`, and so does a renewal that fails with it.
    pub fn renew(&mut self, now: Duration, out: &mut Vec<Out>) {
        self.tick(now, out);
        let deadline = now + self.round;
        let lease = self.lease;
        let mut started_any = false;
        for slot in 0..self.entries.len() {
            let Some(entry) = self.entries[slot].as_mut() else { continue };
            if entry.state.round.is_some() {
                continue;
            }
            let Some(held) = entry.state.held.as_ref() else { continue };
            let id = self.next + 1;
            self.next = id;
            let quick = held.accepted;
            let ballot_epoch = held.ballot_epoch;
            entry.state.round = Some(Round {
                id,
                renew: true,
                ballot_epoch,
                stage: Stage::Propose { sent: now, accepted: Set::default() },
                answered: Set::default(),
                refused: false,
                why: None,
                retried: false,
                deadline,
            });
            self.renewals += 1;
            started_any = true;
            let generation = self.slot_gen[slot];
            let queued_slot = slot as u32;
            for (acceptor, lanes) in self.outbox.iter_mut().enumerate() {
                let lane = if quick.contains(acceptor) { QUICK } else { LOGGED };
                lanes[lane].push_back(Queued::Round {
                    slot: queued_slot,
                    generation,
                    round: id,
                    kind: Kind::Propose(lease),
                });
            }
        }
        if started_any {
            self.min_tick_at = self.min_tick_at.min(deadline);
        }
        self.flush(out, true);
    }

    fn release_slot(&mut self, slot: usize, out: &mut Vec<Out>) {
        let Some(entry) = self.entries[slot].take() else { return };
        self.index.remove(&entry.key);
        let generation = self.slot_gen[slot];
        self.slot_gen[slot] = generation.wrapping_add(1);
        self.free.push(slot);
        let mut state = entry.state;
        match &state.round {
            Some(r) if r.renew => drop(set_round(&mut self.renewals, &mut state, None)),
            Some(_) => {
                let _ = set_round(&mut self.renewals, &mut state, None);
                out.push(Out::Done {
                    key: entry.key.clone(),
                    renew: false,
                    result: Err(OwnershipError::Unavailable("superseded".into())),
                });
            }
            None => {}
        }
        if let Some(held) = state.held {
            let queued_slot = slot as u32;
            for lanes in &mut self.outbox {
                lanes[LOGGED].push_back(Queued::Release {
                    key: entry.key.clone(),
                    epoch: held.ballot_epoch,
                    slot: queued_slot,
                    generation,
                });
            }
        }
    }

    /// Stops believing first, then tells the acceptors. A lost release costs a lease time.
    pub fn release(&mut self, key: &str, out: &mut Vec<Out>) {
        let Some(&slot) = self.index.get(key) else { return };
        self.release_slot(slot, out);
        self.flush(out, false);
    }

    /// Releases `key` only while this node holds it at `epoch`: otherwise it may be on its way to another caller.
    pub fn release_at(&mut self, key: &str, epoch: u64, now: Duration, out: &mut Vec<Out>) {
        if self.holds(key, now) == Some(epoch) {
            self.release(key, out);
        }
    }

    /// Drops `key` from local proposer tracking without sending a separate `Release` item
    /// (used by atomic `transfer_to`, which releases at acceptors in its own quorum round).
    pub fn forget_local(&mut self, key: &str, epoch: u64, out: &mut Vec<Out>) {
        let Some(&slot) = self.index.get(key) else { return };
        let matches =
            self.entries[slot].as_ref().is_some_and(|e| e.state.held.as_ref().is_some_and(|h| h.epoch == epoch));
        if !matches {
            return;
        }
        let Some(entry) = self.entries[slot].take() else { return };
        self.index.remove(&entry.key);
        self.slot_gen[slot] = self.slot_gen[slot].wrapping_add(1);
        self.free.push(slot);
        let mut state = entry.state;
        match &state.round {
            Some(r) if r.renew => drop(set_round(&mut self.renewals, &mut state, None)),
            Some(_) => {
                let _ = set_round(&mut self.renewals, &mut state, None);
                out.push(Out::Done {
                    key: entry.key,
                    renew: false,
                    result: Err(OwnershipError::Unavailable("superseded".into())),
                });
            }
            None => {}
        }
    }

    pub fn release_all(&mut self, out: &mut Vec<Out>) {
        for slot in 0..self.entries.len() {
            if self.entries[slot].is_some() {
                self.release_slot(slot, out);
            }
        }
        self.flush(out, false);
    }

    /// The answers to `request`, or `None` when it failed or timed out.
    pub fn reply(
        &mut self,
        request: u64,
        answers: Option<Vec<Answer>>,
        now: Duration,
        unix_us: u64,
        out: &mut Vec<Out>,
    ) {
        let Some((acceptor, lane, tags)) = self.requests.remove(&request) else { return };
        self.in_flight[acceptor][lane] -= 1;
        match answers.filter(|a| a.len() == tags.len()) {
            Some(answers) => {
                for (tag, answer) in tags.into_iter().zip(answers) {
                    if tag.round != 0 {
                        self.answer_slot(
                            tag.slot as usize,
                            tag.generation,
                            tag.round,
                            acceptor,
                            Some(answer),
                            now,
                            unix_us,
                            out,
                        );
                    }
                }
            }
            None => {
                for tag in tags {
                    if tag.round != 0 {
                        self.answer_slot(
                            tag.slot as usize,
                            tag.generation,
                            tag.round,
                            acceptor,
                            None,
                            now,
                            unix_us,
                            out,
                        );
                    }
                }
            }
        }
        self.flush(out, true);
    }

    /// Ends rounds that waited past their deadline and drops leases that ran out.
    pub fn tick(&mut self, now: Duration, out: &mut Vec<Out>) {
        if now < self.min_tick_at {
            return;
        }
        let mut next_tick = Duration::MAX;
        for slot in 0..self.entries.len() {
            let Some(entry) = self.entries[slot].as_mut() else { continue };
            if let Some(r) = entry.state.round.as_ref().filter(|r| now >= r.deadline) {
                let why = no_majority("no majority answered in time", r.why);
                let renew = set_round(&mut self.renewals, &mut entry.state, None).is_some_and(|r| r.renew);
                out.push(Out::Done { key: entry.key.clone(), renew, result: Err(why) });
            }
            // A lease that ran out unrenewed is lost, and said so: the renewal is how its actors learn.
            if entry.state.held.as_ref().is_some_and(|h| now >= h.until) {
                entry.state.held = None;
                out.push(Out::Done { key: entry.key.clone(), renew: true, result: Err(OwnershipError::Lost) });
            }
            if let Some(r) = &entry.state.round {
                next_tick = next_tick.min(r.deadline);
            }
            if let Some(h) = &entry.state.held {
                next_tick = next_tick.min(h.until);
            }
            if entry.state.held.is_none() && entry.state.round.is_none() {
                self.free_slot(slot);
            }
        }
        self.min_tick_at = next_tick;
    }

    #[inline]
    fn next_id(&mut self) -> u64 {
        self.next += 1;
        self.next
    }

    /// The caller has taken the key over. Its renewal just ends: the others still decide it.
    fn cancel_slot(&mut self, slot: usize, out: &mut Vec<Out>) {
        let Some(entry) = self.entries[slot].as_mut() else { return };
        match &entry.state.round {
            Some(r) if r.renew => drop(set_round(&mut self.renewals, &mut entry.state, None)),
            Some(_) => {
                let _ = set_round(&mut self.renewals, &mut entry.state, None);
                out.push(Out::Done {
                    key: entry.key.clone(),
                    renew: false,
                    result: Err(OwnershipError::Unavailable("superseded".into())),
                });
            }
            None => {}
        }
    }

    fn prepare_slot(&mut self, slot: usize, generation: u32, renew: bool, retried: bool, now: Duration, unix_us: u64) {
        let epoch = unix_us.max(self.seen + 1);
        self.seen = epoch;
        let stage = Stage::Prepare { promised: Set::default(), holder: None };
        let id = self.next_id();
        let deadline = now + self.round;
        self.min_tick_at = self.min_tick_at.min(deadline);
        let round = Round {
            id,
            renew,
            ballot_epoch: epoch,
            stage,
            answered: Set::default(),
            refused: false,
            why: None,
            retried,
            deadline,
        };
        let entry = self.entries[slot].as_mut().expect("live slot");
        set_round(&mut self.renewals, &mut entry.state, Some(round));
        let queued_slot = slot as u32;
        for lanes in &mut self.outbox {
            lanes[QUICK].push_back(Queued::Round { slot: queued_slot, generation, round: id, kind: Kind::Prepare });
        }
    }

    fn flush(&mut self, out: &mut Vec<Out>, pipeline: bool) {
        let node_len = self.node.len();
        for acceptor in 0..self.outbox.len() {
            for lane in [QUICK, LOGGED] {
                let limit = if pipeline && lane == QUICK { PIPE_IN_FLIGHT } else { IN_FLIGHT };
                let mut sent_full = false;
                while self.in_flight[acceptor][lane] < limit {
                    if self.in_flight[acceptor][lane] >= IN_FLIGHT
                        && !sent_full
                        && self.outbox[acceptor][lane].len() < MAX_ITEMS
                    {
                        break;
                    }
                    let cap = self.outbox[acceptor][lane].len().min(MAX_ITEMS);
                    if cap == 0 {
                        break;
                    }
                    let (mut tags, mut items, mut bytes) = (Vec::with_capacity(cap), Vec::with_capacity(cap), 0);
                    while let Some(front) = self.outbox[acceptor][lane].front()
                        && items.len() < MAX_ITEMS
                    {
                        let item_size = match front {
                            Queued::Round { slot, generation, .. } => {
                                if self.slot_gen.get(*slot as usize).copied() != Some(*generation) {
                                    0
                                } else {
                                    self.entries[*slot as usize].as_ref().map_or(0, |e| e.key.len() + node_len + 24)
                                }
                            }
                            Queued::Release { key, slot, generation, .. } => {
                                // A release leaves after a renewal of its key out in the quick lane, or could land
                                // first and the renewal grant the key again.
                                if self.quick_carries(acceptor, *slot, *generation) {
                                    break;
                                }
                                key.len() + node_len + 24
                            }
                        };
                        if !items.is_empty() && bytes + item_size > BATCH_BYTES {
                            break;
                        }
                        let queued = self.outbox[acceptor][lane].pop_front().expect("front is Some");
                        match queued {
                            Queued::Round { slot, generation, round, kind } => {
                                // Of a round the key has moved on from: its answer counts for nothing, and a renewal of
                                // a key released since would grant it again.
                                if self.slot_gen.get(slot as usize).copied() != Some(generation) {
                                    continue;
                                }
                                let Some(entry) = self.entries[slot as usize].as_ref() else { continue };
                                let Some(r) = entry.state.round.as_ref().filter(|r| r.id == round) else { continue };
                                bytes += entry.key.len() + node_len + 24;
                                tags.push(Tag { slot, generation, round });
                                items.push(Item {
                                    key: entry.key.clone(),
                                    ballot: Ballot { epoch: r.ballot_epoch, node: self.node.clone() },
                                    kind,
                                });
                            }
                            Queued::Release { key, epoch, slot, generation } => {
                                bytes += key.len() + node_len + 24;
                                tags.push(Tag { slot, generation, round: 0 });
                                items.push(Item {
                                    key,
                                    ballot: Ballot { epoch, node: self.node.clone() },
                                    kind: Kind::Release,
                                });
                            }
                        }
                    }
                    if items.is_empty() {
                        break;
                    }
                    sent_full = items.len() == MAX_ITEMS || bytes >= BATCH_BYTES;
                    let request = self.next_id();
                    self.requests.insert(request, (acceptor, lane, tags));
                    self.in_flight[acceptor][lane] += 1;
                    out.push(Out::Send { request, acceptor, items });
                }
            }
        }
    }

    /// Whether a request out to `acceptor` in the quick lane carries `(slot, generation)`.
    fn quick_carries(&self, acceptor: usize, slot: u32, generation: u32) -> bool {
        self.in_flight[acceptor][QUICK] > 0
            && self.requests.values().any(|(to, lane, tags)| {
                *to == acceptor && *lane == QUICK && tags.iter().any(|t| t.slot == slot && t.generation == generation)
            })
    }

    #[allow(clippy::too_many_arguments)]
    fn answer_slot(
        &mut self,
        slot: usize,
        generation: u32,
        round: u64,
        acceptor: usize,
        answer: Option<Answer>,
        now: Duration,
        unix_us: u64,
        out: &mut Vec<Out>,
    ) {
        if self.slot_gen.get(slot).copied() != Some(generation) {
            return;
        }
        let (majority, acceptors, hold, lease) = (self.majority(), self.outbox.len(), self.hold, self.lease);
        let Some(entry) = self.entries[slot].as_mut() else { return };
        let k = &mut entry.state;
        if let (Some(held), Some(Answer::Accepted)) = (k.held.as_mut().filter(|h| h.round == round), &answer) {
            held.accepted.insert(acceptor);
        }
        let Some(r) = k.round.as_mut().filter(|r| r.id == round) else { return };
        r.answered.insert(acceptor);
        match answer {
            Some(Answer::Refused(epoch)) => {
                // From too far ahead, as an older acceptor may hold, it would leave no epoch above it for any key.
                if !too_far(epoch, unix_us) {
                    self.seen = self.seen.max(epoch);
                }
                r.refused = true;
            }
            Some(Answer::Full) => r.why = Some("acceptors hold `max_leases` keys, or their lease log is behind"),
            // No answer says least: timed out, stopped or another list alike (the provider card's link says which).
            Some(Answer::Warming) if r.why.is_none_or(|w| w == NO_ANSWER) => {
                r.why = Some("acceptors are waiting out a restart")
            }
            None => r.why = r.why.or(Some(NO_ANSWER)),
            _ => {}
        }
        enum Next {
            Wait,
            Propose,
            Granted(Duration, Set),
            Failed,
        }
        let next = match (&mut r.stage, answer) {
            (Stage::Prepare { promised, holder }, Some(Answer::Promised(held))) => {
                if held.is_some() {
                    *holder = held;
                }
                promised.insert(acceptor);
                if promised.len() >= majority { Next::Propose } else { Next::Wait }
            }
            (Stage::Propose { sent, accepted }, Some(Answer::Accepted)) => {
                accepted.insert(acceptor);
                if accepted.len() >= majority { Next::Granted(*sent + hold, *accepted) } else { Next::Wait }
            }
            _ => Next::Wait,
        };
        let next = match next {
            Next::Wait if r.answered.len() == acceptors => Next::Failed,
            next => next,
        };
        match next {
            Next::Wait => {}
            Next::Propose => {
                let Stage::Prepare { holder, .. } = &r.stage else { return };
                if let Some(holder) = holder {
                    // The node, without the process: the caller asks the node.
                    let node = node_of(holder).to_owned();
                    let result = if r.renew { OwnershipError::Lost } else { OwnershipError::Held(Some(node)) };
                    self.end_slot(slot, Err(result), out);
                    return;
                }
                r.stage = Stage::Propose { sent: now, accepted: Set::default() };
                r.answered = Set::default();
                r.refused = false;
                r.why = None;
                // A new id, so promises that arrive late are not counted against the proposes.
                self.next += 1;
                r.id = self.next;
                let id = r.id;
                let queued_slot = slot as u32;
                for lanes in &mut self.outbox {
                    lanes[LOGGED].push_back(Queued::Round {
                        slot: queued_slot,
                        generation,
                        round: id,
                        kind: Kind::Propose(lease),
                    });
                }
            }
            Next::Granted(until, accepted) => {
                let (renew, ballot_epoch, round) = (r.renew, r.ballot_epoch, r.id);
                let result = match k.held.as_mut() {
                    Some(held) if renew && now < held.until => {
                        if held.ballot_epoch != ballot_epoch {
                            held.accepted = Set::default();
                        }
                        held.accepted.0 |= accepted.0;
                        (held.until, held.ballot_epoch, held.round) = (until, ballot_epoch, round);
                        self.min_tick_at = self.min_tick_at.min(until);
                        Ok(held.epoch)
                    }
                    _ if renew => Err(OwnershipError::Lost),
                    _ if now < until => {
                        let epoch = ballot_epoch;
                        k.held = Some(Held { epoch, ballot_epoch, until, accepted, round });
                        self.min_tick_at = self.min_tick_at.min(until);
                        Ok(epoch)
                    }
                    _ => Err(OwnershipError::Unavailable("granted too late to use".into())),
                };
                self.end_slot(slot, result, out);
            }
            Next::Failed => {
                let (renew, refused, retried, why) = (r.renew, r.refused, r.retried, r.why);
                let still_held = k.held.as_ref().is_some_and(|h| now < h.until);
                if refused && !retried && (!renew || still_held) {
                    // Someone promised a larger epoch: once more above it, keeping a lease this node holds.
                    self.prepare_slot(slot, generation, renew, true, now, unix_us);
                } else {
                    self.end_slot(slot, Err(no_majority("no majority", why)), out);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests;
