//! Positions, batches and the storage contract behind replay. Nothing here is durable: the
//! one adapter, [`MemoryStore`], is a bounded ring.

use std::borrow::Borrow;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::hash::{BuildHasher, Hash, Hasher, RandomState};
use std::sync::{Arc, Mutex, OnceLock};

use axon::IdHash;
use bytes::Bytes;

use crate::hub::{DeliveryPolicy, NamespaceLimits, StreamError};

pub type Payload = Bytes;

/// Hashed once, when made, with a key drawn per process: a record looks its stream up in several maps on every hop,
/// and those take this hash as it is, while a peer naming streams still cannot choose their collisions.
#[derive(Clone)]
pub struct StreamKey {
    /// Combined `namespace || name` in one shared allocation so clones and drops perform a single atomic refcount op.
    text: Arc<str>,
    ns_len: usize,
    /// Stored for O(1) hashing and fast inequality rejection; ordering stays strictly by `(namespace, name)`.
    hash: u64,
}

impl PartialEq for StreamKey {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.hash == other.hash
            && self.ns_len == other.ns_len
            && (Arc::ptr_eq(&self.text, &other.text) || *self.text == *other.text)
    }
}

impl Eq for StreamKey {}

impl PartialOrd for StreamKey {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for StreamKey {
    #[inline]
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        if Arc::ptr_eq(&self.text, &other.text) && self.ns_len == other.ns_len {
            return std::cmp::Ordering::Equal;
        }
        if self.ns_len == other.ns_len {
            // Equal namespace length means lexicographic order of `ns || name` equals `(ns, name)` order.
            return (*self.text).cmp(&*other.text);
        }
        self.namespace().cmp(other.namespace()).then_with(|| self.name().cmp(other.name()))
    }
}

impl StreamKey {
    #[expect(clippy::disallowed_methods, reason = "never iterated; only equal keys must hash alike")]
    pub(crate) fn hash_state() -> &'static RandomState {
        static KEY: OnceLock<RandomState> = OnceLock::new();
        KEY.get_or_init(RandomState::new)
    }

    #[inline]
    fn join_strs(ns: &str, name: &str) -> Arc<str> {
        let total = ns.len() + name.len();
        if total <= 64 {
            let mut buf = [0u8; 64];
            buf[..ns.len()].copy_from_slice(ns.as_bytes());
            buf[ns.len()..total].copy_from_slice(name.as_bytes());
            let s = std::str::from_utf8(&buf[..total]).expect("both inputs are valid utf-8");
            return Arc::from(s);
        }
        if total <= 256 {
            let mut buf = [0u8; 256];
            buf[..ns.len()].copy_from_slice(ns.as_bytes());
            buf[ns.len()..total].copy_from_slice(name.as_bytes());
            let s = std::str::from_utf8(&buf[..total]).expect("both inputs are valid utf-8");
            return Arc::from(s);
        }
        let mut s = String::with_capacity(total);
        s.push_str(ns);
        s.push_str(name);
        Arc::from(s)
    }

    pub fn new(namespace: impl Into<Arc<str>>, name: impl Into<Arc<str>>) -> Self {
        let (ns, name) = (namespace.into(), name.into());
        let ns_acc = Self::hash_ns(ns.as_bytes());
        let hash = Self::finish_key_hash(ns_acc, name.as_bytes());
        let text = Self::join_strs(&ns, &name);
        Self { text, ns_len: ns.len(), hash }
    }

    /// Pre-hashes a namespace byte slice with the process-local keyed fast hasher.
    #[inline]
    pub(crate) fn hash_ns(ns_raw: &[u8]) -> u64 {
        let mut h = FastKeyBuildHasher::get().build_hasher();
        h.write(ns_raw);
        h.write_usize(ns_raw.len());
        h.acc
    }

    /// Finishes hashing a `(namespace, name)` pair from a pre-hashed namespace accumulator.
    #[inline]
    pub(crate) fn finish_key_hash(ns_acc: u64, name_raw: &[u8]) -> u64 {
        let bh = FastKeyBuildHasher::get();
        let mut h = FastKeyHasher { acc: ns_acc, k0: bh.k0, k1: bh.k1 };
        h.write(name_raw);
        h.write_usize(name_raw.len());
        h.finish()
    }

    /// Builds a key from raw wire bytes whose namespace prefix was already fed into `hash_ns`.
    #[inline]
    pub(crate) fn from_raw_hashed(ns_raw: &[u8], name_raw: &[u8], ns_acc: u64) -> Option<Self> {
        let ns_len = ns_raw.len();
        let total = ns_len + name_raw.len();
        if total <= 64 {
            let mut buf = [0u8; 64];
            buf[..ns_len].copy_from_slice(ns_raw);
            buf[ns_len..total].copy_from_slice(name_raw);
            let text_str = std::str::from_utf8(&buf[..total]).ok()?;
            if !text_str.is_char_boundary(ns_len) {
                return None;
            }
            let hash = Self::finish_key_hash(ns_acc, name_raw);
            return Some(Self { text: Arc::from(text_str), ns_len, hash });
        }
        if total <= 256 {
            let mut buf = [0u8; 256];
            buf[..ns_len].copy_from_slice(ns_raw);
            buf[ns_len..total].copy_from_slice(name_raw);
            let text_str = std::str::from_utf8(&buf[..total]).ok()?;
            if !text_str.is_char_boundary(ns_len) {
                return None;
            }
            let hash = Self::finish_key_hash(ns_acc, name_raw);
            return Some(Self { text: Arc::from(text_str), ns_len, hash });
        }
        let ns_str = std::str::from_utf8(ns_raw).ok()?;
        let name_str = std::str::from_utf8(name_raw).ok()?;
        let hash = Self::finish_key_hash(ns_acc, name_raw);
        let mut s = String::with_capacity(total);
        s.push_str(ns_str);
        s.push_str(name_str);
        Some(Self { text: Arc::from(s), ns_len, hash })
    }

    #[inline]
    pub fn namespace(&self) -> &str {
        &self.text[..self.ns_len]
    }

    #[inline]
    pub fn name(&self) -> &str {
        &self.text[self.ns_len..]
    }

    #[inline]
    pub(crate) fn valid(&self, max_bytes: usize) -> bool {
        self.ns_len > 0 && self.ns_len < self.text.len() && self.text.len() <= max_bytes
    }
}

impl Hash for StreamKey {
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        state.write_u64(self.hash);
    }
}

impl std::fmt::Debug for StreamKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StreamKey").field("namespace", &self.namespace()).field("name", &self.name()).finish()
    }
}

impl std::fmt::Display for StreamKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}/{}", self.namespace(), self.name())
    }
}

/// The inclusive last record seen. `generation` names a sequence domain, not an authority;
/// sequence 0 is the empty prefix.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct Cursor {
    pub generation: u64,
    pub sequence: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RecoveryError {
    UnknownStream,
    GenerationMismatch,
    HistoryUnavailable,
    InvalidBatch,
    Gap {
        expected: u64,
        actual: u64,
    },
    ConflictingDuplicate,
    PositionOverflow,
    LimitExceeded,
    InvalidSnapshot,
    Adapter(String),
    /// From `read_after` only: the source started a read and has nothing yet. The subscription stays recovering, and
    /// is driven again once the source's owner says the read is in (`StreamHub::history_ready`).
    Pending,
}

#[cold]
#[inline(never)]
fn clone_trace(trace: &axon::TraceContext) -> Box<axon::TraceContext> {
    Box::new(*trace)
}

/// A non-empty run of records with their origin positions.
#[derive(Debug, PartialEq, Eq)]
pub struct SequencedBatch {
    generation: u64,
    first: u64,
    records: Arc<[Payload]>,
    bytes: usize,
    /// Boxed so untraced batches keep `SequencedBatch` (48 B), `StreamEvent` (56 B), and `SubHot` (128 B) compact.
    trace: Option<Box<axon::TraceContext>>,
}

impl Clone for SequencedBatch {
    #[inline]
    fn clone(&self) -> Self {
        Self {
            generation: self.generation,
            first: self.first,
            records: self.records.clone(),
            bytes: self.bytes,
            trace: self.trace.as_deref().map(clone_trace),
        }
    }
}

impl SequencedBatch {
    pub fn new(generation: u64, first: u64, records: impl Into<Arc<[Payload]>>) -> Result<Self, RecoveryError> {
        let records = records.into();
        let bytes = records.iter().map(Bytes::len).sum();
        Self::from_arc_parts(generation, first, records, bytes, None)
    }

    pub(crate) fn from_arc_parts(
        generation: u64,
        first: u64,
        records: Arc<[Payload]>,
        bytes: usize,
        trace: Option<axon::TraceContext>,
    ) -> Result<Self, RecoveryError> {
        if first == 0 || records.is_empty() {
            return Err(RecoveryError::InvalidBatch);
        }
        // The last position there is stays unused, so the one after any record always exists.
        first.checked_add(records.len() as u64).ok_or(RecoveryError::PositionOverflow)?;
        Ok(Self { generation, first, records, bytes, trace: trace.map(Box::new) })
    }

    /// The trace this batch was published in, with the span that caused it: enter it to continue the trace from what
    /// a subscriber does with the batch. Live delivery carries it; a replay from history does not.
    #[inline]
    pub fn trace(&self) -> Option<axon::TraceContext> {
        self.trace.as_deref().copied()
    }

    pub fn traced(self, trace: Option<axon::TraceContext>) -> Self {
        Self { trace: trace.map(Box::new), ..self }
    }

    pub fn generation(&self) -> u64 {
        self.generation
    }

    pub fn first(&self) -> u64 {
        self.first
    }

    pub fn last(&self) -> u64 {
        self.first + self.records.len() as u64 - 1
    }

    pub fn cursor(&self) -> Cursor {
        Cursor { generation: self.generation, sequence: self.last() }
    }

    pub fn records(&self) -> &[Payload] {
        &self.records
    }

    pub(crate) fn records_arc(&self) -> &Arc<[Payload]> {
        &self.records
    }

    pub fn len(&self) -> usize {
        self.records.len()
    }

    pub fn is_empty(&self) -> bool {
        false
    }

    pub fn bytes(&self) -> usize {
        self.bytes
    }

    /// Drops the prefix at or before `sequence` without renumbering the rest: the one dedup primitive.
    pub fn after(self, sequence: u64) -> Option<Self> {
        if sequence < self.first {
            return Some(self);
        }
        if sequence >= self.last() {
            return None;
        }
        let records: Arc<[Payload]> = self.records[(sequence + 1 - self.first) as usize..].into();
        Some(Self { bytes: records.iter().map(Bytes::len).sum(), records, first: sequence + 1, ..self })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReadBounds {
    pub max_records: usize,
    pub max_bytes: usize,
}

/// What a source still holds. Empty history has `first == last + 1`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReplayRange {
    pub generation: u64,
    pub first: u64,
    pub last: u64,
}

impl ReplayRange {
    /// Whether every record in `(after, through]` is held.
    pub fn covers(&self, after: u64, through: u64) -> bool {
        after == through || (after < through && after + 1 >= self.first && through <= self.last)
    }
}

/// Top bit of `Snapshot::bytes` marking snapshots produced internally (`MemoryState` or `CoalesceByKey`)
/// whose records are guaranteed to be valid, unique, and strictly sorted by key.
const SNAPSHOT_SORTED_BIT: usize = 1usize << (usize::BITS - 1);

/// The state of a compacted stream: the latest record of each key, in key order, through a position.
#[derive(Clone, Debug)]
pub struct Snapshot {
    through: Cursor,
    records: Arc<[Payload]>,
    bytes: usize,
}

impl PartialEq for Snapshot {
    fn eq(&self, other: &Self) -> bool {
        self.through == other.through && self.bytes() == other.bytes() && self.records == other.records
    }
}

impl Eq for Snapshot {}

impl Snapshot {
    pub fn new(through: Cursor, records: impl Into<Arc<[Payload]>>) -> Self {
        let records = records.into();
        let bytes: usize = records.iter().map(|r| 4 + r.len()).sum();
        Self { through, records, bytes: bytes & !SNAPSHOT_SORTED_BIT }
    }

    pub(crate) fn from_arc_parts(through: Cursor, records: Arc<[Payload]>, bytes: usize) -> Self {
        Self { through, records, bytes: bytes & !SNAPSHOT_SORTED_BIT }
    }

    pub(crate) fn from_arc_parts_sorted(through: Cursor, records: Arc<[Payload]>, bytes: usize) -> Self {
        Self { through, records, bytes: bytes | SNAPSHOT_SORTED_BIT }
    }

    #[inline]
    pub(crate) fn is_sorted_unique(&self) -> bool {
        (self.bytes & SNAPSHOT_SORTED_BIT) != 0
    }

    /// The stream's own records follow it, from `through.sequence + 1`.
    pub fn through(&self) -> Cursor {
        self.through
    }

    pub fn records(&self) -> &[Payload] {
        &self.records
    }

    #[inline]
    pub(crate) fn records_arc(&self) -> &Arc<[Payload]> {
        &self.records
    }

    #[inline]
    pub(crate) fn records_arc_mut(&mut self) -> &mut Arc<[Payload]> {
        &mut self.records
    }

    #[inline]
    pub(crate) fn set_meta(&mut self, through: Cursor, bytes: usize) {
        self.through = through;
        self.bytes = (bytes & !SNAPSHOT_SORTED_BIT) | (self.bytes & SNAPSHOT_SORTED_BIT);
    }

    /// As it travels: each record and its 4-byte length, so a push sizes it as a batch of no records.
    #[inline]
    pub fn bytes(&self) -> usize {
        self.bytes & !SNAPSHOT_SORTED_BIT
    }
}

/// A record of a compacted stream: its key, then its value. An empty value removes the key.
///
/// # Panics
///
/// On a key longer than 65535 bytes.
pub fn keyed(key: &[u8], value: &[u8]) -> Payload {
    let len = u16::try_from(key.len()).expect("a key of at most 65535 bytes");
    [&len.to_be_bytes()[..], key, value].concat().into()
}

/// The key and value of a [`keyed`] record, or `None` when it is not one.
#[inline]
pub fn split_keyed(record: &Payload) -> Option<(Payload, Payload)> {
    let (&[hi, lo], _) = record.split_first_chunk::<2>()?;
    let len = u16::from_be_bytes([hi, lo]) as usize;
    let end = 2 + len;
    (record.len() >= end).then(|| (record.slice(2..end), record.slice(end..)))
}

#[inline]
pub(crate) fn keyed_key_slice(record: &[u8]) -> Option<&[u8]> {
    let (&[hi, lo], rest) = record.split_first_chunk::<2>()?;
    let len = u16::from_be_bytes([hi, lo]) as usize;
    rest.get(..len)
}

#[inline]
pub(crate) fn key_prefix(key: &[u8]) -> u64 {
    if let Some((&chunk, _)) = key.split_first_chunk::<8>() {
        u64::from_be_bytes(chunk)
    } else {
        let mut buf = [0u8; 8];
        buf[..key.len()].copy_from_slice(key);
        u64::from_be_bytes(buf)
    }
}

/// Per-process keyed fast 64-bit hasher seeded from [`StreamKey::hash_state`], resistant to crafted collisions.
#[derive(Clone, Copy)]
struct FastKeyBuildHasher {
    k0: u64,
    k1: u64,
}

impl FastKeyBuildHasher {
    fn get() -> Self {
        static SEEDS: OnceLock<(u64, u64)> = OnceLock::new();
        let &(k0, k1) = SEEDS.get_or_init(|| {
            let state = StreamKey::hash_state();
            (state.hash_one(0x9e37_79b9_7f4a_7c15u64) | 1, state.hash_one(0xbf58_476d_1ce4_e5b9u64) | 1)
        });
        Self { k0, k1 }
    }
}

struct FastKeyHasher {
    acc: u64,
    k0: u64,
    k1: u64,
}

#[inline]
fn fold_mix(a: u64, b: u64) -> u64 {
    let p = u128::from(a).wrapping_mul(u128::from(b));
    (p as u64) ^ ((p >> 64) as u64)
}

impl BuildHasher for FastKeyBuildHasher {
    type Hasher = FastKeyHasher;

    #[inline]
    fn build_hasher(&self) -> Self::Hasher {
        FastKeyHasher { acc: self.k0, k0: self.k0, k1: self.k1 }
    }
}

impl Hasher for FastKeyHasher {
    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        if let Ok(chunk) = <[u8; 8]>::try_from(bytes) {
            self.acc = fold_mix(self.acc ^ u64::from_le_bytes(chunk), self.k1);
            return;
        }
        let (chunks, rem) = bytes.as_chunks::<8>();
        for &chunk in chunks {
            self.acc = fold_mix(self.acc ^ u64::from_le_bytes(chunk), self.k1);
        }
        if !rem.is_empty() {
            let mut tail = [0u8; 8];
            tail[..rem.len()].copy_from_slice(rem);
            self.acc = fold_mix(self.acc ^ u64::from_le_bytes(tail), self.k1);
        }
    }

    #[inline]
    fn write_usize(&mut self, i: usize) {
        self.acc = fold_mix(self.acc ^ (i as u64), self.k0);
    }

    #[inline]
    fn finish(&self) -> u64 {
        fold_mix(self.acc, self.k0)
    }
}

/// A validated keyed record stored in [`MemoryState`], caching its big-endian 8-byte key prefix inline.
struct KeyedRecord {
    prefix: u64,
    key_len: u16,
    record: Payload,
}

impl KeyedRecord {
    #[inline]
    fn new(record: Payload, key_len: u16) -> Self {
        let prefix = key_prefix(&record[2..2 + key_len as usize]);
        Self { prefix, key_len, record }
    }

    #[inline]
    fn key_bytes(&self) -> &[u8] {
        &self.record[2..2 + self.key_len as usize]
    }
}

impl Borrow<[u8]> for KeyedRecord {
    #[inline]
    fn borrow(&self) -> &[u8] {
        self.key_bytes()
    }
}

impl PartialEq for KeyedRecord {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        if self.key_len != other.key_len || self.prefix != other.prefix {
            return false;
        }
        if self.key_len <= 8 {
            return true;
        }
        self.key_bytes()[8..] == other.key_bytes()[8..]
    }
}

impl Eq for KeyedRecord {}

impl Hash for KeyedRecord {
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        if self.key_len <= 8 {
            self.prefix.to_be_bytes()[..self.key_len as usize].hash(state);
        } else {
            self.key_bytes().hash(state);
        }
    }
}

enum UndoOp {
    Restore(KeyedRecord),
    Remove(usize),
}

/// A compacted stream's bounds, in its [`DeliveryPolicy::Compacted`](crate::DeliveryPolicy::Compacted).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CompactLimits {
    pub max_keys: usize,
    /// Summed over the latest records, each counted whole: key, value and the 2-byte key length.
    pub max_bytes: usize,
}

/// The limits of a [`DeliveryPolicy::Compacted`](crate::DeliveryPolicy::Compacted), `None` for any other policy.
pub(crate) fn compacted(policy: DeliveryPolicy) -> Option<CompactLimits> {
    match policy {
        DeliveryPolicy::Compacted(limits) => Some(limits),
        _ => None,
    }
}

/// A compacted stream's state at its origin: the latest record of each key.
pub(crate) struct MemoryState {
    limits: CompactLimits,
    latest: HashSet<KeyedRecord, FastKeyBuildHasher>,
    bytes: usize,
    undo: Vec<UndoOp>,
    cached: Option<Arc<[Payload]>>,
}

impl MemoryState {
    pub(crate) fn new(limits: CompactLimits) -> Self {
        Self {
            limits,
            latest: HashSet::with_hasher(FastKeyBuildHasher::get()),
            bytes: 0,
            undo: Vec::new(),
            cached: None,
        }
    }

    pub(crate) fn limits(&self) -> CompactLimits {
        self.limits
    }

    /// Invalidates the cached snapshot array on state mutation so hot ingest loops avoid eager binary searches.
    #[inline]
    fn refresh_or_invalidate_cache(&mut self, _records: &[Payload], _structure_changed: bool) {
        self.cached = None;
    }

    /// Fast path for callers that discard the state on error (such as relay caches) or have an infallible
    /// admission check and fit comfortably within limits, avoiding `undo` log bookkeeping.
    pub(crate) fn apply_no_rollback(&mut self, records: &[Payload]) -> bool {
        for record in records {
            if keyed_key_slice(record).is_none() {
                return false;
            }
        }
        let mut mutated = false;
        let mut structure_changed = false;
        for record in records {
            let key_len_u16 = u16::from_be_bytes([record[0], record[1]]);
            let key_len = key_len_u16 as usize;
            if record.len() > 2 + key_len {
                let new_len = record.len();
                if let Some(old) = self.latest.replace(KeyedRecord::new(record.clone(), key_len_u16)) {
                    self.bytes = self.bytes + new_len - old.record.len();
                } else {
                    self.bytes += new_len;
                    structure_changed = true;
                }
                mutated = true;
            } else {
                let key = &record[2..2 + key_len];
                if let Some(old) = self.latest.take(key) {
                    self.bytes -= old.record.len();
                    mutated = true;
                    structure_changed = true;
                }
            }
        }
        if self.latest.len() > self.limits.max_keys || self.bytes > self.limits.max_bytes {
            return false;
        }
        if mutated {
            self.refresh_or_invalidate_cache(records, structure_changed);
        }
        true
    }

    /// Fast path for infallible admission when `records` are guaranteed to fit within limits without rollback.
    pub(crate) fn apply_unadmitted(&mut self, records: &[Payload]) -> Result<(), StreamError> {
        let mut batch_bytes = 0usize;
        for record in records {
            if keyed_key_slice(record).is_none() {
                return Err(RecoveryError::InvalidBatch.into());
            }
            batch_bytes = batch_bytes.saturating_add(record.len());
        }
        if self.latest.len().saturating_add(records.len()) <= self.limits.max_keys
            && self.bytes.saturating_add(batch_bytes) <= self.limits.max_bytes
        {
            let mut mutated = false;
            let mut structure_changed = false;
            for record in records {
                let key_len_u16 = u16::from_be_bytes([record[0], record[1]]);
                let key_len = key_len_u16 as usize;
                if record.len() > 2 + key_len {
                    let new_len = record.len();
                    if let Some(old) = self.latest.replace(KeyedRecord::new(record.clone(), key_len_u16)) {
                        self.bytes = self.bytes + new_len - old.record.len();
                    } else {
                        self.bytes += new_len;
                        structure_changed = true;
                    }
                    mutated = true;
                } else {
                    let key = &record[2..2 + key_len];
                    if let Some(old) = self.latest.take(key) {
                        self.bytes -= old.record.len();
                        mutated = true;
                        structure_changed = true;
                    }
                }
            }
            if mutated {
                self.refresh_or_invalidate_cache(records, structure_changed);
            }
            return Ok(());
        }
        self.apply(records, &mut |_| Ok(()))
    }

    /// All of a batch or none of it: a malformed record is `InvalidBatch`, and a batch that would leave the state past
    /// its limits is `StateFull`. Then `admit` is asked, with the bytes the state would hold, and a refusal applies none.
    ///
    /// Out of line and not generic so the hot update loop stays compact in callers.
    #[inline(never)]
    pub(crate) fn apply(
        &mut self,
        records: &[Payload],
        admit: &mut dyn FnMut(usize) -> Result<(), StreamError>,
    ) -> Result<(), StreamError> {
        for record in records {
            if keyed_key_slice(record).is_none() {
                return Err(RecoveryError::InvalidBatch.into());
            }
        }
        let saved_bytes = self.bytes;
        let mut undo = std::mem::take(&mut self.undo);
        undo.clear();
        let mut mutated = false;
        let mut structure_changed = false;
        for (idx, record) in records.iter().enumerate() {
            let key_len_u16 = u16::from_be_bytes([record[0], record[1]]);
            let key_len = key_len_u16 as usize;
            if record.len() > 2 + key_len {
                let new_len = record.len();
                if let Some(old) = self.latest.replace(KeyedRecord::new(record.clone(), key_len_u16)) {
                    self.bytes = self.bytes + new_len - old.record.len();
                    undo.push(UndoOp::Restore(old));
                } else {
                    self.bytes += new_len;
                    undo.push(UndoOp::Remove(idx));
                    structure_changed = true;
                }
                mutated = true;
            } else {
                let key = &record[2..2 + key_len];
                if let Some(old) = self.latest.take(key) {
                    self.bytes -= old.record.len();
                    undo.push(UndoOp::Restore(old));
                    mutated = true;
                    structure_changed = true;
                }
            }
        }
        let res = if self.latest.len() > self.limits.max_keys || self.bytes > self.limits.max_bytes {
            Err(StreamError::StateFull)
        } else {
            admit(self.bytes)
        };
        if res.is_err() {
            for op in undo.drain(..).rev() {
                match op {
                    UndoOp::Restore(old) => {
                        self.latest.replace(old);
                    }
                    UndoOp::Remove(idx) => {
                        let rec = &records[idx];
                        let key_len = u16::from_be_bytes([rec[0], rec[1]]) as usize;
                        self.latest.remove(&rec[2..2 + key_len]);
                    }
                }
            }
            self.bytes = saved_bytes;
        } else {
            undo.clear();
            if mutated {
                self.refresh_or_invalidate_cache(records, structure_changed);
            }
        }
        if undo.capacity() > 512 {
            undo.shrink_to(512);
        }
        self.undo = undo;
        res
    }

    fn sorted_refs(&self) -> Vec<(u64, &KeyedRecord)> {
        let n = self.latest.len();
        if n == 0 {
            return Vec::new();
        }
        let cmp = |a: &(u64, &KeyedRecord), b: &(u64, &KeyedRecord)| {
            a.0.cmp(&b.0).then_with(|| {
                if a.1.key_len <= 8 && b.1.key_len <= 8 {
                    a.1.key_len.cmp(&b.1.key_len)
                } else {
                    a.1.key_bytes().cmp(b.1.key_bytes())
                }
            })
        };
        if n < 2048 {
            #[expect(
                clippy::disallowed_methods,
                reason = "sorted by unique key bytes immediately below, so output order is deterministic"
            )]
            let mut entries: Vec<(u64, &KeyedRecord)> = self.latest.iter().map(|r| (r.prefix, r)).collect();
            entries.sort_unstable_by(cmp);
            return entries;
        }
        // 10-bit MSB bucket partition keeps per-bucket sorts inside L1 cache for large key sets.
        const BUCKETS: usize = 1024;
        let mut counts = [0u32; BUCKETS];
        #[expect(
            clippy::disallowed_methods,
            reason = "partitioned and sorted by unique key bytes immediately below, so output order is deterministic"
        )]
        let raw: Vec<(u64, &KeyedRecord)> = self
            .latest
            .iter()
            .map(|r| {
                counts[(r.prefix >> 54) as usize] += 1;
                (r.prefix, r)
            })
            .collect();
        let mut starts = [0usize; BUCKETS];
        let mut sum = 0usize;
        for b in 0..BUCKETS {
            starts[b] = sum;
            sum += counts[b] as usize;
        }
        let mut cursors = starts;
        let mut out = vec![raw[0]; n];
        for item in raw {
            let b = (item.0 >> 54) as usize;
            out[cursors[b]] = item;
            cursors[b] += 1;
        }
        for b in 0..BUCKETS {
            let s = starts[b];
            let e = cursors[b];
            if e - s > 1 {
                out[s..e].sort_unstable_by(cmp);
            }
        }
        out
    }

    /// The latest record of each key, in key order.
    #[cfg(test)]
    pub(crate) fn latest(&self) -> Vec<Payload> {
        if let Some(cached) = &self.cached {
            return cached.to_vec();
        }
        self.sorted_refs().into_iter().map(|(_, r)| r.record.clone()).collect()
    }

    /// The latest record of each key, in key order, populating and reusing `self.cached`.
    pub(crate) fn latest_cached(&mut self) -> Arc<[Payload]> {
        if let Some(cached) = &self.cached {
            return cached.clone();
        }
        let n = self.latest.len();
        let arc: Arc<[Payload]> = if n == 0 {
            Arc::from([])
        } else if n <= 128 {
            #[expect(
                clippy::disallowed_methods,
                reason = "sorted by unique key bytes immediately below, so output order is deterministic"
            )]
            let mut iter = self.latest.iter();
            let first = iter.next().expect("n > 0");
            let mut buf = [(first.prefix, first); 128];
            let mut count = 1usize;
            #[expect(
                clippy::iter_over_hash_type,
                reason = "sorted by unique key bytes immediately below, so output order is deterministic"
            )]
            for r in iter {
                buf[count] = (r.prefix, r);
                count += 1;
            }
            buf[..count].sort_unstable_by(|a, b| {
                a.0.cmp(&b.0).then_with(|| {
                    if a.1.key_len <= 8 && b.1.key_len <= 8 {
                        a.1.key_len.cmp(&b.1.key_len)
                    } else {
                        a.1.key_bytes().cmp(b.1.key_bytes())
                    }
                })
            });
            Arc::from_iter(buf[..count].iter().map(|(_, r)| r.record.clone()))
        } else {
            let sorted = self.sorted_refs();
            sorted.into_iter().map(|(_, r)| r.record.clone()).collect()
        };
        self.cached = Some(arc.clone());
        arc
    }

    /// Consumes the state and returns the latest records in key order without creating an intermediate `Arc`.
    pub(crate) fn into_latest_vec(self) -> Vec<Payload> {
        if let Some(cached) = self.cached {
            return cached.to_vec();
        }
        let n = self.latest.len();
        if n == 0 {
            return Vec::new();
        }
        if n <= 128 {
            let mut entries: Vec<KeyedRecord> = self.latest.into_iter().collect();
            entries.sort_unstable_by(|a, b| {
                a.prefix.cmp(&b.prefix).then_with(|| {
                    if a.key_len <= 8 && b.key_len <= 8 {
                        a.key_len.cmp(&b.key_len)
                    } else {
                        a.key_bytes().cmp(b.key_bytes())
                    }
                })
            });
            return entries.into_iter().map(|r| r.record).collect();
        }
        self.sorted_refs().into_iter().map(|(_, r)| r.record.clone()).collect()
    }

    /// Builds a snapshot of the latest records in key order, reusing a cached array when unchanged.
    pub(crate) fn snapshot(&mut self, cursor: Cursor) -> Snapshot {
        let records = self.latest_cached();
        Snapshot::from_arc_parts_sorted(cursor, records, self.bytes + 4 * self.latest.len())
    }

    /// The bytes of those records.
    pub(crate) fn bytes(&self) -> usize {
        self.bytes
    }
}

/// History an application already keeps. Calls are synchronous, bounded and never block: a source that must do I/O
/// starts the read, answers `read_after` with [`RecoveryError::Pending`], and wakes the hub when the read is in.
pub trait RecoverySource: Send + Sync {
    fn available_range(&self, key: &StreamKey) -> Result<ReplayRange, RecoveryError>;

    /// Contiguous records strictly after `after`, none later than `through`, within `bounds`.
    /// Empty output short of `through` means the history is gone.
    fn read_after(
        &self,
        key: &StreamKey,
        after: Cursor,
        through: u64,
        bounds: ReadBounds,
    ) -> Result<Vec<SequencedBatch>, RecoveryError>;
}

#[derive(Clone, Copy, Debug)]
pub struct MemoryLimits {
    pub max_streams: usize,
    pub max_records_per_stream: usize,
    pub max_bytes_per_stream: usize,
    pub max_key_bytes: usize,
}

impl Default for MemoryLimits {
    fn default() -> Self {
        Self { max_streams: 1024, max_records_per_stream: 16_384, max_bytes_per_stream: 16 << 20, max_key_bytes: 4096 }
    }
}

/// The ring of every stream in one namespace, in place of the store-wide bounds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RingLimits {
    pub namespace: String,
    pub max_records: usize,
    pub max_bytes: usize,
}

struct BatchEntry {
    records: Arc<[Payload]>,
    start: usize,
    bytes: usize,
}

impl BatchEntry {
    #[inline]
    fn len(&self) -> usize {
        self.records.len() - self.start
    }

    #[inline]
    fn slice(&self) -> &[Payload] {
        &self.records[self.start..]
    }
}

struct Log {
    max_records: usize,
    max_bytes: usize,
    generation: u64,
    /// Sequence the next appended record gets.
    next: u64,
    entries: VecDeque<BatchEntry>,
    len: usize,
    bytes: usize,
    /// Opened with `open`, an origin's: held to its namespace's `ring_bytes`, with its compacted state.
    budgeted: bool,
    /// The bytes of the stream's compacted state at this origin.
    state: usize,
}

impl Log {
    #[inline]
    fn first(&self) -> u64 {
        self.next - self.len as u64
    }

    fn pop_front_record(&mut self) -> Option<usize> {
        let front = self.entries.front_mut()?;
        let rlen = front.records[front.start].len();
        if let Some(slice) = Arc::get_mut(&mut front.records) {
            slice[front.start] = Bytes::new();
        }
        front.start += 1;
        front.bytes -= rlen;
        if front.start == front.records.len() {
            self.entries.pop_front();
        }
        self.len -= 1;
        self.bytes -= rlen;
        Some(rlen)
    }

    fn evict_to(&mut self, max_records: usize, max_bytes: usize) {
        while self.len > max_records || self.bytes > max_bytes {
            let Some(front) = self.entries.front() else { break };
            if self.len - front.len() >= max_records || self.bytes - front.bytes >= max_bytes {
                let dropped = self.entries.pop_front().expect("checked front");
                self.len -= dropped.len();
                self.bytes -= dropped.bytes;
            } else if self.pop_front_record().is_none() {
                break;
            }
        }
        // Release any evicted prefix still pinned by a shared batch so the ring never retains uncounted bytes.
        if let Some(front) = self.entries.front_mut()
            && front.start > 0
            && Arc::get_mut(&mut front.records).is_none()
        {
            front.records = Arc::from(front.slice());
            front.start = 0;
        }
    }

    fn record_at(&self, mut offset: usize) -> &Payload {
        for entry in &self.entries {
            let elen = entry.len();
            if offset < elen {
                return &entry.records[entry.start + offset];
            }
            offset -= elen;
        }
        unreachable!("offset within log.len")
    }
}

/// A volatile bounded ring per stream, evicting from the front.
pub struct MemoryStore {
    limits: MemoryLimits,
    rings: Vec<RingLimits>,
    /// Per namespace with `ring_bytes`: the most, and the bytes its budgeted rings hold.
    budgets: BTreeMap<String, (usize, usize)>,
    logs: HashMap<StreamKey, Log, IdHash>,
    total: usize,
}

impl MemoryStore {
    pub fn new(limits: MemoryLimits) -> Result<Self, RecoveryError> {
        let l = &limits;
        let all = [l.max_streams, l.max_records_per_stream, l.max_bytes_per_stream, l.max_key_bytes];
        if all.contains(&0) {
            return Err(RecoveryError::LimitExceeded);
        }
        Ok(Self { limits, rings: Vec::new(), budgets: BTreeMap::new(), logs: HashMap::default(), total: 0 })
    }

    /// Bounds the rings of some namespaces on their own. A batch larger than its ring keeps its tail.
    pub fn with_rings(mut self, rings: Vec<RingLimits>) -> Self {
        self.rings = rings;
        self
    }

    /// Holds the rings opened with `open` of each namespace with `ring_bytes` to it together: a ring that grows past it
    /// gives up its own oldest records, never another's.
    pub(crate) fn with_namespaces(mut self, limits: &BTreeMap<String, NamespaceLimits>) -> Self {
        self.budgets = limits.iter().filter_map(|(ns, l)| Some((ns.clone(), (l.ring_bytes?, 0)))).collect();
        self
    }

    /// The most bytes the key's ring and compacted state may hold together without another of its namespace giving
    /// any up; `None` without a budget.
    pub(crate) fn ring_room(&self, key: &StreamKey) -> Option<usize> {
        if self.budgets.is_empty() {
            return None;
        }
        let (max, used) = self.budgets.get(key.namespace())?;
        let log = self.logs.get(key).filter(|log| log.budgeted)?;
        Some(max - (used - log.bytes - log.state))
    }

    /// Counts the bytes of the key's compacted state toward its namespace's `ring_bytes`, beside its ring, which gives
    /// up its oldest records to make room.
    pub(crate) fn hold_state(&mut self, key: &StreamKey, bytes: usize) {
        if self.budgets.is_empty() {
            if let Some(log) = self.logs.get_mut(key) {
                log.state = bytes;
            }
            return;
        }
        let room = self.ring_room(key).unwrap_or(usize::MAX);
        let Some(log) = self.logs.get_mut(key) else { return };
        let (held, state) = (log.bytes, std::mem::replace(&mut log.state, bytes));
        let cap = room.saturating_sub(bytes);
        if log.bytes > cap {
            log.evict_to(log.max_records, cap);
        }
        let (after, budgeted) = (log.bytes, log.budgeted);
        if budgeted && let Some((_, used)) = self.budgets.get_mut(key.namespace()) {
            *used = *used + bytes - state;
        }
        self.charge(key, budgeted, held, after);
    }

    fn charge(&mut self, key: &StreamKey, budgeted: bool, before: usize, after: usize) {
        self.total = self.total + after - before;
        if budgeted
            && !self.budgets.is_empty()
            && let Some((_, used)) = self.budgets.get_mut(key.namespace())
        {
            *used = *used + after - before;
        }
    }

    /// Record payload held across all rings.
    pub fn total_bytes(&self) -> usize {
        self.total
    }

    pub fn open(&mut self, key: &StreamKey, generation: u64) -> Result<(), RecoveryError> {
        self.open_origin(key, Cursor { generation, sequence: 0 })
    }

    /// An origin's history, held to its namespace's budget as [`open`](Self::open)'s, that goes on after `after`: one
    /// resumed from disk.
    pub(crate) fn open_origin(&mut self, key: &StreamKey, after: Cursor) -> Result<(), RecoveryError> {
        self.open_at(key, after)?;
        self.logs.get_mut(key).expect("opened above").budgeted = true;
        Ok(())
    }

    /// Starts a history whose first record will be `after.sequence + 1`: a relay joining mid-stream.
    pub fn open_at(&mut self, key: &StreamKey, after: Cursor) -> Result<(), RecoveryError> {
        if !key.valid(self.limits.max_key_bytes) {
            return Err(RecoveryError::InvalidBatch);
        }
        if self.logs.contains_key(key) {
            return Err(RecoveryError::ConflictingDuplicate);
        }
        if self.logs.len() >= self.limits.max_streams {
            return Err(RecoveryError::LimitExceeded);
        }
        let next = after.sequence.checked_add(1).ok_or(RecoveryError::PositionOverflow)?;
        let (max_records, max_bytes) = self.ring_limits(key);
        let log = Log {
            max_records,
            max_bytes,
            generation: after.generation,
            next,
            entries: VecDeque::new(),
            len: 0,
            bytes: 0,
            budgeted: false,
            state: 0,
        };
        self.logs.insert(key.clone(), log);
        Ok(())
    }

    /// The records and bytes the key's ring holds at most.
    pub(crate) fn ring_limits(&self, key: &StreamKey) -> (usize, usize) {
        let ring = self.rings.iter().find(|r| r.namespace == key.namespace());
        ring.map_or((self.limits.max_records_per_stream, self.limits.max_bytes_per_stream), |r| {
            (r.max_records, r.max_bytes)
        })
    }

    /// Discards the whole prior sequence domain.
    pub fn restart(&mut self, key: &StreamKey, generation: u64) -> Result<(), RecoveryError> {
        let log = self.logs.get_mut(key).ok_or(RecoveryError::UnknownStream)?;
        if log.generation == generation {
            return Err(RecoveryError::GenerationMismatch);
        }
        let (before, budgeted) = (log.bytes, log.budgeted);
        *log = Log { generation, next: 1, entries: VecDeque::new(), len: 0, bytes: 0, ..*log };
        self.charge(key, budgeted, before, 0);
        self.hold_state(key, 0);
        Ok(())
    }

    pub fn remove(&mut self, key: &StreamKey) -> bool {
        self.hold_state(key, 0);
        let Some(log) = self.logs.remove(key) else { return false };
        self.charge(key, log.budgeted, log.bytes, 0);
        true
    }

    /// Validates before mutating. Overlap is checked byte-for-byte where it is still held;
    /// an evicted overlap cannot be checked and is skipped. A batch larger than the ring keeps its tail.
    pub fn append(&mut self, key: &StreamKey, batch: &SequencedBatch) -> Result<(), RecoveryError> {
        let room = self.ring_room(key).unwrap_or(usize::MAX);
        let log = self.logs.get_mut(key).ok_or(RecoveryError::UnknownStream)?;
        if batch.generation != log.generation {
            return Err(RecoveryError::GenerationMismatch);
        }
        if batch.first > log.next {
            return Err(RecoveryError::Gap { expected: log.next, actual: batch.first });
        }
        let skip = (log.next - batch.first) as usize;
        if skip > 0 {
            let first = log.first();
            for (sequence, record) in (batch.first..log.next).zip(batch.records.iter()) {
                if sequence >= first && *log.record_at((sequence - first) as usize) != *record {
                    return Err(RecoveryError::ConflictingDuplicate);
                }
            }
        }
        let before = log.bytes;
        if skip < batch.records.len() {
            let added_records = batch.records.len() - skip;
            let added_bytes = if skip == 0 { batch.bytes } else { batch.records[skip..].iter().map(Bytes::len).sum() };
            log.bytes += added_bytes;
            log.len += added_records;
            log.next += added_records as u64;
            let records = if skip == 0 { batch.records_arc().clone() } else { Arc::from(&batch.records[skip..]) };
            log.entries.push_back(BatchEntry { records, start: 0, bytes: added_bytes });
        }
        let max_bytes = log.max_bytes.min(room.saturating_sub(log.state));
        if log.len > log.max_records || log.bytes > max_bytes {
            log.evict_to(log.max_records, max_bytes);
        }
        let (after, budgeted) = (log.bytes, log.budgeted);
        self.charge(key, budgeted, before, after);
        Ok(())
    }

    pub fn retained_bytes(&self, key: &StreamKey) -> usize {
        self.logs.get(key).map_or(0, |log| log.bytes)
    }
}

impl RecoverySource for MemoryStore {
    fn available_range(&self, key: &StreamKey) -> Result<ReplayRange, RecoveryError> {
        let log = self.logs.get(key).ok_or(RecoveryError::UnknownStream)?;
        Ok(ReplayRange { generation: log.generation, first: log.first(), last: log.next - 1 })
    }

    fn read_after(
        &self,
        key: &StreamKey,
        after: Cursor,
        through: u64,
        bounds: ReadBounds,
    ) -> Result<Vec<SequencedBatch>, RecoveryError> {
        let log = self.logs.get(key).ok_or(RecoveryError::UnknownStream)?;
        let range = ReplayRange { generation: log.generation, first: log.first(), last: log.next - 1 };
        if after.generation != range.generation {
            return Err(RecoveryError::GenerationMismatch);
        }
        if !range.covers(after.sequence, through) {
            return Err(RecoveryError::HistoryUnavailable);
        }
        if after.sequence == through {
            return Ok(Vec::new());
        }
        let mut skip = (after.sequence + 1 - range.first) as usize;
        let max_take = (through - after.sequence).min(bounds.max_records as u64) as usize;
        let mut entry_idx = 0usize;
        while entry_idx < log.entries.len() {
            let elen = log.entries[entry_idx].len();
            if skip < elen {
                break;
            }
            skip -= elen;
            entry_idx += 1;
        }
        // Fast path: an aligned single entry satisfies the whole read without cloning payloads.
        let first_entry = &log.entries[entry_idx];
        if skip == 0
            && first_entry.start == 0
            && first_entry.records.len() <= max_take
            && first_entry.bytes <= bounds.max_bytes
        {
            let next_fits = first_entry.records.len() < max_take
                && log
                    .entries
                    .get(entry_idx + 1)
                    .is_some_and(|next| first_entry.bytes + next.slice()[0].len() <= bounds.max_bytes);
            if !next_fits {
                let batch = SequencedBatch::from_arc_parts(
                    after.generation,
                    after.sequence + 1,
                    first_entry.records.clone(),
                    first_entry.bytes,
                    None,
                )?;
                return Ok(vec![batch]);
            }
        }
        let mut count = 0usize;
        let mut bytes = 0usize;
        'scan: for (i, entry) in log.entries.iter().skip(entry_idx).enumerate() {
            let slice = if i == 0 { &entry.slice()[skip..] } else { entry.slice() };
            for record in slice {
                if count >= max_take || bytes + record.len() > bounds.max_bytes {
                    break 'scan;
                }
                bytes += record.len();
                count += 1;
            }
        }
        if count == 0 {
            return Err(RecoveryError::LimitExceeded);
        }
        let mut out = Vec::with_capacity(count);
        let mut rem = count;
        for (i, entry) in log.entries.iter().skip(entry_idx).enumerate() {
            if rem == 0 {
                break;
            }
            let slice = if i == 0 { &entry.slice()[skip..] } else { entry.slice() };
            let take = rem.min(slice.len());
            out.extend_from_slice(&slice[..take]);
            rem -= take;
        }
        let records: Arc<[Payload]> = Arc::from_iter(out);
        Ok(vec![SequencedBatch::from_arc_parts(after.generation, after.sequence + 1, records, bytes, None)?])
    }
}

/// The page of `records`, the ones after `after` in order, that ends by `through` and fits `bounds`; `LimitExceeded`
/// when not even the first fits.
pub(crate) fn page<'a>(
    after: Cursor,
    through: u64,
    bounds: ReadBounds,
    records: impl IntoIterator<Item = &'a Payload>,
) -> Result<Vec<SequencedBatch>, RecoveryError> {
    let (mut page, mut bytes) = (Vec::new(), 0);
    for record in records.into_iter().take(through.saturating_sub(after.sequence) as usize) {
        if page.len() >= bounds.max_records || bytes + record.len() > bounds.max_bytes {
            break;
        }
        bytes += record.len();
        page.push(record.clone());
    }
    if page.is_empty() {
        return Err(RecoveryError::LimitExceeded);
    }
    Ok(vec![SequencedBatch::new(after.generation, after.sequence + 1, page)?])
}

/// A store the publisher appends to while subscriptions replay from it.
impl<S: RecoverySource> RecoverySource for Mutex<S> {
    fn available_range(&self, key: &StreamKey) -> Result<ReplayRange, RecoveryError> {
        lock(self).available_range(key)
    }

    fn read_after(
        &self,
        key: &StreamKey,
        after: Cursor,
        through: u64,
        bounds: ReadBounds,
    ) -> Result<Vec<SequencedBatch>, RecoveryError> {
        lock(self).read_after(key, after, through, bounds)
    }
}

pub(crate) fn lock<S>(store: &Mutex<S>) -> std::sync::MutexGuard<'_, S> {
    store.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn state() -> MemoryState {
        let mut state = MemoryState::new(CompactLimits { max_keys: 3, max_bytes: 64 });
        let records = [keyed(b"a", b"1"), keyed(b"b", b"22"), keyed(b"c", b"333")];
        state.apply(&records, &mut |_| Ok(())).expect("fits");
        state
    }

    /// A batch that replaces, removes and adds back a key, removes another and adds a new one.
    fn churn() -> Vec<Payload> {
        vec![keyed(b"a", b"x"), keyed(b"a", b""), keyed(b"b", b""), keyed(b"a", b"yy"), keyed(b"d", b"4")]
    }

    #[test]
    fn a_state_holds_its_keys_in_the_order_of_their_bytes() {
        let keys: [&[u8]; 10] =
            [b"abcdefgi", b"a\0", b"b", b"abcdefgh\0", b"", b"a", b"abcdefghi", b"a\x01", b"abcdefgh", b"\xff"];
        let mut state = MemoryState::new(CompactLimits { max_keys: 16, max_bytes: 1024 });
        let records: Vec<Payload> = keys.iter().map(|k| keyed(k, b"v")).collect();
        state.apply(&records, &mut |_| Ok(())).expect("fits");
        let mut sorted = keys.to_vec();
        sorted.sort();
        assert_eq!(state.latest(), sorted.iter().map(|k| keyed(k, b"v")).collect::<Vec<_>>());
    }

    #[test]
    fn a_ring_of_shared_batches_evicts_checks_and_reads_record_by_record() {
        let limits = MemoryLimits {
            max_streams: 4,
            max_records_per_stream: 5,
            max_bytes_per_stream: 1 << 20,
            max_key_bytes: 64,
        };
        let mut store = MemoryStore::new(limits).expect("limits");
        let key = StreamKey::new("ns", "ring");
        store.open(&key, 1).expect("open");
        let record = |n: u64| Bytes::from(vec![n as u8; n as usize]);
        let batch =
            |first: u64, n: u64| SequencedBatch::new(1, first, (first..first + n).map(record).collect::<Vec<_>>());
        for first in [1, 4, 7, 10] {
            store.append(&key, &batch(first, 3).expect("batch")).expect("append");
        }
        let held = |store: &MemoryStore| store.available_range(&key).map(|r| (r.first, r.last));
        assert_eq!(held(&store), Ok((8, 12)));
        assert_eq!(store.retained_bytes(&key), (8..=12).sum::<u64>() as usize);
        let read = |store: &MemoryStore, after: u64, through: u64| {
            let bounds = ReadBounds { max_records: 16, max_bytes: 1 << 20 };
            store
                .read_after(&key, Cursor { generation: 1, sequence: after }, through, bounds)
                .map(|page| page.iter().flat_map(|b| (b.first()..).zip(b.records().to_vec())).collect::<Vec<_>>())
        };
        assert_eq!(read(&store, 8, 11), Ok((9..=11).map(|n| (n, record(n))).collect()));

        store.append(&key, &batch(9, 5).expect("batch")).expect("the overlap matches");
        assert_eq!(held(&store), Ok((9, 13)));
        let other = SequencedBatch::new(1, 12, vec![record(12), record(1)]).expect("batch");
        assert_eq!(store.append(&key, &other), Err(RecoveryError::ConflictingDuplicate));
        assert_eq!(held(&store), Ok((9, 13)));

        store.append(&key, &batch(14, 8).expect("batch")).expect("append");
        assert_eq!(held(&store), Ok((17, 21)));
        assert_eq!(store.retained_bytes(&key), (17..=21).sum::<u64>() as usize);
        assert_eq!(store.total_bytes(), store.retained_bytes(&key));
        assert_eq!(read(&store, 16, 21), Ok((17..=21).map(|n| (n, record(n))).collect()));
        assert_eq!(read(&store, 15, 21), Err(RecoveryError::HistoryUnavailable));
    }

    #[test]
    fn a_ring_releases_overlapped_and_evicted_records() {
        let limits = MemoryLimits {
            max_streams: 4,
            max_records_per_stream: 6,
            max_bytes_per_stream: 1 << 20,
            max_key_bytes: 64,
        };
        let mut store = MemoryStore::new(limits).expect("limits");
        let key = StreamKey::new("ns", "overlap");
        store.open(&key, 1).expect("open");
        let records = |from: u64, to: u64| (from..=to).map(|n| Bytes::from(vec![n as u8; 8])).collect::<Vec<_>>();
        let first = SequencedBatch::new(1, 1, records(1, 3)).expect("batch");
        let evicted = first.records()[0].clone();
        store.append(&key, &first).expect("append");
        let overlap = SequencedBatch::new(1, 2, records(2, 6)).expect("batch");
        let overlapped = overlap.records()[0].clone();
        store.append(&key, &overlap).expect("the overlap matches");
        drop(overlap);
        assert!(overlapped.is_unique(), "the ring holds a record it already had");
        assert_eq!(store.retained_bytes(&key), 6 * 8);

        // Partial eviction from a shared front batch drops the evicted record immediately.
        store.append(&key, &SequencedBatch::new(1, 7, records(7, 7)).expect("batch")).expect("append");
        drop(first);
        assert!(evicted.is_unique(), "the ring holds an evicted record");
        assert_eq!(store.retained_bytes(&key), 6 * 8);
    }

    #[test]
    fn a_refused_batch_leaves_the_state_as_it_was() {
        let mut state = state();
        let (latest, bytes) = (state.latest(), state.bytes());
        let refused = state.apply(&churn(), &mut |_| Err(StreamError::LimitExceeded));
        assert_eq!(refused, Err(StreamError::LimitExceeded));
        assert_eq!((state.latest(), state.bytes()), (latest.clone(), bytes));

        let mut tight = CompactLimits { max_keys: 3, max_bytes: bytes };
        state.limits = tight;
        let full = state.apply(&[keyed(b"c", b"3333"), keyed(b"e", b"5")], &mut |_| Ok(()));
        assert_eq!(full, Err(StreamError::StateFull));
        assert_eq!((state.latest(), state.bytes()), (latest.clone(), bytes));

        tight.max_bytes = 64;
        state.limits = tight;
        let invalid = state.apply(&[keyed(b"a", b"9"), Bytes::from_static(&[0xff])], &mut |_| Ok(()));
        assert_eq!(invalid, Err(RecoveryError::InvalidBatch.into()));
        assert_eq!((state.latest(), state.bytes()), (latest, bytes));
    }

    #[test]
    fn only_the_state_after_the_batch_is_held_to_the_limits() {
        let mut state = state();
        let mut asked = Vec::new();
        let mut admit = |bytes| {
            asked.push(bytes);
            Ok(())
        };
        state.apply(&churn(), &mut admit).expect("three keys after it");
        let latest = [keyed(b"a", b"yy"), keyed(b"c", b"333"), keyed(b"d", b"4")];
        assert_eq!(state.latest(), latest);
        let bytes = latest.iter().map(Bytes::len).sum::<usize>();
        assert_eq!((state.bytes(), asked), (bytes, vec![bytes]));
        let snapshot = state.snapshot(Cursor { generation: 1, sequence: 9 });
        assert_eq!(snapshot, Snapshot::new(Cursor { generation: 1, sequence: 9 }, latest.to_vec()));
    }
}
