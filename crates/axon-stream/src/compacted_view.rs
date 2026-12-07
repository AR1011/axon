//! Materialized replicated key-value views and diffing publishers built on compacted streams.

use std::any::Any;
use std::borrow::Borrow;
use std::cell::RefCell;
use std::cmp::Ordering as CmpOrdering;
use std::collections::BTreeMap;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use bytes::Bytes;
use parking_lot::Mutex;
use tokio::sync::{Notify, broadcast};
use tokio::task::JoinHandle;

use crate::hub::{
    DeliveryPolicy, FollowMode, FollowPolicy, HubLimits, OnReset, SlowConsumerPolicy, StartPosition, StreamError,
    StreamEvent, SubscribeOptions,
};
use crate::node::StreamNode;
use crate::recovery::{CompactLimits, Cursor, Payload, RecoveryError, StreamKey, keyed, split_keyed};

/// Magic header for local cold-start snapshot files.
const SNAPSHOT_MAGIC: &[u8; 8] = b"AXONSV01";
const TLS_CACHE_SLOTS: usize = 8;
/// Maximum consecutive queued batches folded into one published snapshot before yielding to readers.
const MAX_COALESCE_BATCHES: usize = 64;

/// Packed `freshness_state` bit layout:
/// - bit 0: `caught_up`
/// - bit 1: `from_snapshot_file`
/// - bits 2..64: `degraded_since_us` (`0` when healthy; non-zero `unix_micros` when degraded)
const FLAG_CAUGHT_UP: u64 = 1;
const FLAG_FROM_SNAPSHOT_FILE: u64 = 2;
const DEGRADED_SHIFT: u32 = 2;
const MAX_DEGRADED_US: u64 = u64::MAX >> DEGRADED_SHIFT;

static NEXT_VIEW_ID: AtomicU64 = AtomicU64::new(1);

/// Change notification emitted by [`TableChanges`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TableChange<K> {
    /// The entire table was replaced (initial snapshot, stream reset, or watcher lagged).
    Full,
    /// Specific keys were inserted, updated, or removed.
    Keys(Vec<K>),
}

/// Freshness metadata observed alongside a [`CompactedView::read`] snapshot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Freshness {
    /// Stream cursor through which the materialized table has applied updates, if any.
    pub cursor: Option<Cursor>,
    /// True once a live snapshot and catch-up barrier have been applied.
    pub caught_up: bool,
    /// True when the view is stale (not yet caught up, or origin lost past `stale_after`).
    pub stale: bool,
    /// True while the entries come solely from a cold-start `snapshot_file` prior to live catch-up.
    pub from_snapshot_file: bool,
}

/// Key/value wire codec for entries stored in a compacted stream.
///
/// Encoded values for live entries must be non-empty because compacted streams reserve empty
/// payloads as deletion tombstones.
pub trait EntryCodec<K, V>: Send + Sync + 'static {
    type Error: fmt::Display;

    fn encode_key(&self, key: &K) -> Result<Vec<u8>, Self::Error>;
    fn decode_key(&self, bytes: &[u8]) -> Result<K, Self::Error>;
    fn encode_value(&self, value: &V) -> Result<Vec<u8>, Self::Error>;
    fn decode_value(&self, bytes: &[u8]) -> Result<V, Self::Error>;
}

/// Configuration for [`CompactedView::follow`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompactedViewConfig {
    /// Grace window after origin loss or interruption before [`CompactedView::is_stale`] flips to
    /// `true`. `None` marks the view stale immediately on loss (fail-closed).
    pub stale_after: Option<Duration>,
    /// Capacity of the broadcast channel feeding [`TableChanges`] watchers before collapsing to
    /// [`TableChange::Full`].
    pub watch_buffer: usize,
    /// Optional local file for persisting raw keyed snapshots across restarts for cold-start reads.
    pub snapshot_file: Option<PathBuf>,
}

impl Default for CompactedViewConfig {
    fn default() -> Self {
        Self { stale_after: Some(Duration::from_secs(5)), watch_buffer: 64, snapshot_file: None }
    }
}

impl CompactedViewConfig {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_stale_after(mut self, stale_after: Option<Duration>) -> Self {
        self.stale_after = stale_after;
        self
    }

    pub fn with_watch_buffer(mut self, watch_buffer: usize) -> Self {
        self.watch_buffer = watch_buffer;
        self
    }

    pub fn with_snapshot_file(mut self, path: impl Into<PathBuf>) -> Self {
        self.snapshot_file = Some(path.into());
        self
    }
}

struct Table<K, V> {
    entries: BTreeMap<K, V>,
    cursor: Option<Cursor>,
}

type TlsSlot = (u64, u64, Option<Arc<dyn Any + Send + Sync>>);

thread_local! {
    static RCU_CACHE: RefCell<[TlsSlot; TLS_CACHE_SLOTS]> = const {
        RefCell::new([const { (0, 0, None) }; TLS_CACHE_SLOTS])
    };
}

struct ViewInner<K, V> {
    id: u64,
    key: StreamKey,
    version: AtomicU64,
    /// Packed `caught_up`, `from_snapshot_file`, and `degraded_since_us` so hot reads need a single load.
    freshness_state: AtomicU64,
    stale_after_us: u64,
    current: Mutex<Arc<Table<K, V>>>,
    changes_tx: broadcast::Sender<TableChange<K>>,
    ready_notify: Notify,
}

impl<K, V> ViewInner<K, V> {
    #[inline]
    fn is_caught_up(&self) -> bool {
        (self.freshness_state.load(Ordering::Acquire) & FLAG_CAUGHT_UP) != 0
    }

    #[inline]
    fn decode_stale(&self, raw: u64) -> bool {
        if (raw & FLAG_CAUGHT_UP) == 0 {
            return true;
        }
        let since = raw >> DEGRADED_SHIFT;
        if since == 0 {
            return false;
        }
        if self.stale_after_us == 0 {
            return true;
        }
        axon::trace::unix_micros().saturating_sub(since) >= self.stale_after_us
    }

    #[inline]
    fn is_stale(&self) -> bool {
        self.decode_stale(self.freshness_state.load(Ordering::Acquire))
    }

    #[inline]
    fn freshness(&self, cursor: Option<Cursor>) -> Freshness {
        let raw = self.freshness_state.load(Ordering::Acquire);
        Freshness {
            cursor,
            caught_up: (raw & FLAG_CAUGHT_UP) != 0,
            stale: self.decode_stale(raw),
            from_snapshot_file: (raw & FLAG_FROM_SNAPSHOT_FILE) != 0,
        }
    }

    fn publish_table(&self, table: Arc<Table<K, V>>) {
        let mut guard = self.current.lock();
        *guard = table;
        self.version.fetch_add(1, Ordering::Release);
    }

    fn mark_degraded(&self) {
        let now = axon::trace::unix_micros().clamp(1, MAX_DEGRADED_US);
        let mut cur = self.freshness_state.load(Ordering::Acquire);
        while (cur >> DEGRADED_SHIFT) == 0 {
            let next = (cur & (FLAG_CAUGHT_UP | FLAG_FROM_SNAPSHOT_FILE)) | (now << DEGRADED_SHIFT);
            match self.freshness_state.compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => return,
                Err(actual) => cur = actual,
            }
        }
    }

    fn mark_live_healthy(&self, set_caught_up: bool) {
        let mut cur = self.freshness_state.load(Ordering::Acquire);
        loop {
            let mut next = cur & FLAG_CAUGHT_UP;
            if set_caught_up {
                next |= FLAG_CAUGHT_UP;
            }
            if next == cur {
                return;
            }
            match self.freshness_state.compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => return,
                Err(actual) => cur = actual,
            }
        }
    }
}

struct TaskGuard {
    view_id: u64,
    task: JoinHandle<()>,
}

impl Drop for TaskGuard {
    fn drop(&mut self) {
        self.task.abort();
        let slot_idx = (self.view_id as usize) & (TLS_CACHE_SLOTS - 1);
        let _ = RCU_CACHE.try_with(|cell| {
            if let Ok(mut slots) = cell.try_borrow_mut()
                && slots[slot_idx].0 == self.view_id
            {
                slots[slot_idx] = (0, 0, None);
            }
        });
    }
}

/// Lock-free materialized view of a compacted stream.
///
/// Hot reads go through a versioned `Arc` snapshot cached per thread (RCU-style): steady-state reads
/// perform atomic loads with zero shared `RwLock` or `Arc` refcount contention.
/// Dropping the last clone stops the background follower task.
pub struct CompactedView<K, V> {
    inner: Arc<ViewInner<K, V>>,
    _guard: Arc<TaskGuard>,
}

impl<K, V> Clone for CompactedView<K, V> {
    fn clone(&self) -> Self {
        Self { inner: self.inner.clone(), _guard: self._guard.clone() }
    }
}

impl<K, V> fmt::Debug for CompactedView<K, V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let freshness = self.inner.freshness(self.inner.current.lock().cursor);
        f.debug_struct("CompactedView")
            .field("key", &self.inner.key)
            .field("version", &self.inner.version.load(Ordering::Relaxed))
            .field("freshness", &freshness)
            .finish()
    }
}

impl<K, V> CompactedView<K, V>
where
    K: Ord + Clone + Send + Sync + 'static,
    V: Clone + Send + Sync + 'static,
{
    /// Starts following compacted stream `key` on `node`, materializing its state into memory.
    /// If `cfg.snapshot_file` is configured and readable, cold-start entries are loaded immediately
    /// while `is_stale()` stays fail-closed until live catch-up completes.
    pub fn follow<C>(node: StreamNode, key: StreamKey, codec: C, cfg: CompactedViewConfig) -> Self
    where
        C: EntryCodec<K, V>,
    {
        let id = NEXT_VIEW_ID.fetch_add(1, Ordering::Relaxed);
        let watch_cap = cfg.watch_buffer.max(1);
        let (changes_tx, _) = broadcast::channel(watch_cap);
        let stale_after_us = cfg.stale_after.map_or(0, |d| d.as_micros().min(u64::MAX as u128) as u64);

        let mut initial_entries = BTreeMap::new();
        let mut from_file = false;
        if let Some(path) = cfg.snapshot_file.as_deref()
            && let Some(raw_records) = load_snapshot_file(path)
        {
            for rec in &raw_records {
                let _ = apply_record(&codec, &mut initial_entries, rec, false);
            }
            from_file = true;
        }

        let initial_flags = if from_file { FLAG_FROM_SNAPSHOT_FILE } else { 0 };
        let inner = Arc::new(ViewInner {
            id,
            key: key.clone(),
            version: AtomicU64::new(1),
            freshness_state: AtomicU64::new(initial_flags),
            stale_after_us,
            current: Mutex::new(Arc::new(Table { entries: initial_entries, cursor: None })),
            changes_tx,
            ready_notify: Notify::new(),
        });

        let weak = Arc::downgrade(&inner);
        let snapshot_file = cfg.snapshot_file;
        let task = tokio::spawn(run_view_follower(node, key, codec, weak, snapshot_file));
        let guard = Arc::new(TaskGuard { view_id: id, task });
        Self { inner, _guard: guard }
    }

    /// Returns the stream key followed by this view.
    pub fn key(&self) -> &StreamKey {
        &self.inner.key
    }

    /// Reads the current materialized table and its [`Freshness`] without acquiring any shared lock
    /// on the hot path.
    #[inline]
    pub fn read<R>(&self, f: impl FnOnce(&BTreeMap<K, V>, Freshness) -> R) -> R {
        let ver = self.inner.version.load(Ordering::Acquire);
        let slot_idx = (self.inner.id as usize) & (TLS_CACHE_SLOTS - 1);
        let mut f_opt = Some(f);
        let cached = RCU_CACHE.try_with(|cell| {
            // Fast path: immutable TLS borrow on cache hit (also permits re-entrant reads).
            if let Ok(slots) = cell.try_borrow() {
                let slot = &slots[slot_idx];
                if slot.0 == self.inner.id
                    && slot.1 == ver
                    && let Some(any_arc) = slot.2.as_ref()
                    && let Some(table) = any_arc.downcast_ref::<Table<K, V>>()
                {
                    let freshness = self.inner.freshness(table.cursor);
                    let cb = f_opt.take().expect("called once");
                    return Some(cb(&table.entries, freshness));
                }
            }
            // Slow path: refresh the TLS slot on version bump or slot collision.
            let Ok(mut slots) = cell.try_borrow_mut() else {
                return None;
            };
            let (actual_ver, arc): (u64, Arc<Table<K, V>>) = {
                let guard = self.inner.current.lock();
                (self.inner.version.load(Ordering::Acquire), guard.clone())
            };
            slots[slot_idx] = (self.inner.id, actual_ver, Some(arc));
            if let Some(any_arc) = slots[slot_idx].2.as_ref()
                && let Some(table) = any_arc.downcast_ref::<Table<K, V>>()
            {
                let freshness = self.inner.freshness(table.cursor);
                let cb = f_opt.take().expect("called once");
                return Some(cb(&table.entries, freshness));
            }
            None
        });
        if let Ok(Some(res)) = cached {
            return res;
        }
        // Fallback during thread destruction or nested borrow collision during refresh.
        let table = self.inner.current.lock().clone();
        let freshness = self.inner.freshness(table.cursor);
        let cb = f_opt.take().expect("fallback called once");
        cb(&table.entries, freshness)
    }

    /// Clones and returns the current value for `key`, if present.
    pub fn get_cloned<Q>(&self, key: &Q) -> Option<V>
    where
        K: Borrow<Q>,
        Q: Ord + ?Sized,
    {
        self.read(|entries, _| entries.get(key).cloned())
    }

    /// Returns the number of live entries in the materialized table.
    pub fn len(&self) -> usize {
        self.read(|entries, _| entries.len())
    }

    /// Returns `true` if the materialized table currently has no entries.
    pub fn is_empty(&self) -> bool {
        self.read(|entries, _| entries.is_empty())
    }

    /// Returns `true` once the view has caught up to live at least once.
    pub fn is_ready(&self) -> bool {
        self.inner.is_caught_up()
    }

    /// Subscribes to table change notifications. Lagged watchers collapse cleanly to
    /// [`TableChange::Full`].
    pub fn watch(&self) -> TableChanges<K> {
        TableChanges { rx: self.inner.changes_tx.subscribe() }
    }

    /// Returns `true` if the view has not caught up yet or has been degraded past `stale_after`.
    pub fn is_stale(&self) -> bool {
        self.inner.is_stale()
    }

    /// Returns the current [`Freshness`] metadata without locking on the hot path.
    pub fn freshness(&self) -> Freshness {
        self.read(|_, f| f)
    }

    /// Waits until the view has caught up to live at least once (`caught_up == true`).
    pub async fn wait_ready(&self) {
        loop {
            if self.inner.is_caught_up() {
                return;
            }
            let mut notified = std::pin::pin!(self.inner.ready_notify.notified());
            notified.as_mut().enable();
            if self.inner.is_caught_up() {
                return;
            }
            notified.await;
        }
    }
}

/// Watcher stream returned by [`CompactedView::watch`].
pub struct TableChanges<K> {
    rx: broadcast::Receiver<TableChange<K>>,
}

impl<K> fmt::Debug for TableChanges<K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TableChanges").field("queued", &self.rx.len()).finish()
    }
}

impl<K: Clone> TableChanges<K> {
    /// Returns the next [`TableChange`], collapsing any broadcast lag into [`TableChange::Full`],
    /// or `None` once the owning [`CompactedView`] has been dropped.
    pub async fn next(&mut self) -> Option<TableChange<K>> {
        match self.rx.recv().await {
            Ok(change) => Some(change),
            Err(broadcast::error::RecvError::Lagged(_)) => Some(TableChange::Full),
            Err(broadcast::error::RecvError::Closed) => None,
        }
    }
}

#[inline]
fn split_keyed_slices(record: &[u8]) -> Option<(&[u8], &[u8])> {
    let (&[hi, lo], rest) = record.split_first_chunk::<2>()?;
    let len = u16::from_be_bytes([hi, lo]) as usize;
    rest.split_at_checked(len)
}

#[inline]
fn apply_record<K, V, C>(codec: &C, map: &mut BTreeMap<K, V>, record: &[u8], want_key: bool) -> Option<K>
where
    K: Ord + Clone,
    C: EntryCodec<K, V>,
{
    let (raw_key, raw_val) = split_keyed_slices(record)?;
    let key = codec.decode_key(raw_key).ok()?;
    if raw_val.is_empty() {
        map.remove(&key);
        want_key.then_some(key)
    } else {
        let val = codec.decode_value(raw_val).ok()?;
        if want_key {
            let out = key.clone();
            map.insert(key, val);
            Some(out)
        } else {
            map.insert(key, val);
            None
        }
    }
}

#[inline]
fn apply_raw_record(raw_state: &mut BTreeMap<Bytes, Payload>, record: &Payload) {
    if let Some((rk, rv)) = split_keyed(record) {
        if rv.is_empty() {
            raw_state.remove(&rk);
        } else {
            raw_state.insert(rk, record.clone());
        }
    }
}

struct SnapshotWriter {
    path: PathBuf,
    tmp: PathBuf,
    buf: Vec<u8>,
    parent_ready: bool,
}

impl SnapshotWriter {
    fn new(path: PathBuf) -> Self {
        let tmp = path.with_extension("tmp");
        Self { path, tmp, buf: Vec::new(), parent_ready: false }
    }

    fn save<'a>(&mut self, records: impl ExactSizeIterator<Item = &'a Payload> + Clone) -> std::io::Result<()> {
        if !self.parent_ready {
            if let Some(parent) = self.path.parent()
                && !parent.as_os_str().is_empty()
            {
                std::fs::create_dir_all(parent)?;
            }
            self.parent_ready = true;
        }
        let count = records.len();
        let total: usize = 12 + records.clone().map(|r| 4 + r.len()).sum::<usize>();
        self.buf.clear();
        self.buf.reserve(total.saturating_sub(self.buf.capacity()));
        self.buf.extend_from_slice(SNAPSHOT_MAGIC);
        self.buf.extend_from_slice(&(count as u32).to_be_bytes());
        for rec in records {
            self.buf.extend_from_slice(&(rec.len() as u32).to_be_bytes());
            self.buf.extend_from_slice(rec);
        }
        std::fs::write(&self.tmp, &self.buf)?;
        std::fs::rename(&self.tmp, &self.path)
    }
}

async fn run_view_follower<K, V, C>(
    node: StreamNode,
    key: StreamKey,
    codec: C,
    weak: Weak<ViewInner<K, V>>,
    snapshot_file: Option<PathBuf>,
) where
    K: Ord + Clone + Send + Sync + 'static,
    V: Clone + Send + Sync + 'static,
    C: EntryCodec<K, V>,
{
    let opts = SubscribeOptions {
        start: StartPosition::SnapshotThenLive,
        slow_consumer: SlowConsumerPolicy::Reset,
        ..SubscribeOptions::default()
    };
    let mut policy = FollowPolicy::from(FollowMode::FollowForever { on_reset: OnReset::SnapshotThenLive });
    policy.report_interruptions = true;
    let mut attempts = 0u32;
    let mut follower = loop {
        if weak.strong_count() == 0 {
            return;
        }
        match node.follow_with(&key, opts, policy.clone()) {
            Ok(f) => break f,
            Err(_) => {
                attempts = attempts.saturating_add(1);
                tokio::time::sleep(policy.retry_backoff.delay(attempts)).await;
            }
        }
    };

    let mut working = BTreeMap::<K, V>::new();
    let mut raw_state = snapshot_file.as_ref().map(|_| BTreeMap::<Bytes, Payload>::new());
    let mut snap_writer = snapshot_file.map(SnapshotWriter::new);
    let mut snapshot_dirty = false;
    let mut awaiting_snapshot = true;
    let mut pending_event: Option<StreamEvent> = None;
    let mut batch_changes: Vec<Vec<K>> = Vec::new();

    loop {
        let event = match pending_event.take() {
            Some(ev) => ev,
            None => match follower.next().await {
                Some(ev) => ev,
                None => break,
            },
        };
        let Some(inner) = weak.upgrade() else { return };
        match event {
            StreamEvent::Snapshot(snapshot) => {
                working.clear();
                if let Some(raw) = raw_state.as_mut() {
                    raw.clear();
                }
                for rec in snapshot.records() {
                    if let Some(raw) = raw_state.as_mut() {
                        apply_raw_record(raw, rec);
                    }
                    let _ = apply_record(&codec, &mut working, rec, false);
                }
                let cursor = Some(snapshot.through());
                awaiting_snapshot = false;
                if let (Some(writer), Some(raw)) = (snap_writer.as_mut(), raw_state.as_ref()) {
                    let _ = writer.save(raw.values());
                    snapshot_dirty = false;
                }
                inner.mark_live_healthy(false);
                inner.publish_table(Arc::new(Table { entries: working.clone(), cursor }));
                let _ = inner.changes_tx.send(TableChange::Full);
            }
            StreamEvent::Batch(first_batch) => {
                if awaiting_snapshot {
                    continue;
                }
                let has_watchers = inner.changes_tx.receiver_count() > 0;
                batch_changes.clear();

                let mut apply_one = |batch: crate::recovery::SequencedBatch| {
                    let mut changed_keys = if has_watchers { Vec::with_capacity(batch.len()) } else { Vec::new() };
                    for rec in batch.records() {
                        if let Some(raw) = raw_state.as_mut() {
                            apply_raw_record(raw, rec);
                        }
                        if let Some(k) = apply_record(&codec, &mut working, rec, has_watchers) {
                            changed_keys.push(k);
                        }
                    }
                    if !changed_keys.is_empty() {
                        batch_changes.push(changed_keys);
                    }
                    batch.cursor()
                };

                let mut last_cursor = apply_one(first_batch);
                let mut drained = 1usize;
                let mut queue_drained = false;
                while drained < MAX_COALESCE_BATCHES {
                    match follower.try_next() {
                        Some(StreamEvent::Batch(next_batch)) => {
                            last_cursor = apply_one(next_batch);
                            drained += 1;
                        }
                        Some(other) => {
                            pending_event = Some(other);
                            queue_drained = true;
                            break;
                        }
                        None => {
                            queue_drained = true;
                            break;
                        }
                    }
                }
                if snap_writer.is_some() {
                    snapshot_dirty = true;
                }
                // Persist snapshot before publishing once the current queued burst has drained,
                // guaranteeing linearizability with `view.read` while avoiding per-batch disk churn.
                if snapshot_dirty
                    && queue_drained
                    && let (Some(writer), Some(raw)) = (snap_writer.as_mut(), raw_state.as_ref())
                {
                    let _ = writer.save(raw.values());
                    snapshot_dirty = false;
                }
                inner.mark_live_healthy(false);
                inner.publish_table(Arc::new(Table { entries: working.clone(), cursor: Some(last_cursor) }));
                for keys in batch_changes.drain(..) {
                    let _ = inner.changes_tx.send(TableChange::Keys(keys));
                }
            }
            StreamEvent::CaughtUp { through } => {
                let cursor = Some(through);
                awaiting_snapshot = false;
                if snapshot_dirty && let (Some(writer), Some(raw)) = (snap_writer.as_mut(), raw_state.as_ref()) {
                    let _ = writer.save(raw.values());
                    snapshot_dirty = false;
                }
                inner.mark_live_healthy(true);
                inner.publish_table(Arc::new(Table { entries: working.clone(), cursor }));
                inner.ready_notify.notify_waiters();
            }
            StreamEvent::OriginLost | StreamEvent::UpstreamInterrupted(_) => {
                if snapshot_dirty && let (Some(writer), Some(raw)) = (snap_writer.as_mut(), raw_state.as_ref()) {
                    let _ = writer.save(raw.values());
                    snapshot_dirty = false;
                }
                inner.mark_degraded();
            }
            StreamEvent::ResetRequired(_) => {
                awaiting_snapshot = true;
                inner.mark_degraded();
            }
            StreamEvent::End(_) => {
                if snapshot_dirty && let (Some(writer), Some(raw)) = (snap_writer.as_mut(), raw_state.as_ref()) {
                    let _ = writer.save(raw.values());
                }
                inner.mark_degraded();
                break;
            }
            StreamEvent::Ready { .. } | StreamEvent::Replacement { .. } => {}
        }
    }
}

fn load_snapshot_file(path: &Path) -> Option<Vec<Payload>> {
    let data = std::fs::read(path).ok()?;
    let (magic, mut rest) = data.split_first_chunk::<8>()?;
    if magic != SNAPSHOT_MAGIC {
        return None;
    }
    let (count_raw, tail) = rest.split_first_chunk::<4>()?;
    rest = tail;
    let count = u32::from_be_bytes(*count_raw) as usize;
    let mut records = Vec::with_capacity(count.min(rest.len() / 4));
    for _ in 0..count {
        let (len_raw, after_len) = rest.split_first_chunk::<4>()?;
        let len = u32::from_be_bytes(*len_raw) as usize;
        let (rec, after_rec) = after_len.split_at_checked(len)?;
        records.push(Bytes::copy_from_slice(rec));
        rest = after_rec;
    }
    rest.is_empty().then_some(records)
}

/// Diffing publisher for a compacted stream backed by atomic `open_stream_seeded` /
/// `restart_stream_seeded` seeding and chunked incremental updates/tombstones.
pub struct CompactedPublisher<K, V, C> {
    node: StreamNode,
    key: StreamKey,
    codec: C,
    policy: DeliveryPolicy,
    max_batch_records: usize,
    max_batch_bytes: usize,
    generation: u64,
    opened: bool,
    last: BTreeMap<K, V>,
}

impl<K, V, C> fmt::Debug for CompactedPublisher<K, V, C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CompactedPublisher")
            .field("key", &self.key)
            .field("generation", &self.generation)
            .field("opened", &self.opened)
            .field("entries", &self.last.len())
            .field("max_batch_records", &self.max_batch_records)
            .field("max_batch_bytes", &self.max_batch_bytes)
            .finish()
    }
}

impl<K, V, C> CompactedPublisher<K, V, C>
where
    K: Ord + Clone,
    V: PartialEq + Clone,
    C: EntryCodec<K, V>,
{
    /// Creates a publisher for compacted stream `key` with `compact_limits`.
    pub fn new(node: StreamNode, key: StreamKey, codec: C, compact_limits: CompactLimits) -> Self {
        let defaults = HubLimits::default();
        Self {
            node,
            key,
            codec,
            policy: DeliveryPolicy::Compacted(compact_limits),
            max_batch_records: defaults.max_batch_records,
            max_batch_bytes: defaults.max_batch_bytes,
            generation: 0,
            opened: false,
            last: BTreeMap::new(),
        }
    }

    /// Overrides the per-batch record count and payload byte limits used when chunking diffs.
    pub fn with_batch_limits(mut self, max_batch_records: usize, max_batch_bytes: usize) -> Self {
        self.max_batch_records = max_batch_records.max(1);
        self.max_batch_bytes = max_batch_bytes.max(1);
        self
    }

    pub fn key(&self) -> &StreamKey {
        &self.key
    }

    pub fn generation(&self) -> u64 {
        self.generation
    }

    /// Returns `true` if the underlying stream has been opened by this publisher.
    pub fn is_opened(&self) -> bool {
        self.opened
    }

    /// Returns the current cursor of the underlying stream on this node, if open.
    pub fn cursor(&self) -> Option<Cursor> {
        self.node.cursor(&self.key)
    }

    pub fn last(&self) -> &BTreeMap<K, V> {
        &self.last
    }

    fn next_generation(&mut self) -> u64 {
        let floor = self.node.cursor(&self.key).map_or(0, |c| c.generation);
        let unix_ms = axon::trace::unix_micros() / 1000;
        let next = self.generation.max(floor).saturating_add(1).max(unix_ms).max(1);
        self.generation = next;
        next
    }

    fn encode_entry(&self, k: &K, v: &V) -> Result<Payload, StreamError> {
        let kb = self.codec.encode_key(k).map_err(|_| StreamError::InvalidOptions)?;
        let vb = self.codec.encode_value(v).map_err(|_| StreamError::InvalidOptions)?;
        if vb.is_empty() || kb.len() > u16::MAX as usize {
            return Err(StreamError::InvalidOptions);
        }
        Ok(keyed(&kb, &vb))
    }

    fn encode_tombstone(&self, k: &K) -> Result<Payload, StreamError> {
        let kb = self.codec.encode_key(k).map_err(|_| StreamError::InvalidOptions)?;
        if kb.len() > u16::MAX as usize {
            return Err(StreamError::InvalidOptions);
        }
        Ok(keyed(&kb, &[]))
    }

    fn encode_full(&self, map: &BTreeMap<K, V>) -> Result<Vec<Payload>, StreamError> {
        let mut out = Vec::with_capacity(map.len());
        for (k, v) in map {
            out.push(self.encode_entry(k, v)?);
        }
        Ok(out)
    }

    /// Computes minimal encoded diffs between `self.last` and `desired` in a single O(N + M)
    /// sorted merge walk, emitting tombstones before upserts so key swaps at `max_keys` never
    /// transiently exceed table capacity, and validating each record against `max_batch_bytes`.
    fn compute_diff(&self, desired: &BTreeMap<K, V>) -> Result<Vec<Payload>, StreamError> {
        let mut tombstones = Vec::new();
        let mut upserts = Vec::new();
        let mut old_it = self.last.iter().peekable();
        let mut new_it = desired.iter().peekable();
        loop {
            match (old_it.peek(), new_it.peek()) {
                (Some(&(ok, ov)), Some(&(nk, nv))) => match ok.cmp(nk) {
                    CmpOrdering::Less => {
                        let rec = self.encode_tombstone(ok)?;
                        if rec.len() > self.max_batch_bytes {
                            return Err(StreamError::LimitExceeded);
                        }
                        tombstones.push(rec);
                        old_it.next();
                    }
                    CmpOrdering::Greater => {
                        let rec = self.encode_entry(nk, nv)?;
                        if rec.len() > self.max_batch_bytes {
                            return Err(StreamError::LimitExceeded);
                        }
                        upserts.push(rec);
                        new_it.next();
                    }
                    CmpOrdering::Equal => {
                        if ov != nv {
                            let rec = self.encode_entry(nk, nv)?;
                            if rec.len() > self.max_batch_bytes {
                                return Err(StreamError::LimitExceeded);
                            }
                            upserts.push(rec);
                        }
                        old_it.next();
                        new_it.next();
                    }
                },
                (Some(&(ok, _)), None) => {
                    let rec = self.encode_tombstone(ok)?;
                    if rec.len() > self.max_batch_bytes {
                        return Err(StreamError::LimitExceeded);
                    }
                    tombstones.push(rec);
                    old_it.next();
                }
                (None, Some(&(nk, nv))) => {
                    let rec = self.encode_entry(nk, nv)?;
                    if rec.len() > self.max_batch_bytes {
                        return Err(StreamError::LimitExceeded);
                    }
                    upserts.push(rec);
                    new_it.next();
                }
                (None, None) => break,
            }
        }
        tombstones.append(&mut upserts);
        Ok(tombstones)
    }

    /// Synchronizes the stream to `desired`.
    ///
    /// On the first call, opens the stream atomically with [`StreamNode::open_stream_seeded`].
    /// On subsequent calls, computes minimal key diffs (inserts, updates, and tombstones for
    /// removed/expired keys), chunks them under `max_batch_records` / `max_batch_bytes`, and
    /// publishes incrementally. If publishing is refused due to stream closure or generation
    /// mismatch, transparently re-seeds atomically in a strictly higher monotonic generation.
    pub async fn sync(&mut self, desired: BTreeMap<K, V>) -> Result<Option<Cursor>, StreamError> {
        if !self.opened {
            let cursor = self.replace_all(desired).await?;
            return Ok(Some(cursor));
        }
        let diff = self.compute_diff(&desired)?;
        if diff.is_empty() {
            return Ok(None);
        }
        let mut cursor = None;
        let mut chunk = Vec::with_capacity(self.max_batch_records.min(diff.len()));
        let mut chunk_bytes = 0usize;
        for rec in diff {
            if !chunk.is_empty()
                && (chunk.len() >= self.max_batch_records || chunk_bytes + rec.len() > self.max_batch_bytes)
            {
                let batch = std::mem::replace(&mut chunk, Vec::with_capacity(self.max_batch_records));
                chunk_bytes = 0;
                match self.node.publish(&self.key, batch) {
                    Ok(c) => cursor = Some(c),
                    Err(err)
                        if matches!(
                            err.error,
                            StreamError::UnknownStream | StreamError::Recovery(RecoveryError::GenerationMismatch)
                        ) =>
                    {
                        let c = self.replace_all(desired).await?;
                        return Ok(Some(c));
                    }
                    Err(err) => return Err(err.error),
                }
            }
            chunk_bytes += rec.len();
            chunk.push(rec);
        }
        if !chunk.is_empty() {
            match self.node.publish(&self.key, chunk) {
                Ok(c) => cursor = Some(c),
                Err(err)
                    if matches!(
                        err.error,
                        StreamError::UnknownStream | StreamError::Recovery(RecoveryError::GenerationMismatch)
                    ) =>
                {
                    let c = self.replace_all(desired).await?;
                    return Ok(Some(c));
                }
                Err(err) => return Err(err.error),
            }
        }
        self.last = desired;
        Ok(cursor)
    }

    /// Atomically opens or restarts the stream in a fresh monotonic generation seeded with `desired`.
    pub async fn replace_all(&mut self, desired: BTreeMap<K, V>) -> Result<Cursor, StreamError> {
        let seed = self.encode_full(&desired)?;
        let generation = self.next_generation();
        if self.opened {
            match self.node.restart_stream_seeded(&self.key, generation, seed) {
                Ok(()) => {}
                Err(StreamError::UnknownStream) => {
                    let retry_seed = self.encode_full(&desired)?;
                    self.node.open_stream_seeded(&self.key, generation, self.policy, retry_seed).await?;
                }
                Err(err) => return Err(err),
            }
        } else {
            match self.node.open_stream_seeded(&self.key, generation, self.policy, seed).await {
                Ok(()) => {}
                Err(StreamError::AlreadyExists) => {
                    let higher = self.next_generation();
                    let retry_seed = self.encode_full(&desired)?;
                    self.node.restart_stream_seeded(&self.key, higher, retry_seed)?;
                }
                Err(err) => return Err(err),
            }
        }
        self.opened = true;
        self.last = desired;
        Ok(self.node.cursor(&self.key).unwrap_or(Cursor { generation: self.generation, sequence: 0 }))
    }

    /// Closes the underlying compacted stream.
    pub fn close(&mut self) -> Result<(), StreamError> {
        self.opened = false;
        self.node.close_stream(&self.key)
    }
}
