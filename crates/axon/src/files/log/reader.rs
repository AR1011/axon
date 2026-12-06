//! Concurrent durable reader ([`LogReader`]) and async durability watcher ([`DurableWatch`]) for [`super::Log`].

use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use parking_lot::RwLock;

use super::super::{FileFuture, Files};
use super::format::{CHECKPOINT, PlanBuf, RECORD, execute_read_plan, execute_read_plan_sync};
use super::{Address, Copied, Entry, Loc, Lsn, Slot};

/// One page of durable entries returned by [`LogReader::read_page`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogPage {
    /// Durable entries in address order, clamped to `min(max_lsn, durable)`.
    pub entries: Vec<Entry>,
    /// The durable LSN snapshot at which this page was planned.
    pub durable: Lsn,
    /// The next address to resume from if more durable entries remain within `max_lsn`, or `None` if exhausted.
    pub next: Option<Address>,
}

impl LogPage {
    /// Whether this page contains no entries.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Whether more durable entries remain within the requested `max_lsn` cursor.
    pub fn has_more(&self) -> bool {
        self.next.is_some()
    }
}

/// Lightweight async watcher for [`super::Log::durable`] progress.
#[cfg(feature = "system")]
#[derive(Clone, Debug)]
pub struct DurableWatch {
    rx: tokio::sync::watch::Receiver<Lsn>,
}

#[cfg(feature = "system")]
impl DurableWatch {
    pub(super) fn new(rx: tokio::sync::watch::Receiver<Lsn>) -> Self {
        Self { rx }
    }

    /// The latest durable LSN observed.
    pub fn current(&self) -> Lsn {
        *self.rx.borrow()
    }

    /// Resolves once [`super::Log::durable`] reaches at least `target`, or immediately if already `>= target`
    /// (or when the log closes, returning the final durable LSN).
    pub async fn wait(&mut self, target: Lsn) -> Lsn {
        let mut cur = *self.rx.borrow_and_update();
        while cur < target {
            if self.rx.changed().await.is_err() {
                return *self.rx.borrow();
            }
            cur = *self.rx.borrow_and_update();
        }
        cur
    }
}

/// Indexed durable record or checkpoint entry, retaining its original creation LSN across copy-forward compaction.
#[derive(Clone, Copy, Debug)]
pub(super) struct DurableLoc {
    pub(super) orig_lsn: u64,
    pub(super) loc: Loc,
}

#[derive(Clone, Debug, Default)]
pub(super) struct DurableKey {
    pub(super) checkpoint: Option<(Address, DurableLoc)>,
    pub(super) trim: Option<Address>,
    pub(super) records: VecDeque<(Address, DurableLoc)>,
}

impl DurableKey {
    fn low(&self) -> Option<Address> {
        match (self.trim, self.checkpoint) {
            (Some(t), Some((c, _))) => Some(t.max(c)),
            (t, c) => t.or_else(|| c.map(|(at, _)| at)),
        }
    }

    fn cut_below(&mut self, at: Address) {
        while let Some(&(rec_at, _)) = self.records.front()
            && rec_at <= at
        {
            self.records.pop_front();
        }
        if let (Some(trim), Some((cp, _))) = (self.trim, self.checkpoint)
            && cp >= trim
        {
            self.trim = None;
        }
    }

    fn apply_record(&mut self, at: Address, loc: Loc) {
        if self.low().is_some_and(|low| at <= low) {
            return;
        }
        let dloc = DurableLoc { orig_lsn: loc.lsn, loc };
        if self.records.back().is_none_or(|(last, _)| at > *last) {
            self.records.push_back((at, dloc));
        } else {
            match self.records.binary_search_by(|(a, _)| a.cmp(&at)) {
                Ok(i) => self.records[i].1 = dloc,
                Err(i) => self.records.insert(i, (at, dloc)),
            }
        }
    }

    fn apply_checkpoint(&mut self, at: Address, loc: Loc) {
        if self.checkpoint.is_none_or(|(c, _)| at >= c) {
            self.checkpoint = Some((at, DurableLoc { orig_lsn: loc.lsn, loc }));
            self.cut_below(at);
        }
    }

    fn apply_trim(&mut self, at: Address) {
        if self.low().is_none_or(|low| at > low) {
            self.trim = Some(at);
            self.cut_below(at);
        }
    }

    fn apply_remove(&mut self, at: Address) {
        if self.low().is_none_or(|low| at >= low) {
            self.checkpoint = None;
            self.trim = Some(at);
            self.cut_below(at);
        }
    }

    fn apply_truncate(&mut self, after: Address) {
        while let Some(&(rec_at, _)) = self.records.back()
            && rec_at > after
        {
            self.records.pop_back();
        }
    }
}

/// Queued durable-index mutation recorded when a frame is pushed and applied once `durable` reaches `lsn`.
#[derive(Clone, Debug)]
pub(super) enum DurableOp {
    Record { lsn: u64, key: Bytes, at: Address, loc: Loc },
    Checkpoint { lsn: u64, key: Bytes, at: Address, loc: Loc },
    Trim { lsn: u64, key: Bytes, at: Address },
    Remove { lsn: u64, key: Bytes, at: Address },
    Truncate { lsn: u64, key: Bytes, after: Address },
    MetaSet { lsn: u64, slot: Bytes, value: Bytes },
    MetaDelete { lsn: u64, slot: Bytes },
}

impl DurableOp {
    pub(super) fn lsn(&self) -> u64 {
        match self {
            Self::Record { lsn, .. }
            | Self::Checkpoint { lsn, .. }
            | Self::Trim { lsn, .. }
            | Self::Remove { lsn, .. }
            | Self::Truncate { lsn, .. }
            | Self::MetaSet { lsn, .. }
            | Self::MetaDelete { lsn, .. } => *lsn,
        }
    }
}

/// Durable-only snapshot index shared with concurrent [`LogReader`]s.
/// Updated atomically inside `Log::written` before `durable_watch` notifies waiters.
#[derive(Default)]
pub(super) struct DurableIndex {
    pub(super) durable: Lsn,
    /// Sorted `(first_lsn, last_lsn)` entries for segments currently on disk.
    pub(super) segments: Vec<(u64, u64)>,
    pub(super) keys: HashMap<Bytes, DurableKey>,
    pub(super) meta: HashMap<Bytes, Bytes>,
}

impl DurableIndex {
    pub(super) fn upsert_segment(&mut self, first: u64, last: u64) {
        if let Some((prev_first, prev_last)) = self.segments.last_mut() {
            if *prev_first == first {
                *prev_last = (*prev_last).max(last);
                return;
            }
            if *prev_first < first {
                self.segments.push((first, last));
                return;
            }
        }
        match self.segments.binary_search_by_key(&first, |&(f, _)| f) {
            Ok(i) => self.segments[i].1 = self.segments[i].1.max(last),
            Err(i) => self.segments.insert(i, (first, last)),
        }
    }

    pub(super) fn remove_segment(&mut self, first: u64) {
        if let Some(&(front_first, _)) = self.segments.first()
            && front_first == first
        {
            self.segments.remove(0);
            return;
        }
        if let Ok(i) = self.segments.binary_search_by_key(&first, |&(f, _)| f) {
            self.segments.remove(i);
        }
    }

    pub(super) fn apply_op(&mut self, op: DurableOp) {
        match op {
            DurableOp::Record { key, at, loc, .. } => {
                self.keys.entry(key).or_default().apply_record(at, loc);
            }
            DurableOp::Checkpoint { key, at, loc, .. } => {
                self.keys.entry(key).or_default().apply_checkpoint(at, loc);
            }
            DurableOp::Trim { key, at, .. } => {
                if let Some(k) = self.keys.get_mut(&key) {
                    k.apply_trim(at);
                }
            }
            DurableOp::Remove { key, at, .. } => {
                if let Some(k) = self.keys.get_mut(&key) {
                    k.apply_remove(at);
                    if k.records.is_empty() && k.checkpoint.is_none() {
                        self.keys.remove(&key);
                    }
                }
            }
            DurableOp::Truncate { key, after, .. } => {
                if let Some(k) = self.keys.get_mut(&key) {
                    k.apply_truncate(after);
                }
            }
            DurableOp::MetaSet { slot, value, .. } => {
                self.meta.insert(slot, value);
            }
            DurableOp::MetaDelete { slot, .. } => {
                self.meta.remove(&slot);
            }
        }
    }

    pub(super) fn apply_copy(&mut self, copy: &Copied) {
        let Some(k) = self.keys.get_mut(&copy.key) else { return };
        match copy.slot {
            Slot::Record(at) => {
                if let Ok(i) = k.records.binary_search_by(|(a, _)| a.cmp(&at))
                    && k.records[i].1.loc == copy.from
                {
                    k.records[i].1.loc = copy.to;
                }
            }
            Slot::Checkpoint => {
                if let Some((_, dloc)) = &mut k.checkpoint
                    && dloc.loc == copy.from
                {
                    dloc.loc = copy.to;
                }
            }
            Slot::Trim | Slot::Fence | Slot::Meta => {}
        }
    }

    fn segment_of(&self, loc: &Loc, cached: &mut Option<(u64, u64)>) -> u64 {
        if let Some((first, last)) = *cached
            && loc.lsn >= first
            && loc.lsn <= last
        {
            return first;
        }
        let i = self.segments.partition_point(|&(first, _)| first <= loc.lsn);
        if let Some(&(first, last)) = i.checked_sub(1).and_then(|idx| self.segments.get(idx)) {
            *cached = Some((first, last));
            first
        } else {
            0
        }
    }
}

pub(super) struct ReaderShared {
    pub(super) files: Arc<dyn Files>,
    pub(super) log_name: Arc<str>,
    pub(super) durable: AtomicU64,
    pub(super) index: RwLock<DurableIndex>,
    #[cfg(feature = "system")]
    pub(super) durable_rx: tokio::sync::watch::Receiver<Lsn>,
}

/// Cloneable concurrent reader for a [`super::Log`], created by [`super::Log::reader`].
///
/// Every read is strictly clamped to `min(max_lsn, durable())` against an atomically published durable index,
/// reusing the underlying [`Files`] handle (and `OsFiles`'s FD cache) without holding any writer lock during I/O.
#[derive(Clone)]
pub struct LogReader {
    shared: Arc<ReaderShared>,
}

impl fmt::Debug for LogReader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LogReader").field("name", &self.shared.log_name).field("durable", &self.durable()).finish()
    }
}

impl LogReader {
    pub(super) fn new(shared: Arc<ReaderShared>) -> Self {
        Self { shared }
    }

    /// The latest durable LSN visible through this reader.
    pub fn durable(&self) -> Lsn {
        Lsn(self.shared.durable.load(Ordering::Acquire))
    }

    /// Creates a [`DurableWatch`] observing this log's durability progress.
    #[cfg(feature = "system")]
    pub fn durable_watch(&self) -> DurableWatch {
        DurableWatch::new(self.shared.durable_rx.clone())
    }

    /// Waits until [`durable`](Self::durable) reaches at least `target` (or the log closes).
    #[cfg(feature = "system")]
    pub async fn wait_durable(&self, target: Lsn) -> Lsn {
        let cur = self.durable();
        if cur >= target {
            return cur;
        }
        let mut watch = self.durable_watch();
        watch.wait(target).await
    }

    /// Reads the durable value of a metadata slot written via [`super::Log::put_meta`].
    pub fn meta(&self, slot: &[u8]) -> Option<Bytes> {
        self.shared.index.read().meta.get(slot).cloned()
    }

    /// Reads one page of durable entries for `key` from `from` onward, strictly clamped to `min(max_lsn, durable())`,
    /// up to `max_bytes` (returning at least one entry if any exists in range).
    pub fn read_page(&self, key: &[u8], from: Address, max_lsn: Lsn, max_bytes: usize) -> FileFuture<LogPage> {
        let (plan, key_bytes, durable, next) = {
            let idx = self.shared.index.read();
            let durable = idx.durable;
            let limit = max_lsn.0.min(durable.0);
            let Some((key_bytes, k)) = idx.keys.get_key_value(key) else {
                return Box::pin(std::future::ready(Ok(LogPage { entries: Vec::new(), durable, next: None })));
            };
            let mut plan = PlanBuf::new();
            let mut used = 0usize;
            let mut cached_seg = None;
            let mut next = None;
            if let Some((cp_at, dloc)) = k.checkpoint
                && from <= cp_at
                && dloc.orig_lsn <= limit
            {
                plan.push((idx.segment_of(&dloc.loc, &mut cached_seg), dloc.loc, CHECKPOINT, cp_at));
                used += dloc.loc.len as usize;
            }
            let start = k.records.partition_point(|(at, _)| *at < from);
            for (at, dloc) in k.records.range(start..) {
                if dloc.orig_lsn > limit {
                    continue;
                }
                if !plan.is_empty() && used + dloc.loc.len as usize > max_bytes {
                    next = Some(*at);
                    break;
                }
                plan.push((idx.segment_of(&dloc.loc, &mut cached_seg), dloc.loc, RECORD, *at));
                used += dloc.loc.len as usize;
            }
            (plan, key_bytes.clone(), durable, next)
        };
        if plan.is_empty() {
            return Box::pin(std::future::ready(Ok(LogPage { entries: Vec::new(), durable, next: None })));
        }
        if let Some(res) =
            execute_read_plan_sync(&*self.shared.files, &self.shared.log_name, &key_bytes, plan.as_slice())
        {
            return Box::pin(std::future::ready(res.map(|entries| LogPage { entries, durable, next })));
        }
        let shared = self.shared.clone();
        let plan = plan.into_vec();
        Box::pin(async move {
            let entries = execute_read_plan(&*shared.files, &shared.log_name, &key_bytes, &plan).await?;
            Ok(LogPage { entries, durable, next })
        })
    }

    /// Reads durable entries of `key` in `[from, through]` (inclusive), up to `max_bytes` (at least one entry).
    pub fn read_range(&self, key: &[u8], from: Address, through: Address, max_bytes: usize) -> FileFuture<Vec<Entry>> {
        if through < from {
            return Box::pin(std::future::ready(Ok(Vec::new())));
        }
        let (plan, key_bytes) = {
            let idx = self.shared.index.read();
            let Some((key_bytes, k)) = idx.keys.get_key_value(key) else {
                return Box::pin(std::future::ready(Ok(Vec::new())));
            };
            let mut plan = PlanBuf::new();
            let mut used = 0usize;
            let mut cached_seg = None;
            if let Some((cp_at, dloc)) = k.checkpoint
                && from <= cp_at
                && cp_at <= through
            {
                plan.push((idx.segment_of(&dloc.loc, &mut cached_seg), dloc.loc, CHECKPOINT, cp_at));
                used += dloc.loc.len as usize;
            }
            let start = k.records.partition_point(|(at, _)| *at < from);
            for (at, dloc) in k.records.range(start..) {
                if *at > through {
                    break;
                }
                if !plan.is_empty() && used + dloc.loc.len as usize > max_bytes {
                    break;
                }
                plan.push((idx.segment_of(&dloc.loc, &mut cached_seg), dloc.loc, RECORD, *at));
                used += dloc.loc.len as usize;
            }
            (plan, key_bytes.clone())
        };
        if plan.is_empty() {
            return Box::pin(std::future::ready(Ok(Vec::new())));
        }
        if let Some(res) =
            execute_read_plan_sync(&*self.shared.files, &self.shared.log_name, &key_bytes, plan.as_slice())
        {
            return Box::pin(std::future::ready(res));
        }
        let shared = self.shared.clone();
        let plan = plan.into_vec();
        Box::pin(async move { execute_read_plan(&*shared.files, &shared.log_name, &key_bytes, &plan).await })
    }

    /// Reads durable entries of `key` from `from` onward, up to `max_bytes` (at least one entry).
    pub fn read(&self, key: &[u8], from: Address, max_bytes: usize) -> FileFuture<Vec<Entry>> {
        let page = self.read_page(key, from, Lsn(u64::MAX), max_bytes);
        Box::pin(async move { Ok(page.await?.entries) })
    }
}
