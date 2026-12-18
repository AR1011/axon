use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use crate::clock::{Clock, DeadlineWake, nanos};
use crate::context::Watch;
use crate::dead::DeadLetters;
use crate::events::EventLog;
use crate::histogram::{Timings, sampled};
use crate::lifecycle::{ExitSignal, Lifecycle, LifecycleHandle, wake_all};
use crate::sync::{AtomicBool, AtomicU8, AtomicU32, AtomicU64, AtomicUsize, Mutex};
use crate::trace::{TraceContext, Tracer};
use crate::types::*;

pub type Weight<M> = Arc<dyn Fn(&M) -> usize + Send + Sync>;

pub struct MailboxConfig<M> {
    pub limits: MailboxLimits,
    /// Declared retained bytes per message; defaults to `size_of::<M>()`.
    pub weight: Option<Weight<M>>,
    /// Queue slots reserved in one step when a message is admitted into a queue with none; an actor never sent
    /// anything holds none. A burst no longer than this never regrows the queue. Raise it for actors whose first burst
    /// is long.
    pub first_block: usize,
    /// `0` disables timing histograms and message age tracking.
    pub timing_sample_every: u32,
    /// Where the actor's spans go. Without one, trace context is still carried on.
    pub tracer: Option<Arc<Tracer>>,
    /// Where a supervised family records what a generation drops before it is replaced, and the family's name.
    pub dead: Option<(Arc<DeadLetters>, Option<Arc<str>>)>,
    /// Where a supervised family records its restarts, at most one event a minute.
    pub events: Option<Arc<EventLog>>,
    pub fence: Option<Fence>,
    /// Drains the actor once it has handled no message for this long, with as long again as the drain's deadline;
    /// timers and job results do not count.
    pub idle: Option<Duration>,
}

/// A deadline past which an actor handles nothing, held open by its owner: a lease whose actor must not act once it
/// lapses, however late a paused process wakes. It is read on the actor clock, which runs on through a pause, before
/// every message, timer and completion; once lapsed, the actor stops with [`StopReason::Fenced`].
#[derive(Clone, Debug)]
pub struct Fence(Arc<(Clock, std::sync::atomic::AtomicU64)>);

impl Fence {
    pub fn new(clock: &Clock, lapses_in: Duration) -> Self {
        let fence = Self(Arc::new((clock.clone(), Default::default())));
        fence.hold_for(lapses_in);
        fence
    }

    /// Moves the deadline later or earlier; `hold_for(Duration::ZERO)` lapses it.
    pub fn hold_for(&self, d: Duration) {
        self.0.1.store(nanos(self.0.0.now().saturating_add(d)), Ordering::Relaxed);
    }

    pub fn is_open(&self) -> bool {
        nanos(self.0.0.now()) < self.0.1.load(Ordering::Relaxed)
    }

    /// Time remaining until this fence closes, or `Duration::ZERO` if already closed.
    pub fn remaining(&self) -> Duration {
        Duration::from_nanos(self.0.1.load(Ordering::Relaxed).saturating_sub(nanos(self.0.0.now())))
    }
}

/// Whoever asks, an actor past its fence stops because of it: its owner knows why it ends.
pub(crate) fn past_fence(fence: Option<&Fence>, reason: StopReason) -> StopReason {
    if reason == StopReason::Stopped && fence.is_some_and(|f| !f.is_open()) { StopReason::Fenced } else { reason }
}

impl<M> Clone for MailboxConfig<M> {
    fn clone(&self) -> Self {
        Self {
            limits: self.limits,
            weight: self.weight.clone(),
            first_block: self.first_block,
            timing_sample_every: self.timing_sample_every,
            tracer: self.tracer.clone(),
            dead: self.dead.clone(),
            events: self.events.clone(),
            fence: self.fence.clone(),
            idle: self.idle,
        }
    }
}

impl<M> Default for MailboxConfig<M> {
    fn default() -> Self {
        MailboxLimits::default().into()
    }
}

impl<M> From<MailboxLimits> for MailboxConfig<M> {
    fn from(limits: MailboxLimits) -> Self {
        Self {
            limits,
            weight: None,
            first_block: 4,
            timing_sample_every: 0,
            tracer: None,
            dead: None,
            events: None,
            fence: None,
            idle: None,
        }
    }
}

impl<M> MailboxConfig<M> {
    pub fn with_weight(mut self, weight: impl Fn(&M) -> usize + Send + Sync + 'static) -> Self {
        self.weight = Some(Arc::new(weight));
        self
    }

    pub fn with_first_block(mut self, slots: usize) -> Self {
        self.first_block = slots;
        self
    }

    pub fn with_timing(mut self, sample_every: u32) -> Self {
        self.timing_sample_every = sample_every;
        self
    }

    pub fn with_tracer(mut self, tracer: Arc<Tracer>) -> Self {
        self.tracer = Some(tracer);
        self
    }
}

/// Bounded thread-local + shared batch cache for small empty `VecDeque<M>` first-block buffers.
/// Eliminates cross-thread allocator arena contention when many cold actors process a single message and release their buffers.
#[cfg(not(axon_loom))]
mod buf_pool {
    use std::any::{Any, TypeId};
    use std::cell::RefCell;
    use std::collections::VecDeque;

    use parking_lot::Mutex;

    const DEFAULT_BLOCK: usize = 4;
    const MAX_BUF_BYTES: usize = 1024;
    const BATCH: usize = 64;
    const MAX_BATCHES: usize = 8;
    const MAX_TYPES: usize = 16;

    type SharedEntry = (TypeId, Vec<Box<dyn Any + Send>>);

    static SHARED: Mutex<Vec<SharedEntry>> = Mutex::new(Vec::new());

    thread_local! {
        static LOCAL: RefCell<Vec<(TypeId, Box<dyn Any>)>> = const { RefCell::new(Vec::new()) };
    }

    #[inline]
    fn eligible<M: 'static>(cap: usize) -> bool {
        cap == DEFAULT_BLOCK && size_of::<M>() > 0 && cap.saturating_mul(size_of::<M>()) <= MAX_BUF_BYTES
    }

    #[cold]
    #[inline(never)]
    pub(super) fn take<M: Send + 'static>(cap: usize) -> Option<VecDeque<M>> {
        if !eligible::<M>(cap) {
            return None;
        }
        let tid = TypeId::of::<M>();
        LOCAL
            .try_with(|cell| {
                let mut local = cell.borrow_mut();
                let pos = local.iter().position(|(id, _)| *id == tid);
                if let Some(i) = pos
                    && let Some(v) = local[i].1.downcast_mut::<Vec<VecDeque<M>>>()
                    && let Some(buf) = v.pop()
                {
                    return Some(buf);
                }
                let mut batch = {
                    let mut shared = SHARED.lock();
                    shared
                        .iter_mut()
                        .find(|(id, _)| *id == tid)
                        .and_then(|(_, batches)| batches.pop())
                        .and_then(|b| b.downcast::<Vec<VecDeque<M>>>().ok())
                }?;
                let buf = batch.pop();
                if !batch.is_empty() {
                    if let Some(i) = pos {
                        local[i].1 = batch;
                    } else if local.len() < MAX_TYPES {
                        local.push((tid, batch));
                    }
                }
                buf
            })
            .ok()
            .flatten()
    }

    #[cold]
    #[inline(never)]
    pub(super) fn put<M: Send + 'static>(buf: VecDeque<M>) {
        debug_assert!(buf.is_empty());
        if !eligible::<M>(buf.capacity()) {
            return;
        }
        let tid = TypeId::of::<M>();
        let overflow: Option<Box<dyn Any + Send>> = LOCAL
            .try_with(|cell| {
                let mut local = cell.borrow_mut();
                if let Some((_, any)) = local.iter_mut().find(|(id, _)| *id == tid) {
                    if let Some(v) = any.downcast_mut::<Vec<VecDeque<M>>>() {
                        v.push(buf);
                        if v.len() >= BATCH {
                            let full = std::mem::replace(v, Vec::with_capacity(BATCH));
                            return Some(Box::new(full) as Box<dyn Any + Send>);
                        }
                    }
                    return None;
                }
                if local.len() < MAX_TYPES {
                    let mut v = Vec::with_capacity(BATCH);
                    v.push(buf);
                    local.push((tid, Box::new(v)));
                }
                None
            })
            .ok()
            .flatten();
        if let Some(full) = overflow {
            let mut shared = SHARED.lock();
            if let Some((_, batches)) = shared.iter_mut().find(|(id, _)| *id == tid) {
                if batches.len() < MAX_BATCHES {
                    batches.push(full);
                }
            } else if shared.len() < MAX_TYPES {
                shared.push((tid, vec![full]));
            }
        }
    }
}

#[cfg(axon_loom)]
mod buf_pool {
    use std::collections::VecDeque;

    #[inline]
    pub(super) fn take<M: Send + 'static>(_cap: usize) -> Option<VecDeque<M>> {
        None
    }

    #[inline]
    pub(super) fn put<M: Send + 'static>(_buf: VecDeque<M>) {}
}

pub(crate) struct MetaEntry {
    pub ordinal: u64,
    pub at: Option<Duration>,
    pub trace: Option<TraceContext>,
}

#[derive(Default)]
struct QueueExtras {
    /// Ordinal of the front message in `msgs` (valid while `msgs` is non-empty).
    head_ordinal: u64,
    /// Per-message byte weight when the mailbox has a custom weight function; empty otherwise.
    weights: VecDeque<usize>,
    /// Admission timestamps and trace contexts for stamped/traced messages only, in ascending ordinal order.
    meta: VecDeque<MetaEntry>,
}

/// Compact FIFO queue storing messages inline and cold weights/timestamps/trace contexts out of line.
pub(crate) struct QueueBuf<M> {
    msgs: VecDeque<M>,
    extras: Option<Box<QueueExtras>>,
}

impl<M> Default for QueueBuf<M> {
    fn default() -> Self {
        Self::new()
    }
}

impl<M> QueueBuf<M> {
    pub(crate) fn new() -> Self {
        Self { msgs: VecDeque::new(), extras: None }
    }

    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.msgs.len()
    }

    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        self.msgs.is_empty()
    }

    #[inline]
    pub(crate) fn capacity(&self) -> usize {
        self.msgs.capacity()
    }

    #[inline]
    pub(crate) fn has_extras(&self) -> bool {
        self.extras.is_some()
    }

    #[inline]
    pub(crate) fn pop_front_plain(&mut self) -> Option<M> {
        debug_assert!(self.extras.is_none());
        self.msgs.pop_front()
    }

    #[inline]
    pub(crate) fn release_buffer(&mut self)
    where
        M: Send + 'static,
    {
        debug_assert!(self.msgs.is_empty());
        let msgs = std::mem::take(&mut self.msgs);
        buf_pool::put(msgs);
        if let Some(ex) = self.extras.as_deref_mut()
            && ex.weights.is_empty()
            && ex.meta.is_empty()
        {
            self.extras = None;
        }
    }

    #[inline]
    fn push_back(
        &mut self,
        ordinal: u64,
        msg: M,
        weighted_bytes: Option<usize>,
        at: Option<Duration>,
        trace: Option<TraceContext>,
    ) {
        let prev_len = self.msgs.len() as u64;
        self.msgs.push_back(msg);
        if weighted_bytes.is_none() && at.is_none() && trace.is_none() {
            if prev_len == 0
                && let Some(ex) = self.extras.as_deref_mut()
            {
                ex.head_ordinal = ordinal;
            }
            return;
        }
        self.push_back_extras(ordinal, prev_len, weighted_bytes, at, trace);
    }

    #[cold]
    #[inline(never)]
    fn push_back_extras(
        &mut self,
        ordinal: u64,
        prev_len: u64,
        weighted_bytes: Option<usize>,
        at: Option<Duration>,
        trace: Option<TraceContext>,
    ) {
        let ex = self.extras.get_or_insert_with(|| {
            Box::new(QueueExtras { head_ordinal: ordinal - prev_len, weights: VecDeque::new(), meta: VecDeque::new() })
        });
        if prev_len == 0 {
            ex.head_ordinal = ordinal;
        }
        if let Some(bytes) = weighted_bytes {
            ex.weights.push_back(bytes);
        }
        if at.is_some() || trace.is_some() {
            ex.meta.push_back(MetaEntry { ordinal, at, trace });
        }
    }

    #[inline]
    pub(crate) fn pop_front(&mut self) -> Option<(M, usize, Option<Duration>, Option<TraceContext>)> {
        let msg = self.msgs.pop_front()?;
        let Some(ex) = self.extras.as_deref_mut() else {
            return Some((msg, size_of::<M>(), None, None));
        };
        let ordinal = ex.head_ordinal;
        ex.head_ordinal += 1;
        let bytes = ex.weights.pop_front().unwrap_or(size_of::<M>());
        let (at, trace) = match ex.meta.front() {
            Some(m) if m.ordinal == ordinal => {
                let m = ex.meta.pop_front().expect("front checked");
                (m.at, m.trace)
            }
            _ => (None, None),
        };
        Some((msg, bytes, at, trace))
    }

    /// Moves current elements into a temporary buffer while keeping `self.msgs`'s heap allocation to hand back to senders.
    fn take_older(&mut self) -> Self {
        let mut msgs = VecDeque::with_capacity(self.msgs.len());
        msgs.append(&mut self.msgs);
        let extras = self.extras.as_deref_mut().map(|ex| {
            let mut weights = VecDeque::with_capacity(ex.weights.len());
            weights.append(&mut ex.weights);
            let mut meta = VecDeque::with_capacity(ex.meta.len());
            meta.append(&mut ex.meta);
            Box::new(QueueExtras { head_ordinal: ex.head_ordinal, weights, meta })
        });
        Self { msgs, extras }
    }

    /// Puts `older` back in front of whatever `self` now holds.
    fn prepend(&mut self, mut older: Self) {
        if older.msgs.is_empty() {
            return;
        }
        if self.msgs.is_empty() {
            self.msgs.append(&mut older.msgs);
            match (&mut self.extras, older.extras) {
                (Some(dst), Some(mut src)) => {
                    dst.head_ordinal = src.head_ordinal;
                    dst.weights.append(&mut src.weights);
                    dst.meta.append(&mut src.meta);
                }
                (None, src) => self.extras = src,
                (Some(_), None) => {
                    // `self.msgs` was empty, so its `extras` holds no weights or meta; drop it so a stale
                    // `head_ordinal` cannot linger and plain pops stay on the fast path.
                    self.extras = None;
                }
            }
            return;
        }
        let older_len = older.msgs.len() as u64;
        for msg in older.msgs.into_iter().rev() {
            self.msgs.push_front(msg);
        }
        match (&mut self.extras, older.extras) {
            (None, None) => {}
            (None, Some(oex)) => self.extras = Some(oex),
            (Some(hex), None) => {
                hex.head_ordinal -= older_len;
            }
            (Some(hex), Some(oex)) => {
                hex.head_ordinal = oex.head_ordinal;
                for w in oex.weights.into_iter().rev() {
                    hex.weights.push_front(w);
                }
                for m in oex.meta.into_iter().rev() {
                    hex.meta.push_front(m);
                }
            }
        }
    }

    fn oldest_at(&self, skip: usize, take: usize) -> Option<Duration> {
        if self.msgs.is_empty() || take == 0 {
            return None;
        }
        let ex = self.extras.as_deref()?;
        let start = ex.head_ordinal.saturating_add(skip as u64);
        let end = start.saturating_add(take as u64);
        for m in &ex.meta {
            if m.ordinal < start {
                continue;
            }
            if m.ordinal >= end {
                break;
            }
            if let Some(at) = m.at {
                return Some(at);
            }
        }
        None
    }

    pub(crate) fn total_bytes(&self) -> usize {
        if let Some(ex) = self.extras.as_deref()
            && !ex.weights.is_empty()
        {
            return ex.weights.iter().sum();
        }
        self.msgs.len() * size_of::<M>()
    }

    pub(crate) fn iter_with_trace(&self) -> QueueTraceIter<'_, M> {
        let (ordinal, meta) = match self.extras.as_deref() {
            Some(ex) => (ex.head_ordinal, Some(ex.meta.iter().peekable())),
            None => (0, None),
        };
        QueueTraceIter { msgs: self.msgs.iter(), ordinal, meta }
    }

    #[cfg(all(test, not(axon_loom)))]
    pub(crate) fn clear(&mut self) {
        self.msgs.clear();
        if let Some(ex) = self.extras.as_deref_mut() {
            ex.weights.clear();
            ex.meta.clear();
        }
    }
}

pub(crate) struct QueueTraceIter<'a, M> {
    msgs: std::collections::vec_deque::Iter<'a, M>,
    ordinal: u64,
    meta: Option<std::iter::Peekable<std::collections::vec_deque::Iter<'a, MetaEntry>>>,
}

impl<'a, M> Iterator for QueueTraceIter<'a, M> {
    type Item = (&'a M, Option<TraceContext>);

    fn next(&mut self) -> Option<Self::Item> {
        let msg = self.msgs.next()?;
        let trace = if let Some(meta) = &mut self.meta {
            let ord = self.ordinal;
            self.ordinal += 1;
            if meta.peek().is_some_and(|m| m.ordinal == ord) { meta.next().and_then(|m| m.trace) } else { None }
        } else {
            None
        };
        Some((msg, trace))
    }
}

struct Waiter {
    id: u64,
    waker: Waker,
}

#[derive(Default)]
struct Waiters {
    queue: VecDeque<Waiter>,
    next: u64,
}

struct Hot<M> {
    /// What senders queued since the owner last took it; older messages wait in the owner's hands.
    queue: QueueBuf<M>,
    /// Allocated only when a sender waits on a full mailbox.
    waiters: Option<Box<Waiters>>,
    admitted: u64,
    slots: usize,
    bytes: usize,
}

impl<M> Hot<M> {
    #[inline]
    fn has_waiters(&self) -> bool {
        self.waiters.as_deref().is_some_and(|w| !w.queue.is_empty())
    }

    #[inline]
    fn waiters_len(&self) -> usize {
        self.waiters.as_deref().map_or(0, |w| w.queue.len())
    }
}

pub(crate) enum JobKind {
    /// Waited for by a drain.
    Job,
    /// Dropped by a drain.
    Source,
    /// Closed by a drain once the actor has nothing left to write.
    Sink(Arc<dyn crate::sink::Drainable>),
}

pub(crate) struct LiveJob {
    pub cancel: Arc<crate::jobs::Cancel>,
    pub kind: JobKind,
}

/// A job's result, or a sink's `Ready` (operation 0), waiting to be handled.
pub(crate) type Settled<M> = (u64, M, Option<TraceContext>);

pub(crate) struct JobState<M> {
    pub live: BTreeMap<u64, LiveJob>,
    /// How many of `live` are sources or sinks.
    pub sources: usize,
    /// In the order they settled. A job's result holds its slot of `MailboxLimits::jobs` until it is taken to be
    /// handled.
    pub done: VecDeque<Settled<M>>,
    /// The jobs the actor is paused on: live, or with a result in `done`. A few at most.
    pub pausing: Vec<u64>,
    /// How the first job to fail ends the actor.
    pub failure: Option<StopReason>,
    /// The actors this one watches and has not been told of. The watched actor holds each weakly, so it lives as long as
    /// the watch and no longer.
    pub watches: Vec<(LifecycleHandle, Arc<Watch<M>>)>,
    /// Exits told and not yet handled: mapped only when handled, so a cancel in between still holds.
    pub fired: VecDeque<(Arc<Watch<M>>, Exit)>,
}

/// What a drain does once the mailbox is empty.
pub(crate) enum DrainEnd {
    /// Nothing is left: the actor ends.
    Drained,
    /// Only sinks are left, the actor owes none of them and some are still open: it has written all it will.
    CloseSinks,
}

impl<M> Default for JobState<M> {
    fn default() -> Self {
        Self {
            live: BTreeMap::new(),
            sources: 0,
            done: VecDeque::new(),
            pausing: Vec::new(),
            failure: None,
            watches: Vec::new(),
            fired: VecDeque::new(),
        }
    }
}

impl<M> JobState<M> {
    /// What counts against `MailboxLimits::sources`: attached sources and sinks, and watches until handled.
    pub(crate) fn held_sources(&self) -> usize {
        self.sources + self.watches.len() + self.fired.len()
    }

    /// What counts against `MailboxLimits::jobs`: jobs in flight, and job results not yet taken to be handled.
    pub(crate) fn held_jobs(&self) -> usize {
        self.live.len() - self.sources + self.done.iter().filter(|(operation, ..)| *operation != 0).count()
    }

    /// Takes the next result to handle: while paused, the first of a job paused on, which lifts that pause; else the
    /// first.
    pub(crate) fn next_done(&mut self, paused: bool) -> Option<Settled<M>> {
        if !paused {
            return self.done.pop_front();
        }
        let at = self.done.iter().position(|(operation, ..)| self.pausing.contains(operation))?;
        let settled = self.done.remove(at)?;
        self.pausing.retain(|&operation| operation != settled.0);
        Some(settled)
    }

    /// Takes out `watch` if it has not been told.
    pub(crate) fn take_watch(&mut self, watch: &Watch<M>) -> Option<(LifecycleHandle, Arc<Watch<M>>)> {
        let at = self.watches.iter().position(|(_, w)| std::ptr::eq(&**w, watch))?;
        Some(self.watches.swap_remove(at))
    }

    /// `None` while the drain waits on a job, a job's result, or a sink the actor owes or that is closing.
    pub(crate) fn drain_end(jobs: Option<&Self>) -> Option<DrainEnd> {
        let Some(jobs) = jobs else { return Some(DrainEnd::Drained) };
        if !jobs.done.is_empty() || !jobs.fired.is_empty() {
            return None;
        }
        if jobs.live.is_empty() {
            return Some(DrainEnd::Drained);
        }
        let idle = |j: &LiveJob| matches!(&j.kind, JobKind::Sink(s) if !s.owes_ready());
        let open = |j: &LiveJob| matches!(&j.kind, JobKind::Sink(s) if !s.closing());
        (jobs.live.values().all(idle) && jobs.live.values().any(open)).then_some(DrainEnd::CloseSinks)
    }

    /// Whether `operation` was live.
    pub(crate) fn remove(&mut self, operation: u64) -> bool {
        let Some(job) = self.live.remove(&operation) else { return false };
        if !matches!(job.kind, JobKind::Job) {
            self.sources -= 1;
        }
        true
    }
}

#[derive(Default)]
struct Control {
    stop_reason: Option<StopReason>,
    drain_deadline: Option<Option<Duration>>,
}

/// Rarely touched counters, allocated lazily on first use so idle actors pay only a pointer.
#[derive(Default)]
pub(crate) struct ColdCounters {
    pub reservations: AtomicUsize,
    pub rejected: [AtomicU64; 6],
    pub jobs_live: AtomicUsize,
    pub budget_overruns: AtomicU64,
    pub timers: AtomicUsize,
    pub asks: AtomicU64,
    pub ask_timeouts: AtomicU64,
}

#[cfg(not(axon_loom))]
#[derive(Default)]
struct LazyCounters(std::sync::OnceLock<Box<ColdCounters>>);

#[cfg(not(axon_loom))]
impl LazyCounters {
    #[inline]
    fn get(&self) -> Option<&ColdCounters> {
        self.0.get().map(Box::as_ref)
    }

    #[inline]
    fn get_or_init(&self) -> &ColdCounters {
        self.0.get_or_init(|| Box::new(ColdCounters::default()))
    }
}

#[cfg(axon_loom)]
#[derive(Default)]
struct LazyCounters(Box<ColdCounters>);

#[cfg(axon_loom)]
impl LazyCounters {
    #[inline]
    fn get(&self) -> Option<&ColdCounters> {
        Some(&self.0)
    }

    #[inline]
    fn get_or_init(&self) -> &ColdCounters {
        &self.0
    }
}

/// Hot counters written by the driver on every turn.
#[derive(Default)]
pub(crate) struct OwnerStats {
    pub processed: AtomicU64,
    pub turns: AtomicU64,
    /// Messages currently held by the owner past its active turn; driver-only writer.
    pub owner_queued: AtomicU32,
    pub first_block: u32,
}

/// Optional configuration rarely set on plain actors, boxed together so idle actors hold one pointer.
struct ColdConfig<M> {
    weight: Option<Weight<M>>,
    fence: Option<Fence>,
    sampling: Option<Sampling>,
}

/// What an actor that samples its timings keeps.
pub(crate) struct Sampling {
    pub(crate) timings: Mutex<Timings>,
    /// What `publish_oldest` found in the owner's hands, in nanoseconds plus one; `0` for nothing.
    held_oldest: AtomicU64,
}

#[cfg(not(axon_loom))]
fn default_limits() -> Arc<MailboxLimits> {
    static DEFAULT: std::sync::OnceLock<Arc<MailboxLimits>> = std::sync::OnceLock::new();
    DEFAULT.get_or_init(|| Arc::new(MailboxLimits::default())).clone()
}

#[repr(C)]
pub(crate) struct Mailbox<M> {
    // Line 0 (16..64 after 16 B ArcInner header): immutable after spawn.
    incarnation: ActorIncarnation,
    pub(crate) limits: Arc<MailboxLimits>,
    pub(crate) clock: Clock,
    pub(crate) tracer: Option<Arc<Tracer>>,
    // Line 1 (64..128): read-mostly flags, waker, cold job lock, and slot-full gate.
    /// Wakes the actor's turn; none for an `EmbeddedDriver`, whose caller runs it.
    pub(crate) notify: Option<Waker>,
    cold_cfg: Option<Box<ColdConfig<M>>>,
    /// Allocated by the first job and kept until the actor ends: most actors never start one.
    pub(crate) jobs: Mutex<Option<Box<JobState<M>>>>,
    pub(crate) sample_every: u32,
    phase: AtomicU8,
    opened: AtomicBool,
    // Set under `jobs` when a job leaves a result or a failure; lets a turn skip the lock. Raised and read only through
    // `flag_settled` and `settled`, SeqCst as the stop and drain flags are (see `runtime::Scheduled`), so the loom
    // model through `settle` holds the sink and watch paths too.
    pub(crate) jobs_settled: AtomicBool,
    pub(crate) stop_requested: AtomicBool,
    pub(crate) drain_requested: AtomicBool,
    // Written and read by the driver only: a flag, so a batch handed to `on_batch` can see it.
    pub(crate) paused: AtomicBool,
    // Set while stashed messages `unstash_all` released wait to run, as `paused` is: the batch stops for them.
    pub(crate) unstashed: AtomicBool,
    /// 0: neither timing nor tracer auto-samples; 1: periodic sampling; 2: every message needs an admission timestamp.
    auto_stamp: u8,
    /// Raised under `hot` when slots hit `limits.messages` or a waiter is queued, so contending senders fast-reject
    /// without acquiring `hot`.
    full: AtomicBool,
    // Bridges Line 1/2 so `stats` starts cleanly on Line 2.
    control: Mutex<Option<Box<Control>>>,
    // Line 2 (128..192+): driver-only turn stats followed by cold lifecycle state separating them from `hot`.
    pub(crate) stats: OwnerStats,
    cold_counters: LazyCounters,
    pub(crate) signal: ExitSignal,
    // Line 3+: contended hot queue lock, queue depth, and active ask count.
    hot: Mutex<Hot<M>>,
    /// `hot.queue.len()`, written under `hot` only and combined with `stats.owner_queued` for lock-free depth reads.
    hot_queued: AtomicU32,
    pub(crate) requests: AtomicU32,
}

impl<M: Send + 'static> Mailbox<M> {
    #[inline]
    pub(crate) fn cold(&self) -> &ColdCounters {
        self.cold_counters.get_or_init()
    }

    #[inline]
    pub(crate) fn cold_if_init(&self) -> Option<&ColdCounters> {
        self.cold_counters.get()
    }

    #[inline]
    fn fence(&self) -> Option<&Fence> {
        self.cold_cfg.as_deref().and_then(|c| c.fence.as_ref())
    }

    #[inline]
    fn sampling(&self) -> Option<&Sampling> {
        self.cold_cfg.as_deref().and_then(|c| c.sampling.as_ref())
    }

    #[inline]
    pub(crate) fn has_fence(&self) -> bool {
        self.cold_cfg.as_deref().is_some_and(|c| c.fence.is_some())
    }

    /// Asks the actor to stop once its fence has lapsed, and says whether it has.
    #[inline]
    pub(crate) fn fenced(&self) -> bool {
        let lapsed = self.fence().is_some_and(|f| !f.is_open());
        if lapsed {
            self.request_stop(StopReason::Fenced);
        }
        lapsed
    }

    /// Called under `jobs`, after what the turn is to find there, and before `notify`.
    pub(crate) fn flag_settled(&self) {
        self.jobs_settled.store(true, Ordering::SeqCst);
    }

    pub(crate) fn settled(&self) -> bool {
        self.jobs_settled.load(Ordering::SeqCst)
    }

    /// What a turn takes once `settled` said something did. The flag is cleared under `jobs` before anything there is
    /// read, so what settles after the read raises it again. Lifts a pause no job holds any more, and returns the
    /// failure a job left, how many results and downs there are to handle, and whether the pause lifted.
    pub(crate) fn take_settled(&self) -> (Option<StopReason>, usize, bool) {
        let mut jobs = self.jobs.lock();
        let jobs = jobs.get_or_insert_default();
        self.jobs_settled.store(false, Ordering::Release);
        let lifted = self.paused.load(Ordering::Relaxed) && jobs.pausing.is_empty();
        if lifted {
            self.paused.store(false, Ordering::Relaxed);
        }
        (jobs.failure.take(), jobs.done.len() + jobs.fired.len(), lifted)
    }

    #[cfg(test)]
    pub(crate) fn new(
        config: MailboxConfig<M>,
        clock: Clock,
        incarnation: ActorIncarnation,
        notify: Option<Waker>,
    ) -> Arc<Self> {
        Self::new_with_limits(config, None, clock, incarnation, notify)
    }

    pub(crate) fn new_with_limits(
        config: MailboxConfig<M>,
        shared_limits: Option<Arc<MailboxLimits>>,
        clock: Clock,
        incarnation: ActorIncarnation,
        notify: Option<Waker>,
    ) -> Arc<Self> {
        let every = config.timing_sample_every;
        let first_block = u32::try_from(config.first_block.min(config.limits.messages)).unwrap_or(u32::MAX);
        let limits = match shared_limits {
            Some(shared) if *shared == config.limits => shared,
            _ => {
                #[cfg(not(axon_loom))]
                if config.limits == MailboxLimits::default() {
                    default_limits()
                } else {
                    Arc::new(config.limits)
                }
                #[cfg(axon_loom)]
                Arc::new(config.limits)
            }
        };
        let sampling = (every != 0).then(|| Sampling {
            timings: Mutex::new(Timings { sample_every: every, ..Default::default() }),
            held_oldest: AtomicU64::new(0),
        });
        let cold_cfg = (config.weight.is_some() || config.fence.is_some() || sampling.is_some())
            .then(|| Box::new(ColdConfig { weight: config.weight, fence: config.fence, sampling }));
        let tracer_every = config.tracer.as_ref().map_or(0, |t| t.sample_every());
        let auto_stamp = if every == 1 || tracer_every == 1 {
            2
        } else if every != 0 || tracer_every != 0 {
            1
        } else {
            0
        };
        Arc::new(Self {
            incarnation,
            limits,
            clock,
            tracer: config.tracer,
            notify,
            cold_cfg,
            jobs: Mutex::new(None),
            sample_every: every,
            phase: AtomicU8::new(Phase::Starting as u8),
            opened: AtomicBool::new(false),
            jobs_settled: AtomicBool::new(false),
            stop_requested: AtomicBool::new(false),
            drain_requested: AtomicBool::new(false),
            paused: AtomicBool::new(false),
            unstashed: AtomicBool::new(false),
            auto_stamp,
            full: AtomicBool::new(false),
            control: Mutex::new(None),
            stats: OwnerStats { first_block, ..Default::default() },
            cold_counters: LazyCounters::default(),
            signal: ExitSignal::default(),
            hot: Mutex::new(Hot { queue: QueueBuf::new(), waiters: None, admitted: 0, slots: 0, bytes: 0 }),
            hot_queued: AtomicU32::new(0),
            requests: AtomicU32::new(0),
        })
    }

    #[inline]
    pub(crate) fn timings(&self) -> Option<&Mutex<Timings>> {
        self.sampling().map(|s| &s.timings)
    }

    pub(crate) fn notify(&self) {
        if let Some(n) = &self.notify {
            n.wake_by_ref();
        }
    }

    pub(crate) fn phase(&self) -> Phase {
        Phase::from_u8(self.phase.load(Ordering::Acquire))
    }

    #[inline]
    pub(crate) fn weigh(&self, msg: &M) -> usize {
        if let Some(cfg) = self.cold_cfg.as_deref()
            && let Some(w) = &cfg.weight
        {
            return w(msg);
        }
        size_of::<M>()
    }

    // Caller holds `hot`; `ordinal` is the admission count including this message.
    fn stamp(
        &self,
        ordinal: u64,
        ambient: Option<TraceContext>,
        pre_now: Option<Duration>,
    ) -> (Option<Duration>, Option<TraceContext>) {
        let trace = ambient.or_else(|| self.tracer.as_ref()?.sample(ordinal));
        let at = if trace.is_some_and(TraceContext::is_sampled) || sampled(self.sample_every, ordinal) {
            Some(pre_now.unwrap_or_else(|| self.clock.now()))
        } else {
            None
        };
        (at, trace)
    }

    fn reject<T>(&self, reason: RejectReason, message: T) -> Reject<T> {
        self.count(reason);
        Reject { reason, message }
    }

    fn count(&self, reason: RejectReason) {
        self.cold().rejected[reason as usize].fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn admission_phase(&self) -> Result<(), RejectReason> {
        match self.phase() {
            Phase::Starting | Phase::Running => Ok(()),
            _ => Err(RejectReason::Closed),
        }
    }

    fn try_take(&self, hot: &mut Hot<M>, bytes: usize) -> bool {
        let fits = hot.slots < self.limits.messages && hot.bytes.saturating_add(bytes) <= self.limits.bytes;
        if fits {
            hot.slots += 1;
            hot.bytes += bytes;
        }
        fits
    }

    fn try_tell(&self, msg: M) -> Result<Enqueued, Reject<M>> {
        self.try_tell_with_trace(msg, TraceContext::current())
    }

    pub(crate) fn try_tell_with_trace(&self, msg: M, ambient: Option<TraceContext>) -> Result<Enqueued, Reject<M>> {
        let bytes = self.weigh(&msg);
        if bytes > self.limits.max_message_bytes {
            return Err(self.reject(RejectReason::TooLarge, msg));
        }
        self.admit_with_trace(msg, bytes, ambient).inspect_err(|reject| self.count(reject.reason))
    }

    /// Admission at once, in one locked section: the actor takes messages, no waiter is queued and there is room. A
    /// refusal is the caller's to count.
    pub(crate) fn admit(&self, msg: M, bytes: usize) -> Result<Enqueued, Reject<M>> {
        self.admit_with_trace(msg, bytes, TraceContext::current())
    }

    #[inline]
    fn sync_full(&self, hot: &Hot<M>) {
        let full = hot.has_waiters() || hot.slots >= self.limits.messages;
        if self.full.load(Ordering::Relaxed) != full {
            self.full.store(full, Ordering::Release);
        }
    }

    #[inline]
    fn admit_with_trace(&self, msg: M, bytes: usize, ambient: Option<TraceContext>) -> Result<Enqueued, Reject<M>> {
        if ambient.is_none() && self.auto_stamp == 0 {
            return self.admit_plain(msg, bytes);
        }
        self.admit_stamped(msg, bytes, ambient)
    }

    fn admit_plain(&self, msg: M, bytes: usize) -> Result<Enqueued, Reject<M>> {
        if self.full.load(Ordering::Acquire) && self.phase.load(Ordering::Acquire) <= Phase::Running as u8 {
            return Err(Reject { reason: RejectReason::Full, message: msg });
        }
        let mut hot = self.hot.lock();
        if self.phase.load(Ordering::Relaxed) > Phase::Running as u8 {
            drop(hot);
            return Err(Reject { reason: RejectReason::Closed, message: msg });
        }
        if hot.has_waiters() || !self.try_take(&mut hot, bytes) {
            if (hot.has_waiters() || hot.slots >= self.limits.messages) && !self.full.load(Ordering::Relaxed) {
                self.full.store(true, Ordering::Release);
            }
            drop(hot);
            return Err(Reject { reason: RejectReason::Full, message: msg });
        }
        if hot.slots >= self.limits.messages && !self.full.load(Ordering::Relaxed) {
            self.full.store(true, Ordering::Release);
        }
        let hot_len = self.hot_queued.load(Ordering::Relaxed);
        let was_empty = hot.slots == 1 || (hot_len == 0 && self.stats.owner_queued.load(Ordering::Relaxed) == 0);
        hot.admitted += 1;
        let ordinal = hot.admitted;
        if hot.queue.capacity() == 0 {
            self.reserve_first_block(&mut hot.queue.msgs);
        }
        let weighted = self.cold_cfg.as_deref().is_some_and(|c| c.weight.is_some()).then_some(bytes);
        hot.queue.push_back(ordinal, msg, weighted, None, None);
        self.hot_queued.store(hot_len.saturating_add(1), Ordering::Relaxed);
        drop(hot);
        if was_empty {
            self.notify();
        }
        Ok(Enqueued)
    }

    #[inline(never)]
    fn admit_stamped(&self, msg: M, bytes: usize, ambient: Option<TraceContext>) -> Result<Enqueued, Reject<M>> {
        if self.full.load(Ordering::Acquire) && self.phase.load(Ordering::Acquire) <= Phase::Running as u8 {
            return Err(Reject { reason: RejectReason::Full, message: msg });
        }
        let pre_now =
            if (ambient.is_some_and(TraceContext::is_sampled) || self.auto_stamp == 2) && self.clock.is_system() {
                Some(self.clock.now())
            } else {
                None
            };
        let mut hot = self.hot.lock();
        if self.phase.load(Ordering::Relaxed) > Phase::Running as u8 {
            drop(hot);
            return Err(Reject { reason: RejectReason::Closed, message: msg });
        }
        if hot.has_waiters() || !self.try_take(&mut hot, bytes) {
            if (hot.has_waiters() || hot.slots >= self.limits.messages) && !self.full.load(Ordering::Relaxed) {
                self.full.store(true, Ordering::Release);
            }
            drop(hot);
            return Err(Reject { reason: RejectReason::Full, message: msg });
        }
        if hot.slots >= self.limits.messages && !self.full.load(Ordering::Relaxed) {
            self.full.store(true, Ordering::Release);
        }
        let was_empty = self.enqueue(&mut hot, msg, bytes, ambient, pre_now);
        drop(hot);
        if was_empty {
            self.notify();
        }
        Ok(Enqueued)
    }

    #[cold]
    #[inline(never)]
    fn reserve_first_block(&self, queue: &mut VecDeque<M>) {
        let cap = self.stats.first_block as usize;
        if let Some(buf) = buf_pool::take::<M>(cap) {
            *queue = buf;
        } else {
            // Only a hint: a block too large to allocate leaves the queue to grow as it fills.
            let _ = queue.try_reserve(cap);
        }
    }

    /// Queues a message whose room is taken, under `hot`; says whether the queue was empty. A queue with no slots
    /// reserves `first_block` of them.
    fn enqueue(
        &self,
        hot: &mut Hot<M>,
        msg: M,
        bytes: usize,
        ambient: Option<TraceContext>,
        pre_now: Option<Duration>,
    ) -> bool {
        // Read twice, as the lock keeps it from changing in between: avoids a locked RMW inside `hot`.
        let hot_len = self.hot_queued.load(Ordering::Relaxed);
        let was_empty = hot.slots == 1 || (hot_len == 0 && self.stats.owner_queued.load(Ordering::Relaxed) == 0);
        hot.admitted += 1;
        let (at, trace) = if ambient.is_none() && self.auto_stamp == 0 {
            (None, None)
        } else {
            self.stamp(hot.admitted, ambient, pre_now)
        };
        if hot.queue.capacity() == 0 {
            self.reserve_first_block(&mut hot.queue.msgs);
        }
        let weighted = self.cold_cfg.as_deref().is_some_and(|c| c.weight.is_some()).then_some(bytes);
        hot.queue.push_back(hot.admitted, msg, weighted, at, trace);
        self.hot_queued.store(hot_len.saturating_add(1), Ordering::Relaxed);
        was_empty
    }

    /// Hands the owner, holding `held`, a turn of up to `max` at its front. Short of that, it takes everything senders
    /// queued in one swap with `held`'s buffer, emptied, and puts back in front what `held` had once the lock is
    /// released: a lock held through a copy is held against every sender by an owner descheduled inside it. Returns
    /// how many messages senders queued that it left.
    pub(crate) fn pull(&self, max: usize, held: &mut QueueBuf<M>) -> usize {
        if held.len() >= max {
            self.stats.owner_queued.store((held.len() - max).min(u32::MAX as usize) as u32, Ordering::Relaxed);
            self.publish_oldest(held, max);
            return 0;
        }
        // The tail of what an earlier turn took: a few, set aside so that their buffer, emptied, can go to the senders.
        let older = (!held.is_empty()).then(|| held.take_older());
        let mut hot = self.hot.lock();
        if held.is_empty() {
            std::mem::swap(&mut hot.queue, held);
        }
        let left = hot.queue.len();
        let past_turn = (held.len() + older.as_ref().map_or(0, QueueBuf::len)).saturating_sub(max);
        self.hot_queued.store(left.min(u32::MAX as usize) as u32, Ordering::Relaxed);
        self.stats.owner_queued.store(past_turn.min(u32::MAX as usize) as u32, Ordering::Relaxed);
        drop(hot);
        if let Some(older) = older {
            held.prepend(older);
        }
        self.publish_oldest(held, max);
        left
    }

    /// For `diagnostics`: the admission time of the first stamped message in `held` past its first `skip`, looking as
    /// far as `diagnostics` looks into `hot.queue`.
    fn publish_oldest(&self, held: &QueueBuf<M>, skip: usize) {
        let Some(sampling) = self.sampling() else { return };
        let at = held.oldest_at(skip, self.sample_every as usize);
        sampling.held_oldest.store(at.map_or(0, |at| nanos(at).saturating_add(1)), Ordering::Relaxed);
    }

    /// Gives back the capacity of what a turn took, or a permit held.
    pub(crate) fn release(&self, slots: usize, bytes: usize) {
        if slots == 0 && bytes == 0 {
            return;
        }
        let waker = {
            let mut hot = self.hot.lock();
            let waker = freed(&mut hot, slots, bytes);
            self.sync_full(&hot);
            waker
        };
        wake_all(waker);
    }

    /// Ends a turn: gives back the capacity of what it handled, counts what the owner still holds as queued,
    /// and returns how many messages senders have queued so the driver can stay runnable without requeuing.
    pub(crate) fn finish_batch(&self, slots: usize, bytes: usize, held: &QueueBuf<M>) -> usize {
        if held.is_empty() && slots == 0 {
            return 0;
        }
        self.publish_oldest(held, 0);
        self.stats.owner_queued.store(held.len().min(u32::MAX as usize) as u32, Ordering::Relaxed);
        let (remaining, waker) = {
            let mut hot = self.hot.lock();
            let remaining = hot.queue.len();
            let waker = freed(&mut hot, slots, bytes);
            self.sync_full(&hot);
            (remaining, waker)
        };
        wake_all(waker);
        remaining
    }

    pub(crate) fn open(&self) {
        {
            let _hot = self.hot.lock();
            let (from, to) = (Phase::Starting as u8, Phase::Running as u8);
            let _ = self.phase.compare_exchange(from, to, Ordering::SeqCst, Ordering::SeqCst);
        }
        self.opened.store(true, Ordering::Release);
        self.signal.touch();
    }

    pub(crate) fn opened(&self) -> bool {
        self.opened.load(Ordering::Acquire)
    }

    /// Moves to `to` unless already further along, waking every admission waiter.
    pub(crate) fn close(&self, to: Phase) {
        let waiters = {
            let mut hot = self.hot.lock();
            if (self.phase.load(Ordering::SeqCst)) < to as u8 {
                self.phase.store(to as u8, Ordering::SeqCst);
            }
            self.full.store(false, Ordering::Release);
            hot.waiters.as_deref_mut().map(|w| std::mem::take(&mut w.queue))
        };
        if let Some(waiters) = waiters {
            wake_all(waiters.into_iter().map(|w| w.waker));
        }
    }

    /// What senders queued, for an owner that discards what it holds too.
    pub(crate) fn discard(&self) -> QueueBuf<M> {
        let mut hot = self.hot.lock();
        self.hot_queued.store(0, Ordering::Relaxed);
        self.stats.owner_queued.store(0, Ordering::Relaxed);
        std::mem::take(&mut hot.queue)
    }

    pub(crate) fn stop_reason(&self) -> Option<StopReason> {
        self.control.lock().as_deref().and_then(|c| c.stop_reason.clone())
    }

    pub(crate) fn drain_deadline(&self) -> Option<Duration> {
        self.control.lock().as_deref().and_then(|c| c.drain_deadline.flatten())
    }

    pub(crate) fn finish(&self, exit: Exit) {
        self.close(Phase::Stopped);
        self.signal.publish(exit);
    }

    /// `diagnostics().mailbox_depth` alone, for a driver's look for what is queued.
    pub(crate) fn depth(&self) -> usize {
        let hot = self.hot.lock();
        hot.queue.len() + self.stats.owner_queued.load(Ordering::Relaxed) as usize
    }

    /// `depth()` without the lock, as of the last change another thread made visible.
    pub(crate) fn queued(&self) -> usize {
        self.hot_queued.load(Ordering::Relaxed) as usize + self.stats.owner_queued.load(Ordering::Relaxed) as usize
    }

    pub(crate) fn diagnostics(&self) -> Diagnostics {
        let (mailbox_depth, mailbox_bytes, waiters, admitted, oldest) = {
            let hot = self.hot.lock();
            // One entry in `sample_every` is stamped, so the walk under the lock is bounded by it; unsampled, by zero.
            // The walk starts in what the owner holds, as far as it published, and goes on into `hot.queue`.
            let held = self.stats.owner_queued.load(Ordering::Relaxed) as usize;
            let depth = hot.queue.len() + held;
            let in_held = self
                .sampling()
                .filter(|_| held > 0)
                .and_then(|s| s.held_oldest.load(Ordering::Relaxed).checked_sub(1).map(Duration::from_nanos));
            let rest = (self.sample_every as usize).saturating_sub(held);
            let oldest = in_held.or_else(|| hot.queue.oldest_at(0, rest));
            (depth, hot.bytes, hot.waiters_len(), hot.admitted, oldest)
        };
        let cold = self.cold_if_init();
        Diagnostics {
            mailbox_depth,
            mailbox_bytes,
            reservations: cold.map_or(0, |c| c.reservations.load(Ordering::Relaxed)),
            waiters,
            requests: self.requests.load(Ordering::Relaxed) as usize,
            jobs: cold.map_or(0, |c| c.jobs_live.load(Ordering::Relaxed)),
            timers: cold.map_or(0, |c| c.timers.load(Ordering::Relaxed)),
            admitted,
            rejected: match cold {
                Some(c) => std::array::from_fn(|i| c.rejected[i].load(Ordering::Relaxed)),
                None => [0; 6],
            },
            processed: self.stats.processed.load(Ordering::Relaxed),
            turns: self.stats.turns.load(Ordering::Relaxed),
            budget_overruns: cold.map_or(0, |c| c.budget_overruns.load(Ordering::Relaxed)),
            asks: cold.map_or(0, |c| c.asks.load(Ordering::Relaxed)),
            ask_timeouts: cold.map_or(0, |c| c.ask_timeouts.load(Ordering::Relaxed)),
            // A live actor has lost nothing yet: what it holds becomes dead letters when it ends.
            dead_letters: 0,
            oldest_message_age: oldest.map(|at| self.clock.now().saturating_sub(at)),
            timings: self.sampling().map(|s| Box::new(s.timings.lock().clone())),
        }
    }
}

/// Gives capacity back; the front waiter's waker, to wake once `hot` is released, when any was freed.
fn freed<M>(hot: &mut Hot<M>, slots: usize, bytes: usize) -> Option<Waker> {
    if slots == 0 && bytes == 0 {
        return None;
    }
    hot.slots = hot.slots.saturating_sub(slots);
    hot.bytes = hot.bytes.saturating_sub(bytes);
    take_front(hot)
}

// The woken waiter re-registers its waker when polled.
fn take_front<M>(hot: &mut Hot<M>) -> Option<Waker> {
    hot.waiters.as_deref_mut()?.queue.front_mut().map(|w| std::mem::replace(&mut w.waker, Waker::noop().clone()))
}

impl<M: Send + 'static> Lifecycle for Mailbox<M> {
    fn incarnation(&self) -> ActorIncarnation {
        self.incarnation
    }

    fn phase(&self) -> Phase {
        Mailbox::phase(self)
    }

    fn request_stop(&self, reason: StopReason) {
        self.control
            .lock()
            .get_or_insert_with(Default::default)
            .stop_reason
            .get_or_insert(past_fence(self.fence(), reason));
        self.stop_requested.store(true, Ordering::SeqCst);
        self.close(Phase::Stopping);
        self.notify();
    }

    fn request_drain(&self, deadline: Option<Duration>) {
        {
            let mut guard = self.control.lock();
            let control = guard.get_or_insert_with(Default::default);
            control.drain_deadline = Some(match (control.drain_deadline.flatten(), deadline) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (a, b) => a.or(b),
            });
        }
        self.close(Phase::Draining);
        self.drain_requested.store(true, Ordering::SeqCst);
        self.notify();
    }

    fn signal(&self) -> &ExitSignal {
        &self.signal
    }

    fn clock(&self) -> &Clock {
        &self.clock
    }
}

/// Address of exactly one actor incarnation. Cloning is cheap; dropping never stops the actor.
pub struct ActorRef<M>(pub(crate) Arc<Mailbox<M>>);

impl<M> Clone for ActorRef<M> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<M> std::fmt::Debug for ActorRef<M> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "ActorRef({})", self.0.incarnation)
    }
}

impl<M: Send + 'static> ActorRef<M> {
    pub fn incarnation(&self) -> ActorIncarnation {
        self.0.incarnation
    }

    pub fn phase(&self) -> Phase {
        self.0.phase()
    }

    pub fn clock(&self) -> &Clock {
        &self.0.clock
    }

    pub fn lifecycle(&self) -> LifecycleHandle {
        LifecycleHandle(self.0.clone())
    }

    pub fn diagnostics(&self) -> Diagnostics {
        self.0.diagnostics()
    }

    /// Immediate admission. Never jumps a queued waiter.
    pub fn try_tell(&self, msg: M) -> Result<Enqueued, Reject<M>> {
        self.0.try_tell(msg)
    }

    /// Waits (FIFO) for one slot and `bytes` of capacity. `deadline` is absolute on the actor's clock.
    pub fn reserve(&self, bytes: usize, deadline: Option<Duration>) -> Reserve<M> {
        Reserve(Admission::new(self.0.clone(), bytes, deadline))
    }

    /// Admitted at its first poll as `try_tell` would be, else waits as `reserve` does and commits. Nothing is admitted
    /// before it is polled; a dropped pending send drops its message.
    pub fn send(&self, msg: M, deadline: Option<Duration>) -> SendMessage<M> {
        let bytes = self.0.weigh(&msg);
        self.send_weighed(msg, bytes, deadline)
    }

    /// [`send`](Self::send) of a message already weighed.
    pub(crate) fn send_weighed(&self, msg: M, bytes: usize, deadline: Option<Duration>) -> SendMessage<M> {
        SendMessage { admission: Admission::new(self.0.clone(), bytes, deadline), msg: Some(msg) }
    }

    /// A send from an attached source, which `MailboxLimits::sources` bounds instead of `waiters`.
    pub(crate) fn send_from_source(&self, msg: M) -> SendMessage<M> {
        let mut send = self.send(msg, None);
        send.admission.waiter_limit = false;
        send
    }
}

struct Admission<M: Send + 'static> {
    mailbox: Arc<Mailbox<M>>,
    bytes: usize,
    deadline: Option<Duration>,
    waiter: Option<u64>,
    wake: DeadlineWake,
    waiter_limit: bool,
}

impl<M: Send + 'static> Admission<M> {
    fn new(mailbox: Arc<Mailbox<M>>, bytes: usize, deadline: Option<Duration>) -> Self {
        Self { mailbox, bytes, deadline, waiter: None, wake: DeadlineWake::default(), waiter_limit: true }
    }

    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), RejectReason>> {
        let mb = self.mailbox.clone();
        let expired = self.deadline.is_some_and(|d| mb.clock.now() >= d);
        let mut waker = Some(cx.waker().clone());
        let mut next = None;
        let mut hot = mb.hot.lock();
        let outcome = 'done: {
            if self.bytes > mb.limits.max_message_bytes {
                break 'done Some(Err(RejectReason::TooLarge));
            }
            if let Err(reason) = mb.admission_phase() {
                break 'done Some(Err(reason));
            }
            match self.waiter {
                None => {
                    if !hot.has_waiters() && mb.try_take(&mut hot, self.bytes) {
                        break 'done Some(Ok(()));
                    }
                    if expired {
                        break 'done Some(Err(RejectReason::Deadline));
                    }
                    if self.waiter_limit && hot.waiters_len() >= mb.limits.waiters {
                        break 'done Some(Err(RejectReason::WaiterLimit));
                    }
                    let waiters = hot.waiters.get_or_insert_with(Default::default);
                    let id = waiters.next;
                    waiters.next += 1;
                    waiters.queue.push_back(Waiter { id, waker: waker.take().expect("handed over once per poll") });
                    self.waiter = Some(id);
                }
                Some(id) => {
                    if let Some(waiters) = hot.waiters.as_deref_mut()
                        && let Some(w) = waiters.queue.iter_mut().find(|w| w.id == id)
                    {
                        waker = Some(std::mem::replace(&mut w.waker, waker.take().expect("handed over once per poll")));
                    }
                }
            }
            let front = hot.waiters.as_deref().and_then(|w| w.queue.front()).is_some_and(|w| Some(w.id) == self.waiter);
            if front && mb.try_take(&mut hot, self.bytes) {
                if let Some(waiters) = hot.waiters.as_deref_mut() {
                    waiters.queue.pop_front();
                }
                self.waiter = None;
                next = take_front(&mut hot);
                break 'done Some(Ok(()));
            }
            expired.then_some(Err(RejectReason::Deadline))
        };
        if mb.phase.load(Ordering::Relaxed) <= Phase::Running as u8 {
            mb.sync_full(&hot);
        }
        drop(hot);
        drop(waker);
        wake_all(next);
        match outcome {
            Some(Ok(())) => {
                mb.cold().reservations.fetch_add(1, Ordering::Relaxed);
                self.wake.disarm(&mb.clock);
                Poll::Ready(Ok(()))
            }
            Some(Err(reason)) => {
                self.cancel();
                mb.count(reason);
                Poll::Ready(Err(reason))
            }
            None => {
                self.wake.arm(&mb.clock, self.deadline, cx.waker());
                Poll::Pending
            }
        }
    }

    fn cancel(&mut self) {
        self.wake.disarm(&self.mailbox.clock);
        let Some(id) = self.waiter.take() else { return };
        let (removed, next) = {
            let mut hot = self.mailbox.hot.lock();
            let res = if let Some(waiters) = hot.waiters.as_deref_mut() {
                let was_front = waiters.queue.front().is_some_and(|w| w.id == id);
                let removed = waiters.queue.iter().position(|w| w.id == id).and_then(|i| waiters.queue.remove(i));
                (removed, if was_front { take_front(&mut hot) } else { None })
            } else {
                (None, None)
            };
            if self.mailbox.phase.load(Ordering::Relaxed) <= Phase::Running as u8 {
                self.mailbox.sync_full(&hot);
            }
            res
        };
        drop(removed);
        wake_all(next);
    }
}

impl<M: Send + 'static> Drop for Admission<M> {
    fn drop(&mut self) {
        self.cancel();
    }
}

#[must_use = "futures do nothing unless polled"]
pub struct Reserve<M: Send + 'static>(Admission<M>);

impl<M: Send + 'static> Future for Reserve<M> {
    type Output = Result<Permit<M>, RejectReason>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = &mut self.get_mut().0;
        this.poll(cx).map_ok(|()| Permit { mailbox: this.mailbox.clone(), bytes: this.bytes, armed: true })
    }
}

/// One reserved slot plus bytes. Dropping it uncommitted releases the capacity.
#[must_use]
pub struct Permit<M: Send + 'static> {
    mailbox: Arc<Mailbox<M>>,
    bytes: usize,
    armed: bool,
}

impl<M: Send + 'static> Permit<M> {
    pub fn commit(self, msg: M) -> Result<Enqueued, Reject<M>> {
        let bytes = self.mailbox.weigh(&msg);
        self.commit_weighed(msg, bytes)
    }

    fn commit_weighed(mut self, msg: M, bytes: usize) -> Result<Enqueued, Reject<M>> {
        let mb = self.mailbox.clone();
        if bytes > self.bytes {
            return Err(mb.reject(RejectReason::TooLarge, msg));
        }
        let ambient = TraceContext::current();
        let pre_now =
            if (ambient.is_some() || mb.auto_stamp == 2) && mb.clock.is_system() { Some(mb.clock.now()) } else { None };
        let mut hot = mb.hot.lock();
        if let Err(reason) = mb.admission_phase() {
            drop(hot);
            return Err(mb.reject(reason, msg));
        }
        let was_empty = mb.enqueue(&mut hot, msg, bytes, ambient, pre_now);
        let waker = freed(&mut hot, 0, self.bytes - bytes);
        drop(hot);
        self.armed = false;
        mb.cold().reservations.fetch_sub(1, Ordering::Relaxed);
        if was_empty {
            mb.notify();
        }
        wake_all(waker);
        Ok(Enqueued)
    }
}

impl<M: Send + 'static> Drop for Permit<M> {
    fn drop(&mut self) {
        if self.armed {
            self.mailbox.cold().reservations.fetch_sub(1, Ordering::Relaxed);
            self.mailbox.release(1, self.bytes);
        }
    }
}

#[must_use = "futures do nothing unless polled"]
pub struct SendMessage<M: Send + 'static> {
    admission: Admission<M>,
    msg: Option<M>,
}

impl<M: Send + 'static> Unpin for SendMessage<M> {}

impl<M: Send + 'static> Future for SendMessage<M> {
    type Output = Result<Enqueued, Reject<M>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let admission = &this.admission;
        // Not yet waiting: one locked section admits it when there is room. Any refusal goes on to `Admission::poll`,
        // which looks again and counts it.
        if admission.waiter.is_none() && admission.bytes <= admission.mailbox.limits.max_message_bytes {
            let msg = this.msg.take().expect("SendMessage polled after completion");
            match admission.mailbox.admit(msg, admission.bytes) {
                Ok(enqueued) => return Poll::Ready(Ok(enqueued)),
                Err(reject) => this.msg = Some(reject.message),
            }
        }
        let outcome = std::task::ready!(this.admission.poll(cx));
        let msg = this.msg.take().expect("SendMessage polled after completion");
        Poll::Ready(match outcome {
            Ok(()) => {
                let bytes = this.admission.bytes;
                Permit { mailbox: this.admission.mailbox.clone(), bytes, armed: true }.commit_weighed(msg, bytes)
            }
            Err(reason) => Err(Reject { reason, message: msg }),
        })
    }
}

// Every byte here is a megabyte of a million idle actors, and spawning them is mostly page faults.
#[cfg(not(axon_loom))]
const _: () = assert!(size_of::<Mailbox<[u64; 8]>>() <= 552);

#[cfg(all(test, not(axon_loom)))]
fn poll_once<F: Future + Unpin>(f: &mut F) -> Poll<F::Output> {
    Pin::new(f).poll(&mut Context::from_waker(Waker::noop()))
}

#[cfg(all(test, not(axon_loom)))]
#[test]
fn the_first_message_reserves_the_first_block_however_large_the_message_and_however_sent() {
    let incarnation = ActorIncarnation { runtime: 0, slot: 0, generation: 0 };
    let address = || {
        let mailbox = Mailbox::new(MailboxConfig::<[u8; 2048]>::default(), Clock::manual().clock(), incarnation, None);
        mailbox.open();
        ActorRef(mailbox)
    };
    let capacity = |a: &ActorRef<[u8; 2048]>| a.0.hot.lock().queue.capacity();
    let told = address();
    told.try_tell([0; 2048]).expect("room");
    assert_eq!(capacity(&told), 4);
    let sent = address();
    assert!(matches!(poll_once(&mut sent.send([0; 2048], None)), Poll::Ready(Ok(_))));
    assert_eq!(capacity(&sent), 4);
    let committed = address();
    let Poll::Ready(Ok(permit)) = poll_once(&mut committed.reserve(2048, None)) else { panic!("room") };
    permit.commit([0; 2048]).expect("room");
    assert_eq!(capacity(&committed), 4);
}

#[cfg(all(test, not(axon_loom)))]
#[test]
fn a_send_that_waits_weighs_its_message_once() {
    let weighed = Arc::new(AtomicUsize::new(0));
    let counter = weighed.clone();
    let config =
        MailboxConfig::<u64>::from(MailboxLimits { messages: 1, ..MailboxLimits::default() }).with_weight(move |_| {
            counter.fetch_add(1, Ordering::Relaxed);
            8
        });
    let incarnation = ActorIncarnation { runtime: 0, slot: 0, generation: 0 };
    let mailbox = Mailbox::new(config, Clock::manual().clock(), incarnation, None);
    mailbox.open();
    let address = ActorRef(mailbox);
    address.try_tell(1u64).expect("room");
    let mut send = address.send(2u64, None);
    assert!(poll_once(&mut send).is_pending());
    let mut taken = QueueBuf::new();
    address.0.pull(1, &mut taken);
    let (_, bytes, _, _) = taken.pop_front().expect("one");
    address.0.release(1, bytes);
    assert!(matches!(poll_once(&mut send), Poll::Ready(Ok(_))));
    assert_eq!(weighed.load(Ordering::Relaxed), 2);
    assert_eq!(address.0.queued(), address.0.depth());
}

/// An ask is weighed when it is made. One that then waits for room took its weight along: weighed again when it
/// began to wait, a weight function ran twice for one message.
#[cfg(all(test, not(axon_loom)))]
#[test]
fn a_request_that_waits_weighs_its_message_once() {
    let weighed = Arc::new(AtomicUsize::new(0));
    let counter = weighed.clone();
    let config =
        MailboxConfig::<u64>::from(MailboxLimits { messages: 1, ..MailboxLimits::default() }).with_weight(move |_| {
            counter.fetch_add(1, Ordering::Relaxed);
            8
        });
    let incarnation = ActorIncarnation { runtime: 0, slot: 0, generation: 0 };
    let mailbox = Mailbox::new(config, Clock::manual().clock(), incarnation, None);
    mailbox.open();
    let address = ActorRef(mailbox);
    address.try_tell(1u64).expect("room");
    let mut ask = address.request::<()>(None, |_| 2u64);
    assert!(poll_once(&mut ask).is_pending());
    assert!(poll_once(&mut ask).is_pending());
    // One for the tell and one for the ask.
    assert_eq!(weighed.load(Ordering::Relaxed), 2);
    assert_eq!((address.0.queued(), address.0.depth()), (1, 1));
}

#[cfg(all(test, not(axon_loom)))]
#[test]
fn the_length_a_router_reads_without_the_lock_follows_every_change_to_the_queue() {
    let incarnation = ActorIncarnation { runtime: 0, slot: 0, generation: 0 };
    let mailbox = Mailbox::new(MailboxConfig::<u64>::default(), Clock::manual().clock(), incarnation, None);
    mailbox.open();
    let address = ActorRef(mailbox);
    let mb = &address.0;
    let lengths = || (mb.queued(), mb.diagnostics().mailbox_depth);
    (0..5u64).for_each(|i| {
        address.try_tell(i).expect("room");
    });
    assert_eq!(lengths(), (5, 5));
    let mut held = QueueBuf::new();
    mb.pull(2, &mut held);
    assert_eq!(lengths(), (3, 3), "a turn of 2 out of 5");
    held.pop_front();
    mb.finish_batch(1, 0, &held);
    assert_eq!(lengths(), (4, 4), "1 handled, the rest held");
    address.try_tell(5u64).expect("room");
    assert_eq!(lengths(), (5, 5));
    mb.pull(usize::MAX, &mut held);
    assert_eq!((lengths(), held.msgs.iter().copied().collect::<Vec<_>>()), ((0, 0), vec![1, 2, 3, 4, 5]));
    held.clear();
    mb.finish_batch(5, 0, &held);
    address.try_tell(9u64).expect("room");
    assert_eq!(lengths(), (1, 1));
    mb.discard();
    assert_eq!(lengths(), (0, 0));
}

/// A turn takes what senders queued in one swap, however deep: the lock they wait on is never held through a copy of
/// a turn's messages, which a worker descheduled inside it would hold it for. What the turn leaves waits with its
/// owner and still counts as queued.
#[cfg(all(test, not(axon_loom)))]
#[test]
fn a_turn_takes_a_queue_deeper_than_itself_in_one_swap() {
    struct Look(Arc<Mutex<Vec<(u64, usize, usize)>>>);
    impl crate::Actor for Look {
        type Message = u64;
        type Error = ();
        fn on_message(&mut self, msg: u64, cx: &mut crate::Context<'_, Self>) -> Result<(), ()> {
            if msg.is_multiple_of(256) {
                let mb = cx.address().0;
                let senders = mb.hot.lock().queue.len();
                self.0.lock().push((msg, senders, mb.diagnostics().mailbox_depth));
            }
            Ok(())
        }
    }
    let looks = Arc::new(Mutex::new(Vec::new()));
    let (mut driver, spawn) =
        crate::EmbeddedDriver::new(Look(looks.clone()), MailboxLimits::default(), Clock::manual().clock()).unwrap();
    driver.run_turn(TurnBudget::default());
    let tell = |range: std::ops::Range<u64>| {
        range.for_each(|v| {
            spawn.address.try_tell(v).expect("room");
        })
    };
    tell(0..600);
    assert_eq!(driver.run_turn(TurnBudget::messages(256)).ordinary, 256);
    tell(600..610);
    assert_eq!(driver.run_turn(TurnBudget::messages(256)).ordinary, 256);
    assert_eq!(driver.run_turn(TurnBudget::messages(256)).ordinary, 98);
    // Each turn's first message: the senders' queue, then the depth: what waits past the turn.
    assert_eq!(*looks.lock(), [(0, 0, 344), (256, 10, 98), (512, 0, 0)]);
}

#[cfg(all(test, not(axon_loom)))]
#[test]
fn queue_buf_prepend_drops_stale_extras_and_keeps_trace_alignment() {
    let incarnation = ActorIncarnation { runtime: 0, slot: 0, generation: 0 };
    let mailbox = Mailbox::new(MailboxConfig::<u64>::default(), Clock::manual().clock(), incarnation, None);
    mailbox.open();
    let address = ActorRef(mailbox);
    let mb = &address.0;
    let t1 = TraceContext::root();
    let t2 = TraceContext::root();

    // Turn 1: one traced message allocates `extras` on `hot.queue`, then swaps into `held`.
    mb.try_tell_with_trace(10, Some(t1)).expect("room");
    let mut held = QueueBuf::new();
    mb.pull(2, &mut held);
    assert_eq!(held.pop_front().map(|(m, _, _, t)| (m, t)), Some((10, Some(t1))));
    mb.finish_batch(1, size_of::<u64>(), &held);

    // Turn 2: two plain messages swap `held`'s empty `Some(extras)` back into `hot.queue`; consume one so one remains.
    address.try_tell(20).expect("room");
    address.try_tell(21).expect("room");
    mb.pull(2, &mut held);
    assert!(!held.has_extras());
    assert_eq!(held.pop_front().map(|(m, _, _, t)| (m, t)), Some((20, None)));
    mb.finish_batch(1, size_of::<u64>(), &held);

    // Turn 3: `hot.queue` is empty (carrying stale `extras`) while `held` holds plain message 21.
    // Prepending plain `older` onto empty `held` must drop stale `extras`.
    mb.pull(2, &mut held);
    assert!(!held.has_extras());
    assert_eq!(held.pop_front().map(|(m, _, _, t)| (m, t)), Some((21, None)));
    mb.finish_batch(1, size_of::<u64>(), &held);

    // Turn 4: mix a held plain message with a newly arrived traced message; trace alignment must match ordinal exactly.
    address.try_tell(30).expect("room");
    address.try_tell(31).expect("room");
    mb.pull(2, &mut held);
    assert_eq!(held.pop_front().map(|(m, _, _, t)| (m, t)), Some((30, None)));
    mb.finish_batch(1, size_of::<u64>(), &held);
    mb.try_tell_with_trace(32, Some(t2)).expect("room");
    mb.pull(2, &mut held);
    assert_eq!(held.pop_front().map(|(m, _, _, t)| (m, t)), Some((31, None)));
    assert_eq!(held.pop_front().map(|(m, _, _, t)| (m, t)), Some((32, Some(t2))));
    mb.finish_batch(2, 2 * size_of::<u64>(), &held);
}

/// Every interleaving of the admission handshake. A lost wakeup shows as a deadlock.
/// `RUSTFLAGS="--cfg axon_loom" cargo test -p axon-actors --lib --release --target-dir target/loom mailbox::model`
#[cfg(test)] // apart from `axon_loom`, so clippy's allow-unwrap-in-tests sees a test module
#[cfg(axon_loom)]
mod model;
