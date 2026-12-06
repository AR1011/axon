//! Per-key strict-FIFO bounded-window reliable sender ([`KeyedPipeline`]) with zero cross-key
//! head-of-line blocking, per-key bounded exponential backoff, and monotonic out-of-order completion watermark.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap, VecDeque};
use std::fmt;
use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

use axon_net::Backoff;
use bytes::Bytes;
use parking_lot::Mutex;
use tokio::sync::{Notify, watch};
use tokio::time::{Instant, sleep_until};

use crate::wire::WireProtocol;
use crate::{ClusterError, KeyedRefs, Retry, ServiceRef};

/// Configuration for [`KeyedPipeline`].
#[derive(Clone, Debug)]
pub struct PipelineConfig {
    /// Maximum number of distinct keys with an active in-flight send concurrently.
    pub window: usize,
    /// Maximum total queued and in-flight items across all keys before submission backpressures.
    pub max_queued: usize,
    /// Per-key bounded exponential backoff on transient failures.
    pub backoff: Backoff,
    /// Optional per-attempt timeout override; when `None`, uses the cluster's `request_timeout`.
    pub attempt_timeout: Option<Duration>,
    /// Maximum retry attempts per item after the first failure; `None` retries transient failures until closed.
    pub max_retries: Option<u32>,
}

impl Default for PipelineConfig {
    fn default() -> Self {
        Self {
            window: 64,
            max_queued: 4096,
            backoff: Backoff { initial: Duration::from_millis(10), max: Duration::from_secs(2), jitter: 0.2 },
            attempt_timeout: None,
            max_retries: None,
        }
    }
}

impl PipelineConfig {
    /// Creates a [`PipelineConfig`] with the given concurrency `window` and `max_queued` cap.
    pub fn new(window: usize, max_queued: usize) -> Self {
        Self { window, max_queued, ..Self::default() }
    }

    /// Sets the per-key bounded exponential retry backoff.
    pub fn with_backoff(mut self, backoff: Backoff) -> Self {
        self.backoff = backoff;
        self
    }

    /// Overrides the per-attempt request timeout.
    pub fn with_attempt_timeout(mut self, timeout: Duration) -> Self {
        self.attempt_timeout = Some(timeout);
        self
    }

    /// Caps transient retry attempts per item after the first failure.
    pub fn with_max_retries(mut self, max_retries: u32) -> Self {
        self.max_retries = Some(max_retries);
        self
    }
}

/// Why a pipeline submission was refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PipelineError {
    /// The pipeline has been closed.
    Closed,
    /// The pipeline reached `max_queued`.
    Full,
    /// A caller-supplied sequence id was not strictly greater than the last submitted sequence id.
    OutOfOrder,
}

impl fmt::Display for PipelineError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Closed => f.write_str("pipeline closed"),
            Self::Full => f.write_str("pipeline queue full"),
            Self::OutOfOrder => f.write_str("sequence id must be strictly increasing"),
        }
    }
}

impl std::error::Error for PipelineError {}

/// Point-in-time counters for a [`KeyedPipeline`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub struct PipelineStats {
    pub submitted: u64,
    pub succeeded: u64,
    pub retried: u64,
    pub failed: u64,
    pub queued: usize,
    pub in_flight: usize,
    pub completed_through: u64,
}

struct QueuedItem<M> {
    seq: u64,
    message: M,
    attempts: u32,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SlotStatus {
    Idle,
    Ready,
    InFlight,
    Backoff,
}

struct KeySlot<K, M> {
    key: K,
    queue: VecDeque<QueuedItem<M>>,
    status: SlotStatus,
}

struct State<K, M> {
    key_to_slot: BTreeMap<K, usize>,
    slots: Vec<Option<KeySlot<K, M>>>,
    free_slots: Vec<usize>,
    free_queues: Vec<VecDeque<QueuedItem<M>>>,
    ready: VecDeque<usize>,
    backoff: BinaryHeap<Reverse<(Instant, usize)>>,
    /// Strictly increasing `(seq, completed)` sliding window for O(1) watermark advancement.
    pending: VecDeque<(u64, bool)>,
    in_flight: usize,
    last_seq: u64,
    watermark: u64,
    queued_total: usize,
    submitted: u64,
    succeeded: u64,
    retried: u64,
    failed: u64,
    closed: bool,
}

impl<K: Ord + Clone, M> State<K, M> {
    fn new() -> Self {
        Self {
            key_to_slot: BTreeMap::new(),
            slots: Vec::new(),
            free_slots: Vec::new(),
            free_queues: Vec::new(),
            ready: VecDeque::new(),
            backoff: BinaryHeap::new(),
            pending: VecDeque::new(),
            in_flight: 0,
            last_seq: 0,
            watermark: 0,
            queued_total: 0,
            submitted: 0,
            succeeded: 0,
            retried: 0,
            failed: 0,
            closed: false,
        }
    }

    fn push_item(&mut self, seq: u64, key: K, message: M) {
        self.queued_total += 1;
        self.submitted += 1;
        self.pending.push_back((seq, false));
        let slot_id = if let Some(&id) = self.key_to_slot.get(&key) {
            id
        } else {
            let mut queue = self.free_queues.pop().unwrap_or_default();
            queue.clear();
            let slot = KeySlot { key: key.clone(), queue, status: SlotStatus::Idle };
            let id = if let Some(reused) = self.free_slots.pop() {
                self.slots[reused] = Some(slot);
                reused
            } else {
                let id = self.slots.len();
                self.slots.push(Some(slot));
                id
            };
            self.key_to_slot.insert(key, id);
            id
        };
        let slot = self.slots[slot_id].as_mut().expect("active key slot");
        slot.queue.push_back(QueuedItem { seq, message, attempts: 0 });
        if slot.status == SlotStatus::Idle {
            slot.status = SlotStatus::Ready;
            self.ready.push_back(slot_id);
        }
    }

    fn release_if_empty(&mut self, slot_id: usize) {
        let is_empty = self.slots[slot_id].as_ref().is_some_and(|s| s.queue.is_empty());
        if !is_empty {
            return;
        }
        if let Some(slot) = self.slots[slot_id].take() {
            self.key_to_slot.remove(&slot.key);
            self.free_slots.push(slot_id);
            if self.free_queues.len() < 128 {
                self.free_queues.push(slot.queue);
            }
        }
    }

    fn complete_seq(&mut self, seq: u64) -> Option<u64> {
        if let Ok(idx) = self.pending.binary_search_by_key(&seq, |&(s, _)| s) {
            self.pending[idx].1 = true;
        }
        let prev = self.watermark;
        while let Some(&(s, true)) = self.pending.front() {
            self.pending.pop_front();
            self.watermark = s;
        }
        (self.watermark != prev).then_some(self.watermark)
    }
}

struct Inner<K, M> {
    cfg: PipelineConfig,
    state: Mutex<State<K, M>>,
    watermark: AtomicU64,
    watermark_tx: watch::Sender<u64>,
    closed: AtomicBool,
    wake_driver: Notify,
    wake_space: Notify,
    task: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

struct Owner<K, M>(Arc<Inner<K, M>>);

impl<K, M> Drop for Owner<K, M> {
    fn drop(&mut self) {
        self.0.close();
    }
}

impl<K, M> Inner<K, M> {
    fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.state.lock().closed = true;
        self.wake_driver.notify_waiters();
        self.wake_space.notify_waiters();
        let _ = self.watermark_tx.send(self.watermark.load(Ordering::Acquire));
        if let Some(task) = self.task.lock().take() {
            task.abort();
        }
    }
}

/// Per-key strict-FIFO bounded-window reliable sender.
///
/// Up to `cfg.window` distinct keys execute concurrently with zero cross-key head-of-line blocking,
/// while items for the same key execute strictly in FIFO submission order with per-key bounded
/// exponential backoff on transient failures. [`completed_through`](Self::completed_through) tracks
/// the monotonic out-of-order completion watermark across all submitted sequence IDs.
pub struct KeyedPipeline<K, P: WireProtocol> {
    owner: Arc<Owner<K, P::Message>>,
    _protocol: PhantomData<fn() -> P>,
}

impl<K, P: WireProtocol> Clone for KeyedPipeline<K, P> {
    fn clone(&self) -> Self {
        Self { owner: self.owner.clone(), _protocol: PhantomData }
    }
}

impl<K, P: WireProtocol> fmt::Debug for KeyedPipeline<K, P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KeyedPipeline")
            .field("completed_through", &self.owner.0.watermark.load(Ordering::Acquire))
            .field("closed", &self.owner.0.closed.load(Ordering::Acquire))
            .finish()
    }
}

impl<K, P: WireProtocol> KeyedPipeline<K, P>
where
    K: Ord + Clone + Send + Sync + 'static,
    P::Message: Clone + Send + 'static,
    P::Reply: Send + 'static,
{
    /// Creates a pipeline targeting a [`KeyedRefs<P>`] table using empty init args for new keys.
    pub fn new(refs: KeyedRefs<P>, cfg: PipelineConfig) -> Self
    where
        K: AsRef<str>,
    {
        Self::for_keyed(refs, |_| Bytes::new(), cfg)
    }

    /// Creates a pipeline targeting a [`KeyedRefs<P>`] table with per-key init bytes.
    pub fn for_keyed<F>(refs: KeyedRefs<P>, init_args: F, cfg: PipelineConfig) -> Self
    where
        K: AsRef<str>,
        F: Fn(&K) -> Bytes + Send + Sync + 'static,
    {
        let init_args = Arc::new(init_args);
        let timeout = cfg.attempt_timeout;
        Self::with_sender(
            move |key: K, msg: P::Message| {
                let target = refs.get(key.as_ref(), init_args(&key));
                async move {
                    match timeout {
                        Some(within) => target.request_within(msg, within).await,
                        None => target.request(msg).await,
                    }
                }
            },
            cfg,
        )
    }

    /// Creates a pipeline targeting a multi-replica [`ServiceRef<P>`] using keyed rendezvous routing.
    pub fn for_service(service: ServiceRef<P>, cfg: PipelineConfig) -> Self
    where
        K: AsRef<str>,
    {
        let timeout = cfg.attempt_timeout;
        Self::with_sender(
            move |key: K, msg: P::Message| {
                let service = service.clone();
                async move {
                    match timeout {
                        Some(within) => service.request_for_within(key.as_ref(), msg, within).await,
                        None => service.request_for(key.as_ref(), msg).await,
                    }
                }
            },
            cfg,
        )
    }

    /// Creates a pipeline backed by a custom async per-key sender function.
    pub fn with_sender<F, Fut>(sender: F, mut cfg: PipelineConfig) -> Self
    where
        F: Fn(K, P::Message) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<P::Reply, ClusterError>> + Send + 'static,
    {
        cfg.window = cfg.window.max(1);
        cfg.max_queued = cfg.max_queued.max(1);
        let (watermark_tx, _) = watch::channel(0u64);
        let inner = Arc::new(Inner {
            cfg,
            state: Mutex::new(State::new()),
            watermark: AtomicU64::new(0),
            watermark_tx,
            closed: AtomicBool::new(false),
            wake_driver: Notify::new(),
            wake_space: Notify::new(),
            task: Mutex::new(None),
        });
        let driver = tokio::spawn(drive(inner.clone(), sender));
        *inner.task.lock() = Some(driver);
        Self { owner: Arc::new(Owner(inner)), _protocol: PhantomData }
    }

    fn inner(&self) -> &Inner<K, P::Message> {
        &self.owner.0
    }

    /// Non-blocking submission that auto-assigns the next monotonic sequence ID.
    pub fn try_submit(&self, key: K, message: P::Message) -> Result<u64, PipelineError> {
        let mut st = self.inner().state.lock();
        if st.closed {
            return Err(PipelineError::Closed);
        }
        if st.queued_total >= self.inner().cfg.max_queued {
            return Err(PipelineError::Full);
        }
        let seq = st.last_seq.saturating_add(1);
        st.last_seq = seq;
        st.push_item(seq, key, message);
        drop(st);
        self.inner().wake_driver.notify_one();
        Ok(seq)
    }

    /// Submits an item, waiting if the pipeline is at `max_queued`, and returns its assigned sequence ID.
    pub async fn submit(&self, key: K, message: P::Message) -> Result<u64, PipelineError> {
        // Fast path: avoid registering a Notify waiter when queue has capacity.
        let (key, message) = {
            let mut st = self.inner().state.lock();
            if st.closed {
                return Err(PipelineError::Closed);
            }
            if st.queued_total < self.inner().cfg.max_queued {
                let seq = st.last_seq.saturating_add(1);
                st.last_seq = seq;
                st.push_item(seq, key, message);
                drop(st);
                self.inner().wake_driver.notify_one();
                return Ok(seq);
            }
            (key, message)
        };
        loop {
            let notified = self.inner().wake_space.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let mut st = self.inner().state.lock();
                if st.closed {
                    return Err(PipelineError::Closed);
                }
                if st.queued_total < self.inner().cfg.max_queued {
                    let seq = st.last_seq.saturating_add(1);
                    st.last_seq = seq;
                    st.push_item(seq, key, message);
                    drop(st);
                    self.inner().wake_driver.notify_one();
                    return Ok(seq);
                }
            }
            notified.await;
        }
    }

    /// Submits an item with an explicit strictly-increasing caller-supplied sequence ID (such as a WAL LSN).
    pub async fn submit_seq(&self, seq: u64, key: K, message: P::Message) -> Result<(), PipelineError> {
        let (key, message) = {
            let mut st = self.inner().state.lock();
            if st.closed {
                return Err(PipelineError::Closed);
            }
            if seq == 0 || seq <= st.last_seq {
                return Err(PipelineError::OutOfOrder);
            }
            if st.queued_total < self.inner().cfg.max_queued {
                st.last_seq = seq;
                st.push_item(seq, key, message);
                drop(st);
                self.inner().wake_driver.notify_one();
                return Ok(());
            }
            (key, message)
        };
        loop {
            let notified = self.inner().wake_space.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let mut st = self.inner().state.lock();
                if st.closed {
                    return Err(PipelineError::Closed);
                }
                if seq == 0 || seq <= st.last_seq {
                    return Err(PipelineError::OutOfOrder);
                }
                if st.queued_total < self.inner().cfg.max_queued {
                    st.last_seq = seq;
                    st.push_item(seq, key, message);
                    drop(st);
                    self.inner().wake_driver.notify_one();
                    return Ok(());
                }
            }
            notified.await;
        }
    }

    /// Monotonic out-of-order completion watermark: every submitted sequence ID `<= completed_through()` has finished.
    pub fn completed_through(&self) -> u64 {
        self.inner().watermark.load(Ordering::Acquire)
    }

    /// Waits until [`completed_through`](Self::completed_through) reaches at least `target`, or until the pipeline closes.
    pub async fn wait_through(&self, target: u64) -> u64 {
        let cur = self.completed_through();
        if cur >= target || self.inner().closed.load(Ordering::Acquire) {
            return cur;
        }
        let mut rx = self.inner().watermark_tx.subscribe();
        let mut cur = *rx.borrow_and_update();
        while cur < target && !self.inner().closed.load(Ordering::Acquire) {
            if rx.changed().await.is_err() {
                break;
            }
            cur = *rx.borrow_and_update();
        }
        self.completed_through()
    }

    /// Waits until all items submitted so far have completed, returning the resulting watermark.
    pub async fn flush(&self) -> u64 {
        let target = self.inner().state.lock().last_seq;
        self.wait_through(target).await
    }

    /// Point-in-time pipeline statistics.
    pub fn stats(&self) -> PipelineStats {
        let st = self.inner().state.lock();
        PipelineStats {
            submitted: st.submitted,
            succeeded: st.succeeded,
            retried: st.retried,
            failed: st.failed,
            queued: st.queued_total,
            in_flight: st.in_flight,
            completed_through: st.watermark,
        }
    }

    /// Whether [`close`](Self::close) has been called.
    pub fn is_closed(&self) -> bool {
        self.inner().closed.load(Ordering::Acquire)
    }

    /// Stops the pipeline and wakes any waiters.
    pub fn close(&self) {
        self.inner().close();
    }
}

struct WakeState {
    words: Box<[AtomicU64]>,
    driver_waker: Mutex<Option<Waker>>,
}

struct SlotWake {
    shared: Arc<WakeState>,
    word: usize,
    bit: u64,
}

impl Wake for SlotWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let prev = self.shared.words[self.word].fetch_or(self.bit, Ordering::SeqCst);
        if prev & self.bit == 0
            && let Some(w) = self.shared.driver_waker.lock().as_ref()
        {
            w.wake_by_ref();
        }
    }
}

async fn drive<K, M, R, F, Fut>(inner: Arc<Inner<K, M>>, sender: F)
where
    K: Ord + Clone + Send + Sync + 'static,
    M: Clone + Send + 'static,
    R: Send + 'static,
    F: Fn(K, M) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<R, ClusterError>> + Send + 'static,
{
    let window = inner.cfg.window;
    let word_count = window.div_ceil(64).max(1);
    let wake_state = Arc::new(WakeState {
        words: (0..word_count).map(|_| AtomicU64::new(0)).collect(),
        driver_waker: Mutex::new(None),
    });
    let wakers: Vec<Waker> = (0..window)
        .map(|slot| {
            Waker::from(Arc::new(SlotWake { shared: wake_state.clone(), word: slot / 64, bit: 1u64 << (slot % 64) }))
        })
        .collect();

    let mut active: Vec<Option<(usize, Pin<Box<Fut>>)>> = (0..window).map(|_| None).collect();
    let mut free_active: Vec<usize> = (0..window).rev().collect();
    let mut active_count: usize = 0;

    let mut completions: Vec<(usize, Result<R, ClusterError>)> = Vec::with_capacity(window);
    let mut to_launch: Vec<(usize, K, M)> = Vec::with_capacity(window);
    let mut backoff_sleep: Option<(Instant, Pin<Box<tokio::time::Sleep>>)> = None;
    let mut sync_streak: usize = 0;

    loop {
        let mut new_wm = None;
        let mut freed_count = 0usize;
        let next_backoff = {
            let mut st = inner.state.lock();
            if st.closed {
                return;
            }
            let mut now_cached: Option<Instant> = None;
            // Apply all completions collected in the previous pass in one lock acquisition.
            for (slot_id, outcome) in completions.drain(..) {
                st.in_flight = st.in_flight.saturating_sub(1);
                match outcome {
                    Ok(_) => {
                        let popped = st.slots[slot_id].as_mut().and_then(|s| {
                            let item = s.queue.pop_front()?;
                            let has_more = !s.queue.is_empty();
                            s.status = if has_more { SlotStatus::Ready } else { SlotStatus::Idle };
                            Some((item.seq, has_more))
                        });
                        if let Some((seq, has_more)) = popped {
                            st.queued_total = st.queued_total.saturating_sub(1);
                            st.succeeded += 1;
                            freed_count += 1;
                            if let Some(wm) = st.complete_seq(seq) {
                                new_wm = Some(wm);
                            }
                            if has_more {
                                st.ready.push_back(slot_id);
                            } else {
                                st.release_if_empty(slot_id);
                            }
                        }
                    }
                    Err(err) => {
                        let transient = matches!(err.retry(), Retry::Later | Retry::Resolve);
                        let retry_attempts = st.slots[slot_id].as_mut().and_then(|s| {
                            let item = s.queue.front_mut()?;
                            item.attempts = item.attempts.saturating_add(1);
                            (transient && inner.cfg.max_retries.is_none_or(|max| item.attempts <= max))
                                .then_some(item.attempts)
                        });
                        if let Some(attempts) = retry_attempts {
                            st.retried += 1;
                            let delay = inner.cfg.backoff.delay(attempts);
                            let now = *now_cached.get_or_insert_with(Instant::now);
                            if let Some(slot) = st.slots[slot_id].as_mut() {
                                slot.status = SlotStatus::Backoff;
                            }
                            st.backoff.push(Reverse((now + delay, slot_id)));
                        } else {
                            let popped = st.slots[slot_id].as_mut().and_then(|s| {
                                let item = s.queue.pop_front()?;
                                let has_more = !s.queue.is_empty();
                                s.status = if has_more { SlotStatus::Ready } else { SlotStatus::Idle };
                                Some((item.seq, has_more))
                            });
                            if let Some((seq, has_more)) = popped {
                                st.queued_total = st.queued_total.saturating_sub(1);
                                st.failed += 1;
                                freed_count += 1;
                                if let Some(wm) = st.complete_seq(seq) {
                                    new_wm = Some(wm);
                                }
                                if has_more {
                                    st.ready.push_back(slot_id);
                                } else {
                                    st.release_if_empty(slot_id);
                                }
                            }
                        }
                    }
                }
            }
            // Move keys whose per-key backoff expired back into ready.
            if !st.backoff.is_empty() {
                let now = *now_cached.get_or_insert_with(Instant::now);
                while let Some(&Reverse((until, _))) = st.backoff.peek() {
                    if until > now {
                        break;
                    }
                    let Reverse((_, slot_id)) = st.backoff.pop().expect("peeked");
                    if let Some(slot) = st.slots[slot_id].as_mut()
                        && slot.status == SlotStatus::Backoff
                        && !slot.queue.is_empty()
                    {
                        slot.status = SlotStatus::Ready;
                        st.ready.push_back(slot_id);
                    }
                }
            }
            // Dispatch up to `window` distinct keys concurrently.
            while st.in_flight < window {
                let Some(slot_id) = st.ready.pop_front() else { break };
                let Some(slot) = st.slots[slot_id].as_mut() else { continue };
                let Some(msg) = slot.queue.front().map(|item| item.message.clone()) else {
                    slot.status = SlotStatus::Idle;
                    st.release_if_empty(slot_id);
                    continue;
                };
                slot.status = SlotStatus::InFlight;
                let key = slot.key.clone();
                st.in_flight += 1;
                to_launch.push((slot_id, key, msg));
            }
            st.backoff.peek().map(|&Reverse((at, _))| at)
        };

        if freed_count == 1 {
            inner.wake_space.notify_one();
        } else if freed_count > 1 {
            inner.wake_space.notify_waiters();
        }
        if let Some(wm) = new_wm {
            inner.watermark.store(wm, Ordering::Release);
            let _ = inner.watermark_tx.send(wm);
        }

        // Launch newly dispatched futures and poll each once immediately.
        for (key_slot, key, msg) in to_launch.drain(..) {
            let active_idx = free_active.pop().expect("active slot available within window");
            wake_state.words[active_idx / 64].fetch_and(!(1u64 << (active_idx % 64)), Ordering::Relaxed);
            let mut fut = Box::pin(sender(key, msg));
            let mut cx = Context::from_waker(&wakers[active_idx]);
            match fut.as_mut().poll(&mut cx) {
                Poll::Ready(outcome) => {
                    free_active.push(active_idx);
                    completions.push((key_slot, outcome));
                }
                Poll::Pending => {
                    active[active_idx] = Some((key_slot, fut));
                    active_count += 1;
                }
            }
        }

        if !completions.is_empty() {
            sync_streak += 1;
            if sync_streak >= 64 {
                sync_streak = 0;
                tokio::task::yield_now().await;
            }
            continue;
        }
        sync_streak = 0;

        let wake = inner.wake_driver.notified();
        tokio::pin!(wake);
        wake.as_mut().enable();
        if inner.closed.load(Ordering::Acquire) {
            return;
        }

        std::future::poll_fn(|cx| {
            {
                let mut dw = wake_state.driver_waker.lock();
                if !dw.as_ref().is_some_and(|w| w.will_wake(cx.waker())) {
                    *dw = Some(cx.waker().clone());
                }
            }
            std::sync::atomic::fence(Ordering::SeqCst);
            if active_count > 0 {
                for w_idx in 0..wake_state.words.len() {
                    let mut mask = wake_state.words[w_idx].swap(0, Ordering::SeqCst);
                    while mask != 0 {
                        let b = mask.trailing_zeros() as usize;
                        mask &= mask - 1;
                        let idx = w_idx * 64 + b;
                        if let Some((key_slot, fut)) = active[idx].as_mut() {
                            let mut slot_cx = Context::from_waker(&wakers[idx]);
                            if let Poll::Ready(outcome) = fut.as_mut().poll(&mut slot_cx) {
                                let ks = *key_slot;
                                active[idx] = None;
                                free_active.push(idx);
                                active_count -= 1;
                                completions.push((ks, outcome));
                            }
                        }
                    }
                }
                if !completions.is_empty() {
                    return Poll::Ready(());
                }
            }
            if wake.as_mut().poll(cx).is_ready() {
                return Poll::Ready(());
            }
            if let Some(at) = next_backoff {
                let sleep = match &mut backoff_sleep {
                    Some((prev_at, sleep)) => {
                        if *prev_at != at {
                            *prev_at = at;
                            sleep.as_mut().reset(at);
                        }
                        sleep
                    }
                    slot @ None => &mut slot.insert((at, Box::pin(sleep_until(at)))).1,
                };
                if sleep.as_mut().poll(cx).is_ready() {
                    return Poll::Ready(());
                }
            }
            Poll::Pending
        })
        .await;
    }
}
