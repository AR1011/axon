//! Per-key strict-FIFO bounded-window reliable sender ([`KeyedPipeline`]) with zero cross-key
//! head-of-line blocking, per-key bounded exponential backoff, and monotonic out-of-order completion watermark.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;
use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use axon_net::Backoff;
use bytes::Bytes;
use parking_lot::Mutex;
use tokio::sync::{Notify, watch};
use tokio::task::JoinSet;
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

type SendFuture<R> = Pin<Box<dyn Future<Output = Result<R, ClusterError>> + Send>>;
type SenderFn<K, M, R> = Arc<dyn Fn(K, M) -> SendFuture<R> + Send + Sync>;

struct QueuedItem<M> {
    seq: u64,
    message: M,
    attempts: u32,
}

struct State<K, M> {
    queues: BTreeMap<K, VecDeque<QueuedItem<M>>>,
    ready: VecDeque<K>,
    ready_set: BTreeSet<K>,
    in_flight: BTreeSet<K>,
    backoff_until: BTreeMap<K, Instant>,
    /// All submitted sequence IDs not yet completed.
    pending_seqs: BTreeSet<u64>,
    /// Sequence IDs completed ahead of an earlier pending sequence ID.
    completed_seqs: BTreeSet<u64>,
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
            queues: BTreeMap::new(),
            ready: VecDeque::new(),
            ready_set: BTreeSet::new(),
            in_flight: BTreeSet::new(),
            backoff_until: BTreeMap::new(),
            pending_seqs: BTreeSet::new(),
            completed_seqs: BTreeSet::new(),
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

    fn enqueue_ready(&mut self, key: &K) {
        if !self.in_flight.contains(key)
            && !self.backoff_until.contains_key(key)
            && self.queues.get(key).is_some_and(|q| !q.is_empty())
            && self.ready_set.insert(key.clone())
        {
            self.ready.push_back(key.clone());
        }
    }

    fn complete_seq(&mut self, seq: u64) -> Option<u64> {
        self.pending_seqs.remove(&seq);
        self.completed_seqs.insert(seq);
        let ceiling = self.pending_seqs.first().copied();
        let prev = self.watermark;
        while let Some(&first) = self.completed_seqs.first() {
            if ceiling.is_some_and(|min_p| first >= min_p) {
                break;
            }
            self.completed_seqs.pop_first();
            self.watermark = self.watermark.max(first);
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
                Box::pin(async move {
                    match timeout {
                        Some(within) => target.request_within(msg, within).await,
                        None => target.request(msg).await,
                    }
                })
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
                Box::pin(async move {
                    match timeout {
                        Some(within) => service.request_for_within(key.as_ref(), msg, within).await,
                        None => service.request_for(key.as_ref(), msg).await,
                    }
                })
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
        let sender_fn: SenderFn<K, P::Message, P::Reply> = Arc::new(move |k, m| Box::pin(sender(k, m)));
        let driver = tokio::spawn(drive(inner.clone(), sender_fn));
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
        Self::push_locked(&mut st, seq, key, message);
        drop(st);
        self.inner().wake_driver.notify_one();
        Ok(seq)
    }

    /// Submits an item, waiting if the pipeline is at `max_queued`, and returns its assigned sequence ID.
    pub async fn submit(&self, key: K, message: P::Message) -> Result<u64, PipelineError> {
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
                    Self::push_locked(&mut st, seq, key, message);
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
                    Self::push_locked(&mut st, seq, key, message);
                    drop(st);
                    self.inner().wake_driver.notify_one();
                    return Ok(());
                }
            }
            notified.await;
        }
    }

    fn push_locked(st: &mut State<K, P::Message>, seq: u64, key: K, message: P::Message) {
        st.queued_total += 1;
        st.submitted += 1;
        st.pending_seqs.insert(seq);
        st.queues.entry(key.clone()).or_default().push_back(QueuedItem { seq, message, attempts: 0 });
        st.enqueue_ready(&key);
    }

    /// Monotonic out-of-order completion watermark: every submitted sequence ID `<= completed_through()` has finished.
    pub fn completed_through(&self) -> u64 {
        self.inner().watermark.load(Ordering::Acquire)
    }

    /// Waits until [`completed_through`](Self::completed_through) reaches at least `target`, or until the pipeline closes.
    pub async fn wait_through(&self, target: u64) -> u64 {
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
            in_flight: st.in_flight.len(),
            completed_through: st.watermark,
        }
    }

    /// Stops the pipeline and wakes any waiters.
    pub fn close(&self) {
        self.inner().close();
    }
}

async fn drive<K, M, R>(inner: Arc<Inner<K, M>>, sender: SenderFn<K, M, R>)
where
    K: Ord + Clone + Send + Sync + 'static,
    M: Clone + Send + 'static,
    R: Send + 'static,
{
    let mut running: JoinSet<(K, Result<R, ClusterError>)> = JoinSet::new();
    loop {
        let next_backoff = {
            let mut st = inner.state.lock();
            if st.closed {
                running.abort_all();
                return;
            }
            let now = Instant::now();
            // Move keys whose per-key backoff expired back into ready.
            let mut expired = Vec::new();
            let mut earliest: Option<Instant> = None;
            for (k, &until) in &st.backoff_until {
                if until <= now {
                    expired.push(k.clone());
                } else {
                    earliest = Some(earliest.map_or(until, |e| e.min(until)));
                }
            }
            for k in expired {
                st.backoff_until.remove(&k);
                st.enqueue_ready(&k);
            }
            // Dispatch up to `cfg.window` distinct keys concurrently.
            while st.in_flight.len() < inner.cfg.window {
                let Some(key) = st.ready.pop_front() else { break };
                st.ready_set.remove(&key);
                let Some(msg) = st.queues.get(&key).and_then(|q| q.front()).map(|item| item.message.clone()) else {
                    continue;
                };
                st.in_flight.insert(key.clone());
                let f = sender(key.clone(), msg);
                running.spawn(async move { (key, f.await) });
            }
            earliest
        };

        let wake = inner.wake_driver.notified();
        tokio::pin!(wake);
        wake.as_mut().enable();
        if inner.closed.load(Ordering::Acquire) {
            running.abort_all();
            return;
        }

        let finished = match (running.is_empty(), next_backoff) {
            (false, Some(at)) => tokio::select! {
                done = running.join_next() => done,
                () = wake => None,
                () = sleep_until(at) => None,
            },
            (false, None) => tokio::select! {
                done = running.join_next() => done,
                () = wake => None,
            },
            (true, Some(at)) => tokio::select! {
                () = wake => None,
                () = sleep_until(at) => None,
            },
            (true, None) => {
                wake.await;
                None
            }
        };

        if let Some(Ok((key, outcome))) = finished {
            let mut new_wm = None;
            let mut freed_space = false;
            {
                let mut st = inner.state.lock();
                st.in_flight.remove(&key);
                match outcome {
                    Ok(_) => {
                        let popped = st.queues.get_mut(&key).and_then(|q| {
                            let item = q.pop_front()?;
                            Some((item.seq, q.is_empty()))
                        });
                        if let Some((seq, empty)) = popped {
                            if empty {
                                st.queues.remove(&key);
                            }
                            st.queued_total = st.queued_total.saturating_sub(1);
                            st.succeeded += 1;
                            freed_space = true;
                            new_wm = st.complete_seq(seq);
                        }
                        st.enqueue_ready(&key);
                    }
                    Err(err) => {
                        let transient = matches!(err.retry(), Retry::Later | Retry::Resolve);
                        let retry_attempts = st.queues.get_mut(&key).and_then(|q| {
                            let item = q.front_mut()?;
                            item.attempts = item.attempts.saturating_add(1);
                            (transient && inner.cfg.max_retries.is_none_or(|max| item.attempts <= max))
                                .then_some(item.attempts)
                        });
                        if let Some(attempts) = retry_attempts {
                            st.retried += 1;
                            let delay = inner.cfg.backoff.delay(attempts);
                            st.backoff_until.insert(key, Instant::now() + delay);
                        } else {
                            let popped = st.queues.get_mut(&key).and_then(|q| {
                                let item = q.pop_front()?;
                                Some((item.seq, q.is_empty()))
                            });
                            if let Some((seq, empty)) = popped {
                                if empty {
                                    st.queues.remove(&key);
                                }
                                st.queued_total = st.queued_total.saturating_sub(1);
                                st.failed += 1;
                                freed_space = true;
                                new_wm = st.complete_seq(seq);
                            }
                            st.enqueue_ready(&key);
                        }
                    }
                }
            }
            if freed_space {
                inner.wake_space.notify_one();
            }
            if let Some(wm) = new_wm {
                inner.watermark.store(wm, Ordering::Release);
                let _ = inner.watermark_tx.send(wm);
            }
        }
    }
}
