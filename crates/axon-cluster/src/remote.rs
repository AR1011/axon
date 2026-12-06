use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};
use std::task::{Context, Poll};
use std::time::Duration;

use axon::trace::random_u64;
use axon_net::{Backoff, SubmitReason};
use bytes::Bytes;
use parking_lot::{Mutex, RwLock};
use tokio::time::{Instant, sleep_until, timeout_at};

use crate::engine::{Engine, FastRequest, LONGEST, LinkCache, Parts, StartRequestFast, Target, TryTellFast};
use crate::placement::Strategy;
use crate::wire::{REQUEST, SEND, WireProtocol};
use crate::{CallError, Cluster, ClusterError, Placement, Rejection, Retry, WeakCluster};

pub(crate) type ScopedFut<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
type SlowTellFut<'a> = ScopedFut<'a, (Arc<str>, Result<(), ClusterError>)>;
type SlowScatterFut<'a, R> = ScopedFut<'a, (usize, Result<R, ClusterError>)>;

/// Polls up to `concurrency` boxed futures at a time in one task and returns results in exact input order.
pub(crate) struct BoundedConcurrent<'a, T> {
    pending: Vec<(usize, ScopedFut<'a, T>)>,
    active: Vec<(usize, ScopedFut<'a, T>)>,
    results: Vec<Option<T>>,
    concurrency: usize,
}

impl<'a, T> BoundedConcurrent<'a, T> {
    pub(crate) fn new(futures: Vec<ScopedFut<'a, T>>, concurrency: usize) -> Self {
        let len = futures.len();
        let concurrency = concurrency.max(1);
        let mut results = Vec::with_capacity(len);
        results.resize_with(len, || None);
        if len <= concurrency {
            let active = futures.into_iter().enumerate().collect();
            return Self { pending: Vec::new(), active, results, concurrency };
        }
        let mut pending: Vec<_> = futures.into_iter().enumerate().collect();
        pending.reverse();
        let mut this = Self { pending, active: Vec::with_capacity(concurrency), results, concurrency };
        this.fill();
        this
    }

    fn fill(&mut self) {
        while self.active.len() < self.concurrency {
            let Some(next) = self.pending.pop() else { break };
            self.active.push(next);
        }
    }
}

impl<T: Unpin> Future for BoundedConcurrent<'_, T> {
    type Output = Vec<T>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        loop {
            let mut progressed = false;
            let mut i = 0;
            while i < this.active.len() {
                match this.active[i].1.as_mut().poll(cx) {
                    Poll::Ready(out) => {
                        let (idx, _) = this.active.swap_remove(i);
                        this.results[idx] = Some(out);
                        progressed = true;
                    }
                    Poll::Pending => i += 1,
                }
            }
            this.fill();
            if this.active.is_empty() && this.pending.is_empty() {
                let out = this.results.drain(..).map(|slot| slot.expect("all futures completed")).collect();
                return Poll::Ready(out);
            }
            if !progressed {
                return Poll::Pending;
            }
        }
    }
}

/// Decision returned by a retry predicate passed to [`NamedRef::request_until_with`] or
/// [`KeyedRef::request_until_with`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetryAction {
    /// Stop retrying and return the error immediately.
    Stop,
    /// Back off and retry against the current target until the deadline.
    Retry,
    /// Drop the cached target (and route cache entry), back off, re-resolve, and retry until the deadline.
    ReResolve,
}

impl RetryAction {
    /// Default classification matching [`ClusterError::retry`].
    pub fn from_error(error: &ClusterError) -> Self {
        match error.retry() {
            Retry::Later => Self::Retry,
            Retry::Resolve => Self::ReResolve,
            Retry::IfIdempotent | Retry::Never => Self::Stop,
        }
    }
}

/// A typed reference to one endpoint on one boot of one node. It never retargets: after the
/// actor or the node is gone, calls fail and the holder resolves again.
pub struct RemoteRef<P> {
    engine: Arc<Engine>,
    target: Target,
    cached: LinkCache,
    local: bool,
    epoch: Option<u64>,
    protocol: PhantomData<fn() -> P>,
}

impl<P> Clone for RemoteRef<P> {
    fn clone(&self) -> Self {
        Self {
            engine: self.engine.clone(),
            target: self.target.clone(),
            cached: self.cached.clone(),
            local: self.local,
            epoch: self.epoch,
            protocol: PhantomData,
        }
    }
}

impl<P> std::fmt::Debug for RemoteRef<P> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "RemoteRef({}#{})", self.target.node, self.target.endpoint)
    }
}

impl<P: WireProtocol> RemoteRef<P> {
    /// `target` takes `P`: `Route::target` checked it.
    pub(crate) fn new(engine: Arc<Engine>, target: Target, epoch: Option<u64>) -> Self {
        if !P::NAME.is_empty() {
            engine.meters.register_protocol_name(P::ID, P::NAME);
        }
        let local = engine.is_local(&target);
        Self { engine, target, cached: LinkCache::default(), local, epoch, protocol: PhantomData }
    }

    pub(crate) fn target(&self) -> &Target {
        &self.target
    }

    pub fn node(&self) -> &str {
        &self.target.node
    }

    pub fn node_incarnation(&self) -> u128 {
        self.target.incarnation
    }

    /// The ownership epoch of a strictly-owned keyed actor: a fencing token for its effects.
    pub fn epoch(&self) -> Option<u64> {
        self.epoch
    }

    /// Fire and forget: returns once the local outbox has the message.
    pub async fn tell(&self, message: P::Message) -> Result<(), CallError> {
        self.engine.tell_cached(&self.target, &self.cached, self.local, P::encode(message)?).await
    }

    /// Returns once the destination mailbox admitted the message. A full one refuses it at once with
    /// `Rejected(Full)` rather than waiting, which would hold back every later call to that node.
    pub async fn send(&self, message: P::Message) -> Result<(), CallError> {
        self.engine.call_fast(&self.target, &self.cached, self.local, SEND, P::encode(message)?, None).await.map(drop)
    }

    pub async fn request(&self, message: P::Message) -> Result<P::Reply, CallError> {
        let body =
            self.engine.call_fast(&self.target, &self.cached, self.local, REQUEST, P::encode(message)?, None).await?;
        P::decode_reply(body.ok_or(CallError::NoReply)?)
    }

    /// A request given `within` instead of `request_timeout`, which travels with it: the far node drops it unrun if it
    /// comes in past that deadline, as that node reads it, and counts it in `inbound_expired`. After the deadline the
    /// caller gets `Timeout`, and the handler's [`Reply::is_abandoned`](crate::Reply::is_abandoned) turns true.
    pub async fn request_within(&self, message: P::Message, within: Duration) -> Result<P::Reply, CallError> {
        let body = self
            .engine
            .call_fast(&self.target, &self.cached, self.local, REQUEST, P::encode(message)?, Some(within))
            .await?;
        P::decode_reply(body.ok_or(CallError::NoReply)?)
    }

    /// Requests again after each error whose `retry()` is `Later`, waiting 10 ms, doubling to 100 ms, between tries,
    /// until `deadline`; then returns the last error. Any other error returns at once: after `Resolve` this reference
    /// cannot work, and a [`NamedRef`] or [`KeyedRef`] looks again. Each try is a
    /// [`request_within`](Self::request_within) of what is left, up to `request_timeout`, so the far node drops one that
    /// comes in past it. A request still out at `deadline` returns `Timeout`: it may have been handled. One not yet sent
    /// returns `NotSent(Deadline)`.
    pub async fn request_until(&self, message: P::Message, deadline: Instant) -> Result<P::Reply, CallError>
    where
        P::Message: Clone,
    {
        let message = &message;
        let again = |e: &CallError| e.retry() == Retry::Later;
        retry_until(deadline, again, || async move {
            let within = deadline.saturating_duration_since(Instant::now()).min(self.engine.cfg.request_timeout);
            self.request_within(message.clone(), within).await.map_err(Some)
        })
        .await
    }

    /// A reply larger than a frame, in parts: returns once the first part, or the end, has come, with the errors
    /// [`request`](Self::request) gives. Each wait for a part is bounded by `request_timeout`, after which the reader
    /// gets `Timeout` and the far side is stopped. The handler answers with [`Reply::send_parts`](crate::Reply::send_parts).
    pub async fn request_parts(&self, message: P::Message) -> Result<Parts<P>, CallError> {
        self.engine.call_parts(&self.target, P::encode(message)?, None).await
    }

    /// [`request_parts`](Self::request_parts) with the whole reply bounded by `within`, which travels as
    /// [`request_within`](Self::request_within)'s does.
    pub async fn request_parts_within(&self, message: P::Message, within: Duration) -> Result<Parts<P>, CallError> {
        self.engine.call_parts(&self.target, P::encode(message)?, Some(within)).await
    }

    /// A request larger than a frame: `message` as for [`request`](Self::request), then its body, the `parts` stream
    /// yields, each part at most the far session's `max_frame`. Parts are pulled only while the handler grants credit,
    /// so it holds at most 4 MiB and one part unread, and they go between the other frames of the session. Returns at
    /// the reply, which may come before the body ends: what is left is not sent. Each wait for credit is bounded by
    /// `request_timeout` (`Timeout`), and so is the reply after the handler last read a part, as the body's tail may
    /// still be on the wire when the stream ends; the stream's own waits are not bounded. An `Err` from the stream cuts
    /// the body and is returned, as is `NotSent(Oversized)` for a part too large; the handler reads `NoReply` either
    /// way. The handler takes the body with [`Reply::upload`](crate::Reply::upload). Nothing is resent: after
    /// `Timeout`, `OutcomeUnknown` or `NoReply`, make the stream again.
    pub async fn upload<S>(&self, message: P::Message, parts: S) -> Result<P::Reply, CallError>
    where
        S: axon::Stream<Item = Result<Bytes, CallError>>,
    {
        let body = self.engine.call_upload(&self.target, P::encode(message)?, parts).await?;
        P::decode_reply(body.ok_or(CallError::NoReply)?)
    }

    /// [`upload`](Self::upload) answered in parts, a two-way stream: the body goes from a task of its own while the
    /// reply is read, and is cut when the reply ends or the `Parts` is dropped. Returns at the first part of the reply,
    /// as [`request_parts`](Self::request_parts) does, within `request_timeout` of the call or of the handler's last
    /// read of the body; an `Err` from the stream ends the reply with it.
    pub async fn upload_parts<S>(&self, message: P::Message, parts: S) -> Result<Parts<P>, CallError>
    where
        S: axon::Stream<Item = Result<Bytes, CallError>> + Send + 'static,
    {
        self.engine.call_upload_parts(&self.target, P::encode(message)?, parts).await
    }
}

/// Tries `attempt` until it answers, fails with an error `again` does not take, or the next try would start past
/// `deadline`, pausing `REFUSED` between tries; then returns the last error. `Err(None)` is an attempt that reached the
/// deadline before it sent anything: it returns the error before it, or `NotSent(Deadline)`.
async fn retry_until<T, E: From<CallError>, F: Future<Output = Result<T, Option<E>>>>(
    deadline: Instant,
    again: impl Fn(&E) -> bool,
    mut attempt: impl FnMut() -> F,
) -> Result<T, E> {
    let (mut failures, mut last) = (0, None);
    loop {
        let error = match attempt().await {
            Ok(answer) => return Ok(answer),
            Err(None) => return Err(last.unwrap_or_else(|| CallError::NotSent(SubmitReason::Deadline).into())),
            Err(Some(e)) if again(&e) => e,
            Err(Some(e)) => return Err(e),
        };
        failures += 1;
        let next = Instant::now() + REFUSED.delay(failures);
        if next >= deadline {
            return Err(error);
        }
        last = Some(error);
        sleep_until(next).await;
    }
}

/// A reference that follows a key: the one actor of a kind for that key, wherever it runs, from
/// [`Cluster::keyed`](crate::Cluster::keyed). The first call asks the owner with `get_or_spawn` and
/// keeps the [`RemoteRef`]; a call that fails with [`Retry::Resolve`] drops it, and the next call asks
/// again. Nothing is resent but by [`request_until`](Self::request_until). Clones share the kept reference.
pub struct KeyedRef<P>(Arc<Follow<P>>);

/// The [`KeyedRef`]s of one kind, kept by key so each key's owner is asked once, from
/// [`Cluster::keyed_refs`](crate::Cluster::keyed_refs). At most its bound are kept, in two halves: the keys got since
/// the young half last filled, and those got before that. When the young half fills it becomes the old one and the old
/// one goes, so the keys got last are always kept and nothing goes all at once. Clones share the table.
pub struct KeyedRefs<P>(Arc<Kept<P>>);

struct Kept<P> {
    cluster: WeakCluster,
    kind: String,
    placement: Placement,
    half: usize,
    /// The young half, then the old one.
    halves: Mutex<[BTreeMap<String, KeyedRef<P>>; 2]>,
}

impl<P: WireProtocol> KeyedRefs<P> {
    pub(crate) fn new(cluster: WeakCluster, kind: &str, placement: &Placement, max: usize) -> Self {
        let (kind, placement, half) = (kind.to_owned(), placement.clone(), (max / 2).max(1));
        Self(Arc::new(Kept { cluster, kind, placement, half, halves: Mutex::default() }))
    }

    /// The reference kept for `key`, or a new one kept from now on, which asks the owner on its first call. `args`
    /// serve only a new one's lookups: a key kept already keeps its first.
    pub fn get(&self, key: &str, args: Bytes) -> KeyedRef<P> {
        let kept = &self.0;
        let mut halves = kept.halves.lock();
        let [young, old] = &mut *halves;
        if let Some(found) = young.get(key) {
            return found.clone();
        }
        let (key, found) = old.remove_entry(key).unwrap_or_else(|| {
            (key.to_owned(), KeyedRef::new(kept.cluster.clone(), &kept.kind, key, args, &kept.placement))
        });
        young.insert(key, found.clone());
        if young.len() >= kept.half {
            let gone = std::mem::replace(old, std::mem::take(young));
            drop(halves);
            drop(gone);
        }
        found
    }

    /// Concurrently sends `message` to each `(key, init_bytes)` pair within one shared `within` deadline,
    /// returning `(key, result)` pairs in exact input order.
    pub async fn scatter_request<I, K>(
        &self,
        keys: I,
        message: P::Message,
        within: Duration,
    ) -> Vec<(String, Result<P::Reply, ClusterError>)>
    where
        I: IntoIterator<Item = (K, Bytes)>,
        K: Into<String>,
        P::Reply: Send + Unpin + 'static,
    {
        let items: Vec<(String, Bytes)> = keys.into_iter().map(|(k, b)| (k.into(), b)).collect();
        if items.is_empty() {
            return Vec::new();
        }
        let encoded = match P::encode(message) {
            Ok(bytes) => bytes,
            Err(err) => {
                return items.into_iter().map(|(k, _)| (k, Err(ClusterError::Call(err.clone())))).collect();
            }
        };
        let deadline = Instant::now() + within.min(LONGEST);
        let futures: Vec<ScopedFut<'_, _>> = items
            .into_iter()
            .map(|(key, init)| {
                let target = self.get(&key, init);
                let body = encoded.clone();
                Box::pin(async move {
                    let res = target.0.request_encoded_by(body, deadline).await;
                    (key, res)
                }) as ScopedFut<'_, _>
            })
            .collect();
        BoundedConcurrent::new(futures, 64).await
    }
}

impl<P> KeyedRefs<P> {
    fn len(&self) -> usize {
        self.0.halves.lock().iter().map(BTreeMap::len).sum()
    }
}

impl<P> Clone for KeyedRefs<P> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<P> std::fmt::Debug for KeyedRefs<P> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "KeyedRefs({}, {} kept)", self.0.kind, self.len())
    }
}

/// A reference that follows a published name, from [`Cluster::named`](crate::Cluster::named): the first call
/// resolves the name and keeps the [`RemoteRef`]; a call that fails with [`Retry::Resolve`] drops it, and the next
/// call resolves again. The lookup is [`Cluster::resolve`](crate::Cluster::resolve), so a node that cannot be asked
/// fails it until that node is marked unreachable; [`among`](Self::among) asks fewer nodes. Nothing is resent but by
/// [`request_until`](Self::request_until). Clones share the kept reference.
pub struct NamedRef<P>(Arc<Follow<P>>);

struct Follow<P> {
    cluster: WeakCluster,
    lookup: Lookup,
    answer_margin: Duration,
    current: Mutex<Option<Arc<RemoteRef<P>>>>,
}

enum Lookup {
    Key { kind: String, key: String, args: Bytes, placement: Placement },
    Name(String, Placement),
}

/// Between the tries of `request_until`.
const REFUSED: Backoff = Backoff { initial: Duration::from_millis(10), max: Duration::from_millis(100), jitter: 0.2 };

impl<P: WireProtocol> KeyedRef<P> {
    pub(crate) fn new(cluster: WeakCluster, kind: &str, key: &str, args: Bytes, placement: &Placement) -> Self {
        let (kind, key, placement) = (kind.to_owned(), key.to_owned(), placement.clone());
        Self(Follow::new(cluster, Lookup::Key { kind, key, args, placement }, Duration::ZERO))
    }

    /// Requires at least `margin` remaining before `deadline` to start another retry attempt in
    /// [`request_until`](Self::request_until) / [`request_until_with`](Self::request_until_with).
    pub fn with_answer_margin(self, margin: Duration) -> Self {
        let Lookup::Key { kind, key, args, placement } = &self.0.lookup else {
            unreachable!("a KeyedRef looks up a key")
        };
        Self(Follow::new(
            self.0.cluster.clone(),
            Lookup::Key { kind: kind.clone(), key: key.clone(), args: args.clone(), placement: placement.clone() },
            margin,
        ))
    }

    /// Sends `message` to the keyed actor if it is currently running, within `within`, without ever
    /// spawning a new actor on miss. Returns `Ok(None)` if the actor is not running.
    pub async fn request_if_running(
        &self,
        message: P::Message,
        within: Duration,
    ) -> Result<Option<P::Reply>, ClusterError> {
        let encoded = P::encode(message)?;
        let deadline = Instant::now() + within.min(LONGEST);
        // Fast path: try the cached RemoteRef first; on a Retry::Resolve failure (not delivered),
        // invalidate it and fall through to lookup-only `find_keyed`.
        let cached = self.0.current.lock().clone();
        if let Some(cached) = cached {
            let left = deadline.saturating_duration_since(Instant::now());
            let call_within = left.min(cached.engine.cfg.request_timeout);
            let res = match cached
                .engine
                .call_fast(&cached.target, &cached.cached, cached.local, REQUEST, encoded.clone(), Some(call_within))
                .await
            {
                Ok(body) => P::decode_reply(body.ok_or(CallError::NoReply)?),
                Err(err) => Err(err),
            };
            match self.0.settle(&cached, res) {
                Ok(reply) => return Ok(Some(reply)),
                Err(err) if err.retry() == Retry::Resolve => {}
                Err(err) => return Err(err),
            }
        }
        let cluster = self.0.cluster.upgrade().ok_or(ClusterError::Closed)?;
        let Lookup::Key { kind, key, placement, .. } = &self.0.lookup else {
            unreachable!("a KeyedRef looks up a key")
        };
        let found = timeout_at(deadline, cluster.find_keyed::<P>(kind, key, placement))
            .await
            .map_err(|_| ClusterError::Call(CallError::NotSent(SubmitReason::Deadline)))??;
        let Some(remote) = found else {
            return Ok(None);
        };
        let remote = Arc::new(remote);
        *self.0.current.lock() = Some(remote.clone());
        let left = deadline.saturating_duration_since(Instant::now());
        let call_within = left.min(remote.engine.cfg.request_timeout);
        let res = match remote
            .engine
            .call_fast(&remote.target, &remote.cached, remote.local, REQUEST, encoded, Some(call_within))
            .await
        {
            Ok(body) => P::decode_reply(body.ok_or(CallError::NoReply)?),
            Err(err) => Err(err),
        };
        match self.0.settle(&remote, res) {
            Ok(reply) => Ok(Some(reply)),
            Err(ClusterError::Call(CallError::Rejected(Rejection::UnknownActor | Rejection::Stopped))) => Ok(None),
            Err(err) => Err(err),
        }
    }
}

impl<P: WireProtocol> NamedRef<P> {
    pub(crate) fn new(cluster: WeakCluster, name: &str, among: &Placement) -> Self {
        Self(Follow::new(cluster, Lookup::Name(name.to_owned(), among.clone()), Duration::ZERO))
    }

    /// Looks the name up only on the nodes that carry every `required` label of `placement`, as
    /// [`Cluster::resolve_all_among`](crate::Cluster::resolve_all_among) does, each time it looks: a silent node it
    /// leaves out holds no call up. It keeps no reference found before. No I/O here.
    pub fn among(self, placement: &Placement) -> Self {
        let Lookup::Name(name, _) = &self.0.lookup else { unreachable!("a NamedRef looks up a name") };
        Self(Follow::new(self.0.cluster.clone(), Lookup::Name(name.clone(), placement.clone()), self.0.answer_margin))
    }

    /// Requires at least `margin` remaining before `deadline` to start another retry attempt in
    /// [`request_until`](Self::request_until) / [`request_until_with`](Self::request_until_with).
    pub fn with_answer_margin(self, margin: Duration) -> Self {
        let Lookup::Name(name, among) = &self.0.lookup else { unreachable!("a NamedRef looks up a name") };
        Self(Follow::new(self.0.cluster.clone(), Lookup::Name(name.clone(), among.clone()), margin))
    }
}

impl<P: WireProtocol> Follow<P> {
    fn new(cluster: WeakCluster, lookup: Lookup, answer_margin: Duration) -> Arc<Self> {
        Arc::new(Self { cluster, lookup, answer_margin, current: Mutex::new(None) })
    }

    fn invalidate(&self, failed_node: Option<&str>) {
        {
            let mut current = self.current.lock();
            let drop_it = match (failed_node, current.as_ref()) {
                (None, Some(_)) => true,
                (Some(node), Some(cur)) => cur.node() == node,
                (_, None) => false,
            };
            if drop_it {
                *current = None;
            }
        }
        if let Lookup::Name(name, _) = &self.lookup
            && let Some(cluster) = self.cluster.upgrade()
        {
            cluster.0.invalidate_route(failed_node, name);
        }
    }

    async fn request_encoded_by(&self, encoded: Bytes, deadline: Instant) -> Result<P::Reply, ClusterError> {
        let (remote, left) = self.remote_by(deadline).await?;
        let within = left.min(remote.engine.cfg.request_timeout);
        let res = match remote
            .engine
            .call_fast(&remote.target, &remote.cached, remote.local, REQUEST, encoded, Some(within))
            .await
        {
            Ok(body) => P::decode_reply(body.ok_or(CallError::NoReply)?),
            Err(e) => Err(e),
        };
        self.settle(&remote, res)
    }

    async fn remote(&self) -> Result<Arc<RemoteRef<P>>, ClusterError> {
        if let Some(remote) = self.current.lock().clone() {
            return Ok(remote);
        }
        let cluster = self.cluster.upgrade().ok_or(ClusterError::Closed)?;
        let remote = match &self.lookup {
            // `get_or_spawn` may have started the actor, but sent this call nothing.
            Lookup::Key { kind, key, args, placement } => {
                cluster.get_or_spawn(kind, key, args.clone(), placement).await.map_err(|e| match e {
                    ClusterError::Call(e) => e.of_lookup().into(),
                    e => e,
                })
            }
            Lookup::Name(name, among) => cluster.resolve_among(name, among).await,
        }?;
        let remote = Arc::new(remote);
        *self.current.lock() = Some(remote.clone());
        Ok(remote)
    }

    /// The reference, found by `deadline`, and what is left of it; else `NotSent(Deadline)`.
    async fn remote_by(&self, deadline: Instant) -> Result<(Arc<RemoteRef<P>>, Duration), ClusterError> {
        if let Some(remote) = self.current.lock().clone() {
            return Ok((remote, deadline.saturating_duration_since(Instant::now())));
        }
        let remote = timeout_at(deadline, self.remote())
            .await
            .map_err(|_| ClusterError::Call(CallError::NotSent(SubmitReason::Deadline)))??;
        Ok((remote, deadline.saturating_duration_since(Instant::now())))
    }

    fn settle<T>(&self, used: &RemoteRef<P>, result: Result<T, CallError>) -> Result<T, ClusterError> {
        if let Err(e) = &result
            && e.retry() == Retry::Resolve
        {
            // Only the reference that failed: a clone may already have found the next one.
            let mut current = self.current.lock();
            if current.as_ref().is_some_and(|c| c.target == used.target) {
                *current = None;
            }
        }
        result.map_err(ClusterError::Call)
    }
}

// Two names for one following reference, so each says what it follows and prints as itself.
macro_rules! follows {
    ($($t:ident),*) => {$(
        impl<P> Clone for $t<P> {
            fn clone(&self) -> Self {
                Self(self.0.clone())
            }
        }

        impl<P> std::fmt::Debug for $t<P> {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                match &self.0.lookup {
                    Lookup::Key { kind, key, .. } => write!(f, "{}({kind}/{key})", stringify!($t)),
                    Lookup::Name(name, _) => write!(f, "{}({name})", stringify!($t)),
                }
            }
        }

        impl<P: WireProtocol> $t<P> {
            /// The node of the reference it keeps: `None` before its first call, and after invalidation or a `Resolve` error.
            pub fn node(&self) -> Option<Arc<str>> {
                self.0.current.lock().as_ref().map(|r| r.target.node.clone())
            }

            /// The fencing epoch of the reference it keeps, when published with `publish_epoch` or strictly owned.
            pub fn epoch(&self) -> Option<u64> {
                self.0.current.lock().as_ref().and_then(|r| r.epoch())
            }

            /// The cached `(node, incarnation)` of the reference it keeps, or `None` if unresolved.
            /// Combine with [`View::is_boot_alive`](crate::View::is_boot_alive) to detect in-place
            /// restarts of the same node id immediately.
            pub fn target_boot(&self) -> Option<(Arc<str>, u128)> {
                self.0.current.lock().as_ref().map(|r| (r.target.node.clone(), r.node_incarnation()))
            }

            /// Drops the cached target (if `failed_node` is `None` or matches the cached node) and evicts its
            /// directory route cache entry so the next call re-resolves immediately.
            pub fn invalidate(&self, failed_node: Option<&str>) {
                self.0.invalidate(failed_node);
            }

            /// A far node never refuses a tell, but it says when the actor it went to is gone: the tells sent
            /// meanwhile go to dead letters, and the first after that fails with `Resolve`, so the call after it
            /// looks again.
            pub async fn tell(&self, message: P::Message) -> Result<(), ClusterError> {
                let remote = self.0.remote().await?;
                self.0.settle(&remote, remote.tell(message).await)
            }

            pub async fn send(&self, message: P::Message) -> Result<(), ClusterError> {
                let remote = self.0.remote().await?;
                self.0.settle(&remote, remote.send(message).await)
            }

            pub async fn request(&self, message: P::Message) -> Result<P::Reply, ClusterError> {
                let remote = self.0.remote().await?;
                self.0.settle(&remote, remote.request(message).await)
            }

            /// [`RemoteRef::request_within`], with `within` covering the lookup too, whose running out returns
            /// `NotSent(Deadline)`. Nothing is resent.
            pub async fn request_within(&self, message: P::Message, within: Duration) -> Result<P::Reply, ClusterError> {
                let (remote, left) = self.0.remote_by(Instant::now() + within.min(LONGEST)).await?;
                self.0.settle(&remote, remote.request_within(message, left).await)
            }

            /// [`RemoteRef::request_parts`], which settles on its first answer as `request` does.
            pub async fn request_parts(&self, message: P::Message) -> Result<Parts<P>, ClusterError> {
                let remote = self.0.remote().await?;
                self.0.settle(&remote, remote.request_parts(message).await)
            }

            /// [`RemoteRef::request_parts_within`], with `within` covering the lookup too, as
            /// [`request_within`](Self::request_within)'s does.
            pub async fn request_parts_within(&self, message: P::Message, within: Duration) -> Result<Parts<P>, ClusterError> {
                let (remote, left) = self.0.remote_by(Instant::now() + within.min(LONGEST)).await?;
                self.0.settle(&remote, remote.request_parts_within(message, left).await)
            }

            /// [`RemoteRef::upload`], which settles as `request` does. Nothing is resent.
            pub async fn upload<S>(&self, message: P::Message, parts: S) -> Result<P::Reply, ClusterError>
            where
                S: axon::Stream<Item = Result<Bytes, CallError>>,
            {
                let remote = self.0.remote().await?;
                self.0.settle(&remote, remote.upload(message, parts).await)
            }

            /// [`RemoteRef::upload_parts`], which settles on its first answer as `request` does.
            pub async fn upload_parts<S>(&self, message: P::Message, parts: S) -> Result<Parts<P>, ClusterError>
            where
                S: axon::Stream<Item = Result<Bytes, CallError>> + Send + 'static,
            {
                let remote = self.0.remote().await?;
                self.0.settle(&remote, remote.upload_parts(message, parts).await)
            }

            /// [`RemoteRef::request_until`], requesting again after `Resolve` too, which looks again first. Finding the
            /// target sends nothing, so its errors are tried again unless `Never`, and the last is returned as it came.
            /// A lookup still running at `deadline` returns the error before it, or `NotSent(Deadline)`.
            pub async fn request_until(&self, message: P::Message, deadline: Instant) -> Result<P::Reply, ClusterError>
            where
                P::Message: Clone,
            {
                self.request_until_with(message, deadline, RetryAction::from_error).await
            }

            /// Like [`request_until`](Self::request_until), letting `retry_policy` decide per error whether to
            /// [`RetryAction::Stop`], [`RetryAction::Retry`] against the current target, or [`RetryAction::ReResolve`]
            /// after invalidating the cached route.
            pub async fn request_until_with<F>(
                &self,
                message: P::Message,
                deadline: Instant,
                mut retry_policy: F,
            ) -> Result<P::Reply, ClusterError>
            where
                P::Message: Clone,
                F: FnMut(&ClusterError) -> RetryAction,
            {
                let follow = &self.0;
                let margin = follow.answer_margin;
                let (mut failures, mut last) = (0u32, None);
                let mut msg = Some(message);
                let mut encoded: Option<Bytes> = None;
                loop {
                    let now = Instant::now();
                    if deadline.saturating_duration_since(now) <= margin {
                        return Err(last.unwrap_or_else(|| CallError::NotSent(SubmitReason::Deadline).into()));
                    }
                    let (remote, cached_hit) = if let Some(remote) = follow.current.lock().clone() {
                        (remote, true)
                    } else {
                        match timeout_at(deadline, follow.remote()).await {
                            Ok(Ok(remote)) => (remote, false),
                            Ok(Err(err)) => {
                                match retry_policy(&err) {
                                    RetryAction::Stop => return Err(err),
                                    RetryAction::ReResolve => follow.invalidate(None),
                                    RetryAction::Retry => {}
                                }
                                failures += 1;
                                let next = Instant::now() + REFUSED.delay(failures);
                                if deadline.saturating_duration_since(next) <= margin {
                                    return Err(err);
                                }
                                last = Some(err);
                                sleep_until(next).await;
                                continue;
                            }
                            Err(_) => {
                                return Err(last.unwrap_or_else(|| CallError::NotSent(SubmitReason::Deadline).into()));
                            }
                        }
                    };
                    let within = if cached_hit {
                        deadline.saturating_duration_since(now).min(remote.engine.cfg.request_timeout)
                    } else {
                        deadline.saturating_duration_since(Instant::now()).min(remote.engine.cfg.request_timeout)
                    };
                    if within.is_zero() {
                        return Err(last.unwrap_or_else(|| CallError::NotSent(SubmitReason::Deadline).into()));
                    }
                    let body = match &encoded {
                        Some(b) => b.clone(),
                        None => match P::encode(msg.take().expect("message available until encoded")) {
                            Ok(b) => {
                                encoded = Some(b.clone());
                                b
                            }
                            Err(e) => return Err(ClusterError::Call(e)),
                        },
                    };
                    let raw = remote
                        .engine
                        .call_fast(&remote.target, &remote.cached, remote.local, REQUEST, body, Some(within))
                        .await;
                    let decoded = match raw {
                        Ok(b) => P::decode_reply(b.ok_or(CallError::NoReply)?),
                        Err(e) => Err(e),
                    };
                    match follow.settle(&remote, decoded) {
                        Ok(reply) => return Ok(reply),
                        Err(err) => {
                            match retry_policy(&err) {
                                RetryAction::Stop => return Err(err),
                                RetryAction::ReResolve => follow.invalidate(Some(remote.node())),
                                RetryAction::Retry => {}
                            }
                            failures += 1;
                            let next = Instant::now() + REFUSED.delay(failures);
                            if deadline.saturating_duration_since(next) <= margin {
                                return Err(err);
                            }
                            last = Some(err);
                            sleep_until(next).await;
                        }
                    }
                }
            }
        }
    )*};
}
follows!(KeyedRef, NamedRef);

/// Policy governing how [`ServiceRef`] fails over across replicas on transport errors,
/// timeouts, lost replies, and application-level soft refusals.
pub struct FailoverPolicy<R> {
    /// Retry at most once on another replica after `CallError::NoReply` or `CallError::OutcomeUnknown`
    /// (never on `CallError::Timeout`).
    pub resend_once_on_lost_reply: bool,
    /// Fail over to the next replica on `CallError::Timeout`.
    pub retry_on_timeout: bool,
    /// Retry ranking rounds with backoff until deadline when all replicas fail with pre-delivery refusals.
    pub relook: bool,
    /// When `Some(pred)` and `pred(&reply)` is true, hold the soft refusal and try the next ranked replica once;
    /// return the held reply if all remaining replicas fail or also soft-refuse.
    pub try_next: Option<fn(&R) -> bool>,
    /// When `Some(pred)` and a resend after a lost reply returns a reply where `pred(&reply)` is true,
    /// discard the reply and surface the original lost-reply error instead.
    pub distrust_resend: Option<fn(&R) -> bool>,
}

impl<R> Clone for FailoverPolicy<R> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<R> Copy for FailoverPolicy<R> {}

impl<R> Default for FailoverPolicy<R> {
    fn default() -> Self {
        Self::new()
    }
}

impl<R> std::fmt::Debug for FailoverPolicy<R> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FailoverPolicy")
            .field("resend_once_on_lost_reply", &self.resend_once_on_lost_reply)
            .field("retry_on_timeout", &self.retry_on_timeout)
            .field("relook", &self.relook)
            .field("try_next", &self.try_next.is_some())
            .field("distrust_resend", &self.distrust_resend.is_some())
            .finish()
    }
}

impl<R> FailoverPolicy<R> {
    pub const fn new() -> Self {
        Self {
            resend_once_on_lost_reply: false,
            retry_on_timeout: false,
            relook: false,
            try_next: None,
            distrust_resend: None,
        }
    }

    pub const fn resend_once_on_lost_reply(mut self, allow: bool) -> Self {
        self.resend_once_on_lost_reply = allow;
        self
    }

    pub const fn retry_on_timeout(mut self, allow: bool) -> Self {
        self.retry_on_timeout = allow;
        self
    }

    pub const fn relook(mut self, allow: bool) -> Self {
        self.relook = allow;
        self
    }

    pub const fn try_next(mut self, pred: fn(&R) -> bool) -> Self {
        self.try_next = Some(pred);
        self
    }

    pub const fn distrust_resend(mut self, pred: fn(&R) -> bool) -> Self {
        self.distrust_resend = Some(pred);
        self
    }
}

/// Options controlling [`ServiceRef::broadcast_tell`].
#[derive(Clone, Debug)]
pub struct BroadcastOptions {
    /// Maximum time allowed per peer for route lookup + tell admission.
    pub per_peer_timeout: Duration,
    /// Duration to skip a peer after a lookup or tell failure to avoid lookup storms.
    pub failure_cooldown: Duration,
    /// Skip this local node when broadcasting.
    pub skip_self: bool,
    /// Maximum number of peers called concurrently.
    pub max_concurrency: usize,
}

impl Default for BroadcastOptions {
    fn default() -> Self {
        Self {
            per_peer_timeout: Duration::from_secs(2),
            failure_cooldown: Duration::from_secs(5),
            skip_self: false,
            max_concurrency: 32,
        }
    }
}

impl BroadcastOptions {
    /// Creates [`BroadcastOptions`] with sensible defaults.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the maximum time allowed per peer for route lookup and tell admission.
    pub fn with_per_peer_timeout(mut self, timeout: Duration) -> Self {
        self.per_peer_timeout = timeout;
        self
    }

    /// Sets how long a failing peer is skipped before being retried.
    pub fn with_failure_cooldown(mut self, cooldown: Duration) -> Self {
        self.failure_cooldown = cooldown;
        self
    }

    /// Controls whether the local node is skipped during broadcast.
    pub fn with_skip_self(mut self, skip: bool) -> Self {
        self.skip_self = skip;
        self
    }

    /// Sets the maximum number of peers called concurrently.
    pub fn with_max_concurrency(mut self, max_concurrency: usize) -> Self {
        self.max_concurrency = max_concurrency;
        self
    }
}

/// Outcome of [`ServiceRef::broadcast_tell`].
#[derive(Debug, Default)]
pub struct BroadcastReport {
    /// Peers whose outbox admitted the tell.
    pub delivered: usize,
    /// Peers skipped because of an active failure cooldown.
    pub skipped_cooldown: usize,
    /// Peers for which lookup or tell failed, along with the error.
    pub failed: Vec<(Arc<str>, ClusterError)>,
}

/// A multi-replica ranked failover client for an endpoint published under one name across
/// multiple nodes, created by [`Cluster::service`](crate::Cluster::service).
///
/// Unlike [`NamedRef`], which fails with [`ClusterError::Ambiguous`] when more than one replica
/// publishes the name, `ServiceRef` ranks healthy, non-draining replicas matching `placement`
/// (by consistent rendezvous hash when called with a key, or by [`Strategy`] otherwise) and fails
/// over across them within a shared deadline.
///
/// By default, failover happens only on errors that prove the call did not run on the target
/// (`NotFound`, `NotSent`, `Unreachable`, `NoRoute`, `StaleNode`, `Rejected(UnknownActor | Stopped | Full)`).
/// Call [`with_policy`](Self::with_policy) for response-aware failover, or
/// [`resend_on_lost_reply(true)`](Self::resend_on_lost_reply) for idempotent operations.
pub struct ServiceRef<P: WireProtocol>(Arc<ServiceInner<P>>);

struct CachedServiceRoute {
    target: Target,
    link: LinkCache,
    local: bool,
    expires: Instant,
}

#[derive(Default)]
struct ServiceRouteCache {
    stale_mark: u64,
    route_gen: u64,
    by_node: HashMap<Arc<str>, Arc<CachedServiceRoute>>,
}

struct ServiceInner<P: WireProtocol> {
    cluster: WeakCluster,
    name: Arc<str>,
    name_prefix: u64,
    placement: Placement,
    policy: FailoverPolicy<P::Reply>,
    /// Legacy unbounded `OutcomeUnknown` resend when configured via `resend_on_lost_reply(true)`.
    resend_unbounded: bool,
    spread: AtomicUsize,
    cached_admitted: Mutex<(u64, Option<Arc<crate::placement::AdmittedSet>>)>,
    route_cache: RwLock<ServiceRouteCache>,
    has_cooldowns: AtomicBool,
    peer_cooldowns: Mutex<BTreeMap<Arc<str>, Instant>>,
    protocol: PhantomData<fn() -> P>,
}

impl<P: WireProtocol> ServiceInner<P> {
    fn get_route_cached(&self, cluster: &Cluster, node: &Arc<str>, now: Instant) -> Option<Arc<CachedServiceRoute>> {
        let stale = cluster.0.engine.stale_routes.load(Relaxed);
        let rgen = cluster.0.route_gen.load(std::sync::atomic::Ordering::Acquire);
        {
            let cache = self.route_cache.read();
            if cache.stale_mark == stale
                && cache.route_gen == rgen
                && let Some(entry) = cache.by_node.get(node.as_ref())
                && entry.expires > now
            {
                return Some(entry.clone());
            }
        }
        let (target_res, expires) = cluster.0.route_cached_with_expiry(node, &self.name, P::ID, P::SCHEMA, now)?;
        let target = target_res.ok()?;
        let entry = Arc::new(CachedServiceRoute {
            local: cluster.0.engine.is_local(&target),
            target,
            link: LinkCache::default(),
            expires,
        });
        self.insert_route(node, entry.clone(), stale, rgen);
        Some(entry)
    }

    fn insert_route(&self, node: &Arc<str>, entry: Arc<CachedServiceRoute>, stale: u64, rgen: u64) {
        let mut cache = self.route_cache.write();
        if cache.stale_mark != stale || cache.route_gen != rgen {
            cache.by_node.clear();
            cache.stale_mark = stale;
            cache.route_gen = rgen;
        }
        if cache.by_node.len() >= 1024 {
            cache.by_node.clear();
        }
        cache.by_node.insert(node.clone(), entry);
    }

    fn evict_route(&self, node: &str) {
        self.route_cache.write().by_node.remove(node);
    }
}

impl<P: WireProtocol> Clone for ServiceRef<P> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<P: WireProtocol> std::fmt::Debug for ServiceRef<P> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "ServiceRef({})", self.0.name)
    }
}

fn is_pre_delivery_refusal(error: &ClusterError) -> bool {
    match error {
        ClusterError::NotFound => true,
        ClusterError::Call(call) => matches!(
            call,
            CallError::NotSent(_)
                | CallError::Unreachable(_)
                | CallError::NoRoute
                | CallError::StaleNode
                | CallError::Rejected(Rejection::UnknownActor | Rejection::Stopped | Rejection::Full)
        ),
        _ => false,
    }
}

fn is_lost_reply(error: &ClusterError) -> bool {
    matches!(error, ClusterError::Call(CallError::NoReply | CallError::OutcomeUnknown))
}

fn can_failover_tell_send<R>(error: &ClusterError, policy: &FailoverPolicy<R>, resend_unbounded: bool) -> bool {
    is_pre_delivery_refusal(error)
        || (policy.retry_on_timeout && matches!(error, ClusterError::Call(CallError::Timeout)))
        || ((policy.resend_once_on_lost_reply || resend_unbounded)
            && matches!(error, ClusterError::Call(CallError::OutcomeUnknown)))
}

impl<P: WireProtocol> ServiceRef<P> {
    pub(crate) fn new(cluster: WeakCluster, name: &str, placement: &Placement) -> Self {
        if !P::NAME.is_empty()
            && let Some(c) = cluster.upgrade()
        {
            c.0.engine.meters.register_protocol_name(P::ID, P::NAME);
        }
        Self(Arc::new(ServiceInner {
            cluster,
            name: Arc::from(name),
            name_prefix: crate::placement::scope_prefix(name),
            placement: placement.clone(),
            policy: FailoverPolicy::new(),
            resend_unbounded: false,
            spread: AtomicUsize::new(0),
            cached_admitted: Mutex::new((0, None)),
            route_cache: RwLock::default(),
            has_cooldowns: AtomicBool::new(false),
            peer_cooldowns: Mutex::new(BTreeMap::new()),
            protocol: PhantomData,
        }))
    }

    /// Configures fine-grained response-aware failover via [`FailoverPolicy`].
    pub fn with_policy(self, policy: FailoverPolicy<P::Reply>) -> Self {
        Self(Arc::new(ServiceInner {
            cluster: self.0.cluster.clone(),
            name: self.0.name.clone(),
            name_prefix: self.0.name_prefix,
            placement: self.0.placement.clone(),
            policy,
            resend_unbounded: false,
            spread: AtomicUsize::new(self.0.spread.load(Relaxed)),
            cached_admitted: Mutex::new((0, None)),
            route_cache: RwLock::default(),
            has_cooldowns: AtomicBool::new(false),
            peer_cooldowns: Mutex::new(BTreeMap::new()),
            protocol: PhantomData,
        }))
    }

    /// Whether `Timeout` and `OutcomeUnknown` errors may fail over to the next replica.
    /// Defaults to `false`; enable only for idempotent requests.
    pub fn resend_on_lost_reply(self, allow: bool) -> Self {
        let mut policy = self.0.policy;
        policy.resend_once_on_lost_reply = allow;
        policy.retry_on_timeout = allow;
        Self(Arc::new(ServiceInner {
            cluster: self.0.cluster.clone(),
            name: self.0.name.clone(),
            name_prefix: self.0.name_prefix,
            placement: self.0.placement.clone(),
            policy,
            resend_unbounded: allow,
            spread: AtomicUsize::new(self.0.spread.load(Relaxed)),
            cached_admitted: Mutex::new((0, None)),
            route_cache: RwLock::default(),
            has_cooldowns: AtomicBool::new(false),
            peer_cooldowns: Mutex::new(BTreeMap::new()),
            protocol: PhantomData,
        }))
    }

    #[inline]
    fn admitted_for(&self, cluster: &Cluster) -> Arc<crate::placement::AdmittedSet> {
        let view = cluster.view();
        if self.0.placement.required.is_empty() && self.0.placement.required_principals.is_empty() {
            return view.admitted_set_cached(&self.0.placement);
        }
        let seq = view.sequence;
        if seq != 0 {
            let guard = self.0.cached_admitted.lock();
            if guard.0 == seq
                && let Some(ref set) = guard.1
            {
                return set.clone();
            }
        }
        let set = view.admitted_set_cached(&self.0.placement);
        if seq != 0 {
            let mut guard = self.0.cached_admitted.lock();
            if guard.0 < seq {
                *guard = (seq, Some(set.clone()));
            }
        }
        set
    }

    /// Healthy, non-draining candidate replicas matching this service's placement, in current ranking order.
    pub fn candidates(&self) -> Vec<Arc<str>> {
        let Some(cluster) = self.0.cluster.upgrade() else { return Vec::new() };
        self.ranked(&cluster, None)
    }

    /// Healthy, non-draining candidate replicas ranked consistently for `key` by rendezvous hashing.
    pub fn candidates_for(&self, key: &str) -> Vec<Arc<str>> {
        let Some(cluster) = self.0.cluster.upgrade() else { return Vec::new() };
        self.ranked(&cluster, Some(key))
    }

    fn ranked(&self, cluster: &Cluster, key: Option<&str>) -> Vec<Arc<str>> {
        let admitted = self.admitted_for(cluster);
        if admitted.nodes.is_empty() {
            return Vec::new();
        }
        if let Some(key) = key {
            let prefix = crate::placement::key_prefix_from(self.0.name_prefix, key);
            let mut ranked = admitted.order_with_prefix(prefix);
            if let Strategy::RendezvousTopK { k } = self.0.placement.strategy {
                let top = k.max(1).min(ranked.len());
                if top > 1 {
                    let start = self.0.spread.fetch_add(1, Relaxed) % top;
                    ranked[..top].rotate_left(start);
                }
            }
            return ranked;
        }
        match self.0.placement.strategy {
            Strategy::Spread => {
                let mut nodes = admitted.nodes.to_vec();
                let start = self.0.spread.fetch_add(1, Relaxed) % nodes.len();
                nodes.rotate_left(start);
                nodes
            }
            Strategy::RendezvousTopK { k } => {
                let prefix = crate::placement::key_prefix_from(self.0.name_prefix, &cluster.identity().node_id);
                let mut ranked = admitted.order_with_prefix(prefix);
                let top = k.max(1).min(ranked.len());
                if top > 1 {
                    let start = self.0.spread.fetch_add(1, Relaxed) % top;
                    ranked[..top].rotate_left(start);
                }
                ranked
            }
            Strategy::Nearest { slack } => {
                let nodes = admitted.nodes.to_vec();
                let mut measured: Vec<(Duration, Arc<str>)> = Vec::with_capacity(nodes.len());
                let mut unknown: Vec<Arc<str>> = Vec::new();
                for node in nodes {
                    if let Some(rtt) = cluster.round_trip(&node) {
                        measured.push((rtt, node));
                    } else {
                        unknown.push(node);
                    }
                }
                if measured.is_empty() {
                    let start = random_u64() as usize % unknown.len();
                    unknown.rotate_left(start);
                    return unknown;
                }
                measured.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
                let cutoff = measured[0].0.saturating_add(slack);
                let near_count = measured.iter().take_while(|(rtt, _)| *rtt <= cutoff).count();
                if near_count > 1 {
                    let start = self.0.spread.fetch_add(1, Relaxed) % near_count;
                    measured[..near_count].rotate_left(start);
                }
                let mut out: Vec<Arc<str>> = measured.into_iter().map(|(_, n)| n).collect();
                if unknown.len() > 1 {
                    let start = random_u64() as usize % unknown.len();
                    unknown.rotate_left(start);
                }
                out.extend(unknown);
                out
            }
            Strategy::Any | Strategy::LeastLoaded => {
                let mut nodes = admitted.nodes.to_vec();
                let start = random_u64() as usize % nodes.len();
                nodes.rotate_left(start);
                nodes
            }
        }
    }

    async fn route_candidates(&self, cluster: &Cluster, key: Option<&str>) -> Vec<Arc<str>> {
        if !self.0.placement.required_principals.is_empty() {
            cluster.verify_placement_principals(None, &self.0.placement).await;
        }
        self.ranked(cluster, key)
    }

    /// Fire-and-forget delivery to the highest-ranked available replica, failing over if a
    /// replica does not publish the name or cannot accept the message.
    pub async fn tell(&self, message: P::Message) -> Result<(), ClusterError>
    where
        P::Message: Clone,
    {
        self.tell_ranked(None, message).await
    }

    /// Keyed variant of [`tell`](Self::tell), preferring the rendezvous owner for `key`.
    pub async fn tell_for(&self, key: &str, message: P::Message) -> Result<(), ClusterError>
    where
        P::Message: Clone,
    {
        self.tell_ranked(Some(key), message).await
    }

    async fn tell_ranked(&self, key: Option<&str>, message: P::Message) -> Result<(), ClusterError>
    where
        P::Message: Clone,
    {
        let cluster = self.0.cluster.upgrade().ok_or(ClusterError::Closed)?;
        let candidates = self.route_candidates(&cluster, key).await;
        if candidates.is_empty() {
            return Err(ClusterError::NotFound);
        }
        let mut last = None;
        for node in candidates {
            let target = match cluster.0.route_on(&node, &self.0.name, P::ID, P::SCHEMA).await {
                Ok(target) => target,
                Err(e) if can_failover_tell_send(&e, &self.0.policy, self.0.resend_unbounded) => {
                    last = Some(e);
                    continue;
                }
                Err(e) => return Err(e),
            };
            let remote = RemoteRef::<P>::new(cluster.0.engine.clone(), target, None);
            match remote.tell(message.clone()).await {
                Ok(()) => return Ok(()),
                Err(e) => {
                    let err = ClusterError::Call(e);
                    if can_failover_tell_send(&err, &self.0.policy, self.0.resend_unbounded) {
                        last = Some(err);
                        continue;
                    }
                    return Err(err);
                }
            }
        }
        Err(last.unwrap_or(ClusterError::NotFound))
    }

    /// Admits `message` to the highest-ranked available replica's mailbox, failing over on
    /// routing or admission refusal.
    pub async fn send(&self, message: P::Message) -> Result<(), ClusterError>
    where
        P::Message: Clone,
    {
        self.send_ranked(None, message).await
    }

    /// Keyed variant of [`send`](Self::send), preferring the rendezvous owner for `key`.
    pub async fn send_for(&self, key: &str, message: P::Message) -> Result<(), ClusterError>
    where
        P::Message: Clone,
    {
        self.send_ranked(Some(key), message).await
    }

    async fn send_ranked(&self, key: Option<&str>, message: P::Message) -> Result<(), ClusterError>
    where
        P::Message: Clone,
    {
        let cluster = self.0.cluster.upgrade().ok_or(ClusterError::Closed)?;
        let candidates = self.route_candidates(&cluster, key).await;
        if candidates.is_empty() {
            return Err(ClusterError::NotFound);
        }
        let mut last = None;
        for node in candidates {
            let target = match cluster.0.route_on(&node, &self.0.name, P::ID, P::SCHEMA).await {
                Ok(target) => target,
                Err(e) if can_failover_tell_send(&e, &self.0.policy, self.0.resend_unbounded) => {
                    last = Some(e);
                    continue;
                }
                Err(e) => return Err(e),
            };
            let remote = RemoteRef::<P>::new(cluster.0.engine.clone(), target, None);
            match remote.send(message.clone()).await {
                Ok(()) => return Ok(()),
                Err(e) => {
                    let err = ClusterError::Call(e);
                    if can_failover_tell_send(&err, &self.0.policy, self.0.resend_unbounded) {
                        last = Some(err);
                        continue;
                    }
                    return Err(err);
                }
            }
        }
        Err(last.unwrap_or(ClusterError::NotFound))
    }

    /// Best-effort bounded-concurrency fan-out `tell` to all healthy replicas matching this service's placement.
    ///
    /// Reuses cached directory routes and applies a per-peer failure cooldown (`opts.failure_cooldown`) so
    /// unreachable or non-serving peers do not trigger repeated lookup storms.
    pub async fn broadcast_tell(&self, message: P::Message, opts: BroadcastOptions) -> BroadcastReport {
        let Some(cluster) = self.0.cluster.upgrade() else {
            return BroadcastReport::default();
        };
        if !self.0.placement.required_principals.is_empty() {
            cluster.verify_placement_principals(None, &self.0.placement).await;
        }
        let admitted = self.admitted_for(&cluster);
        let local_id = cluster.identity().node_id.as_str();
        let encoded = match P::encode(message) {
            Ok(bytes) => bytes,
            Err(err) => {
                let mut report = BroadcastReport::default();
                for node in admitted.nodes.iter() {
                    if opts.skip_self && node.as_ref() == local_id {
                        continue;
                    }
                    report.failed.push((node.clone(), ClusterError::Call(err.clone())));
                }
                return report;
            }
        };
        let now = Instant::now();
        let mut report = BroadcastReport::default();
        let had_cooldowns = self.0.has_cooldowns.load(std::sync::atomic::Ordering::Acquire);
        let mut skipped_nodes: Vec<bool> = Vec::new();
        if had_cooldowns {
            let mut cooldowns = self.0.peer_cooldowns.lock();
            if cooldowns.len() > 256 {
                cooldowns.retain(|_, until| *until > now);
            }
            if cooldowns.is_empty() {
                self.0.has_cooldowns.store(false, std::sync::atomic::Ordering::Release);
            } else {
                skipped_nodes.resize(admitted.nodes.len(), false);
                for (i, node) in admitted.nodes.iter().enumerate() {
                    if opts.skip_self && node.as_ref() == local_id {
                        continue;
                    }
                    if cooldowns.get(node).is_some_and(|&until| until > now) {
                        skipped_nodes[i] = true;
                        report.skipped_cooldown += 1;
                    }
                }
            }
        }
        let per_peer = opts.per_peer_timeout.min(LONGEST);
        let mut slow: Vec<SlowTellFut<'_>> = Vec::new();
        let mut succeeded_nodes: Vec<Arc<str>> = Vec::new();
        for (i, node) in admitted.nodes.iter().enumerate() {
            if opts.skip_self && node.as_ref() == local_id {
                continue;
            }
            if skipped_nodes.get(i).copied().unwrap_or(false) {
                continue;
            }
            if let Some(route) = self.0.get_route_cached(&cluster, node, now) {
                match cluster.0.engine.try_tell_fast(&route.target, &route.link, route.local, encoded.clone()) {
                    TryTellFast::Done(Ok(())) => {
                        report.delivered += 1;
                        if had_cooldowns {
                            succeeded_nodes.push(node.clone());
                        }
                        continue;
                    }
                    TryTellFast::Done(Err(e)) => {
                        if e.retry() == Retry::Resolve {
                            self.0.evict_route(node);
                        }
                        report.failed.push((node.clone(), ClusterError::Call(e)));
                        continue;
                    }
                    TryTellFast::WaitLocal(wait) => {
                        let node = node.clone();
                        let engine = &cluster.0.engine;
                        let deadline = now + per_peer;
                        slow.push(Box::pin(async move {
                            let res = match timeout_at(deadline, wait).await {
                                Ok(Ok(())) => Ok(()),
                                Ok(Err(r)) => Err(CallError::Rejected(r)),
                                Err(_) => Err(CallError::NotSent(SubmitReason::Deadline)),
                            };
                            engine.record_wait_local_result(&res);
                            (node, res.map_err(ClusterError::Call))
                        }));
                        continue;
                    }
                    TryTellFast::NeedAsync(body) => {
                        let node = node.clone();
                        let inner = &cluster.0;
                        let svc = &self.0;
                        let deadline = now + per_peer;
                        slow.push(Box::pin(async move {
                            let outcome = match timeout_at(
                                deadline,
                                inner.engine.tell_cached(&route.target, &route.link, route.local, body),
                            )
                            .await
                            {
                                Ok(Ok(())) => Ok(()),
                                Ok(Err(e)) => {
                                    if e.retry() == Retry::Resolve {
                                        svc.evict_route(&node);
                                    }
                                    Err(ClusterError::Call(e))
                                }
                                Err(_) => Err(ClusterError::Call(CallError::NotSent(SubmitReason::Deadline))),
                            };
                            (node, outcome)
                        }));
                        continue;
                    }
                }
            }
            let node = node.clone();
            let cluster_ref = &cluster;
            let svc = &self.0;
            let body = encoded.clone();
            let deadline = now + per_peer;
            slow.push(Box::pin(async move {
                let stale = cluster_ref.0.engine.stale_routes.load(Relaxed);
                let rgen = cluster_ref.0.route_gen.load(Relaxed);
                let target =
                    match timeout_at(deadline, cluster_ref.0.route_on(&node, &svc.name, P::ID, P::SCHEMA)).await {
                        Ok(Ok(t)) => t,
                        Ok(Err(e)) => return (node, Err(e)),
                        Err(_) => return (node, Err(ClusterError::Call(CallError::NotSent(SubmitReason::Deadline)))),
                    };
                let route = Arc::new(CachedServiceRoute {
                    local: cluster_ref.0.engine.is_local(&target),
                    target,
                    link: LinkCache::default(),
                    expires: Instant::now() + cluster_ref.0.route_ttl,
                });
                svc.insert_route(&node, route.clone(), stale, rgen);
                let outcome = match timeout_at(
                    deadline,
                    cluster_ref.0.engine.tell_cached(&route.target, &route.link, route.local, body),
                )
                .await
                {
                    Ok(Ok(())) => Ok(()),
                    Ok(Err(e)) => {
                        if e.retry() == Retry::Resolve {
                            svc.evict_route(&node);
                        }
                        Err(ClusterError::Call(e))
                    }
                    Err(_) => Err(ClusterError::Call(CallError::NotSent(SubmitReason::Deadline))),
                };
                (node, outcome)
            }));
        }
        if !slow.is_empty() {
            let results = BoundedConcurrent::new(slow, opts.max_concurrency.max(1)).await;
            for (node, outcome) in results {
                match outcome {
                    Ok(()) => {
                        report.delivered += 1;
                        if had_cooldowns {
                            succeeded_nodes.push(node);
                        }
                    }
                    Err(err) => report.failed.push((node, err)),
                }
            }
        }
        if !report.failed.is_empty() || !succeeded_nodes.is_empty() {
            let finish = Instant::now();
            let mut cooldowns = self.0.peer_cooldowns.lock();
            for node in succeeded_nodes {
                cooldowns.remove(&node);
            }
            if !opts.failure_cooldown.is_zero() {
                for (node, _) in &report.failed {
                    cooldowns.insert(node.clone(), finish + opts.failure_cooldown);
                }
            }
            self.0.has_cooldowns.store(!cooldowns.is_empty(), std::sync::atomic::Ordering::Release);
        }
        report
    }

    /// Concurrently sends `message` to all healthy replicas matching this service's placement within one shared
    /// `within` deadline, returning `(node, result)` pairs in ranking order.
    pub async fn scatter_request(
        &self,
        message: P::Message,
        within: Duration,
    ) -> Vec<(Arc<str>, Result<P::Reply, ClusterError>)>
    where
        P::Reply: Send + Unpin + 'static,
    {
        let Some(cluster) = self.0.cluster.upgrade() else {
            return Vec::new();
        };
        let now = Instant::now();
        let deadline = now + within.min(LONGEST);
        if !self.0.placement.required_principals.is_empty()
            && timeout_at(deadline, cluster.verify_placement_principals(None, &self.0.placement)).await.is_err()
        {
            return Vec::new();
        }
        let candidates = self.ranked(&cluster, None);
        if candidates.is_empty() {
            return Vec::new();
        }
        let encoded = match P::encode(message) {
            Ok(bytes) => bytes,
            Err(err) => {
                return candidates.into_iter().map(|n| (n, Err(ClusterError::Call(err.clone())))).collect();
            }
        };
        let req_within = deadline.saturating_duration_since(now).min(cluster.request_timeout());
        if req_within.is_zero() {
            return candidates
                .into_iter()
                .map(|n| (n, Err(ClusterError::Call(CallError::NotSent(SubmitReason::Deadline)))))
                .collect();
        }
        let req_deadline = now + req_within;
        let waker = std::future::poll_fn(|cx| Poll::Ready(cx.waker().clone())).await;
        let len = candidates.len();
        let mut results: Vec<Option<Result<P::Reply, ClusterError>>> = Vec::with_capacity(len);
        results.resize_with(len, || None);
        let mut fast_slots: Vec<(usize, FastRequest<'_>)> = Vec::with_capacity(len);
        let mut slow_futs: Vec<SlowScatterFut<'_, P::Reply>> = Vec::new();

        for (idx, node) in candidates.iter().enumerate() {
            if let Some(route) = self.0.get_route_cached(&cluster, node, now) {
                match cluster.0.engine.try_start_request_fast(
                    &route.target,
                    &route.link,
                    route.local,
                    encoded.clone(),
                    (req_within, req_deadline),
                    &waker,
                ) {
                    StartRequestFast::InFlight(call) => {
                        fast_slots.push((idx, call));
                        continue;
                    }
                    StartRequestFast::Done(raw) => {
                        let decoded = match raw {
                            Ok(Some(b)) => P::decode_reply(b),
                            Ok(None) => Err(CallError::NoReply),
                            Err(e) => {
                                if e.retry() == Retry::Resolve {
                                    self.0.evict_route(node);
                                }
                                Err(e)
                            }
                        };
                        results[idx] = Some(decoded.map_err(ClusterError::Call));
                        continue;
                    }
                    StartRequestFast::NeedAsync(body) => {
                        let inner = &cluster.0;
                        let svc = &self.0;
                        let node_ref = node.clone();
                        slow_futs.push(Box::pin(async move {
                            let w = deadline
                                .saturating_duration_since(Instant::now())
                                .min(inner.engine.cfg.request_timeout);
                            if w.is_zero() {
                                return (idx, Err(ClusterError::Call(CallError::NotSent(SubmitReason::Deadline))));
                            }
                            let reply = match inner
                                .engine
                                .call_fast(&route.target, &route.link, route.local, REQUEST, body, Some(w))
                                .await
                            {
                                Ok(Some(raw)) => P::decode_reply(raw),
                                Ok(None) => Err(CallError::NoReply),
                                Err(e) => {
                                    if e.retry() == Retry::Resolve {
                                        svc.evict_route(&node_ref);
                                    }
                                    Err(e)
                                }
                            };
                            (idx, reply.map_err(ClusterError::Call))
                        }));
                        continue;
                    }
                }
            }
            let cluster_ref = &cluster;
            let svc = &self.0;
            let node_ref = node.clone();
            let body = encoded.clone();
            slow_futs.push(Box::pin(async move {
                let left = deadline.saturating_duration_since(Instant::now());
                if left.is_zero() {
                    return (idx, Err(ClusterError::Call(CallError::NotSent(SubmitReason::Deadline))));
                }
                let stale = cluster_ref.0.engine.stale_routes.load(Relaxed);
                let rgen = cluster_ref.0.route_gen.load(Relaxed);
                let target =
                    match timeout_at(deadline, cluster_ref.0.route_on(&node_ref, &svc.name, P::ID, P::SCHEMA)).await {
                        Ok(Ok(t)) => t,
                        Ok(Err(e)) => return (idx, Err(e)),
                        Err(_) => return (idx, Err(ClusterError::Call(CallError::NotSent(SubmitReason::Deadline)))),
                    };
                let route = Arc::new(CachedServiceRoute {
                    local: cluster_ref.0.engine.is_local(&target),
                    target,
                    link: LinkCache::default(),
                    expires: Instant::now() + cluster_ref.0.route_ttl,
                });
                svc.insert_route(&node_ref, route.clone(), stale, rgen);
                let w = deadline.saturating_duration_since(Instant::now()).min(cluster_ref.request_timeout());
                if w.is_zero() {
                    return (idx, Err(ClusterError::Call(CallError::NotSent(SubmitReason::Deadline))));
                }
                let reply = match cluster_ref
                    .0
                    .engine
                    .call_fast(&route.target, &route.link, route.local, REQUEST, body, Some(w))
                    .await
                {
                    Ok(Some(raw)) => P::decode_reply(raw),
                    Ok(None) => Err(CallError::NoReply),
                    Err(e) => {
                        if e.retry() == Retry::Resolve {
                            svc.evict_route(&node_ref);
                        }
                        Err(e)
                    }
                };
                (idx, reply.map_err(ClusterError::Call))
            }));
        }

        if !fast_slots.is_empty() || !slow_futs.is_empty() {
            let mut slow_batch = (!slow_futs.is_empty()).then(|| BoundedConcurrent::new(slow_futs, 64));
            let mut local_sleep: Option<Pin<Box<tokio::time::Sleep>>> = None;
            std::future::poll_fn(|cx| {
                let mut i = 0;
                let mut has_local = false;
                while i < fast_slots.len() {
                    match fast_slots[i].1.poll(cx) {
                        Poll::Ready(raw) => {
                            let (idx, _) = fast_slots.swap_remove(i);
                            let decoded = match raw {
                                Ok(Some(b)) => P::decode_reply(b),
                                Ok(None) => Err(CallError::NoReply),
                                Err(e) => {
                                    if e.retry() == Retry::Resolve {
                                        self.0.evict_route(&candidates[idx]);
                                    }
                                    Err(e)
                                }
                            };
                            results[idx] = Some(decoded.map_err(ClusterError::Call));
                        }
                        Poll::Pending => {
                            if fast_slots[i].1.is_local() {
                                has_local = true;
                            }
                            i += 1;
                        }
                    }
                }
                if has_local {
                    let sleep = local_sleep.get_or_insert_with(|| Box::pin(sleep_until(req_deadline)));
                    if sleep.as_mut().poll(cx).is_ready() {
                        let mut j = 0;
                        while j < fast_slots.len() {
                            if fast_slots[j].1.is_local() {
                                let (idx, mut call) = fast_slots.swap_remove(j);
                                let err = call.finish_timeout();
                                results[idx] = Some(Err(ClusterError::Call(err)));
                            } else {
                                j += 1;
                            }
                        }
                    }
                }
                if let Some(batch) = slow_batch.as_mut()
                    && let Poll::Ready(done) = Pin::new(batch).poll(cx)
                {
                    for (idx, res) in done {
                        results[idx] = Some(res);
                    }
                    slow_batch = None;
                }
                if fast_slots.is_empty() && slow_batch.is_none() { Poll::Ready(()) } else { Poll::Pending }
            })
            .await;
        }

        candidates
            .into_iter()
            .zip(results)
            .map(|(node, res)| (node, res.expect("all scatter slots completed")))
            .collect()
    }

    /// Sends a request to the highest-ranked healthy replica, failing over across replicas
    /// within the cluster's `request_timeout`.
    pub async fn request(&self, message: P::Message) -> Result<P::Reply, ClusterError>
    where
        P::Message: Clone,
    {
        let cluster = self.0.cluster.upgrade().ok_or(ClusterError::Closed)?;
        let deadline = Instant::now() + cluster.request_timeout();
        self.request_ranked(&cluster, None, message, deadline).await
    }

    /// Like [`request`](Self::request), sharing a single `within` deadline across lookup and failover.
    pub async fn request_within(&self, message: P::Message, within: Duration) -> Result<P::Reply, ClusterError>
    where
        P::Message: Clone,
    {
        let cluster = self.0.cluster.upgrade().ok_or(ClusterError::Closed)?;
        let deadline = Instant::now() + within.min(LONGEST);
        self.request_ranked(&cluster, None, message, deadline).await
    }

    /// Retries ranked failover rounds with backoff until `deadline`.
    pub async fn request_until(&self, message: P::Message, deadline: Instant) -> Result<P::Reply, ClusterError>
    where
        P::Message: Clone,
    {
        self.request_until_ranked(None, message, deadline).await
    }

    /// Sends a request using consistent rendezvous ranking for `key`, failing over to the next
    /// ranked replicas within the cluster's `request_timeout`.
    pub async fn request_for(&self, key: &str, message: P::Message) -> Result<P::Reply, ClusterError>
    where
        P::Message: Clone,
    {
        let cluster = self.0.cluster.upgrade().ok_or(ClusterError::Closed)?;
        let deadline = Instant::now() + cluster.request_timeout();
        self.request_ranked(&cluster, Some(key), message, deadline).await
    }

    /// Like [`request_for`](Self::request_for), sharing a single `within` deadline across lookup and failover.
    pub async fn request_for_within(
        &self,
        key: &str,
        message: P::Message,
        within: Duration,
    ) -> Result<P::Reply, ClusterError>
    where
        P::Message: Clone,
    {
        let cluster = self.0.cluster.upgrade().ok_or(ClusterError::Closed)?;
        let deadline = Instant::now() + within.min(LONGEST);
        self.request_ranked(&cluster, Some(key), message, deadline).await
    }

    /// Retries keyed ranked failover rounds with backoff until `deadline`.
    pub async fn request_for_until(
        &self,
        key: &str,
        message: P::Message,
        deadline: Instant,
    ) -> Result<P::Reply, ClusterError>
    where
        P::Message: Clone,
    {
        self.request_until_ranked(Some(key), message, deadline).await
    }

    async fn request_until_ranked(
        &self,
        key: Option<&str>,
        message: P::Message,
        deadline: Instant,
    ) -> Result<P::Reply, ClusterError>
    where
        P::Message: Clone,
    {
        let policy = self.0.policy;
        let resend_unbounded = self.0.resend_unbounded;
        let again = |e: &ClusterError| {
            is_pre_delivery_refusal(e)
                || matches!(e.retry(), Retry::Later | Retry::Resolve)
                || (policy.retry_on_timeout && matches!(e, ClusterError::Call(CallError::Timeout)))
                || (resend_unbounded && matches!(e, ClusterError::Call(CallError::OutcomeUnknown)))
        };
        retry_until(deadline, again, || async {
            let cluster = self.0.cluster.upgrade().ok_or(Some(ClusterError::Closed))?;
            if Instant::now() >= deadline {
                return Err(None);
            }
            self.request_ranked_once(&cluster, key, message.clone(), deadline).await.map_err(Some)
        })
        .await
    }

    async fn request_ranked(
        &self,
        cluster: &Cluster,
        key: Option<&str>,
        message: P::Message,
        deadline: Instant,
    ) -> Result<P::Reply, ClusterError>
    where
        P::Message: Clone,
    {
        if !self.0.policy.relook {
            return self.request_ranked_once(cluster, key, message, deadline).await;
        }
        let mut failures = 0u32;
        loop {
            match self.request_ranked_once(cluster, key, message.clone(), deadline).await {
                Ok(reply) => return Ok(reply),
                Err(err) if is_pre_delivery_refusal(&err) => {
                    failures += 1;
                    let next = Instant::now() + REFUSED.delay(failures);
                    if next >= deadline {
                        return Err(err);
                    }
                    sleep_until(next).await;
                }
                Err(err) => return Err(err),
            }
        }
    }

    async fn request_ranked_once(
        &self,
        cluster: &Cluster,
        key: Option<&str>,
        message: P::Message,
        deadline: Instant,
    ) -> Result<P::Reply, ClusterError>
    where
        P::Message: Clone,
    {
        if !self.0.placement.required_principals.is_empty()
            && timeout_at(deadline, cluster.verify_placement_principals(None, &self.0.placement)).await.is_err()
        {
            return Err(ClusterError::Call(CallError::NotSent(SubmitReason::Deadline)));
        }
        let admitted = self.admitted_for(cluster);
        let n = admitted.nodes.len();
        if n == 0 {
            return Err(ClusterError::NotFound);
        }
        let encoded = P::encode(message).map_err(ClusterError::Call)?;
        let policy = self.0.policy;
        let resend_unbounded = self.0.resend_unbounded;

        // Rank candidates on the stack for keyed requests with <= 40 admitted nodes to avoid Vec allocation.
        let mut inline_order = [(0u64, 0u32); 40];
        let mut heap_candidates: Vec<Arc<str>> = Vec::new();
        let use_inline = if let Some(key) = key
            && n <= 40
        {
            if n == 1 {
                inline_order[0] = (0, !0u32);
            } else {
                let prefix = crate::placement::key_prefix_from(self.0.name_prefix, key);
                admitted.order_indices_inline(prefix, &mut inline_order[..n]);
                if let Strategy::RendezvousTopK { k } = self.0.placement.strategy {
                    let top = k.max(1).min(n);
                    if top > 1 {
                        let start = self.0.spread.fetch_add(1, Relaxed) % top;
                        inline_order[..top].rotate_left(start);
                    }
                }
            }
            true
        } else {
            heap_candidates = self.ranked(cluster, key);
            if heap_candidates.is_empty() {
                return Err(ClusterError::NotFound);
            }
            false
        };
        let count = if use_inline { n } else { heap_candidates.len() };
        let req_timeout = cluster.request_timeout();
        let mut last: Option<ClusterError> = None;
        let mut held: Option<P::Reply> = None;
        let mut original_lost: Option<ClusterError> = None;
        let mut lost_resends: usize = 0;

        for pos in 0..count {
            let node: &Arc<str> =
                if use_inline { &admitted.nodes[(!inline_order[pos].1) as usize] } else { &heap_candidates[pos] };
            let now = Instant::now();
            let left = deadline.saturating_duration_since(now);
            if left.is_zero() {
                if let Some(reply) = held {
                    return Ok(reply);
                }
                return Err(original_lost
                    .or(last)
                    .unwrap_or(ClusterError::Call(CallError::NotSent(SubmitReason::Deadline))));
            }
            let (route, cached_hit) = if let Some(route) = self.0.get_route_cached(cluster, node, now) {
                (route, true)
            } else {
                let stale = cluster.0.engine.stale_routes.load(Relaxed);
                let rgen = cluster.0.route_gen.load(Relaxed);
                match timeout_at(deadline, cluster.0.route_on(node, &self.0.name, P::ID, P::SCHEMA)).await {
                    Ok(Ok(target)) => {
                        let route = Arc::new(CachedServiceRoute {
                            local: cluster.0.engine.is_local(&target),
                            target,
                            link: LinkCache::default(),
                            expires: Instant::now() + cluster.0.route_ttl,
                        });
                        self.0.insert_route(node, route.clone(), stale, rgen);
                        (route, false)
                    }
                    Ok(Err(e)) if is_pre_delivery_refusal(&e) => {
                        last = Some(e);
                        continue;
                    }
                    Ok(Err(e)) => {
                        if let Some(reply) = held {
                            return Ok(reply);
                        }
                        return Err(original_lost.unwrap_or(e));
                    }
                    Err(_) => {
                        if let Some(reply) = held {
                            return Ok(reply);
                        }
                        return Err(original_lost
                            .or(last)
                            .unwrap_or(ClusterError::Call(CallError::NotSent(SubmitReason::Deadline))));
                    }
                }
            };
            let within = if cached_hit {
                left.min(req_timeout)
            } else {
                deadline.saturating_duration_since(Instant::now()).min(req_timeout)
            };
            if within.is_zero() {
                if let Some(reply) = held {
                    return Ok(reply);
                }
                return Err(original_lost
                    .or(last)
                    .unwrap_or(ClusterError::Call(CallError::NotSent(SubmitReason::Deadline))));
            }
            let is_resend = original_lost.is_some();
            let raw = cluster
                .0
                .engine
                .call_fast(&route.target, &route.link, route.local, REQUEST, encoded.clone(), Some(within))
                .await;
            let outcome = match raw {
                Ok(b) => P::decode_reply(b.ok_or(CallError::NoReply)?),
                Err(e) => Err(e),
            };
            match outcome {
                Ok(reply) => {
                    if is_resend && policy.distrust_resend.is_some_and(|pred| pred(&reply)) {
                        return Err(original_lost.expect("checked is_resend"));
                    }
                    if policy.try_next.is_some_and(|pred| pred(&reply)) {
                        if is_resend {
                            return Ok(reply);
                        }
                        if held.is_none() {
                            held = Some(reply);
                            continue;
                        }
                        // Already tried the next ranked replica once and it also soft-refused.
                        return Ok(held.expect("checked is_some"));
                    }
                    return Ok(reply);
                }
                Err(e) => {
                    if e.retry() == Retry::Resolve {
                        self.0.evict_route(node);
                    }
                    let err = ClusterError::Call(e);
                    if is_pre_delivery_refusal(&err) {
                        last = Some(err);
                        continue;
                    }
                    if matches!(err, ClusterError::Call(CallError::Timeout)) {
                        if policy.retry_on_timeout && held.is_none() {
                            last = Some(err);
                            continue;
                        }
                        if let Some(reply) = held {
                            return Ok(reply);
                        }
                        return Err(original_lost.unwrap_or(err));
                    }
                    if is_lost_reply(&err) {
                        let may_resend = if resend_unbounded {
                            matches!(err, ClusterError::Call(CallError::OutcomeUnknown))
                        } else {
                            policy.resend_once_on_lost_reply && lost_resends == 0
                        };
                        if may_resend && held.is_none() {
                            if original_lost.is_none() {
                                original_lost = Some(err);
                            }
                            lost_resends += 1;
                            continue;
                        }
                        if let Some(reply) = held {
                            return Ok(reply);
                        }
                        return Err(original_lost.unwrap_or(err));
                    }
                    if let Some(reply) = held {
                        return Ok(reply);
                    }
                    return Err(original_lost.unwrap_or(err));
                }
            }
        }
        if let Some(reply) = held {
            return Ok(reply);
        }
        Err(original_lost.or(last).unwrap_or(ClusterError::NotFound))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[expect(clippy::disallowed_methods, reason = "the test runs real threads")]
    fn keyed_refs_keep_at_most_their_bound_under_concurrent_gets() {
        let refs =
            KeyedRefs::<crate::Unaddressed>::new(WeakCluster(std::sync::Weak::new()), "k", &Placement::default(), 8);
        std::thread::scope(|threads| {
            for t in 0..8u64 {
                let refs = refs.clone();
                threads.spawn(move || {
                    let mut at = t;
                    for _ in 0..2000 {
                        at = at.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
                        let _ = refs.get(&format!("key-{}", (at >> 33) % 100), Bytes::new());
                        assert!(refs.len() <= 8, "{refs:?}");
                    }
                });
            }
        });
        assert!((1..=8).contains(&refs.len()), "{refs:?}");
        // The key got last is always kept: the same reference comes back.
        let last = refs.get("last", Bytes::new());
        assert!(Arc::ptr_eq(&last.0, &refs.get("last", Bytes::new()).0));
    }
}
