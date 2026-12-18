//! Sessions to peers, the endpoint registry, and the call protocol.
//!
//! Each known peer has a task per lane that owns that lane's outgoing session while calls use it: dial, serve, redial
//! with backoff. It ends when the link goes idle for `idle_link_timeout` or the node leaves the view, and the next call
//! starts another. The `Control` task is also the failure detector — the transport keepalive ends a dead session, and
//! a failed redial marks the member unreachable. After a session that went silent, so does a redial that has not
//! connected within a keepalive interval. A `Live` or `Bulk` task dials the boot `Control` is up to, once it is, and
//! closes when `Control` goes down; its own failures fail only its calls.

#[cfg(axon_loom)]
use loom::sync::atomic::AtomicU8;
use std::borrow::Borrow;
use std::collections::{BTreeMap, HashMap, btree_map};
use std::future::Future;
use std::hash::{BuildHasherDefault, Hasher};
use std::net::SocketAddr;
use std::ops::Deref;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
#[cfg(not(axon_loom))]
use std::sync::atomic::AtomicU8;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering, Ordering::Relaxed};
use std::sync::{Arc, OnceLock, Weak};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use axon::trace::{Scoped, enter, unix_micros};
use axon::{
    AtomicHistogram, DeadLetter, DeadLetters, Histogram, HistogramSnapshot, Span, SpanKind, Stream, TraceContext,
    Tracer,
};
use axon_net::rustls::pki_types::ServerName;
use axon_net::rustls::{ClientConfig, ServerConfig};
use axon_net::{
    AcceptLimits, Backoff, ClientTls, DialError, Error, Frame, Lane, Listener, ListenerStatsReader, Peer, PeerAuth,
    Receiver, Redial, Sender, ServerTls, SessionStats, SubmitReason, Timeout,
};
pub use axon_net::{Tls, TlsFiles};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use parking_lot::{Mutex, RwLock};
use tokio::runtime::Handle;
use tokio::sync::{Notify, oneshot, watch};
use tokio::time::{Instant, timeout_at};

use crate::discovery::NodeRecord;
use crate::membership::Membership;
use crate::wire::*;
use crate::{CallError, Rejection};

mod meter;
mod parts;
pub use meter::LinkMeter;
use meter::{LinkMeters, Meters};
use parts::{Body, Flow, Grants};
pub use parts::{Parts, Upload};

/// What a peer asks: to call an endpoint, to start an actor of a kind, or where a key of a kind runs, which
/// `Cluster::watch_key` asks once per hold.
pub enum Action<'a> {
    Call { name: &'a str },
    Spawn { kind: &'a str },
    Watch { kind: &'a str },
}

/// Decides what an authenticated peer may do. Without one, every authenticated peer may do anything. It runs on the
/// I/O path, a call's check under the lock that finds its endpoint: it must not block or call into the `Cluster`.
pub trait Authorizer: Send + Sync + 'static {
    fn authorize(&self, peer: &Peer, action: Action<'_>) -> bool;
}

/// A node is dialled by its id when that is a server name, else by its address.
fn dial_name(id: &str, address: SocketAddr) -> ServerName<'static> {
    ServerName::try_from(id.to_owned()).unwrap_or_else(|_| address.ip().into())
}

/// The longest a call's budget runs: a longer one is cut to it, rather than overflow an `Instant` or the wire's
/// microseconds.
pub(crate) const LONGEST: Duration = Duration::from_secs(86_400 * 365 * 30);

/// Deterministic fast integer hasher for monotonic `u64` endpoint ids.
#[derive(Default)]
struct U64Hasher(u64);

impl Hasher for U64Hasher {
    #[inline]
    fn finish(&self) -> u64 {
        self.0
    }

    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        for &b in bytes {
            self.0 = self.0.wrapping_mul(0x517c_c1b7_2722_0a95).wrapping_add(u64::from(b));
        }
    }

    #[inline]
    fn write_u64(&mut self, i: u64) {
        self.0 = i.wrapping_mul(0x517c_c1b7_2722_0a95);
    }
}

type U64BuildHasher = BuildHasherDefault<U64Hasher>;

const HOT_SHARDS: usize = 32;
const BUDGET_CHUNK: usize = 32;

/// A number per thread, in the order threads first ask: which shard of a hot counter or free list the thread uses.
/// It only spreads writers over cache lines. Nothing a caller or a peer can tell apart depends on it, so a
/// simulation is the same on whichever thread it runs.
#[inline]
fn thread_shard() -> usize {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    thread_local! {
        static SHARD: usize = NEXT.fetch_add(1, Relaxed);
    }
    SHARD.with(|&s| s)
}

#[repr(align(64))]
#[derive(Default)]
struct BudgetShard(AtomicUsize);

/// Non-blocking bounded concurrency slot counter replacing `tokio::sync::Semaphore` where permits are never awaited.
#[repr(align(64))]
pub(super) struct Budget {
    limit: usize,
    in_use: AtomicUsize,
    shards: [BudgetShard; HOT_SHARDS],
    reclaim_lock: Mutex<()>,
}

impl Budget {
    fn new(limit: usize) -> Self {
        Self {
            limit,
            in_use: AtomicUsize::new(0),
            shards: std::array::from_fn(|_| BudgetShard::default()),
            reclaim_lock: Mutex::new(()),
        }
    }

    #[inline]
    fn try_acquire_direct(&self) -> bool {
        let mut cur = self.in_use.load(Relaxed);
        while cur < self.limit {
            match self.in_use.compare_exchange_weak(cur, cur + 1, Ordering::Acquire, Relaxed) {
                Ok(_) => return true,
                Err(next) => cur = next,
            }
        }
        false
    }

    #[inline]
    fn try_acquire(&self) -> bool {
        if self.limit < BUDGET_CHUNK {
            return self.try_acquire_direct();
        }
        let shard = &self.shards[thread_shard() & (HOT_SHARDS - 1)].0;
        let mut avail = shard.load(Relaxed);
        while avail > 0 {
            match shard.compare_exchange_weak(avail, avail - 1, Ordering::Acquire, Relaxed) {
                Ok(_) => return true,
                Err(next) => avail = next,
            }
        }
        self.try_acquire_refill(shard)
    }

    #[cold]
    fn try_acquire_refill(&self, shard: &AtomicUsize) -> bool {
        let mut cur = self.in_use.load(Relaxed);
        while cur < self.limit {
            let take = BUDGET_CHUNK.min(self.limit - cur);
            match self.in_use.compare_exchange_weak(cur, cur + take, Ordering::Acquire, Relaxed) {
                Ok(_) => {
                    if take > 1 {
                        shard.fetch_add(take - 1, Ordering::Release);
                    }
                    return true;
                }
                Err(next) => cur = next,
            }
        }
        // At the limit: the permits threads keep spare count against it, so they are taken back.
        self.reclaim();
        self.try_acquire_direct()
    }

    /// Takes back the permits threads keep spare and returns how many are then counted as held. One at a time, so
    /// that a thread at the limit does not find it still full of what another is taking back.
    fn reclaim(&self) -> usize {
        let _one = self.reclaim_lock.lock();
        let spare: usize = self.shards.iter().map(|s| s.0.swap(0, Ordering::AcqRel)).sum();
        self.in_use.fetch_sub(spare, Ordering::AcqRel) - spare
    }

    #[inline]
    fn acquire_guard(&self) -> Option<BudgetGuard<'_>> {
        self.try_acquire().then(|| BudgetGuard(self))
    }

    #[inline]
    fn try_acquire_owned(self: &Arc<Self>) -> Option<OwnedBudgetPermit> {
        self.try_acquire().then(|| OwnedBudgetPermit(self.clone()))
    }

    #[inline]
    fn release(&self) {
        if self.limit < BUDGET_CHUNK {
            self.in_use.fetch_sub(1, Ordering::Release);
            return;
        }
        let shard = &self.shards[thread_shard() & (HOT_SHARDS - 1)].0;
        let prev = shard.fetch_add(1, Ordering::Release);
        if prev + 1 >= BUDGET_CHUNK * 2 {
            self.release_flush(shard);
        }
    }

    #[cold]
    fn release_flush(&self, shard: &AtomicUsize) {
        let mut cur = shard.load(Relaxed);
        while cur >= BUDGET_CHUNK {
            match shard.compare_exchange_weak(cur, cur - BUDGET_CHUNK, Ordering::AcqRel, Relaxed) {
                Ok(_) => {
                    self.in_use.fetch_sub(BUDGET_CHUNK, Ordering::Release);
                    return;
                }
                Err(next) => cur = next,
            }
        }
    }

    /// The permits held: never fewer than are, and exactly as many once no thread is taking or giving one back. A
    /// drain waits for this to reach zero, so it must not read low while a permit moves between a thread's spare
    /// ones and the count, which reading the two apart did.
    fn in_use(&self) -> usize {
        if self.limit < BUDGET_CHUNK { self.in_use.load(Ordering::Acquire) } else { self.reclaim() }
    }
}

struct BudgetGuard<'a>(&'a Budget);

impl Drop for BudgetGuard<'_> {
    #[inline]
    fn drop(&mut self) {
        self.0.release();
    }
}

pub(super) struct OwnedBudgetPermit(Arc<Budget>);

impl Drop for OwnedBudgetPermit {
    #[inline]
    fn drop(&mut self) {
        self.0.release();
    }
}

struct CachedEndpoint {
    endpoint: u64,
    protocol: u64,
    schema: u16,
    admit: Weak<AdmitFn>,
}

/// Per-link 2-slot weak endpoint cache on `serve()`'s single consumer task.
#[derive(Default)]
struct InboundCache {
    version: u64,
    slots: [Option<CachedEndpoint>; 2],
    next: u8,
}

impl InboundCache {
    #[inline]
    fn get(&self, version: u64, endpoint: u64) -> Option<(u64, u16, Admit)> {
        if self.version != version {
            return None;
        }
        for slot in self.slots.iter().flatten() {
            if slot.endpoint == endpoint
                && let Some(admit) = slot.admit.upgrade()
            {
                return Some((slot.protocol, slot.schema, admit));
            }
        }
        None
    }

    fn put(&mut self, version: u64, endpoint: u64, protocol: u64, schema: u16, admit: &Admit) {
        if self.version != version {
            self.version = version;
            self.slots = [None, None];
            self.next = 0;
        }
        let idx = (self.next & 1) as usize;
        self.next = self.next.wrapping_add(1);
        self.slots[idx] = Some(CachedEndpoint { endpoint, protocol, schema, admit: Arc::downgrade(admit) });
    }
}

enum InboundTarget {
    Directory,
    Admit(Admit),
    Reject(Rejection),
}

/// Runs `f` with `trace` entered, skipping TLS writes when both `trace` and the ambient context are absent.
#[inline]
fn enter_if_traced<T>(trace: Option<TraceContext>, f: impl FnOnce() -> T) -> T {
    if trace.is_none() && TraceContext::current().is_none() { f() } else { enter(trace, f) }
}
/// The verdict on a message that has to wait for its actor: a supervised one between generations.
pub(crate) type Waiting = Pin<Box<dyn Future<Output = Result<(), Rejection>> + Send>>;
type AdmitFn = dyn Fn(&Peer, Bytes, Option<Reply>) -> Result<Option<Waiting>, Rejection> + Send + Sync;
/// `Ok(None)` is admitted, `Ok(Some(wait))` once `wait` says so.
pub(crate) type Admit = Arc<AdmitFn>;

pub(crate) struct Entry {
    pub name: Arc<str>,
    pub protocol: u64,
    pub schema: u16,
    /// Where callers send: a call that comes on another lane is served all the same.
    pub lane: Lane,
    /// Monotonic publication fencing epoch (`0` for plain `publish` / `serve`).
    pub epoch: u64,
    pub admit: Admit,
}

#[derive(Default)]
pub(crate) struct Registry {
    by_id: HashMap<u64, Entry, U64BuildHasher>,
    /// One endpoint per schema a name is published at, in the order they were.
    by_name: HashMap<Arc<str>, Vec<u64>>,
    /// Here, under the lock every admission already takes, so that swapping it costs a call nothing.
    authorizer: Option<Arc<dyn Authorizer>>,
    /// The id and protocol of the endpoint withdrawn last in each of `RETIRED` slots, by `id % RETIRED`: what still
    /// comes for one counts under its protocol.
    retired: HashMap<u64, (u64, u64), U64BuildHasher>,
}

/// Slots of `Registry::retired`. Dynamic ids are handed out in turn, so an endpoint is remembered until one withdrawn
/// after it lands in its slot.
const RETIRED: u64 = 256;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Target {
    pub node: Arc<str>,
    pub incarnation: u128,
    pub endpoint: u64,
    /// The caller's contract, which the serving node compares with the endpoint's, and what the call's frames are
    /// metered under: `CONTROL_PROTOCOL` for the system endpoints.
    pub protocol: u64,
    pub schema: u16,
    pub lane: Lane,
}

pub(crate) enum Outcome {
    Reply(Bytes),
    End(u8),
}

impl Outcome {
    pub fn body(self) -> Result<Option<Bytes>, CallError> {
        match self {
            Outcome::Reply(body) => Ok(Some(body)),
            Outcome::End(code) => ended(code).map(|()| None),
        }
    }
}

fn ended(code: u8) -> Result<(), CallError> {
    match code {
        ADMITTED => Ok(()),
        NO_REPLY => Err(CallError::NoReply),
        code => Err(CallError::Rejected(Rejection::from_code(code))),
    }
}

fn end(id: u64, code: u8) -> Frame {
    static CODES: [u8; 9] = [0, 1, 2, 3, 4, 5, 6, 7, 8];
    let code = (code as usize).min(CODES.len() - 1);
    Frame { kind: END, id, payload: Bytes::from_static(&CODES[code..code + 1]), ..Frame::default() }
}

/// Cold streaming state for a request answered in parts or carrying an uploaded body.
struct ReplyExtra {
    /// Credit flow for a remote reply in parts.
    parts: Option<Arc<Flow>>,
    /// The body of a request in parts, until the handler takes it.
    body: Mutex<Option<Upload>>,
}

enum Sink {
    /// A remote reply on `link`; `has_permit` tracks the `max_inbound_replies` slot released before sending.
    Remote {
        link: Arc<Link>,
        protocol: u64,
        id: u64,
        has_permit: AtomicBool,
    },
    Local(Mutex<Option<oneshot::Sender<Outcome>>>),
    /// A reply in parts on this node: the reader's own flow.
    Flow(Arc<Flow>),
}

const PENDING: u8 = 0;
const ARMED: u8 = 1;
const DROPPED: u8 = 2;
const DONE: u8 = 3;

/// Which of the endpoint's return, the reply and its drop tells the caller: one of them, once. Each claims it with a
/// read-modify-write of this one atomic, and those are totally ordered even Relaxed; what is told synchronises in its
/// sink.
struct ReplyState(AtomicU8);

impl ReplyState {
    fn new() -> Self {
        Self(AtomicU8::new(PENDING))
    }

    /// The endpoint has returned: the END it owes the caller, if any. A reply dropped during a failed admission must
    /// surface as the rejection, not as `NoReply`, hence the states.
    fn settle(&self, admitted: Result<(), Rejection>) -> Option<u8> {
        match admitted {
            Ok(()) => match self.0.compare_exchange(PENDING, ARMED, Relaxed, Relaxed) {
                Err(DROPPED) => {
                    // DONE stays the only state after the caller is told, whoever calls next.
                    self.0.store(DONE, Relaxed);
                    Some(NO_REPLY)
                }
                _ => None,
            },
            Err(rejection) => (self.0.swap(DONE, Relaxed) != DONE).then_some(rejection as u8),
        }
    }

    /// Whether the reply is what the caller is told.
    fn reply(&self) -> bool {
        self.0.swap(DONE, Relaxed) != DONE
    }

    /// Whether dropping the reply unanswered owes the caller `NoReply`; before the endpoint returns, `settle` decides.
    fn drop_reply(&self) -> bool {
        self.0.compare_exchange(PENDING, DROPPED, Relaxed, Relaxed).is_err()
            && self.0.compare_exchange(ARMED, DONE, Relaxed, Relaxed).is_ok()
    }
}

struct ReplyCore {
    state: ReplyState,
    compress: AtomicBool,
    sink: Sink,
    /// The caller's, when it sent one, on this node's clock.
    deadline: Option<Instant>,
    max_payload: usize,
    /// Allocated only for requests using `Parts` or `Upload`.
    extra: Option<Box<ReplyExtra>>,
}

impl ReplyCore {
    fn new(sink: Sink, deadline: Option<Instant>, max_payload: usize, extra: Option<Box<ReplyExtra>>) -> Arc<Self> {
        Arc::new(Self {
            state: ReplyState::new(),
            compress: AtomicBool::new(false),
            sink,
            deadline,
            max_payload,
            extra,
        })
    }

    #[inline]
    fn flow(&self) -> Option<&Arc<Flow>> {
        match &self.sink {
            Sink::Remote { .. } => self.extra.as_ref().and_then(|e| e.parts.as_ref()),
            Sink::Flow(flow) => Some(flow),
            Sink::Local(_) => None,
        }
    }

    #[inline]
    fn release_permit(&self) -> bool {
        if let Sink::Remote { link, has_permit, .. } = &self.sink
            && has_permit.swap(false, Ordering::AcqRel)
        {
            link.replies.release();
            return true;
        }
        false
    }

    /// A reply in parts leaves the session's count, so the caller's next one finds room before it hears this end.
    #[inline]
    fn unlist(&self) {
        if self.extra.as_ref().is_some_and(|e| e.parts.is_some())
            && let Sink::Remote { link, id, .. } = &self.sink
            && let Some(streaming) = link.streaming_if_init()
        {
            streaming.producing.lock().remove(id);
        }
    }

    /// Frees the reply's slots and tells the caller nothing: it has gone.
    fn release(&self) {
        self.unlist();
        self.release_permit();
    }

    #[cold]
    fn finish_slow(
        link: &Arc<Link>,
        protocol: u64,
        had_permit: bool,
        err: axon_net::SubmitError,
        rest_frame: Option<Frame>,
    ) {
        // A full outbox costs this one reply a bounded wait, never the session. It waits holding a slot again, so
        // what waits stays bounded; with none free it is dropped, and its caller times out.
        if err.reason == SubmitReason::Full
            && had_permit
            && let Some(permit) = link.replies.try_acquire_owned()
        {
            // The link, not only its sender: its meters take what this sends before they close.
            let (owned, at) = (link.clone(), Instant::now() + link.write_timeout);
            let mut rest = Vec::with_capacity(1 + usize::from(rest_frame.is_some()));
            rest.push(err.frame);
            if let Some(frame) = rest_frame {
                rest.push(frame);
            }
            link.tokio.spawn(async move {
                for frame in rest {
                    if owned.meters.submit(protocol, &owned.sender, frame, Some(at)).await.is_err() {
                        break;
                    }
                }
                drop(permit);
            });
        }
    }

    fn finish(&self, outcome: Outcome) {
        if let Some(extra) = &self.extra {
            // A body the handler did not take is stopped: it answered without it.
            let body = extra.body.lock().take();
            drop(body);
        }
        // The slot is free before the answer can reach the caller, so the caller's next call finds it.
        let had_permit = self.release_permit();
        self.unlist();
        match &self.sink {
            Sink::Local(tx) => drop(tx.lock().take().map(|tx| tx.send(outcome))),
            Sink::Flow(flow) => match outcome {
                Outcome::Reply(part) => {
                    flow.push(part);
                    flow.end(Ok(()));
                }
                Outcome::End(code) => flow.end(ended(code)),
            },
            Sink::Remote { link, protocol, id, .. } => {
                if let Some(flow) = self.extra.as_ref().and_then(|e| e.parts.as_ref()) {
                    // A caller that stopped its reply in parts hears nothing more.
                    if flow.stopped() {
                        return;
                    }
                    let compress = self.compress.load(Relaxed);
                    let (first, second) = match outcome {
                        Outcome::Reply(payload) => (
                            Frame { kind: PART, id: *id, payload, compress, ..Frame::default() },
                            Some(end(*id, ADMITTED)),
                        ),
                        Outcome::End(code) => (end(*id, code), None),
                    };
                    if let Err(e) = link.meters.try_submit(*protocol, &link.sender, first) {
                        Self::finish_slow(link, *protocol, had_permit, e, second);
                    } else if let Some(last) = second
                        && let Err(e) = link.meters.try_submit(*protocol, &link.sender, last)
                    {
                        Self::finish_slow(link, *protocol, had_permit, e, None);
                    }
                    return;
                }
                let frame = match outcome {
                    Outcome::Reply(payload) => Frame {
                        kind: REPLY,
                        id: *id,
                        payload,
                        compress: self.compress.load(Relaxed),
                        ..Frame::default()
                    },
                    Outcome::End(code) => end(*id, code),
                };
                if let Err(e) = link.meters.try_submit(*protocol, &link.sender, frame) {
                    Self::finish_slow(link, *protocol, had_permit, e, None);
                }
            }
        }
    }

    /// Called once the endpoint has returned.
    #[inline]
    fn settle(&self, admitted: Result<(), Rejection>) {
        if let Some(code) = self.state.settle(admitted) {
            self.finish(Outcome::End(code));
        }
    }
}

impl Drop for ReplyCore {
    /// A request that expired waiting for its actor is dropped unanswered.
    fn drop(&mut self) {
        self.unlist();
        if let Sink::Remote { link, has_permit, .. } = &mut self.sink
            && *has_permit.get_mut()
        {
            link.replies.release();
        }
    }
}

/// What a [`ReplyCore`] holds for a plain request from a peer, in a slot of its link that the next such request
/// takes over: no allocation for each request, and none freed on the thread that answers. On a line of its own, as
/// the handler's thread writes it.
#[repr(align(64))]
struct ReplySlot {
    state: ReplyState,
    /// The [`ReplyRef`]s to it. At zero it is free, and nothing reads it until a request takes it again.
    refs: AtomicU8,
    compress: AtomicBool,
    has_permit: AtomicBool,
    id: AtomicU64,
    protocol: AtomicU64,
    max_payload: AtomicUsize,
    /// `0` when no deadline; otherwise `nanos_since_epoch + 1`.
    deadline_ns: AtomicU64,
}

impl Default for ReplySlot {
    fn default() -> Self {
        Self {
            state: ReplyState::new(),
            refs: AtomicU8::new(0),
            compress: AtomicBool::new(false),
            has_permit: AtomicBool::new(false),
            id: AtomicU64::new(0),
            protocol: AtomicU64::new(0),
            max_payload: AtomicUsize::new(0),
            deadline_ns: AtomicU64::new(0),
        }
    }
}

impl ReplySlot {
    #[inline]
    fn init(&self, id: u64, protocol: u64, max_payload: usize, deadline_ns: u64) {
        self.state.0.store(0, Relaxed);
        self.compress.store(false, Relaxed);
        self.has_permit.store(true, Relaxed);
        self.id.store(id, Relaxed);
        self.protocol.store(protocol, Relaxed);
        self.max_payload.store(max_payload, Relaxed);
        self.deadline_ns.store(deadline_ns, Relaxed);
        self.refs.store(1, Ordering::Release);
    }

    #[inline]
    fn release_permit(&self, link: &Link) -> bool {
        if self.has_permit.load(Relaxed) && self.has_permit.swap(false, Ordering::AcqRel) {
            link.replies.release();
            return true;
        }
        false
    }

    #[inline]
    fn finish(&self, link: &Arc<Link>, outcome: Outcome) {
        let had_permit = self.release_permit(link);
        let id = self.id.load(Relaxed);
        let protocol = self.protocol.load(Relaxed);
        let frame = match outcome {
            Outcome::Reply(payload) => {
                Frame { kind: REPLY, id, payload, compress: self.compress.load(Relaxed), ..Frame::default() }
            }
            Outcome::End(code) => end(id, code),
        };
        if let Err(e) = link.meters.try_submit(protocol, &link.sender, frame) {
            ReplyCore::finish_slow(link, protocol, had_permit, e, None);
        }
    }

    #[inline]
    fn deadline(&self, link: &Link) -> Option<Instant> {
        let ns = self.deadline_ns.load(Relaxed);
        (ns != 0).then(|| link.epoch + Duration::from_nanos(ns - 1))
    }
}

type ReplyChunk = OnceLock<Box<[ReplySlot]>>;

#[repr(align(64))]
struct AlignedReturned(Mutex<Vec<u32>>);

#[repr(align(64))]
struct AlignedNextId(AtomicU64);

struct ReplySlab {
    chunks: [ReplyChunk; NUM_OV_CHUNKS],
    returned: AlignedReturned,
    grow: Mutex<usize>,
}

impl ReplySlab {
    fn new() -> Self {
        Self {
            chunks: std::array::from_fn(|_| OnceLock::new()),
            returned: AlignedReturned(Mutex::new(Vec::new())),
            grow: Mutex::new(0),
        }
    }

    #[inline]
    fn slot(&self, idx: u32) -> &ReplySlot {
        let (chunk, off) = ov_to_chunk(idx as usize);
        &self.chunks[chunk].get().expect("allocated reply slot")[off]
    }

    #[inline]
    fn alloc(&self, local_free: &mut Vec<u32>) -> Option<u32> {
        if let Some(idx) = local_free.pop() {
            return Some(idx);
        }
        self.alloc_slow(local_free)
    }

    #[cold]
    fn alloc_slow(&self, local_free: &mut Vec<u32>) -> Option<u32> {
        {
            let mut ret = self.returned.0.lock();
            if !ret.is_empty() {
                std::mem::swap(local_free, &mut *ret);
            }
        }
        if let Some(idx) = local_free.pop() {
            return Some(idx);
        }
        let mut next = self.grow.lock();
        let chunk = *next;
        if chunk >= NUM_OV_CHUNKS {
            return None;
        }
        let (base, len) = ov_chunk_base_len(chunk);
        self.chunks[chunk]
            .get_or_init(|| (0..len).map(|_| ReplySlot::default()).collect::<Vec<_>>().into_boxed_slice());
        *next = chunk + 1;
        drop(next);
        local_free.reserve(len - 1);
        for i in (base + 1..base + len).rev() {
            local_free.push(i as u32);
        }
        Some(base as u32)
    }

    #[inline]
    fn release_ref(&self, link: &Link, idx: u32) {
        let slot = self.slot(idx);
        if slot.refs.fetch_sub(1, Ordering::AcqRel) == 1 {
            slot.release_permit(link);
            self.returned.0.lock().push(idx);
        }
    }
}

/// A reference to the state of a reply: the handler's [`Reply`] holds one, and what admitted the request another
/// until the endpoint has returned. A plain request from a peer has its state in a slot of the link, any other on
/// the heap. `L` is how a slot's link is held: borrowed where the request came in, which saves a count on it.
enum ReplyRef<L: Borrow<Arc<Link>> = Arc<Link>> {
    Pooled { link: L, slot: u32 },
    Heap(Arc<ReplyCore>),
}

impl<L: Borrow<Arc<Link>>> ReplyRef<L> {
    /// Its slot and the link it is on.
    #[inline]
    fn pooled(link: &L, slot: u32) -> (&Arc<Link>, &ReplySlot) {
        let link = link.borrow();
        (link, link.reply_slab().slot(slot))
    }

    /// Another reference, for the handler's [`Reply`] or a task.
    #[inline]
    fn share(&self) -> ReplyRef {
        match self {
            Self::Pooled { link, slot } => {
                let (link, s) = Self::pooled(link, *slot);
                s.refs.fetch_add(1, Relaxed);
                ReplyRef::Pooled { link: link.clone(), slot: *slot }
            }
            Self::Heap(core) => ReplyRef::Heap(core.clone()),
        }
    }

    #[inline]
    fn state(&self) -> &ReplyState {
        match self {
            Self::Pooled { link, slot } => &Self::pooled(link, *slot).1.state,
            Self::Heap(core) => &core.state,
        }
    }

    #[inline]
    fn max_payload(&self) -> usize {
        match self {
            Self::Pooled { link, slot } => Self::pooled(link, *slot).1.max_payload.load(Relaxed),
            Self::Heap(core) => core.max_payload,
        }
    }

    #[inline]
    fn deadline(&self) -> Option<Instant> {
        match self {
            Self::Pooled { link, slot } => {
                let (link, s) = Self::pooled(link, *slot);
                s.deadline(link)
            }
            Self::Heap(core) => core.deadline,
        }
    }

    #[inline]
    fn compress(&self) -> &AtomicBool {
        match self {
            Self::Pooled { link, slot } => &Self::pooled(link, *slot).1.compress,
            Self::Heap(core) => &core.compress,
        }
    }

    #[inline]
    fn finish(&self, outcome: Outcome) {
        match self {
            Self::Pooled { link, slot } => {
                let (link, s) = Self::pooled(link, *slot);
                s.finish(link, outcome);
            }
            Self::Heap(core) => core.finish(outcome),
        }
    }

    /// Called once the endpoint has returned.
    #[inline]
    fn settle(&self, admitted: Result<(), Rejection>) {
        if let Some(code) = self.state().settle(admitted) {
            self.finish(Outcome::End(code));
        }
    }
}

impl<L: Borrow<Arc<Link>>> Drop for ReplyRef<L> {
    #[inline]
    fn drop(&mut self) {
        if let Self::Pooled { link, slot } = self {
            let link = (*link).borrow();
            link.reply_slab().release_ref(link, *slot);
        }
    }
}

/// Answers `NoReply` when dropped unanswered.
struct Answer {
    core: ReplyRef,
    answered: bool,
}

impl Drop for Answer {
    #[inline]
    fn drop(&mut self) {
        if !self.answered && self.core.state().drop_reply() {
            self.core.finish(Outcome::End(NO_REPLY));
        }
    }
}

/// The handle a request hands to its actor, taking the reply before it is encoded: the contract's `Reply` behind an
/// [`ActorProtocol`], `Bytes` on a raw endpoint. Dropping it unanswered tells the caller `NoReply`.
pub struct Reply<R = Bytes> {
    answer: Answer,
    encode: fn(R) -> Result<Bytes, CallError>,
}

impl Reply {
    pub(crate) fn typed<R>(self, encode: fn(R) -> Result<Bytes, CallError>) -> Reply<R> {
        Reply { answer: self.answer, encode }
    }
}

impl<R> Reply<R> {
    /// Largest body the caller's session accepts.
    pub fn max_payload(&self) -> usize {
        self.answer.core.max_payload()
    }

    /// Whether the caller has stopped waiting: its deadline has passed, as this node reads it (on this node too), its
    /// session is gone, it stopped a reply in parts, or, on this node, it dropped the call. A handler that holds the
    /// reply across a job asks before the work, and drops the reply unanswered if so. Only
    /// [`request_within`](crate::RemoteRef::request_within) sends a deadline: a remote caller that sent none gave up at
    /// its own `request_timeout`, which this node does not see.
    pub fn is_abandoned(&self) -> bool {
        let core = &self.answer.core;
        core.deadline().is_some_and(|at| at <= Instant::now())
            || match core {
                ReplyRef::Pooled { link, .. } => !link.sender.is_active(),
                ReplyRef::Heap(core) => {
                    core.flow().is_some_and(|flow| flow.stopped())
                        || match &core.sink {
                            Sink::Local(tx) => tx.lock().as_ref().is_none_or(|tx| tx.is_closed()),
                            Sink::Remote { link, .. } => !link.sender.is_active(),
                            Sink::Flow(_) => false,
                        }
                }
            }
    }

    /// What is left, as this node reads it, of the deadline a [`request_within`](crate::RemoteRef::request_within)
    /// sent, zero once it has passed; `None` without one, as after a plain `request`.
    pub fn time_left(&self) -> Option<Duration> {
        self.answer.core.deadline().map(|at| at.saturating_duration_since(Instant::now()))
    }

    /// Asks for the reply to be compressed even on a session without a codec.
    pub fn compress(&self) {
        self.answer.core.compress().store(true, Relaxed);
    }

    /// The body of an [`upload`](crate::RemoteRef::upload), the first time it is asked for; `None` for any other
    /// request. Answering without taking it, or dropping it, stops the body. The answer may go at any point, before the
    /// body ends too.
    pub fn upload(&self) -> Option<Upload> {
        match &self.answer.core {
            ReplyRef::Pooled { .. } => None,
            ReplyRef::Heap(core) => core.extra.as_ref().and_then(|e| e.body.lock().take()),
        }
    }

    /// Never blocks. A reply that does not encode fails with the encoder's error, one over
    /// [`max_payload`](Self::max_payload) with `NotSent(Oversized)`, and either way the caller gets `NoReply`.
    /// A caller that has gone is not an error: the reply is dropped and this answers `Ok`. So an `Err` is about the
    /// reply itself, the caller has been told, and this `Reply` is spent: log it or ignore it, nothing else is owed.
    /// To a [`request_parts`](crate::RemoteRef::request_parts) it is one part.
    #[inline]
    pub fn send(mut self, reply: R) -> Result<(), CallError> {
        let body = (self.encode)(reply)?;
        let core = &self.answer.core;
        if body.len() > core.max_payload() {
            return Err(CallError::NotSent(SubmitReason::Oversized));
        }
        self.answer.answered = true;
        if core.state().reply() {
            core.finish(Outcome::Reply(body));
        }
        Ok(())
    }

    /// Answers a [`request_parts`](crate::RemoteRef::request_parts) with the parts `parts` yields, pulling the next
    /// only while the caller has credit for it: a caller holds at most 4 MiB and one part unread. The stream's end ends
    /// the reply. Any other ending cuts it, and the caller gets `NoReply` after the parts it has: an `Err` from the
    /// stream (returned), a part that does not encode (the encoder's error) or one over
    /// [`max_payload`](Self::max_payload) (`NotSent(Oversized)`), and the future dropped, polled or not, or a panic
    /// in it. `Ok` once the stream ended, and when the caller has gone: it stopped, its session closed or its deadline
    /// passed, which ends the future at once, even in the middle of a poll of the stream. Run it with
    /// `cx.submit_future`, so that a drain waits for it and a stop cuts it, or await it in a job. To a plain request it
    /// polls nothing: both the caller and the future get `Rejected(InvalidMessage)`.
    pub fn send_parts<S, E>(self, parts: S) -> impl Future<Output = Result<(), E>> + Send + 'static
    where
        S: axon::Stream<Item = Result<R, E>> + Send + 'static,
        E: From<CallError> + 'static,
        R: 'static,
    {
        parts::send(self, parts)
    }
}

/// A call waiting for its answer: one frame, or parts.
enum Waiter {
    One(oneshot::Sender<Outcome>),
    Parts(Arc<Flow>),
}

/// A flow on a link and its call's protocol.
type Metered = (Arc<Flow>, u64);

const SLOT_BITS: u32 = 20;
const SLOT_SHIFT: u32 = SLOT_BITS + 1;
const SLOT_MASK: u64 = (1 << SLOT_BITS) - 1;
/// Number of cache-line-aligned freelist/active shards in `OverflowSlots`.
const FREE_SHARDS: usize = 32;
/// Geometric overflow chunks: chunk 0 has 16 slots (`o = 0..16`), chunk `k >= 1` has `8 << k` slots (`o = 8<<k .. 16<<k`);
/// 16 chunks cover `524,288` overflow slots plus inline `slot0` (`< 1 << SLOT_BITS`).
const NUM_OV_CHUNKS: usize = 16;

#[inline]
fn ov_to_chunk(o: usize) -> (usize, usize) {
    if o < 16 {
        (0, o)
    } else {
        let bit = (usize::BITS - 1 - o.leading_zeros()) as usize;
        (bit - 3, o - (1 << bit))
    }
}

#[inline]
fn ov_chunk_base_len(chunk: usize) -> (usize, usize) {
    if chunk == 0 {
        (0, 16)
    } else {
        let n = 8usize << chunk;
        (n, n)
    }
}

enum SlotOutcome {
    Reply(Bytes),
    End(u8),
    Timeout,
    OutcomeUnknown,
}

impl SlotOutcome {
    #[inline]
    fn into_result(self) -> Result<Outcome, CallError> {
        match self {
            SlotOutcome::Reply(b) => Ok(Outcome::Reply(b)),
            SlotOutcome::End(code) => Ok(Outcome::End(code)),
            SlotOutcome::Timeout => Err(CallError::Timeout),
            SlotOutcome::OutcomeUnknown => Err(CallError::OutcomeUnknown),
        }
    }
}

#[derive(Default)]
struct SlotState {
    /// Active call id (`!= 0` while awaiting reply/close/timeout; `0` once settled or free).
    id: u64,
    /// Protocol id for `LinkMeters` accounting when the reply arrives.
    protocol: u64,
    /// Absolute deadline in nanos since `Engine::epoch` (`u64::MAX` until set by `start_request`).
    deadline_ns: u64,
    outcome: Option<SlotOutcome>,
    waker: Option<Waker>,
}

#[derive(Default)]
struct CallSlot {
    state: Mutex<SlotState>,
    done: AtomicBool,
}

#[repr(align(64))]
#[derive(Default)]
struct OverflowSlot(CallSlot);

#[repr(align(64))]
#[derive(Default)]
struct FreeShard {
    free: Mutex<Vec<u32>>,
}

#[repr(align(64))]
#[derive(Default)]
struct ActiveShard(AtomicUsize);

type SlotChunk = OnceLock<Box<[OverflowSlot]>>;

struct OverflowSlots {
    chunks: [SlotChunk; NUM_OV_CHUNKS],
    shards: [FreeShard; FREE_SHARDS],
    active: [ActiveShard; FREE_SHARDS],
    grow: Mutex<usize>,
    allocated: AtomicUsize,
}

impl OverflowSlots {
    fn new() -> Self {
        Self {
            chunks: std::array::from_fn(|_| OnceLock::new()),
            shards: std::array::from_fn(|_| FreeShard::default()),
            active: std::array::from_fn(|_| ActiveShard::default()),
            grow: Mutex::new(0),
            allocated: AtomicUsize::new(0),
        }
    }

    #[inline]
    fn slot(&self, o: usize) -> Option<&CallSlot> {
        let (chunk, off) = ov_to_chunk(o);
        self.chunks.get(chunk)?.get().and_then(|slice| slice.get(off)).map(|s| &s.0)
    }

    #[inline]
    fn alloc(&self, hint: usize) -> Option<u32> {
        let start = hint & (FREE_SHARDS - 1);
        for step in 0..FREE_SHARDS {
            let shard = &self.shards[(start + step) & (FREE_SHARDS - 1)];
            if let Some(mut free) = shard.free.try_lock()
                && let Some(idx) = free.pop()
            {
                return Some(idx);
            }
        }
        self.alloc_slow(start)
    }

    #[cold]
    fn alloc_slow(&self, start: usize) -> Option<u32> {
        for step in 0..FREE_SHARDS {
            let shard = &self.shards[(start + step) & (FREE_SHARDS - 1)];
            if let Some(idx) = shard.free.lock().pop() {
                return Some(idx);
            }
        }
        let mut next = self.grow.lock();
        // Another caller may have just grown and populated the shards while we waited on `grow`.
        for step in 0..FREE_SHARDS {
            let shard = &self.shards[(start + step) & (FREE_SHARDS - 1)];
            if let Some(idx) = shard.free.lock().pop() {
                return Some(idx);
            }
        }
        let chunk = *next;
        if chunk >= NUM_OV_CHUNKS {
            return None;
        }
        let (o_base, len) = ov_chunk_base_len(chunk);
        self.chunks[chunk]
            .get_or_init(|| (0..len).map(|_| OverflowSlot::default()).collect::<Vec<_>>().into_boxed_slice());
        *next = chunk + 1;
        self.allocated.store(o_base + len, Ordering::Release);
        drop(next);
        let first_idx = (o_base + 1) as u32;
        for shard_id in 0..FREE_SHARDS {
            let mut free = self.shards[shard_id].free.lock();
            for o in (o_base + 1..o_base + len).rev() {
                let idx = (o + 1) as u32;
                if (idx as usize) & (FREE_SHARDS - 1) == shard_id {
                    free.push(idx);
                }
            }
        }
        Some(first_idx)
    }
}

/// Zero-allocation direct-indexed correlation table for in-flight one-shot remote calls (`request`/`send`).
/// Single-in-flight callers use compact inline `slot0` with zero locks or extra allocations; higher concurrency spills
/// lazily into cache-line-aligned chunks with sharded freelists and active counters, keeping `more` read-only.
struct PendingTable {
    slot0: CallSlot,
    slot0_busy: AtomicBool,
    slot0_active: AtomicBool,
    more: OnceLock<Box<OverflowSlots>>,
}

impl PendingTable {
    fn new() -> Self {
        Self {
            slot0: CallSlot::default(),
            slot0_busy: AtomicBool::new(false),
            slot0_active: AtomicBool::new(false),
            more: OnceLock::new(),
        }
    }

    #[inline]
    fn slot(&self, idx: usize) -> Option<&CallSlot> {
        if idx == 0 {
            return Some(&self.slot0);
        }
        self.more.get()?.slot(idx - 1)
    }

    #[inline]
    fn alloc_slot(&self, hint: usize) -> Option<u32> {
        if let Some(ov) = self.more.get() {
            return ov.alloc(hint);
        }
        if !self.slot0_busy.load(Relaxed) && !self.slot0_busy.swap(true, Ordering::Acquire) {
            return Some(0);
        }
        self.more.get_or_init(|| Box::new(OverflowSlots::new())).alloc(hint)
    }

    #[inline]
    fn release_slot(&self, idx: u32) {
        if idx == 0 {
            self.slot0_busy.store(false, Ordering::Release);
            return;
        }
        if let Some(ov) = self.more.get() {
            ov.shards[(idx as usize) & (FREE_SHARDS - 1)].free.lock().push(idx);
        }
    }

    #[inline]
    fn inc_active(&self, slot_idx: u32) {
        if slot_idx == 0 {
            self.slot0_active.store(true, Ordering::SeqCst);
        } else if let Some(ov) = self.more.get() {
            ov.active[(slot_idx as usize) & (FREE_SHARDS - 1)].0.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[inline]
    fn dec_active(&self, slot_idx: usize) {
        if slot_idx == 0 {
            self.slot0_active.store(false, Ordering::Release);
        } else if let Some(ov) = self.more.get() {
            ov.active[slot_idx & (FREE_SHARDS - 1)].0.fetch_sub(1, Ordering::Release);
        }
    }

    fn active_count(&self) -> usize {
        let mut total = usize::from(self.slot0_active.load(Ordering::Acquire));
        if let Some(ov) = self.more.get() {
            for shard in &ov.active {
                total += shard.0.load(Ordering::Acquire);
            }
        }
        total
    }

    fn is_empty(&self) -> bool {
        if self.slot0_active.load(Ordering::SeqCst) {
            return false;
        }
        self.more.get().is_none_or(|ov| ov.active.iter().all(|s| s.0.load(Ordering::SeqCst) == 0))
    }

    /// Arms a slot for a new one-shot call and returns `(slot_idx, wire_id)`.
    #[inline]
    fn arm(&self, seq: u64, protocol: u64, deadline_ns: u64) -> Option<(u32, u64)> {
        self.arm_inner(seq, protocol, deadline_ns, None)
    }

    /// Arms a slot with the caller's initial waker already installed, saving a second lock before parking.
    #[inline]
    fn arm_with_waker(&self, seq: u64, protocol: u64, deadline_ns: u64, waker: Waker) -> Option<(u32, u64)> {
        self.arm_inner(seq, protocol, deadline_ns, Some(waker))
    }

    #[inline]
    fn arm_inner(&self, seq: u64, protocol: u64, deadline_ns: u64, waker: Option<Waker>) -> Option<(u32, u64)> {
        let slot_idx = self.alloc_slot(thread_shard())?;
        let id = (seq << SLOT_SHIFT) | (u64::from(slot_idx) << 1) | 1;
        let slot = self.slot(slot_idx as usize).expect("allocated slot");
        {
            let mut s = slot.state.lock();
            s.id = id;
            s.protocol = protocol;
            s.deadline_ns = deadline_ns;
            s.outcome = None;
            s.waker = waker;
            slot.done.store(false, Relaxed);
            self.inc_active(slot_idx);
        }
        Some((slot_idx, id))
    }

    fn sweep_slot(
        &self,
        slot_idx: usize,
        slot: &CallSlot,
        now_ns: u64,
        min_ns: &mut u64,
        to_wake: &mut Vec<(u64, Waker)>,
    ) {
        let mut s = slot.state.lock();
        if s.id == 0 {
            return;
        }
        if s.deadline_ns <= now_ns {
            let seq = s.id >> SLOT_SHIFT;
            s.id = 0;
            s.outcome = Some(SlotOutcome::Timeout);
            slot.done.store(true, Ordering::Release);
            self.dec_active(slot_idx);
            if let Some(waker) = s.waker.take() {
                to_wake.push((seq, waker));
            }
        } else if s.deadline_ns < *min_ns {
            *min_ns = s.deadline_ns;
        }
    }

    /// Expires all pending calls whose `deadline_ns <= now_ns` into `to_wake` and returns the earliest remaining
    /// `deadline_ns` (or `u64::MAX` if none remain).
    fn sweep_expired(&self, now_ns: u64, to_wake: &mut Vec<(u64, Waker)>) -> u64 {
        let mut min_ns = u64::MAX;
        self.sweep_slot(0, &self.slot0, now_ns, &mut min_ns, to_wake);
        if let Some(ov) = self.more.get() {
            let n = ov.allocated.load(Ordering::Acquire);
            for o in 0..n {
                let Some(slot) = ov.slot(o) else { break };
                self.sweep_slot(o + 1, slot, now_ns, &mut min_ns, to_wake);
            }
        }
        min_ns
    }

    fn fail_slot(&self, slot_idx: usize, slot: &CallSlot, to_wake: &mut Vec<(u64, Waker)>) {
        let mut s = slot.state.lock();
        if s.id != 0 {
            let seq = s.id >> SLOT_SHIFT;
            s.id = 0;
            s.outcome = Some(SlotOutcome::OutcomeUnknown);
            slot.done.store(true, Ordering::Release);
            self.dec_active(slot_idx);
            if let Some(waker) = s.waker.take() {
                to_wake.push((seq, waker));
            }
        }
    }

    /// Resolves all in-flight calls with `OutcomeUnknown` on session close, waking callers in deterministic call order.
    fn fail_all(&self) {
        if self.is_empty() {
            return;
        }
        let mut to_wake: Vec<(u64, Waker)> = Vec::new();
        self.fail_slot(0, &self.slot0, &mut to_wake);
        if let Some(ov) = self.more.get() {
            let n = ov.allocated.load(Ordering::Acquire);
            for o in 0..n {
                let Some(slot) = ov.slot(o) else { break };
                self.fail_slot(o + 1, slot, &mut to_wake);
            }
        }
        to_wake.sort_unstable_by_key(|(seq, _)| *seq);
        for (_, waker) in to_wake {
            waker.wake();
        }
    }
}

/// Cold streaming flow maps on a link, allocated lazily only when `Parts` or `Upload` is used.
#[derive(Default)]
pub(super) struct Streaming {
    /// Outbound streaming calls (`request_parts`, `upload`, `upload_parts`) keyed by even call id.
    parts: Mutex<BTreeMap<u64, (Waiter, u64)>>,
    /// The peer's requests answered in parts, by its call id: where its credit goes.
    pub(super) producing: Mutex<BTreeMap<u64, Metered>>,
    /// The bodies of the peer's requests in parts, by its call id, while their handlers read them.
    pub(super) bodies: Mutex<BTreeMap<u64, Metered>>,
    /// The bodies of this node's requests in parts, by call id: where the peer's credit goes.
    pub(super) uploading: Mutex<BTreeMap<u64, Metered>>,
}

pub(crate) struct LinkCache(RwLock<Weak<Link>>);

impl Default for LinkCache {
    fn default() -> Self {
        Self(RwLock::new(Weak::new()))
    }
}

impl Clone for LinkCache {
    fn clone(&self) -> Self {
        Self(RwLock::new(self.0.read().clone()))
    }
}

impl LinkCache {
    #[inline]
    fn get(&self) -> Option<Arc<Link>> {
        self.0.read().upgrade()
    }

    #[cold]
    fn set(&self, link: &Arc<Link>) {
        *self.0.write() = Arc::downgrade(link);
    }
}

#[derive(Default)]
struct RxMeterAcc {
    protocol: u64,
    frames: u64,
    bytes: u64,
}

impl RxMeterAcc {
    #[inline]
    fn record(&mut self, meters: &LinkMeters, protocol: u64, bytes: u64) {
        if self.frames > 0 && self.protocol != protocol {
            meters.received_batch(self.protocol, self.frames, self.bytes);
            self.frames = 0;
            self.bytes = 0;
        }
        self.protocol = protocol;
        self.frames += 1;
        self.bytes += bytes;
    }

    #[inline]
    fn flush(&mut self, meters: &LinkMeters) {
        if self.frames > 0 {
            meters.received_batch(self.protocol, self.frames, self.bytes);
            self.frames = 0;
            self.bytes = 0;
        }
    }
}

pub(crate) struct Link {
    pub sender: Sender,
    pub outgoing: bool,
    /// Runs `ClusterConfig::near`'s timings.
    near: bool,
    /// True while this outgoing link is the active `LinkState::Up` session in its `PeerSlot`.
    current: AtomicBool,
    /// Shared liveness flag of the `Control` boot this outgoing link belongs to (`None` for incoming links).
    boot_flag: Option<Arc<AtomicBool>>,
    /// Direct-indexed correlation table for in-flight one-shot calls. Lazy so incoming links allocate nothing.
    pending: OnceLock<Box<PendingTable>>,
    /// Streaming flows, allocated only when a streaming call uses this link.
    streaming: OnceLock<Box<Streaming>>,
    /// Direct-indexed reusable slab for plain remote one-shot replies. Lazy so outgoing-only links allocate nothing.
    reply_slab: OnceLock<Box<ReplySlab>>,
    /// Its protocols' and its session's, taken into its region's when it is dropped.
    pub(super) meters: Arc<LinkMeters>,
    /// Shared inbound reply concurrency budget, runtime handle, and outbox wait timeout for `ReplyCore`.
    replies: Arc<Budget>,
    tokio: Handle,
    write_timeout: Duration,
    epoch: Instant,
    /// Sampled request round trips on this link, allocated lazily on first sample.
    rtt: OnceLock<Box<AtomicHistogram>>,
    /// Endpoints the peer said are gone, by `id % 256`: allocated lazily on first withdrawn tell.
    gone: OnceLock<Box<[AtomicU64; 256]>>,
    /// Monotonic call sequence starting at 1 (`calls()` is `next_id - 1`).
    next_id: AlignedNextId,
}

impl Link {
    fn new(
        sender: Sender,
        (outgoing, near): (bool, bool),
        boot_flag: Option<Arc<AtomicBool>>,
        meters: Arc<LinkMeters>,
        replies: Arc<Budget>,
        tokio: Handle,
        (write_timeout, epoch): (Duration, Instant),
    ) -> Arc<Self> {
        Arc::new(Self {
            sender,
            outgoing,
            near,
            current: AtomicBool::new(outgoing),
            boot_flag,
            pending: OnceLock::new(),
            streaming: OnceLock::new(),
            reply_slab: OnceLock::new(),
            meters,
            replies,
            tokio,
            write_timeout,
            epoch,
            rtt: OnceLock::new(),
            gone: OnceLock::new(),
            next_id: AlignedNextId(AtomicU64::new(1)),
        })
    }

    #[inline]
    fn calls(&self) -> u64 {
        self.next_id.0.load(Relaxed).saturating_sub(1)
    }

    #[inline]
    fn next_seq(&self) -> u64 {
        self.next_id.0.fetch_add(1, Relaxed)
    }

    #[inline]
    fn is_usable(&self) -> bool {
        self.current.load(Ordering::Acquire)
            && self.sender.is_active()
            && self.boot_flag.as_ref().is_none_or(|flag| flag.load(Ordering::Acquire))
    }

    fn mark_stale(&self) {
        self.current.store(false, Ordering::Release);
        if self.sender.peer().lane == Lane::Control
            && let Some(flag) = &self.boot_flag
        {
            flag.store(false, Ordering::Release);
        }
    }

    #[inline]
    fn pending_table(&self) -> &PendingTable {
        self.pending.get_or_init(|| Box::new(PendingTable::new()))
    }

    #[inline]
    fn reply_slab(&self) -> &ReplySlab {
        self.reply_slab.get_or_init(|| Box::new(ReplySlab::new()))
    }

    #[inline]
    pub(super) fn remove_streaming_pending(&self, id: u64) {
        if let Some(streaming) = self.streaming_if_init() {
            streaming.parts.lock().remove(&id);
        }
    }

    #[inline]
    fn pending_len(&self) -> usize {
        let one = self.pending.get().map_or(0, |pending| pending.active_count());
        let parts = self.streaming_if_init().map_or(0, |streaming| streaming.parts.lock().len());
        one + parts
    }

    #[inline]
    fn pending_is_empty(&self) -> bool {
        self.pending.get().is_none_or(|pending| pending.is_empty())
            && self.streaming_if_init().is_none_or(|streaming| streaming.parts.lock().is_empty())
    }

    #[inline]
    pub(super) fn streaming(&self) -> &Streaming {
        self.streaming.get_or_init(|| Box::new(Streaming::default()))
    }

    #[inline]
    pub(super) fn streaming_if_init(&self) -> Option<&Streaming> {
        self.streaming.get().map(|s| &**s)
    }

    /// Counts a frame in on its call's protocol, or on 0 when the call has gone.
    #[inline]
    fn received(&self, protocol: Option<u64>, frame: &Frame) {
        self.meters.received(protocol.unwrap_or(0), frame);
    }

    #[inline]
    fn is_gone(&self, endpoint: u64) -> bool {
        self.gone.get().is_some_and(|gone| gone[endpoint as usize % 256].load(Relaxed) == endpoint)
    }

    #[cold]
    fn mark_gone(&self, endpoint: u64) {
        let gone = self.gone.get_or_init(|| Box::new([const { AtomicU64::new(0) }; 256]));
        gone[endpoint as usize % 256].store(endpoint, Relaxed);
    }

    #[cold]
    fn record_rtt(&self, rtt: Duration) {
        self.rtt.get_or_init(|| Box::new(AtomicHistogram::default())).record(rtt);
    }

    fn complete(&self, frame: Frame, rx_acc: &mut RxMeterAcc) {
        if frame.id & 1 != 0 {
            let slot_idx = ((frame.id >> 1) & SLOT_MASK) as usize;
            if let Some(pending) = self.pending.get()
                && let Some(slot) = pending.slot(slot_idx)
            {
                let rx_bytes = LinkMeters::frame_bytes(&frame);
                let matched = {
                    let mut s = slot.state.lock();
                    if s.id == frame.id {
                        s.id = 0;
                        let protocol = s.protocol;
                        s.outcome = Some(match frame.kind {
                            REPLY => SlotOutcome::Reply(frame.payload),
                            _ => SlotOutcome::End(
                                frame.payload.first().copied().unwrap_or(Rejection::InvalidMessage as u8),
                            ),
                        });
                        slot.done.store(true, Ordering::Release);
                        let waker = s.waker.take();
                        pending.dec_active(slot_idx);
                        Some((protocol, waker))
                    } else {
                        None
                    }
                };
                if let Some((protocol, waker)) = matched {
                    rx_acc.record(&self.meters, protocol, rx_bytes);
                    if let Some(waker) = waker {
                        waker.wake();
                    }
                    return;
                }
                rx_acc.record(&self.meters, 0, rx_bytes);
                return;
            }
        }
        self.complete_cold(frame);
    }

    #[cold]
    fn complete_cold(&self, frame: Frame) {
        let entry = self.streaming_if_init().and_then(|streaming| streaming.parts.lock().remove(&frame.id));
        let Some((waiter, protocol)) = entry else {
            self.received(None, &frame);
            // Nobody waits on a tell: its END only ever names an endpoint that is gone. The system endpoints never are.
            if frame.kind == END
                && frame.payload[..] == [Rejection::UnknownActor as u8]
                && frame.protocol >= FIRST_DYNAMIC
            {
                self.mark_gone(frame.protocol);
            }
            return;
        };
        self.meters.received(protocol, &frame);
        let outcome = match frame.kind {
            REPLY => Outcome::Reply(frame.payload),
            _ => Outcome::End(frame.payload.first().copied().unwrap_or(Rejection::InvalidMessage as u8)),
        };
        match (waiter, outcome) {
            (Waiter::One(tx), outcome) => drop(tx.send(outcome)),
            (Waiter::Parts(flow), Outcome::End(code)) => flow.end(ended(code)),
            // A reply in parts never ends in one frame.
            (Waiter::Parts(flow), Outcome::Reply(_)) => {
                flow.end(Err(CallError::OutcomeUnknown));
                self.sender.close();
            }
        }
    }

    /// A part past its reader's credit, or one to a call that is not in parts, closes the session. One to a call or a
    /// body that has ended is dropped: its reader stopped it.
    fn part(&self, frame: Frame) {
        let fits = if frame.kind & BODY != 0 {
            if let Some(streaming) = self.streaming_if_init() {
                let bodies = streaming.bodies.lock();
                let body = bodies.get(&frame.id);
                self.received(body.map(|b| b.1), &frame);
                body.is_none_or(|(flow, _)| flow.push(frame.payload))
            } else {
                self.received(None, &frame);
                true
            }
        } else if frame.id & 1 != 0 {
            // A PART for an active one-shot call closes the session; one for an already-ended call is dropped.
            let slot_idx = ((frame.id >> 1) & SLOT_MASK) as usize;
            let active_proto = self.pending.get().and_then(|p| p.slot(slot_idx)).and_then(|slot| {
                let s = slot.state.lock();
                (s.id == frame.id).then_some(s.protocol)
            });
            self.received(active_proto, &frame);
            active_proto.is_none()
        } else if let Some(streaming) = self.streaming_if_init() {
            let parts = streaming.parts.lock();
            let call = parts.get(&frame.id);
            self.received(call.map(|c| c.1), &frame);
            match call {
                Some((Waiter::Parts(flow), _)) => flow.push(frame.payload),
                Some((Waiter::One(_), _)) => false,
                None => true,
            }
        } else {
            self.received(None, &frame);
            true
        };
        if !fits {
            self.sender.close();
        }
    }

    /// The end of a body: one byte, `ADMITTED` or `NO_REPLY`.
    fn body_end(&self, frame: Frame) {
        let flow = if let Some(streaming) = self.streaming_if_init() {
            let bodies = streaming.bodies.lock();
            let body = bodies.get(&frame.id);
            self.received(body.map(|b| b.1), &frame);
            body.map(|(flow, _)| flow.clone())
        } else {
            self.received(None, &frame);
            None
        };
        let code = match frame.payload[..] {
            [code @ (ADMITTED | NO_REPLY)] => code,
            _ => return self.sender.close(),
        };
        if let Some(flow) = flow {
            flow.end(ended(code));
        }
    }

    fn credit(&self, frame: Frame) {
        let flow = if let Some(streaming) = self.streaming_if_init() {
            let flows = if frame.kind & BODY != 0 { &streaming.uploading } else { &streaming.producing };
            let flows = flows.lock();
            let entry = flows.get(&frame.id);
            self.received(entry.map(|e| e.1), &frame);
            entry.map(|(flow, _)| flow.clone())
        } else {
            self.received(None, &frame);
            None
        };
        let Ok(credit) = <[u8; 4]>::try_from(&frame.payload[..]).map(u32::from_be_bytes) else {
            return self.sender.close();
        };
        match flow {
            Some(flow) if credit == 0 => _ = flow.stop(),
            Some(flow) => flow.grant(credit),
            None => {}
        }
    }
}

impl Drop for Link {
    fn drop(&mut self) {
        self.mark_stale();
        self.meters.close();
    }
}

/// Guard for an in-flight one-shot remote call in `PendingTable`, releasing its slot on completion or drop.
struct RemoteSlotGuard {
    link: Arc<Link>,
    slot_idx: u32,
    id: u64,
    started: Option<Instant>,
    done: bool,
    /// True when `arm_with_waker` already stored this poll's `cx.waker()` and no yield occurred in between.
    waker_fresh: bool,
}

impl RemoteSlotGuard {
    #[inline]
    fn poll(&mut self, engine: &Engine, cx: &mut Context<'_>) -> Poll<Result<Outcome, CallError>> {
        let pending = self.link.pending_table();
        let slot = pending.slot(self.slot_idx as usize).expect("allocated slot");
        if self.waker_fresh {
            self.waker_fresh = false;
            if !slot.done.load(Ordering::Acquire) {
                return Poll::Pending;
            }
        }
        let ready = {
            let mut s = slot.state.lock();
            if let Some(outcome) = s.outcome.take() {
                Some(outcome)
            } else {
                if !s.waker.as_ref().is_some_and(|w| w.will_wake(cx.waker())) {
                    s.waker = Some(cx.waker().clone());
                }
                None
            }
        };
        let Some(outcome) = ready else {
            return Poll::Pending;
        };
        self.done = true;
        pending.release_slot(self.slot_idx);
        if let Some(at) = self.started
            && !matches!(outcome, SlotOutcome::Timeout)
        {
            let rtt = at.elapsed();
            self.link.record_rtt(rtt);
            engine.counters.rtt_by_lane[self.link.sender.peer().lane as usize].record(rtt);
        }
        Poll::Ready(outcome.into_result())
    }
}

impl Drop for RemoteSlotGuard {
    fn drop(&mut self) {
        if self.done {
            return;
        }
        let pending = self.link.pending_table();
        let slot = pending.slot(self.slot_idx as usize).expect("allocated slot");
        {
            let mut s = slot.state.lock();
            if s.id == self.id {
                s.id = 0;
                s.waker = None;
                pending.dec_active(self.slot_idx as usize);
            } else {
                s.outcome = None;
                s.waker = None;
            }
        }
        pending.release_slot(self.slot_idx);
    }
}

enum AdmittedWait {
    Remote(RemoteSlotGuard),
    Local(oneshot::Receiver<Outcome>),
}

/// Where an admitted request's answer comes, and on another node its slot on the session, taken back when the wait
/// ends without the answer, with when it was sent where its round trip is sampled.
struct Admitted {
    wait: AdmittedWait,
}

impl Admitted {
    fn set_deadline(&mut self, engine: &Arc<Engine>, due: Instant) {
        if let AdmittedWait::Remote(guard) = &self.wait {
            let due_ns = engine.deadline_ns(due);
            let pending = guard.link.pending_table();
            let slot = pending.slot(guard.slot_idx as usize).expect("allocated slot");
            let mut s = slot.state.lock();
            if s.id == guard.id {
                s.deadline_ns = due_ns;
                drop(s);
                std::sync::atomic::fence(Ordering::SeqCst);
                engine.arm_deadline(due_ns);
            }
        }
    }

    /// Until the answer, or `deadline` where there is one: a remote one is the slot's, which `set_deadline` armed.
    async fn wait(mut self, engine: &Engine, deadline: Option<Instant>) -> Result<Outcome, CallError> {
        match &mut self.wait {
            AdmittedWait::Local(rx) => {
                let outcome = match deadline {
                    Some(deadline) => timeout_at(deadline, rx).await.map_err(|_| CallError::Timeout)?,
                    None => rx.await,
                };
                outcome.map_err(|_| CallError::OutcomeUnknown)
            }
            AdmittedWait::Remote(guard) => std::future::poll_fn(|cx| guard.poll(engine, cx)).await,
        }
    }
}

pub(crate) enum TryTellFast {
    Done(Result<(), CallError>),
    NeedAsync(Bytes),
    WaitLocal(Waiting),
}

pub(crate) enum StartRequestFast<'a> {
    Done(Result<Option<Bytes>, CallError>),
    NeedAsync(Bytes),
    InFlight(FastRequest<'a>),
}

enum FastRequestKind {
    Remote(RemoteSlotGuard),
    Local(oneshot::Receiver<Outcome>),
    LocalWait { wait: Waiting, core: Arc<ReplyCore>, rx: oneshot::Receiver<Outcome> },
}

pub(crate) struct FastRequest<'a> {
    engine: &'a Engine,
    _permit: BudgetGuard<'a>,
    kind: FastRequestKind,
    ended: bool,
}

impl FastRequest<'_> {
    #[inline]
    pub(crate) fn is_local(&self) -> bool {
        !matches!(self.kind, FastRequestKind::Remote(_))
    }

    #[inline]
    pub(crate) fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Result<Option<Bytes>, CallError>> {
        let res = match &mut self.kind {
            FastRequestKind::Remote(guard) => match guard.poll(self.engine, cx) {
                Poll::Ready(out) => out.and_then(Outcome::body),
                Poll::Pending => return Poll::Pending,
            },
            FastRequestKind::Local(rx) => match Pin::new(rx).poll(cx) {
                Poll::Ready(Ok(outcome)) => outcome.body(),
                Poll::Ready(Err(_)) => Err(CallError::OutcomeUnknown),
                Poll::Pending => return Poll::Pending,
            },
            FastRequestKind::LocalWait { wait, core, rx } => match wait.as_mut().poll(cx) {
                Poll::Ready(admitted) => {
                    core.settle(admitted);
                    let rx = std::mem::replace(rx, oneshot::channel().1);
                    self.kind = FastRequestKind::Local(rx);
                    return self.poll(cx);
                }
                Poll::Pending => return Poll::Pending,
            },
        };
        self.ended = true;
        self.engine.record_call_result(&res);
        Poll::Ready(res)
    }

    pub(crate) fn finish_timeout(&mut self) -> CallError {
        self.ended = true;
        let err = if matches!(self.kind, FastRequestKind::LocalWait { .. }) {
            CallError::NotSent(SubmitReason::Deadline)
        } else {
            CallError::Timeout
        };
        let res: Result<Option<Bytes>, CallError> = Err(err.clone());
        self.engine.record_call_result(&res);
        err
    }
}

impl Drop for FastRequest<'_> {
    fn drop(&mut self) {
        if !self.ended {
            self.engine.counters.abandoned.fetch_add(1, Relaxed);
        }
    }
}

/// A node's address and incarnation.
type Boot = (SocketAddr, u128);

#[derive(Clone)]
enum LinkState {
    Connecting,
    /// With the boot it is to.
    Up(Arc<Link>, Boot),
    /// The boot the error concerns; `None` once the link's task has ended.
    Down(Error, Option<Boot>),
}

struct PeerSlot {
    state: watch::Sender<LinkState>,
    /// Wakes the link's task to dial the view's record now, dropping a dial or backoff for the old one.
    redial: Notify,
    /// A `Live` or `Bulk` slot's: the `Control` slot whose boot it dials.
    control: Option<Arc<PeerSlot>>,
    /// Since when a `Live` or `Bulk` lane has had no session, once a dial of it failed while `Control` was up.
    down_since: Mutex<Option<Instant>>,
}

impl PeerSlot {
    fn new(control: Option<Arc<PeerSlot>>) -> Arc<Self> {
        let state = watch::Sender::new(LinkState::Connecting);
        Arc::new(Self { state, redial: Notify::new(), control, down_since: Mutex::default() })
    }
}

/// A peer's slot on each lane, indexed by `Lane as usize`.
type PeerLanes = [Option<Arc<PeerSlot>>; 3];
type PeerLane = (Arc<str>, Lane);
/// A peer's newest session on a lane, and the one it replaced.
type Accepted = (Arc<Link>, Option<Arc<Link>>);

/// One call, counted and traced from `begin` to `end`. Dropped before its end, it is counted abandoned.
struct Counted<E: Deref<Target = Engine>> {
    engine: E,
    span: Option<(Span, Instant)>,
    ended: bool,
}

impl<E: Deref<Target = Engine>> Counted<E> {
    /// The call, its deadline, and the trace context it carries.
    fn begin(
        engine: E,
        target: &Target,
        name: &'static str,
        within: Option<Duration>,
    ) -> Result<(Self, Instant, Option<TraceContext>), CallError> {
        if engine.is_closed() {
            return Err(CallError::Closed);
        }
        engine.counters.inc_calls();
        let now = Instant::now();
        let deadline = now + within.map_or(engine.cfg.request_timeout, |d| d.min(LONGEST));
        let parent = TraceContext::current();
        let (span, here) = match parent {
            Some(parent) if parent.is_sampled() => {
                let mut span = Span::begin(parent, parent.child().span, SpanKind::Call, name);
                span.peer = Some(target.node.clone());
                let here = TraceContext { span: span.span, ..parent };
                (Some((span, now)), Some(here))
            }
            Some(parent) => (None, Some(parent)),
            None => (None, None),
        };
        Ok((Self { engine, span, ended: false }, deadline, here))
    }

    fn end<T>(mut self, result: Result<T, CallError>) -> Result<T, CallError> {
        if let Some((mut span, started)) = self.span.take() {
            span.busy = started.elapsed();
            span.error = result.as_ref().err().map(CallError::kind);
            self.engine.cfg.tracer.record(span);
        }
        self.engine.record_call_result(&result);
        self.ended = true;
        result
    }
}

impl<E: Deref<Target = Engine>> Drop for Counted<E> {
    fn drop(&mut self) {
        if !self.ended {
            if let Some((mut span, started)) = self.span.take() {
                span.busy = started.elapsed();
                span.error = Some("abandoned");
                self.engine.cfg.tracer.record(span);
            }
            self.engine.counters.abandoned.fetch_add(1, Relaxed);
        }
    }
}

#[repr(align(64))]
#[derive(Default)]
struct HotCounterShard {
    calls: AtomicU64,
    succeeded: AtomicU64,
    inbound: AtomicU64,
}

#[repr(align(64))]
#[derive(Default)]
struct Counters {
    hot: [HotCounterShard; HOT_SHARDS],
    rejected: AtomicU64,
    timed_out: AtomicU64,
    unknown: AtomicU64,
    failed: AtomicU64,
    abandoned: AtomicU64,
    inbound_rejected: [AtomicU64; REJECTION_NAMES.len()],
    inbound_expired: AtomicU64,
    connects: AtomicU64,
    dial_failures: AtomicU64,
    rtt_by_lane: [AtomicHistogram; 3],
}

impl Counters {
    #[inline]
    fn inc_calls(&self) {
        self.hot[thread_shard() & (HOT_SHARDS - 1)].calls.fetch_add(1, Relaxed);
    }

    #[inline]
    fn inc_succeeded(&self) {
        self.hot[thread_shard() & (HOT_SHARDS - 1)].succeeded.fetch_add(1, Relaxed);
    }

    #[inline]
    fn add_inbound(&self, n: u64) {
        if n > 0 {
            self.hot[thread_shard() & (HOT_SHARDS - 1)].inbound.fetch_add(n, Relaxed);
        }
    }

    fn calls(&self) -> u64 {
        self.hot.iter().map(|s| s.calls.load(Relaxed)).sum()
    }

    fn succeeded(&self) -> u64 {
        self.hot.iter().map(|s| s.succeeded.load(Relaxed)).sum()
    }

    fn inbound(&self) -> u64 {
        self.hot.iter().map(|s| s.inbound.load(Relaxed)).sum()
    }

    fn refuse(&self, rejection: Rejection) {
        self.inbound_rejected[rejection as usize - 2].fetch_add(1, Relaxed);
    }
}

pub const REJECTION_NAMES: [&str; 7] =
    ["unknown_actor", "schema_mismatch", "full", "forbidden", "invalid_message", "stopped", "protocol_mismatch"];

#[derive(Clone, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub struct PeerStats {
    pub node: String,
    #[cfg_attr(feature = "serde", serde(serialize_with = "axon::ser::hex"))]
    pub incarnation: u128,
    /// Verified TLS peer principal for this session, if any.
    #[cfg_attr(feature = "serde", serde(skip_serializing_if = "Option::is_none"))]
    pub principal: Option<String>,
    pub outgoing: bool,
    pub pending: usize,
    pub calls: u64,
    /// Sampled request round trips on this link.
    pub request_rtt: HistogramSnapshot,
    pub session: SessionStats,
    /// The wire version the session runs.
    pub version: u16,
    pub lane: Lane,
    /// The link runs `ClusterConfig::near`'s timings.
    pub near: bool,
    /// How long an outgoing `Live` or `Bulk` lane has had no session while `Control` is up, once its dial failed: a
    /// row with no session of its own. `None` for a session.
    pub down_ms: Option<u64>,
}

#[derive(Clone, Debug, Default)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub struct EngineStats {
    pub calls: u64,
    pub succeeded: u64,
    pub rejected: u64,
    pub timed_out: u64,
    pub unknown_outcomes: u64,
    pub failed: u64,
    /// Calls their caller dropped before they ended, as a `tokio::time::timeout` around one does. Every call counts
    /// once in these six.
    pub abandoned: u64,
    pub inbound_calls: u64,
    /// Indexed like `REJECTION_NAMES`.
    pub inbound_rejected: [u64; REJECTION_NAMES.len()],
    /// Requests dropped unrun and unanswered because their caller's deadline passed before they came in, or while they
    /// waited for their actor's next generation.
    pub inbound_expired: u64,
    pub request_rtt: HistogramSnapshot,
    /// Sampled request round trips split by [`Lane`] (`Control = 0`, `Live = 1`, `Bulk = 2`).
    pub request_rtt_by_lane: [HistogramSnapshot; 3],
    pub connects: u64,
    pub dial_failures: u64,
    pub pending: usize,
    pub endpoints: usize,
    pub listener: axon_net::ListenerStats,
    pub peers: Vec<PeerStats>,
    /// The lowest and highest wire version this node speaks.
    pub versions: (u16, u16),
}

pub(crate) struct EngineConfig {
    pub transport: axon_net::Config,
    /// `ClusterConfig::near`, and this node's value of its label.
    pub near: Option<(crate::Near, String)>,
    pub backoff: Backoff,
    pub request_timeout: Duration,
    pub poll_interval: Duration,
    pub idle_link_timeout: Duration,
    pub max_peers: usize,
    pub max_pending: usize,
    pub max_inbound_replies: usize,
    pub max_endpoints: usize,
    pub tracer: Arc<Tracer>,
    pub dead: Arc<DeadLetters>,
    /// Where a lane lost and got back while `Control` stays up is told: `lane_down`, `lane_up`; and, once a lane, a
    /// `LaneConfig::congestion` a socket refused: `tcp_congestion_refused`.
    pub events: Arc<axon::EventLog>,
}

/// Active server and client TLS configs swapped together by `set_tls`.
type TlsState = (ServerTls, Mutex<(Arc<ServerConfig>, Arc<ClientConfig>)>);

pub(crate) struct Engine {
    pub cfg: EngineConfig,
    pub local: Peer,
    pub membership: Arc<Membership>,
    /// Cleared when leaving: the directory stops answering and nothing new is published.
    pub open: AtomicBool,
    /// Bumped whenever a peer reports an unknown endpoint, so cached routes can be dropped.
    pub stale_routes: AtomicU64,
    registry: RwLock<Registry>,
    /// Bumped under `registry.write()` on register, unregister, or authorizer swap to validate per-link endpoint caches.
    registry_version: AtomicU64,
    /// Fast check for whether an `Authorizer` is configured (updated under `registry.write()`).
    has_authorizer: AtomicBool,
    next_endpoint: AtomicU64,
    peers: RwLock<HashMap<Arc<str>, PeerLanes>>,
    /// At most two sessions a peer and lane, the newest and the one it replaced, which may still owe replies.
    incoming: Mutex<BTreeMap<PeerLane, Accepted>>,
    pending: Arc<Budget>,
    replies: Arc<Budget>,
    closed: watch::Sender<bool>,
    closed_flag: AtomicBool,
    accepting: Mutex<Option<tokio::task::JoinHandle<()>>>,
    listener: ListenerStatsReader,
    /// What the listener serves, and what dials present, both swapped by `set_tls`.
    tls: Option<TlsState>,
    pub tokio: Handle,
    counters: Counters,
    /// What every link has carried, by the peer's region and lane, for the node's life.
    pub meters: Arc<Meters>,
    /// By lane, whether a socket refused its congestion control: told once.
    congestion_refused: [AtomicBool; 3],
    /// Monotonic origin for compact `u64` nanosecond deadlines on this engine (respects simulated time).
    epoch: Instant,
    /// Earliest armed deadline in nanos since `epoch` (`u64::MAX` when no sweeper timer is armed).
    next_deadline_ns: AtomicU64,
    /// Wakes the single lazy deadline sweeper when an earlier deadline is armed.
    deadline_notify: Notify,
    sweeper_started: AtomicBool,
    /// Links removed from `peers` on idle timeout that are still draining in-flight calls.
    draining: Mutex<Vec<Arc<Link>>>,
}

impl Engine {
    pub async fn start(
        bind: SocketAddr,
        accept: AcceptLimits,
        cfg: EngineConfig,
        tls: Option<Tls>,
        authorizer: Option<Arc<dyn Authorizer>>,
        membership: Arc<Membership>,
    ) -> Result<(Arc<Self>, SocketAddr), Error> {
        let server = tls.as_ref().map(|tls| tls.server.clone());
        let listener = Listener::bind(bind, server, cfg.transport.clone(), accept).await?;
        let tls = listener.tls().zip(tls.map(|tls| Mutex::new((tls.server, tls.client))));
        let address = listener.local_addr();
        let local = Peer {
            identity: cfg.transport.identity.clone(),
            remote: None,
            secure: tls.is_some(),
            auth: PeerAuth::default(),
            compression: axon_net::Compression::None,
            max_frame: usize::MAX,
            version: *cfg.transport.versions.end(),
            lane: Lane::Control,
            congestion_refused: None,
        };
        let has_authorizer = authorizer.is_some();
        let engine = Arc::new(Self {
            local,
            membership,
            open: AtomicBool::new(true),
            stale_routes: AtomicU64::new(0),
            meters: Arc::default(),
            congestion_refused: Default::default(),
            registry: RwLock::new(Registry { authorizer, ..Registry::default() }),
            registry_version: AtomicU64::new(1),
            has_authorizer: AtomicBool::new(has_authorizer),
            next_endpoint: AtomicU64::new(FIRST_DYNAMIC),
            peers: RwLock::default(),
            incoming: Mutex::default(),
            pending: Arc::new(Budget::new(cfg.max_pending)),
            replies: Arc::new(Budget::new(cfg.max_inbound_replies)),
            closed: watch::Sender::new(false),
            closed_flag: AtomicBool::new(false),
            accepting: Mutex::default(),
            listener: listener.stats_reader(),
            tls,
            tokio: Handle::current(),
            counters: Counters::default(),
            epoch: Instant::now(),
            next_deadline_ns: AtomicU64::new(u64::MAX),
            deadline_notify: Notify::new(),
            sweeper_started: AtomicBool::new(false),
            draining: Mutex::default(),
            cfg,
        });
        *engine.accepting.lock() = Some(tokio::spawn(engine.clone().accept(listener)));
        Ok((engine, address))
    }

    #[inline]
    pub fn is_closed(&self) -> bool {
        self.closed_flag.load(Relaxed)
    }

    #[inline]
    pub(crate) fn is_local(&self, target: &Target) -> bool {
        *target.node == *self.local.identity.node_id
    }

    #[inline]
    fn now_ns(&self) -> u64 {
        Instant::now().saturating_duration_since(self.epoch).as_nanos().min((u64::MAX - 1) as u128) as u64
    }

    #[inline]
    fn deadline_ns(&self, deadline: Instant) -> u64 {
        deadline.saturating_duration_since(self.epoch).as_nanos().min((u64::MAX - 1) as u128) as u64
    }

    /// Ensures the shared exact deadline sweeper will wake no later than `deadline_ns`.
    /// Uses `SeqCst` to pair with `deadline_loop`'s `next_deadline_ns.store(u64::MAX, SeqCst)` and `PendingTable`'s
    /// `SeqCst` active-flag writes so no armed call can be missed across threads.
    #[inline]
    fn arm_deadline(self: &Arc<Self>, deadline_ns: u64) {
        if deadline_ns >= self.next_deadline_ns.load(Ordering::SeqCst) {
            return;
        }
        self.arm_deadline_slow(deadline_ns);
    }

    #[cold]
    fn arm_deadline_slow(self: &Arc<Self>, deadline_ns: u64) {
        if !self.sweeper_started.swap(true, Ordering::AcqRel) {
            self.tokio.spawn(self.clone().deadline_loop());
        }
        let mut cur = self.next_deadline_ns.load(Ordering::SeqCst);
        while deadline_ns < cur {
            match self.next_deadline_ns.compare_exchange_weak(cur, deadline_ns, Ordering::SeqCst, Ordering::SeqCst) {
                Ok(_) => {
                    self.deadline_notify.notify_one();
                    return;
                }
                Err(next) => cur = next,
            }
        }
    }

    fn sweep_expired(&self, now_ns: u64) -> u64 {
        let mut min_ns = u64::MAX;
        let mut to_wake: Vec<(u64, Waker)> = Vec::new();
        for (_, slots) in self.peer_lanes() {
            for slot in slots.into_iter().flatten() {
                let link = match &*slot.state.borrow() {
                    LinkState::Up(link, _) => link.clone(),
                    _ => continue,
                };
                if let Some(pending) = link.pending.get()
                    && !pending.is_empty()
                {
                    let m = pending.sweep_expired(now_ns, &mut to_wake);
                    min_ns = min_ns.min(m);
                }
            }
        }
        let draining = self.draining.lock().clone();
        for link in draining {
            if let Some(pending) = link.pending.get()
                && !pending.is_empty()
            {
                let m = pending.sweep_expired(now_ns, &mut to_wake);
                min_ns = min_ns.min(m);
            }
        }
        if !to_wake.is_empty() {
            to_wake.sort_unstable_by_key(|(seq, _)| *seq);
            for (_, waker) in to_wake {
                waker.wake();
            }
        }
        min_ns
    }

    async fn deadline_loop(self: Arc<Self>) {
        let mut closed = self.closed.subscribe();
        loop {
            if *closed.borrow() {
                return;
            }
            let notified = self.deadline_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            self.next_deadline_ns.store(u64::MAX, Ordering::SeqCst);
            let now_ns = self.now_ns();
            let min_ns = self.sweep_expired(now_ns);

            let armed = if min_ns < u64::MAX {
                self.next_deadline_ns.fetch_min(min_ns, Ordering::SeqCst).min(min_ns)
            } else {
                self.next_deadline_ns.load(Ordering::SeqCst)
            };

            if armed == u64::MAX {
                tokio::select! {
                    _ = &mut notified => {}
                    _ = closed.wait_for(|c| *c) => return,
                }
                continue;
            }
            if armed <= self.now_ns() {
                continue;
            }
            let wake_at = self.epoch + Duration::from_nanos(armed);
            tokio::select! {
                _ = tokio::time::sleep_until(wake_at) => {}
                _ = &mut notified => {}
                _ = closed.wait_for(|c| *c) => return,
            }
        }
    }

    /// Flushes what was admitted on every session, then closes them. Peer tasks exit.
    pub async fn shutdown(&self, deadline: Instant) {
        self.closed_flag.store(true, Ordering::Release);
        self.closed.send_replace(true);
        let mut flushing = tokio::task::JoinSet::new();
        for link in self.links(&self.peer_lanes(), true) {
            flushing.spawn(async move { drop(link.sender.shutdown(deadline).await) });
        }
        flushing.join_all().await;
        self.released().await;
    }

    /// Once closed: returns when the listening port is free to bind again.
    pub async fn released(&self) {
        let accepting = self.accepting.lock().take();
        if let Some(accepting) = accepting {
            let _ = accepting.await;
        }
    }

    pub fn close(&self) {
        self.closed_flag.store(true, Ordering::Release);
        self.closed.send_replace(true);
        self.membership.close();
        self.links(&self.peer_lanes(), true).iter().for_each(|link| link.sender.close());
    }

    /// Every peer's slots, by peer.
    fn peer_lanes(&self) -> Vec<(Arc<str>, PeerLanes)> {
        #[expect(clippy::disallowed_methods, reason = "the hash order never shows: sorted by peer before use")]
        let mut peers: Vec<_> = self.peers.read().iter().map(|(peer, lanes)| (peer.clone(), lanes.clone())).collect();
        peers.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        peers
    }

    /// Every session that is up: the accepted ones, with those they replaced when `replaced`, then the dialled ones of
    /// `peers`, each by peer and lane.
    fn links(&self, peers: &[(Arc<str>, PeerLanes)], replaced: bool) -> Vec<Arc<Link>> {
        let dialled = peers.iter().flat_map(|(_, lanes)| lanes.iter().flatten());
        let dialled = dialled.filter_map(|slot| match &*slot.state.borrow() {
            LinkState::Up(link, _) => Some(link.clone()),
            _ => None,
        });
        let incoming = self.incoming.lock();
        let accepted = incoming
            .values()
            .flat_map(|(newest, before)| std::iter::once(newest).chain(before.as_ref().filter(|_| replaced)));
        accepted.cloned().chain(dialled).collect()
    }

    // ---- registry ----

    /// `fixed` pins a well-known id; otherwise ids are allocated and never reused, so a stale
    /// reference can only ever miss.
    pub fn register(&self, fixed: Option<u64>, published: bool, entry: Entry) -> Result<u64, crate::ClusterError> {
        let mut registry = self.registry.write();
        if !self.open.load(Relaxed) {
            return Err(crate::ClusterError::Closed);
        }
        if registry.by_id.len() >= self.cfg.max_endpoints {
            return Err(crate::ClusterError::Config("endpoint limit reached"));
        }
        // A name takes one protocol, at one endpoint per schema.
        let mut served = registry.by_name.get(&entry.name).into_iter().flatten().map(|id| &registry.by_id[id]);
        if published && served.any(|e| e.protocol != entry.protocol || e.schema == entry.schema) {
            return Err(crate::ClusterError::NameTaken);
        }
        let id = fixed.unwrap_or_else(|| self.next_endpoint.fetch_add(1, Relaxed));
        if published {
            registry.by_name.entry(entry.name.clone()).or_default().push(id);
        }
        registry.by_id.insert(id, entry);
        self.registry_version.fetch_add(1, Ordering::Release);
        Ok(id)
    }

    /// A fence: once this returns, no admission through `id` is running or can start.
    pub fn unregister(&self, id: u64) {
        let mut registry = self.registry.write();
        let Some(entry) = registry.by_id.remove(&id) else { return };
        registry.retired.insert(id % RETIRED, (id, entry.protocol));
        if let Some(ids) = registry.by_name.get_mut(&entry.name) {
            ids.retain(|i| *i != id);
            if ids.is_empty() {
                registry.by_name.remove(&entry.name);
            }
        }
        self.registry_version.fetch_add(1, Ordering::Release);
    }

    pub fn set_authorizer(&self, authorizer: Option<Arc<dyn Authorizer>>) {
        let old = {
            let mut registry = self.registry.write();
            self.has_authorizer.store(authorizer.is_some(), Ordering::Release);
            self.registry_version.fetch_add(1, Ordering::Release);
            std::mem::replace(&mut registry.authorizer, authorizer)
        };
        drop(old);
    }

    /// For spawns and watches, which are off the call path: out of the lock, so the authorizer holds nothing up.
    pub fn authorize(&self, peer: &Peer, action: Action<'_>) -> bool {
        let authorizer = self.registry.read().authorizer.clone();
        authorizer.is_none_or(|authorizer| authorizer.authorize(peer, action))
    }

    /// `1 | route` (epoch 0), `2 | epoch u64 | route` (epoch > 0), or `0`.
    fn lookup(&self, name: &[u8]) -> Bytes {
        let registry = self.registry.read();
        let found = std::str::from_utf8(name).ok().filter(|_| self.open.load(Relaxed));
        let Some(ids) = found.and_then(|n| registry.by_name.get(n)) else {
            return Bytes::from_static(&[0]);
        };
        let epoch = ids.iter().map(|id| registry.by_id[id].epoch).max().unwrap_or(0);
        let mut out = BytesMut::with_capacity(if epoch > 0 { 17 } else { 9 } + 11 * ids.len());
        if epoch > 0 {
            out.put_u8(2);
            out.put_u64(epoch);
        } else {
            out.put_u8(1);
        }
        let endpoints = ids.iter().map(|id| (*id, registry.by_id[id].schema, registry.by_id[id].lane));
        crate::cluster::Route::put(&mut out, registry.by_id[&ids[0]].protocol, endpoints);
        out.freeze()
    }

    fn dispatch(
        &self,
        kind: u16,
        peer: &Peer,
        (endpoint, protocol, schema): (u64, u64, u16),
        body: Bytes,
        reply: Option<&Arc<ReplyCore>>,
    ) -> Result<Option<Waiting>, Rejection> {
        if endpoint == DIRECTORY {
            if protocol != CONTROL_PROTOCOL {
                return Err(Rejection::ProtocolMismatch);
            }
            let reply = reply.ok_or(Rejection::InvalidMessage)?;
            reply.state.reply();
            reply.finish(Outcome::Reply(self.lookup(&body)));
            return Ok(None);
        }
        // Run outside the lock: a handler may drop the last owner of an endpoint, which unregisters it.
        let admit = {
            let registry = self.registry.read();
            let entry = registry.by_id.get(&endpoint).ok_or(Rejection::UnknownActor)?;
            if entry.protocol != protocol {
                return Err(Rejection::ProtocolMismatch);
            }
            if entry.schema != schema {
                return Err(Rejection::SchemaMismatch);
            }
            if let Some(authorizer) = &registry.authorizer
                && !authorizer.authorize(peer, Action::Call { name: &entry.name })
            {
                return Err(Rejection::Forbidden);
            }
            entry.admit.clone()
        };
        let reply = reply
            .map(|core| Reply { answer: Answer { core: ReplyRef::Heap(core.clone()), answered: false }, encode: Ok });
        match catch_unwind(AssertUnwindSafe(|| admit(peer, body, reply))).unwrap_or(Err(Rejection::InvalidMessage)) {
            // A tell does not wait: its sender hears nothing either way.
            Ok(Some(_)) if kind == TELL => Err(Rejection::Stopped),
            admitted => admitted,
        }
    }

    // ---- inbound ----

    /// Resolves `(meter_protocol, target)` for an inbound call frame in a single registry lookup, hitting the per-link
    /// weak endpoint cache when no `Authorizer` is installed.
    fn resolve_inbound(
        &self,
        peer: &Peer,
        (endpoint, req_protocol, schema): (u64, Option<u64>, u16),
        malformed: bool,
        skip_auth: bool,
        cache: &mut Option<Box<InboundCache>>,
    ) -> (u64, InboundTarget) {
        if endpoint == DIRECTORY {
            let target = if malformed {
                InboundTarget::Reject(Rejection::InvalidMessage)
            } else if req_protocol != Some(CONTROL_PROTOCOL) {
                InboundTarget::Reject(Rejection::ProtocolMismatch)
            } else {
                InboundTarget::Directory
            };
            return (CONTROL_PROTOCOL, target);
        }
        let no_auth = !self.has_authorizer.load(Ordering::Acquire);
        if no_auth && endpoint >= FIRST_DYNAMIC {
            let ver = self.registry_version.load(Ordering::Acquire);
            if let Some(c) = cache.as_deref()
                && let Some((proto, entry_schema, admit)) = c.get(ver, endpoint)
            {
                let target = if malformed {
                    InboundTarget::Reject(Rejection::InvalidMessage)
                } else if proto != req_protocol.unwrap_or_default() {
                    InboundTarget::Reject(Rejection::ProtocolMismatch)
                } else if entry_schema != schema {
                    InboundTarget::Reject(Rejection::SchemaMismatch)
                } else {
                    InboundTarget::Admit(admit)
                };
                return (proto, target);
            }
        }
        let registry = self.registry.read();
        let ver = self.registry_version.load(Relaxed);
        let Some(entry) = registry.by_id.get(&endpoint) else {
            let meter_protocol = if endpoint < FIRST_DYNAMIC {
                CONTROL_PROTOCOL
            } else {
                registry.retired.get(&(endpoint % RETIRED)).filter(|(id, _)| *id == endpoint).map_or(0, |r| r.1)
            };
            let rejection = if malformed { Rejection::InvalidMessage } else { Rejection::UnknownActor };
            return (meter_protocol, InboundTarget::Reject(rejection));
        };
        let meter_protocol = entry.protocol;
        if registry.authorizer.is_none() && endpoint >= FIRST_DYNAMIC {
            cache.get_or_insert_with(|| Box::new(InboundCache::default())).put(
                ver,
                endpoint,
                entry.protocol,
                entry.schema,
                &entry.admit,
            );
        }
        if malformed {
            return (meter_protocol, InboundTarget::Reject(Rejection::InvalidMessage));
        }
        if entry.protocol != req_protocol.unwrap_or_default() {
            return (meter_protocol, InboundTarget::Reject(Rejection::ProtocolMismatch));
        }
        if entry.schema != schema {
            return (meter_protocol, InboundTarget::Reject(Rejection::SchemaMismatch));
        }
        if !skip_auth
            && let Some(authorizer) = &registry.authorizer
            && !authorizer.authorize(peer, Action::Call { name: &entry.name })
        {
            return (meter_protocol, InboundTarget::Reject(Rejection::Forbidden));
        }
        (meter_protocol, InboundTarget::Admit(entry.admit.clone()))
    }

    #[cold]
    #[inline(never)]
    fn inbound_streaming_extra(
        &self,
        link: &Arc<Link>,
        meter_protocol: u64,
        id: u64,
        (parts, has_body, window): (bool, bool, u32),
    ) -> Result<Box<ReplyExtra>, bool> {
        let flow = parts.then(|| Flow::new(window));
        let body = has_body.then(|| Flow::new(parts::WINDOW));
        let streaming = link.streaming();
        let (mut producing, mut bodies) = (streaming.producing.lock(), streaming.bodies.lock());
        let full = |list: &BTreeMap<u64, _>, flow: &Option<_>| flow.is_some() && list.len() >= parts::MOST;
        let taken = |list: &BTreeMap<u64, _>, flow: &Option<_>| flow.is_some() && list.contains_key(&id);
        if full(&producing, &flow) || full(&bodies, &body) {
            return Err(true);
        }
        if taken(&producing, &flow) || taken(&bodies, &body) {
            // The peer reused the id of a reply or a body in parts still under way.
            return Err(false);
        }
        producing.extend(flow.iter().map(|flow| (id, (flow.clone(), meter_protocol))));
        bodies.extend(body.iter().map(|body| (id, (body.clone(), meter_protocol))));
        drop((producing, bodies));
        let upload = body.map(|body| {
            let grants = Grants {
                link: link.clone(),
                protocol: meter_protocol,
                id,
                tokio: self.tokio.clone(),
                wait: self.cfg.transport.write_timeout,
                body: true,
            };
            Upload::new(body, Some(grants), self.cfg.request_timeout)
        });
        Ok(Box::new(ReplyExtra { parts: flow, body: Mutex::new(upload) }))
    }

    #[cold]
    #[inline(never)]
    fn record_refused_tell(
        &self,
        link: &Link,
        peer: &Peer,
        (meter_protocol, endpoint, id): (u64, u64, u64),
        rejection: Rejection,
        trace: Option<TraceContext>,
    ) {
        if rejection == Rejection::UnknownActor && endpoint >= FIRST_DYNAMIC {
            let verdict = Frame { protocol: endpoint, ..end(id, rejection as u8) };
            drop(link.meters.try_submit(meter_protocol, &link.sender, verdict));
        }
        self.counters.refuse(rejection);
        let target = self.registry.read().by_id.get(&endpoint).map(|e| e.name.clone());
        let letter = DeadLetter {
            seq: 0,
            at_us: unix_micros(),
            reason: REJECTION_NAMES[rejection as usize - 2],
            label: "tell",
            actor: None,
            target: target.or_else(|| Some(format!("endpoint {:x}", endpoint).into())),
            peer: Some(peer.identity.node_id.as_str().into()),
            trace: None,
            count: 1,
        };
        self.cfg.dead.record(letter, trace);
    }

    fn inbound(
        self: &Arc<Self>,
        link: &Arc<Link>,
        frame: Frame,
        cache: &mut Option<Box<InboundCache>>,
        rx_acc: &mut RxMeterAcc,
        reply_free: &mut Vec<u32>,
    ) {
        let rx_bytes = LinkMeters::frame_bytes(&frame);
        let flags = frame.kind & (TRACED | DEADLINE | PARTS | BODY);
        let (kind, id, peer) = (frame.kind & !flags, frame.id, link.sender.peer());
        let (endpoint, schema) = (frame.protocol, frame.schema);
        let mut payload = frame.payload;
        let protocol = payload.try_get_u64().ok();
        let (trace, malformed, bad_window, expired, deadline, window) = if flags == 0 {
            (None, protocol.is_none(), false, false, None, 0)
        } else {
            let trace = if flags & TRACED != 0
                && let Some(&raw) = payload.first_chunk::<{ TraceContext::WIRE_LEN }>()
            {
                payload.advance(TraceContext::WIRE_LEN);
                TraceContext::from_bytes(raw)
            } else {
                None
            };
            let mut malformed = protocol.is_none() || flags & TRACED != 0 && trace.is_none();
            let left = match (flags & DEADLINE != 0 && !malformed).then(|| payload.try_get_u64()) {
                Some(Ok(us)) => Some(Duration::from_micros(us)),
                Some(Err(_)) => {
                    malformed = true;
                    None
                }
                None => None,
            };
            let parts = flags & PARTS != 0;
            let mut bad_window = false;
            let window = match (parts && !malformed).then(|| payload.try_get_u32()) {
                Some(Ok(window)) => window,
                Some(Err(_)) => {
                    bad_window = true;
                    0
                }
                None => 0,
            };
            // What the caller had left when it sent the frame, less the way here: half the session's recent round trip.
            let mut expired = false;
            let deadline = match left.map(|left| left.checked_sub(link.sender.min_rtt() / 2)) {
                Some(Some(left)) if !left.is_zero() => Instant::now().checked_add(left),
                Some(_) => {
                    expired = true;
                    None
                }
                None => None,
            };
            (trace, malformed, bad_window, expired, deadline, window)
        };
        let (meter_protocol, target) =
            self.resolve_inbound(peer, (endpoint, protocol, schema), malformed, bad_window || expired, cache);
        rx_acc.record(&link.meters, meter_protocol, rx_bytes);
        if bad_window {
            return link.sender.close();
        }
        if expired {
            self.counters.inbound_expired.fetch_add(1, Relaxed);
            return;
        }
        let core = match kind {
            REQUEST => {
                if !self.replies.try_acquire() {
                    self.counters.refuse(Rejection::Full);
                    drop(link.meters.try_submit(meter_protocol, &link.sender, end(id, Rejection::Full as u8)));
                    return;
                }
                if flags & (PARTS | BODY) == 0 {
                    let slab = link.reply_slab();
                    if let Some(slot_idx) = slab.alloc(reply_free) {
                        let d_ns = deadline.map_or(0, |d| self.deadline_ns(d).saturating_add(1));
                        slab.slot(slot_idx).init(id, meter_protocol, peer.max_frame, d_ns);
                        Some(ReplyRef::Pooled { link, slot: slot_idx })
                    } else {
                        let sink = Sink::Remote {
                            link: link.clone(),
                            protocol: meter_protocol,
                            id,
                            has_permit: AtomicBool::new(true),
                        };
                        Some(ReplyRef::Heap(ReplyCore::new(sink, deadline, peer.max_frame, None)))
                    }
                } else {
                    let extra = match self.inbound_streaming_extra(
                        link,
                        meter_protocol,
                        id,
                        (flags & PARTS != 0, flags & BODY != 0, window),
                    ) {
                        Ok(extra) => Some(extra),
                        Err(full) => {
                            self.replies.release();
                            if full {
                                self.counters.refuse(Rejection::Full);
                                drop(link.meters.try_submit(
                                    meter_protocol,
                                    &link.sender,
                                    end(id, Rejection::Full as u8),
                                ));
                            } else {
                                link.sender.close();
                            }
                            return;
                        }
                    };
                    let sink = Sink::Remote {
                        link: link.clone(),
                        protocol: meter_protocol,
                        id,
                        has_permit: AtomicBool::new(true),
                    };
                    Some(ReplyRef::Heap(ReplyCore::new(sink, deadline, peer.max_frame, extra)))
                }
            }
            _ => None,
        };
        let admitted = match target {
            InboundTarget::Admit(admit) => enter_if_traced(trace, || {
                let reply = core
                    .as_ref()
                    .map(|core| Reply { answer: Answer { core: core.share(), answered: false }, encode: Ok });
                match catch_unwind(AssertUnwindSafe(|| admit(peer, payload, reply)))
                    .unwrap_or(Err(Rejection::InvalidMessage))
                {
                    // A tell does not wait: its sender hears nothing either way.
                    Ok(Some(_)) if kind == TELL => Err(Rejection::Stopped),
                    admitted => admitted,
                }
            }),
            InboundTarget::Directory => match &core {
                Some(core) => {
                    core.state().reply();
                    core.finish(Outcome::Reply(self.lookup(&payload)));
                    Ok(None)
                }
                None => Err(Rejection::InvalidMessage),
            },
            InboundTarget::Reject(rejection) => Err(rejection),
        };
        let admitted = match admitted {
            Ok(Some(wait)) => {
                let core = core.as_ref().map(ReplyRef::share);
                return self.wait(link, meter_protocol, id, core, deadline, Scoped::new(trace, wait));
            }
            admitted => admitted.map(drop),
        };
        match kind {
            TELL => {
                // A refused tell is lost. The sender hears only that an endpoint is gone, so its next call there fails
                // and a keyed reference asks for the key again.
                if let Err(rejection) = admitted {
                    self.record_refused_tell(link, peer, (meter_protocol, endpoint, id), rejection, trace);
                }
            }
            _ => self.answer(link, meter_protocol, id, core.as_ref(), admitted),
        }
    }

    /// The verdict on a send or a request. If the outbox is full a send's is dropped and the caller times out.
    #[inline]
    fn answer<L: Borrow<Arc<Link>>>(
        &self,
        link: &Link,
        protocol: u64,
        id: u64,
        core: Option<&ReplyRef<L>>,
        admitted: Result<(), Rejection>,
    ) {
        if let Err(rejection) = admitted {
            self.counters.refuse(rejection);
        }
        match core {
            Some(core) => core.settle(admitted),
            None => drop(link.meters.try_submit(
                protocol,
                &link.sender,
                end(id, admitted.map_or_else(|r| r as u8, |()| ADMITTED)),
            )),
        }
    }

    /// Answers once `wait` has. A send holds a reply permit while it waits, as a request holds its own, so what waits
    /// is bounded by `max_inbound_replies`. A request still waiting at its caller's deadline is dropped unrun and
    /// unanswered, as if it had come in past it.
    fn wait(
        self: &Arc<Self>,
        link: &Arc<Link>,
        protocol: u64,
        id: u64,
        core: Option<ReplyRef>,
        deadline: Option<Instant>,
        wait: Scoped<Waiting>,
    ) {
        let permit = match core {
            Some(_) => None,
            None => match self.replies.try_acquire_owned() {
                Some(permit) => Some(permit),
                None => return self.answer(link, protocol, id, core.as_ref(), Err(Rejection::Full)),
            },
        };
        // The link, not only its sender: its meters take the answer before they close.
        let (engine, link) = (self.clone(), link.clone());
        self.tokio.spawn(async move {
            let admitted = match deadline {
                Some(at) => match timeout_at(at, wait).await {
                    Ok(admitted) => admitted,
                    Err(_) => {
                        // Its slot is free before it is counted, so a reader of the count finds it.
                        drop((core, permit));
                        engine.counters.inbound_expired.fetch_add(1, Relaxed);
                        return;
                    }
                },
                None => wait.await,
            };
            // A send's slot is free before its answer can reach the caller; a request's frees in `finish`.
            drop(permit);
            engine.answer(&link, protocol, id, core.as_ref(), admitted);
        });
    }

    /// A link on `sender`'s session, metered under the peer's `region` label.
    fn new_link(&self, sender: &Sender, outgoing: bool, near: bool, boot_flag: Option<Arc<AtomicBool>>) -> Arc<Link> {
        let peer = sender.peer();
        // A lane's name is this node's config, the same for each of its sessions.
        if let Some(name) = &peer.congestion_refused
            && !self.congestion_refused[peer.lane as usize].swap(true, Relaxed)
        {
            let detail = format!("{:?}: the socket refused it and runs the host's default", peer.lane);
            self.cfg.events.record("tcp_congestion_refused", name.as_str(), detail);
        }
        Link::new(
            sender.clone(),
            (outgoing, near),
            boot_flag,
            self.meters.open(sender, &self.membership),
            self.replies.clone(),
            self.tokio.clone(),
            (self.cfg.transport.write_timeout, self.epoch),
        )
    }

    async fn serve(self: &Arc<Self>, link: &Arc<Link>, mut receiver: Receiver) -> Error {
        let mut cache: Option<Box<InboundCache>> = None;
        let mut batch: Vec<Frame> = Vec::with_capacity(64);
        let mut rx_acc = RxMeterAcc::default();
        let mut reply_free: Vec<u32> = Vec::new();
        let error = loop {
            batch.clear();
            if let Err(error) = receiver.recv_batch(&mut batch, 256).await {
                break error;
            }
            let mut inbound_count = 0u64;
            for frame in batch.drain(..) {
                let flags = frame.kind & (TRACED | DEADLINE | PARTS | BODY);
                match frame.kind & !flags {
                    REQUEST => {
                        inbound_count += 1;
                        self.inbound(link, frame, &mut cache, &mut rx_acc, &mut reply_free);
                    }
                    TELL | SEND if flags & (PARTS | BODY) == 0 => {
                        inbound_count += 1;
                        self.inbound(link, frame, &mut cache, &mut rx_acc, &mut reply_free);
                    }
                    PART if flags == BODY => link.part(frame),
                    END if flags == BODY => link.body_end(frame),
                    CREDIT if flags == BODY => link.credit(frame),
                    _ if flags != 0 => link.sender.close(),
                    REPLY | END => link.complete(frame, &mut rx_acc),
                    PART => link.part(frame),
                    CREDIT => link.credit(frame),
                    _ => link.sender.close(),
                }
            }
            self.counters.add_inbound(inbound_count);
            rx_acc.flush(&link.meters);
        };
        // Callers hear in deterministic call order.
        if let Some(pending) = link.pending.get() {
            pending.fail_all();
        }
        if let Some(streaming) = link.streaming_if_init() {
            let parts = std::mem::take(&mut *streaming.parts.lock());
            for (_, (waiter, _)) in parts {
                if let Waiter::Parts(flow) = waiter {
                    flow.end(Err(CallError::OutcomeUnknown));
                }
            }
            let bodies = std::mem::take(&mut *streaming.bodies.lock());
            for (flow, _) in bodies.values() {
                flow.end(Err(CallError::OutcomeUnknown));
            }
            let producing = std::mem::take(&mut *streaming.producing.lock());
            let uploading = std::mem::take(&mut *streaming.uploading.lock());
            for (flow, _) in producing.values().chain(uploading.values()) {
                flow.stop();
            }
        }
        error
    }

    async fn accept(self: Arc<Self>, mut listener: Listener) {
        let mut closed = self.closed.subscribe();
        loop {
            let session = tokio::select! {
                session = listener.accept() => session,
                _ = closed.wait_for(|c| *c) => None,
            };
            let Some(session) = session else { return listener.close().await };
            let (identity, lane) = (&session.peer().identity, session.peer().lane);
            if self.learn_boot(&identity.node_id, identity.incarnation) {
                self.reset_peer(&identity.node_id);
            }
            self.membership.set_principal(&identity.node_id, identity.incarnation, session.peer().principal());
            let near = (self.cfg.near.as_ref())
                .filter(|_| self.membership.view().get(&identity.node_id).is_some_and(|m| self.is_near(&m.record)));
            if let Some((near, _)) = near {
                session.set_timings(near.timings).expect("validated at start");
            }
            let link = self.new_link(&session.sender, false, near.is_some(), None);
            let key = (identity.node_id.as_str().into(), lane);
            // A peer dials a lane again while the session it let go idle still carries replies to its calls: that one
            // stays, until its peer closes it or a third comes. Sessions of another boot are gone.
            let closing = match self.incoming.lock().entry(key.clone()) {
                btree_map::Entry::Vacant(entry) => {
                    entry.insert((link.clone(), None));
                    [None, None]
                }
                btree_map::Entry::Occupied(mut entry) => {
                    let (newest, before) = entry.get_mut();
                    let replaced = std::mem::replace(newest, link.clone());
                    match replaced.sender.peer().identity.incarnation == identity.incarnation {
                        true => [before.replace(replaced), None],
                        false => [Some(replaced), before.take()],
                    }
                }
            };
            closing.into_iter().flatten().for_each(|link| link.sender.close());
            let engine = self.clone();
            tokio::spawn(async move {
                engine.serve(&link, session.receiver).await;
                let mut incoming = engine.incoming.lock();
                let Some((newest, before)) = incoming.get_mut(&key) else { return };
                if before.as_ref().is_some_and(|held| Arc::ptr_eq(held, &link)) {
                    *before = None;
                } else if Arc::ptr_eq(newest, &link) {
                    match before.take() {
                        Some(before) => *newest = before,
                        None => drop(incoming.remove(&key)),
                    }
                }
            });
        }
    }

    // ---- outbound ----

    /// Best-effort extraction of this node's own verified TLS principal at startup so placement
    /// and upstream filters see it in the local view before any remote peer dials in.
    pub fn init_local_principal(&self, record: &NodeRecord) {
        let Some((_, configs)) = &self.tls else { return };
        let tls = {
            let guard = configs.lock();
            Tls { server: guard.0.clone(), client: guard.1.clone() }
        };
        if let Ok(principal) = tls.check(&self.cfg.transport, dial_name(&record.id, record.address)) {
            self.membership.set_local_principal(&record.id, principal);
        }
    }

    /// `record` is this node's own: the check runs under the name peers dial it by.
    pub fn set_tls(&self, tls: Tls, record: &NodeRecord) -> Result<(), &'static str> {
        let Some((server, configs)) = &self.tls else { return Err("this node started without TLS") };
        let principal = tls.check(&self.cfg.transport, dial_name(&record.id, record.address))?;
        // Held across both halves, so two calls at once cannot leave halves that were never checked together.
        let mut configs = configs.lock();
        server.set(tls.server.clone());
        *configs = (tls.server, tls.client);
        drop(configs);
        self.membership.set_local_principal(&record.id, principal);
        Ok(())
    }

    async fn maintain(self: Arc<Self>, node: Arc<str>, slot: Arc<PeerSlot>) {
        let mut closed = self.closed.subscribe();
        let mut dial: Option<Box<(NodeRecord, Redial)>> = None;
        // The last session ended because the peer went quiet: a redial that hangs is not waited on for its handshake.
        let mut silent = None;
        while !*closed.borrow() {
            let Some(record) = self.membership.view().get(&node).map(|m| m.record.clone()) else { break };
            if dial.as_ref().is_none_or(|d| d.0.boot() != record.boot()) {
                let cfg = self.dialled(self.is_near(&record));
                dial = Some(Box::new((
                    record.clone(),
                    Redial::new(record.address, Lane::Control, None, cfg, self.cfg.backoff.clone()),
                )));
            }
            // Each attempt presents the certificates of the moment: `set_tls` may have swapped them.
            let tls = (self.tls.as_ref()).map(|(_, configs)| ClientTls {
                name: dial_name(&record.id, record.address),
                config: configs.lock().1.clone(),
            });
            let redial = dial.as_mut().expect("dial set");
            redial.1.tls = tls;
            let quiet = silent.take();
            let connect = redial.1.cfg.connect_timeout;
            // Boxed so handshake buffers and connect state are not kept inside this task's steady-state frame.
            let attempt = {
                let mut connect_fut = Box::pin(redial.1.connect());
                let mut give_up = quiet.map(|error| {
                    let (membership, node, inc, boot, slot) =
                        (&self.membership, &node, record.incarnation, record.boot(), &slot);
                    Box::pin(async move {
                        tokio::time::sleep(connect).await;
                        membership.set_reachable(node, inc, false);
                        slot.state.send_replace(LinkState::Down(error, Some(boot)));
                        std::future::pending::<std::convert::Infallible>().await
                    })
                });
                tokio::select! {
                    attempt = &mut connect_fut => attempt,
                    never = async {
                        match give_up.as_mut() {
                            Some(f) => f.await,
                            None => std::future::pending::<std::convert::Infallible>().await,
                        }
                    } => match never {},
                    _ = slot.redial.notified() => continue,
                    _ = closed.wait_for(|c| *c) => break,
                }
            };
            // The dial can end in the same poll as reset_peer's wake, for a record the view has since replaced: it is
            // judged by the record now, so its outcome neither turns away the node the view names nor fails the calls
            // waiting for a dial of it.
            let dialled = record.boot();
            let record = self.membership.view().get(&node).map_or(record, |m| m.record.clone());
            let named = |peer: &axon_net::Identity| {
                *peer.node_id == *node && (record.incarnation == 0 || peer.incarnation == record.incarnation)
            };
            let pause = match attempt {
                Ok(session) if named(&session.peer().identity) => {
                    self.counters.connects.fetch_add(1, Relaxed);
                    let near = dial.as_ref().is_some_and(|d| self.is_near(&d.0));
                    // `Redial::connect` resets backoff on success; drop its config and record while the link is up.
                    dial = None;
                    let incarnation = record.incarnation;
                    drop(record);
                    let boot_flag = Some(Arc::new(AtomicBool::new(true)));
                    let link = self.new_link(&session.sender, true, near, boot_flag);
                    // The boot the handshake answered for, at the address dialled.
                    slot.state.send_replace(LinkState::Up(link.clone(), (dialled.0, incarnation)));
                    self.membership.set_principal(&node, incarnation, session.peer().principal());
                    self.membership.set_reachable(&node, incarnation, true);
                    if *closed.borrow() {
                        link.mark_stale();
                        link.sender.close();
                    }
                    let serve = std::pin::pin!(self.serve(&link, session.receiver));
                    let served =
                        self.served_until_idle(&node, Lane::Control, &slot, &link, serve, std::future::pending());
                    let Some(error) = served.await else { return };
                    link.mark_stale();
                    silent = Some(error).filter(|e| matches!(e, Error::Timeout(Timeout::Idle | Timeout::Write)));
                    slot.state.send_replace(LinkState::Connecting);
                    Duration::ZERO
                }
                _ if record.boot() != dialled => {
                    if matches!(attempt, Err(DialError::Failed(_))) {
                        self.counters.dial_failures.fetch_add(1, Relaxed);
                    }
                    continue;
                }
                // A newer boot of it, taken while the view is stale: dialled again as that boot.
                Ok(session)
                    if *session.peer().identity.node_id == *node
                        && self.learn_boot(&node, session.peer().identity.incarnation) =>
                {
                    continue;
                }
                Ok(_) => {
                    // Discovery is behind the process at that address; wait for it to catch up.
                    slot.state.send_replace(LinkState::Down(Error::Auth, Some(dialled)));
                    self.cfg.poll_interval
                }
                Err(DialError::Backoff { retry_in }) => retry_in,
                Err(DialError::Failed(error)) => {
                    self.counters.dial_failures.fetch_add(1, Relaxed);
                    // Before the slot says so: a caller that saw the dial fail finds the view already without it.
                    self.membership.set_reachable(&node, record.incarnation, false);
                    slot.state.send_replace(LinkState::Down(error, Some(dialled)));
                    Duration::ZERO
                }
            };
            // Boxed so backoff `Sleep` does not sit inside steady-state outgoing link task frames.
            let stop = Box::pin(async {
                tokio::select! {
                    _ = tokio::time::sleep(pause) => false,
                    _ = slot.redial.notified() => false,
                    _ = closed.wait_for(|c| *c) => true,
                }
            })
            .await;
            if stop {
                break;
            }
        }
        self.forget(&node, Lane::Control, &slot);
        slot.state.send_replace(LinkState::Down(Error::Closed, None));
    }

    /// A `Live` or `Bulk` lane of `node`: dialled while `control` is up, to the boot it is up to, and closed when it
    /// goes down. Its dial failing fails only its calls; the node stays reachable.
    async fn maintain_lane(self: Arc<Self>, node: Arc<str>, lane: Lane, slot: Arc<PeerSlot>, control: Arc<PeerSlot>) {
        let (mut closed, mut on) = (self.closed.subscribe(), control.state.subscribe());
        let mut dial: Option<Box<(Boot, Redial)>> = None;
        // When the last session ended, and whether the slot only says what `Control` does.
        let (mut lost, mut mirrored) = (None, false);
        while !*closed.borrow() {
            let control_state = on.borrow_and_update().clone();
            let up = match control_state {
                LinkState::Up(link, boot) => {
                    Some((boot, link.sender.peer().identity.incarnation, link.near, link.boot_flag.clone()))
                }
                LinkState::Down(_, None) => break,
                down @ LinkState::Down(..) => {
                    slot.state.send_replace(down);
                    // The lane lost its session with `Control`'s: not the lane's own failure.
                    (lost, mirrored) = (None, true);
                    None
                }
                LinkState::Connecting => None,
            };
            let Some((boot, incarnation, near, boot_flag)) = up else {
                tokio::select! {
                    _ = on.changed() => continue,
                    _ = closed.wait_for(|c| *c) => break,
                }
            };
            if std::mem::take(&mut mirrored) {
                slot.state.send_replace(LinkState::Connecting);
            }
            if dial.as_ref().is_none_or(|d| d.0 != boot) {
                let (cfg, backoff) = (self.dialled(near), self.cfg.backoff.clone());
                dial = Some(Box::new((boot, Redial::new(boot.0, lane, None, cfg, backoff))));
            }
            let redial = &mut dial.as_mut().expect("dial set").1;
            redial.tls = (self.tls.as_ref())
                .map(|(_, configs)| ClientTls { name: dial_name(&node, boot.0), config: configs.lock().1.clone() });
            // Boxed so handshake buffers and connect state are not kept inside this task's steady-state frame.
            let attempt = {
                let mut connect_fut = Box::pin(redial.connect());
                tokio::select! {
                    attempt = &mut connect_fut => attempt,
                    _ = on.changed() => continue,
                    _ = slot.redial.notified() => continue,
                    _ = closed.wait_for(|c| *c) => break,
                }
            };
            let pause = match attempt {
                Ok(session)
                    if *session.peer().identity.node_id == *node
                        && session.peer().identity.incarnation == incarnation =>
                {
                    self.counters.connects.fetch_add(1, Relaxed);
                    // `Redial::connect` resets backoff on success; drop its config while the link is up.
                    dial = None;
                    let link = self.new_link(&session.sender, true, near, boot_flag);
                    if slot.down_since.lock().take().is_some() {
                        self.cfg.events.record("lane_up", &*node, format!("{lane:?}"));
                    }
                    slot.state.send_replace(LinkState::Up(link.clone(), boot));
                    if *closed.borrow() {
                        link.mark_stale();
                        link.sender.close();
                    }
                    let serve = std::pin::pin!(self.serve(&link, session.receiver));
                    let gone = on.wait_for(|s| match s {
                        LinkState::Connecting => false,
                        LinkState::Up(_, up) => *up != boot,
                        LinkState::Down(..) => true,
                    });
                    let served = self.served_until_idle(&node, lane, &slot, &link, serve, async { drop(gone.await) });
                    if served.await.is_none() {
                        return;
                    }
                    link.mark_stale();
                    lost = Some(Instant::now());
                    slot.state.send_replace(LinkState::Connecting);
                    Duration::ZERO
                }
                Err(DialError::Backoff { retry_in }) => retry_in,
                failed => {
                    let (error, pause) = match failed {
                        Err(DialError::Failed(error)) => {
                            self.counters.dial_failures.fetch_add(1, Relaxed);
                            (error, Duration::ZERO)
                        }
                        // Another boot answers where `Control`'s is: `Control` hears of it too.
                        _ => (Error::Auth, self.cfg.poll_interval),
                    };
                    let up = matches!(&*on.borrow(), LinkState::Up(_, up) if *up == boot);
                    let mut since = slot.down_since.lock();
                    if up && since.is_none() {
                        *since = Some(lost.unwrap_or_else(Instant::now));
                        self.cfg.events.record("lane_down", &*node, format!("{lane:?}"));
                    }
                    // A lane down for as long as an idle one lasts is forgotten, so `Control` can idle; the next
                    // call dials it again.
                    let expired = since.is_some_and(|since| since.elapsed() >= self.cfg.idle_link_timeout);
                    drop(since);
                    slot.state.send_replace(LinkState::Down(error, Some(boot)));
                    if expired {
                        break;
                    }
                    pause
                }
            };
            // Boxed so backoff `Sleep` does not sit inside steady-state outgoing link task frames.
            let stop = Box::pin(async {
                tokio::select! {
                    _ = tokio::time::sleep(pause) => false,
                    _ = slot.redial.notified() => false,
                    _ = on.changed() => false,
                    _ = closed.wait_for(|c| *c) => true,
                }
            })
            .await;
            if stop {
                break;
            }
        }
        self.forget(&node, lane, &slot);
        slot.state.send_replace(LinkState::Down(Error::Closed, None));
    }

    /// Whether `record` has this node's value of `ClusterConfig::near`'s label.
    pub(crate) fn is_near(&self, record: &NodeRecord) -> bool {
        self.cfg.near.as_ref().is_some_and(|(near, value)| record.label(&near.label) == Some(value.as_str()))
    }

    /// Number of inbound remote replies currently in flight on this node.
    pub(crate) fn inbound_replies_in_flight(&self) -> usize {
        self.replies.in_use()
    }

    /// What a dial runs with: the transport, on the near timings for a near peer.
    fn dialled(&self, near: bool) -> axon_net::Config {
        match &self.cfg.near {
            Some((n, _)) if near => n.timings.applied(&self.cfg.transport),
            _ => self.cfg.transport.clone(),
        }
    }

    fn forget(&self, node: &Arc<str>, lane: Lane, slot: &Arc<PeerSlot>) {
        let mut peers = self.peers.write();
        let Some(lanes) = peers.get_mut(node) else { return };
        if lanes[lane as usize].as_ref().is_some_and(|held| Arc::ptr_eq(held, slot)) {
            lanes[lane as usize] = None;
            if lanes.iter().all(Option::is_none) {
                peers.remove(node);
            }
        }
    }

    /// Returns once `link` has carried no call, and waited for no reply, for `span`, and `busy` says no.
    async fn quiet(link: &Link, span: Duration, busy: impl Fn() -> bool) {
        let mut seen = link.calls();
        loop {
            tokio::time::sleep(span).await;
            let now = link.calls();
            if now == seen && link.pending_is_empty() && !busy() {
                return;
            }
            seen = now;
        }
    }

    /// `None` when the link went idle and was closed for it, else what ended the session, or `gone` closed it. New
    /// calls dial afresh as soon as the slot is forgotten; a call that had already picked this link still gets its
    /// reply. `Control` is not idle while the node has another lane: it closes last.
    async fn served_until_idle(
        &self,
        node: &Arc<str>,
        lane: Lane,
        slot: &Arc<PeerSlot>,
        link: &Arc<Link>,
        mut serve: std::pin::Pin<&mut impl Future<Output = Error>>,
        gone: impl Future<Output = ()>,
    ) -> Option<Error> {
        let others =
            || lane == Lane::Control && self.peers.read().get(node).is_some_and(|l| l[1..].iter().any(Option::is_some));
        tokio::select! {
            error = &mut serve => return Some(error),
            () = gone => {
                link.mark_stale();
                link.sender.close();
                return Some(serve.await);
            }
            _ = Self::quiet(link, self.cfg.idle_link_timeout, others) => {}
        }
        link.mark_stale();
        // Keep draining links visible to `sweep_expired` until idle drain ends so calls racing with `forget` still
        // time out on schedule.
        struct DrainGuard<'a> {
            draining: &'a Mutex<Vec<Arc<Link>>>,
            link: &'a Arc<Link>,
        }
        impl Drop for DrainGuard<'_> {
            fn drop(&mut self) {
                self.draining.lock().retain(|l| !Arc::ptr_eq(l, self.link));
            }
        }
        self.draining.lock().push(link.clone());
        let _drain_guard = DrainGuard { draining: &self.draining, link };
        self.forget(node, lane, slot);
        // Boxed so the post-idle 1s drain `Sleep` does not sit inside steady-state outgoing link task frames.
        Box::pin(async {
            tokio::select! {
                _ = &mut serve => {}
                _ = Self::quiet(link, Duration::from_secs(1), || false) => {}
            }
        })
        .await;
        link.sender.close();
        slot.state.send_replace(LinkState::Down(Error::Closed, None));
        None
    }

    /// A newer boot of `node` a handshake proved, taken into a stale view (`Membership::learn_boot`), never of this
    /// node: the routes cached from the old boot go, as a snapshot's replace clears them. Whether it was taken.
    fn learn_boot(&self, node: &str, incarnation: u128) -> bool {
        let taken = self.local.identity.node_id != node && self.membership.learn_boot(node, incarnation);
        if taken {
            self.stale_routes.fetch_add(1, Relaxed);
        }
        taken
    }

    /// Ends the session to a node whose record changed under it; its task redials from the view. A dial or a backoff
    /// for the old record gives way to a dial of the new one at once, which calls wait for rather than fail with the
    /// old one's error. What is already about the boot the view names, which a call may have dialled first, is kept.
    pub fn reset_peer(&self, node: &str) {
        // Held until the state is set, so a task that ends by forgetting the slot then setting it `Down` comes after.
        let peers = self.peers.write();
        let Some(lanes) = peers.get(node) else { return };
        let named = self.membership.view().get(node).map(|m| m.record.boot());
        for slot in lanes.iter().flatten() {
            let redial = slot.state.send_if_modified(|state| match state {
                LinkState::Up(link, boot) => {
                    if named != Some(*boot) {
                        link.mark_stale();
                        link.sender.close();
                    }
                    false
                }
                LinkState::Down(_, boot) if *boot == named => false,
                _ => {
                    *state = LinkState::Connecting;
                    true
                }
            });
            if redial {
                slot.redial.notify_one();
            }
        }
    }

    /// The session to `node` on `lane`. A `Live` or `Bulk` one is dialled once `Control` is up, and while it cannot be
    /// had with `Control` up its calls fail `NotSent(Closed)`, `Retry::Later`.
    async fn link(self: &Arc<Self>, node: &Arc<str>, lane: Lane, deadline: Instant) -> Result<Arc<Link>, CallError> {
        if lane != Lane::Control {
            let peers = self.peers.read();
            if let Some(lanes @ [Some(control), ..]) = peers.get(node)
                && let Some(slot) = &lanes[lane as usize]
            {
                // One watch lock at a time: the lane's state is copied out before `Control`'s is read.
                let up = match &*slot.state.borrow() {
                    LinkState::Up(link, boot) => Some((link.clone(), *boot)),
                    _ => None,
                };
                if let Some((link, boot)) = up
                    && matches!(&*control.state.borrow(), LinkState::Up(_, up) if *up == boot)
                {
                    return Ok(link);
                }
            }
        }
        loop {
            let (control, link, boot) = self.control(node, deadline).await?;
            if lane == Lane::Control {
                return Ok(link);
            }
            let slot = {
                let mut peers = self.peers.write();
                let slot = &mut peers.entry(node.clone()).or_default()[lane as usize];
                match slot {
                    Some(slot) if slot.control.as_ref().is_some_and(|c| Arc::ptr_eq(c, &control)) => slot.clone(),
                    _ => {
                        let made = PeerSlot::new(Some(control.clone()));
                        *slot = Some(made.clone());
                        self.tokio.spawn(self.clone().maintain_lane(node.clone(), lane, made.clone(), control.clone()));
                        made
                    }
                }
            };
            let mut state = slot.state.subscribe();
            let settled = state.wait_for(|s| match s {
                LinkState::Up(_, b) | LinkState::Down(_, Some(b)) => *b == boot,
                LinkState::Down(_, None) => true,
                LinkState::Connecting => false,
            });
            let settled =
                timeout_at(deadline, settled).await.map_err(|_| CallError::NotSent(SubmitReason::Deadline))?;
            // Out of the lane's lock before `Control`'s is taken: no watch lock is held while another is.
            let settled = settled.map(|state| state.clone());
            let control = control.state.borrow().clone();
            match settled {
                Ok(LinkState::Up(link, _)) => return Ok(link),
                Ok(LinkState::Down(_, Some(_))) => match control {
                    LinkState::Down(error, _) => return Err(CallError::Unreachable(error)),
                    // `Control`'s old state mirrored before its lane task sees it up: not the lane's answer.
                    LinkState::Up(..) if slot.down_since.lock().is_none() => {
                        if timeout_at(deadline, state.changed()).await.is_err() {
                            return Err(CallError::NotSent(SubmitReason::Deadline));
                        }
                    }
                    _ => return Err(CallError::NotSent(SubmitReason::Closed)),
                },
                // The lane's task ended under the call: the next turn starts another.
                _ => {}
            }
        }
    }

    pub fn has_tls(&self) -> bool {
        self.tls.is_some()
    }

    /// Initiates a non-blocking `Control` session to `node` when TLS is enabled and its verified
    /// peer principal is not yet recorded in the membership view.
    pub fn probe_peer(self: &Arc<Self>, node: &Arc<str>) {
        if self.tls.is_none() || node.as_ref() == self.local.identity.node_id {
            return;
        }
        if self.membership.view().principal(node).is_some() {
            return;
        }
        if self.peers.read().get(node).and_then(|lanes| lanes[Lane::Control as usize].as_ref()).is_some() {
            return;
        }
        let mut peers = self.peers.write();
        if peers.get(node).and_then(|lanes| lanes[Lane::Control as usize].as_ref()).is_some() {
            return;
        }
        if self.membership.view().get(node).is_none()
            || (!peers.contains_key(node) && peers.len() >= self.cfg.max_peers)
        {
            return;
        }
        let slot = PeerSlot::new(None);
        peers.entry(node.clone()).or_default()[Lane::Control as usize] = Some(slot.clone());
        self.tokio.spawn(self.clone().maintain(node.clone(), slot));
    }

    /// Waits for a `Control` handshake with `node` up to `deadline` so its verified TLS principal is learned.
    pub async fn verify_peer(self: &Arc<Self>, node: &Arc<str>, deadline: Instant) {
        if self.tls.is_none() || node.as_ref() == self.local.identity.node_id {
            return;
        }
        if self.membership.view().principal(node).is_some() {
            return;
        }
        let _ = self.control(node, deadline).await;
    }

    /// The `Control` slot of `node`, its session and the boot that is to.
    async fn control(
        self: &Arc<Self>,
        node: &Arc<str>,
        deadline: Instant,
    ) -> Result<(Arc<PeerSlot>, Arc<Link>, Boot), CallError> {
        let slot = {
            let existing = self.peers.read().get(node).and_then(|lanes| lanes[Lane::Control as usize].clone());
            match existing {
                Some(slot) => slot,
                None => {
                    let mut peers = self.peers.write();
                    match peers.get(node).and_then(|lanes| lanes[Lane::Control as usize].clone()) {
                        Some(slot) => slot,
                        None if self.membership.view().get(node).is_none() => return Err(CallError::NoRoute),
                        None if !peers.contains_key(node) && peers.len() >= self.cfg.max_peers => {
                            return Err(CallError::Busy);
                        }
                        None => {
                            let slot = PeerSlot::new(None);
                            peers.entry(node.clone()).or_default()[Lane::Control as usize] = Some(slot.clone());
                            self.tokio.spawn(self.clone().maintain(node.clone(), slot.clone()));
                            slot
                        }
                    }
                }
            }
        };
        let up = match &*slot.state.borrow() {
            LinkState::Up(link, boot) => Some((link.clone(), *boot)),
            _ => None,
        };
        if let Some((link, boot)) = up {
            return Ok((slot, link, boot));
        }
        // The view can name a new boot before `reset_peer` has cleared the old one's error: that one is not this call's
        // answer, so it is cleared here and the new boot dialled, as `reset_peer` will.
        let named = self.membership.view().get(node).map(|m| m.record.boot());
        let stale = slot.state.send_if_modified(|state| {
            let stale = matches!(state, LinkState::Down(_, Some(boot)) if named.is_some_and(|named| named != *boot));
            if stale {
                *state = LinkState::Connecting;
            }
            stale
        });
        if stale {
            slot.redial.notify_one();
        }
        let mut state = slot.state.subscribe();
        let settled = timeout_at(deadline, state.wait_for(|s| !matches!(s, LinkState::Connecting))).await;
        let (link, boot) = match settled.map_err(|_| CallError::NotSent(SubmitReason::Deadline))?.as_deref() {
            Ok(LinkState::Up(link, boot)) => (link.clone(), *boot),
            Ok(LinkState::Down(error, _)) => return Err(CallError::Unreachable(error.clone())),
            _ => return Err(CallError::Closed),
        };
        Ok((slot, link, boot))
    }

    /// A call's admission on this node, waiting for a supervised actor's next generation until `deadline`.
    async fn admit_local(
        &self,
        target: &Target,
        kind: u16,
        body: Bytes,
        deadline: Instant,
        trace: Option<TraceContext>,
        core: Option<&Arc<ReplyCore>>,
    ) -> Result<Result<(), Rejection>, CallError> {
        if target.incarnation != self.local.identity.incarnation {
            return Err(CallError::StaleNode);
        }
        let to = (target.endpoint, target.protocol, target.schema);
        match enter(trace, || self.dispatch(kind, &self.local, to, body, core)) {
            Ok(Some(wait)) => timeout_at(deadline, Scoped::new(trace, wait))
                .await
                .map_err(|_| CallError::NotSent(SubmitReason::Deadline)),
            admitted => Ok(admitted.map(drop)),
        }
    }

    /// `told` is `deadline` when the caller gave it, for [`Reply::time_left`].
    async fn call_local(
        &self,
        target: &Target,
        kind: u16,
        body: Bytes,
        deadline: Instant,
        told: Option<Instant>,
        trace: Option<TraceContext>,
    ) -> Result<Outcome, CallError> {
        if kind != REQUEST {
            let admitted = self.admit_local(target, kind, body, deadline, trace, None).await?;
            return Ok(Outcome::End(admitted.map_or_else(|r| r as u8, |()| ADMITTED)));
        }
        self.start_local(target, body, deadline, told, trace).await?.wait(self, Some(deadline)).await
    }

    /// A request admitted on this node by `deadline`.
    async fn start_local(
        &self,
        target: &Target,
        body: Bytes,
        deadline: Instant,
        told: Option<Instant>,
        trace: Option<TraceContext>,
    ) -> Result<Admitted, CallError> {
        let (tx, rx) = oneshot::channel();
        let core = ReplyCore::new(Sink::Local(Mutex::new(Some(tx))), told, usize::MAX, None);
        core.settle(self.admit_local(target, REQUEST, body, deadline, trace, Some(&core)).await?);
        Ok(Admitted { wait: AdmittedWait::Local(rx) })
    }

    #[cold]
    fn resolve_link_slow<'a>(
        self: &'a Arc<Self>,
        target: &'a Target,
        cached: Option<&'a LinkCache>,
        deadline: Instant,
    ) -> Pin<Box<dyn Future<Output = Result<Arc<Link>, CallError>> + Send + 'a>> {
        Box::pin(async move {
            let link = self.link(&target.node, target.lane, deadline).await?;
            if let Some(cache) = cached
                && link.is_usable()
                && link.sender.peer().identity.incarnation == target.incarnation
            {
                cache.set(&link);
            }
            Ok(link)
        })
    }

    /// Resolves the active session for `target`, hitting `cached` when its link is still live and current.
    /// Returns `(link, fast_hit)` where `fast_hit` means no await occurred.
    #[inline]
    async fn resolve_link(
        self: &Arc<Self>,
        target: &Target,
        cached: Option<&LinkCache>,
        deadline: Instant,
    ) -> Result<(Arc<Link>, bool), CallError> {
        if let Some(cache) = cached
            && let Some(link) = cache.get()
            && link.is_usable()
        {
            return Ok((link, true));
        }
        Ok((self.resolve_link_slow(target, cached, deadline).await?, false))
    }

    /// Builds a call frame on `link` with explicit wire `id` (callers validate `incarnation` and `is_gone` first).
    #[inline]
    fn encode_frame(
        link: &Link,
        target: &Target,
        (kind, compress): (u16, bool),
        id: u64,
        payload: Bytes,
        left: Option<Duration>,
        trace: Option<TraceContext>,
    ) -> Frame {
        // A body that only fits the frame without its trace context goes untraced rather than not at all. A deadline
        // and a window are never left out, so they take 8 and 4 bytes of the body's room.
        let window = (kind & PARTS != 0).then_some(parts::WINDOW);
        let trace = trace.filter(|_| {
            let room = payload.len() + TraceContext::WIRE_LEN + left.map_or(0, |_| 8) + window.map_or(0, |_| 4);
            CONTRACT_LEN + room <= link.sender.peer().max_frame
        });
        let (kind, prefix) = stamp(kind, target.protocol, trace, left, window);
        Frame {
            kind,
            schema: target.schema,
            protocol: target.endpoint,
            id,
            payload,
            compress,
            prefix,
            ..Frame::default()
        }
    }

    #[inline]
    fn check_link(link: &Link, target: &Target) -> Result<(), CallError> {
        if link.sender.peer().identity.incarnation != target.incarnation {
            return Err(CallError::StaleNode);
        }
        if link.is_gone(target.endpoint) {
            return Err(CallError::Rejected(Rejection::UnknownActor));
        }
        Ok(())
    }

    /// The session to `target` and an even-id call frame (used for streaming `Parts`/`Upload` calls).
    async fn prepare(
        self: &Arc<Self>,
        target: &Target,
        kind: u16,
        payload: Bytes,
        compress: bool,
        deadline: Instant,
        trace: Option<TraceContext>,
    ) -> Result<(Arc<Link>, Frame), CallError> {
        let link = self.link(&target.node, target.lane, deadline).await?;
        Self::check_link(&link, target)?;
        let left = (kind & DEADLINE != 0).then(|| deadline.saturating_duration_since(Instant::now()));
        let id = link.next_seq() << 1;
        let frame = Self::encode_frame(&link, target, (kind, compress), id, payload, left, trace);
        Ok((link, frame))
    }

    /// A frame the session to `target` refused. One closed under a call because its node left the view is `NoRoute`,
    /// and because the view names another boot of it `StaleNode`, so the caller looks again rather than retries a
    /// boot that is gone. A record of incarnation 0, as a static list can give, names no boot.
    fn not_sent(&self, target: &Target, reason: SubmitReason) -> CallError {
        if reason != SubmitReason::Closed {
            return CallError::NotSent(reason);
        }
        match self.membership.view().get(&target.node) {
            None => CallError::NoRoute,
            Some(m) if ![0, target.incarnation].contains(&m.record.incarnation) => CallError::StaleNode,
            Some(_) => CallError::NotSent(reason),
        }
    }

    async fn call_remote(
        self: &Arc<Self>,
        target: &Target,
        cached: Option<&LinkCache>,
        (kind, compress): (u16, bool),
        payload: Bytes,
        timing: (Instant, Option<Duration>),
        trace: Option<TraceContext>,
    ) -> Result<Outcome, CallError> {
        let (deadline, within) = timing;
        let _permit = self.pending.acquire_guard().ok_or(CallError::Busy)?;
        if kind & !DEADLINE == TELL {
            let (link, fast_hit) = self.resolve_link(target, cached, deadline).await?;
            Self::check_link(&link, target)?;
            let left = (kind & DEADLINE != 0).then(|| {
                if fast_hit && let Some(w) = within {
                    w.min(LONGEST)
                } else {
                    deadline.saturating_duration_since(Instant::now())
                }
            });
            let id = link.next_seq() << 1;
            let frame = Self::encode_frame(&link, target, (kind, compress), id, payload, left, trace);
            link.meters
                .submit(target.protocol, &link.sender, frame, Some(deadline))
                .await
                .map_err(|e| self.not_sent(target, e.reason))?;
            return Ok(Outcome::End(ADMITTED));
        }
        let admitted =
            self.send_request_cached(target, cached, (kind, compress), payload, timing, (trace, true)).await?;
        admitted.wait(self, Some(deadline)).await
    }

    /// A request's frame queued on the session to `target` by `deadline`.
    async fn send_request(
        self: &Arc<Self>,
        target: &Target,
        kind: u16,
        payload: Bytes,
        compress: bool,
        deadline: Instant,
        trace: Option<TraceContext>,
    ) -> Result<Admitted, CallError> {
        self.send_request_cached(target, None, (kind, compress), payload, (deadline, None), (trace, false)).await
    }

    async fn send_request_cached(
        self: &Arc<Self>,
        target: &Target,
        cached: Option<&LinkCache>,
        (kind, compress): (u16, bool),
        payload: Bytes,
        timing: (Instant, Option<Duration>),
        (trace, arm_now): (Option<TraceContext>, bool),
    ) -> Result<Admitted, CallError> {
        let (deadline, within) = timing;
        let (link, fast_hit) = self.resolve_link(target, cached, deadline).await?;
        Self::check_link(&link, target)?;
        let left = (kind & DEADLINE != 0).then(|| {
            if fast_hit && let Some(w) = within {
                w.min(LONGEST)
            } else {
                deadline.saturating_duration_since(Instant::now())
            }
        });
        let seq = link.next_seq();
        let deadline_ns = if arm_now { self.deadline_ns(deadline) } else { u64::MAX };
        let (slot_idx, id) = link.pending_table().arm(seq, target.protocol, deadline_ns).ok_or(CallError::Busy)?;
        let frame = Self::encode_frame(&link, target, (kind, compress), id, payload, left, trace);
        let every = self.cfg.transport.timing_sample_every as u64;
        // A watch is held open by design: its wait is not a round trip.
        let timed = every != 0 && seq.is_multiple_of(every) && target.endpoint != WATCH;
        let admitted = Admitted {
            wait: AdmittedWait::Remote(RemoteSlotGuard {
                link,
                slot_idx,
                id,
                started: timed.then(Instant::now),
                done: false,
                waker_fresh: false,
            }),
        };
        // Sent through the slot guard, which a refusal or a drop here releases cleanly.
        if let AdmittedWait::Remote(guard) = &admitted.wait {
            guard
                .link
                .meters
                .submit(target.protocol, &guard.link.sender, frame, Some(deadline))
                .await
                .map_err(|e| self.not_sent(target, e.reason))?;
        }
        if arm_now {
            self.arm_deadline(deadline_ns);
        }
        Ok(admitted)
    }

    /// A request admitted on its session, or on this node, by `request_timeout` from now: its answer is due `due` after
    /// that, or with no deadline it ends with its answer or the session. Until then or a drop it holds a call slot,
    /// counted and traced as one call.
    pub(crate) async fn start_request(
        self: &Arc<Self>,
        target: &Target,
        body: Bytes,
        due: Option<Duration>,
    ) -> Result<impl Future<Output = Result<Option<Bytes>, CallError>> + Send + 'static, CallError> {
        let (counted, deadline, here) = Counted::begin(self.clone(), target, "request", None)?;
        let admitted = async {
            let permit = self.pending.try_acquire_owned().ok_or(CallError::Busy)?;
            let admitted = if *target.node == *self.local.identity.node_id {
                self.start_local(target, body, deadline, None, here).await?
            } else {
                self.send_request(target, REQUEST, body, false, deadline, here).await?
            };
            Ok((permit, admitted))
        };
        match admitted.await {
            Ok((permit, mut admitted)) => {
                let due = due.map(|d| Instant::now() + d.min(LONGEST));
                if let Some(due) = due {
                    admitted.set_deadline(self, due);
                }
                Ok(async move {
                    let outcome = admitted.wait(&counted.engine, due).await;
                    drop(permit);
                    counted.end(outcome.and_then(Outcome::body))
                })
            }
            Err(e) => counted.end(Err(e)),
        }
    }

    pub async fn call(self: &Arc<Self>, target: &Target, kind: u16, body: Bytes) -> Result<Option<Bytes>, CallError> {
        self.call_with(target, kind, body, false, None).await
    }

    /// `within` replaces `request_timeout`, and the far side is told it.
    pub async fn call_with(
        self: &Arc<Self>,
        target: &Target,
        kind: u16,
        body: Bytes,
        compress: bool,
        within: Option<Duration>,
    ) -> Result<Option<Bytes>, CallError> {
        self.call_cached(target, None, kind, body, compress, within).await
    }

    pub(crate) async fn call_cached(
        self: &Arc<Self>,
        target: &Target,
        cached: Option<&LinkCache>,
        kind: u16,
        body: Bytes,
        compress: bool,
        within: Option<Duration>,
    ) -> Result<Option<Bytes>, CallError> {
        let name = ["tell", "send", "request"][(kind - TELL) as usize];
        self.counted(target, name, within, |deadline, here| async move {
            let outcome = if *target.node == *self.local.identity.node_id {
                self.call_local(target, kind, body, deadline, within.map(|_| deadline), here).await
            } else {
                let kind = if within.is_some() { kind | DEADLINE } else { kind };
                self.call_remote(target, cached, (kind, compress), body, (deadline, within), here).await
            };
            outcome.and_then(Outcome::body)
        })
        .await
    }

    #[inline]
    fn record_call_result<T>(&self, res: &Result<T, CallError>) {
        match res {
            Ok(_) => self.counters.inc_succeeded(),
            Err(CallError::Rejected(rejection)) => {
                if *rejection == Rejection::UnknownActor {
                    self.stale_routes.fetch_add(1, Relaxed);
                }
                self.counters.rejected.fetch_add(1, Relaxed);
            }
            Err(CallError::Timeout) => {
                self.counters.timed_out.fetch_add(1, Relaxed);
            }
            Err(CallError::OutcomeUnknown) => {
                self.counters.unknown.fetch_add(1, Relaxed);
            }
            Err(_) => {
                self.counters.failed.fetch_add(1, Relaxed);
            }
        }
    }

    #[cold]
    fn call_cached_boxed<'a>(
        self: &'a Arc<Self>,
        target: &'a Target,
        cached: &'a LinkCache,
        kind: u16,
        body: Bytes,
        within: Option<Duration>,
    ) -> Pin<Box<dyn Future<Output = Result<Option<Bytes>, CallError>> + Send + 'a>> {
        Box::pin(self.call_cached(target, Some(cached), kind, body, false, within))
    }

    /// Flat fast path for `RemoteRef::request`, `RemoteRef::request_within`, and `RemoteRef::send`:
    /// avoids nested async state machines and `Box::pin` overhead on warm remote calls, including traced calls.
    pub(crate) async fn call_fast(
        self: &Arc<Self>,
        target: &Target,
        cached: &LinkCache,
        local: bool,
        kind: u16,
        body: Bytes,
        within: Option<Duration>,
    ) -> Result<Option<Bytes>, CallError> {
        if local {
            return self.call_cached_boxed(target, cached, kind, body, within).await;
        }
        if self.is_closed() {
            return Err(CallError::Closed);
        }
        let waker = std::future::poll_fn(|cx| Poll::Ready(cx.waker().clone())).await;
        self.counters.inc_calls();
        let now = Instant::now();
        let parent = TraceContext::current();
        let (span, here) = match parent {
            Some(parent) if parent.is_sampled() => {
                let name = ["tell", "send", "request"][(kind - TELL) as usize];
                let mut span = Span::begin(parent, parent.child().span, SpanKind::Call, name);
                span.peer = Some(target.node.clone());
                let here = TraceContext { span: span.span, ..parent };
                (Some((span, now)), Some(here))
            }
            Some(parent) => (None, Some(parent)),
            None => (None, None),
        };
        struct CallGuard<'a> {
            engine: &'a Engine,
            span: Option<(Span, Instant)>,
            ended: bool,
        }
        impl Drop for CallGuard<'_> {
            #[inline]
            fn drop(&mut self) {
                if !self.ended {
                    if let Some((mut span, started)) = self.span.take() {
                        span.busy = started.elapsed();
                        span.error = Some("abandoned");
                        self.engine.cfg.tracer.record(span);
                    }
                    self.engine.counters.abandoned.fetch_add(1, Relaxed);
                }
            }
        }
        let mut call_guard = CallGuard { engine: self, span, ended: false };
        let res = async {
            let _permit = self.pending.acquire_guard().ok_or(CallError::Busy)?;
            let left = within.map(|d| d.min(LONGEST));
            let deadline = now + left.unwrap_or(self.cfg.request_timeout);
            let (link, fast_hit) = if let Some(link) = cached.get()
                && link.is_usable()
            {
                (link, true)
            } else {
                (self.resolve_link_slow(target, Some(cached), deadline).await?, false)
            };
            Self::check_link(&link, target)?;
            let seq = link.next_seq();
            let deadline_ns = self.deadline_ns(deadline);
            let (slot_idx, id) =
                link.pending_table().arm_with_waker(seq, target.protocol, deadline_ns, waker).ok_or(CallError::Busy)?;
            let mut prefix = axon_net::Prefix::default();
            prefix.put(&target.protocol.to_be_bytes());
            let mut wire_kind = kind;
            if let Some(trace) = here {
                let room = body.len() + TraceContext::WIRE_LEN + left.map_or(0, |_| 8);
                if CONTRACT_LEN + room <= link.sender.peer().max_frame {
                    wire_kind |= TRACED;
                    prefix.put(&trace.to_bytes());
                }
            }
            if let Some(w) = left {
                let rem = if fast_hit { w } else { deadline.saturating_duration_since(Instant::now()) };
                prefix.put(&(rem.as_micros() as u64).to_be_bytes());
                wire_kind |= DEADLINE;
            }
            let frame = Frame {
                kind: wire_kind,
                schema: target.schema,
                protocol: target.endpoint,
                id,
                payload: body,
                compress: false,
                prefix,
                ..Frame::default()
            };
            let every = self.cfg.transport.timing_sample_every as u64;
            let timed = every != 0 && seq.is_multiple_of(every) && target.endpoint != WATCH;
            let started = timed.then(|| if fast_hit { now } else { Instant::now() });
            let mut slot_guard = RemoteSlotGuard { link, slot_idx, id, started, done: false, waker_fresh: false };
            let mut yielded = false;
            {
                let mut submit_fut = std::pin::pin!(slot_guard.link.meters.submit(
                    target.protocol,
                    &slot_guard.link.sender,
                    frame,
                    Some(deadline),
                ));
                std::future::poll_fn(|cx| {
                    let r = submit_fut.as_mut().poll(cx);
                    if r.is_pending() {
                        yielded = true;
                    }
                    r
                })
                .await
                .map_err(|e| self.not_sent(target, e.reason))?;
            }
            self.arm_deadline(deadline_ns);
            slot_guard.waker_fresh = fast_hit && !yielded;
            let outcome = std::future::poll_fn(|cx| slot_guard.poll(self, cx)).await?;
            outcome.body()
        }
        .await;
        if let Some((mut span, started)) = call_guard.span.take() {
            span.busy = started.elapsed();
            span.error = res.as_ref().err().map(CallError::kind);
            self.cfg.tracer.record(span);
        }
        call_guard.ended = true;
        self.record_call_result(&res);
        res
    }

    /// Fast path for `RemoteRef::tell`: avoids `Counted` span bookkeeping, `stamp()` flag branches, and `peers` lock
    /// lookup on warm untraced remote calls.
    pub(crate) async fn tell_cached(
        self: &Arc<Self>,
        target: &Target,
        cached: &LinkCache,
        local: bool,
        body: Bytes,
    ) -> Result<(), CallError> {
        if local || TraceContext::current().is_some() {
            return self.call_cached_boxed(target, cached, TELL, body, None).await.map(drop);
        }
        if self.is_closed() {
            return Err(CallError::Closed);
        }
        self.counters.inc_calls();
        struct Guard<'a> {
            engine: &'a Engine,
            ended: bool,
        }
        impl Drop for Guard<'_> {
            #[inline]
            fn drop(&mut self) {
                if !self.ended {
                    self.engine.counters.abandoned.fetch_add(1, Relaxed);
                }
            }
        }
        let mut guard = Guard { engine: self, ended: false };
        let res = async {
            let _permit = self.pending.acquire_guard().ok_or(CallError::Busy)?;
            let deadline = Instant::now() + self.cfg.request_timeout;
            let link = if let Some(link) = cached.get()
                && link.is_usable()
            {
                link
            } else {
                self.resolve_link_slow(target, Some(cached), deadline).await?
            };
            Self::check_link(&link, target)?;
            let mut prefix = axon_net::Prefix::default();
            prefix.put(&target.protocol.to_be_bytes());
            let id = link.next_seq() << 1;
            let frame = Frame {
                kind: TELL,
                schema: target.schema,
                protocol: target.endpoint,
                id,
                payload: body,
                compress: false,
                prefix,
                ..Frame::default()
            };
            link.meters
                .submit(target.protocol, &link.sender, frame, Some(deadline))
                .await
                .map_err(|e| self.not_sent(target, e.reason))
        }
        .await;
        guard.ended = true;
        self.record_call_result(&res);
        res
    }

    /// Synchronous fast path for untraced `TELL` on a warm link or live local endpoint.
    pub(crate) fn try_tell_fast(&self, target: &Target, cached: &LinkCache, local: bool, body: Bytes) -> TryTellFast {
        if TraceContext::current().is_some() {
            return TryTellFast::NeedAsync(body);
        }
        if self.is_closed() {
            return TryTellFast::Done(Err(CallError::Closed));
        }
        if local {
            if target.incarnation != self.local.identity.incarnation {
                self.counters.inc_calls();
                let res = Err(CallError::StaleNode);
                self.record_call_result(&res);
                return TryTellFast::Done(res);
            }
            let Some(_permit) = self.pending.acquire_guard() else {
                self.counters.inc_calls();
                let res = Err(CallError::Busy);
                self.record_call_result(&res);
                return TryTellFast::Done(res);
            };
            self.counters.inc_calls();
            let to = (target.endpoint, target.protocol, target.schema);
            match self.dispatch(TELL, &self.local, to, body, None) {
                Ok(None) => {
                    self.record_call_result(&Ok(()));
                    return TryTellFast::Done(Ok(()));
                }
                Ok(Some(wait)) => return TryTellFast::WaitLocal(wait),
                Err(r) => {
                    let res = Err(CallError::Rejected(r));
                    self.record_call_result(&res);
                    return TryTellFast::Done(res);
                }
            }
        }
        let Some(link) = cached.get().filter(|l| l.is_usable()) else {
            return TryTellFast::NeedAsync(body);
        };
        let Some(_permit) = self.pending.acquire_guard() else {
            self.counters.inc_calls();
            let res = Err(CallError::Busy);
            self.record_call_result(&res);
            return TryTellFast::Done(res);
        };
        if let Err(e) = Self::check_link(&link, target) {
            self.counters.inc_calls();
            let res = Err(e);
            self.record_call_result(&res);
            return TryTellFast::Done(res);
        }
        let mut prefix = axon_net::Prefix::default();
        prefix.put(&target.protocol.to_be_bytes());
        let id = link.next_seq() << 1;
        let frame = Frame {
            kind: TELL,
            schema: target.schema,
            protocol: target.endpoint,
            id,
            payload: body,
            compress: false,
            prefix,
            ..Frame::default()
        };
        match link.meters.try_submit(target.protocol, &link.sender, frame) {
            Ok(()) => {
                self.counters.inc_calls();
                self.record_call_result(&Ok(()));
                TryTellFast::Done(Ok(()))
            }
            Err(e) if e.reason == SubmitReason::Full => TryTellFast::NeedAsync(e.frame.payload),
            Err(e) => {
                self.counters.inc_calls();
                let res = Err(self.not_sent(target, e.reason));
                self.record_call_result(&res);
                TryTellFast::Done(res)
            }
        }
    }

    /// Starts an untraced `REQUEST` synchronously on a warm link or live local endpoint for scatter fan-out,
    /// avoiding a per-peer `Box::pin` state machine.
    pub(crate) fn try_start_request_fast<'a>(
        self: &'a Arc<Self>,
        target: &Target,
        cached: &LinkCache,
        local: bool,
        body: Bytes,
        (within, deadline): (Duration, Instant),
        waker: &Waker,
    ) -> StartRequestFast<'a> {
        if TraceContext::current().is_some() {
            return StartRequestFast::NeedAsync(body);
        }
        if self.is_closed() {
            return StartRequestFast::Done(Err(CallError::Closed));
        }
        if local {
            if target.incarnation != self.local.identity.incarnation {
                self.counters.inc_calls();
                let res = Err(CallError::StaleNode);
                self.record_call_result(&res);
                return StartRequestFast::Done(res);
            }
            let Some(permit) = self.pending.acquire_guard() else {
                self.counters.inc_calls();
                let res = Err(CallError::Busy);
                self.record_call_result(&res);
                return StartRequestFast::Done(res);
            };
            let (tx, rx) = oneshot::channel();
            let core = ReplyCore::new(Sink::Local(Mutex::new(Some(tx))), Some(deadline), usize::MAX, None);
            let to = (target.endpoint, target.protocol, target.schema);
            match self.dispatch(REQUEST, &self.local, to, body, Some(&core)) {
                Ok(None) => {
                    core.settle(Ok(()));
                    self.counters.inc_calls();
                    return StartRequestFast::InFlight(FastRequest {
                        engine: self,
                        _permit: permit,
                        kind: FastRequestKind::Local(rx),
                        ended: false,
                    });
                }
                Ok(Some(wait)) => {
                    self.counters.inc_calls();
                    return StartRequestFast::InFlight(FastRequest {
                        engine: self,
                        _permit: permit,
                        kind: FastRequestKind::LocalWait { wait, core, rx },
                        ended: false,
                    });
                }
                Err(r) => {
                    core.settle(Err(r));
                    self.counters.inc_calls();
                    let res = Err(CallError::Rejected(r));
                    self.record_call_result(&res);
                    return StartRequestFast::Done(res);
                }
            }
        }
        let Some(link) = cached.get().filter(|l| l.is_usable()) else {
            return StartRequestFast::NeedAsync(body);
        };
        let Some(permit) = self.pending.acquire_guard() else {
            self.counters.inc_calls();
            let res = Err(CallError::Busy);
            self.record_call_result(&res);
            return StartRequestFast::Done(res);
        };
        if let Err(e) = Self::check_link(&link, target) {
            self.counters.inc_calls();
            let res = Err(e);
            self.record_call_result(&res);
            return StartRequestFast::Done(res);
        }
        let seq = link.next_seq();
        let deadline_ns = self.deadline_ns(deadline);
        let Some((slot_idx, id)) =
            link.pending_table().arm_with_waker(seq, target.protocol, deadline_ns, waker.clone())
        else {
            self.counters.inc_calls();
            let res = Err(CallError::Busy);
            self.record_call_result(&res);
            return StartRequestFast::Done(res);
        };
        let mut prefix = axon_net::Prefix::default();
        prefix.put(&target.protocol.to_be_bytes());
        prefix.put(&(within.as_micros() as u64).to_be_bytes());
        let frame = Frame {
            kind: REQUEST | DEADLINE,
            schema: target.schema,
            protocol: target.endpoint,
            id,
            payload: body,
            compress: false,
            prefix,
            ..Frame::default()
        };
        let every = self.cfg.transport.timing_sample_every as u64;
        let timed = every != 0 && seq.is_multiple_of(every) && target.endpoint != WATCH;
        let started = timed.then(Instant::now);
        let slot_guard = RemoteSlotGuard { link, slot_idx, id, started, done: false, waker_fresh: true };
        match slot_guard.link.meters.try_submit(target.protocol, &slot_guard.link.sender, frame) {
            Ok(()) => {
                self.counters.inc_calls();
                self.arm_deadline(deadline_ns);
                StartRequestFast::InFlight(FastRequest {
                    engine: self,
                    _permit: permit,
                    kind: FastRequestKind::Remote(slot_guard),
                    ended: false,
                })
            }
            Err(e) if e.reason == SubmitReason::Full => {
                drop(slot_guard);
                StartRequestFast::NeedAsync(e.frame.payload)
            }
            Err(e) => {
                drop(slot_guard);
                self.counters.inc_calls();
                let res = Err(self.not_sent(target, e.reason));
                self.record_call_result(&res);
                StartRequestFast::Done(res)
            }
        }
    }

    pub(crate) fn record_wait_local_result(&self, res: &Result<(), CallError>) {
        self.record_call_result(res);
    }

    /// A request answered in parts, counted and traced as one call by its first answer, at which it returns. It holds
    /// a call slot until its last part is read or it is dropped.
    pub(crate) async fn call_parts<P>(
        self: &Arc<Self>,
        target: &Target,
        body: Bytes,
        within: Option<Duration>,
    ) -> Result<Parts<P>, CallError> {
        self.counted(target, "request_parts", within, |deadline, here| async move {
            let permit = self.pending.try_acquire_owned().ok_or(CallError::Busy)?;
            let flow = Flow::new(parts::WINDOW);
            let idle = within.is_none().then_some(self.cfg.request_timeout);
            let mut parts = if *target.node == *self.local.identity.node_id {
                // Made first, so that a call that never gets to it stops the reply.
                let parts = Parts::new(flow.clone(), None, permit, idle, deadline);
                let core = ReplyCore::new(Sink::Flow(flow), within.map(|_| deadline), usize::MAX, None);
                core.settle(self.admit_local(target, REQUEST, body, deadline, here, Some(&core)).await?);
                parts
            } else {
                let kind = REQUEST | PARTS | if within.is_some() { DEADLINE } else { 0 };
                let (link, frame) = self.prepare(target, kind, body, false, deadline, here).await?;
                let id = frame.id;
                link.streaming().parts.lock().insert(id, (Waiter::Parts(flow.clone()), target.protocol));
                let (tokio, wait) = (self.tokio.clone(), self.cfg.transport.write_timeout);
                let grants = Grants { link: link.clone(), protocol: target.protocol, id, tokio, wait, body: false };
                let mut parts = Parts::new(flow, Some(grants), permit, idle, deadline);
                if let Err(e) = link.meters.submit(target.protocol, &link.sender, frame, Some(deadline)).await {
                    parts.finish();
                    return Err(self.not_sent(target, e.reason));
                }
                parts
            };
            parts.first().await?;
            Ok(parts)
        })
        .await
    }

    /// A request whose body follows in `parts`, counted and traced as one call. It returns at the reply, cutting what
    /// is left of the body; each wait for credit, and the wait for the reply after the handler last read the body, is
    /// bounded by `request_timeout`.
    pub(crate) async fn call_upload<S>(
        self: &Arc<Self>,
        target: &Target,
        head: Bytes,
        parts: S,
    ) -> Result<Option<Bytes>, CallError>
    where
        S: Stream<Item = Result<Bytes, CallError>>,
    {
        self.counted(target, "upload", None, |deadline, here| async move {
            let _permit = self.pending.acquire_guard().ok_or(CallError::Busy)?;
            let (tx, rx) = oneshot::channel();
            let mut body = self.open_upload::<()>(target, head, Waiter::One(tx), None, deadline, here).await?;
            let mut rx = std::pin::pin!(rx);
            let pumped = tokio::select! {
                biased;
                outcome = rx.as_mut() => return outcome.map_err(|_| CallError::OutcomeUnknown)?.body(),
                pumped = body.pump(parts, self.cfg.request_timeout) => pumped,
            };
            body.end(pumped?);
            body.answer(rx, self.cfg.request_timeout).await?.map_err(|_| CallError::OutcomeUnknown)?.body()
        })
        .await
    }

    /// An upload answered in parts: the body goes from a task of its own, cut when the reply ends or its `Parts` is
    /// dropped. It returns at the first part of the reply, as `call_parts` does.
    pub(crate) async fn call_upload_parts<P, S>(
        self: &Arc<Self>,
        target: &Target,
        head: Bytes,
        parts: S,
    ) -> Result<Parts<P>, CallError>
    where
        S: Stream<Item = Result<Bytes, CallError>> + Send + 'static,
    {
        self.counted(target, "upload_parts", None, |deadline, here| async move {
            let permit = self.pending.try_acquire_owned().ok_or(CallError::Busy)?;
            let (flow, idle) = (Flow::new(parts::WINDOW), self.cfg.request_timeout);
            // Made first, so that a call that never gets to it stops the reply.
            let mut reply = Parts::new(flow.clone(), None, permit, Some(idle), deadline);
            let body = self.open_upload(target, head, Waiter::Parts(flow), Some(&mut reply), deadline, here).await?;
            reply.send_body(&self.tokio, body, parts, idle);
            reply.first().await?;
            Ok(reply)
        })
        .await
    }

    /// Sends the head of an upload, whose answer goes to `waiter`, and returns the caller's end of its body. `reply`
    /// reads an answer in parts, and on another node learns where its credit goes.
    async fn open_upload<P>(
        self: &Arc<Self>,
        target: &Target,
        head: Bytes,
        waiter: Waiter,
        reply: Option<&mut Parts<P>>,
        deadline: Instant,
        here: Option<TraceContext>,
    ) -> Result<Body, CallError> {
        let flow = Flow::new(parts::WINDOW);
        if *target.node == *self.local.identity.node_id {
            let sink = match waiter {
                Waiter::One(tx) => Sink::Local(Mutex::new(Some(tx))),
                Waiter::Parts(reply) => Sink::Flow(reply),
            };
            let upload = Upload::new(flow.clone(), None, self.cfg.request_timeout);
            let extra = Some(Box::new(ReplyExtra { parts: None, body: Mutex::new(Some(upload)) }));
            let core = ReplyCore::new(sink, None, usize::MAX, extra);
            // Made first, so that a call that never gets to it cuts the body.
            let body = Body::new(flow, None, false);
            core.settle(self.admit_local(target, REQUEST, head, deadline, here, Some(&core)).await?);
            return Ok(body);
        }
        let kind = REQUEST | BODY | if reply.is_some() { PARTS } else { 0 };
        let (link, frame) = self.prepare(target, kind, head, false, deadline, here).await?;
        let (id, tokio, wait) = (frame.id, self.tokio.clone(), self.cfg.transport.write_timeout);
        let one = matches!(waiter, Waiter::One(_));
        let streaming = link.streaming();
        streaming.parts.lock().insert(id, (waiter, target.protocol));
        streaming.uploading.lock().insert(id, (flow.clone(), target.protocol));
        if let Some(reply) = reply {
            let (link, tokio) = (link.clone(), tokio.clone());
            reply.grants(Grants { link, protocol: target.protocol, id, tokio, wait, body: false });
        }
        let mut body = Body::new(
            flow,
            Some(Grants { link: link.clone(), protocol: target.protocol, id, tokio, wait, body: true }),
            one,
        );
        if let Err(e) = link.meters.submit(target.protocol, &link.sender, frame, Some(deadline)).await {
            // The head never went: there is no body to end.
            body.end(false);
            return Err(self.not_sent(target, e.reason));
        }
        Ok(body)
    }

    /// Counts, traces and bounds one call: `call` gets its deadline and the trace context it carries.
    async fn counted<T, F: Future<Output = Result<T, CallError>>>(
        &self,
        target: &Target,
        name: &'static str,
        within: Option<Duration>,
        call: impl FnOnce(Instant, Option<TraceContext>) -> F,
    ) -> Result<T, CallError> {
        let (counted, deadline, here) = Counted::begin(self, target, name, within)?;
        counted.end(call(deadline, here).await)
    }

    /// The boot incarnation of `node` as proven by its handshake, connecting if needed.
    pub async fn incarnation_of(self: &Arc<Self>, node: &Arc<str>) -> Result<u128, CallError> {
        if **node == *self.local.identity.node_id {
            return Ok(self.local.identity.incarnation);
        }
        let link = self.link(node, Lane::Control, Instant::now() + self.cfg.request_timeout).await?;
        Ok(link.sender.peer().identity.incarnation)
    }

    /// The shortest of the last four keepalive round trips on the `Control` session this node calls `node` on.
    pub fn round_trip(&self, node: &str) -> Option<Duration> {
        let peers = self.peers.read();
        let slot = peers.get(node)?[Lane::Control as usize].as_ref()?;
        let LinkState::Up(link, _) = &*slot.state.borrow() else { return None };
        Some(link.sender.min_rtt()).filter(|rtt| !rtt.is_zero())
    }

    /// A request to one of `node`'s system endpoints, with the incarnation it was sent to.
    pub(crate) async fn ask(
        self: &Arc<Self>,
        node: Arc<str>,
        endpoint: u64,
        body: Bytes,
    ) -> Result<(u128, Option<Bytes>), CallError> {
        let incarnation = self.incarnation_of(&node).await?;
        let (protocol, schema, lane) = (CONTROL_PROTOCOL, SYSTEM_SCHEMA, Lane::Control);
        let target = Target { node, incarnation, endpoint, protocol, schema, lane };
        Ok((incarnation, self.call(&target, REQUEST, body).await?))
    }

    pub fn stats(&self) -> EngineStats {
        let c = &self.counters;
        let lanes = self.peer_lanes();
        // A row per peer, direction and lane: an accepted session's that it replaced is not one.
        let links = self.links(&lanes, false);
        let peers = links.iter().map(|link| {
            let peer = link.sender.peer();
            let identity = &peer.identity;
            PeerStats {
                node: identity.node_id.clone(),
                incarnation: identity.incarnation,
                principal: peer.auth.principal().map(str::to_owned),
                outgoing: link.outgoing,
                pending: link.pending_len(),
                calls: link.calls(),
                request_rtt: link.rtt.get().map_or_else(HistogramSnapshot::default, |rtt| rtt.snapshot()),
                session: link.sender.stats(),
                version: peer.version,
                lane: peer.lane,
                near: link.near,
                down_ms: None,
            }
        });
        let down = lanes.iter().flat_map(|(node, lanes)| {
            let others = lanes.iter().zip(Lane::ALL).skip(1);
            let down = others.filter_map(|(slot, lane)| Some((lane, (*slot.as_ref()?.down_since.lock())?)));
            down.filter_map(move |(lane, since)| {
                let (incarnation, principal, version, near) = match &*lanes[Lane::Control as usize]
                    .as_ref()?
                    .state
                    .borrow()
                {
                    LinkState::Up(link, _) => {
                        let peer = link.sender.peer();
                        (peer.identity.incarnation, peer.auth.principal().map(str::to_owned), peer.version, link.near)
                    }
                    _ => return None,
                };
                Some(PeerStats {
                    node: node.to_string(),
                    incarnation,
                    principal,
                    outgoing: true,
                    pending: 0,
                    calls: 0,
                    request_rtt: HistogramSnapshot::default(),
                    session: SessionStats::default(),
                    version,
                    lane,
                    near,
                    down_ms: Some(u64::try_from(since.elapsed().as_millis()).unwrap_or(u64::MAX)),
                })
            })
        });
        let request_rtt_by_lane = std::array::from_fn(|i| c.rtt_by_lane[i].snapshot());
        let request_rtt = {
            let mut merged = Histogram::default();
            for lane_rtt in &request_rtt_by_lane {
                if lane_rtt.count() != 0 {
                    merged.merge(&Histogram::from(lane_rtt));
                }
            }
            if merged.count == 0 { HistogramSnapshot::default() } else { HistogramSnapshot::from(&merged) }
        };
        EngineStats {
            calls: c.calls(),
            succeeded: c.succeeded(),
            rejected: c.rejected.load(Relaxed),
            timed_out: c.timed_out.load(Relaxed),
            unknown_outcomes: c.unknown.load(Relaxed),
            failed: c.failed.load(Relaxed),
            abandoned: c.abandoned.load(Relaxed),
            inbound_calls: c.inbound(),
            inbound_rejected: std::array::from_fn(|i| c.inbound_rejected[i].load(Relaxed)),
            inbound_expired: c.inbound_expired.load(Relaxed),
            request_rtt,
            request_rtt_by_lane,
            connects: c.connects.load(Relaxed),
            dial_failures: c.dial_failures.load(Relaxed),
            pending: self.pending.in_use(),
            endpoints: self.registry.read().by_id.len(),
            listener: self.listener.get(),
            peers: peers.chain(down).collect(),
            versions: (*self.cfg.transport.versions.start(), *self.cfg.transport.versions.end()),
        }
    }
}

/// Every interleaving of the endpoint's return against the reply on another thread.
/// `RUSTFLAGS="--cfg axon_loom" cargo test -p axon-cluster --lib --release --target-dir target/loom engine::model`
#[cfg(test)] // apart from `axon_loom`, so clippy's allow-unwrap-in-tests sees a test module
#[cfg(axon_loom)]
mod model;

#[cfg(test)]
pub(crate) mod tests {
    use axon::ActorSystem;
    use axon_net::SharedSecret;

    use super::*;
    use crate::discovery::Discovery;
    use crate::{Cluster, ClusterConfig, MemoryDiscovery};

    pub(crate) async fn node(id: &str, discovery: MemoryDiscovery) -> (ActorSystem, Cluster) {
        let mut transport = axon_net::Config::new(id, SharedSecret::new(*b"0123456789abcdef0123").unwrap());
        transport.allow_plaintext = true;
        let mut cfg = ClusterConfig::new("127.0.0.1:0".parse().unwrap(), transport, discovery);
        let hour = Duration::from_secs(3600);
        // A boot that refused a dial is not dialled again while the test runs, unless a call has it redialled.
        cfg.backoff = Backoff { initial: hour, max: hour, jitter: 0.0 };
        // Nor does anything else wake the link's task: an Auth refusal waits out poll_interval before its redial.
        (cfg.poll_interval, cfg.resync_interval, cfg.heartbeat_interval) = (hour, hour, hour);
        let system = ActorSystem::builder().build().unwrap();
        let cluster = Cluster::start(&system, cfg).await.unwrap();
        (system, cluster)
    }

    /// On a multi-thread runtime a call can see b's new boot in the view before `reset_peer` has cleared the old
    /// boot's error from b's link. Here the view takes discovery's new snapshot without it, and on this one thread
    /// nothing runs between that and the call. The old boot is refused at another address, at another address under
    /// the same incarnation, and at b's own address, where b's handshake turns it away.
    #[tokio::test]
    async fn a_call_that_sees_a_new_boot_before_the_link_is_reset_waits_for_its_dial() {
        let (b_system, b) = node("b", MemoryDiscovery::new()).await;
        let new = b.record();
        let dead = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
        let olds = [
            NodeRecord { incarnation: new.incarnation - 1, address: dead, ..new.clone() },
            NodeRecord { address: dead, ..new.clone() },
            NodeRecord { incarnation: new.incarnation - 1, ..new.clone() },
        ];
        for old in olds {
            let discovery = MemoryDiscovery::new();
            discovery.register(&old).await.unwrap();
            let (a_system, a) = node("a", discovery.clone()).await;
            let (engine, id) = (&a.0.engine, Arc::<str>::from("b"));

            let refused = engine.incarnation_of(&id).await;
            assert!(matches!(refused, Err(CallError::Unreachable(_))), "{old:?}: {refused:?}");
            // The boot the view names is down: a call fails at once rather than waiting out a redial.
            let again = engine.incarnation_of(&id).await;
            assert!(matches!(again, Err(CallError::Unreachable(_))), "{old:?}: {again:?}");

            discovery.register(&new).await.unwrap();
            engine.membership.apply(discovery.snapshot().await.unwrap());
            assert_eq!(engine.incarnation_of(&id).await.unwrap(), new.incarnation, "{old:?}");

            // The reset that comes after keeps the link the call dialled to the boot the view names.
            let connects = engine.counters.connects.load(Relaxed);
            engine.reset_peer(&id);
            tokio::task::yield_now().await;
            assert_eq!(engine.incarnation_of(&id).await.unwrap(), new.incarnation, "{old:?}");
            assert_eq!(engine.counters.connects.load(Relaxed), connects, "{old:?}: the reset closed the new link");

            a_system.shutdown().await.unwrap();
        }
        b_system.shutdown().await.unwrap();
    }

    /// `reset_peer` closes the session to a node that left the view or that the view names another boot of, and
    /// until the link's task sees it end, a call still takes that link. On this one thread nothing runs between the
    /// reset and the call, which must say `NoRoute` or `StaleNode` and not `NotSent(Closed)`, so that a `KeyedRef`
    /// looks again rather than waits for a boot that is gone.
    #[tokio::test]
    async fn a_call_on_a_session_closed_because_its_node_left_or_restarted_looks_again() {
        for restarted in [false, true] {
            let discovery = MemoryDiscovery::new();
            let (b_system, b) = node("b", discovery.clone()).await;
            let (a_system, a) = node("a", discovery.clone()).await;
            let (engine, id) = (&a.0.engine, Arc::<str>::from("b"));
            let incarnation = engine.incarnation_of(&id).await.unwrap();

            if restarted {
                discovery.register(&NodeRecord { incarnation: incarnation + 1, ..b.record() }).await.unwrap();
            } else {
                discovery.unregister(&id, incarnation).await.unwrap();
            }
            engine.membership.apply(discovery.snapshot().await.unwrap());
            engine.reset_peer(&id);
            let (protocol, schema, lane) = (CONTROL_PROTOCOL, SYSTEM_SCHEMA, Lane::Control);
            let target = Target { node: id, incarnation, endpoint: LISTED, protocol, schema, lane };
            let refused = engine.call(&target, REQUEST, Bytes::new()).await;
            let looks_again = if restarted {
                matches!(refused, Err(CallError::StaleNode))
            } else {
                matches!(refused, Err(CallError::NoRoute))
            };
            assert!(looks_again, "restarted {restarted}: {refused:?}");

            a_system.shutdown().await.unwrap();
            b_system.shutdown().await.unwrap();
        }
    }

    /// A link numbers its calls 1, 2, 3.. whatever is in flight: a closed session and the deadline sweep wake their
    /// callers in that order, and every `timing_sample_every`th (128th) round trip is sampled. Numbered per thread,
    /// the calls made while others were in flight all had odd numbers: none was sampled, and the order they were
    /// woken in depended on the thread.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_link_numbers_its_calls_in_order_whatever_is_in_flight() {
        let discovery = MemoryDiscovery::new();
        let (b_system, _b) = node("b", discovery.clone()).await;
        let (a_system, a) = node("a", discovery.clone()).await;
        let (engine, id) = (a.0.engine.clone(), Arc::<str>::from("b"));
        let incarnation = engine.incarnation_of(&id).await.unwrap();
        let (protocol, schema, lane) = (CONTROL_PROTOCOL, SYSTEM_SCHEMA, Lane::Control);
        let target = Target { node: id, incarnation, endpoint: LISTED, protocol, schema, lane };
        let control = || {
            let links = engine.links(&engine.peer_lanes(), false);
            let link = links.iter().find(|l| l.outgoing && l.sender.peer().lane == Lane::Control).expect("dialled");
            (link.calls(), link.rtt.get().map_or(0, |rtt| rtt.snapshot().count()))
        };
        let (calls, sampled) = control();

        let mut callers = tokio::task::JoinSet::new();
        for _ in 0..64 {
            let (engine, target) = (engine.clone(), target.clone());
            callers.spawn(async move {
                for _ in 0..8 {
                    engine.call(&target, REQUEST, Bytes::new()).await.unwrap();
                }
            });
        }
        while let Some(caller) = callers.join_next().await {
            caller.unwrap();
        }
        // 64 callers of 8 calls each are 512 calls: whatever the count before them, 4 of their numbers are multiples
        // of 128.
        assert_eq!(control(), (calls + 512, sampled + 4));

        a_system.shutdown().await.unwrap();
        b_system.shutdown().await.unwrap();
    }

    /// Catches a link's reply slot that goes to the next request while a handler still holds the reply of the one
    /// before, so that an answer reaches the wrong caller, and one that is never given back.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_held_reply_keeps_its_slot_until_it_answers_its_own_caller() {
        let discovery = MemoryDiscovery::new();
        let (b_system, b) = node("b", discovery.clone()).await;
        let (a_system, a) = node("a", discovery.clone()).await;
        // The endpoint holds the reply to a body that starts with `h` and answers any other with the body.
        let held = Arc::new(Mutex::new(Vec::new()));
        let admit: Admit = Arc::new({
            let held = held.clone();
            move |_: &Peer, body: Bytes, reply: Option<Reply>| {
                let reply = reply.ok_or(Rejection::InvalidMessage)?;
                if body.starts_with(b"h") {
                    held.lock().push((body, reply))
                } else {
                    reply.send(body).unwrap()
                }
                Ok(None)
            }
        });
        let (protocol, schema, lane) = (7, 1, Lane::Control);
        let entry = Entry { name: "holds".into(), protocol, schema, lane, epoch: 0, admit };
        let endpoint = b.0.engine.register(None, false, entry).unwrap();
        let (engine, id) = (a.0.engine.clone(), Arc::<str>::from("b"));
        let incarnation = engine.incarnation_of(&id).await.unwrap();
        let target = Target { node: id, incarnation, endpoint, protocol, schema, lane };

        let waiting: Vec<_> = (0..8u8)
            .map(|i| {
                let (engine, target) = (engine.clone(), target.clone());
                tokio::spawn(async move { engine.call(&target, REQUEST, Bytes::from(vec![b'h', i])).await })
            })
            .collect();
        while held.lock().len() < 8 {
            tokio::task::yield_now().await;
        }
        for i in 0..500u16 {
            let body = Bytes::from(format!("e{i}"));
            assert_eq!(engine.call(&target, REQUEST, body.clone()).await.unwrap(), Some(body));
        }
        // Answered last to first, each with its own number.
        for (body, reply) in std::mem::take(&mut *held.lock()).into_iter().rev() {
            reply.send(Bytes::from(vec![b'H', body[1]])).unwrap();
        }
        for (i, waiting) in (0..8u8).zip(waiting) {
            assert_eq!(waiting.await.unwrap().unwrap(), Some(Bytes::from(vec![b'H', i])));
        }
        // 508 requests, at most 9 of them unanswered at once, all in the slab's first 16 slots.
        let serving = b.0.engine.links(&b.0.engine.peer_lanes(), false);
        let serving = serving.iter().find(|l| !l.outgoing && l.sender.peer().lane == lane).expect("accepted");
        assert_eq!((*serving.reply_slab().grow.lock(), b.0.engine.inbound_replies_in_flight()), (1, 0));

        a_system.shutdown().await.unwrap();
        b_system.shutdown().await.unwrap();
    }

    #[test]
    fn pending_table_rejects_stale_reply_after_slot_reuse_and_preserves_order() {
        let table = PendingTable::new();
        let waker = std::task::Waker::noop().clone();

        // Arm slot 0 with seq 1, expire it, and release it.
        let (slot_idx, id1) = table.arm_with_waker(1, 7, 100, waker.clone()).unwrap();
        assert_eq!(slot_idx, 0);
        assert_eq!(id1 & 1, 1);
        assert_eq!(table.active_count(), 1);
        let mut wakes = Vec::new();
        assert_eq!(table.sweep_expired(100, &mut wakes), u64::MAX);
        assert_eq!(wakes.len(), 1);
        assert_eq!(wakes[0].0, 1);
        assert!(table.is_empty());
        table.release_slot(slot_idx);

        // Reuse slot 0 for seq 2; a stale reply carrying id1 must not touch slot 0.
        let (slot_idx2, id2) = table.arm_with_waker(2, 9, 500, waker.clone()).unwrap();
        assert_eq!(slot_idx2, 0);
        assert_ne!(id1, id2);
        {
            let slot = table.slot(0).unwrap();
            let s = slot.state.lock();
            assert_ne!(s.id, id1);
            assert_eq!(s.id, id2);
            assert_eq!(s.protocol, 9);
            assert!(s.outcome.is_none());
        }

        // Spill across multiple overflow chunks and verify deterministic call-order wakeups on expiry and fail_all.
        let mut armed = vec![(slot_idx2, id2)];
        for seq in 3u64..=40 {
            let due = if seq % 2 == 0 { 200 } else { 600 };
            let (idx, id) = table.arm_with_waker(seq, 11, due, waker.clone()).unwrap();
            assert_eq!(id & 1, 1);
            armed.push((idx, id));
        }
        assert_eq!(table.active_count(), 39);

        wakes.clear();
        let next_min = table.sweep_expired(200, &mut wakes);
        assert_eq!(next_min, 500);
        wakes.sort_unstable_by_key(|(seq, _)| *seq);
        let expired_seqs: Vec<u64> = wakes.iter().map(|(seq, _)| *seq).collect();
        let expected_expired: Vec<u64> = (4u64..=40).step_by(2).collect();
        assert_eq!(expired_seqs, expected_expired);

        table.fail_all();
        assert!(table.is_empty());
        assert_eq!(table.active_count(), 0);
        for (idx, _) in armed {
            table.release_slot(idx);
        }
    }

    #[test]
    fn budget_enforces_exact_limit_and_releases_on_drop() {
        let budget = Arc::new(Budget::new(2));
        let p1 = budget.try_acquire_owned().unwrap();
        let g2 = budget.acquire_guard().unwrap();
        assert_eq!(budget.in_use(), 2);
        assert!(budget.try_acquire_owned().is_none());
        assert!(budget.acquire_guard().is_none());
        assert_eq!(budget.in_use(), 2);
        drop(g2);
        assert_eq!(budget.in_use(), 1);
        let p3 = budget.try_acquire_owned().unwrap();
        assert_eq!(budget.in_use(), 2);
        drop(p1);
        drop(p3);
        assert_eq!(budget.in_use(), 0);
    }

    /// Catches a limit large enough to keep spare permits per thread that admits more than it says, or fewer once
    /// permits were given back on another thread.
    #[test]
    #[expect(clippy::disallowed_methods, reason = "the test runs real threads")]
    fn a_budget_with_spare_permits_per_thread_keeps_its_exact_limit() {
        let budget = Arc::new(Budget::new(100));
        let all = |budget: &Arc<Budget>| (0..100).map(|_| budget.try_acquire_owned().unwrap()).collect::<Vec<_>>();
        let held = all(&budget);
        assert!(budget.try_acquire_owned().is_none());
        assert_eq!(budget.in_use(), 100);
        // Given back on another thread they are that thread's spare ones, which this one takes back at the limit.
        std::thread::spawn(move || drop(held)).join().unwrap();
        assert_eq!(budget.in_use(), 0);
        let mut held = all(&budget);
        assert!(budget.try_acquire_owned().is_none());
        held.truncate(7);
        assert_eq!(budget.in_use(), 7);
    }

    /// Catches a count of held permits that reads low while threads take and give back others: a drain that read
    /// zero would end with a reply still on its way.
    #[test]
    #[expect(clippy::disallowed_methods, reason = "the test runs real threads")]
    fn a_held_permit_is_counted_while_others_come_and_go() {
        let budget = Arc::new(Budget::new(4096));
        let held = budget.try_acquire_owned().unwrap();
        // Taken on one thread and given back on another, so that spare permits keep moving to and from the count.
        let pairs: Vec<_> = (0..4)
            .map(|_| {
                let (tx, rx) = std::sync::mpsc::sync_channel(1);
                let budget = budget.clone();
                let taking = std::thread::spawn(move || {
                    for _ in 0..40_000 {
                        tx.send(budget.try_acquire_owned().unwrap()).unwrap();
                    }
                });
                (taking, std::thread::spawn(move || rx.into_iter().for_each(drop)))
            })
            .collect();
        let mut least = usize::MAX;
        while !pairs.iter().all(|(taking, giving)| taking.is_finished() && giving.is_finished()) {
            least = least.min(budget.in_use());
        }
        assert!(least >= 1, "read {least} held with one held throughout");
        assert_eq!(budget.in_use(), 1);
        drop(held);
        assert_eq!(budget.in_use(), 0);
    }
}
