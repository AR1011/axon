//! Leases decided by a majority of acceptor nodes, with no leader; each acceptor logs who holds what, for the keys a
//! node held to be found after every acceptor restarted (spec/paxos-leases.md). The cores in `core.rs` decide; this
//! drives them over the cluster and writes the log.

mod core;
#[cfg(test)]
mod sim;

use std::collections::{BTreeSet, HashMap, VecDeque};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, OnceLock, Weak};
use std::task::Poll;
use std::time::Duration;

use axon::Lane;
use axon::files::Files;
use axon::trace::unix_micros as unix_us;
use bytes::Bytes;
use parking_lot::Mutex;
use tokio::sync::{Notify, oneshot};
use tokio::task::{JoinHandle, JoinSet};

use self::core::{
    Acceptor, Answer, HELD_SCHEMA, Item, LoadedLog, MAX_ACCEPTORS, MAX_LEASE, META_SCHEMA, MetaRep, MetaReqBorrowed,
    Out, Proposer, SCHEMA, StoredValue, decode_answers, decode_held, decode_held_ask, decode_items_borrowed,
    decode_meta_rep, decode_meta_req_borrowed, encode_answers, encode_held, encode_held_ask, encode_items,
    encode_meta_inspect, encode_meta_put_value, encode_meta_rep, encode_meta_transfer, encode_meta_watch, node_of,
    too_far,
};
use crate::ownership::{LeaseCasOutcome, LeaseSnapshot, MAX_LEASE_VALUE_BYTES, lease_hold, lease_wait};
use crate::{
    BoxFuture, Cluster, ClusterError, Holder, OwnershipAuthority, OwnershipError, ProviderInfo, ProviderLink,
    Rejection, Reply, WeakCluster,
};

const SERVICE: &str = "axon.lease";
/// Which keys a node holds, asked of an acceptor.
const HELD: &str = "axon.lease.held";
/// Quorum inspect and epoch-fenced metadata writes, asked of an acceptor.
const META: &str = "axon.lease.meta";
pub(crate) const PROTOCOL: u64 = 0x4158_4f4e_4c45_4153;
const SWEEP_EVERY: Duration = Duration::from_secs(1);
/// How long the log waits after a failed write before it tries again.
const RETRY_WRITE: Duration = Duration::from_secs(1);

pub struct PaxosConfig {
    /// Node ids of the acceptors, the same list on every node. 1 to 7 entries.
    pub acceptors: Vec<String>,
    /// How long an acceptor keeps a lease it accepted, at most 5 min. `lease_grace` must stay inside it.
    pub lease: Duration,
    /// Upper bound on how fast two clocks drift apart, as a fraction.
    pub drift: f64,
    /// Most keys one acceptor tracks, counting those its log restored and lapsed leases it still lists; a request
    /// about another is answered `Full`. Every acceptor sees every key, so this bounds the keys of the whole cluster.
    pub max_leases: usize,
    /// Where an acceptor logs the leases it grants, each synced before the grant is answered while the store works
    /// (a write that fails, or hangs past a round's patience, lets answers go unsynced until one lands): required on a
    /// node that is on `acceptors`, and kept across its restarts (a directory of its own, `axon::files::OsFiles`, one
    /// per `PaxosLeases`), or a restart of every acceptor at once forgets which node held which key. Not read on other
    /// nodes.
    pub store: Option<Arc<dyn Files>>,
}

impl PaxosConfig {
    pub fn new(acceptors: impl IntoIterator<Item = impl Into<String>>) -> Self {
        Self {
            acceptors: acceptors.into_iter().map(Into::into).collect(),
            lease: Duration::from_secs(6),
            drift: 0.01,
            max_leases: 100_000,
            store: None,
        }
    }

    /// How long a holder believes after sending a propose.
    fn hold(&self) -> Duration {
        lease_hold(self.lease, self.drift)
    }

    /// How long a round waits for answers.
    fn patience(&self) -> Duration {
        self.lease / 6
    }

    /// The endpoint's protocol id, so that nodes whose acceptors, lease or drift differ refuse each
    /// other's votes: their majorities need not share an acceptor, and a lease one believes may
    /// outlast another's restart wait. The order of the list does not matter. The log's header carries it too, so an
    /// acceptor does not list another configuration's leases.
    fn protocol(&self) -> u64 {
        let mut acceptors: Vec<_> = self.acceptors.iter().map(String::as_bytes).collect();
        acceptors.sort();
        let settings = [(self.lease.as_micros() as u64).to_le_bytes(), self.drift.to_bits().to_le_bytes()];
        let bytes = acceptors.into_iter().flat_map(|a| a.iter().chain([&0])).chain(settings.iter().flatten());
        crate::placement::fnv(PROTOCOL, bytes.copied())
    }
}

/// Leases for one node over the cluster. A node whose id is in `acceptors` also serves as one.
pub struct PaxosLeases(Arc<Shared>);

struct Shared {
    cfg: PaxosConfig,
    protocol: u64,
    /// The system's, from `attach` on.
    clock: OnceLock<axon::Clock>,
    cluster: OnceLock<WeakCluster>,
    local: OnceLock<String>,
    proposer: Mutex<Option<Proposer>>,
    acceptor: OnceLock<Mutex<Accepting>>,
    /// Wakes the task that writes the acceptor's log.
    writes: Arc<Notify>,
    acquiring: Mutex<HashMap<Arc<str>, VecDeque<Waiter>>>,
    renewal: Mutex<Option<Renewal>>,
    /// Keys lost that no renewal has named yet, some seen by a renewal whose caller gave up.
    gone: Mutex<BTreeSet<Arc<str>>>,
    /// Last `(epoch, seq)` written locally per key for monotonic fenced metadata writes.
    meta_seq: Mutex<HashMap<Arc<str>, (u64, u64)>>,
    /// Striped serialization locks for concurrent local metadata writes / CAS operations.
    meta_locks: Box<[tokio::sync::Mutex<()>]>,
    /// Per-key last observed acceptor change versions, indexed by acceptor slot, for push watch long-polls.
    watch_versions: Mutex<HashMap<Arc<str>, [u64; MAX_ACCEPTORS]>>,
    links: Vec<Mutex<Link>>,
    acquired: AtomicU64,
    held_by_other: AtomicU64,
    lost: AtomicU64,
}

type Waiter = oneshot::Sender<Result<u64, OwnershipError>>;

struct HeldCache {
    generation: u64,
    node: String,
    kinds: Vec<String>,
    keys: Vec<Arc<str>>,
}

const MAX_WATCHERS: usize = 1024;

struct Accepting {
    core: Acceptor,
    swept: Duration,
    /// Answers about keys whose last grant or release is not synced yet, each with the frame it waits for: at most a
    /// round's patience of them, since a write out longer counts as failing.
    waiting: Vec<(u64, To, Vec<Answer>)>,
    /// Metadata write replies waiting for their `LOG_VALUE` frame to sync.
    meta_waiting: Vec<(u64, MetaTo, MetaRep)>,
    /// Cached sorted keys for paginated `Holder::Node` scans at `core.held_gen()`.
    held_cache: Option<HeldCache>,
    /// Active long-poll change watchers parked per key `(watch_id, reply_sink, timeout_abort)`.
    watchers: HashMap<Arc<str>, Vec<(u64, MetaTo, tokio::task::AbortHandle)>>,
    watcher_count: usize,
    next_watch_id: u64,
}

impl Accepting {
    fn wake_key_watchers(&mut self, key: &str, out: &mut Vec<(MetaTo, u64)>) {
        if self.watchers.is_empty() {
            return;
        }
        if let Some(list) = self.watchers.remove(key) {
            let ver = self.core.key_version(key);
            self.watcher_count = self.watcher_count.saturating_sub(list.len());
            for (_, to, abort) in list {
                abort.abort();
                out.push((to, ver));
            }
        }
    }
}

/// Who an acceptor's answers go to.
enum To {
    Peer(Reply),
    Local(oneshot::Sender<Vec<Answer>>),
}

enum MetaTo {
    Peer(Reply),
    Local(oneshot::Sender<MetaRep>),
}

impl MetaTo {
    fn send(self, rep: MetaRep) {
        match self {
            MetaTo::Peer(reply) => drop(reply.send(encode_meta_rep(&rep))),
            MetaTo::Local(tx) => drop(tx.send(rep)),
        }
    }
}

enum LocalAccept {
    Immediate(Vec<Answer>),
    Wait(oneshot::Receiver<Vec<Answer>>),
    Err(&'static str),
}

impl To {
    fn send(self, answers: Vec<Answer>) {
        match self {
            To::Peer(reply) => drop(reply.send(encode_answers(&answers))),
            To::Local(tx) => drop(tx.send(answers)),
        }
    }
}

/// One renewal out at a time. Whoever asks meanwhile is refused: its rounds were sent earlier than
/// it asked, and the caller counts a key it does not name as extended from when it asked.
struct Renewal {
    /// The keys it could not extend, but for those lost.
    failed: Vec<(String, OwnershipError)>,
    done: oneshot::Sender<Vec<(String, OwnershipError)>>,
}

#[derive(Default)]
struct Link {
    /// Since when the last request's outcome, answered or `error`, holds; `None` before the first.
    since: Option<Duration>,
    /// When the last request ended, or `can_grant` asked a failing link again.
    checked: Option<Duration>,
    error: Option<String>,
}

impl PaxosLeases {
    pub fn new(cfg: PaxosConfig) -> Result<Self, OwnershipError> {
        let invalid = |why: &str| Err(OwnershipError::Unavailable(why.into()));
        if cfg.acceptors.is_empty() || cfg.acceptors.len() > MAX_ACCEPTORS {
            return invalid(&format!("between 1 and {MAX_ACCEPTORS} acceptors"));
        }
        if cfg.acceptors.iter().enumerate().any(|(i, a)| cfg.acceptors[..i].contains(a)) {
            return invalid("an acceptor listed twice would vote twice");
        }
        if !(0.0..0.1).contains(&cfg.drift) {
            return invalid("drift must be below 10 %");
        }
        if cfg.lease > MAX_LEASE {
            return invalid("the lease must be at most 5 min");
        }
        if cfg.hold() < cfg.lease / 2 {
            return invalid("the lease is too short for the drift and the margin");
        }
        let links = cfg.acceptors.iter().map(|_| Mutex::default()).collect();
        Ok(Self(Arc::new(Shared {
            protocol: cfg.protocol(),
            cfg,
            clock: OnceLock::new(),
            cluster: OnceLock::new(),
            local: OnceLock::new(),
            proposer: Mutex::new(None),
            acceptor: OnceLock::new(),
            writes: Arc::default(),
            acquiring: Mutex::default(),
            renewal: Mutex::new(None),
            gone: Mutex::default(),
            meta_seq: Mutex::default(),
            meta_locks: (0..4096).map(|_| tokio::sync::Mutex::new(())).collect(),
            watch_versions: Mutex::default(),
            links,
            acquired: AtomicU64::new(0),
            held_by_other: AtomicU64::new(0),
            lost: AtomicU64::new(0),
        })))
    }

    /// Whether this node's acceptor still refuses everything after its start, because it forgot what it
    /// promised before. False on a node that is not an acceptor. Restart the next acceptor only once it is false.
    pub fn warming(&self) -> bool {
        self.0.acceptor.get().is_some_and(|a| a.lock().core.warming(self.0.now()))
    }

    /// Read-only quorum query for `key`, returning the active holder (if any), highest epoch,
    /// and committed opaque metadata payload without mutating any acceptor promise.
    pub async fn get(&self, key: &str) -> Result<LeaseSnapshot, OwnershipError> {
        let (snap, _) = self.0.inspect_quorum(key).await?;
        Ok(snap)
    }

    /// Acquires `key` and reads its latest committed metadata payload from a quorum.
    pub async fn acquire_with_value(&self, key: &str) -> Result<(u64, Option<Bytes>), OwnershipError> {
        let epoch = self.acquire(key).await?;
        let (snap, _max_promise) = self.0.inspect_quorum(key).await?;
        let Some(ballot_epoch) = self.0.holds_ballot_local(key, epoch) else {
            return Err(OwnershipError::Lost);
        };
        if snap.epoch > ballot_epoch {
            return Err(OwnershipError::Lost);
        }
        Ok((epoch, snap.value))
    }

    /// Epoch-fenced write of an optional opaque metadata payload (at most [`MAX_LEASE_VALUE_BYTES`])
    /// associated with `key`. Requires this process to currently hold `key` at `epoch`; stale
    /// epochs or non-holders are rejected with [`OwnershipError::Lost`]. Returns the committed
    /// per-epoch sequence number.
    pub async fn set_value(&self, key: &str, epoch: u64, value: Option<Bytes>) -> Result<u64, OwnershipError> {
        self.0.set_value_quorum(key, epoch, value).await
    }

    /// Epoch-fenced compare-and-set of the opaque metadata payload associated with `key`. Requires
    /// this process to currently hold `key` at `epoch` and the current committed payload to equal
    /// `expected`. Rejects stale epochs or non-holders with [`OwnershipError::Lost`].
    pub async fn compare_and_set_value(
        &self,
        key: &str,
        epoch: u64,
        expected: Option<Bytes>,
        value: Option<Bytes>,
    ) -> Result<LeaseCasOutcome, OwnershipError> {
        self.0.cas_value_quorum(key, epoch, expected, value).await
    }
}

impl Drop for Shared {
    /// The log's writer holds only a weak reference, and stops when woken without one.
    fn drop(&mut self) {
        self.writes.notify_one();
    }
}

impl Shared {
    /// On the system's clock, so that a read from any thread is right where a simulation gives each node its own.
    fn now(&self) -> Duration {
        self.clock.get().map_or(Duration::ZERO, axon::Clock::now)
    }

    /// Runs `f` on the proposer, then sends what it asks for and hands out what it decided, all
    /// under the proposer's lock so that answers reach their waiters in the order it gave them.
    fn step(
        self: &Arc<Self>,
        f: impl FnOnce(&mut Proposer, Duration, u64, &mut Vec<Out>),
    ) -> Result<Vec<JoinHandle<()>>, OwnershipError> {
        let mut proposer = self.proposer.lock();
        let p = proposer.as_mut().ok_or_else(|| OwnershipError::Unavailable("not attached to a cluster".into()))?;
        let mut out = Vec::new();
        f(p, self.now(), unix_us(), &mut out);
        Ok(self.dispatch(p, out))
    }

    /// Not generic, unlike `step`: the replies it spawns step again.
    fn dispatch(self: &Arc<Self>, p: &mut Proposer, out: Vec<Out>) -> Vec<JoinHandle<()>> {
        let (mut sends, mut out) = (Vec::new(), VecDeque::from(out));
        let inline_local = self.cfg.acceptors.len() > 1;
        while let Some(o) = out.pop_front() {
            match o {
                Out::Send { request, acceptor, items } => {
                    if inline_local && self.local.get() == Some(&self.cfg.acceptors[acceptor]) {
                        match self.accept_local_inline(&items) {
                            LocalAccept::Immediate(answers) => {
                                self.record_link(acceptor, None);
                                let mut next = Vec::new();
                                p.reply(request, Some(answers), self.now(), unix_us(), &mut next);
                                out.extend(next);
                            }
                            LocalAccept::Wait(rx) => {
                                let this = self.clone();
                                sends.push(tokio::spawn(async move {
                                    let answers = this.finish_local(acceptor, rx).await;
                                    let _ =
                                        this.step(|p, now, unix_us, out| p.reply(request, answers, now, unix_us, out));
                                }));
                            }
                            LocalAccept::Err(why) => {
                                self.record_link(acceptor, Some(why.to_owned()));
                                let mut next = Vec::new();
                                p.reply(request, None, self.now(), unix_us(), &mut next);
                                out.extend(next);
                            }
                        }
                    } else {
                        let this = self.clone();
                        sends.push(tokio::spawn(async move {
                            let answers = this.ask(acceptor, items).await;
                            let _ = this.step(|p, now, unix_us, out| p.reply(request, answers, now, unix_us, out));
                        }));
                    }
                }
                Out::Done { key, renew: true, result: Err(OwnershipError::Lost) } => {
                    self.lost.fetch_add(1, Relaxed);
                    self.gone.lock().insert(key);
                }
                Out::Done { key, renew: true, result: Err(error) } => {
                    if let Some(renewal) = self.renewal.lock().as_mut() {
                        renewal.failed.push((key.to_string(), error));
                    }
                }
                Out::Done { renew: true, .. } => {}
                Out::Done { key, renew: false, result } => {
                    match &result {
                        Ok(_) => {
                            self.acquired.fetch_add(1, Relaxed);
                            // An earlier loss of the key is no news to whoever holds it now.
                            self.gone.lock().remove(&key);
                        }
                        Err(OwnershipError::Held(_)) => {
                            self.held_by_other.fetch_add(1, Relaxed);
                        }
                        Err(_) => {}
                    }
                    let waiter = {
                        let mut acquiring = self.acquiring.lock();
                        let waiter = acquiring.get_mut(&key).and_then(VecDeque::pop_front);
                        if acquiring.get(&key).is_some_and(VecDeque::is_empty) {
                            acquiring.remove(&key);
                        }
                        waiter
                    };
                    // Its caller gave up (`Pending`).
                    let unheard = match waiter {
                        Some(waiter) => waiter.send(result).err(),
                        None => Some(result),
                    };
                    if let Some(Ok(_)) = unheard {
                        let mut released = Vec::new();
                        p.release(&key, &mut released);
                        out.extend(released);
                    }
                }
            }
        }
        if !p.renewing()
            && let Some(renewal) = self.renewal.lock().take()
        {
            let _ = renewal.done.send(renewal.failed);
        }
        sends
    }

    fn record_link(&self, acceptor: usize, error: Option<String>) {
        let (mut link, now) = (self.links[acceptor].lock(), self.now());
        if link.since.is_none() || link.error.is_some() != error.is_some() {
            link.since = Some(now);
        }
        (link.checked, link.error) = (Some(now), error);
    }

    /// Processes a local acceptor batch synchronously; only allocates a oneshot channel if log sync is required.
    fn accept_local_inline(&self, items: &[Item]) -> LocalAccept {
        let Some(acceptor_lock) = self.acceptor.get() else {
            return LocalAccept::Err("not serving as an acceptor");
        };
        let (now, unix_us) = (self.now(), unix_us());
        let mut acceptor = acceptor_lock.lock();
        let Accepting { core, swept, held_cache, .. } = &mut *acceptor;
        if now >= *swept + SWEEP_EVERY {
            core.sweep(now);
            *swept = now;
            if held_cache.as_ref().is_some_and(|c| c.generation != core.held_gen()) {
                *held_cache = None;
            }
            self.writes.notify_one();
        }
        let (answers, frame) = core.answer_all(items, now, unix_us);
        let mut woke = Vec::new();
        if !acceptor.watchers.is_empty() {
            for (item, ans) in items.iter().zip(&answers) {
                if *ans == Answer::Accepted && item.kind != self::core::Kind::Prepare {
                    acceptor.wake_key_watchers(&item.key, &mut woke);
                }
            }
        }
        let out = if let Some(frame) = frame {
            let (tx, rx) = oneshot::channel();
            acceptor.waiting.push((frame, To::Local(tx), answers));
            self.writes.notify_one();
            LocalAccept::Wait(rx)
        } else {
            LocalAccept::Immediate(answers)
        };
        drop(acceptor);
        for (to, ver) in woke {
            to.send(MetaRep::Watched(ver));
        }
        out
    }

    async fn finish_local(&self, acceptor: usize, rx: oneshot::Receiver<Vec<Answer>>) -> Option<Vec<Answer>> {
        let answers = match tokio::time::timeout(self.cfg.patience(), rx).await {
            Ok(answers) => answers.map_err(|_| "stopped".to_owned()),
            Err(_) => Err("timed out".to_owned()),
        };
        self.record_link(acceptor, answers.as_ref().err().cloned());
        answers.ok()
    }

    /// One acceptor's answers, or `None` when it did not answer in time or the request failed; `links` says why.
    async fn ask(&self, acceptor: usize, items: Vec<Item>) -> Option<Vec<Answer>> {
        let node = &self.cfg.acceptors[acceptor];
        let answers = if self.local.get() == Some(node) {
            let (tx, rx) = oneshot::channel();
            match self.accept(&items, To::Local(tx)) {
                // Held for the log as a peer's are: the same patience, or the round keeps the request in flight.
                Ok(()) => match tokio::time::timeout(self.cfg.patience(), rx).await {
                    Ok(answers) => answers.map_err(|_| "stopped".to_owned()),
                    Err(_) => Err("timed out".to_owned()),
                },
                Err(why) => Err(why.to_owned()),
            }
        } else {
            let cluster = self.cluster.get().and_then(WeakCluster::upgrade);
            match cluster {
                None => Err("the cluster stopped".to_owned()),
                Some(cluster) => {
                    let call = cluster.request(node, SERVICE, self.protocol, SCHEMA, encode_items(&items));
                    match tokio::time::timeout(self.cfg.patience(), call).await {
                        Ok(Ok(body)) => decode_answers(body).ok_or_else(|| "undecodable answer".to_owned()),
                        Ok(Err(ClusterError::ProtocolMismatch)) => {
                            Err("another acceptor list, lease or drift".to_owned())
                        }
                        Ok(Err(ClusterError::SchemaMismatch { .. })) => Err("another axon version".to_owned()),
                        Ok(Err(error)) => Err(error.to_string()),
                        Err(_) => Err("timed out".to_owned()),
                    }
                }
            }
        };
        self.record_link(acceptor, answers.as_ref().err().cloned());
        answers.ok()
    }

    /// The keys of `kinds` that `holder` holds at one acceptor, page by page, or `None` when it did not answer, is
    /// warming, or serves another schema of the question.
    async fn held_at(&self, acceptor: usize, holder: Holder<'_>, kinds: &[String]) -> Option<Vec<String>> {
        let target = &self.cfg.acceptors[acceptor];
        if self.local.get() == Some(target) {
            let keys = self.acceptor.get()?.lock().core.held_all(holder, kinds, self.now())?;
            return Some(keys.into_iter().map(|key| key.to_string()).collect());
        }
        let mut keys: Vec<String> = Vec::new();
        loop {
            let after = keys.last().map_or("", String::as_str);
            let cluster = self.cluster.get()?.upgrade()?;
            let ask = encode_held_ask(holder, after, kinds);
            let call = cluster.request(target, HELD, self.protocol, HELD_SCHEMA, ask);
            let (page, more) = decode_held(tokio::time::timeout(self.cfg.patience(), call).await.ok()?.ok()?)?;
            // An empty page cannot move `after` on.
            let done = !more || page.is_empty();
            keys.extend(page);
            if done {
                return Some(keys);
            }
        }
    }

    fn start_proposer(&self, ballot_node: Arc<str>) {
        let cfg = &self.cfg;
        // Two phases, each waiting at most for one request ahead of its own.
        let round = cfg.patience() * 4;
        *self.proposer.lock() = Some(Proposer::new(ballot_node, cfg.acceptors.len(), cfg.lease, cfg.hold(), round));
    }

    /// Serves as an acceptor that refuses everything for `wait`, with its log and the task that writes it, if any.
    fn start_acceptor(self: &Arc<Self>, wait: Duration, max_leases: usize, log: Option<(LoadedLog, Arc<dyn Files>)>) {
        let now = self.now();
        let core = Acceptor::new(now, unix_us(), wait, max_leases);
        let (core, files) = match log {
            Some((loaded, files)) => (core.with_loaded_log(loaded, self.protocol, now), Some(files)),
            None => (core, None),
        };
        let _ = self.acceptor.set(Mutex::new(Accepting {
            core,
            swept: now,
            waiting: Vec::new(),
            meta_waiting: Vec::new(),
            held_cache: None,
            watchers: HashMap::new(),
            watcher_count: 0,
            next_watch_id: 1,
        }));
        if let Some(files) = files {
            tokio::spawn(write_log(Arc::downgrade(self), self.writes.clone(), files, self.cfg.patience()));
        }
    }

    fn held(&self, holder: Holder<'_>, kinds: &[String], after: &str) -> Option<(Vec<Arc<str>>, bool)> {
        let now = self.now();
        let mut guard = self.acceptor.get()?.lock();
        let Accepting { core, held_cache, .. } = &mut *guard;
        if core.warming(now) {
            return None;
        }
        if let Holder::Node(node) = holder {
            let generation = core.held_gen();
            let cache_hit = held_cache
                .as_ref()
                .is_some_and(|c| c.generation == generation && c.node == node && c.kinds.as_slice() == kinds);
            if !cache_hit {
                let keys = core.held_all(holder, kinds, now)?;
                *held_cache = Some(HeldCache { generation, node: node.to_owned(), kinds: kinds.to_vec(), keys });
            }
            let (page, more) = Acceptor::held_page(&held_cache.as_ref().expect("populated above").keys, after);
            if !more {
                *held_cache = None;
            }
            return Some((page, more));
        }
        core.held_by(holder, kinds, after, now)
    }

    /// Answers `items` to `to`, once the log has synced what they answer, unless this is not an acceptor.
    fn accept(&self, items: &[Item], to: To) -> Result<(), &'static str> {
        let (now, unix_us) = (self.now(), unix_us());
        let mut acceptor = self.acceptor.get().ok_or("not serving as an acceptor")?.lock();
        let Accepting { core, swept, held_cache, .. } = &mut *acceptor;
        if now >= *swept + SWEEP_EVERY {
            core.sweep(now);
            *swept = now;
            if held_cache.as_ref().is_some_and(|c| c.generation != core.held_gen()) {
                *held_cache = None;
            }
            // What it forgot is logged whether or not an answer waits for a write.
            self.writes.notify_one();
        }
        let (answers, frame) = core.answer_all(items, now, unix_us);
        let mut woke = Vec::new();
        if !acceptor.watchers.is_empty() {
            for (item, ans) in items.iter().zip(&answers) {
                if *ans == Answer::Accepted && item.kind != self::core::Kind::Prepare {
                    acceptor.wake_key_watchers(&item.key, &mut woke);
                }
            }
        }
        if let Some(frame) = frame {
            acceptor.waiting.push((frame, to, answers));
            self.writes.notify_one();
            drop(acceptor);
        } else {
            drop(acceptor);
            to.send(answers);
        }
        for (wto, ver) in woke {
            wto.send(MetaRep::Watched(ver));
        }
        Ok(())
    }

    /// Zero-copy acceptor path for remote wire requests sharing a single proposer `node`.
    fn accept_borrowed(&self, node: &str, items: &[(&str, u64, self::core::Kind)], to: To) -> Result<(), &'static str> {
        let (now, unix_us) = (self.now(), unix_us());
        let mut acceptor = self.acceptor.get().ok_or("not serving as an acceptor")?.lock();
        let Accepting { core, swept, held_cache, .. } = &mut *acceptor;
        if now >= *swept + SWEEP_EVERY {
            core.sweep(now);
            *swept = now;
            if held_cache.as_ref().is_some_and(|c| c.generation != core.held_gen()) {
                *held_cache = None;
            }
            // What it forgot is logged whether or not an answer waits for a write.
            self.writes.notify_one();
        }
        let (answers, frame) = core.answer_borrowed(node, items, now, unix_us);
        let mut woke = Vec::new();
        if !acceptor.watchers.is_empty() {
            for (&(key, _, kind), ans) in items.iter().zip(&answers) {
                if *ans == Answer::Accepted && kind != self::core::Kind::Prepare {
                    acceptor.wake_key_watchers(key, &mut woke);
                }
            }
        }
        if let Some(frame) = frame {
            acceptor.waiting.push((frame, to, answers));
            self.writes.notify_one();
            drop(acceptor);
        } else {
            drop(acceptor);
            to.send(answers);
        }
        for (wto, ver) in woke {
            wto.send(MetaRep::Watched(ver));
        }
        Ok(())
    }

    /// Synchronous local acceptor inspect without channel allocation or task spawn.
    fn inspect_local_inline(&self, key: &str) -> Option<MetaRep> {
        let now = self.now();
        let mut acceptor = self.acceptor.get()?.lock();
        let Accepting { core, swept, held_cache, .. } = &mut *acceptor;
        if now >= *swept + SWEEP_EVERY {
            core.sweep(now);
            *swept = now;
            if held_cache.as_ref().is_some_and(|c| c.generation != core.held_gen()) {
                *held_cache = None;
            }
            self.writes.notify_one();
        }
        Some(core.inspect_key(key, now))
    }

    /// Synchronous local acceptor metadata write, returning either an immediate reply or a sync waiter.
    fn put_value_local_inline(
        &self,
        key: &str,
        epoch: u64,
        node: &str,
        seq: u64,
        value: Option<Bytes>,
    ) -> Result<Result<MetaRep, oneshot::Receiver<MetaRep>>, &'static str> {
        let now = self.now();
        let mut acceptor = self.acceptor.get().ok_or("not serving as an acceptor")?.lock();
        let Accepting { core, swept, held_cache, .. } = &mut *acceptor;
        if now >= *swept + SWEEP_EVERY {
            core.sweep(now);
            *swept = now;
            if held_cache.as_ref().is_some_and(|c| c.generation != core.held_gen()) {
                *held_cache = None;
            }
            self.writes.notify_one();
        }
        let (rep, frame) = core.put_value(key, epoch, node, seq, value, now);
        let mut woke = Vec::new();
        if rep == MetaRep::Accepted {
            acceptor.wake_key_watchers(key, &mut woke);
        }
        let res = if let Some(frame) = frame {
            let (tx, rx) = oneshot::channel();
            acceptor.meta_waiting.push((frame, MetaTo::Local(tx), rep));
            self.writes.notify_one();
            Ok(Err(rx))
        } else {
            Ok(Ok(rep))
        };
        drop(acceptor);
        for (wto, ver) in woke {
            wto.send(MetaRep::Watched(ver));
        }
        res
    }

    /// Synchronous local acceptor transfer, returning either an immediate reply or a sync waiter.
    fn transfer_local_inline(
        &self,
        key: &str,
        epoch: u64,
        node: &str,
        target_node: &str,
        value: Option<(u64, Bytes)>,
        grace: Duration,
    ) -> Result<Result<MetaRep, oneshot::Receiver<MetaRep>>, &'static str> {
        let now = self.now();
        let mut acceptor = self.acceptor.get().ok_or("not serving as an acceptor")?.lock();
        let Accepting { core, swept, held_cache, .. } = &mut *acceptor;
        if now >= *swept + SWEEP_EVERY {
            core.sweep(now);
            *swept = now;
            if held_cache.as_ref().is_some_and(|c| c.generation != core.held_gen()) {
                *held_cache = None;
            }
            self.writes.notify_one();
        }
        let (rep, frame) = core.transfer_key(key, epoch, node, target_node, value, grace, now);
        let mut woke = Vec::new();
        if rep == MetaRep::Accepted {
            acceptor.wake_key_watchers(key, &mut woke);
        }
        let res = if let Some(frame) = frame {
            let (tx, rx) = oneshot::channel();
            acceptor.meta_waiting.push((frame, MetaTo::Local(tx), rep));
            self.writes.notify_one();
            Ok(Err(rx))
        } else {
            Ok(Ok(rep))
        };
        drop(acceptor);
        for (wto, ver) in woke {
            wto.send(MetaRep::Watched(ver));
        }
        res
    }

    /// Parks a watch waiter on this acceptor until `key` changes, its lease expires, or `hold` elapses.
    fn park_watcher(
        self: &Arc<Self>,
        key: &str,
        since_version: u64,
        hold: Duration,
        to: MetaTo,
    ) -> Result<(), &'static str> {
        let now = self.now();
        let mut acceptor = self.acceptor.get().ok_or("not serving as an acceptor")?.lock();
        if acceptor.core.warming(now) {
            drop(acceptor);
            to.send(MetaRep::Warming);
            return Ok(());
        }
        let cur_ver = acceptor.core.key_version(key);
        if cur_ver != since_version {
            drop(acceptor);
            to.send(MetaRep::Watched(cur_ver));
            return Ok(());
        }
        let mut wait = hold.min(self.cfg.lease);
        if let Some(until) = acceptor.core.key_live_until(key, now) {
            let to_expiry = until.saturating_sub(now).saturating_add(Duration::from_millis(5));
            wait = wait.min(to_expiry);
        }
        if wait.is_zero() || acceptor.watcher_count >= MAX_WATCHERS {
            drop(acceptor);
            to.send(MetaRep::Watched(cur_ver));
            return Ok(());
        }
        let watch_id = acceptor.next_watch_id;
        acceptor.next_watch_id = watch_id.wrapping_add(1).max(1);
        let key_arc: Arc<str> = Arc::from(key);
        let weak = Arc::downgrade(self);
        let key_timeout = key_arc.clone();
        let timer = tokio::spawn(async move {
            tokio::time::sleep(wait).await;
            let Some(this) = weak.upgrade() else { return };
            let Some(acc_lock) = this.acceptor.get() else { return };
            let (removed, ver) = {
                let mut acc = acc_lock.lock();
                let ver = acc.core.key_version(&key_timeout);
                let mut found = None;
                let mut empty = false;
                if let Some(list) = acc.watchers.get_mut(&key_timeout) {
                    if let Some(pos) = list.iter().position(|(id, _, _)| *id == watch_id) {
                        found = Some(list.swap_remove(pos).1);
                    }
                    empty = list.is_empty();
                }
                if found.is_some() {
                    acc.watcher_count = acc.watcher_count.saturating_sub(1);
                }
                if empty {
                    acc.watchers.remove(&key_timeout);
                }
                (found, ver)
            };
            if let Some(to) = removed {
                to.send(MetaRep::Watched(ver));
            }
        });
        acceptor.watchers.entry(key_arc).or_default().push((watch_id, to, timer.abort_handle()));
        acceptor.watcher_count += 1;
        drop(acceptor);
        Ok(())
    }

    /// Handles a borrowed `MetaReqBorrowed` at this node's acceptor, encoding inspect replies directly
    /// and holding `PutValue`/`Transfer` replies until synced.
    fn accept_meta_borrowed(self: &Arc<Self>, req: MetaReqBorrowed<'_>, reply: Reply) -> Result<(), &'static str> {
        if let MetaReqBorrowed::Watch { key, since_version, hold_ms } = req {
            return self.park_watcher(key, since_version, Duration::from_millis(hold_ms.into()), MetaTo::Peer(reply));
        }
        let now = self.now();
        let mut acceptor = self.acceptor.get().ok_or("not serving as an acceptor")?.lock();
        let Accepting { core, swept, held_cache, .. } = &mut *acceptor;
        if now >= *swept + SWEEP_EVERY {
            core.sweep(now);
            *swept = now;
            if held_cache.as_ref().is_some_and(|c| c.generation != core.held_gen()) {
                *held_cache = None;
            }
            self.writes.notify_one();
        }
        match req {
            MetaReqBorrowed::Inspect { key } => {
                let encoded = core.encode_inspect_key(key, now);
                drop(acceptor);
                let _ = reply.send(encoded);
                Ok(())
            }
            MetaReqBorrowed::PutValue { key, epoch, node, seq, value } => {
                let (rep, frame) = core.put_value(key, epoch, node, seq, value, now);
                let mut woke = Vec::new();
                if rep == MetaRep::Accepted {
                    acceptor.wake_key_watchers(key, &mut woke);
                }
                if let Some(frame) = frame {
                    acceptor.meta_waiting.push((frame, MetaTo::Peer(reply), rep));
                    self.writes.notify_one();
                    drop(acceptor);
                } else {
                    drop(acceptor);
                    let _ = reply.send(encode_meta_rep(&rep));
                }
                for (wto, ver) in woke {
                    wto.send(MetaRep::Watched(ver));
                }
                Ok(())
            }
            MetaReqBorrowed::Transfer { key, epoch, node, target_node, grace_ms, value } => {
                let (rep, frame) = core.transfer_key(
                    key,
                    epoch,
                    node,
                    target_node,
                    value,
                    Duration::from_millis(grace_ms.into()),
                    now,
                );
                let mut woke = Vec::new();
                if rep == MetaRep::Accepted {
                    acceptor.wake_key_watchers(key, &mut woke);
                }
                if let Some(frame) = frame {
                    acceptor.meta_waiting.push((frame, MetaTo::Peer(reply), rep));
                    self.writes.notify_one();
                    drop(acceptor);
                } else {
                    drop(acceptor);
                    let _ = reply.send(encode_meta_rep(&rep));
                }
                for (wto, ver) in woke {
                    wto.send(MetaRep::Watched(ver));
                }
                Ok(())
            }
            MetaReqBorrowed::Watch { .. } => unreachable!(),
        }
    }

    async fn ask_meta_remote(&self, acceptor: usize, body: Bytes) -> Option<MetaRep> {
        let target = &self.cfg.acceptors[acceptor];
        let cluster = self.cluster.get()?.upgrade()?;
        let call = cluster.request(target, META, self.protocol, META_SCHEMA, body);
        let reply = tokio::time::timeout(self.cfg.patience(), call).await.ok()?.ok()?;
        decode_meta_rep(reply)
    }

    fn holds_local(&self, key: &str) -> Option<u64> {
        self.proposer.lock().as_ref()?.holds(key, self.now())
    }

    fn holds_ballot_local(&self, key: &str, epoch: u64) -> Option<u64> {
        self.proposer.lock().as_ref()?.holds_ballot(key, epoch, self.now())
    }

    fn ballot_node(&self) -> Result<Arc<str>, OwnershipError> {
        self.proposer
            .lock()
            .as_ref()
            .map(Proposer::ballot_node)
            .ok_or_else(|| OwnershipError::Unavailable("not attached to a cluster".into()))
    }

    #[inline]
    fn key_hash(key: &str) -> u64 {
        let mut h = 0u64;
        for &b in key.as_bytes() {
            h = (h.rotate_left(5) ^ u64::from(b)).wrapping_mul(0x517c_c1b7_2722_0a95);
        }
        h ^= h >> 33;
        h = h.wrapping_mul(0xff51_afd7_ed55_8ccd);
        h ^ (h >> 33)
    }

    #[inline]
    fn meta_lock(&self, key: &str) -> &tokio::sync::Mutex<()> {
        &self.meta_locks[(Self::key_hash(key) as usize) & (self.meta_locks.len() - 1)]
    }

    fn next_meta_seq(&self, key: &str, epoch: u64, floor_seq: u64) -> u64 {
        let mut seqs = self.meta_seq.lock();
        if let Some(entry) = seqs.get_mut(key) {
            let seq = if entry.0 == epoch { entry.1.max(floor_seq) + 1 } else { floor_seq + 1 };
            *entry = (epoch, seq);
            return seq;
        }
        let seq = floor_seq + 1;
        seqs.insert(Arc::from(key), (epoch, seq));
        seq
    }

    async fn inspect_quorum(self: &Arc<Self>, key: &str) -> Result<(LeaseSnapshot, u64), OwnershipError> {
        if key.len() > u16::MAX as usize {
            return Err(OwnershipError::Unavailable("key longer than 64 KiB".into()));
        }
        let _ = self.ballot_node()?;
        let acceptors = self.cfg.acceptors.len();
        let majority = acceptors / 2 + 1;
        let mut answered = 0usize;
        let mut warming = 0usize;
        let mut max_promise = 0u64;
        let mut best_live: Option<(u64, Arc<str>)> = None;
        let mut best_value: Option<StoredValue> = None;
        // An epoch too far ahead of this clock, as an acceptor of an older build may hold, would hide every honest
        // holder and value of the key: it counts for nothing (spec/paxos-leases.md §2.3).
        let unix = unix_us();
        let record = |rep: Option<MetaRep>,
                      answered: &mut usize,
                      warming: &mut usize,
                      max_promise: &mut u64,
                      best_live: &mut Option<(u64, Arc<str>)>,
                      best_value: &mut Option<StoredValue>| {
            match rep {
                Some(MetaRep::Inspected { live_holder, promise_epoch, value }) => {
                    *answered += 1;
                    if !too_far(promise_epoch, unix) {
                        *max_promise = (*max_promise).max(promise_epoch);
                    }
                    if let Some((e, n)) = live_holder
                        && !too_far(e, unix)
                        && best_live.as_ref().is_none_or(|(be, _)| e > *be)
                    {
                        *best_live = Some((e, n));
                    }
                    if let Some(v) = value
                        && !too_far(v.epoch, unix)
                        && best_value.as_ref().is_none_or(|cur| (v.epoch, v.seq) > (cur.epoch, cur.seq))
                    {
                        *best_value = Some(v);
                    }
                }
                Some(MetaRep::Warming) => *warming += 1,
                _ => {}
            }
        };

        let local = self.local.get();
        let mut remotes = [0usize; MAX_ACCEPTORS];
        let mut remotes_len = 0usize;
        for acceptor in 0..acceptors {
            if local == Some(&self.cfg.acceptors[acceptor]) {
                record(
                    self.inspect_local_inline(key),
                    &mut answered,
                    &mut warming,
                    &mut max_promise,
                    &mut best_live,
                    &mut best_value,
                );
            } else {
                remotes[remotes_len] = acceptor;
                remotes_len += 1;
            }
        }
        if answered < majority && remotes_len > 0 {
            type MetaFuture<'a> = Pin<Box<dyn Future<Output = Option<MetaRep>> + Send + 'a>>;
            let body = encode_meta_inspect(key);
            let need = majority - answered;
            // Rotate remotes by key hash so healthy quorum reads spread across peers, preferring non-failing links.
            if remotes_len > 1 {
                let rot = (Self::key_hash(key) as usize) % remotes_len;
                remotes[..remotes_len].rotate_left(rot);
                if remotes_len > need {
                    let mut ordered = [0usize; MAX_ACCEPTORS];
                    let mut n = 0usize;
                    for &acc in &remotes[..remotes_len] {
                        if self.links[acc].lock().error.is_none() {
                            ordered[n] = acc;
                            n += 1;
                        }
                    }
                    if n > 0 && n < remotes_len {
                        for &acc in &remotes[..remotes_len] {
                            if self.links[acc].lock().error.is_some() {
                                ordered[n] = acc;
                                n += 1;
                            }
                        }
                        remotes[..remotes_len].copy_from_slice(&ordered[..remotes_len]);
                    }
                }
            }
            let mut futs: [Option<MetaFuture<'_>>; MAX_ACCEPTORS] = [const { None }; MAX_ACCEPTORS];
            let initial = if remotes_len > need { need } else { remotes_len };
            for i in 0..initial {
                futs[i] = Some(Box::pin(self.ask_meta_remote(remotes[i], body.clone())));
            }
            let mut launched = initial;
            let mut active = initial;
            let hedge_delay = Duration::from_millis(5).min(self.cfg.patience() / 4);
            let mut hedge = std::pin::pin!(tokio::time::sleep(hedge_delay));
            while (active > 0 || launched < remotes_len) && answered < majority {
                if launched < remotes_len && answered + active < majority {
                    for i in launched..remotes_len {
                        futs[i] = Some(Box::pin(self.ask_meta_remote(remotes[i], body.clone())));
                        active += 1;
                    }
                    launched = remotes_len;
                }
                let hedged = launched < remotes_len;
                let event = std::future::poll_fn(|cx| {
                    for slot in &mut futs[..launched] {
                        if let Some(fut) = slot.as_mut()
                            && let Poll::Ready(res) = fut.as_mut().poll(cx)
                        {
                            *slot = None;
                            return Poll::Ready(Some(res));
                        }
                    }
                    if hedged && hedge.as_mut().poll(cx).is_ready() {
                        return Poll::Ready(None);
                    }
                    Poll::Pending
                })
                .await;
                match event {
                    Some(rep) => {
                        active -= 1;
                        record(rep, &mut answered, &mut warming, &mut max_promise, &mut best_live, &mut best_value);
                    }
                    None => {
                        for i in launched..remotes_len {
                            futs[i] = Some(Box::pin(self.ask_meta_remote(remotes[i], body.clone())));
                            active += 1;
                        }
                        launched = remotes_len;
                    }
                }
            }
        }
        if answered < majority {
            let why = if warming > 0 {
                "no majority of acceptors answered: acceptors are waiting out a restart"
            } else {
                "no majority of acceptors answered"
            };
            return Err(OwnershipError::Unavailable(why.into()));
        }
        let (holder, epoch) = match best_live {
            Some((e, node)) if e >= max_promise => (Some(node_of(&node).to_owned()), e),
            _ => (None, best_value.as_ref().map_or(0, |v| v.epoch)),
        };
        let (value, value_epoch, value_seq) = match best_value {
            Some(v) => (v.data, v.epoch, v.seq),
            None => (None, 0, 0),
        };
        Ok((LeaseSnapshot { holder, epoch, value, value_epoch, value_seq }, max_promise))
    }

    async fn put_value_quorum(
        self: &Arc<Self>,
        key: &str,
        lease_epoch: u64,
        epoch: u64,
        node: &str,
        seq: u64,
        value: Option<Bytes>,
    ) -> Result<(), OwnershipError> {
        type MetaFuture<'a> = Pin<Box<dyn Future<Output = Option<MetaRep>> + Send + 'a>>;
        let acceptors = self.cfg.acceptors.len();
        let majority = acceptors / 2 + 1;
        let local = self.local.get();
        let mut futs: [Option<MetaFuture<'_>>; MAX_ACCEPTORS] = [const { None }; MAX_ACCEPTORS];
        let mut futs_len = 0usize;
        let (mut accepted, mut refused, mut warming, mut full, mut done) = (0usize, 0usize, 0usize, 0usize, 0usize);

        let body = if acceptors > 1 || local != Some(&self.cfg.acceptors[0]) {
            Some(encode_meta_put_value(key, epoch, node, seq, value.as_ref()))
        } else {
            None
        };
        let mut local_waiter: Option<MetaFuture<'_>> = None;
        for acceptor in 0..acceptors {
            if local == Some(&self.cfg.acceptors[acceptor]) {
                match self.put_value_local_inline(key, epoch, node, seq, value.clone()) {
                    Ok(Ok(rep)) => {
                        done += 1;
                        match rep {
                            MetaRep::Accepted => accepted += 1,
                            MetaRep::Refused(_) => refused += 1,
                            MetaRep::Warming => warming += 1,
                            MetaRep::Full => full += 1,
                            _ => {}
                        }
                    }
                    Ok(Err(rx)) => {
                        let patience = self.cfg.patience();
                        local_waiter =
                            Some(Box::pin(async move { tokio::time::timeout(patience, rx).await.ok()?.ok() }));
                    }
                    Err(_) => {
                        done += 1;
                    }
                }
            } else {
                let body = body.as_ref().expect("encoded for remote acceptors").clone();
                futs[futs_len] = Some(Box::pin(self.ask_meta_remote(acceptor, body)));
                futs_len += 1;
            }
        }
        // Poll remote quorum writes before the local sync waiter so remote RPCs start immediately.
        if let Some(waiter) = local_waiter {
            futs[futs_len] = Some(waiter);
            futs_len += 1;
        }
        if accepted >= majority {
            return if self.holds_local(key) == Some(lease_epoch) { Ok(()) } else { Err(OwnershipError::Lost) };
        }
        let mut remaining = futs_len;
        while remaining > 0 && accepted + (acceptors - done) >= majority {
            let rep = std::future::poll_fn(|cx| {
                for slot in &mut futs[..futs_len] {
                    if let Some(fut) = slot.as_mut()
                        && let Poll::Ready(res) = fut.as_mut().poll(cx)
                    {
                        *slot = None;
                        return Poll::Ready(res);
                    }
                }
                Poll::Pending
            })
            .await;
            remaining -= 1;
            done += 1;
            match rep {
                Some(MetaRep::Accepted) => {
                    accepted += 1;
                    if accepted >= majority {
                        if self.holds_local(key) == Some(lease_epoch) {
                            return Ok(());
                        }
                        return Err(OwnershipError::Lost);
                    }
                }
                Some(MetaRep::Refused(_)) => refused += 1,
                Some(MetaRep::Warming) => warming += 1,
                Some(MetaRep::Full) => full += 1,
                _ => {}
            }
        }
        if refused > 0 {
            return Err(OwnershipError::Lost);
        }
        let why = if full > 0 {
            "no majority: acceptors' lease log is behind"
        } else if warming > 0 {
            "no majority: acceptors are waiting out a restart"
        } else {
            "no majority of acceptors answered"
        };
        Err(OwnershipError::Unavailable(why.into()))
    }

    async fn set_value_quorum(
        self: &Arc<Self>,
        key: &str,
        epoch: u64,
        value: Option<Bytes>,
    ) -> Result<u64, OwnershipError> {
        if key.len() > u16::MAX as usize {
            return Err(OwnershipError::Unavailable("key longer than 64 KiB".into()));
        }
        if value.as_ref().is_some_and(|v| v.len() > MAX_LEASE_VALUE_BYTES) {
            return Err(OwnershipError::Unavailable(format!("lease value exceeds {MAX_LEASE_VALUE_BYTES} bytes")));
        }
        let node = self.ballot_node()?;
        if self.holds_local(key) != Some(epoch) {
            return Err(OwnershipError::Lost);
        }
        let _guard = self.meta_lock(key).lock().await;
        let ballot_epoch = self.holds_ballot_local(key, epoch).ok_or(OwnershipError::Lost)?;
        let seq = self.next_meta_seq(key, ballot_epoch, 0);
        self.put_value_quorum(key, epoch, ballot_epoch, &node, seq, value).await?;
        Ok(seq)
    }

    async fn cas_value_quorum(
        self: &Arc<Self>,
        key: &str,
        epoch: u64,
        expected: Option<Bytes>,
        value: Option<Bytes>,
    ) -> Result<LeaseCasOutcome, OwnershipError> {
        if key.len() > u16::MAX as usize {
            return Err(OwnershipError::Unavailable("key longer than 64 KiB".into()));
        }
        if value.as_ref().is_some_and(|v| v.len() > MAX_LEASE_VALUE_BYTES) {
            return Err(OwnershipError::Unavailable(format!("lease value exceeds {MAX_LEASE_VALUE_BYTES} bytes")));
        }
        let node = self.ballot_node()?;
        if self.holds_local(key) != Some(epoch) {
            return Err(OwnershipError::Lost);
        }
        let _guard = self.meta_lock(key).lock().await;
        if self.holds_local(key) != Some(epoch) {
            return Err(OwnershipError::Lost);
        }
        let (snap, _max_promise) = self.inspect_quorum(key).await?;
        let ballot_epoch = self.holds_ballot_local(key, epoch).ok_or(OwnershipError::Lost)?;
        if snap.epoch > ballot_epoch {
            return Err(OwnershipError::Lost);
        }
        if snap.value != expected {
            return Ok(LeaseCasOutcome::Mismatch(snap));
        }
        let floor_seq = if snap.value_epoch == ballot_epoch { snap.value_seq } else { 0 };
        let seq = self.next_meta_seq(key, ballot_epoch, floor_seq);
        self.put_value_quorum(key, epoch, ballot_epoch, &node, seq, value).await?;
        Ok(LeaseCasOutcome::Updated { epoch, seq })
    }

    async fn transfer_to_quorum(
        self: &Arc<Self>,
        key: &str,
        epoch: u64,
        target_node: &str,
        value: Option<Bytes>,
        grace: Duration,
    ) -> Result<(), OwnershipError> {
        if key.len() > u16::MAX as usize {
            return Err(OwnershipError::Unavailable("key longer than 64 KiB".into()));
        }
        if target_node.is_empty() || target_node.len() > u16::MAX as usize {
            return Err(OwnershipError::Unavailable("invalid transfer target node".into()));
        }
        if value.as_ref().is_some_and(|v| v.len() > MAX_LEASE_VALUE_BYTES) {
            return Err(OwnershipError::Unavailable(format!("lease value exceeds {MAX_LEASE_VALUE_BYTES} bytes")));
        }
        let node = self.ballot_node()?;
        let _guard = self.meta_lock(key).lock().await;
        let ballot_epoch = self.holds_ballot_local(key, epoch).ok_or(OwnershipError::Lost)?;
        let value_update = value.map(|bytes| (self.next_meta_seq(key, ballot_epoch, 0), bytes));
        let clamped_grace = grace.min(self.cfg.lease).min(MAX_LEASE);

        // Stop believing/renewing locally before releasing at acceptors.
        self.gone.lock().remove(key);
        let _ = self.step(|p, _, _, out| p.forget_local(key, epoch, out));

        type MetaFuture<'a> = Pin<Box<dyn Future<Output = Option<MetaRep>> + Send + 'a>>;
        let acceptors = self.cfg.acceptors.len();
        let majority = acceptors / 2 + 1;
        let local = self.local.get();
        let mut futs: [Option<MetaFuture<'_>>; MAX_ACCEPTORS] = [const { None }; MAX_ACCEPTORS];
        let mut futs_len = 0usize;
        let (mut accepted, mut refused, mut warming, mut full, mut done) = (0usize, 0usize, 0usize, 0usize, 0usize);

        let body = if acceptors > 1 || local != Some(&self.cfg.acceptors[0]) {
            Some(encode_meta_transfer(
                key,
                ballot_epoch,
                &node,
                target_node,
                clamped_grace,
                value_update.as_ref().map(|(s, b)| (*s, b)),
            ))
        } else {
            None
        };
        let mut local_waiter: Option<MetaFuture<'_>> = None;
        for acceptor in 0..acceptors {
            if local == Some(&self.cfg.acceptors[acceptor]) {
                match self.transfer_local_inline(
                    key,
                    ballot_epoch,
                    &node,
                    target_node,
                    value_update.clone(),
                    clamped_grace,
                ) {
                    Ok(Ok(rep)) => {
                        done += 1;
                        match rep {
                            MetaRep::Accepted => accepted += 1,
                            MetaRep::Refused(_) => refused += 1,
                            MetaRep::Warming => warming += 1,
                            MetaRep::Full => full += 1,
                            _ => {}
                        }
                    }
                    Ok(Err(rx)) => {
                        let patience = self.cfg.patience();
                        local_waiter =
                            Some(Box::pin(async move { tokio::time::timeout(patience, rx).await.ok()?.ok() }));
                    }
                    Err(_) => {
                        done += 1;
                    }
                }
            } else {
                let body = body.as_ref().expect("encoded for remote acceptors").clone();
                futs[futs_len] = Some(Box::pin(self.ask_meta_remote(acceptor, body)));
                futs_len += 1;
            }
        }
        if let Some(waiter) = local_waiter {
            futs[futs_len] = Some(waiter);
            futs_len += 1;
        }
        if accepted >= majority {
            return Ok(());
        }
        let mut remaining = futs_len;
        while remaining > 0 && accepted + (acceptors - done) >= majority {
            let rep = std::future::poll_fn(|cx| {
                for slot in &mut futs[..futs_len] {
                    if let Some(fut) = slot.as_mut()
                        && let Poll::Ready(res) = fut.as_mut().poll(cx)
                    {
                        *slot = None;
                        return Poll::Ready(res);
                    }
                }
                Poll::Pending
            })
            .await;
            remaining -= 1;
            done += 1;
            match rep {
                Some(MetaRep::Accepted) => {
                    accepted += 1;
                    if accepted >= majority {
                        return Ok(());
                    }
                }
                Some(MetaRep::Refused(_)) => refused += 1,
                Some(MetaRep::Warming) => warming += 1,
                Some(MetaRep::Full) => full += 1,
                _ => {}
            }
        }
        if refused > 0 {
            return Err(OwnershipError::Lost);
        }
        let why = if full > 0 {
            "no majority: acceptors are full"
        } else if warming > 0 {
            "no majority: acceptors are waiting out a restart"
        } else {
            "no majority of acceptors answered"
        };
        Err(OwnershipError::Unavailable(why.into()))
    }

    async fn watch_at_acceptor(
        self: &Arc<Self>,
        acceptor: usize,
        key: &str,
        since_version: u64,
        hold: Duration,
    ) -> Option<(usize, u64)> {
        let target = &self.cfg.acceptors[acceptor];
        if self.local.get() == Some(target) {
            let (tx, rx) = oneshot::channel();
            if self.park_watcher(key, since_version, hold, MetaTo::Local(tx)).is_err() {
                return None;
            }
            let timeout_dur = hold.saturating_add(self.cfg.patience());
            let rep = tokio::time::timeout(timeout_dur, rx).await.ok()?.ok()?;
            return match rep {
                MetaRep::Watched(ver) => Some((acceptor, ver)),
                _ => None,
            };
        }
        let cluster = self.cluster.get()?.upgrade()?;
        let body = encode_meta_watch(key, since_version, hold);
        let call = cluster.request(target, META, self.protocol, META_SCHEMA, body);
        let timeout_dur = hold.saturating_add(self.cfg.patience());
        let reply = tokio::time::timeout(timeout_dur, call).await.ok()?.ok()?;
        match decode_meta_rep(reply)? {
            MetaRep::Watched(ver) => Some((acceptor, ver)),
            _ => None,
        }
    }

    fn local_acceptor_index(&self) -> Option<usize> {
        let local = self.local.get()?;
        self.cfg.acceptors.iter().position(|a| a == local)
    }

    /// Records `ver` as acceptor `idx`'s version of `key` if the entry still holds `sent`, the version this watch sent.
    /// Not `max`: an acceptor that restarted or swept the key answers lower, and every watch would return at once.
    /// Not a plain store: a later watch may have recorded a newer answer already.
    fn note_watch_version(&self, key: &str, idx: usize, sent: u64, ver: u64) {
        if let Some(vs) = self.watch_versions.lock().get_mut(key)
            && vs[idx] == sent
        {
            vs[idx] = ver;
        }
    }

    async fn wait_change_quorum(
        self: &Arc<Self>,
        key: &str,
        last: Option<&LeaseSnapshot>,
        max_wait: Duration,
    ) -> Result<LeaseSnapshot, OwnershipError> {
        let local_idx = self.local_acceptor_index();
        if last.is_none() {
            let (snap, _) = self.inspect_quorum(key).await?;
            if let (Some(idx), Some(acc)) = (local_idx, self.acceptor.get()) {
                // Read under the map's lock: a plain store of a version read before it could undo a newer answer.
                let mut map = self.watch_versions.lock();
                map.entry(Arc::from(key)).or_default()[idx] = acc.lock().core.key_version(key);
            }
            return Ok(snap);
        }
        let acceptors = self.cfg.acceptors.len();
        let prev_versions: [u64; MAX_ACCEPTORS] = {
            let mut map = self.watch_versions.lock();
            if let Some(&vs) = map.get(key) {
                vs
            } else {
                let arr = [0u64; MAX_ACCEPTORS];
                map.insert(Arc::from(key), arr);
                arr
            }
        };
        // Fast path: if this node is an acceptor and its local version already advanced,
        // avoid spawning/sending remote META_WATCH RPCs and inspect quorum directly.
        if let (Some(idx), Some(acc)) = (local_idx, self.acceptor.get()) {
            let cur_ver = acc.lock().core.key_version(key);
            if cur_ver != prev_versions[idx] {
                self.note_watch_version(key, idx, prev_versions[idx], cur_ver);
                let (snap, _) = self.inspect_quorum(key).await?;
                return Ok(snap);
            }
        }
        let hold = max_wait.min(self.cfg.lease).min(Duration::from_secs(5));
        if !hold.is_zero() {
            type WatchFuture<'a> = Pin<Box<dyn Future<Output = Option<(usize, u64)>> + Send + 'a>>;
            let mut futs: [Option<WatchFuture<'_>>; MAX_ACCEPTORS] = [const { None }; MAX_ACCEPTORS];
            for (idx, slot) in futs.iter_mut().enumerate().take(acceptors) {
                *slot = Some(Box::pin(self.watch_at_acceptor(idx, key, prev_versions[idx], hold)));
            }
            let mut remaining = acceptors;
            let deadline = tokio::time::Instant::now() + hold.saturating_add(Duration::from_millis(50));
            let mut timer = std::pin::pin!(tokio::time::sleep_until(deadline));
            while remaining > 0 {
                let ready = std::future::poll_fn(|cx| {
                    for slot in &mut futs[..acceptors] {
                        if let Some(fut) = slot.as_mut()
                            && let Poll::Ready(res) = fut.as_mut().poll(cx)
                        {
                            *slot = None;
                            return Poll::Ready(Some(res));
                        }
                    }
                    if timer.as_mut().poll(cx).is_ready() {
                        return Poll::Ready(None);
                    }
                    Poll::Pending
                })
                .await;
                let Some(res) = ready else { break };
                remaining -= 1;
                if let Some((idx, ver)) = res
                    && ver != prev_versions[idx]
                {
                    self.note_watch_version(key, idx, prev_versions[idx], ver);
                    break;
                }
            }
        }
        let (snap, _) = self.inspect_quorum(key).await?;
        Ok(snap)
    }

    /// Sends the answers the write out lets go of: those it synced once it lands (`Some(true)`), and all of them while
    /// the store fails, after a failed write (`Some(false)`) or one hung past a round's patience (`None`), until one
    /// lands. Returns whether the store fails.
    fn written(&self, landed: Option<bool>) -> bool {
        let Some(acceptor) = self.acceptor.get() else { return false };
        let mut acceptor = acceptor.lock();
        let Accepting { core, waiting, meta_waiting, .. } = &mut *acceptor;
        match landed {
            Some(ok) => core.written(ok),
            None => core.stalled(),
        }
        let failing = core.store_failing();
        let synced = if failing { u64::MAX } else { core.synced() };
        let answers: Vec<_> = waiting.extract_if(.., |(frame, ..)| *frame <= synced).collect();
        let meta_answers: Vec<_> = meta_waiting.extract_if(.., |(frame, ..)| *frame <= synced).collect();
        drop(acceptor);
        answers.into_iter().for_each(|(_, to, answers)| to.send(answers));
        meta_answers.into_iter().for_each(|(_, to, rep)| to.send(rep));
        failing
    }
}

/// Writes the acceptor's log, one write at a time, each holding what was logged while the last was out. An answer
/// later than `patience` counts as none, so a write out longer counts as failing until it lands; this task, and the
/// store with it, stays held by a write that never does.
async fn write_log(shared: Weak<Shared>, writes: Arc<Notify>, files: Arc<dyn Files>, patience: Duration) {
    loop {
        let Some(this) = shared.upgrade() else { return };
        let ops = this.acceptor.get().and_then(|a| a.lock().core.take_write());
        drop(this);
        let Some(ops) = ops else {
            writes.notified().await;
            continue;
        };
        // Its own task: a store that panics fails this write, which is taken again, and not the writer.
        let files = files.clone();
        let mut write = tokio::spawn(async move { files.apply(ops).await });
        let landed = match tokio::time::timeout(patience, &mut write).await {
            Ok(landed) => landed,
            Err(_) => {
                let Some(this) = shared.upgrade() else { return };
                this.written(None);
                drop(this);
                write.await
            }
        };
        let ok = matches!(landed, Ok(Ok(())));
        let Some(this) = shared.upgrade() else { return };
        let failing = this.written(Some(ok));
        drop(this);
        if failing {
            tokio::time::sleep(RETRY_WRITE).await;
        }
    }
}

impl OwnershipAuthority for PaxosLeases {
    fn acquire(&self, key: &str) -> BoxFuture<'_, Result<u64, OwnershipError>> {
        let key: Arc<str> = key.into();
        Box::pin(async move {
            if key.len() > u16::MAX as usize {
                return Err(OwnershipError::Unavailable("key longer than 64 KiB".into()));
            }
            let (tx, rx) = oneshot::channel();
            self.0.acquiring.lock().entry(key.clone()).or_default().push_back(tx);
            if let Err(error) = self.0.step(|p, now, unix_us, out| p.acquire(key.clone(), now, unix_us, out)) {
                self.0.acquiring.lock().remove(&key);
                return Err(error);
            }
            let mut pending = Pending { shared: &self.0, key, rx };
            (&mut pending.rx).await.unwrap_or_else(|_| Err(OwnershipError::Unavailable("stopped".into())))
        })
    }

    fn renew(&self) -> BoxFuture<'_, Result<Vec<(String, OwnershipError)>, OwnershipError>> {
        Box::pin(async move {
            let (tx, rx) = oneshot::channel();
            let mut started = false;
            self.0.step(|p, now, _, out| {
                let mut renewal = self.0.renewal.lock();
                if renewal.is_none() {
                    *renewal = Some(Renewal { failed: Vec::new(), done: tx });
                    drop(renewal);
                    p.renew(now, out);
                    started = true;
                } else {
                    // Only a renewal ends rounds that ran out of time; without this one it could stay out.
                    p.tick(now, out);
                }
            })?;
            if !started {
                return Err(OwnershipError::Unavailable("a renewal is still out".into()));
            }
            let mut failed = rx.await.map_err(|_| OwnershipError::Unavailable("stopped".into()))?;
            failed.extend(self.0.gone.lock().iter().map(|key| (key.to_string(), OwnershipError::Lost)));
            Ok(failed)
        })
    }

    fn release(&self, key: &str, epoch: u64) -> BoxFuture<'_, Result<(), OwnershipError>> {
        let key = key.to_owned();
        Box::pin(async move {
            self.0.gone.lock().remove(key.as_str());
            let sends = self.0.step(|p, now, _, out| p.release_at(&key, epoch, now, out))?;
            join(sends).await;
            Ok(())
        })
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            if let Ok(sends) = self.0.step(|p, _, _, out| p.release_all(out)) {
                join(sends).await;
            }
        })
    }

    fn attach<'a>(&'a self, cluster: &'a Cluster) -> BoxFuture<'a, Result<(), ClusterError>> {
        Box::pin(async move {
            let identity = cluster.identity();
            let node = identity.node_id.clone();
            let ballot_node: Arc<str> = format!("{node}/{:x}", identity.incarnation).into();
            let cfg = &self.0.cfg;
            // Before anything is set: an attach that fails here leaves these leases as they were.
            let log = match (cfg.acceptors.contains(&node), cfg.store.clone()) {
                (false, _) => None,
                (true, None) => {
                    return Err(ClusterError::Config("a node on the acceptor list needs PaxosConfig::store"));
                }
                (true, Some(files)) => {
                    let loaded = LoadedLog::load(&*files, self.0.protocol).await.map_err(|e| {
                        ClusterError::Ownership(OwnershipError::Unavailable(format!("the acceptor's lease log: {e}")))
                    })?;
                    Some((loaded, files))
                }
            };
            if self.0.cluster.set(cluster.downgrade()).is_err() {
                return Err(ClusterError::Config("these Paxos leases already serve a cluster"));
            }
            let _ = self.0.clock.set(cluster.clock().clone());
            let _ = self.0.local.set(node.clone());
            self.0.start_proposer(ballot_node);
            let Some(log) = log else { return Ok(()) };
            self.0.start_acceptor(lease_wait(cfg.lease, cfg.drift), cfg.max_leases, Some(log));
            let shared = self.0.clone();
            cluster.endpoint(SERVICE, self.0.protocol, SCHEMA).lane(Lane::Control).serve(move |_, body, reply| {
                let reply = reply.ok_or(Rejection::InvalidMessage)?;
                let (node, items) = decode_items_borrowed(&body).ok_or(Rejection::InvalidMessage)?;
                shared.accept_borrowed(node, &items, To::Peer(reply)).map_err(|_| Rejection::Stopped)
            })?;
            let shared = self.0.clone();
            cluster.endpoint(HELD, self.0.protocol, HELD_SCHEMA).lane(Lane::Control).serve(move |_, body, reply| {
                let reply = reply.ok_or(Rejection::InvalidMessage)?;
                let (node, after, kinds) = decode_held_ask(body).ok_or(Rejection::InvalidMessage)?;
                let holder = node.as_deref().map_or(Holder::Lapsed, Holder::Node);
                let (keys, more) = shared.held(holder, &kinds, &after).ok_or(Rejection::Stopped)?;
                let _ = reply.send(encode_held(&keys, more));
                Ok(())
            })?;
            let shared = self.0.clone();
            cluster.endpoint(META, self.0.protocol, META_SCHEMA).lane(Lane::Control).serve(move |_, body, reply| {
                let reply = reply.ok_or(Rejection::InvalidMessage)?;
                let req = decode_meta_req_borrowed(&body).ok_or(Rejection::InvalidMessage)?;
                shared.accept_meta_borrowed(req, reply).map_err(|_| Rejection::Stopped)
            })?;
            Ok(())
        })
    }

    /// The union of what a majority of acceptors answer: a lease a majority accepted is at one of them.
    fn held_by(
        &self,
        holder: Holder<'_>,
        kinds: &[String],
    ) -> Option<BoxFuture<'_, Result<Vec<String>, OwnershipError>>> {
        let node: Option<Arc<str>> = match holder {
            Holder::Node(node) => Some(node.into()),
            Holder::Lapsed => None,
        };
        let kinds: Arc<[String]> = kinds.into();
        Some(Box::pin(async move {
            let mut asks = JoinSet::new();
            for acceptor in 0..self.0.cfg.acceptors.len() {
                let (shared, node, kinds) = (self.0.clone(), node.clone(), kinds.clone());
                asks.spawn(async move {
                    let holder = node.as_deref().map_or(Holder::Lapsed, Holder::Node);
                    shared.held_at(acceptor, holder, &kinds).await
                });
            }
            let (mut answered, mut merged) = (0, Vec::<String>::new());
            while let Some(answer) = asks.join_next().await {
                if let Ok(Some(held)) = answer {
                    answered += 1;
                    if merged.is_empty() {
                        merged = held;
                    } else if !held.is_empty() {
                        merged = merge_sorted_unique(merged, held);
                    }
                }
            }
            if answered * 2 <= self.0.cfg.acceptors.len() {
                return Err(OwnershipError::Unavailable("no majority of acceptors answered".into()));
            }
            Ok(merged)
        }))
    }

    fn hold(&self) -> Option<Duration> {
        Some(self.0.cfg.hold())
    }

    /// More than half the acceptors are this node, or reachable in its view and not failing: their last request was
    /// answered. A failure counts until a request is: one older than a round's patience is asked about again, so that a
    /// link recovers on a node with no round out, as one with no key to renew.
    fn can_grant(&self) -> bool {
        let s = &self.0;
        let Some(cluster) = s.cluster.get().and_then(WeakCluster::upgrade) else { return false };
        let (view, local, now) = (cluster.view(), s.local.get(), s.now());
        let mut up = 0;
        for (acceptor, (target, link)) in s.cfg.acceptors.iter().zip(&s.links).enumerate() {
            if local == Some(target) {
                up += 1;
                continue;
            }
            let mut link = link.lock();
            let failed = link.error.is_some();
            if failed && link.checked.is_none_or(|t| now >= t + s.cfg.patience()) {
                // Once a patience: the ask ends within one.
                link.checked = Some(now);
                let shared = s.clone();
                // On the cluster's runtime: a start asks from wherever its caller runs. No items: answered by any
                // acceptor of the same list, and it changes nothing.
                cluster.0.engine.tokio.spawn(async move { shared.ask(acceptor, Vec::new()).await });
            }
            if !failed && view.get(target).is_some_and(|m| m.reachable) {
                up += 1;
            }
        }
        up * 2 > s.cfg.acceptors.len()
    }

    fn warming(&self) -> bool {
        PaxosLeases::warming(self)
    }

    fn inspect(&self, key: &str) -> BoxFuture<'_, Result<LeaseSnapshot, OwnershipError>> {
        let key = key.to_owned();
        Box::pin(async move { PaxosLeases::get(self, &key).await })
    }

    fn set_value(&self, key: &str, epoch: u64, value: Option<Bytes>) -> BoxFuture<'_, Result<u64, OwnershipError>> {
        let key = key.to_owned();
        Box::pin(async move { PaxosLeases::set_value(self, &key, epoch, value).await })
    }

    fn compare_and_set_value(
        &self,
        key: &str,
        epoch: u64,
        expected: Option<Bytes>,
        value: Option<Bytes>,
    ) -> BoxFuture<'_, Result<LeaseCasOutcome, OwnershipError>> {
        let key = key.to_owned();
        Box::pin(async move { PaxosLeases::compare_and_set_value(self, &key, epoch, expected, value).await })
    }

    fn transfer_to(
        &self,
        key: &str,
        epoch: u64,
        target_node: &str,
        value: Option<Bytes>,
        grace: Duration,
    ) -> BoxFuture<'_, Result<(), OwnershipError>> {
        let (key, target) = (key.to_owned(), target_node.to_owned());
        Box::pin(async move { self.0.transfer_to_quorum(&key, epoch, &target, value, grace).await })
    }

    fn wait_change(
        &self,
        key: &str,
        last: Option<&LeaseSnapshot>,
        max_wait: Duration,
    ) -> BoxFuture<'_, Result<LeaseSnapshot, OwnershipError>> {
        let (key, last) = (key.to_owned(), last.cloned());
        Box::pin(async move { self.0.wait_change_quorum(&key, last.as_ref(), max_wait).await })
    }

    fn describe(&self) -> ProviderInfo {
        let (s, now) = (&self.0, self.0.now());
        let held = s.proposer.lock().as_ref().map_or(0, |p| p.held(now));
        let mut info = ProviderInfo::new("paxos")
            .setting("acceptors", s.cfg.acceptors.join(", "))
            .setting("lease", format!("{:?}", s.cfg.lease))
            .setting("drift", format!("{} %", s.cfg.drift * 100.0))
            .stat("held", held)
            .stat("acquired", s.acquired.load(Relaxed))
            .stat("held by other", s.held_by_other.load(Relaxed))
            .stat("lost", s.lost.load(Relaxed));
        if let Some(acceptor) = s.acceptor.get() {
            let a = &acceptor.lock().core;
            info = info
                .stat("leases", a.leases(now))
                .stat("stored", a.stored())
                .stat("floor", a.floor())
                .stat("warming", a.warming(now))
                .stat("refused", a.refused)
                .stat("clock behind", a.clock_behind)
                .stat("store failing", a.store_failing())
                .stat("store behind", a.store_behind);
        }
        info.links = s
            .cfg
            .acceptors
            .iter()
            .zip(&s.links)
            .map(|(target, link)| {
                let link = link.lock();
                ProviderLink {
                    target: target.clone(),
                    identity: None,
                    state: match (link.since, &link.error) {
                        (None, _) => "idle",
                        (_, None) => "answering",
                        (_, Some(_)) => "failing",
                    }
                    .into(),
                    since: link.since.map_or(Duration::ZERO, |t| now.saturating_sub(t)),
                    error: link.error.clone(),
                }
            })
            .collect();
        info
    }
}

/// An acquire's answer until it is read. A grant nobody reads is given up: nothing here would renew or release it,
/// and the next acquire would be answered from it while the acceptors let it lapse.
struct Pending<'a> {
    shared: &'a Arc<Shared>,
    key: Arc<str>,
    rx: oneshot::Receiver<Result<u64, OwnershipError>>,
}

impl Drop for Pending<'_> {
    fn drop(&mut self) {
        // Closed first: a grant sent after this fails to arrive, and `dispatch` gives it up.
        self.rx.close();
        if let Ok(Ok(epoch)) = self.rx.try_recv() {
            let _ = self.shared.step(|p, now, _, out| p.release_at(&self.key, epoch, now, out));
        }
    }
}

async fn join(sends: Vec<JoinHandle<()>>) {
    for send in sends {
        let _ = send.await;
    }
}

/// Linear-time sorted union of two already-sorted key vectors.
fn merge_sorted_unique(a: Vec<String>, b: Vec<String>) -> Vec<String> {
    if a == b {
        return a;
    }
    let mut out = Vec::with_capacity(a.len().max(b.len()));
    let (mut ia, mut ib) = (a.into_iter().peekable(), b.into_iter().peekable());
    loop {
        match (ia.peek(), ib.peek()) {
            (Some(ka), Some(kb)) => match ka.cmp(kb) {
                std::cmp::Ordering::Less => out.push(ia.next().expect("peeked")),
                std::cmp::Ordering::Greater => out.push(ib.next().expect("peeked")),
                std::cmp::Ordering::Equal => {
                    out.push(ia.next().expect("peeked"));
                    let _ = ib.next();
                }
            },
            (Some(_), None) => {
                out.extend(ia);
                break;
            }
            (None, Some(_)) => {
                out.extend(ib);
                break;
            }
            (None, None) => break,
        }
    }
    out
}

/// What a store in memory's future gives: it is ready at once.
#[cfg(test)]
fn ready<T>(future: impl Future<Output = T>) -> T {
    match std::pin::pin!(future).poll(&mut std::task::Context::from_waker(std::task::Waker::noop())) {
        std::task::Poll::Ready(out) => out,
        std::task::Poll::Pending => panic!("a store in memory waited"),
    }
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::task::{Context, Waker};

    use axon::files::{FileFuture, FileOp};

    use super::core::{Ballot, Kind};
    use super::*;

    /// One node that is its own and only acceptor, without a cluster.
    fn alone() -> PaxosLeases {
        alone_on(PaxosConfig::new(["a"]))
    }

    /// As `alone`, with `cfg`'s lease and, if it has one, a log in its store.
    fn alone_on(cfg: PaxosConfig) -> PaxosLeases {
        let leases = PaxosLeases::new(cfg).unwrap();
        let s = &leases.0;
        s.clock.set(axon::Clock::system()).unwrap();
        s.local.set("a".into()).unwrap();
        let log = s.cfg.store.clone().map(|files| (ready(LoadedLog::load(&*files, s.protocol)).unwrap(), files));
        s.start_acceptor(Duration::ZERO, 16, log);
        s.start_proposer("a/1".into());
        leases
    }

    /// The id is in every vote and log header: one that changed would refuse the votes of nodes not yet upgraded.
    #[test]
    fn the_protocol_id_of_a_configuration_stays_the_same() {
        assert_eq!(PaxosConfig::new(["p-1", "p-0", "p-2"]).protocol(), 0x15d1_2422_680c_6799);
    }

    /// A store whose writes never land.
    struct Hung;

    impl Files for Hung {
        fn list(&self) -> FileFuture<Vec<(String, u64)>> {
            Box::pin(std::future::ready(Ok(Vec::new())))
        }

        fn read(&self, _: &str) -> FileFuture<Vec<u8>> {
            Box::pin(std::future::ready(Err(io::ErrorKind::NotFound.into())))
        }

        fn apply(&self, _: Vec<FileOp>) -> FileFuture<()> {
            Box::pin(std::future::pending())
        }
    }

    /// A write that hangs fails answers open as one that fails does: none waits for it past a round's patience, so
    /// they hold no more of the node's inbound replies than a patience's worth, and grants go on.
    #[tokio::test]
    async fn a_write_that_hangs_fails_answers_open_until_it_lands() {
        let mut cfg = PaxosConfig::new(["a"]);
        // A patience of 100 ms.
        cfg.lease = Duration::from_millis(600);
        cfg.store = Some(Arc::new(Hung));
        let leases = alone_on(cfg);
        tokio::time::sleep(Duration::from_millis(250)).await;
        for key in ["e/1", "e/2", "e/3"] {
            assert!(leases.acquire(key).await.is_ok(), "{key}");
        }
        let acceptor = leases.0.acceptor.get().unwrap().lock();
        assert!(acceptor.waiting.is_empty() && acceptor.core.store_failing());
    }

    /// Another node wins `key` at the only acceptor.
    fn take_over(leases: &PaxosLeases, key: &str, epoch: u64) {
        let (now, unix_us) = (leases.0.now(), unix_us());
        let acceptor = &mut leases.0.acceptor.get().unwrap().lock().core;
        let ballot = Ballot { epoch: epoch + 1000, node: "b/1".into() };
        for kind in [Kind::Prepare, Kind::Propose(Duration::from_secs(6))] {
            acceptor.answer(&Item { key: key.into(), ballot: ballot.clone(), kind }, now, unix_us);
        }
    }

    #[tokio::test]
    async fn a_key_taken_over_is_the_only_one_a_renewal_reports() {
        let leases = alone();
        let epoch = leases.acquire("e/k").await.unwrap();
        leases.acquire("e/j").await.unwrap();
        take_over(&leases, "e/k", epoch);
        let kinds = ["e".to_string()];
        let held = async |node, kinds: &[String]| leases.held_by(Holder::Node(node), kinds).unwrap().await;
        assert_eq!(held("a", &kinds).await, Ok(vec!["e/j".into()]));
        assert_eq!(held("b", &kinds).await, Ok(vec!["e/k".into()]));
        assert_eq!(held("a", &["x".into()]).await, Ok(vec![]), "only the kinds asked for");
        assert_eq!(leases.renew().await, Ok(vec![("e/k".into(), OwnershipError::Lost)]));
        assert_eq!(leases.renew().await, Ok(vec![("e/k".into(), OwnershipError::Lost)]), "until released");
        leases.release("e/k", epoch).await.unwrap();
        assert_eq!(leases.renew().await, Ok(vec![]));
        assert_eq!(leases.0.proposer.lock().as_ref().unwrap().held(leases.0.now()), 1, "e/j is still held");
    }

    #[tokio::test]
    async fn a_grant_its_caller_gave_up_on_is_released() {
        let leases = alone();
        // Dropped before the grant arrives, and after it arrived unread.
        for (key, arrived) in [("e/early", false), ("e/late", true)] {
            let mut abandoned = leases.acquire(key);
            assert!(abandoned.as_mut().poll(&mut Context::from_waker(Waker::noop())).is_pending());
            if arrived {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            drop(abandoned);
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert_eq!(leases.0.proposer.lock().as_ref().unwrap().held(leases.0.now()), 0, "{key}");
            assert_eq!(leases.held_by(Holder::Node("a"), &["e".into()]).unwrap().await, Ok(vec![]), "{key}");
        }
        let epoch = leases.acquire("e/late").await.unwrap();
        assert_eq!(leases.acquire("e/late").await, Ok(epoch), "a grant read is kept");
    }

    #[tokio::test]
    async fn a_renewal_asked_for_while_one_is_out_is_refused() {
        let leases = alone();
        leases.acquire("k").await.unwrap();
        let refused = Err(OwnershipError::Unavailable("a renewal is still out".into()));
        assert_eq!(tokio::join!(leases.renew(), leases.renew()), (Ok(vec![]), refused));
        assert_eq!(leases.renew().await, Ok(vec![]), "once it is back");
    }

    #[tokio::test]
    async fn a_loss_seen_by_a_renewal_nobody_waited_for_is_reported_by_the_next() {
        let leases = alone();
        let epoch = leases.acquire("k").await.unwrap();

        let mut abandoned = leases.renew();
        assert!(abandoned.as_mut().poll(&mut Context::from_waker(Waker::noop())).is_pending());
        take_over(&leases, "k", epoch);
        tokio::time::sleep(Duration::from_millis(50)).await;
        drop(abandoned);

        assert_eq!(leases.renew().await, Ok(vec![("k".into(), OwnershipError::Lost)]));
    }

    #[tokio::test]
    async fn lease_value_fenced_write_cas_and_stale_epoch_rejection() {
        let leases = alone();
        let fresh = leases.get("coord/a").await.unwrap();
        assert_eq!(fresh, LeaseSnapshot { holder: None, epoch: 0, value: None, value_epoch: 0, value_seq: 0 });

        // Non-holder write is rejected.
        assert_eq!(leases.set_value("coord/a", 1, Some(Bytes::from_static(b"v0"))).await, Err(OwnershipError::Lost));

        let epoch = leases.acquire("coord/a").await.unwrap();
        // Oversized payload is rejected.
        let too_big = Bytes::from(vec![0u8; MAX_LEASE_VALUE_BYTES + 1]);
        assert!(matches!(leases.set_value("coord/a", epoch, Some(too_big)).await, Err(OwnershipError::Unavailable(_))));

        let seq1 = leases.set_value("coord/a", epoch, Some(Bytes::from_static(b"v1"))).await.unwrap();
        assert_eq!(seq1, 1);

        let snap = leases.get("coord/a").await.unwrap();
        assert_eq!(snap.holder.as_deref(), Some("a"));
        assert_eq!(snap.epoch, epoch);
        assert_eq!(snap.value, Some(Bytes::from_static(b"v1")));
        assert_eq!((snap.value_epoch, snap.value_seq), (epoch, 1));

        // Wrong expected value returns Mismatch with current state.
        let mismatch = leases
            .compare_and_set_value(
                "coord/a",
                epoch,
                Some(Bytes::from_static(b"wrong")),
                Some(Bytes::from_static(b"v2")),
            )
            .await
            .unwrap();
        assert_eq!(mismatch, LeaseCasOutcome::Mismatch(snap));

        // Matching expected commits at seq 2.
        let updated = leases
            .compare_and_set_value("coord/a", epoch, Some(Bytes::from_static(b"v1")), Some(Bytes::from_static(b"v2")))
            .await
            .unwrap();
        assert_eq!(updated, LeaseCasOutcome::Updated { epoch, seq: 2 });

        // Clearing metadata commits at seq 3.
        let seq3 = leases.set_value("coord/a", epoch, None).await.unwrap();
        assert_eq!(seq3, 3);
        assert_eq!(leases.get("coord/a").await.unwrap().value, None);

        // Restoring a value, then taking over from another node rejects stale holder writes.
        leases.set_value("coord/a", epoch, Some(Bytes::from_static(b"v3"))).await.unwrap();
        take_over(&leases, "coord/a", epoch);
        assert_eq!(
            leases.set_value("coord/a", epoch, Some(Bytes::from_static(b"stale"))).await,
            Err(OwnershipError::Lost)
        );
        assert_eq!(
            leases
                .compare_and_set_value(
                    "coord/a",
                    epoch,
                    Some(Bytes::from_static(b"v3")),
                    Some(Bytes::from_static(b"stale")),
                )
                .await,
            Err(OwnershipError::Lost)
        );
        assert_eq!(leases.get("coord/a").await.unwrap().value, Some(Bytes::from_static(b"v3")));
    }

    #[tokio::test]
    async fn lease_value_persists_across_acceptor_restart_and_compaction() {
        let store = Arc::new(axon::files::MemoryFiles::new());
        let mut cfg = PaxosConfig::new(["a"]);
        cfg.store = Some(store.clone());
        let leases = alone_on(cfg);

        let epoch1 = leases.acquire("coord/cfg").await.unwrap();
        let payload = Bytes::from_static(b"members=a,b,c");
        leases.set_value("coord/cfg", epoch1, Some(payload.clone())).await.unwrap();
        // Wait for background log writer to flush the initial compact rewrite + value frame.
        tokio::time::sleep(Duration::from_millis(50)).await;
        drop(leases);

        // Reboot acceptor from the same durable store and verify metadata survives intact.
        let mut cfg2 = PaxosConfig::new(["a"]);
        cfg2.store = Some(store);
        let rebooted = alone_on(cfg2);
        let snap = rebooted.get("coord/cfg").await.unwrap();
        assert_eq!(snap.holder, None);
        assert_eq!(snap.value, Some(payload.clone()));
        assert_eq!(snap.value_epoch, epoch1);
        assert_eq!(snap.value_seq, 1);

        // Stale epoch is refused after restart.
        assert_eq!(
            rebooted.set_value("coord/cfg", epoch1, Some(Bytes::from_static(b"stale"))).await,
            Err(OwnershipError::Lost)
        );

        // New owner acquires and reads prior committed metadata atomically, then CAS-updates it.
        let (epoch2, prev) = rebooted.acquire_with_value("coord/cfg").await.unwrap();
        assert!(epoch2 > epoch1);
        assert_eq!(prev, Some(payload.clone()));
        let cas = rebooted
            .compare_and_set_value("coord/cfg", epoch2, Some(payload), Some(Bytes::from_static(b"members=a,b,c,d")))
            .await
            .unwrap();
        assert_eq!(cas, LeaseCasOutcome::Updated { epoch: epoch2, seq: 1 });
        assert_eq!(rebooted.get("coord/cfg").await.unwrap().value, Some(Bytes::from_static(b"members=a,b,c,d")));
    }
}
