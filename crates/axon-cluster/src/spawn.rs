//! Actor kinds, remote spawn, and keyed actors.
//!
//! A keyed actor lives on the rendezvous winner among the nodes that advertise its kind and
//! satisfy its placement. The receiving node checks that it is the winner in its own view, but for the nodes the
//! caller names as passed for a leased kind: those that could not take the lease, or that the caller cannot reach.
//! The lease, not the check, keeps a key of a leased kind on one node; a kind registered `unleased`, or any kind on a
//! node without an ownership authority, has the check alone.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::hash::{Hash, Hasher};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::Ordering::{Acquire, Relaxed, Release, SeqCst};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize};
use std::task::{Poll, ready};
use std::time::Duration;

use axon::trace::random_u64;
use axon::{
    Actor, ActorBuilder, ActorSystem, Execution, Fence, LifecycleHandle, MailboxConfig, Panic, Phase, RestartPolicy,
    SpawnError, Stream, SystemError,
};
use axon_net::{Identity, Lane, PeerPrincipal};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use parking_lot::Mutex;
use tokio::sync::Notify;
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep, sleep_until, timeout, timeout_at};

use crate::cluster::{
    Cluster, Endpoint, Inner, Route, Schema, TakingMap, decode_result, encode_result, refuse_control,
};
use crate::discovery::{BoxFuture, KINDS, MAX_VALUE};
use crate::engine::{Action, Admit, Entry, Target};
use crate::membership::View;
use crate::placement::{Placement, Strategy, rendezvous};
use crate::wire::*;
use crate::{
    CallError, ClusterError, Holder, KeyedRef, KeyedRefs, MembershipSubscription, OwnershipError, Rejection, RemoteRef,
    Retry, SpawnRefusal, WeakCluster,
};

/// What a kind's factory is told about the actor it is building.
#[derive(Clone, Debug)]
pub struct SpawnContext {
    pub kind: String,
    pub key: Option<String>,
    /// The fencing epoch, when keyed actors are strictly owned. Two starts of a key on one node can share it: a
    /// restart under the kind's policy, or a start while the node still holds the lease.
    pub epoch: Option<u64>,
    /// This start's number in this process of the node, from 1, a restart under the kind's policy too: larger than
    /// every start before it in the process, and from 1 again after the node restarts. Under an authority,
    /// `(epoch, start)` still grows with each start of a key: a restarted node's process takes a new lease, of a
    /// larger epoch.
    pub start: u64,
    pub caller: Identity,
    /// Verified TLS peer principal of the caller that initiated this spawn, if authenticated via TLS certificate.
    pub caller_principal: Option<PeerPrincipal>,
    /// The cluster that runs the factory, for the factory and the actor it builds, so the factory captures none. Weak,
    /// since the cluster holds the factory, and a supervised kind keeps this context to build each restart: a
    /// `Cluster` kept there would keep the cluster alive for good. `upgrade` gives the `Cluster` while it runs, which
    /// the actor may keep, as an actor ends by the time its system has shut down.
    pub cluster: WeakCluster,
}

pub(crate) struct Spawned {
    /// One per schema the kind serves, the kind's own first.
    endpoints: Vec<Endpoint>,
    lifecycle: LifecycleHandle,
}

/// A runtime at `max_actors` is full, not broken: the start may work later.
fn start_refused(e: SystemError) -> (SpawnRefusal, String) {
    let refusal = match &e {
        SystemError::Spawn(SpawnError::ActorLimit) => SpawnRefusal::Capacity,
        // A system shutting down refuses every start before its node is marked leaving.
        SystemError::Closed | SystemError::Spawn(SpawnError::RuntimeStopped) => SpawnRefusal::Leaving,
        // A keyed actor's `kind/key`, held by the key's last actor on its way out. Nothing was spawned. No detail: a
        // `Held` refusal's detail names the holder.
        SystemError::NameTaken(_) => return (SpawnRefusal::Held, String::new()),
        _ => SpawnRefusal::Failed,
    };
    (refusal, e.to_string())
}

type Factory = Box<
    dyn Fn(
            ActorSystem,
            Arc<Inner>,
            SpawnContext,
            Option<Fence>,
            Bytes,
        ) -> BoxFuture<'static, Result<Spawned, (SpawnRefusal, String)>>
        + Send
        + Sync,
>;

/// When a hosted keyed actor migrates to a different owner.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum RebalancePolicy {
    /// Migrate whenever membership changes place the key on another node (default).
    #[default]
    Always,
    /// Stay on the current host across node joins; migrate only when this node drains or shuts down.
    OnDrainOnly,
}

/// How a hosted keyed actor is handed off to its new owner during rebalance or cooperative drain.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum HandoffMode {
    /// Drain and stop the local actor before asking the new owner to start it (default; required for leased kinds).
    #[default]
    StopBeforeStart,
    /// Start and warm the replacement actor on the new owner before draining the local actor (make-before-break).
    /// Permitted only for unleased kinds (or clusters without an ownership authority); `register` refuses it for
    /// leased kinds to preserve strict single-owner lease fencing.
    WarmBeforeCutover,
}

pub(crate) struct Kind {
    name: Arc<str>,
    protocol: u64,
    /// Advertised as `kind/2+1`: `P`'s own first, then what `also` added.
    schemas: Vec<u16>,
    factory: Factory,
    /// The args and placement a key of an eager kind restarts with.
    eager: Option<(Bytes, Arc<Placement>)>,
    /// Its keys run under the ownership authority's leases: there is one, and the kind is not `unleased`.
    leased: bool,
    rebalance: RebalancePolicy,
    handoff: HandoffMode,
    /// Per-kind live keyed table and counters, carried to the kind registered again in its place.
    state: Arc<KindState>,
}

/// Bits of the `axon.owns` answer, `Inner::takes_keys`: keys of leased kinds, and of the others.
const TAKES_LEASED: u8 = 1;
const TAKES_UNLEASED: u8 = 2;

/// How a key came to start here, indexing [`HostedKind::started`]: a call asked this node (`get_or_spawn`, and an
/// eager restart or a move that this node asked itself or another node asked), or a node that moved the key or left
/// handed it on.
pub const KEYED_STARTS: [&str; 2] = ["call", "handoff"];
/// Why a key's actor here ended, indexing [`HostedKind::ended`]: it stopped (itself, idle, drained, the system shut
/// down), failed on its own, lost its lease, was stopped while this node was isolated, or moved to another node.
pub const KEYED_ENDS: [&str; 5] = ["stopped", "failed", "lease_lost", "isolated", "moved"];

/// A kind's live keyed actors and counters, sharded per kind to avoid cross-kind mutex contention.
#[derive(Default)]
pub(crate) struct KindState {
    unique: Mutex<BTreeMap<Arc<str>, Unique>>,
    keys: AtomicUsize,
    started: [AtomicU64; KEYED_STARTS.len()],
    ended: [AtomicU64; KEYED_ENDS.len()],
}

/// Inline storage for the common single-schema actor endpoint, avoiding a heap `Arc<[Endpoint]>` per live key.
#[derive(Clone)]
enum Endpoints {
    One(Endpoint),
    Many(Arc<[Endpoint]>),
}

impl Endpoints {
    fn from_vec(mut v: Vec<Endpoint>) -> Self {
        if v.len() == 1 { Self::One(v.pop().expect("len 1")) } else { Self::Many(v.into()) }
    }

    fn first_id(&self) -> u64 {
        match self {
            Self::One((id, _, _)) => *id,
            Self::Many(eps) => eps[0].0,
        }
    }

    fn as_slice(&self) -> &[Endpoint] {
        match self {
            Self::One(ep) => std::slice::from_ref(ep),
            Self::Many(eps) => eps,
        }
    }

    fn to_arc(&self) -> Arc<[Endpoint]> {
        match self {
            Self::One(ep) => Arc::from([*ep]),
            Self::Many(eps) => eps.clone(),
        }
    }
}

/// Shared loss signal fired the moment a lease is lost, fenced, liveness-staled, or released.
#[derive(Default)]
pub(crate) struct LeaseLoss {
    lost: AtomicBool,
    notify: Notify,
}

impl LeaseLoss {
    pub(crate) fn fire(&self) {
        if !self.lost.swap(true, Release) {
            self.notify.notify_waiters();
        }
    }

    pub(crate) fn is_lost(&self) -> bool {
        self.lost.load(Acquire)
    }

    pub(crate) fn notified(&self) -> tokio::sync::futures::Notified<'_> {
        self.notify.notified()
    }
}

/// Optional per-lease liveness counter tracked by the cluster's renewal loop.
pub(crate) struct LeaseLiveness {
    counter: Arc<AtomicU64>,
    stale_after: Duration,
    last_value: u64,
    last_changed: Instant,
}

impl LeaseLiveness {
    pub(crate) fn new(counter: Arc<AtomicU64>, stale_after: Duration, now: Instant) -> Self {
        let last_value = counter.load(Relaxed);
        Self { counter, stale_after, last_value, last_changed: now }
    }

    /// Samples the counter and returns `true` if it has been stuck for at least `stale_after`.
    fn check_stale(&mut self, now: Instant) -> bool {
        let cur = self.counter.load(Relaxed);
        if cur != self.last_value {
            self.last_value = cur;
            self.last_changed = now;
            return false;
        }
        now.saturating_duration_since(self.last_changed) >= self.stale_after
    }

    fn deadline(&self) -> Instant {
        self.last_changed + self.stale_after
    }
}

/// A lease held here, and the fence of the actor it covers: a process paused past `until` wakes to an actor
/// that stops before handling what queued meanwhile, without waiting for the renew loop to be polled.
pub(crate) struct Lease {
    epoch: u64,
    pub fence: Fence,
    pub loss: Arc<LeaseLoss>,
    liveness: Option<LeaseLiveness>,
    /// `lease_grace` after the last acquire or renew that held it was sent.
    until: Instant,
    /// Deadline currently written into `fence` (always `<= until`).
    fence_until: Instant,
    /// When the acquire answered: a renew sent before then did not cover the key.
    granted: Instant,
    /// True for standalone leases acquired via `Cluster::leases()`, false for keyed-actor leases.
    standalone: bool,
}

struct LeaseEntry {
    name: Arc<str>,
    lease: Lease,
}

/// Dense table of held leases plus lost-lease epochs awaiting release.
/// Maintains conservative lower bounds on deadlines so `renew_loop` checks and healthy bulk renewals run in O(1)
/// without holding the mutex across full scans.
#[derive(Default)]
pub(crate) struct LeaseTable {
    entries: Vec<LeaseEntry>,
    index: HashMap<Arc<str>, usize>,
    /// Leases given up, with the epoch lost, until the actor that held one releases it.
    lost: HashMap<Arc<str>, u64>,
    /// Pending bulk renewal `(covered_before_granted, new_until)`: applies to every entry with `granted < covered_before`.
    bulk: Option<(Instant, Instant)>,
    /// Lower bound on the earliest `until` among `entries` (`None` when empty).
    min_until: Option<Instant>,
    /// Lower bound on the earliest `fence_until` among `entries` (`None` when empty).
    min_fence_until: Option<Instant>,
    /// Upper bound on `granted` among `entries` (`None` when empty).
    max_granted: Option<Instant>,
    /// Count of entries in this shard that carry a `LeaseLiveness` monitor.
    liveness_count: usize,
}

pub(crate) enum HoldKind {
    Actor,
    Standalone(Option<(Arc<AtomicU64>, Duration)>),
}

impl LeaseTable {
    pub(crate) fn min_until(&self) -> Option<Instant> {
        self.min_until
    }

    pub(crate) fn next_liveness_check(&self) -> Option<Instant> {
        if self.liveness_count == 0 {
            return None;
        }
        self.entries.iter().filter_map(|e| e.lease.liveness.as_ref().map(LeaseLiveness::deadline)).min()
    }

    pub(crate) fn extract_stale_liveness(&mut self, now: Instant) -> Vec<(Arc<str>, Lease)> {
        if self.liveness_count == 0 {
            return Vec::new();
        }
        let mut stale = Vec::new();
        let mut i = 0;
        while i < self.entries.len() {
            let is_stale = self.entries[i].lease.liveness.as_mut().is_some_and(|l| l.check_stale(now));
            if is_stale {
                let removed = self.entries.swap_remove(i);
                self.index.remove(&removed.name);
                if i < self.entries.len()
                    && let Some(slot) = self.index.get_mut(&self.entries[i].name)
                {
                    *slot = i;
                }
                self.liveness_count = self.liveness_count.saturating_sub(1);
                self.lost.insert(removed.name.clone(), removed.lease.epoch);
                stale.push((removed.name, removed.lease));
            } else {
                i += 1;
            }
        }
        if !stale.is_empty() {
            if self.entries.is_empty() {
                self.bulk = None;
                self.min_until = None;
                self.min_fence_until = None;
                self.max_granted = None;
            } else {
                self.recompute_bounds();
            }
        }
        stale
    }

    fn effective_until(&self, lease: &Lease) -> Instant {
        if let Some((before, bulk_u)) = self.bulk
            && lease.granted < before
            && lease.until < bulk_u
        {
            return bulk_u;
        }
        lease.until
    }

    pub(crate) fn get_if_valid(&self, name: &str, now: Instant) -> Option<u64> {
        let &i = self.index.get(name)?;
        let lease = &self.entries[i].lease;
        (self.effective_until(lease) > now).then_some(lease.epoch)
    }

    pub(crate) fn insert(&mut self, name: Arc<str>, lease: Lease) {
        let until = lease.until;
        let fence_until = lease.fence_until;
        let granted = lease.granted;
        let has_live = lease.liveness.is_some();
        if let Some(&i) = self.index.get(&name) {
            if self.entries[i].lease.liveness.is_some() {
                self.liveness_count = self.liveness_count.saturating_sub(1);
            }
            if has_live {
                self.liveness_count += 1;
            }
            self.entries[i].lease = lease;
            self.recompute_bounds();
            return;
        }
        if has_live {
            self.liveness_count += 1;
        }
        let idx = self.entries.len();
        self.entries.push(LeaseEntry { name: name.clone(), lease });
        self.index.insert(name, idx);
        self.min_until = Some(self.min_until.map_or(until, |m| m.min(until)));
        self.min_fence_until = Some(self.min_fence_until.map_or(fence_until, |m| m.min(fence_until)));
        self.max_granted = Some(self.max_granted.map_or(granted, |m| m.max(granted)));
    }

    pub(crate) fn hold(
        &mut self,
        lease: &Arc<str>,
        epoch: u64,
        asked: Instant,
        lease_grace: Duration,
        clock: &axon::Clock,
        kind: HoldKind,
    ) -> Result<(Fence, Arc<LeaseLoss>), OwnershipError> {
        let (standalone, liveness) = match kind {
            HoldKind::Actor => (false, None),
            HoldKind::Standalone(l) => (true, l),
        };
        // Given up here and not yet released: the authority answered from the hold that lapsed.
        if !self.lost.is_empty() && self.lost.get(lease.as_ref()) == Some(&epoch) {
            return Err(OwnershipError::Held(None));
        }
        // Taken again before it was released: the answer came from the hold the renewals extend.
        if let Some(&i) = self.index.get(lease.as_ref())
            && self.entries[i].lease.epoch == epoch
        {
            let existing = &self.entries[i].lease;
            return Ok((existing.fence.clone(), existing.loss.clone()));
        }
        let (until, granted) = (asked + lease_grace, Instant::now());
        let fence = Fence::new(clock, until.saturating_duration_since(granted));
        let loss = Arc::new(LeaseLoss::default());
        let liveness = liveness.map(|(counter, stale_after)| LeaseLiveness::new(counter, stale_after, granted));
        self.insert(
            lease.clone(),
            Lease {
                epoch,
                fence: fence.clone(),
                loss: loss.clone(),
                liveness,
                until,
                fence_until: until,
                granted,
                standalone,
            },
        );
        Ok((fence, loss))
    }

    pub(crate) fn standalone_count(&self) -> usize {
        self.entries.iter().filter(|e| e.lease.standalone).count()
    }

    pub(crate) fn take_standalone(&mut self) -> Vec<(Arc<str>, u64)> {
        let mut out = Vec::new();
        let mut i = 0;
        while i < self.entries.len() {
            if self.entries[i].lease.standalone {
                let removed = self.entries.swap_remove(i);
                self.index.remove(&removed.name);
                if i < self.entries.len()
                    && let Some(slot) = self.index.get_mut(&self.entries[i].name)
                {
                    *slot = i;
                }
                if removed.lease.liveness.is_some() {
                    self.liveness_count = self.liveness_count.saturating_sub(1);
                }
                removed.lease.fence.hold_for(Duration::ZERO);
                removed.lease.loss.fire();
                out.push((removed.name, removed.lease.epoch));
            } else {
                i += 1;
            }
        }
        if !out.is_empty() {
            if self.entries.is_empty() {
                self.bulk = None;
                self.min_until = None;
                self.min_fence_until = None;
                self.max_granted = None;
            } else {
                self.recompute_bounds();
            }
        }
        out
    }

    pub(crate) fn remove_if_epoch(&mut self, lease: &str, epoch: u64) {
        if let Some(&i) = self.index.get(lease)
            && self.entries[i].lease.epoch == epoch
        {
            let removed = self.entries.swap_remove(i);
            self.index.remove(&removed.name);
            if i < self.entries.len()
                && let Some(slot) = self.index.get_mut(&self.entries[i].name)
            {
                *slot = i;
            }
            if removed.lease.liveness.is_some() {
                self.liveness_count = self.liveness_count.saturating_sub(1);
            }
            if self.entries.is_empty() {
                self.bulk = None;
                self.min_until = None;
                self.min_fence_until = None;
                self.max_granted = None;
            }
        }
        if !self.lost.is_empty() && self.lost.get(lease) == Some(&epoch) {
            self.lost.remove(lease);
        }
    }

    pub(crate) fn close_all_fences(&self) {
        for entry in &self.entries {
            entry.lease.fence.hold_for(Duration::ZERO);
            entry.lease.loss.fire();
        }
    }

    pub(crate) fn snapshot_epochs(&self) -> Vec<(Arc<str>, u64)> {
        self.entries.iter().map(|e| (e.name.clone(), e.lease.epoch)).collect()
    }

    fn materialize(&mut self) {
        if let Some((before, bulk_u)) = self.bulk.take() {
            for entry in &mut self.entries {
                if entry.lease.granted < before && entry.lease.until < bulk_u {
                    entry.lease.until = bulk_u;
                }
            }
        }
        self.recompute_bounds();
    }

    fn recompute_bounds(&mut self) {
        let mut min_u: Option<Instant> = None;
        let mut min_f: Option<Instant> = None;
        let mut max_g: Option<Instant> = None;
        for entry in &self.entries {
            let l = &entry.lease;
            min_u = Some(min_u.map_or(l.until, |m| m.min(l.until)));
            min_f = Some(min_f.map_or(l.fence_until, |m| m.min(l.fence_until)));
            max_g = Some(max_g.map_or(l.granted, |m| m.max(l.granted)));
        }
        self.min_until = min_u;
        self.min_fence_until = min_f;
        self.max_granted = max_g;
    }

    pub(crate) fn renew_ok(
        &mut self,
        sent: Instant,
        now: Instant,
        lease_grace: Duration,
        failed: &[(String, OwnershipError)],
    ) -> bool {
        if self.entries.is_empty() {
            return false;
        }
        let new_until = sent + lease_grace;
        let max_fence_lag = (lease_grace / 16).min(Duration::from_secs(1));
        // O(1) fast path when every lease renewed cleanly, none expired before `sent`, and all fences stay within
        // `max_fence_lag` of `new_until` (fences always stay `<= until`).
        if failed.is_empty()
            && self.min_until.is_some_and(|m| m > sent)
            && self.min_fence_until.is_some_and(|f| new_until.saturating_duration_since(f) < max_fence_lag)
        {
            self.bulk = Some((sent, new_until));
            if self.max_granted.is_some_and(|g| g < sent) {
                self.min_until = Some(new_until);
            }
            return false;
        }
        self.materialize();
        let failed_map: HashMap<&str, bool> = if failed.is_empty() {
            HashMap::new()
        } else {
            failed.iter().map(|(name, e)| (name.as_str(), *e == OwnershipError::Lost)).collect()
        };
        let mut lost = false;
        let mut min_u: Option<Instant> = None;
        let mut min_f: Option<Instant> = None;
        let mut max_g: Option<Instant> = None;
        let hold_dur = new_until.saturating_duration_since(now);
        for entry in &mut self.entries {
            let lease = &mut entry.lease;
            let status = if failed_map.is_empty() { None } else { failed_map.get(entry.name.as_ref()).copied() };
            match status {
                None if lease.granted < sent && sent < lease.until && lease.until < new_until => {
                    lease.until = new_until;
                    lease.fence_until = new_until;
                    lease.fence.hold_for(hold_dur);
                }
                Some(true) if lease.granted < sent => {
                    lease.until = now;
                    lost = true;
                }
                _ => {}
            }
            min_u = Some(min_u.map_or(lease.until, |m| m.min(lease.until)));
            min_f = Some(min_f.map_or(lease.fence_until, |m| m.min(lease.fence_until)));
            max_g = Some(max_g.map_or(lease.granted, |m| m.max(lease.granted)));
        }
        self.min_until = min_u;
        self.min_fence_until = min_f;
        self.max_granted = max_g;
        lost
    }

    pub(crate) fn renew_lost_all(&mut self, sent: Instant, now: Instant) {
        if self.entries.is_empty() {
            return;
        }
        self.materialize();
        let mut min_u: Option<Instant> = None;
        for entry in &mut self.entries {
            if entry.lease.granted < sent {
                entry.lease.until = now;
            }
            min_u = Some(min_u.map_or(entry.lease.until, |m| m.min(entry.lease.until)));
        }
        self.min_until = min_u;
    }

    pub(crate) fn extract_expired(&mut self, now: Instant) -> Vec<(Arc<str>, Lease)> {
        if self.entries.is_empty() || self.min_until.is_some_and(|m| m > now) {
            return Vec::new();
        }
        self.materialize();
        if self.min_until.is_none_or(|m| m > now) {
            return Vec::new();
        }
        let mut gone = Vec::new();
        let mut i = 0;
        while i < self.entries.len() {
            if self.entries[i].lease.until <= now {
                let removed = self.entries.swap_remove(i);
                self.index.remove(&removed.name);
                if i < self.entries.len()
                    && let Some(slot) = self.index.get_mut(&self.entries[i].name)
                {
                    *slot = i;
                }
                if removed.lease.liveness.is_some() {
                    self.liveness_count = self.liveness_count.saturating_sub(1);
                }
                self.lost.insert(removed.name.clone(), removed.lease.epoch);
                gone.push((removed.name, removed.lease));
            } else {
                i += 1;
            }
        }
        self.recompute_bounds();
        gone
    }

    #[cfg(test)]
    pub(crate) fn clear(&mut self) {
        self.entries.clear();
        self.index.clear();
        self.lost.clear();
        self.bulk = None;
        self.min_until = None;
        self.min_fence_until = None;
        self.max_granted = None;
        self.liveness_count = 0;
    }
}

const LEASE_SHARDS: usize = 16;

/// Sharded lease table reducing mutex contention across concurrent keyed spawns and exits.
pub(crate) struct LeaseShards([Mutex<LeaseTable>; LEASE_SHARDS]);

impl Default for LeaseShards {
    fn default() -> Self {
        Self(std::array::from_fn(|_| Mutex::default()))
    }
}

impl LeaseShards {
    fn shard(&self, name: &str) -> &Mutex<LeaseTable> {
        let mut h = std::hash::DefaultHasher::new();
        name.hash(&mut h);
        &self.0[h.finish() as usize & (LEASE_SHARDS - 1)]
    }

    pub(crate) fn min_until(&self) -> Option<Instant> {
        self.0.iter().filter_map(|s| s.lock().min_until()).min()
    }

    pub(crate) fn next_liveness_check(&self) -> Option<Instant> {
        self.0.iter().filter_map(|s| s.lock().next_liveness_check()).min()
    }

    pub(crate) fn extract_stale_liveness(&self, now: Instant) -> Vec<(Arc<str>, Lease)> {
        let mut stale = Vec::new();
        for s in &self.0 {
            let mut shard = s.lock();
            if shard.liveness_count > 0 {
                stale.extend(shard.extract_stale_liveness(now));
            }
        }
        stale
    }

    pub(crate) fn get_if_valid(&self, name: &str, now: Instant) -> Option<u64> {
        self.shard(name).lock().get_if_valid(name, now)
    }

    pub(crate) fn hold(
        &self,
        lease: &Arc<str>,
        epoch: u64,
        asked: Instant,
        lease_grace: Duration,
        clock: &axon::Clock,
    ) -> Result<Fence, OwnershipError> {
        self.shard(lease).lock().hold(lease, epoch, asked, lease_grace, clock, HoldKind::Actor).map(|(f, _)| f)
    }

    pub(crate) fn hold_standalone_with(
        &self,
        lease: &Arc<str>,
        epoch: u64,
        asked: Instant,
        lease_grace: Duration,
        clock: &axon::Clock,
        liveness: Option<(Arc<AtomicU64>, Duration)>,
    ) -> Result<(Fence, Arc<LeaseLoss>), OwnershipError> {
        self.shard(lease).lock().hold(lease, epoch, asked, lease_grace, clock, HoldKind::Standalone(liveness))
    }

    pub(crate) fn standalone_count(&self) -> usize {
        self.0.iter().map(|s| s.lock().standalone_count()).sum()
    }

    pub(crate) fn take_standalone(&self) -> Vec<(Arc<str>, u64)> {
        let mut out = Vec::new();
        for s in &self.0 {
            out.extend(s.lock().take_standalone());
        }
        out
    }

    pub(crate) fn remove_if_epoch(&self, lease: &str, epoch: u64) {
        self.shard(lease).lock().remove_if_epoch(lease, epoch);
    }

    pub(crate) fn close_all_fences(&self) {
        for s in &self.0 {
            s.lock().close_all_fences();
        }
    }

    pub(crate) fn snapshot_epochs(&self) -> Vec<(Arc<str>, u64)> {
        let mut out = Vec::new();
        for s in &self.0 {
            out.extend(s.lock().snapshot_epochs());
        }
        out
    }

    pub(crate) fn renew_ok(
        &self,
        sent: Instant,
        now: Instant,
        lease_grace: Duration,
        failed: &[(String, OwnershipError)],
    ) -> bool {
        let mut lost = false;
        for s in &self.0 {
            lost |= s.lock().renew_ok(sent, now, lease_grace, failed);
        }
        lost
    }

    pub(crate) fn renew_lost_all(&self, sent: Instant, now: Instant) {
        for s in &self.0 {
            s.lock().renew_lost_all(sent, now);
        }
    }

    pub(crate) fn extract_expired(&self, now: Instant) -> Vec<(Arc<str>, Lease)> {
        let mut gone = Vec::new();
        for s in &self.0 {
            let mut shard = s.lock();
            if shard.min_until().is_some_and(|m| m <= now) {
                gone.extend(shard.extract_expired(now));
            }
        }
        gone
    }

    #[cfg(test)]
    pub(crate) fn insert(&self, name: Arc<str>, lease: Lease) {
        self.shard(&name).lock().insert(name, lease);
    }

    #[cfg(test)]
    pub(crate) fn clear(&self) {
        for s in &self.0 {
            s.lock().clear();
        }
    }
}

#[derive(Clone)]
pub(crate) struct Unique {
    endpoints: Endpoints,
    epoch: Option<u64>,
    lifecycle: LifecycleHandle,
    args: Bytes,
    placement: Arc<Placement>,
    /// A leave or a move hands the key on once its actor ends, and releases the lease itself after the new owner took
    /// it on: the exit watcher leaves both alone.
    handing: bool,
}

impl Unique {
    /// The actor's first endpoint, which names it here.
    fn endpoint(&self) -> u64 {
        self.endpoints.first_id()
    }

    fn live(&self) -> bool {
        matches!(self.lifecycle.phase(), Phase::Starting | Phase::Running)
    }
}

#[derive(Clone)]
pub(crate) struct SpawnRequest {
    kind: String,
    key: Option<String>,
    placement: Arc<Placement>,
    /// Nodes ahead of the one asked that the caller found unable to take the key or cannot reach, or all of them when
    /// it asks the holder: a keyed start is taken by the first node of the order without them, when keys are strictly
    /// owned.
    passed: Vec<String>,
    args: Bytes,
    /// When true, resolves an already-running keyed actor without ever spawning a new one on miss.
    lookup_only: bool,
}

struct Placed {
    route: Route,
    epoch: Option<u64>,
    /// This request started the actor, rather than found it running.
    started: bool,
}

impl Placed {
    /// `epoch u64 | started u8 | route`
    fn encode(&self) -> Bytes {
        let mut out = BytesMut::with_capacity(17 + 11 * self.route.endpoints.len());
        out.put_u64(self.epoch.unwrap_or(0));
        out.put_u8(self.started as u8);
        Route::put(&mut out, self.route.protocol, self.route.endpoints.iter().copied());
        out.freeze()
    }

    fn decode(incarnation: u128, mut body: Bytes) -> Option<Self> {
        let (epoch, started) = (body.try_get_u64().ok()?, get_bool(&mut body)?);
        Some(Self { route: Route::decode(incarnation, body)?, epoch: (epoch != 0).then_some(epoch), started })
    }
}

type Refused = (SpawnRefusal, String);
pub(crate) type SlotKey = (Arc<str>, Arc<str>);
pub(crate) type ExitJob = (Arc<KeyedExit>, axon::Exit);

/// A hand-off of `.1` under way here, counted in `Inner::taking` while it lives.
struct Taking<'a>(&'a Mutex<TakingMap>, SlotKey);

impl<'a> Taking<'a> {
    fn new(taking: &'a Mutex<TakingMap>, slot: &SlotKey) -> Self {
        *taking.lock().entry(slot.clone()).or_default() += 1;
        Self(taking, slot.clone())
    }
}

impl Drop for Taking<'_> {
    fn drop(&mut self) {
        let mut taking = self.0.lock();
        if let Some(n) = taking.get_mut(&self.1) {
            *n -= 1;
            if *n == 0 {
                taking.remove(&self.1);
            }
        }
    }
}

/// Counts an outbound keyed handoff task while it runs and wakes drain waiters on completion.
struct InFlightHandoff(Arc<Inner>);

impl InFlightHandoff {
    fn enter(inner: Arc<Inner>) -> Self {
        inner.handoffs_in_flight.fetch_add(1, Relaxed);
        Self(inner)
    }
}

impl Drop for InFlightHandoff {
    fn drop(&mut self) {
        self.0.handoffs_in_flight.fetch_sub(1, Relaxed);
        self.0.drain_progress.notify_waiters();
    }
}

/// Between attempts at a lease another node still holds, and between looks at a key's actor that is still ending,
/// up to `ClusterConfig::operation_timeout`: a key whose lease runs out moves up to this much later. It also paces an
/// eager kind's restarts of the keys a gone node still holds, and a `KeyWatch` asking again after a refused question.
/// `get_or_spawn` asks again this often while the authority names a holder it cannot reach.
pub const HELD_RETRY: Duration = Duration::from_millis(200);
/// How many nodes of the order one round of `get_or_spawn` asks, past those that cannot take the key.
const FALL_THROUGH: usize = 3;
/// With the authority's `hold`, how long an eager key due here is tried from its first try, and how long the sweep of
/// lapsed leases asks again after its first answer: past a gone node's lease, and an authority that is still coming
/// up. `ConsulLeases` frees a key within twice its `ttl` and then `lock_delay`, which must stay inside it.
/// `PaxosLeases` acceptors back from a restart wait out a lease first, and list what lapsed for
/// `paxos::core::LISTED` (60 s) after.
const EAGER_PATIENCE: Duration = Duration::from_secs(60);
/// How often the armed sweep asks again for lapsed leases: twice at least within `LISTED`.
const LAPSED_EVERY: Duration = Duration::from_secs(20);
/// How long a question about a gone node is asked before it ends unanswered and arms the sweep instead. Short of
/// `LISTED` past the node's lease, so the sweep still finds the leases the question would have.
const ASK_PATIENCE: Duration = Duration::from_secs(30);

/// Keys of eager kinds due to start again here, by lease name, and whether a drain is out.
#[derive(Default)]
pub(crate) struct Waiting {
    pub keys: BTreeMap<String, Due>,
    draining: bool,
    /// Bumped by each `due`.
    seq: u64,
}

pub(crate) struct Due {
    /// The node that held it, or `a lapsed lease`: the event's `for ..`. The first listing's.
    why: Arc<str>,
    /// Listed as a node's, or ended here: a `Held` naming a holder this node cannot reach waits for its lease to end.
    listed: bool,
    /// Given up after, from the first try since it was last listed.
    until: Option<Instant>,
    /// The `seq` of its last listing: one listed again while it is placed stays due.
    seq: u64,
}

/// Questions for the eager asker: about each node, until its deadline, and whether to arm the sweep of lapsed leases.
#[derive(Default)]
pub(crate) struct Asking {
    pub nodes: BTreeMap<String, Instant>,
    arm: bool,
}

/// Whether `place_keyed` follows a `Held` refusal to the holder, or returns it.
#[derive(Clone, Copy, PartialEq)]
enum Follow {
    Held,
    No,
}

/// A key's lease name, and its actor's name: `kind/key`.
fn lease_of(kind: &str, key: &str) -> String {
    format!("{kind}/{key}")
}

/// The kind and key of a lease name.
fn slot_of(name: &str) -> Option<(&str, &str)> {
    name.split_once('/')
}

/// `, epoch n` after an event's detail, when there is one.
fn epoch_suffix(epoch: Option<u64>) -> String {
    epoch.map_or_else(String::new, |e| format!(", epoch {e}"))
}

impl SpawnRequest {
    fn new(kind: &str, key: Option<String>, placement: Arc<Placement>, args: Bytes) -> Self {
        Self { kind: kind.to_owned(), key, placement, passed: Vec::new(), args, lookup_only: false }
    }

    fn lookup(kind: &str, key: String, placement: Arc<Placement>) -> Self {
        Self {
            kind: kind.to_owned(),
            key: Some(key),
            placement,
            passed: Vec::new(),
            args: Bytes::new(),
            lookup_only: true,
        }
    }

    fn encode(&self) -> Bytes {
        let mut out = BytesMut::with_capacity(64 + self.args.len());
        let has_principals = !self.placement.required_principals.is_empty();
        let flags = (self.key.is_some() as u8) | ((has_principals as u8) << 1) | ((self.lookup_only as u8) << 2);
        out.put_u8(flags);
        put_str(&mut out, &self.kind);
        put_str(&mut out, self.key.as_deref().unwrap_or(""));
        put_map(&mut out, &self.placement.required);
        put_map(&mut out, &self.placement.preferred);
        out.put_u16(self.passed.len() as u16);
        self.passed.iter().for_each(|node| put_str(&mut out, node));
        if has_principals {
            out.put_u16(self.placement.required_principals.len() as u16);
            self.placement.required_principals.iter().for_each(|p| put_str(&mut out, p));
        }
        out.put_slice(&self.args);
        out.freeze()
    }

    fn decode(mut body: Bytes) -> Option<Self> {
        let flags = body.try_get_u8().ok()?;
        if flags > 7 {
            return None;
        }
        let keyed = (flags & 1) != 0;
        let has_principals = (flags & 2) != 0;
        let lookup_only = (flags & 4) != 0;
        let (kind, key) = (get_str(&mut body)?, get_str(&mut body)?);
        let required = get_map(&mut body)?;
        let preferred = get_map(&mut body)?;
        let passed = (0..body.try_get_u16().ok()?).map(|_| get_str(&mut body)).collect::<Option<_>>()?;
        let required_principals: BTreeSet<String> = if has_principals {
            (0..body.try_get_u16().ok()?).map(|_| get_str(&mut body)).collect::<Option<_>>()?
        } else {
            BTreeSet::new()
        };
        let placement = Arc::new(Placement { required, preferred, required_principals, ..Default::default() });
        // A keyed actor keeps its args for life, and `body` is a slice of the transport's read buffer.
        Some(Self {
            kind,
            key: keyed.then_some(key),
            placement,
            passed,
            args: Bytes::copy_from_slice(&body),
            lookup_only,
        })
    }
}

impl Inner {
    pub(crate) fn register_system_endpoints(self: &Arc<Self>) -> Result<(), ClusterError> {
        // A hand-off is answered as soon as its start has a place here, with nothing: its acquire then waits for the
        // node handing the key on, which releases it once it hears.
        let spawn_at = |hand_off: bool| -> Admit {
            let (weak, tokio) = (Arc::downgrade(self), self.engine.tokio.clone());
            Arc::new(move |peer, body, reply| {
                let inner = weak.upgrade().ok_or(Rejection::Stopped)?;
                let reply = reply.ok_or(Rejection::InvalidMessage)?;
                let request = SpawnRequest::decode(body).ok_or(Rejection::InvalidMessage)?;
                if !inner.engine.authorize(peer, Action::Spawn { kind: &request.kind }) {
                    return Err(Rejection::Forbidden);
                }
                if !hand_off && request.lookup_only && request.placement.required_principals.is_empty() {
                    if !inner.accepting_work() || inner.system.upgrade().is_none() {
                        let _ = reply.send(encode_result(Err((SpawnRefusal::Leaving as u8, String::new()))));
                        return Ok(None);
                    }
                    let Some((protocol, leased, state)) =
                        inner.kinds.read().get(&request.kind).map(|k| (k.protocol, k.leased, k.state.clone()))
                    else {
                        let _ = reply.send(encode_result(Err((SpawnRefusal::UnknownKind as u8, String::new()))));
                        return Ok(None);
                    };
                    let Some(key) = request.key.as_deref() else {
                        let _ = reply.send(encode_result(Err((SpawnRefusal::NotFound as u8, String::new()))));
                        return Ok(None);
                    };
                    let placed = state.unique.lock().get(key).filter(|u| u.live()).map(|u| Placed {
                        route: Route {
                            incarnation: inner.engine.local.identity.incarnation,
                            epoch: 0,
                            protocol,
                            endpoints: u.endpoints.to_arc(),
                        },
                        epoch: u.epoch,
                        started: false,
                    });
                    if let Some(placed) = placed {
                        let _ = reply.send(encode_result(Ok(placed.encode())));
                        return Ok(None);
                    }
                    if !leased || inner.ownership.is_none() {
                        let _ = reply.send(encode_result(Err((SpawnRefusal::NotFound as u8, String::new()))));
                        return Ok(None);
                    }
                    let lease_key = lease_of(&request.kind, key);
                    tokio.spawn(async move {
                        let res = if let Some(authority) = &inner.ownership
                            && let Ok(Ok(snap)) = timeout(inner.operation_timeout, authority.inspect(&lease_key)).await
                            && let Some(holder) = snap.holder
                            && holder != inner.local_node()
                        {
                            Err((SpawnRefusal::Held as u8, holder))
                        } else {
                            Err((SpawnRefusal::NotFound as u8, String::new()))
                        };
                        let _ = reply.send(encode_result(res));
                    });
                    return Ok(None);
                }
                let caller = peer.identity.clone();
                let caller_principal = peer.auth.principal.clone();
                let name = request.key.as_ref().filter(|_| hand_off).map(|key| lease_of(&request.kind, key));
                tokio.spawn(async move {
                    let (checked, under_way) = tokio::sync::oneshot::channel();
                    let mut start = std::pin::pin!(inner.spawn_local(
                        request,
                        caller,
                        caller_principal,
                        hand_off.then_some(checked)
                    ));
                    let (placed, early) = tokio::select! {
                        Ok(()) = under_way => (Ok(Bytes::new()), true),
                        started = &mut start => (started.map(|placed| placed.encode()), false),
                    };
                    let _ = reply.send(encode_result(placed.map_err(|(refusal, detail)| (refusal as u8, detail))));
                    // Taken on, and let go by the node that handed it on: if the start fails, it is this node's to
                    // start again.
                    if early && start.await.is_err() {
                        inner.restart_eager(name);
                    }
                });
                Ok(None)
            })
        };
        let weak = Arc::downgrade(self);
        let load: Admit = Arc::new(move |_, _, reply| {
            let inner = weak.upgrade().ok_or(Rejection::Stopped)?;
            let value = if let Some(reporter) = &inner.load_reporter {
                reporter()
            } else {
                let system = inner.system.upgrade().ok_or(Rejection::Stopped)?;
                system.diagnostics_page(None, 1).map_or(0, |page| page.total) as u64
            };
            let _ = reply.ok_or(Rejection::InvalidMessage)?.send(Bytes::copy_from_slice(&value.to_be_bytes()));
            Ok(None)
        });
        let weak = Arc::downgrade(self);
        let listed: Admit = Arc::new(move |peer, _, reply| {
            let inner = weak.upgrade().ok_or(Rejection::Stopped)?;
            let view = inner.engine.membership.view();
            let caller = &peer.identity;
            let listed = view.get(&caller.node_id).is_some_and(|m| m.record.incarnation == caller.incarnation);
            let _ = reply.ok_or(Rejection::InvalidMessage)?.send(Bytes::copy_from_slice(&[listed as u8]));
            Ok(None)
        });
        let (weak, tokio) = (Arc::downgrade(self), self.engine.tokio.clone());
        let watch: Admit = Arc::new(move |peer, mut body, reply| {
            let inner = weak.upgrade().ok_or(Rejection::Stopped)?;
            let reply = reply.ok_or(Rejection::InvalidMessage)?;
            let (Ok(seen), Ok(hold)) = (body.try_get_u64(), body.try_get_u32()) else {
                return Err(Rejection::InvalidMessage);
            };
            let slot = get_str(&mut body).zip(get_str(&mut body)).ok_or(Rejection::InvalidMessage)?;
            if !inner.engine.authorize(peer, Action::Watch { kind: &slot.0 }) {
                return Err(Rejection::Forbidden);
            }
            let hold = Duration::from_millis(hold.into()).min(inner.engine.cfg.request_timeout);
            tokio.spawn(async move {
                let (endpoint, epoch) = inner.watch_slot(&slot, seen, hold).await;
                let mut out = BytesMut::with_capacity(16);
                out.put_u64(endpoint);
                out.put_u64(epoch.unwrap_or(0));
                let _ = reply.send(out.freeze());
            });
            Ok(None)
        });
        let (weak, tokio) = (Arc::downgrade(self), self.engine.tokio.clone());
        let owns: Admit = Arc::new(move |_, _, reply| {
            let inner = weak.upgrade().ok_or(Rejection::Stopped)?;
            let reply = reply.ok_or(Rejection::InvalidMessage)?;
            tokio.spawn(async move {
                // A no looks again once: the first look asks again an acceptor link that failed long ago, and a
                // healthy one has answered by then.
                let mut answer = inner.takes_keys();
                if answer != TAKES_LEASED | TAKES_UNLEASED {
                    sleep(HELD_RETRY).await;
                    answer = inner.takes_keys();
                }
                let _ = reply.send(Bytes::copy_from_slice(&[answer]));
            });
            Ok(None)
        });
        let system = [
            (SPAWN, "axon.spawn", spawn_at(false)),
            (HANDOFF, "axon.handoff", spawn_at(true)),
            (LOAD, "axon.load", load),
            (LISTED, "axon.listed", listed),
            (WATCH, "axon.watch", watch),
            (OWNS, "axon.owns", owns),
        ];
        for (id, name, admit) in system {
            let (protocol, schema, lane) = (CONTROL_PROTOCOL, SYSTEM_SCHEMA, Lane::Control);
            let entry = Entry { name: name.into(), protocol, schema, lane, epoch: 0, admit };
            self.engine.register(Some(id), false, entry)?;
        }
        Ok(())
    }

    pub(crate) fn intern_placement(&self, placement: &Placement) -> Arc<Placement> {
        {
            let cache = self.placements.read();
            for weak in cache.iter() {
                if let Some(existing) = weak.upgrade()
                    && *existing == *placement
                {
                    return existing;
                }
            }
        }
        let mut cache = self.placements.write();
        cache.retain(|w| w.strong_count() > 0);
        for weak in cache.iter() {
            if let Some(existing) = weak.upgrade()
                && *existing == *placement
            {
                return existing;
            }
        }
        let arc = Arc::new(placement.clone());
        if cache.len() < 256 {
            cache.push(Arc::downgrade(&arc));
        }
        arc
    }

    fn gate(&self, kind: &str, key: &str) -> &Arc<tokio::sync::Mutex<()>> {
        let mut hasher = std::hash::DefaultHasher::new();
        kind.hash(&mut hasher);
        key.hash(&mut hasher);
        &self.gates[hasher.finish() as usize & (self.gates.len() - 1)]
    }

    /// Stops every keyed actor here, or with `unleased_only` those that hold no lease, and makes any start still in
    /// flight give up. Returns their keys.
    fn sweep(&self, unleased_only: bool) -> Vec<String> {
        let kinds: Vec<Arc<Kind>> = self.kinds.read().values().cloned().collect();
        self.unleased_sweeps.fetch_add(1, SeqCst);
        if !unleased_only {
            self.sweeps.fetch_add(1, SeqCst);
        }
        let mut swept = Vec::new();
        for kind in &kinds {
            let unique = kind.state.unique.lock();
            for (key, u) in unique.iter() {
                if !unleased_only || u.epoch.is_none() {
                    u.lifecycle.stop();
                    swept.push(lease_of(&kind.name, key));
                }
            }
        }
        swept
    }

    /// The sweeps so far that stop a key of a kind `leased` or not: a leased key stops only for those of every key.
    fn sweeps_of(&self, leased: bool) -> u64 {
        (if leased { &self.sweeps } else { &self.unleased_sweeps }).load(SeqCst)
    }

    /// Starts again, without a caller, the keys of eager kinds among `names` that ended here, were handed on from here,
    /// or were taken on here and did not start, while this node stays a member: no survivor would, since the acceptors
    /// may list them as nobody's. A key found running is done.
    fn restart_eager(self: &Arc<Self>, names: impl IntoIterator<Item = String>) {
        self.due(names, self.local_node(), true);
    }

    /// Makes the keys of eager kinds among `names` due here, once each whatever listed them, and starts a drain unless
    /// one is out. While this node is isolated they wait for it to be heard. A leave waits for the drain as for its
    /// hand-offs.
    fn due(self: &Arc<Self>, names: impl IntoIterator<Item = String>, why: &str, listed: bool) {
        let kinds = self.kinds.read();
        let eager = |name: &String| {
            let kind = slot_of(name).map(|(kind, _)| kind);
            kind.is_some_and(|kind| kinds.get(kind).is_some_and(|k| k.eager.is_some()))
        };
        let names: Vec<_> = names.into_iter().filter(eager).collect();
        drop(kinds);
        let mut waiting = self.eager.lock();
        for name in names {
            waiting.seq += 1;
            let seq = waiting.seq;
            let due = waiting.keys.entry(name).or_insert_with(|| Due { why: why.into(), listed, until: None, seq });
            due.listed |= listed;
            due.until = None;
            due.seq = seq;
        }
        let isolated = self.isolated.load(Relaxed) && self.accepting_work();
        if waiting.keys.is_empty() || waiting.draining || isolated {
            return;
        }
        waiting.draining = true;
        drop(waiting);
        let mut handing = self.handoff.lock();
        while handing.try_join_next().is_some() {}
        handing.spawn(self.clone().drain());
    }

    /// Discovery heard this node within the grace, now if `heard`, or a peer vouched for it. Isolated, it rejoins once
    /// that has held for a whole `heartbeat_grace`, with no gap that failed the check again: a node heard less often
    /// than the grace stays isolated, and one heard more often would not isolate again. Then what it stopped meanwhile
    /// starts again.
    pub(crate) fn rejoined(self: &Arc<Self>, heard: bool) {
        if self.isolated.load(Relaxed) && self.joined.load(Relaxed) {
            let now = Instant::now();
            if now - *self.heard_since.lock().get_or_insert(now) < self.heartbeat_grace {
                return;
            }
        }
        self.set_isolated(false);
        if heard {
            self.joined.store(true, Relaxed);
        }
        self.restart_eager([]);
    }

    /// The node this one's view places the key on.
    fn owner(&self, kind: &str, key: &str, placement: &Placement) -> Option<Arc<str>> {
        let view = self.engine.membership.view();
        view.owner_arc(kind, key, placement)
    }

    fn owns(&self, view: &View, kind: &str, key: &str, placement: &Placement) -> bool {
        view.owner(kind, key, placement) == Some(self.local_node())
    }

    /// Which keys this node would take moved to it, as `axon.owns` answers: those of unleased kinds while it is open,
    /// not draining, and a member, and those of leased kinds while it can also take the lease.
    fn takes_keys(&self) -> u8 {
        if !self.accepting_work() || self.isolated.load(Relaxed) {
            return 0;
        }
        TAKES_UNLEASED | if self.ownership.as_ref().is_none_or(|a| a.can_grant()) { TAKES_LEASED } else { 0 }
    }

    /// `request` on `node`, which must serve the caller's `schema`.
    async fn place_at(
        self: &Arc<Self>,
        view: &View,
        node: Arc<str>,
        request: &SpawnRequest,
        schema: Option<u16>,
    ) -> Result<(Arc<str>, Placed), ClusterError> {
        serves(view, &node, &request.kind, schema)?;
        self.request_spawn(node.clone(), request).await.map(|placed| (node, placed))
    }

    /// Starts or finds a keyed actor, asking the nodes of this node's view in their order. One that is cut off
    /// (`Isolated`), is leaving, or cannot be reached is passed, and the next is asked, naming those passed; one that
    /// names the holder sends the caller there. Any other refusal, such as acceptors still warming up, ends the walk
    /// with the first node's answer: the key would only start away from its owner. A holder that cannot be reached is
    /// waited for, asking again every `HELD_RETRY`, until `operation_timeout`; with `Follow::No` a `Held` refusal is
    /// returned at once. For an owner that advertises the kind unleased only the owner is asked: its mode decides, not
    /// this node's, so every caller walks one way to one owner. `schema`: the caller's, which every node asked must
    /// serve.
    async fn place_keyed(
        self: &Arc<Self>,
        mut request: SpawnRequest,
        schema: Option<u16>,
        follow: Follow,
    ) -> Result<(Arc<str>, Placed), ClusterError> {
        let deadline = Instant::now() + self.operation_timeout;
        'round: loop {
            let view = self.engine.membership.view();
            let next = |r: &SpawnRequest| {
                let key = r.key.as_deref().expect("a keyed request");
                view.owner_past_arc(&r.kind, key, &r.placement, &r.passed)
            };
            request.passed.clear();
            let mut node = next(&request).ok_or(ClusterError::NoCandidate)?;
            if !view.leases(&node, &request.kind) {
                return self.place_at(&view, node, &request, schema).await;
            }
            let key = request.key.as_deref().expect("a keyed request");
            if !request.lookup_only {
                request.passed = view.unavailable_ahead(&request.kind, key, &node);
            }
            let mut first = None;
            for _ in 0..FALL_THROUGH {
                let error = match self.place_at(&view, node.clone(), &request, schema).await {
                    Ok(placed) => return Ok(placed),
                    Err(error) => error,
                };
                if let ClusterError::Spawn(SpawnRefusal::Held, holder) = &error {
                    if follow == Follow::No {
                        return Err(error);
                    }
                    // Named by the node asked: the holder runs the key, or takes it from its own hold.
                    if *holder != *node && view.get(holder).is_some_and(|m| m.reachable) {
                        // Every node ahead of it, so that a holder still in its hold takes the key.
                        while let Some(ahead) = next(&request).filter(|n| **n != **holder) {
                            request.passed.push(ahead.to_string());
                        }
                        if let Ok(placed) = self.place_at(&view, holder.as_str().into(), &request, schema).await {
                            return Ok(placed);
                        }
                    }
                    if request.lookup_only {
                        return Err(ClusterError::Spawn(SpawnRefusal::NotFound, String::new()));
                    }
                    if Instant::now() + HELD_RETRY >= deadline {
                        return Err(error);
                    }
                    sleep(HELD_RETRY).await;
                    continue 'round;
                }
                if !walks_past(&error) {
                    return Err(first.unwrap_or(error));
                }
                request.passed.push(node.to_string());
                first.get_or_insert(error);
                // One budget per call: a node that timed out may have spent it already.
                if Instant::now() >= deadline {
                    break;
                }
                match next(&request) {
                    Some(after) => node = after,
                    None => break,
                }
            }
            return Err(first.expect("a node was asked"));
        }
    }

    /// `checked` hears once the start has a place here and goes on to the lease.
    async fn spawn_local(
        self: &Arc<Self>,
        request: SpawnRequest,
        caller: Identity,
        caller_principal: Option<PeerPrincipal>,
        checked: Option<tokio::sync::oneshot::Sender<()>>,
    ) -> Result<Placed, Refused> {
        let refuse = |refusal: SpawnRefusal| (refusal, String::new());
        if !self.accepting_work() {
            return Err(refuse(SpawnRefusal::Leaving));
        }
        let kind = self.kinds.read().get(&request.kind).cloned().ok_or(refuse(SpawnRefusal::UnknownKind))?;
        let system = self.system.upgrade().ok_or(refuse(SpawnRefusal::Leaving))?;
        if !request.placement.required_principals.is_empty() {
            self.verify_placement_principals(Some(&request.kind), &request.placement).await;
        }
        let incarnation = self.engine.local.identity.incarnation;
        let route = |endpoints| Route { incarnation, epoch: 0, protocol: kind.protocol, endpoints };
        let placed = |u: &Unique| Placed { route: route(u.endpoints.to_arc()), epoch: u.epoch, started: false };

        if request.lookup_only {
            let Some(key) = request.key.as_deref() else {
                return Err(refuse(SpawnRefusal::NotFound));
            };
            if let Some(existing) = kind.state.unique.lock().get(key).filter(|u| u.live()) {
                return Ok(placed(existing));
            }
            if kind.leased
                && let Some(authority) = &self.ownership
                && let Ok(snap) = timeout(self.operation_timeout, authority.inspect(&lease_of(&kind.name, key))).await
                && let Ok(snap) = snap
                && let Some(holder) = snap.holder
                && holder != self.local_node()
            {
                return Err((SpawnRefusal::Held, holder));
            }
            return Err(refuse(SpawnRefusal::NotFound));
        }

        let slot = request.key.as_deref().map(|key| (kind.name.clone(), Arc::<str>::from(key)));
        let _taking = slot.as_ref().filter(|_| checked.is_some()).map(|slot| Taking::new(&self.taking, slot));
        let mut gate = match &slot {
            Some((k, key)) => Some(self.gate(k, key).lock().await),
            None => None,
        };
        let sweeps = self.sweeps_of(kind.leased);
        // One budget for waiting out an ending actor and a lease held elsewhere.
        let deadline = Instant::now() + self.operation_timeout;
        if let Some((slot_kind, slot_key)) = &slot {
            // A key still running here answers below; a new one would start where the cluster may not see it. At once,
            // so that the caller asks the next node: a lease this node cannot take would keep the key down too.
            let isolated = || Err((SpawnRefusal::Isolated, "this node cannot confirm it is still a member".into()));
            // An actor on its way out refuses what it is sent: wait for it to end, or for a supervised
            // one's next generation, then start the key again.
            // ponytail: a supervised generation's end wakes nothing here, so that case is seen up to HELD_RETRY late.
            loop {
                let ending = match kind.state.unique.lock().get(slot_key.as_ref()) {
                    Some(existing) if existing.live() => return Ok(placed(existing)),
                    // Being handed to its owner: a caller sent here past that owner, as to the holder, would start it
                    // here again and undo the move. It asks again; only this node's own respawn names nobody passed.
                    Some(existing) if existing.handing && !request.passed.is_empty() => {
                        return Err(refuse(SpawnRefusal::Held));
                    }
                    Some(existing) if existing.lifecycle.exit().is_none() => existing.lifecycle.clone(),
                    _ => break,
                };
                if self.isolated.load(Relaxed) {
                    return isolated();
                }
                if Instant::now() >= deadline {
                    return Err(refuse(SpawnRefusal::Held));
                }
                drop(gate.take());
                let _ = timeout_at((Instant::now() + HELD_RETRY).min(deadline), ending.join()).await;
                gate = Some(self.gate(slot_kind, slot_key).lock().await);
            }
            if self.isolated.load(Relaxed) {
                return isolated();
            }
            if kind.leased && self.ownership.as_ref().is_some_and(|a| !a.can_grant()) {
                return Err((SpawnRefusal::Isolated, "this node reaches no majority of the authority".into()));
            }
            // The caller may simply be ahead of this node's view, or have seen the owner this node picks crash, which
            // a node that never called it cannot see: look again, and try that owner, before refusing.
            // For a leased kind, the first of the order the caller did not pass. Otherwise the owner: nothing would keep
            // a key started past it on one node.
            let passed = if kind.leased { &request.passed[..] } else { &[] };
            let placed = || {
                let view = self.engine.membership.view();
                view.owner_past_arc(&request.kind, slot_key, &request.placement, passed)
            };
            let here = || placed().as_deref() == Some(self.local_node());
            if !here() {
                self.refresh().await;
                if let Some(owner) = placed().filter(|o| **o != *self.local_node()) {
                    // A dial that fails marks the owner unreachable, and the view moves on without it.
                    let _ = timeout_at(deadline, self.engine.incarnation_of(&owner)).await;
                }
                if !here() {
                    return Err(refuse(SpawnRefusal::NotOwner));
                }
            }
        }
        let reserve = |n: usize| (n < self.max_spawned).then_some(n + 1);
        self.spawned.try_update(Relaxed, Relaxed, reserve).map_err(|_| refuse(SpawnRefusal::Capacity))?;
        let handed = checked.is_some();
        if let Some(checked) = checked {
            let _ = checked.send(());
        }

        let lease: Option<Arc<str>> =
            slot.as_ref().filter(|_| kind.leased).map(|(kind, key)| Arc::from(lease_of(kind, key)));
        let built = async {
            let epoch = match (&self.ownership, &slot, &lease) {
                (Some(authority), Some(slot), Some(lease)) => {
                    // A holder that died without leaving keeps the lease for the authority's lock delay.
                    let acquired = loop {
                        let asked = Instant::now();
                        let acquired = match timeout_at(deadline, authority.acquire(lease)).await {
                            Ok(acquired) => acquired
                                .and_then(|epoch| self.hold(lease, epoch, asked, system.clock()).map(|f| (epoch, f))),
                            Err(_) => Err(OwnershipError::Unavailable("timed out".into())),
                        };
                        match acquired {
                            // Another node's: its caller asks it, or the next node, rather than wait here. A
                            // hand-off waits for the node handing the key on, and so does a start beside one: asked,
                            // that node would start the key again once it has let go. An earlier process of this
                            // node's lease runs out.
                            Err(OwnershipError::Held(Some(holder)))
                                if !handed && holder != self.local_node() && !self.taking.lock().contains_key(slot) =>
                            {
                                break Err(OwnershipError::Held(Some(holder)));
                            }
                            Err(OwnershipError::Held(_)) if Instant::now() + HELD_RETRY < deadline => {
                                // Others on this gate, the exit watcher that would release above all, must
                                // not wait out the lock delay with us. Someone may have started the key meanwhile.
                                gate = None;
                                sleep(HELD_RETRY).await;
                                gate = Some(self.gate(&slot.0, &slot.1).lock().await);
                                if let Some(existing) =
                                    kind.state.unique.lock().get(slot.1.as_ref()).filter(|u| u.live())
                                {
                                    return Err(Ok(placed(existing)));
                                }
                                // Left meanwhile: its hand-off missed this start, and a grant now would outlive
                                // its session with the authority.
                                if !self.accepting_work() {
                                    return Err(Err(refuse(SpawnRefusal::Leaving)));
                                }
                            }
                            acquired => break acquired,
                        }
                    };
                    Some(acquired.map_err(|e| match e {
                        OwnershipError::Held(holder) => Err((SpawnRefusal::Held, holder.unwrap_or_default())),
                        e => Err((SpawnRefusal::Ownership, e.to_string())),
                    })?)
                }
                _ => None,
            };
            let (epoch, fence) = epoch.unzip();
            let cluster = WeakCluster(Arc::downgrade(self));
            let context = SpawnContext {
                kind: request.kind.clone(),
                key: request.key.clone(),
                epoch,
                start: self.starts.fetch_add(1, Relaxed) + 1,
                caller,
                caller_principal,
                cluster,
            };
            match (kind.factory)(system, self.clone(), context, fence.clone(), request.args.clone()).await {
                Ok(spawned) => Ok((spawned, epoch, fence)),
                Err((refusal, detail)) => {
                    self.release(lease.as_deref(), epoch).await;
                    // Refused because this node is leaving: the key's next owner starts it.
                    let refusal = if self.accepting_work() { refusal } else { SpawnRefusal::Leaving };
                    Err(Err((refusal, detail)))
                }
            }
        };
        // The inner `Err(Ok(placed))` is a key someone else started while the lease was waited for.
        let (spawned, epoch, fence) = match built.await {
            Ok(built) => built,
            Err(placed) => {
                self.spawned.fetch_sub(1, Relaxed);
                return placed;
            }
        };

        // Every keyed actor, or this one's lease, may have been given up while it started, or the node isolated, which
        // sweeps no leased key: it would have been missed.
        let endpoints = Endpoints::from_vec(spawned.endpoints);
        let placement = if Arc::strong_count(&request.placement) == 1 {
            self.intern_placement(&request.placement)
        } else {
            request.placement
        };
        let swept = slot.as_ref().is_some_and(|(slot_kind, slot_key)| {
            let mut unique = kind.state.unique.lock();
            let lapsed = fence.as_ref().is_some_and(|f| !f.is_open());
            let swept = lapsed
                || self.sweeps_of(kind.leased) != sweeps
                || self.isolated.load(Relaxed)
                || !self.accepting_work();
            if !swept {
                // Started past the owner, or the view moved the key on while the lease was waited for and the pass
                // that would have moved it found nothing: callers would ask an owner this node's renewals keep out.
                if !self.owns(&self.engine.membership.view(), slot_kind, slot_key, &placement) {
                    self.rebalance.notify_one();
                }
                let entry = Unique {
                    endpoints: endpoints.clone(),
                    epoch,
                    lifecycle: spawned.lifecycle.clone(),
                    args: request.args,
                    placement,
                    handing: false,
                };
                kind.state.keys.fetch_add(1, Relaxed);
                kind.state.started[handed as usize].fetch_add(1, Relaxed);
                // An ended actor not yet cleared out.
                if unique.insert(slot_key.clone(), entry).is_some() {
                    kind.state.keys.fetch_sub(1, Relaxed);
                }
                self.wake(slot_kind, slot_key);
            }
            swept
        });
        if swept {
            spawned.lifecycle.stop();
        } else if let (Some(lease), Some(epoch)) = (&lease, epoch) {
            // Only a lease: a key without one starts wherever it is asked for, and each start would crowd the ring.
            self.events.record("acquired", lease.as_ref(), format!("epoch {epoch}"));
        }
        let flags = (if kind.leased { EXIT_LEASED } else { 0 }) | (if swept { EXIT_SWEPT } else { 0 });
        let route_endpoints = endpoints.to_arc();
        Arc::new(KeyedExit {
            inner: Arc::downgrade(self),
            lifecycle: spawned.lifecycle,
            endpoints,
            slot,
            lease,
            state: kind.state.clone(),
            fence,
            epoch,
            sweeps,
            flags: AtomicU8::new(flags),
        })
        .arm();
        if swept {
            // Cut off meanwhile: `Isolated`, so that the caller asks the next node.
            let refusal = if self.isolated.load(Relaxed) { SpawnRefusal::Isolated } else { SpawnRefusal::Ownership };
            return Err((refusal, "this node stopped its keyed actors during the start".into()));
        }
        Ok(Placed { route: route(route_endpoints), epoch, started: true })
    }

    fn kind_state(&self, kind: &str) -> Option<Arc<KindState>> {
        self.kinds.read().get(kind).map(|k| k.state.clone())
    }

    fn vacate_slot_locked(&self, kind: &str, key: &str, endpoint: u64, listed: bool, handed: bool) -> bool {
        let Some(state) = self.kind_state(kind) else {
            return !listed;
        };
        let mut unique = state.unique.lock();
        match unique.get(key) {
            None => !listed,
            // A newer actor in the slot re-acquired the same lock; releasing would unlock its key. Or the key is
            // being handed on, which releases it once the new owner has taken it on.
            Some(held) if held.endpoint() != endpoint || (held.handing && !handed) => false,
            Some(_) => {
                if unique.remove(key).is_some() {
                    state.keys.fetch_sub(1, Relaxed);
                    self.drain_progress.notify_waiters();
                }
                self.wake(kind, key);
                true
            }
        }
    }

    fn remove_lease(&self, lease: &str, epoch: u64) {
        self.leases.remove_if_epoch(lease, epoch);
    }

    /// Runs in a small fixed pool of tokio tasks to unregister endpoints, vacate slots, and release leases for exited
    /// spawned actors without stalling actor worker threads or spawning a task per live actor.
    pub(crate) async fn exit_worker_loop(self: Arc<Self>) {
        let mut batch = Vec::with_capacity(64);
        loop {
            batch.clear();
            {
                let mut q = self.exits.lock();
                let n = q.len().min(64);
                batch.extend(q.drain(..n));
                if !q.is_empty() {
                    self.exit_notify.notify_one();
                }
            }
            if batch.is_empty() {
                let notified = self.exit_notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                let has_work = {
                    let mut q = self.exits.lock();
                    let n = q.len().min(64);
                    batch.extend(q.drain(..n));
                    if !q.is_empty() {
                        self.exit_notify.notify_one();
                    }
                    !batch.is_empty()
                };
                if !has_work {
                    notified.await;
                    continue;
                }
            }
            for (job, exit) in batch.drain(..) {
                self.finish_exit(&job, exit).await;
            }
        }
    }

    async fn finish_exit(self: &Arc<Self>, job: &KeyedExit, exit: axon::Exit) {
        for &(ep, _, _) in job.endpoints.as_slice() {
            self.engine.unregister(ep);
        }
        let flags = job.flags.load(Relaxed);
        let leased = flags & EXIT_LEASED != 0;
        let swept = flags & EXIT_SWEPT != 0;
        let endpoint = job.endpoints.first_id();
        let lapsed = !swept && job.fence.as_ref().is_some_and(|f| !f.is_open());
        let own_fault = exit.reason.is_own_failure();
        if job.slot.is_some() && own_fault {
            self.counters.keyed_failed.fetch_add(1, Relaxed);
        }
        let Some((kind, key)) = &job.slot else {
            self.spawned.fetch_sub(1, Relaxed);
            return;
        };
        let record_end = |moved: bool| {
            if !swept {
                let why = if own_fault {
                    "failed"
                } else if lapsed {
                    "lease_lost"
                } else if self.sweeps_of(leased) != job.sweeps {
                    "isolated"
                } else if moved {
                    "moved"
                } else {
                    "stopped"
                };
                let why = KEYED_ENDS.iter().position(|w| *w == why).expect("a name in KEYED_ENDS");
                job.state.ended[why].fetch_add(1, Relaxed);
            }
        };
        // Fast path: uncontended gate combines the `moved` check and slot removal under a single per-kind lock.
        if let Ok(gate) = self.gate(kind, key).clone().try_lock_owned() {
            let (moved, release) = {
                let mut unique = job.state.unique.lock();
                match unique.get(key.as_ref()) {
                    None => (true, swept),
                    Some(held) if held.endpoint() != endpoint => (false, false),
                    Some(held) if held.handing => (true, false),
                    Some(_) => {
                        if unique.remove(key.as_ref()).is_some() {
                            job.state.keys.fetch_sub(1, Relaxed);
                            self.drain_progress.notify_waiters();
                        }
                        self.wake(kind, key);
                        (false, true)
                    }
                }
            };
            record_end(moved);
            self.spawned.fetch_sub(1, Relaxed);
            if !release {
                drop(gate);
                return;
            }
            if let (Some(authority), Some(epoch)) = (&self.ownership, job.epoch) {
                if let Ok(under_way) = self.releasing.clone().try_read_owned() {
                    let lease = job.lease.clone().unwrap_or_else(|| Arc::from(lease_of(kind, key)));
                    self.remove_lease(&lease, epoch);
                    let (authority, patience, inner) = (authority.clone(), self.operation_timeout, self.clone());
                    let mut release_fut = Box::pin(async move {
                        let mut call = authority.release(&lease, epoch);
                        let immediate = std::future::poll_fn(|cx| Poll::Ready(call.as_mut().poll(cx))).await;
                        if immediate.is_pending() {
                            // Return Pending once so the caller spawns this future before arming the timeout.
                            let mut yielded = false;
                            std::future::poll_fn(|_| {
                                if yielded {
                                    Poll::Ready(())
                                } else {
                                    yielded = true;
                                    Poll::Pending
                                }
                            })
                            .await;
                            let _ = timeout(patience, call).await;
                        }
                        drop(under_way);
                        drop(gate);
                        if lapsed {
                            inner.restart_eager([lease.to_string()]);
                        }
                    });
                    if std::future::poll_fn(|cx| Poll::Ready(release_fut.as_mut().poll(cx))).await.is_pending() {
                        self.engine.tokio.spawn(release_fut);
                    }
                    return;
                }
                let (inner, kind, key) = (self.clone(), kind.clone(), key.clone());
                self.engine.tokio.spawn(async move {
                    let lease = lease_of(&kind, &key);
                    inner.release(Some(&lease), Some(epoch)).await;
                    drop(gate);
                    if lapsed {
                        inner.restart_eager([lease]);
                    }
                });
                return;
            }
            drop(gate);
            if lapsed {
                self.restart_eager([lease_of(kind, key)]);
            }
            return;
        }
        // Contended gate: record `ended` and run async `vacate` on its own task so this worker stays unblocked.
        if !swept {
            let moved = match job.state.unique.lock().get(key.as_ref()) {
                Some(held) if held.endpoint() == endpoint => held.handing,
                Some(_) => false,
                None => true,
            };
            record_end(moved);
        }
        self.spawned.fetch_sub(1, Relaxed);
        let (inner, kind, key, epoch) = (self.clone(), kind.clone(), key.clone(), job.epoch);
        self.engine.tokio.spawn(async move {
            if inner.vacate(&kind, &key, endpoint, epoch, !swept, false).await && lapsed {
                inner.restart_eager([lease_of(&kind, &key)]);
            }
        });
    }

    /// Frees the slot and the lease of a keyed actor that has ended, once: a move and the exit watcher both call it.
    /// `listed` says whether the actor ever held the slot, `handed` that the hand-off that marked it calls. Returns
    /// whether it released the lease.
    async fn vacate(
        &self,
        kind: &str,
        key: &str,
        endpoint: u64,
        epoch: Option<u64>,
        listed: bool,
        handed: bool,
    ) -> bool {
        let _gate = self.gate(kind, key).lock().await;
        let release = self.vacate_slot_locked(kind, key, endpoint, listed, handed);
        if release {
            self.release(Some(&lease_of(kind, key)), epoch).await;
        }
        release
    }

    /// Wakes the watches held here on `(kind, key)`.
    fn wake(&self, kind: &str, key: &str) {
        if self.watch_count.load(SeqCst) == 0 {
            return;
        }
        if let Some(watches) = self.watches.lock().get(kind).and_then(|m| m.get(key)) {
            watches.notify_waiters();
        }
    }

    /// The endpoint (0 for none) and epoch of the actor this node runs for `slot`, once its endpoint is not `seen`,
    /// or when `hold` has passed. An actor on its way out, its lease lost or its key moving, runs nothing for it.
    async fn watch_slot(&self, slot: &(String, String), seen: u64, hold: Duration) -> (u64, Option<u64>) {
        let deadline = Instant::now() + hold;
        let wake = {
            let mut watches = self.watches.lock();
            self.watch_count.fetch_add(1, SeqCst);
            watches
                .entry(Arc::from(slot.0.as_str()))
                .or_default()
                .entry(Arc::from(slot.1.as_str()))
                .or_default()
                .clone()
        };
        let lease = lease_of(&slot.0, &slot.1);
        let now = loop {
            let mut changed = std::pin::pin!(wake.notified());
            changed.as_mut().enable();
            // The slot before the lease: `lose` gives the lease up before it stops the actor.
            let now = self.kind_state(&slot.0).and_then(|s| {
                s.unique.lock().get(slot.1.as_str()).filter(|u| u.live()).map(|u| (u.endpoint(), u.epoch))
            });
            // Past its deadline a lease is lost, whether or not a late renew loop has taken it out yet.
            let held = self.leases.get_if_valid(&lease, Instant::now());
            let now = now.filter(|(_, epoch)| epoch.is_none() || *epoch == held).unwrap_or((0, None));
            if now.0 != seen || timeout_at(deadline, changed).await.is_err() {
                break now;
            }
        };
        // The map and this watch hold it, and no other: it is the key's last watch here.
        let mut watches = self.watches.lock();
        if Arc::strong_count(&wake) == 2
            && let Some(keys) = watches.get_mut(slot.0.as_str())
        {
            keys.remove(slot.1.as_str());
            if keys.is_empty() {
                watches.remove(slot.0.as_str());
            }
        }
        self.watch_count.fetch_sub(1, SeqCst);
        now
    }

    /// The fence of `lease` at `epoch`, which the authority just granted to an acquire sent at `asked`.
    fn hold(&self, lease: &Arc<str>, epoch: u64, asked: Instant, clock: &axon::Clock) -> Result<Fence, OwnershipError> {
        let fence = self.leases.hold(lease, epoch, asked, self.lease_grace, clock)?;
        self.renew_soon(asked);
        Ok(fence)
    }

    /// A lease granted to an ask sent at `asked` stops `lease_grace` after it, and the renew loop's next tick can be
    /// an interval away. When that tick could leave the key less than an interval of its grace, as after a grant that
    /// answered late, the loop renews at the key's deadline less an interval instead (spaced as `renew_loop` says),
    /// unless a tick comes first: one renewal more, which covers every key granted before it is sent, and tried again
    /// while it fails, until the latest deadline of the grants it covers.
    pub(crate) fn renew_soon(&self, asked: Instant) {
        let granted = Instant::now();
        let until = asked + self.lease_grace;
        let by = until.checked_sub(self.lease_renew).unwrap_or(granted);
        if by >= granted + self.lease_renew {
            return;
        }
        // Not at the grant's own instant: `renew_ok` extends only keys granted before the renewal was sent.
        self.renew_early((by.max(granted + Duration::from_millis(1)), granted, until));
        self.lease_wake.notify_one();
    }

    /// Asks the renew loop for an early renewal `(at, last, until)` (as `renew_by`), merged with any asked already.
    fn renew_early(&self, early: (Instant, Instant, Instant)) {
        let (at, last, until) = early;
        let mut soon = self.renew_by.lock();
        *soon = Some(soon.map_or(early, |(a, l, u)| (a.min(at), l.max(last), u.max(until))));
    }

    async fn release(&self, lease: Option<&str>, epoch: Option<u64>) {
        if let (Some(authority), Some(lease), Some(epoch)) = (&self.ownership, lease, epoch) {
            // Taken while the map still lists the lease, so `release_all` finds it in one or the other, whenever a
            // caller cut short (as a leave out of time cuts its hand-offs) stops here.
            let under_way = self.releasing.clone().read_owned().await;
            self.remove_lease(lease, epoch);
            // In a task of its own, which such a cut does not reach. The key's next owner waits for it.
            let (authority, lease, patience) = (authority.clone(), lease.to_owned(), self.operation_timeout);
            let release = async move {
                let _ = timeout(patience, authority.release(&lease, epoch)).await;
                drop(under_way);
            };
            let _ = tokio::spawn(release).await;
        }
    }

    async fn request_spawn(self: &Arc<Self>, node: Arc<str>, request: &SpawnRequest) -> Result<Placed, ClusterError> {
        if *node != *self.local_node() {
            let (incarnation, body) = self.call_spawn(node, SPAWN, request).await?;
            let placed = Placed::decode(incarnation, body);
            return placed.ok_or_else(|| self.refused(SpawnRefusal::Failed, "malformed spawn reply".into()));
        }
        self.counters.spawn_requests.fetch_add(1, Relaxed);
        // Fast path: an already-live local keyed actor needs no gate, no clone, and no detached task.
        if let Some(key) = &request.key {
            if !self.accepting_work() || self.system.upgrade().is_none() {
                return Err(self.refused(SpawnRefusal::Leaving, String::new()));
            }
            let Some((protocol, leased, state)) =
                self.kinds.read().get(&request.kind).map(|k| (k.protocol, k.leased, k.state.clone()))
            else {
                return Err(self.refused(SpawnRefusal::UnknownKind, String::new()));
            };
            let placed = state.unique.lock().get(key.as_str()).filter(|u| u.live()).map(|u| Placed {
                route: Route {
                    incarnation: self.engine.local.identity.incarnation,
                    epoch: 0,
                    protocol,
                    endpoints: u.endpoints.to_arc(),
                },
                epoch: u.epoch,
                started: false,
            });
            if let Some(placed) = placed {
                return Ok(placed);
            }
            if request.lookup_only {
                if leased
                    && let Some(authority) = &self.ownership
                    && let Ok(Ok(snap)) =
                        timeout(self.operation_timeout, authority.inspect(&lease_of(&request.kind, key))).await
                    && let Some(holder) = snap.holder
                    && holder != self.local_node()
                {
                    return Err(self.refused(SpawnRefusal::Held, holder));
                }
                return Err(ClusterError::Spawn(SpawnRefusal::NotFound, String::new()));
            }
        }
        // A caller that gives up must not leave a start half done, with its reservation, lease and slot.
        let (inner, caller, request) = (self.clone(), self.engine.local.identity.clone(), request.clone());
        let caller_principal = self.engine.membership.view().principal(&caller.node_id).cloned();
        let start = tokio::spawn(async move { inner.spawn_local(request, caller, caller_principal, None).await });
        let placed = start.await.unwrap_or_else(|failed| {
            // The panic's own message: the JoinError's text names a task id that is global to the process.
            let panic = failed.try_into_panic().ok().map(Panic::from);
            let said = panic.as_ref().and_then(Panic::message).unwrap_or("the start panicked or its runtime stopped");
            Err((SpawnRefusal::Failed, said.to_owned()))
        });
        placed.map_err(|(refusal, detail)| self.refused(refusal, detail))
    }

    /// `request` sent to `node`'s `SPAWN` or `HANDOFF`: the incarnation asked and the answer. A hand-off is answered
    /// once its start has a place there, before it waits for the lease.
    async fn call_spawn(
        self: &Arc<Self>,
        node: Arc<str>,
        endpoint: u64,
        request: &SpawnRequest,
    ) -> Result<(u128, Bytes), ClusterError> {
        self.counters.spawn_requests.fetch_add(1, Relaxed);
        let (incarnation, answer) = self.engine.ask(node, endpoint, request.encode()).await?;
        let body = decode_result(answer.unwrap_or_default());
        Ok((incarnation, body.map_err(|(code, detail)| self.refused(SpawnRefusal::from_code(code), detail))?))
    }

    fn refused(&self, refusal: SpawnRefusal, detail: String) -> ClusterError {
        self.counters.spawn_refused.fetch_add(1, Relaxed);
        ClusterError::Spawn(refusal, detail)
    }

    async fn load_of(self: &Arc<Self>, node: &Arc<str>) -> Result<u64, ClusterError> {
        let mut answer = self.engine.ask(node.clone(), LOAD, Bytes::new()).await?.1.unwrap_or_default();
        answer.try_get_u64().map_err(|_| ClusterError::Control("malformed load reply".into()))
    }

    async fn choose(self: &Arc<Self>, kind: &str, placement: &Placement) -> Result<Arc<str>, ClusterError> {
        let view = self.engine.membership.view();
        let nodes: Vec<Arc<str>> =
            placement.candidates(&view, kind).iter().map(|m| m.record.id.as_str().into()).collect();
        if nodes.is_empty() {
            return Err(ClusterError::NoCandidate);
        }
        if let Strategy::Nearest { slack } = placement.strategy {
            let measured: Vec<(Duration, &Arc<str>)> =
                nodes.iter().filter_map(|n| self.engine.round_trip(n).map(|rtt| (rtt, n))).collect();
            if let Some(&(min_rtt, _)) = measured.iter().min_by_key(|(rtt, _)| *rtt) {
                let cutoff = min_rtt.saturating_add(slack);
                let near: Vec<&Arc<str>> =
                    measured.into_iter().filter(|(rtt, _)| *rtt <= cutoff).map(|(_, n)| n).collect();
                let pick = random_u64() as usize % near.len();
                return Ok(near[pick].clone());
            }
        }
        if let Strategy::RendezvousTopK { k } = placement.strategy {
            let ranked = crate::placement::order_arcs_with(kind, self.local_node(), &nodes);
            let top = k.max(1).min(ranked.len());
            let pick = self.spread.fetch_add(1, Relaxed) % top;
            return Ok(ranked[pick].clone());
        }
        let pick = match placement.strategy {
            Strategy::Spread => self.spread.fetch_add(1, Relaxed),
            _ => random_u64() as usize,
        } % nodes.len();
        if placement.strategy != Strategy::LeastLoaded || nodes.len() == 1 {
            return Ok(nodes[pick].clone());
        }
        let other = (pick + 1 + random_u64() as usize % (nodes.len() - 1)) % nodes.len();
        let (a, b) = tokio::join!(self.load_of(&nodes[pick]), self.load_of(&nodes[other]));
        match (a, b) {
            (Ok(a), Ok(b)) => Ok(nodes[if b < a { other } else { pick }].clone()),
            (Err(_), Ok(_)) => Ok(nodes[other].clone()),
            (Ok(_), _) => Ok(nodes[pick].clone()),
            (Err(error), Err(_)) => Err(error),
        }
    }

    /// Records and counts a hand-off of `subject` the owner took on (`moved`) or did not.
    fn count_handoff(&self, moved: bool, subject: &str, detail: String) {
        let (counter, kind) = if moved {
            (&self.counters.handoffs, "handed_off")
        } else {
            (&self.counters.handoffs_failed, "handoff_failed")
        };
        self.events.record(kind, subject, detail);
        counter.fetch_add(1, Relaxed);
    }

    /// Asks the current owner to run a keyed actor that has ended here, and then releases its lease. The lease is held
    /// until the owner has taken the request on, looked up again after each refusal, or `operation_timeout` passed:
    /// should this node crash meanwhile, the key is still listed as its, for an eager kind's survivors to restart. The
    /// owner's start waits out the lease meanwhile, as it would a crashed holder's.
    async fn respawn(self: &Arc<Self>, slot: (Arc<str>, Arc<str>), entry: Unique) {
        let (mut until, mut asked) = (None, None);
        loop {
            // Taken before the owner is picked, and given back between tries: a big join queues here, and the view
            // may move on meanwhile.
            let turn = self.respawns.acquire().await.expect("never closed");
            let Some(owner) = self.owner(&slot.0, &slot.1, &entry.placement) else { break };
            let deadline = *until.get_or_insert_with(|| Instant::now() + self.operation_timeout);
            let request =
                SpawnRequest::new(&slot.0, Some(slot.1.to_string()), entry.placement.clone(), entry.args.clone());
            let taken = if *owner != *self.local_node() {
                self.call_spawn(owner.clone(), HANDOFF, &request).await.map(drop)
            } else if self.accepting_work() {
                // Back here: started from this node's own hold, and the slot's new actor keeps the lease.
                self.request_spawn(owner.clone(), &request).await.map(drop)
            } else {
                // Leaving, with a view that still has this node as the owner: wait for the view to move on.
                Err(ClusterError::Spawn(SpawnRefusal::Leaving, String::new()))
            };
            let again = taken.as_ref().is_err_and(|e| matches!(e.retry(), Retry::Later | Retry::Resolve));
            if !again || Instant::now() + HELD_RETRY >= deadline {
                asked = Some((owner, taken.is_ok()));
                break;
            }
            drop(turn);
            sleep(HELD_RETRY).await;
        }
        let (subject, moved) = (lease_of(&slot.0, &slot.1), asked.as_ref().is_some_and(|(_, moved)| *moved));
        // Before the release, which a leave out of time cuts short: the owner's answer stands either way.
        if let Some((owner, _)) = &asked {
            self.count_handoff(moved, subject.as_str(), format!("to {owner}{}", epoch_suffix(entry.epoch)));
        }
        self.vacate(&slot.0, &slot.1, entry.endpoint(), entry.epoch, true, true).await;
        // An eager key stays due here, taken or not, until `restart_due` finds it running or held by a node it
        // reaches, or gives up: once released, only the owner's memory names it, which its crash loses, and its
        // start gives up on a release that lands after it stopped waiting. A lazy key no node took waits for a
        // caller.
        self.restart_eager([subject]);
    }

    /// Make-before-break migration for unleased kinds configured with [`HandoffMode::WarmBeforeCutover`].
    /// Starts and warms the replacement actor on the new owner via `SPAWN` BEFORE draining the local actor.
    /// If warming fails during a live rebalance (`on_drain == false`), restores `entry.handing = false` so the
    /// local actor stays live; during a drain (`on_drain == true`), falls back to draining and vacating locally.
    async fn hand_off_warm(
        self: &Arc<Self>,
        slot: (Arc<str>, Arc<str>),
        entry: Unique,
        on_drain: bool,
        timeout_budget: Duration,
    ) -> bool {
        let (mut until, mut asked) = (None, None);
        loop {
            let turn = self.respawns.acquire().await.expect("never closed");
            let Some(owner) = self.owner(&slot.0, &slot.1, &entry.placement) else { break };
            if *owner == *self.local_node() {
                if self.accepting_work() {
                    // Ownership returned here while waiting: keep running locally.
                    if let Some(state) = self.kind_state(&slot.0)
                        && let Some(held) = state.unique.lock().get_mut(slot.1.as_ref())
                        && held.endpoint() == entry.endpoint()
                    {
                        held.handing = false;
                    }
                    return true;
                }
                let deadline = *until.get_or_insert_with(|| Instant::now() + timeout_budget);
                if Instant::now() + HELD_RETRY >= deadline {
                    break;
                }
                drop(turn);
                sleep(HELD_RETRY).await;
                continue;
            }
            let deadline = *until.get_or_insert_with(|| Instant::now() + timeout_budget);
            let request =
                SpawnRequest::new(&slot.0, Some(slot.1.to_string()), entry.placement.clone(), entry.args.clone());
            // Use SPAWN (not early-reply HANDOFF) so the replacement actor is fully started and ready before cutover.
            let warmed = self.call_spawn(owner.clone(), SPAWN, &request).await.map(drop);
            let again = warmed.as_ref().is_err_and(|e| matches!(e.retry(), Retry::Later | Retry::Resolve));
            if !again || Instant::now() + HELD_RETRY >= deadline {
                asked = Some((owner, warmed.is_ok()));
                break;
            }
            drop(turn);
            sleep(HELD_RETRY).await;
        }
        let subject = lease_of(&slot.0, &slot.1);
        let moved = asked.as_ref().is_some_and(|(_, ok)| *ok);
        if let Some((owner, _)) = &asked {
            self.count_handoff(moved, subject.as_str(), format!("warm to {owner}"));
        }
        if !moved && !on_drain {
            if let Some(state) = self.kind_state(&slot.0)
                && let Some(held) = state.unique.lock().get_mut(slot.1.as_ref())
                && held.endpoint() == entry.endpoint()
            {
                held.handing = false;
            }
            return false;
        }
        entry.lifecycle.drain(None);
        if timeout(timeout_budget, entry.lifecycle.join()).await.is_err() {
            entry.lifecycle.stop();
            entry.lifecycle.join().await;
        }
        self.vacate(&slot.0, &slot.1, entry.endpoint(), entry.epoch, true, true).await;
        moved
    }

    /// A leave hands each key on as soon as its actor has ended, side by side, as a rebalance does: its lease is held
    /// until then, so waiting for the slowest drain would keep the others' keys down. The eager keys still to start
    /// again here go to their owners too.
    pub(crate) fn hand_off(self: &Arc<Self>) {
        let kinds: Vec<Arc<Kind>> = self.kinds.read().values().cloned().collect();
        {
            let mut handing = self.handoff.lock();
            for kind in &kinds {
                let mut unique = kind.state.unique.lock();
                for (key, entry) in unique.iter_mut() {
                    if entry.handing {
                        continue;
                    }
                    entry.handing = true;
                    let (inner, slot, entry) = (self.clone(), (kind.name.clone(), key.clone()), entry.clone());
                    let guard = InFlightHandoff::enter(inner.clone());
                    handing.spawn(async move {
                        let _guard = guard;
                        entry.lifecycle.join().await;
                        inner.respawn(slot, entry).await;
                    });
                }
            }
        }
        self.restart_eager([]);
    }

    /// Cooperatively drains and hands off every locally hosted keyed actor not already handing off.
    /// Honors [`HandoffMode::WarmBeforeCutover`] (warms the replacement before draining the local actor)
    /// and [`HandoffMode::StopBeforeStart`] (drains local actor first, then hands off and vacates).
    pub(crate) fn hand_off_draining(self: &Arc<Self>, handoff_timeout: Duration) {
        let kinds: Vec<Arc<Kind>> = self.kinds.read().values().cloned().collect();
        {
            let mut handing = self.handoff.lock();
            while handing.try_join_next().is_some() {}
            for kind in &kinds {
                let mode = kind.handoff;
                let mut unique = kind.state.unique.lock();
                for (key, entry) in unique.iter_mut() {
                    if entry.handing {
                        continue;
                    }
                    entry.handing = true;
                    let (inner, slot, entry) = (self.clone(), (kind.name.clone(), key.clone()), entry.clone());
                    let guard = InFlightHandoff::enter(inner.clone());
                    handing.spawn(async move {
                        let _guard = guard;
                        match mode {
                            HandoffMode::WarmBeforeCutover => {
                                inner.hand_off_warm(slot, entry, true, handoff_timeout).await;
                            }
                            HandoffMode::StopBeforeStart => {
                                entry.lifecycle.drain(None);
                                if timeout(handoff_timeout, entry.lifecycle.join()).await.is_err() {
                                    entry.lifecycle.stop();
                                    entry.lifecycle.join().await;
                                }
                                if !inner.engine.is_closed() {
                                    inner.respawn(slot, entry).await;
                                }
                            }
                        }
                    });
                }
            }
        }
        self.restart_eager([]);
    }

    /// Closes fences and releases every standalone lease acquired via `Cluster::leases()`.
    pub(crate) async fn release_standalone_leases(self: &Arc<Self>) {
        let held = self.leases.take_standalone();
        if held.is_empty() {
            return;
        }
        let Some(authority) = self.ownership.clone() else { return };
        let patience = self.operation_timeout;
        let mut releases = JoinSet::new();
        for (name, epoch) in held {
            let (authority, releasing) = (authority.clone(), self.releasing.clone());
            releases.spawn(async move {
                let _under_way = releasing.read_owned().await;
                let _ = timeout(patience, authority.release(&name, epoch)).await;
            });
        }
        releases.join_all().await;
        self.drain_progress.notify_waiters();
    }

    /// Number of keyed actors currently hosted on this node across all registered kinds.
    pub(crate) fn hosted_key_count(&self) -> usize {
        self.kinds.read().values().map(|k| k.state.keys.load(Relaxed)).sum()
    }

    /// Releases every lease still held: those of hand-offs a leave cut short, with their fences shut. Returns once the
    /// releases already under way have ended too, so the authority closes after every one.
    pub(crate) async fn release_all(self: &Arc<Self>) {
        let held = self.leases.snapshot_epochs();
        let mut releases = JoinSet::new();
        for (name, epoch) in held {
            let inner = self.clone();
            releases.spawn(async move { inner.release(Some(&name), Some(epoch)).await });
        }
        releases.join_all().await;
        drop(self.releasing.write().await);
    }

    /// How long a key due here is tried from its first try, and the sweep of lapsed leases asks after its first answer.
    fn eager_patience(&self) -> Duration {
        EAGER_PATIENCE + self.ownership.as_ref().and_then(|a| a.hold()).unwrap_or(EAGER_PATIENCE)
    }

    /// Places the keys due here, side by side under `respawns`, a round every `HELD_RETRY` until none is left, each
    /// until `EAGER_PATIENCE` and a lease from its first try. Ends while this node is isolated and open, keeping them
    /// for `rejoined`.
    async fn drain(self: Arc<Self>) {
        /// Clears `draining` when the drain ends some other way than through the map's lock: a panic or an abort.
        struct Out<'a>(&'a Inner, bool);
        impl Drop for Out<'_> {
            fn drop(&mut self) {
                if self.1 {
                    self.0.eager.lock().draining = false;
                }
            }
        }
        let mut out = Out(&self, true);
        let patience = self.eager_patience();
        loop {
            let now = Instant::now();
            let round: Vec<_> = {
                let mut waiting = self.eager.lock();
                waiting.keys.retain(|_, due| due.until.is_none_or(|until| now < until));
                let isolated = self.isolated.load(Relaxed) && self.accepting_work();
                if waiting.keys.is_empty() || isolated || self.engine.is_closed() {
                    waiting.draining = false;
                    out.1 = false;
                    return;
                }
                let due = waiting.keys.iter_mut();
                due.map(|(name, due)| {
                    due.until.get_or_insert(now + patience);
                    (name.clone(), due.why.clone(), due.listed, due.seq)
                })
                .collect()
            };
            let mut starts = JoinSet::new();
            for (name, why, listed, seq) in round {
                let this = self.clone();
                starts.spawn(async move { (this.restart_due(&name, &why, listed).await, name, seq) });
            }
            let mut done = Vec::new();
            while let Some(placed) = starts.join_next().await {
                // A panic is its key's alone: it stays due.
                done.extend(placed.ok().filter(|(keep, ..)| !keep));
            }
            let ended = {
                let mut waiting = self.eager.lock();
                for (_, name, seq) in done {
                    if waiting.keys.get(&name).is_some_and(|due| due.seq == seq) {
                        waiting.keys.remove(&name);
                    }
                }
                waiting.draining = !waiting.keys.is_empty();
                !waiting.draining
            };
            if ended {
                out.1 = false;
                return;
            }
            sleep(HELD_RETRY).await;
        }
    }

    /// One try at a key due here. Returns whether it stays due: refused for now, or held by a node this one cannot
    /// reach while `listed`. A key another node holds runs there; a lapsed lease someone took again is theirs.
    async fn restart_due(self: &Arc<Self>, name: &str, why: &str, listed: bool) -> bool {
        let Some((kind, key)) = slot_of(name) else { return false };
        let Some((args, placement, state)) =
            self.kinds.read().get(kind).and_then(|k| k.eager.clone().map(|(a, p)| (a, p, k.state.clone())))
        else {
            return false;
        };
        if state.unique.lock().get(key).is_some_and(|u| u.live() && !u.handing) {
            return false;
        }
        let _turn = self.respawns.acquire().await.expect("never closed");
        let later = |e: &ClusterError| matches!(e.retry(), Retry::Later | Retry::Resolve);
        let leaving = !self.accepting_work();
        let owner = leaving.then(|| self.owner(kind, key, &placement)).flatten();
        let request = SpawnRequest::new(kind, Some(key.to_owned()), placement, args);
        // Leaving: the owner takes the key on and keeps at its start, which may outlast the leave.
        if let Some(owner) = owner.filter(|o| **o != *self.local_node()) {
            return self.call_spawn(owner, HANDOFF, &request).await.is_err_and(|e| later(&e));
        }
        // `Resolve`: the owner's view differs from this one's, and the next round asks the owner again.
        match self.place_keyed(request, None, Follow::No).await {
            Ok((node, placed)) if placed.started => {
                let epoch = epoch_suffix(placed.epoch);
                self.events.record("eager_restart", name, format!("on {node} for {why}{epoch}"));
                false
            }
            // Found running: started by a caller, or by another node's restart, which recorded it.
            Ok(_) => false,
            Err(ClusterError::Spawn(SpawnRefusal::Held, holder)) => {
                let view = self.engine.membership.view();
                let reachable = holder != self.local_node() && view.get(&holder).is_some_and(|m| m.reachable);
                listed && !reachable
            }
            Err(e) => later(&e),
        }
    }

    /// Posts questions for the eager asker: about each of `nodes`, for `ASK_PATIENCE` from now, and with `arm` the
    /// sweep of lapsed leases. One about this node itself is asked as long as a key is tried, past the acceptors' wait:
    /// the sweep would start only those of its keys this node owns.
    fn ask_about(&self, nodes: impl IntoIterator<Item = String>, arm: bool) {
        let now = Instant::now();
        let within = |node: &str| now + if node == self.local_node() { self.eager_patience() } else { ASK_PATIENCE };
        let mut asking = self.asking.lock();
        asking.nodes.extend(nodes.into_iter().map(|node| {
            let deadline = within(&node);
            (node, deadline)
        }));
        asking.arm |= arm;
        drop(asking);
        self.eager_posted.notify_one();
    }

    /// Makes due the keys of `held` that are this node's to start: every one with `all` (its own, which its view may
    /// not place on it yet), else those it owns in its view.
    fn feed(self: &Arc<Self>, held: Vec<String>, why: &str, listed: bool, all: bool) {
        let (view, kinds) = (self.engine.membership.view(), self.kinds.read());
        let mine = |name: &String| {
            all || slot_of(name).is_some_and(|(kind, key)| {
                let eager = kinds.get(kind).and_then(|k| k.eager.as_ref());
                eager.is_some_and(|(_, placement)| self.owns(&view, kind, key, placement))
            })
        };
        let held: Vec<_> = held.into_iter().filter(mine).collect();
        drop(kinds);
        self.due(held, why, listed);
    }

    /// Asks the authority which keys of the eager kinds are due here, side by side: about each node posted, until it
    /// answers or its deadline passes, which arms the sweep (the node's leases have run out by then); and, while the
    /// sweep is armed, about lapsed leases, until the first answer and then every `LAPSED_EVERY` until `EAGER_PATIENCE`
    /// and a lease past it. Feeds nothing while this node is leaving.
    pub(crate) async fn eager_loop(self: Arc<Self>) {
        let authority = self.ownership.clone().expect("started with an authority");
        let patience = self.eager_patience();
        // While armed: when it is next asked, its first answer since it was armed, and the pause after no answer.
        let mut sweep: Option<(Instant, Option<Instant>, Duration)> = None;
        // Each ask under way, by task: the node asked about, or `None` for the sweep.
        let (mut asks, mut under_way) = (JoinSet::new(), Vec::<(tokio::task::Id, Option<String>)>::new());
        loop {
            // Leaving: nothing more is asked.
            let sweeping = under_way.iter().any(|(_, q)| q.is_none()) || !self.accepting_work();
            let wake = sweep.filter(|_| !sweeping).map(|(next, ..)| next);
            let woken = async {
                match wake {
                    Some(at) => sleep_until(at).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                () = self.eager_posted.notified() => {}
                () = woken => {}
                Some(done) = asks.join_next_with_id() => {
                    let (id, held): (_, Option<Vec<String>>) = match done {
                        Ok((id, held)) => (id, held),
                        Err(e) => (e.id(), None),
                    };
                    let Some(at) = under_way.iter().position(|(task, _)| *task == id) else { continue };
                    let open = self.accepting_work();
                    match (under_way.swap_remove(at).1, held) {
                        // Unanswered past its deadline: dropped below, which arms the sweep.
                        (Some(_), None) => {}
                        (Some(node), Some(held)) => {
                            self.asking.lock().nodes.remove(&node);
                            if open {
                                let own = node == self.local_node();
                                self.feed(held, &node, true, own);
                            }
                        }
                        (None, held) => {
                            let now = Instant::now();
                            if let Some((next, first, pause)) = &mut sweep {
                                if let Some(held) = held {
                                    first.get_or_insert(now);
                                    (*next, *pause) = (now + LAPSED_EVERY, HELD_RETRY);
                                    if open {
                                        self.feed(held, "a lapsed lease", false, false);
                                    }
                                } else {
                                    // Not answered yet: an authority that is down or still warming gets asked less
                                    // often.
                                    *next = now + if first.is_some() { LAPSED_EVERY } else { *pause };
                                    *pause = (*pause * 2).min(Duration::from_secs(1));
                                }
                            }
                            if sweep.is_some_and(|(_, first, _)| first.is_some_and(|f| now >= f + patience)) {
                                sweep = None;
                            }
                        }
                    }
                }
            }
            if self.engine.is_closed() {
                return;
            }
            let now = Instant::now();
            let asking = |node: &str| under_way.iter().any(|(_, q)| q.as_deref() == Some(node));
            let ask: Vec<_> = {
                let mut posted = self.asking.lock();
                let mut arm = std::mem::take(&mut posted.arm);
                posted.nodes.retain(|node, deadline| {
                    let keep = now < *deadline || asking(node);
                    arm |= !keep;
                    keep
                });
                if arm {
                    sweep = Some((now, None, HELD_RETRY));
                }
                posted.nodes.iter().filter(|(node, _)| !asking(node)).map(|(n, d)| (n.clone(), *d)).collect()
            };
            if !self.accepting_work() {
                continue;
            }
            for (node, deadline) in ask {
                let (this, authority, asked) = (self.clone(), authority.clone(), node.clone());
                let task = asks.spawn(async move {
                    let asking = async {
                        let mut pause = HELD_RETRY;
                        loop {
                            let eager = this.eager_kinds();
                            let held = authority.held_by(Holder::Node(&asked), &eager);
                            if let Ok(held) = held.expect("register refuses an eager kind it cannot list").await {
                                return held;
                            }
                            sleep(pause).await;
                            pause = (pause * 2).min(Duration::from_secs(1));
                        }
                    };
                    timeout_at(deadline, asking).await.ok()
                });
                under_way.push((task.id(), Some(node)));
            }
            if sweep.is_some_and(|(next, ..)| next <= now) && !under_way.iter().any(|(_, q)| q.is_none()) {
                let (this, authority) = (self.clone(), authority.clone());
                let task = asks.spawn(async move {
                    let eager = this.eager_kinds();
                    let held = authority.held_by(Holder::Lapsed, &eager);
                    let held = held.expect("register refuses an eager kind it cannot list");
                    timeout(LAPSED_EVERY, held).await.ok()?.ok()
                });
                under_way.push((task.id(), None));
            }
        }
    }

    /// The eager kinds registered here, sorted.
    fn eager_kinds(&self) -> Vec<String> {
        self.kinds.read().iter().filter(|(_, k)| k.eager.is_some()).map(|(n, _)| n.clone()).collect()
    }

    /// Drains keyed actors whose owner is now another node, then restarts them there, once the owner says it would
    /// take them (`takes_keys`): moved to an owner cut off from the authority, a key would stop. A key kept is looked
    /// at again every `operation_timeout`. Asks which keys of an eager kind a node gone from the view held, and, each
    /// time the eager kinds here change, those this node held before it started and those whose lease lapsed
    /// unreleased (`eager_loop`).
    pub(crate) async fn rebalance_loop(self: Arc<Self>) {
        let (mut last, mut eager_seen) = (self.engine.membership.view(), Vec::new());
        let mut kept = false;
        loop {
            if kept {
                let _ = timeout(self.operation_timeout, self.rebalance.notified()).await;
            } else {
                self.rebalance.notified().await;
            }
            sleep(self.rebalance_settle).await;
            let view = self.engine.membership.view();
            if self.engine.is_closed() {
                return;
            }
            // A kept key stays due across a pass skipped here.
            if !self.accepting_work() || view.stale.is_some() {
                continue;
            }
            kept = false;
            let eager = self.eager_kinds();
            if eager != eager_seen && !eager.is_empty() {
                self.ask_about([self.local_node().to_owned()], true);
            }
            eager_seen = eager;
            if !eager_seen.is_empty() {
                let here = |m: &crate::Member| view.get(&m.record.id).is_some_and(|n| n.reachable);
                let gone = last.members.iter().filter(|m| m.reachable && m.record.id != self.local_node() && !here(m));
                let gone: Vec<_> = gone.map(|m| m.record.id.clone()).collect();
                if !gone.is_empty() {
                    self.ask_about(gone, false);
                }
            }
            last = view.clone();
            // Few placements are shared by many keys, so the candidates of each are worked out once a pass, and
            // the hashing is done without the lock every keyed start on this node needs.
            let mut known: Vec<(Arc<str>, Arc<Placement>, Vec<_>)> = Vec::new();
            let mut hosted = Vec::new();
            let kinds: Vec<Arc<Kind>> = self.kinds.read().values().cloned().collect();
            for kind in &kinds {
                // Sticky kinds (`OnDrainOnly`) stay put across node joins and migrate only on drain/shutdown.
                if kind.rebalance == RebalancePolicy::OnDrainOnly {
                    continue;
                }
                for (key, entry) in kind.state.unique.lock().iter() {
                    if entry.handing {
                        continue;
                    }
                    let same = |k: &(Arc<str>, Arc<Placement>, Vec<_>)| {
                        k.0 == kind.name && (Arc::ptr_eq(&k.1, &entry.placement) || k.1 == entry.placement)
                    };
                    let at = known.iter().position(same).unwrap_or_else(|| {
                        known.push((
                            kind.name.clone(),
                            entry.placement.clone(),
                            entry.placement.candidates(&view, &kind.name),
                        ));
                        known.len() - 1
                    });
                    hosted.push(((kind.name.clone(), key.clone()), at));
                }
            }
            let mut elsewhere: BTreeMap<&str, Vec<SlotKey>> = BTreeMap::new();
            for (slot, at) in hosted {
                let owner = rendezvous(&slot.0, &slot.1, &known[at].2).map(|m| m.record.id.as_str());
                if let Some(owner) = owner.filter(|o| *o != self.local_node()) {
                    elsewhere.entry(owner).or_default().push(slot);
                }
            }
            // One question to each owner, side by side, and its keys move once it answers yes. The new owner starts a
            // key only once it has ended here (unless the kind uses WarmBeforeCutover for unleased make-before-break):
            // a drain that overruns is cut short, and a handler still running is waited for, or a leased key would be
            // alive twice. Side by side, so one slow actor or owner holds back only itself.
            let mut asks = JoinSet::new();
            for (owner, slots) in elsewhere {
                let (this, owner, view) = (self.clone(), Arc::<str>::from(owner), view.clone());
                asks.spawn(async move {
                    // Whether it would take a key moved to it (`takes_keys`), of a leased kind and of another: no
                    // answer is no.
                    let answer = match this.engine.ask(owner.clone(), OWNS, Bytes::new()).await {
                        Ok((_, Some(answer))) if answer.len() == 1 => answer[0],
                        _ => 0,
                    };
                    // The bit for the mode the owner advertises the key's kind in.
                    let takes =
                        |kind: &str| answer & if view.leases(&owner, kind) { TAKES_LEASED } else { TAKES_UNLEASED };
                    let (slots, kept): (Vec<_>, Vec<_>) = slots.into_iter().partition(|(kind, _)| takes(kind) != 0);
                    let mut taken = kept.is_empty();
                    let moved: Vec<_> = {
                        let kinds = this.kinds.read();
                        let hand = |slot: SlotKey| {
                            let kind = kinds.get(slot.0.as_ref())?;
                            let mut unique = kind.state.unique.lock();
                            let entry = unique.get_mut(slot.1.as_ref())?;
                            if entry.handing {
                                return None;
                            }
                            entry.handing = true;
                            Some((slot, entry.clone(), kind.handoff))
                        };
                        slots.into_iter().filter_map(hand).collect()
                    };
                    let mut moves = JoinSet::new();
                    for (slot, entry, mode) in moved {
                        let this = this.clone();
                        moves.spawn(async move {
                            let _guard = InFlightHandoff::enter(this.clone());
                            match mode {
                                HandoffMode::WarmBeforeCutover => {
                                    this.hand_off_warm(slot, entry, false, this.operation_timeout).await
                                }
                                HandoffMode::StopBeforeStart => {
                                    entry.lifecycle.drain(None);
                                    if timeout(this.operation_timeout, entry.lifecycle.join()).await.is_err() {
                                        entry.lifecycle.stop();
                                        entry.lifecycle.join().await;
                                    }
                                    if !this.engine.is_closed() {
                                        this.respawn(slot, entry).await;
                                    }
                                    true
                                }
                            }
                        });
                    }
                    while let Some(res) = moves.join_next().await {
                        if !res.unwrap_or(false) {
                            taken = false;
                        }
                    }
                    taken
                });
            }
            while let Some(asked) = asks.join_next().await {
                kept |= !asked.unwrap_or(false);
            }
        }
    }

    /// Discovery has not heard from this node for the grace period, so the rest of the cluster may be about to run its
    /// keyed actors elsewhere. A peer that still lists it, with none that dropped it, vouches for it: an outage that hits
    /// every node alike stops nothing. Without a vouch the node is isolated. Its keyed actors stop at once when a peer
    /// dropped it, and those of unleased kinds also when nobody answered; each leased one then stops by its fence.
    pub(crate) async fn check_isolation(self: &Arc<Self>, limit: Duration) {
        let view = self.engine.membership.view();
        let (mut near_peers, mut other_peers): (Vec<Arc<str>>, Vec<Arc<str>>) = (Vec::new(), Vec::new());
        for m in view.members.iter().filter(|m| m.reachable && m.record.id != self.local_node()) {
            let id: Arc<str> = m.record.id.as_str().into();
            if self.engine.is_near(&m.record) {
                near_peers.push(id);
            } else {
                other_peers.push(id);
            }
        }
        // Prefer reachable near peers when `ClusterConfig::near` is configured, avoiding false
        // isolation sweeps caused by lagging far-region peers during cross-WAN heals.
        let mut asked: Vec<Arc<str>> = Vec::with_capacity(8);
        let sample = |pool: &[Arc<str>], need: usize, out: &mut Vec<Arc<str>>| {
            if pool.is_empty() || need == 0 {
                return;
            }
            let start = random_u64() as usize % pool.len();
            out.extend(pool.iter().cycle().skip(start).take(pool.len().min(need)).cloned());
        };
        sample(&near_peers, 8, &mut asked);
        if asked.len() < 8 {
            sample(&other_peers, 8 - asked.len(), &mut asked);
        }
        let mut answers = JoinSet::new();
        for peer in asked {
            let (engine, peer) = (self.engine.clone(), peer);
            answers.spawn(timeout(limit, async move {
                let answer = engine.ask(peer, LISTED, Bytes::new()).await.ok()?.1?;
                answer.first().map(|listed| *listed == 1)
            }));
        }
        let (mut listed, mut dropped) = (false, false);
        while let Some(answer) = answers.join_next().await {
            match answer {
                Ok(Ok(Some(true))) => listed = true,
                Ok(Ok(Some(false))) => dropped = true,
                _ => {}
            }
        }
        if listed && !dropped {
            return self.rejoined(true);
        }
        self.heard_since.lock().take();
        self.set_isolated(true);
        let swept = self.sweep(!dropped);
        self.restart_eager(swept);
    }

    /// Each change is an event, and each start of one is counted, once the node has joined: it has been heard, or its
    /// view lists this boot as it isolates. Before, it is only starting and its view not yet formed, as while its seeds
    /// warm up: that isolation records nothing, and its first hearing ends it at once.
    fn set_isolated(&self, isolated: bool) {
        if self.isolated.swap(isolated, Relaxed) == isolated {
            return;
        }
        if isolated && !self.joined.load(Relaxed) {
            let (me, view) = (&self.engine.local.identity, self.engine.membership.view());
            let listed = view.get(&me.node_id).is_some_and(|m| m.record.incarnation == me.incarnation);
            self.joined.store(listed, Relaxed);
        }
        if !self.joined.load(Relaxed) {
            return;
        }
        if isolated {
            self.counters.isolations.fetch_add(1, Relaxed);
            self.events.record("isolated", "", "discovery cannot hear this node and no peer vouches for it");
        } else {
            self.events.record("isolation_ended", "", "heard for the grace");
        }
    }

    /// A strictly-owned actor stops as soon as its lease is known lost, or `lease_grace` after the last renew
    /// that extended it was sent, answered or not: the authority last heard from this node then. The grace must
    /// stay inside the authority's lease. One key that fails costs only its own actor.
    pub(crate) async fn renew_loop(self: Arc<Self>) {
        let Some(authority) = self.ownership.clone() else { return };
        let mut tick = tokio::time::interval(self.lease_renew);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut last_sent = None::<Instant>;
        loop {
            let first = self.leases.min_until();
            let liveness_due = self.leases.next_liveness_check();
            let wake_at = match (first, liveness_due) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (a, b) => a.or(b),
            };
            // An early renewal goes at least a quarter interval after the last one sent, which covers every grant
            // before it: grants that keep coming late cost the acceptors a log sync each quarter interval at most,
            // not one each (spec/paxos-leases.md § 5.1 has the bound this keeps).
            let soon =
                self.renew_by.lock().map(|(at, ..)| last_sent.map_or(at, |sent| at.max(sent + self.lease_renew / 4)));
            // Biased so that a renewal wins over a key's deadline when both are due on one pass.
            let renew = tokio::select! {
                biased;
                _ = tick.tick() => true,
                _ = sleep_until(soon.unwrap_or_else(Instant::now)), if soon.is_some() => true,
                _ = sleep_until(wake_at.unwrap_or_else(Instant::now)), if wake_at.is_some() => false,
                _ = self.lease_wake.notified() => false,
            };
            if self.engine.is_closed() {
                return;
            }
            // What it renews covers each key granted before now, so an early renewal is asked for again only when it
            // fails. A grant at this very instant is not covered (`renew_ok` needs it before the send): its renewal
            // moves 1 ms past it, so the loop parks until then instead of renewing again at once.
            let early = if renew {
                let now = Instant::now();
                let mut soon = self.renew_by.lock();
                let next = soon
                    .filter(|&(_, last, _)| last >= now)
                    .map(|(_, last, until)| (last + Duration::from_millis(1), last, until));
                std::mem::replace(&mut *soon, next)
            } else {
                None
            };
            // Release any liveness-stale leases BEFORE calling `authority.renew()` so those specific
            // leases are never renewed while healthy leases on the same node continue renewing normally.
            self.expire_stale_liveness(&authority).await;
            let mut lost = false;
            if renew && self.leases.min_until().is_some() {
                let sent = Instant::now();
                last_sent = Some(sent);
                let mut renewal = std::pin::pin!(timeout(self.operation_timeout, authority.renew()));
                // Keys come due on their own deadlines while the answer is out, and only those stop.
                let renewed = loop {
                    let due = self.leases.min_until();
                    tokio::select! {
                        renewed = &mut renewal => break renewed.ok(),
                        _ = sleep_until(due.unwrap_or_else(Instant::now)), if due.is_some() => {
                            self.lose();
                        }
                    }
                };
                let now = Instant::now();
                let failed = match renewed {
                    Some(Ok(failed)) => {
                        lost = self.leases.renew_ok(sent, now, self.lease_grace, &failed);
                        failed.iter().any(|(_, e)| *e != OwnershipError::Lost)
                    }
                    Some(Err(OwnershipError::Lost)) => {
                        self.leases.renew_lost_all(sent, now);
                        lost = true;
                        false
                    }
                    _ => true,
                };
                // Refused or unanswered, for every key or some: the late grants an early renewal was for may come due
                // before the next tick, so it is asked for again, spaced as above, until their deadlines.
                if failed && let Some(early) = early.filter(|&(.., until)| now < until) {
                    self.renew_early(early);
                }
            }
            // A key taken since `first` was read and already due is stopped on the next pass.
            if lost || first.is_some_and(|first| first <= Instant::now()) {
                self.lose();
            }
        }
    }

    async fn expire_stale_liveness(&self, authority: &Arc<dyn crate::OwnershipAuthority>) {
        let stale = self.leases.extract_stale_liveness(Instant::now());
        if stale.is_empty() {
            return;
        }
        for (name, lease) in stale {
            lease.fence.hold_for(Duration::ZERO);
            lease.loss.fire();
            self.events.record("lease_liveness_stale", name.as_ref(), format!("epoch {}", lease.epoch));
            self.counters.leases_lost.fetch_add(1, Relaxed);
            let _ = timeout(self.operation_timeout, authority.release(&name, lease.epoch)).await;
            self.leases.remove_if_epoch(&name, lease.epoch);
        }
    }

    /// Fences and stops the actors whose leases are due, leaving every other key alone. The keys of eager kinds among
    /// them start again without a caller once their actors have ended.
    fn lose(&self) {
        let now = Instant::now();
        let gone = self.leases.extract_expired(now);
        if gone.is_empty() {
            return;
        }
        // Fenced before `unique` is looked at: a start in flight either sees its fence shut or is found here.
        gone.iter().for_each(|(_, lease)| {
            lease.fence.hold_for(Duration::ZERO);
            lease.loss.fire();
        });
        gone.iter().for_each(|(name, lease)| {
            self.events.record("lease_lost", name.as_ref(), format!("epoch {}", lease.epoch))
        });
        self.counters.leases_lost.fetch_add(gone.len() as u64, Relaxed);
        let kinds = self.kinds.read();
        for (name, lease) in gone {
            let Some((kind, key)) = slot_of(&name) else {
                continue;
            };
            if let Some(k) = kinds.get(kind)
                && let Some(held) = k.state.unique.lock().get(key).filter(|u| u.epoch == Some(lease.epoch))
            {
                held.lifecycle.stop();
                self.wake(kind, key);
            }
        }
    }
}

const EXIT_LEASED: u8 = 1;
const EXIT_SWEPT: u8 = 2;
const EXIT_DONE: u8 = 4;

/// Observes a spawned actor's exit via `std::task::Wake`, enqueueing cleanup onto the cluster's exit workers without
/// pinning a permanent tokio task per live actor.
pub(crate) struct KeyedExit {
    inner: std::sync::Weak<Inner>,
    lifecycle: LifecycleHandle,
    endpoints: Endpoints,
    slot: Option<SlotKey>,
    lease: Option<Arc<str>>,
    state: Arc<KindState>,
    fence: Option<Fence>,
    epoch: Option<u64>,
    sweeps: u64,
    flags: AtomicU8,
}

impl KeyedExit {
    fn arm(self: Arc<Self>) {
        if self.flags.load(Relaxed) & EXIT_DONE != 0 {
            return;
        }
        let waker = std::task::Waker::from(self.clone());
        let mut cx = std::task::Context::from_waker(&waker);
        let mut join = self.lifecycle.join();
        if let Poll::Ready(exit) = Pin::new(&mut join).poll(&mut cx) {
            if self.flags.fetch_or(EXIT_DONE, Relaxed) & EXIT_DONE != 0 {
                return;
            }
            let Some(inner) = self.inner.upgrade() else {
                return;
            };
            if inner.engine.is_closed() {
                for &(ep, _, _) in self.endpoints.as_slice() {
                    inner.engine.unregister(ep);
                }
                inner.spawned.fetch_sub(1, Relaxed);
                return;
            }
            let notify = {
                let mut q = inner.exits.lock();
                if inner.engine.is_closed() {
                    for &(ep, _, _) in self.endpoints.as_slice() {
                        inner.engine.unregister(ep);
                    }
                    inner.spawned.fetch_sub(1, Relaxed);
                    return;
                }
                let was_empty = q.is_empty();
                q.push_back((self, exit));
                was_empty
            };
            if notify {
                inner.exit_notify.notify_one();
            }
        }
    }
}

impl std::task::Wake for KeyedExit {
    fn wake(self: Arc<Self>) {
        self.arm();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.clone().arm();
    }
}

/// How this node hosts a kind, from [`Cluster::kind`]; [`register`](Self::register) makes it a candidate.
pub struct KindBuilder<'c, P: ActorProtocol> {
    cluster: &'c Cluster,
    kind: String,
    execution: Execution,
    mailbox: Option<MailboxConfig<P::Mailbox>>,
    idle: Option<Duration>,
    policy: Option<RestartPolicy>,
    eager: Option<(Bytes, Placement)>,
    leased: bool,
    rebalance: RebalancePolicy,
    handoff: HandoffMode,
    also: Vec<Schema<P::Mailbox>>,
}

impl<P: ActorProtocol> KindBuilder<'_, P> {
    /// Also serves `Q`, another `SCHEMA` of `P`'s protocol, from the same actors: a node of a new build serves the
    /// old schema beside its own while a rolling upgrade has callers of both.
    pub fn also<Q: ActorProtocol<Mailbox = P::Mailbox>>(mut self) -> Self {
        self.also.push(Schema::of::<Q>());
        self
    }

    /// Where each key's actor runs. `Execution::Pool` keeps keyed actors off the shared workers;
    /// `Dedicated` is one thread per key.
    pub fn execution(mut self, execution: Execution) -> Self {
        self.execution = execution;
        self
    }

    /// Each key's actor gets its own mailbox of this shape, instead of the system's.
    pub fn mailbox(mut self, config: impl Into<MailboxConfig<P::Mailbox>>) -> Self {
        self.mailbox = Some(config.into());
        self
    }

    /// A key whose actor has handled no message for `idle` ends, giving up its lease; the next `get_or_spawn` starts
    /// it again from its args. Timers and job results do not count.
    pub fn idle(mut self, idle: Duration) -> Self {
        self.idle = Some(idle);
        self
    }

    /// An actor that fails is rebuilt under `policy` with fresh state, keeping its key, endpoint and lease.
    /// Only when the policy gives up does the key end.
    pub fn policy(mut self, policy: RestartPolicy) -> Self {
        self.policy = Some(policy);
        self
    }

    /// A key whose node is gone restarts on its next owner without waiting for a call, built from `args` and placed
    /// by `placement`, the same for every key: an actor that needs more reads it from a store by its key. The
    /// survivors ask the ownership authority which keys the node held, so this needs one that can tell, such as
    /// `PaxosLeases`, or `ConsulLeases` created with the node's id; `register` refuses it otherwise. The lease still
    /// decides: a key runs once.
    pub fn eager(mut self, args: Bytes, placement: Placement) -> Self {
        self.eager = Some((args, placement));
        self
    }

    /// Places the kind's keys by the membership view alone, without the ownership authority's leases, as on a node
    /// without one: a start costs no round to the authority, and a node cut from it still starts the kind's keys, but
    /// a partition may run a key on each side until the view agrees again. Advertised as `kind/2+1/u`, so the nodes
    /// that host the kind leased are its only candidates while there are any. An eager kind is leased: `register`
    /// refuses both. So is a kind whose node would run its keys twice for longer than isolation takes:
    /// `heartbeat_interval + 3/2 heartbeat_grace` must be under the discovery's `drops_after`.
    pub fn unleased(mut self) -> Self {
        self.leased = false;
        self
    }

    /// Keeps hosted keys running on this node across node joins, migrating them only when this
    /// node drains or shuts down (`RebalancePolicy::OnDrainOnly`).
    pub fn sticky(mut self) -> Self {
        self.rebalance = RebalancePolicy::OnDrainOnly;
        self
    }

    /// Sets when hosted keyed actors of this kind migrate on membership changes.
    pub fn rebalance(mut self, policy: RebalancePolicy) -> Self {
        self.rebalance = policy;
        self
    }

    /// Sets how hosted keyed actors of this kind are handed off during rebalance or drain.
    /// [`HandoffMode::WarmBeforeCutover`] is permitted only for unleased kinds (or clusters
    /// without an ownership authority); `register` refuses it for leased kinds.
    pub fn handoff(mut self, mode: HandoffMode) -> Self {
        self.handoff = mode;
        self
    }

    /// Lets this node host the kind and advertises it, making the node a placement candidate. `build` turns the
    /// caller's encoded arguments into the actor. Without a policy, an actor that fails stops and is counted in
    /// `keyed_failed`; the next `get_or_spawn` builds it again. Registering a kind again replaces its factory for the
    /// starts after it; actors already running keep going as they were built.
    pub async fn register<A, F>(self, build: F) -> Result<(), ClusterError>
    where
        A: Actor<Message = P::Mailbox> + Send,
        F: Fn(&SpawnContext, Bytes) -> Result<A, String> + Send + Sync + 'static,
    {
        let Self {
            cluster,
            kind,
            execution,
            mailbox,
            idle,
            policy,
            eager,
            leased: wants_lease,
            rebalance,
            handoff,
            also,
        } = self;
        let idle = idle.or(mailbox.as_ref().and_then(|m| m.idle));
        let kind = kind.as_str();
        // Commas separate kinds in the record; a slash would let two kinds' keys share a lease named `kind/key`.
        if kind.is_empty() || kind.len() > 64 || kind.contains([',', '/']) {
            return Err(ClusterError::Config("kind must be 1..=64 bytes without commas or slashes"));
        }
        if P::ID == 0 {
            return Err(ClusterError::Config("protocol ID 0 is reserved for Unaddressed"));
        }
        let schemas: Vec<Schema<P::Mailbox>> = [Schema::of::<P>()].into_iter().chain(also).collect();
        let advertised: Vec<u16> = schemas.iter().map(|s| s.schema).collect();
        let twice = advertised.iter().enumerate().any(|(i, s)| advertised[..i].contains(s));
        if schemas.iter().any(|s| s.protocol != P::ID) || twice {
            return Err(ClusterError::Config("a kind serves each schema of its own protocol once"));
        }
        schemas.iter().try_for_each(|s| refuse_control(s.lane))?;
        let inner = &cluster.0;
        // Otherwise the node would advertise the kind and win keys it can never start.
        if let Execution::Pool(pool) = execution
            && !inner.system.upgrade().is_some_and(|s| s.runtime_stats().pools.iter().any(|p| p.name == pool))
        {
            return Err(ClusterError::Config("the kind's execution names no pool of this runtime"));
        }
        let eager_kind = eager.is_some();
        if eager_kind && !wants_lease {
            return Err(ClusterError::Config("an eager kind is leased"));
        }
        // A probe: `held_by` is `None` when the authority cannot list a node's keys, and the future is never polled.
        if eager_kind && inner.ownership.as_ref().and_then(|a| a.held_by(Holder::Lapsed, &[])).is_none() {
            return Err(ClusterError::Config("an eager kind needs an ownership authority that lists a node's keys"));
        }
        // Refused at start without an authority.
        if !wants_lease && inner.isolates_late {
            return Err(ClusterError::Config(
                "heartbeat_interval + 3/2 heartbeat_grace must be under the discovery's drops_after for an \
                 unleased kind",
            ));
        }
        let leased = wants_lease && inner.ownership.is_some();
        if handoff == HandoffMode::WarmBeforeCutover && leased {
            return Err(ClusterError::Config(
                "HandoffMode::WarmBeforeCutover requires an unleased kind to preserve single-owner lease fencing",
            ));
        }
        let kind_name: Arc<str> = Arc::from(kind);
        let eager = eager.map(|(args, placement)| (args, inner.intern_placement(&placement)));
        let build = Arc::new(build);
        let factory_name = kind_name.clone();
        let factory: Factory = Box::new(move |system, inner, context, fence, args| {
            let built = catch_unwind(AssertUnwindSafe(|| build(&context, args.clone())));
            let (build, policy, mailbox, schemas, name) =
                (build.clone(), policy.clone(), mailbox.clone(), schemas.clone(), factory_name.clone());
            Box::pin(async move {
                let failed = |e: String| (SpawnRefusal::Failed, e);
                let actor = built.unwrap_or_else(|_| Err("factory panicked".into())).map_err(failed)?;
                // The rule `ActorBuilder::name` checks: a key that cannot make a name runs unnamed rather than fail.
                let named = (context.key.as_ref().map(|key| lease_of(&context.kind, key)))
                    .filter(|n| axon::valid_text(n, axon::MAX_NAME));
                // An actor that cannot serve each schema stops and drops any endpoints already registered.
                fn expose_all<M>(
                    inner: &Inner,
                    schemas: &[Schema<M>],
                    lifecycle: &LifecycleHandle,
                    mut register: impl FnMut(&Schema<M>) -> Result<u64, ClusterError>,
                ) -> Result<Spawned, (SpawnRefusal, String)> {
                    let mut endpoints = Vec::with_capacity(schemas.len());
                    for s in schemas {
                        match register(s) {
                            Ok(ep) => endpoints.push((ep, s.schema, s.lane)),
                            Err(e) => {
                                for (ep, _, _) in endpoints {
                                    inner.engine.unregister(ep);
                                }
                                lifecycle.stop();
                                return Err((SpawnRefusal::Failed, e.to_string()));
                            }
                        }
                    }
                    Ok(Spawned { endpoints, lifecycle: lifecycle.clone() })
                }
                let Some(policy) = policy else {
                    let handle = shaped(system.spawn(actor), named, execution, mailbox, idle, fence).start();
                    let handle = handle.map_err(start_refused)?;
                    // One past the start timeout would hold its name with nothing to stop it.
                    let ready = handle.ready().await.inspect_err(|_| handle.lifecycle.stop());
                    ready.map_err(|e| failed(e.to_string()))?;
                    return expose_all(&inner, &schemas, &handle.lifecycle, |s| {
                        inner.expose(&handle, *s, name.clone(), false, false)
                    });
                };
                // A factory that fails on a restart panics, so the supervisor escalates and the lease is released.
                let (mut first, mut context, starts) = (Some(actor), context, inner.starts.clone());
                let rebuild = move || {
                    first.take().unwrap_or_else(|| {
                        context.start = starts.fetch_add(1, Relaxed) + 1;
                        match build(&context, args.clone()) {
                            Ok(actor) => actor,
                            Err(e) => panic!("kind factory failed on restart: {e}"),
                        }
                    })
                };
                // A start that fails is the policy's to retry, so there is nothing to wait for here.
                let spawn = shaped(system.supervise(rebuild), named, execution, mailbox, idle, fence).policy(policy);
                let handle = spawn.start_supervised().map_err(start_refused)?;
                expose_all(&inner, &schemas, &handle.lifecycle, |s| {
                    inner.expose_supervised(&handle, *s, name.clone(), false, false)
                })
            })
        });
        {
            let mut kinds = inner.kinds.write();
            let advert = |kind: &str, schemas: &[u16], leased: bool| {
                let schemas = schemas.iter().map(u16::to_string).collect::<Vec<_>>().join("+");
                format!("{kind}/{schemas}{}", if leased { "" } else { "/u" })
            };
            let others = kinds.iter().filter(|(k, _)| *k != kind).map(|(k, v)| advert(k, &v.schemas, v.leased));
            let mut names: Vec<String> = others.chain([advert(kind, &advertised, leased)]).collect();
            names.sort_unstable();
            let advertised_all = names.join(",");
            if advertised_all.len() > MAX_VALUE {
                return Err(ClusterError::Config("too many kinds to advertise"));
            }
            inner.record.lock().metadata.insert(KINDS.into(), advertised_all);
            let state = kinds.get(kind).map_or_else(Default::default, |k| k.state.clone());
            let entry = Kind {
                name: kind_name,
                protocol: P::ID,
                schemas: advertised,
                factory,
                eager,
                leased,
                rebalance,
                handoff,
                state,
            };
            kinds.insert(kind.to_owned(), Arc::new(entry));
        }
        if eager_kind {
            inner.rebalance.notify_one();
        }
        inner.announce().await?;
        inner.refresh().await;
        Ok(())
    }
}

/// A refusal that says nothing of the key's other nodes: this one is cut off, leaving or out of reach.
fn walks_past(error: &ClusterError) -> bool {
    matches!(
        error,
        ClusterError::Spawn(SpawnRefusal::Isolated | SpawnRefusal::Leaving, _)
            | ClusterError::Call(
                CallError::Unreachable(_)
                    | CallError::NoRoute
                    | CallError::StaleNode
                    | CallError::NotSent(_)
                    | CallError::Timeout
                    | CallError::OutcomeUnknown
            )
    )
}

/// A node that does not serve the caller's `schema` of `kind` would start an actor the caller cannot reach.
fn serves(view: &View, node: &str, kind: &str, schema: Option<u16>) -> Result<(), ClusterError> {
    let Some(wanted) = schema else { return Ok(()) };
    let Some(member) = view.get(node) else { return Ok(()) };
    member.record.serves_schema(kind, wanted).map_err(|served| ClusterError::SchemaMismatch { wanted, served })
}

/// The lease's fence goes last: it is the one fence a keyed actor must answer to.
fn shaped<'s, A: Actor, S>(
    spawn: ActorBuilder<'s, A, S>,
    name: Option<String>,
    execution: Execution,
    mailbox: Option<MailboxConfig<A::Message>>,
    idle: Option<Duration>,
    fence: Option<Fence>,
) -> ActorBuilder<'s, A, S> {
    let spawn = match name {
        Some(name) => spawn.name(name),
        None => spawn,
    }
    .execution(execution);
    match mailbox {
        Some(mailbox) => spawn.mailbox(mailbox),
        None => spawn,
    }
    .idle(idle)
    .fence(fence)
}

impl Cluster {
    /// Starts registering `kind` (1..=64 bytes, no `,` or `/`) for actors that speak `P`. Its actors run on the
    /// shared workers with the system's mailbox unless the builder says otherwise.
    pub fn kind<P: ActorProtocol>(&self, kind: &str) -> KindBuilder<'_, P> {
        KindBuilder {
            cluster: self,
            kind: kind.to_owned(),
            execution: Execution::Shared,
            mailbox: None,
            idle: None,
            policy: None,
            eager: None,
            leased: true,
            rebalance: RebalancePolicy::Always,
            handoff: HandoffMode::StopBeforeStart,
            also: Vec::new(),
        }
    }

    pub async fn spawn_on<P: WireProtocol>(
        &self,
        node: &str,
        kind: &str,
        args: Bytes,
    ) -> Result<RemoteRef<P>, ClusterError> {
        let request = SpawnRequest::new(kind, None, self.0.intern_placement(&Placement::default()), args);
        self.place(node.into(), request).await
    }

    /// Starts an actor on a node chosen by `placement`.
    pub async fn spawn<P: WireProtocol>(
        &self,
        kind: &str,
        args: Bytes,
        placement: &Placement,
    ) -> Result<RemoteRef<P>, ClusterError> {
        self.verify_placement_principals(Some(kind), placement).await;
        let node = self.0.choose(kind, placement).await?;
        self.place(node, SpawnRequest::new(kind, None, self.0.intern_placement(placement), args)).await
    }

    /// The one actor of `kind` for `key`, started on its owner node if it is not running.
    /// `args` and `placement` are part of the key's identity: use the same ones everywhere.
    /// Dropping the call does not stop a start already under way. A request to the owner on every
    /// call, even when the actor is running: keep the reference, or call through [`Cluster::keyed`].
    ///
    /// For an owner that advertises the kind leased, whether or not this node has an ownership authority, an owner that
    /// cannot take the lease (it reaches no majority of acceptors, or is leaving) or cannot be reached is passed, and
    /// the next node of the order is asked, three nodes in all; a node told that another holds the key names it, and
    /// the call asks that node if this one reaches it. The reference is to the node that answered. A holder that cannot
    /// be reached is asked about again every [`HELD_RETRY`]. All of it within `operation_timeout`.
    pub async fn get_or_spawn<P: WireProtocol>(
        &self,
        kind: &str,
        key: &str,
        args: Bytes,
        placement: &Placement,
    ) -> Result<RemoteRef<P>, ClusterError> {
        self.verify_placement_principals(Some(kind), placement).await;
        let request = SpawnRequest::new(kind, Some(key.to_owned()), self.0.intern_placement(placement), args);
        self.remote(self.0.place_keyed(request, (P::ID != 0).then_some(P::SCHEMA), Follow::Held).await?)
    }

    /// Resolves an existing running keyed actor of `kind` for `key` without ever spawning a new one
    /// on miss. Returns `Ok(None)` when the actor is not currently running.
    pub async fn find_keyed<P: WireProtocol>(
        &self,
        kind: &str,
        key: &str,
        placement: &Placement,
    ) -> Result<Option<RemoteRef<P>>, ClusterError> {
        if !placement.required_principals.is_empty() {
            self.verify_placement_principals(Some(kind), placement).await;
        } else if self.0.accepting_work() && self.0.system.upgrade().is_some() {
            // Fast path: when this node is the current owner and already hosts the live actor,
            // return immediately without allocating a `SpawnRequest` or interning placement.
            let view = self.0.engine.membership.view();
            let schema = (P::ID != 0).then_some(P::SCHEMA);
            if let Some(owner) = view.owner_past_arc(kind, key, placement, &[])
                && *owner == *self.0.local_node()
                && serves(&view, &owner, kind, schema).is_ok()
                && let Some((protocol, state)) = self.0.kinds.read().get(kind).map(|k| (k.protocol, k.state.clone()))
                && let Some(placed) = state.unique.lock().get(key).filter(|u| u.live()).map(|u| Placed {
                    route: Route {
                        incarnation: self.0.engine.local.identity.incarnation,
                        epoch: 0,
                        protocol,
                        endpoints: u.endpoints.to_arc(),
                    },
                    epoch: u.epoch,
                    started: false,
                })
            {
                return Ok(Some(self.remote((owner, placed))?));
            }
        }
        let request = SpawnRequest::lookup(kind, key.to_owned(), self.0.intern_placement(placement));
        match self.0.place_keyed(request, (P::ID != 0).then_some(P::SCHEMA), Follow::Held).await {
            Ok(placed) => Ok(Some(self.remote(placed)?)),
            Err(ClusterError::Spawn(SpawnRefusal::NotFound, _) | ClusterError::NotFound) => Ok(None),
            Err(err) => Err(err),
        }
    }

    /// The node this node's view places `key` on now, the first one [`get_or_spawn`](Self::get_or_spawn) asks. No
    /// I/O; `None` when no member matches.
    pub fn owner(&self, kind: &str, key: &str, placement: &Placement) -> Option<Arc<str>> {
        self.0.owner(kind, key, placement)
    }

    /// A reference that follows `key`: it asks with [`get_or_spawn`](Self::get_or_spawn) on its first
    /// call and again after a call fails with [`Retry::Resolve`](crate::Retry::Resolve). No I/O here.
    pub fn keyed<P: WireProtocol>(&self, kind: &str, key: &str, args: Bytes, placement: &Placement) -> KeyedRef<P> {
        KeyedRef::new(self.downgrade(), kind, key, args, placement)
    }

    /// A table of the [`KeyedRef`]s of `kind`, so each key's owner is asked once: at most `max` (at least 2) kept,
    /// always those of the last `max / 2` keys got. No I/O here.
    pub fn keyed_refs<P: WireProtocol>(&self, kind: &str, placement: &Placement, max: usize) -> KeyedRefs<P> {
        KeyedRefs::new(self.downgrade(), kind, placement, max)
    }

    /// Where `key` runs, as it changes: first what its owner runs now, then each start there (`Running`) and each end
    /// (`Stopped`). A watcher that reads late skips to the state at that moment, and `Stopped` also means the owner
    /// cannot be asked. What it sees across crashes and splits is in [`axon::guide::cluster`]. No I/O until polled.
    pub fn watch_key(&self, kind: &str, key: &str, placement: &Placement) -> KeyWatch {
        let watcher = Watcher {
            cluster: self.downgrade(),
            slot: (kind.to_owned(), key.to_owned()),
            placement: placement.clone(),
            events: self.0.engine.membership.subscribe(),
            asked: None,
            shown: None,
        };
        KeyWatch(Some(Box::pin(watcher.next())))
    }

    /// The kinds registered here, the first `limit` keys here in kind and key order, and how many there are. A key
    /// is here from its start until its actor has ended, stopping included. Read from memory, no I/O.
    pub fn hosted(&self, limit: usize) -> Hosted {
        let kinds_map = self.0.kinds.read();
        let mut kinds = Vec::with_capacity(kinds_map.len());
        let mut keys = Vec::with_capacity(limit.min(64));
        let mut total = 0usize;
        for (kind, k) in kinds_map.iter() {
            let s = &k.state;
            let count = if keys.len() < limit {
                let unique = s.unique.lock();
                let need = limit - keys.len();
                keys.extend(unique.iter().take(need).map(|(key, u)| hosted_key(kind, key, u)));
                unique.len()
            } else {
                s.keys.load(Relaxed)
            };
            total += count;
            kinds.push(HostedKind {
                kind: kind.clone(),
                eager: k.eager.is_some(),
                count: s.keys.load(Relaxed),
                started: std::array::from_fn(|i| s.started[i].load(Relaxed)),
                ended: std::array::from_fn(|i| s.ended[i].load(Relaxed)),
            });
        }
        Hosted { kinds, keys, total }
    }

    /// The keys of `kind` here that start with `prefix`, in key order from `from` on (`from` itself included), at most
    /// `limit`, and whether more follow. A range read under the lock each keyed start takes: O(log n + limit).
    pub fn hosted_keys(&self, kind: &str, prefix: &str, from: Option<&str>, limit: usize) -> (Vec<HostedKey>, bool) {
        let start = from.filter(|from| *from > prefix).unwrap_or(prefix);
        let Some(state) = self.0.kind_state(kind) else {
            return (Vec::new(), false);
        };
        let unique = state.unique.lock();
        let mut keys = unique
            .range::<str, _>((std::ops::Bound::Included(start), std::ops::Bound::Unbounded))
            .take_while(|(key, _)| key.starts_with(prefix))
            .map(|(key, u)| hosted_key(kind, key, u));
        let page = keys.by_ref().take(limit).collect();
        (page, keys.next().is_some())
    }

    async fn place<P: WireProtocol>(
        &self,
        node: Arc<str>,
        request: SpawnRequest,
    ) -> Result<RemoteRef<P>, ClusterError> {
        self.remote(self.0.place_at(&self.view(), node, &request, (P::ID != 0).then_some(P::SCHEMA)).await?)
    }

    fn remote<P: WireProtocol>(&self, (node, placed): (Arc<str>, Placed)) -> Result<RemoteRef<P>, ClusterError> {
        Ok(RemoteRef::new(self.0.engine.clone(), placed.route.target(node, P::ID, P::SCHEMA)?, placed.epoch))
    }
}

/// What a node hosts, from [`Cluster::hosted`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub struct Hosted {
    pub kinds: Vec<HostedKind>,
    pub keys: Vec<HostedKey>,
    /// Every key here, listed or not.
    pub total: usize,
}

/// A kind registered here, and its keys here since this node started.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub struct HostedKind {
    pub kind: String,
    pub eager: bool,
    /// Its keys here now, as `Hosted::total` counts them.
    pub count: usize,
    /// Keys started here, by [`KEYED_STARTS`].
    pub started: [u64; KEYED_STARTS.len()],
    /// Keys whose actor here ended, by [`KEYED_ENDS`]. A key stopped while it started counts in neither.
    pub ended: [u64; KEYED_ENDS.len()],
}

fn hosted_key(kind: &str, key: &str, u: &Unique) -> HostedKey {
    HostedKey { kind: kind.to_owned(), key: key.to_owned(), epoch: u.epoch }
}

/// A key here, under the lease epoch it started with; `None` without an ownership authority.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub struct HostedKey {
    pub kind: String,
    pub key: String,
    pub epoch: Option<u64>,
}

/// Where a keyed actor runs, as [`Cluster::watch_key`] sees it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Owner {
    /// Started on `node`, under `epoch` when keys are strictly owned.
    Running { node: Arc<str>, epoch: Option<u64> },
    /// The node this one's view places the key on runs no actor for it, or cannot be asked.
    Stopped,
}

/// The owners of one key, from [`Cluster::watch_key`]: a stream, so an actor can own it with `cx.attach`.
pub struct KeyWatch(Option<BoxFuture<'static, Option<(Owner, Watcher)>>>);

impl KeyWatch {
    /// The next owner; `None` once the cluster has shut down or the owner refuses the watch for good.
    pub async fn next(&mut self) -> Option<Owner> {
        std::future::poll_fn(|cx| Pin::new(&mut *self).poll_next(cx)).await
    }
}

impl Stream for KeyWatch {
    type Item = Owner;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<Option<Owner>> {
        let Some(next) = self.0.as_mut() else { return Poll::Ready(None) };
        Poll::Ready(match ready!(next.as_mut().poll(cx)) {
            Some((owner, watcher)) => {
                self.0 = Some(Box::pin(watcher.next()));
                Some(owner)
            }
            None => {
                self.0 = None;
                None
            }
        })
    }
}

struct Watcher {
    cluster: WeakCluster,
    slot: (String, String),
    placement: Placement,
    events: MembershipSubscription,
    /// The node and boot last asked, and the endpoint it answered.
    asked: Option<(Arc<str>, u128, u64)>,
    /// What was yielded last, with the boot and endpoint behind it, so that a new start on the same node shows.
    shown: Option<(Owner, u128, u64)>,
}

impl Watcher {
    async fn next(mut self) -> Option<(Owner, Self)> {
        loop {
            let inner = self.cluster.upgrade()?.0;
            let hold = inner.engine.cfg.request_timeout / 2;
            let Self { slot, placement, events, asked, .. } = &mut self;
            // The owner, and its boot as the view lists it: a restart under the same id is asked again too.
            let placed = || {
                let node = inner.owner(&slot.0, &slot.1, placement)?;
                let boot = inner.engine.membership.view().get(&node).map(|m| m.record.incarnation);
                Some((node, boot))
            };
            let owner = placed();
            let ask = async {
                let Some(node) = owner.clone().map(|o| o.0) else { return Ok(None) };
                let incarnation = inner.engine.incarnation_of(&node).await?;
                let seen = asked.as_ref().filter(|(n, i, _)| *n == node && *i == incarnation).map_or(u64::MAX, |a| a.2);
                let mut body = BytesMut::with_capacity(16 + slot.0.len() + slot.1.len());
                body.put_u64(seen);
                body.put_u32(hold.as_millis().try_into().unwrap_or(u32::MAX));
                put_str(&mut body, &slot.0);
                put_str(&mut body, &slot.1);
                let (endpoint, protocol, schema, lane) = (WATCH, CONTROL_PROTOCOL, SYSTEM_SCHEMA, Lane::Control);
                let target = Target { node: node.clone(), incarnation, endpoint, protocol, schema, lane };
                let mut answer = inner.engine.call(&target, REQUEST, body.freeze()).await?.ok_or(CallError::NoReply)?;
                if answer.len() != 16 {
                    return Err(CallError::Codec("malformed watch reply".into()));
                }
                Ok(Some((node, incarnation, answer.get_u64(), Some(answer.get_u64()).filter(|e| *e != 0))))
            };
            let answer = {
                let mut ask = std::pin::pin!(ask);
                loop {
                    tokio::select! {
                        biased;
                        event = events.next() => match event {
                            // A change that leaves the key where it was keeps the question held there.
                            Some(_) if placed() == owner => {}
                            Some(_) => break None,
                            None => return None,
                        },
                        answer = &mut ask => break Some(answer),
                    }
                }
            };
            let Some(answer) = answer else { continue };
            let stopped = (Owner::Stopped, 0, 0);
            let (now, wait) = match answer {
                Ok(Some((node, incarnation, endpoint, epoch))) => {
                    *asked = Some((node.clone(), incarnation, endpoint));
                    let running = (endpoint != 0).then_some((Owner::Running { node, epoch }, incarnation, endpoint));
                    (Some(running.unwrap_or(stopped)), Duration::ZERO)
                }
                Ok(None) => (Some(stopped), hold),
                Err(e) if e.retry() == Retry::Later => (None, HELD_RETRY),
                // Refused for good: this node may not watch the kind, or the answer cannot be read.
                Err(e) if e.retry() == Retry::Never => return None,
                Err(e) => {
                    *asked = None;
                    // A node from before watches: asked again only once the view changes or a hold passes.
                    let old = matches!(e, CallError::Rejected(Rejection::UnknownActor));
                    (Some(stopped), if old { hold } else { HELD_RETRY })
                }
            };
            if let Some(now) = now.filter(|now| self.shown.as_ref() != Some(now)) {
                self.shown = Some(now.clone());
                return Some((now.0, self));
            }
            // Until the view changes, or the owner can be asked again.
            if !wait.is_zero() && matches!(timeout(wait, self.events.next()).await, Ok(None)) {
                return None;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_spawn_request_survives_the_wire_and_hostile_bytes_are_refused_not_trusted() {
        let labels = |pairs: &[(&str, &str)]| pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        let placement = Placement {
            required: labels(&[("zone", "a")]),
            preferred: labels(&[("ssd", "1"), ("x", "")]),
            ..Default::default()
        };
        for (key, passed, lookup_only) in [
            (None, vec![], false),
            (Some("user 7".to_string()), vec!["n1".to_string(), "n2".to_string()], false),
            (Some("user 8".to_string()), vec![], true),
        ] {
            let request = SpawnRequest {
                kind: "session".into(),
                key,
                placement: Arc::new(placement.clone()),
                passed,
                args: Bytes::from_static(b"args"),
                lookup_only,
            };
            let wire = request.encode();
            let back = SpawnRequest::decode(wire.clone()).unwrap();
            assert_eq!(
                (&back.kind, &back.key, &*back.placement, &back.passed, &back.args, back.lookup_only),
                (&request.kind, &request.key, &placement, &request.passed, &request.args, request.lookup_only)
            );
            // Everything before the args is needed: any shorter body is refused.
            for cut in 0..wire.len() - request.args.len() {
                assert!(SpawnRequest::decode(wire.slice(..cut)).is_none(), "cut at {cut}");
            }
            let mut read = BytesMut::with_capacity(64 << 10);
            read.extend_from_slice(&wire);
            let args = SpawnRequest::decode(read.freeze()).unwrap().args;
            assert_eq!(BytesMut::from(args).capacity(), 4, "the args pin the frame's read buffer");
        }
        // The bytes a peer reads. When this fails you changed them: bump `axon_net::VERSIONS`.
        let placement = Arc::new(Placement { required: labels(&[("z", "a")]), ..Default::default() });
        let (key, passed, args) = (Some("7".into()), vec!["p".into()], Bytes::from_static(b"x"));
        let request = SpawnRequest { kind: "k".into(), key, placement, passed, args, lookup_only: false };
        assert_eq!(axon_net::VERSIONS, 8..=8, "the wire version moved: re-pin the bytes below");
        assert_eq!(
            &request.encode()[..],
            [1, 0, 1, b'k', 0, 1, b'7', 0, 1, 0, 1, b'z', 0, 1, b'a', 0, 0, 0, 1, 0, 1, b'p', b'x']
        );
        let route = Route { incarnation: 9, epoch: 0, protocol: 3, endpoints: [(17, 2, Lane::Bulk)].into() };
        let placed = Placed { route, epoch: Some(5), started: true }.encode();
        assert_eq!(&placed[..], [0, 0, 0, 0, 0, 0, 0, 5, 1, 0, 0, 0, 0, 0, 0, 0, 3, 0, 0, 0, 0, 0, 0, 0, 17, 0, 2, 2]);
        let back = Placed::decode(9, placed.clone()).unwrap();
        assert_eq!((back.epoch, back.started, back.route.protocol), (Some(5), true, 3));
        assert_eq!((back.route.incarnation, &back.route.endpoints[..]), (9, &[(17, 2, Lane::Bulk)][..]));
        for cut in 0..placed.len() {
            assert!(Placed::decode(9, placed.slice(..cut)).is_none(), "cut at {cut}");
        }

        // A label count that promises more than the body holds, and text that is not UTF-8.
        assert!(SpawnRequest::decode(Bytes::from_static(&[0, 0, 1, b'k', 0, 0, 0xFF, 0xFF])).is_none());
        assert!(SpawnRequest::decode(Bytes::from_static(&[0, 0, 1, 0xFF, 0, 0, 0, 0, 0, 0])).is_none());
        let mut state = 0x9E37_79B9_7F4A_7C15u64;
        for len in 0..2000usize {
            let body: Vec<u8> = (0..len % 97)
                .map(|_| {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    (state >> if len % 2 == 0 { 0 } else { 61 }) as u8
                })
                .collect();
            if let Some(request) = SpawnRequest::decode(body.into()) {
                let again = SpawnRequest::decode(request.encode()).unwrap();
                assert_eq!(
                    (again.kind, again.key, again.placement, again.passed),
                    (request.kind, request.key, request.placement, request.passed)
                );
            }
        }
        assert_eq!(SpawnRefusal::from_code(200), SpawnRefusal::Failed);
    }

    /// `lose` on the renew task and a start answered from the hold look at `leases` and `lost` at once, on two
    /// threads: the start either finds the due entry, whose fence `lose` shuts, or the epoch lost. Never neither, which
    /// would build a fresh `lease_grace` fence on the epoch just lost, past the acceptors' lease.
    #[tokio::test]
    #[expect(clippy::disallowed_methods, reason = "the test runs real threads")]
    async fn a_start_from_the_hold_never_fences_anew_an_epoch_lose_takes() {
        use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
        let mut transport = axon_net::Config::new("a", axon_net::SharedSecret::new(*b"0123456789abcdef0123").unwrap());
        transport.allow_plaintext = true;
        let cfg = crate::ClusterConfig::new("127.0.0.1:0".parse().unwrap(), transport, crate::MemoryDiscovery::new());
        let system = ActorSystem::builder().build().unwrap();
        let cluster = Cluster::start(&system, cfg).await.unwrap();
        let (inner, clock, name) = (&cluster.0, system.clock(), Arc::<str>::from("k/x"));
        const ROUNDS: usize = 20_000;
        let (go, done, fresh) = (AtomicUsize::new(0), AtomicUsize::new(0), AtomicUsize::new(0));
        let started = parking_lot::Mutex::new(None);
        // Three threads take turns: on two cores a spinning waiter would hold one for its whole time slice.
        let wait = |at: &AtomicUsize, n: usize| {
            while at.load(SeqCst) < n {
                std::thread::yield_now();
            }
        };
        std::thread::scope(|s| {
            s.spawn(|| {
                for round in 1..=ROUNDS {
                    wait(&go, round);
                    // The two threads meet at every offset within a few hundred spins.
                    (0..round % 97).for_each(|_| std::hint::spin_loop());
                    inner.lose();
                    done.fetch_add(1, SeqCst);
                }
            });
            s.spawn(|| {
                let name = name.clone();
                for round in 1..=ROUNDS {
                    wait(&go, round);
                    *started.lock() = inner.hold(&name, round as u64, Instant::now(), clock).ok();
                    done.fetch_add(1, SeqCst);
                }
            });
            for round in 1..=ROUNDS {
                let (until, epoch) = (Instant::now(), round as u64);
                let lease = Lease {
                    epoch,
                    fence: Fence::new(clock, Duration::from_secs(60)),
                    until,
                    fence_until: until,
                    granted: until,
                    standalone: false,
                    liveness: None,
                    loss: Arc::new(LeaseLoss::default()),
                };
                inner.leases.insert(name.clone(), lease);
                go.store(round, SeqCst);
                wait(&done, 2 * round);
                if started.lock().take().is_some_and(|fence| fence.is_open()) {
                    fresh.fetch_add(1, SeqCst);
                }
                inner.leases.clear();
            }
        });
        assert_eq!(fresh.load(SeqCst), 0, "of {ROUNDS} starts racing lose(), these fenced the lost epoch anew");
        system.shutdown().await.unwrap();
    }
}
