//! Stabilized consistent-hash partition assignment over cluster membership.
//!
//! [`PartitionMap`] assigns partitions `0..partitions` across admitted live members using
//! deterministic rendezvous hashing while absorbing startup waves (`view_settle`) and newcomer
//! join/leave flaps (`join_hold`). Member departures and unreachability are applied immediately for
//! fast crash failover, and observing a newer incarnation with this node's own `node_id` latches
//! displacement (`is_displaced() == true`) and clears `owned_by_self()` immediately.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use parking_lot::Mutex;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep_until};

use crate::placement::{Placement, fnv_slice};
use crate::{Cluster, ClusterError, MemberChange, MembershipEvent, MembershipSubscription, View};

const PARTITION_SCOPE: u64 = 0xcbf2_9ce4_8422_2325;
const TLS_CACHE_SLOTS: usize = 8;

static NEXT_MAP_ID: AtomicU64 = AtomicU64::new(1);

/// Configuration for [`PartitionMap::start`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PartitionConfig {
    /// Total partition count (`0..partitions`). Must be at least 1.
    pub partitions: u32,
    /// Maximum time [`PartitionMap::start`] waits for this node to appear in the cluster view.
    pub view_wait: Duration,
    /// Quiet period at startup after admitted membership stops changing before returning the
    /// initial snapshot.
    pub view_settle: Duration,
    /// Hold-down applied to newcomers joining after startup so brief flaps do not churn partition
    /// ownership. Leaves are always applied immediately.
    pub join_hold: Duration,
}

impl Default for PartitionConfig {
    fn default() -> Self {
        Self {
            partitions: 64,
            view_wait: Duration::from_secs(10),
            view_settle: Duration::from_millis(500),
            join_hold: Duration::from_secs(5),
        }
    }
}

impl PartitionConfig {
    pub fn new(partitions: u32) -> Self {
        Self { partitions, ..Self::default() }
    }

    pub fn with_partitions(mut self, partitions: u32) -> Self {
        self.partitions = partitions;
        self
    }

    pub fn with_view_wait(mut self, view_wait: Duration) -> Self {
        self.view_wait = view_wait;
        self
    }

    pub fn with_view_settle(mut self, view_settle: Duration) -> Self {
        self.view_settle = view_settle;
        self
    }

    pub fn with_join_hold(mut self, join_hold: Duration) -> Self {
        self.join_hold = join_hold;
        self
    }
}

/// Immutable snapshot of consistent-hash partition ownership and displacement state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PartitionSnapshot {
    /// Monotonically increasing revision bumped on every ownership or displacement transition.
    pub revision: u64,
    /// Assigned owner node id for each partition `0..partitions`, or `None` when no active member exists.
    pub owners: Arc<[Option<Arc<str>>]>,
    /// Sorted partition indices owned by this node (always empty when `displaced` is `true`).
    pub owned_by_self: Arc<[u32]>,
    /// True once another incarnation with this node's own `node_id` has been observed in the view.
    pub displaced: bool,
    /// Sorted active member ids participating in consistent-hash assignment.
    pub active_members: Arc<[Arc<str>]>,
}

impl PartitionSnapshot {
    /// Returns the owner of `partition`, or `None` if out of range or no active member exists.
    #[inline]
    pub fn owner(&self, partition: u32) -> Option<Arc<str>> {
        self.owners.get(partition as usize).and_then(Clone::clone)
    }

    /// Borrows the owner node id of `partition` without cloning the `Arc<str>`.
    #[inline]
    pub fn owner_str(&self, partition: u32) -> Option<&str> {
        self.owners.get(partition as usize)?.as_deref()
    }

    /// Returns the sorted list of partitions owned by this node (empty when displaced).
    #[inline]
    pub fn owned_by_self(&self) -> Vec<u32> {
        self.owned_by_self.to_vec()
    }

    /// Borrows the sorted partition indices owned by this node without allocating a `Vec`.
    #[inline]
    pub fn owned_by_self_slice(&self) -> &[u32] {
        &self.owned_by_self
    }

    /// Returns `true` if this node currently owns `partition` (always `false` when displaced).
    #[inline]
    pub fn owns(&self, partition: u32) -> bool {
        !self.displaced && self.owned_by_self.binary_search(&partition).is_ok()
    }

    /// Total number of partitions tracked by this snapshot.
    #[inline]
    pub fn partitions(&self) -> u32 {
        self.owners.len() as u32
    }

    /// Returns `true` if this boot was displaced by a newer incarnation of the same `node_id`.
    #[inline]
    pub fn is_displaced(&self) -> bool {
        self.displaced
    }
}

type TlsSlot = (u64, u64, Option<Arc<PartitionSnapshot>>);

thread_local! {
    static SNAP_CACHE: RefCell<[TlsSlot; TLS_CACHE_SLOTS]> = const {
        RefCell::new([const { (0, 0, None) }; TLS_CACHE_SLOTS])
    };
}

struct MapInner {
    id: u64,
    partitions: u32,
    version: AtomicU64,
    displaced: AtomicBool,
    current: Mutex<Arc<PartitionSnapshot>>,
}

impl MapInner {
    fn publish(&self, snap: Arc<PartitionSnapshot>) {
        self.displaced.store(snap.displaced, Ordering::Release);
        let mut guard = self.current.lock();
        *guard = snap;
        self.version.fetch_add(1, Ordering::Release);
    }

    #[inline]
    fn with_snapshot<R>(&self, f: impl FnOnce(&PartitionSnapshot) -> R) -> R {
        let ver = self.version.load(Ordering::Acquire);
        let slot_idx = (self.id as usize) & (TLS_CACHE_SLOTS - 1);
        let mut f_opt = Some(f);
        let cached = SNAP_CACHE.try_with(|cell| {
            if let Ok(slots) = cell.try_borrow() {
                let slot = &slots[slot_idx];
                if slot.0 == self.id
                    && slot.1 == ver
                    && let Some(snap) = slot.2.as_ref()
                {
                    let cb = f_opt.take().expect("called once");
                    return Some(cb(snap));
                }
            }
            let Ok(mut slots) = cell.try_borrow_mut() else {
                return None;
            };
            let (actual_ver, arc) = {
                let guard = self.current.lock();
                (self.version.load(Ordering::Acquire), guard.clone())
            };
            slots[slot_idx] = (self.id, actual_ver, Some(arc));
            if let Some(snap) = slots[slot_idx].2.as_ref() {
                let cb = f_opt.take().expect("called once");
                return Some(cb(snap));
            }
            None
        });
        if let Ok(Some(res)) = cached {
            return res;
        }
        let snap = self.current.lock().clone();
        let cb = f_opt.take().expect("fallback called once");
        cb(&snap)
    }
}

struct TaskGuard {
    map_id: u64,
    task: JoinHandle<()>,
}

impl Drop for TaskGuard {
    fn drop(&mut self) {
        self.task.abort();
        let slot_idx = (self.map_id as usize) & (TLS_CACHE_SLOTS - 1);
        let _ = SNAP_CACHE.try_with(|cell| {
            if let Ok(mut slots) = cell.try_borrow_mut()
                && slots[slot_idx].0 == self.map_id
            {
                slots[slot_idx] = (0, 0, None);
            }
        });
    }
}

/// Stabilized consistent-hash partition map driven by cluster membership.
///
/// Hot reads (`owner`, `owns`, `is_displaced`, `owned_by_self`) go through a lock-free per-thread
/// snapshot cache backed by an atomic version counter. Cloning shares the underlying background task
/// and gives each clone an independent cursor for [`changed`](Self::changed). Dropping the last
/// clone stops the background task.
#[derive(Clone)]
pub struct PartitionMap {
    inner: Arc<MapInner>,
    rx: watch::Receiver<Arc<PartitionSnapshot>>,
    _guard: Arc<TaskGuard>,
}

impl fmt::Debug for PartitionMap {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.inner.with_snapshot(|snap| {
            f.debug_struct("PartitionMap")
                .field("partitions", &self.inner.partitions)
                .field("revision", &snap.revision)
                .field("active_members", &snap.active_members.len())
                .field("owned_by_self", &snap.owned_by_self.len())
                .field("displaced", &snap.displaced)
                .finish()
        })
    }
}

impl PartitionMap {
    /// Waits for this node to appear in the cluster view (up to `cfg.view_wait`) and for initial
    /// membership to settle (`cfg.view_settle`), then starts continuous stabilized partition
    /// tracking for members matching `placement`.
    pub async fn start(cluster: &Cluster, placement: Placement, cfg: PartitionConfig) -> Result<Self, ClusterError> {
        if cfg.partitions == 0 {
            return Err(ClusterError::Config("PartitionConfig::partitions must be at least 1"));
        }
        let identity = cluster.identity();
        let self_id: Arc<str> = Arc::from(identity.node_id.as_str());
        let self_incarnation = identity.incarnation;
        let mut events = cluster.subscribe();
        let mut displaced = false;

        // 1. Wait for self (or displacement) in the membership view within `cfg.view_wait`.
        let wait_deadline = Instant::now() + cfg.view_wait;
        let mut current_view = cluster.view();
        loop {
            if check_view_displaced(&current_view, &self_id, self_incarnation) {
                displaced = true;
                break;
            }
            if current_view.get(&self_id).is_some() {
                break;
            }
            match tokio::time::timeout_at(wait_deadline, events.next()).await {
                Ok(Some(ev)) => {
                    if let Some(v) = apply_event_view(&ev, &self_id, self_incarnation, &mut displaced) {
                        current_view = v;
                    }
                }
                Ok(None) => return Err(ClusterError::Closed),
                Err(_) => return Err(ClusterError::NoCandidate),
            }
        }

        // 2. Startup settle: let initial cohort arrive before computing the first ownership map.
        let mut active = admitted_members(&current_view, &placement);
        if !cfg.view_settle.is_zero() {
            let mut settle_at = Instant::now() + cfg.view_settle;
            loop {
                tokio::select! {
                    ev = events.next() => match ev {
                        Some(ev) => {
                            if let Some(v) = apply_event_view(&ev, &self_id, self_incarnation, &mut displaced) {
                                let next_admitted = admitted_members(&v, &placement);
                                if next_admitted != active {
                                    active = next_admitted;
                                    settle_at = Instant::now() + cfg.view_settle;
                                }
                            }
                        }
                        None => return Err(ClusterError::Closed),
                    },
                    _ = sleep_until(settle_at) => break,
                }
            }
        }

        let id = NEXT_MAP_ID.fetch_add(1, Ordering::Relaxed);
        let initial = Arc::new(compute_snapshot(1, cfg.partitions, &active, &self_id, displaced));
        let inner = Arc::new(MapInner {
            id,
            partitions: cfg.partitions,
            version: AtomicU64::new(1),
            displaced: AtomicBool::new(displaced),
            current: Mutex::new(initial.clone()),
        });
        let (tx, rx) = watch::channel(initial);
        let task = tokio::spawn(run_partition_loop(
            events,
            placement,
            cfg,
            self_id,
            self_incarnation,
            active,
            displaced,
            inner.clone(),
            tx,
        ));
        Ok(Self { inner, rx, _guard: Arc::new(TaskGuard { map_id: id, task }) })
    }

    /// Returns the total partition count configured for this map.
    #[inline]
    pub fn partitions(&self) -> u32 {
        self.inner.partitions
    }

    /// Returns the monotonically increasing revision of the latest snapshot.
    #[inline]
    pub fn revision(&self) -> u64 {
        self.inner.with_snapshot(|s| s.revision)
    }

    /// Returns the assigned owner of `partition`, or `None` if out of range or no active members exist.
    #[inline]
    pub fn owner(&self, partition: u32) -> Option<Arc<str>> {
        self.inner.with_snapshot(|s| s.owner(partition))
    }

    /// Returns `true` if this node currently owns `partition` (always `false` when displaced),
    /// with zero heap allocations and no shared lock on the hot path.
    #[inline]
    pub fn owns(&self, partition: u32) -> bool {
        self.inner.with_snapshot(|s| s.owns(partition))
    }

    /// Returns the sorted partitions currently owned by this node (empty if displaced).
    #[inline]
    pub fn owned_by_self(&self) -> Vec<u32> {
        self.inner.with_snapshot(PartitionSnapshot::owned_by_self)
    }

    /// Returns `true` if a newer incarnation with this node's `node_id` has joined the view.
    #[inline]
    pub fn is_displaced(&self) -> bool {
        self.inner.displaced.load(Ordering::Acquire)
    }

    /// Returns the latest [`PartitionSnapshot`].
    #[inline]
    pub fn snapshot(&self) -> PartitionSnapshot {
        self.inner.with_snapshot(Clone::clone)
    }

    /// Waits for the next ownership or displacement change and returns the updated snapshot,
    /// or `None` if the cluster shut down.
    pub async fn changed(&mut self) -> Option<PartitionSnapshot> {
        self.rx.changed().await.ok().map(|()| (**self.rx.borrow_and_update()).clone())
    }
}

fn check_view_displaced(view: &View, self_id: &str, self_incarnation: u128) -> bool {
    self_incarnation != 0
        && view.get(self_id).is_some_and(|m| m.record.incarnation != 0 && m.record.incarnation != self_incarnation)
}

fn apply_event_view(
    event: &MembershipEvent,
    self_id: &str,
    self_incarnation: u128,
    displaced: &mut bool,
) -> Option<Arc<View>> {
    match event {
        MembershipEvent::Changes { view, changes } => {
            if self_incarnation != 0 {
                for ch in changes.iter() {
                    if let MemberChange::Replaced { current, .. } | MemberChange::Joined(current) = ch
                        && current.id == self_id
                        && current.incarnation != 0
                        && current.incarnation != self_incarnation
                    {
                        *displaced = true;
                    }
                }
            }
            if check_view_displaced(view, self_id, self_incarnation) {
                *displaced = true;
            }
            Some(view.clone())
        }
        MembershipEvent::Snapshot(view) | MembershipEvent::Resync(view) => {
            if check_view_displaced(view, self_id, self_incarnation) {
                *displaced = true;
            }
            Some(view.clone())
        }
        MembershipEvent::Unavailable(_) => None,
    }
}

fn admitted_members(view: &View, placement: &Placement) -> BTreeMap<Arc<str>, u128> {
    let mut map = BTreeMap::new();
    for m in &view.members {
        if m.available() && placement.admits_in(view, &m.record) {
            map.insert(Arc::from(m.record.id.as_str()), m.record.incarnation);
        }
    }
    map
}

/// Computes the deterministic rendezvous owner for `partition` over sorted `members`.
/// Because `members` is sorted in ascending lexicographical order, an earlier member always wins
/// exact score ties (`member < best_member`), so strict `score > best_score` preserves exact tie-breaking.
#[inline]
fn rendezvous_owner_idx(partition: u32, member_bytes: &[&[u8]]) -> Option<usize> {
    if member_bytes.is_empty() {
        return None;
    }
    let prefix = fnv_slice(PARTITION_SCOPE, &partition.to_be_bytes());
    let mut best_idx = 0usize;
    let mut best_score = fnv_slice(prefix, member_bytes[0]);
    for (idx, &bytes) in member_bytes.iter().enumerate().skip(1) {
        let score = fnv_slice(prefix, bytes);
        if score > best_score {
            best_score = score;
            best_idx = idx;
        }
    }
    Some(best_idx)
}

fn compute_snapshot(
    revision: u64,
    partitions: u32,
    active: &BTreeMap<Arc<str>, u128>,
    self_id: &Arc<str>,
    displaced: bool,
) -> PartitionSnapshot {
    let active_members: Arc<[Arc<str>]> = active.keys().cloned().collect();
    let member_bytes: Vec<&[u8]> = active_members.iter().map(|m| m.as_bytes()).collect();
    let self_idx = if displaced { None } else { active_members.binary_search(self_id).ok() };
    let mut owners = Vec::with_capacity(partitions as usize);
    let mut owned = Vec::with_capacity(if self_idx.is_some() && !active_members.is_empty() {
        (partitions as usize / active_members.len()).saturating_add(16)
    } else {
        0
    });
    for p in 0..partitions {
        match rendezvous_owner_idx(p, &member_bytes) {
            Some(idx) => {
                if self_idx == Some(idx) {
                    owned.push(p);
                }
                owners.push(Some(active_members[idx].clone()));
            }
            None => owners.push(None),
        }
    }
    PartitionSnapshot { revision, owners: owners.into(), owned_by_self: owned.into(), displaced, active_members }
}

#[allow(clippy::too_many_arguments)]
async fn run_partition_loop(
    mut events: MembershipSubscription,
    placement: Placement,
    cfg: PartitionConfig,
    self_id: Arc<str>,
    self_incarnation: u128,
    mut active: BTreeMap<Arc<str>, u128>,
    mut displaced: bool,
    inner: Arc<MapInner>,
    tx: watch::Sender<Arc<PartitionSnapshot>>,
) {
    let mut pending_joins: BTreeMap<Arc<str>, (u128, Instant)> = BTreeMap::new();
    let mut revision = 1u64;

    loop {
        let next_admit = pending_joins.values().map(|(_, at)| *at).min();
        let mut changed = false;

        tokio::select! {
            ev = events.next() => {
                let Some(ev) = ev else { return };
                let prev_displaced = displaced;
                let Some(view) = apply_event_view(&ev, &self_id, self_incarnation, &mut displaced) else {
                    continue;
                };
                if displaced != prev_displaced {
                    changed = true;
                }
                let admitted: Vec<(&str, u128)> = view
                    .members
                    .iter()
                    .filter(|m| m.available() && placement.admits_in(&view, &m.record))
                    .map(|m| (m.record.id.as_str(), m.record.incarnation))
                    .collect();
                let now = Instant::now();

                // 1. Apply leaves IMMEDIATELY for instant crash failover (`admitted` is sorted by id).
                let before_active = active.len();
                active.retain(|id, _| admitted.binary_search_by_key(&id.as_ref(), |&(k, _)| k).is_ok());
                if active.len() != before_active {
                    changed = true;
                }
                // Cancel pending join holds for members that departed before hold expiry.
                if !pending_joins.is_empty() {
                    pending_joins.retain(|id, _| admitted.binary_search_by_key(&id.as_ref(), |&(k, _)| k).is_ok());
                }

                // 2. Hold newcomers out of ownership for `cfg.join_hold`.
                for (id_str, inc) in admitted {
                    if let Some(cur_inc) = active.get_mut(id_str) {
                        *cur_inc = inc;
                        continue;
                    }
                    if cfg.join_hold.is_zero() {
                        active.insert(Arc::from(id_str), inc);
                        changed = true;
                    } else if let Some((pending_inc, admit_at)) = pending_joins.get_mut(id_str) {
                        if *pending_inc != inc {
                            *pending_inc = inc;
                            *admit_at = now + cfg.join_hold;
                        }
                    } else {
                        pending_joins.insert(Arc::from(id_str), (inc, now + cfg.join_hold));
                    }
                }
            }
            _ = sleep_until(next_admit.unwrap_or_else(Instant::now)), if next_admit.is_some() => {
                let now = Instant::now();
                let mut promoted = Vec::new();
                for (id, &(inc, at)) in &pending_joins {
                    if at <= now {
                        promoted.push((id.clone(), inc));
                    }
                }
                for (id, inc) in promoted {
                    pending_joins.remove(&id);
                    active.insert(id, inc);
                    changed = true;
                }
            }
        }

        if changed {
            revision += 1;
            let next_snap = Arc::new(compute_snapshot(revision, cfg.partitions, &active, &self_id, displaced));
            inner.publish(next_snap.clone());
            if tx.send(next_snap).is_err() {
                return;
            }
        }
    }
}
