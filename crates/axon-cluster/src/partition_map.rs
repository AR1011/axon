//! Stabilized consistent-hash partition assignment over cluster membership.
//!
//! [`PartitionMap`] assigns partitions `0..partitions` across admitted live members using
//! deterministic rendezvous hashing while absorbing startup waves (`view_settle`) and newcomer
//! join/leave flaps (`join_hold`). Member departures and unreachability are applied immediately for
//! fast crash failover, and observing a newer incarnation with this node's own `node_id` latches
//! displacement (`is_displaced() == true`) and clears `owned_by_self()` immediately.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep_until};

use crate::placement::{Placement, fnv};
use crate::{Cluster, ClusterError, MemberChange, MembershipEvent, MembershipSubscription, View};

const PARTITION_SCOPE: u64 = 0xcbf2_9ce4_8422_2325;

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
    pub fn owner(&self, partition: u32) -> Option<Arc<str>> {
        self.owners.get(partition as usize).and_then(Clone::clone)
    }

    /// Returns the sorted list of partitions owned by this node (empty when displaced).
    pub fn owned_by_self(&self) -> Vec<u32> {
        self.owned_by_self.to_vec()
    }

    /// Returns `true` if this boot was displaced by a newer incarnation of the same `node_id`.
    pub fn is_displaced(&self) -> bool {
        self.displaced
    }
}

struct TaskGuard(JoinHandle<()>);

impl Drop for TaskGuard {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Stabilized consistent-hash partition map driven by cluster membership.
///
/// Cloning shares the underlying background task and gives each clone an independent cursor for
/// [`changed`](Self::changed). Dropping the last clone stops the background task.
#[derive(Clone)]
pub struct PartitionMap {
    rx: watch::Receiver<PartitionSnapshot>,
    _guard: Arc<TaskGuard>,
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

        let initial = compute_snapshot(1, cfg.partitions, &active, &self_id, displaced);
        let (tx, rx) = watch::channel(initial);
        let task =
            tokio::spawn(run_partition_loop(events, placement, cfg, self_id, self_incarnation, active, displaced, tx));
        Ok(Self { rx, _guard: Arc::new(TaskGuard(task)) })
    }

    /// Returns the assigned owner of `partition`, or `None` if out of range or no active members exist.
    pub fn owner(&self, partition: u32) -> Option<Arc<str>> {
        self.rx.borrow().owner(partition)
    }

    /// Returns the sorted partitions currently owned by this node (empty if displaced).
    pub fn owned_by_self(&self) -> Vec<u32> {
        self.rx.borrow().owned_by_self()
    }

    /// Returns `true` if a newer incarnation with this node's `node_id` has joined the view.
    pub fn is_displaced(&self) -> bool {
        self.rx.borrow().is_displaced()
    }

    /// Returns the latest [`PartitionSnapshot`].
    pub fn snapshot(&self) -> PartitionSnapshot {
        self.rx.borrow().clone()
    }

    /// Waits for the next ownership or displacement change and returns the updated snapshot,
    /// or `None` if the cluster shut down.
    pub async fn changed(&mut self) -> Option<PartitionSnapshot> {
        self.rx.changed().await.ok().map(|()| self.rx.borrow_and_update().clone())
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

fn rendezvous_owner(partition: u32, members: &[Arc<str>]) -> Option<Arc<str>> {
    if members.is_empty() {
        return None;
    }
    let prefix = fnv(PARTITION_SCOPE, partition.to_be_bytes().into_iter());
    let mut best: Option<(u64, &Arc<str>)> = None;
    for member in members {
        let score = fnv(prefix, member.as_bytes().iter().copied());
        let wins = match best {
            None => true,
            Some((best_score, best_member)) => score > best_score || (score == best_score && member < best_member),
        };
        if wins {
            best = Some((score, member));
        }
    }
    best.map(|(_, m)| m.clone())
}

fn compute_snapshot(
    revision: u64,
    partitions: u32,
    active: &BTreeMap<Arc<str>, u128>,
    self_id: &Arc<str>,
    displaced: bool,
) -> PartitionSnapshot {
    let active_members: Arc<[Arc<str>]> = active.keys().cloned().collect();
    let mut owners = Vec::with_capacity(partitions as usize);
    let mut owned = Vec::new();
    for p in 0..partitions {
        let owner = rendezvous_owner(p, &active_members);
        if !displaced && owner.as_ref().is_some_and(|o| *o == *self_id) {
            owned.push(p);
        }
        owners.push(owner);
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
    tx: watch::Sender<PartitionSnapshot>,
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
                let admitted = admitted_members(&view, &placement);
                let now = Instant::now();

                // 1. Apply leaves IMMEDIATELY for instant crash failover.
                let before_active = active.len();
                active.retain(|id, _| admitted.contains_key(id));
                if active.len() != before_active {
                    changed = true;
                }
                // Cancel pending join holds for members that departed before hold expiry.
                pending_joins.retain(|id, _| admitted.contains_key(id));

                // 2. Hold newcomers out of ownership for `cfg.join_hold`.
                for (id, inc) in admitted {
                    if let Some(cur_inc) = active.get_mut(&id) {
                        *cur_inc = inc;
                        continue;
                    }
                    if cfg.join_hold.is_zero() {
                        active.insert(id, inc);
                        changed = true;
                    } else if let Some((pending_inc, admit_at)) = pending_joins.get_mut(&id) {
                        if *pending_inc != inc {
                            *pending_inc = inc;
                            *admit_at = now + cfg.join_hold;
                        }
                    } else {
                        pending_joins.insert(id, (inc, now + cfg.join_hold));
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
            let next_snap = compute_snapshot(revision + 1, cfg.partitions, &active, &self_id, displaced);
            let same_state = {
                let cur = tx.borrow();
                cur.owners == next_snap.owners
                    && cur.owned_by_self == next_snap.owned_by_self
                    && cur.displaced == next_snap.displaced
                    && cur.active_members == next_snap.active_members
            };
            if !same_state {
                revision += 1;
                if tx.send(next_snap).is_err() {
                    return;
                }
            }
        }
    }
}
