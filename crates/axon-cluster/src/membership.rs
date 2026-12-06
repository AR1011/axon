//! The local view of the cluster: the discovery snapshot plus this node's own reachability
//! observations. It is observer-local, never a consensus view.

use std::collections::{BTreeMap, VecDeque};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::task::{Context, Poll};

use axon::Stream;
use axon_net::PeerPrincipal;
use parking_lot::Mutex;
use tokio::sync::broadcast::{self, error::RecvError};

use crate::WeakCluster;
use crate::discovery::{LEAVE_REASON, LIFECYCLE, NodeRecord, Snapshot};
use crate::placement::{Candidates, Placement};

/// The reason a cached view is stale, until a discovery error takes its place.
pub(crate) const CACHED: &str = "cached";

#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub struct Member {
    pub record: NodeRecord,
    /// False once this node lost its session to the member and could not redial it.
    pub reachable: bool,
}

impl Member {
    /// Eligible as a routing or placement target.
    pub fn available(&self) -> bool {
        self.reachable && !self.record.draining()
    }
}

#[derive(Clone, Debug, Default)]
pub struct View {
    pub sequence: u64,
    pub revision: u64,
    /// Sorted by node id.
    pub members: Vec<Member>,
    /// Verified peer principals learned from authenticated TLS handshakes, keyed by node id.
    /// Never populated from self-asserted discovery metadata.
    pub(crate) principals: BTreeMap<String, PeerPrincipal>,
    /// Set while discovery is failing; the members are the last good snapshot.
    pub stale: Option<String>,
    /// Loaded from `ClusterConfig::view_store` at start, until the first live snapshot.
    pub cached: bool,
    /// Worked out by the owner lookups made in this view.
    pub(crate) candidates: Candidates,
}

impl View {
    pub fn get(&self, id: &str) -> Option<&Member> {
        self.index(id).ok().map(|i| &self.members[i])
    }

    /// Verified TLS peer principal for `id`, if learned from an authenticated session (or this node's own TLS cert).
    pub fn principal(&self, id: &str) -> Option<&PeerPrincipal> {
        self.principals.get(id)
    }

    /// Where `id` is in `members`, or would go.
    fn index(&self, id: &str) -> Result<usize, usize> {
        self.members.binary_search_by(|m| m.record.id.as_str().cmp(id))
    }

    /// The available members that carry every `required` label and `required_principals` of `placement`, in id order.
    pub(crate) fn admitted(&self, placement: &Placement) -> impl Iterator<Item = &Member> {
        self.members.iter().filter(|m| m.available() && placement.admits_in(self, &m.record))
    }
}

/// The live set of the available nodes that carry every label a placement requires, from
/// [`Cluster::nodes`](crate::Cluster::nodes). Each call reads the view as it is then and sends nothing. It holds the
/// cluster weakly: once the cluster is gone the set is empty.
#[derive(Clone, Debug)]
pub struct Nodes {
    cluster: WeakCluster,
    placement: Placement,
}

/// A node that joined or left a [`Nodes`] set.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NodeChange {
    Joined(Arc<str>),
    Left(Arc<str>),
}

/// Lifecycle transition of a node matching a [`Nodes`] placement, distinguishing cooperative drain
/// from departure or unreachability.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NodeLifecycle {
    Joined(Arc<str>),
    Draining(Arc<str>),
    Left(Arc<str>),
}

impl Nodes {
    pub(crate) fn new(cluster: WeakCluster, placement: &Placement) -> Self {
        Self { cluster, placement: placement.clone() }
    }

    fn view(&self) -> Option<Arc<View>> {
        self.cluster.upgrade().map(|c| c.view())
    }

    /// The members, in id order.
    pub fn ids(&self) -> Vec<Arc<str>> {
        self.view().map(|view| view.admitted_cached(&self.placement).to_vec()).unwrap_or_default()
    }

    /// Reachable members matching this placement whose lifecycle is currently draining, in id order.
    pub fn draining_ids(&self) -> Vec<Arc<str>> {
        let Some(view) = self.view() else { return Vec::new() };
        view.members
            .iter()
            .filter(|m| m.reachable && m.record.draining() && self.placement.admits_in(&view, &m.record))
            .map(|m| Arc::<str>::from(m.record.id.as_str()))
            .collect()
    }

    /// The members ranked for `key` by rendezvous hashing, first choice first: the same on every node with the same
    /// view, and a member leaving moves only the keys it led.
    pub fn order(&self, key: &str) -> Vec<Arc<str>> {
        let Some(view) = self.view() else { return Vec::new() };
        let admitted = view.admitted_cached(&self.placement);
        crate::placement::order_arcs(key, &admitted)
    }

    /// `Joined` for each member now, in id order, then each change as the view moves: `Left` for each node gone, then
    /// `Joined` for each new one. A subscriber that falls behind gets the difference to the view it resyncs to, so it
    /// always ends at the view's set. `None` once the cluster shuts down, and at once for a set made after that.
    pub fn changes(&self) -> NodeChanges {
        NodeChanges {
            events: self.cluster.upgrade().and_then(|c| c.0.engine.membership.subscribe_open()),
            placement: self.placement.clone(),
            reported: Vec::new(),
            pending: VecDeque::new(),
        }
    }

    /// Lifecycle stream distinguishing [`NodeLifecycle::Draining`] from [`NodeLifecycle::Left`].
    /// Yields `Joined` for each active member now and `Draining` for each draining reachable member now,
    /// then transitions as the view changes. `None` once the cluster shuts down.
    pub fn lifecycle_changes(&self) -> NodeLifecycleChanges {
        NodeLifecycleChanges {
            events: self.cluster.upgrade().and_then(|c| c.0.engine.membership.subscribe_open()),
            placement: self.placement.clone(),
            reported: BTreeMap::new(),
            pending: VecDeque::new(),
        }
    }
}

/// The lifecycle changes of a [`Nodes`] set, an `axon::Stream` for `cx.attach`. Holds the membership, never the cluster.
pub struct NodeLifecycleChanges {
    events: Option<MembershipSubscription>,
    placement: Placement,
    /// Reachable matching members reported so far: `true` = draining, `false` = active.
    reported: BTreeMap<Arc<str>, bool>,
    pending: VecDeque<NodeLifecycle>,
}

impl NodeLifecycleChanges {
    pub async fn next(&mut self) -> Option<NodeLifecycle> {
        std::future::poll_fn(|cx| Pin::new(&mut *self).poll_next(cx)).await
    }

    fn diff(&mut self, view: &View) {
        let mut now: BTreeMap<Arc<str>, bool> = BTreeMap::new();
        for m in &view.members {
            if m.reachable && self.placement.admits_in(view, &m.record) {
                now.insert(Arc::<str>::from(m.record.id.as_str()), m.record.draining());
            }
        }
        let mut draining = Vec::new();
        let mut joined = Vec::new();
        for id in self.reported.keys() {
            if !now.contains_key(id) {
                self.pending.push_back(NodeLifecycle::Left(id.clone()));
            }
        }
        for (id, &is_draining) in &now {
            match self.reported.get(id) {
                None => {
                    if is_draining {
                        draining.push(id.clone());
                    } else {
                        joined.push(id.clone());
                    }
                }
                Some(&was_draining) if was_draining != is_draining => {
                    if is_draining {
                        draining.push(id.clone());
                    } else {
                        joined.push(id.clone());
                    }
                }
                Some(_) => {}
            }
        }
        self.pending.extend(draining.into_iter().map(NodeLifecycle::Draining));
        self.pending.extend(joined.into_iter().map(NodeLifecycle::Joined));
        self.reported = now;
    }
}

impl Stream for NodeLifecycleChanges {
    type Item = NodeLifecycle;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<NodeLifecycle>> {
        loop {
            if let Some(change) = self.pending.pop_front() {
                return Poll::Ready(Some(change));
            }
            let Some(events) = &mut self.events else { return Poll::Ready(None) };
            match std::task::ready!(Pin::new(events).poll_next(cx)) {
                Some(
                    MembershipEvent::Snapshot(view)
                    | MembershipEvent::Changes { view, .. }
                    | MembershipEvent::Resync(view),
                ) => self.diff(&view),
                Some(MembershipEvent::Unavailable(_)) => {}
                None => self.events = None,
            }
        }
    }
}

/// The changes of a [`Nodes`] set, an `axon::Stream` for `cx.attach`. Holds the membership, never the cluster.
pub struct NodeChanges {
    events: Option<MembershipSubscription>,
    placement: Placement,
    /// Sorted by node id.
    reported: Vec<Arc<str>>,
    /// One view's difference to what was reported, at most twice `max_nodes`.
    pending: VecDeque<NodeChange>,
}

impl NodeChanges {
    pub async fn next(&mut self) -> Option<NodeChange> {
        std::future::poll_fn(|cx| Pin::new(&mut *self).poll_next(cx)).await
    }

    fn diff(&mut self, view: &View) {
        let now = view.admitted_cached(&self.placement);
        let mut joined: Vec<Arc<str>> = Vec::new();
        let (mut i, mut j) = (0, 0);
        while i < self.reported.len() && j < now.len() {
            match self.reported[i].as_ref().cmp(now[j].as_ref()) {
                std::cmp::Ordering::Equal => {
                    i += 1;
                    j += 1;
                }
                std::cmp::Ordering::Less => {
                    self.pending.push_back(NodeChange::Left(self.reported[i].clone()));
                    i += 1;
                }
                std::cmp::Ordering::Greater => {
                    joined.push(now[j].clone());
                    j += 1;
                }
            }
        }
        while i < self.reported.len() {
            self.pending.push_back(NodeChange::Left(self.reported[i].clone()));
            i += 1;
        }
        while j < now.len() {
            joined.push(now[j].clone());
            j += 1;
        }
        self.pending.extend(joined.into_iter().map(NodeChange::Joined));
        self.reported.clear();
        self.reported.extend(now.iter().cloned());
    }
}

impl Stream for NodeChanges {
    type Item = NodeChange;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<NodeChange>> {
        loop {
            if let Some(change) = self.pending.pop_front() {
                return Poll::Ready(Some(change));
            }
            let Some(events) = &mut self.events else { return Poll::Ready(None) };
            match std::task::ready!(Pin::new(events).poll_next(cx)) {
                Some(
                    MembershipEvent::Snapshot(view)
                    | MembershipEvent::Changes { view, .. }
                    | MembershipEvent::Resync(view),
                ) => self.diff(&view),
                // It carries no view, and the members stay as they were.
                Some(MembershipEvent::Unavailable(_)) => {}
                None => self.events = None,
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MemberChange {
    Joined(NodeRecord),
    /// Gone from discovery. Not proof that the process exited.
    Left(NodeRecord),
    Updated {
        previous: NodeRecord,
        current: NodeRecord,
    },
    /// Same node id, new boot.
    Replaced {
        previous: NodeRecord,
        current: NodeRecord,
    },
    Unreachable(String),
    Reachable(String),
}

#[derive(Clone, Debug)]
pub enum MembershipEvent {
    Snapshot(Arc<View>),
    Changes {
        view: Arc<View>,
        changes: Arc<[MemberChange]>,
    },
    /// The subscriber fell behind; intermediate changes are lost, never fabricated.
    Resync(Arc<View>),
    Unavailable(String),
}

#[derive(Default)]
pub(crate) struct Churn {
    pub joined: AtomicU64,
    pub left: AtomicU64,
    pub replaced: AtomicU64,
    pub unreachable: AtomicU64,
    pub discovery_errors: AtomicU64,
}

pub(crate) struct Membership {
    view: Mutex<Arc<View>>,
    /// Verified peer principals by node id `(incarnation, principal)`, retained across discovery races
    /// so handshakes arriving before discovery populates `view` still bind to the matching incarnation.
    verified: Mutex<BTreeMap<String, (u128, PeerPrincipal)>>,
    /// This node's own verified TLS principal, applied automatically to its own member entry.
    local_principal: Mutex<Option<(String, PeerPrincipal)>>,
    /// Taken when the cluster closes, which ends every subscription.
    events: Mutex<Option<broadcast::Sender<MembershipEvent>>>,
    pub churn: Churn,
}

type Events = broadcast::Receiver<MembershipEvent>;
type Next = Pin<Box<dyn Future<Output = (Result<MembershipEvent, RecvError>, Events)> + Send + Sync>>;

/// Also an `axon::Stream`, so an actor can `cx.attach` it.
pub struct MembershipSubscription {
    first: Option<Arc<View>>,
    /// Owns the receiver, which it hands back with each event.
    next: Next,
    source: Arc<Membership>,
}

// ponytail: one allocation per event, which membership's rate affords.
fn receive(mut events: Events) -> Next {
    Box::pin(async move { (events.recv().await, events) })
}

impl MembershipSubscription {
    /// The first event is always a `Snapshot`. `None` once the cluster has shut down, even while handles to it remain.
    pub async fn next(&mut self) -> Option<MembershipEvent> {
        std::future::poll_fn(|cx| Pin::new(&mut *self).poll_next(cx)).await
    }
}

impl Stream for MembershipSubscription {
    type Item = MembershipEvent;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<MembershipEvent>> {
        if let Some(view) = self.first.take() {
            return Poll::Ready(Some(MembershipEvent::Snapshot(view)));
        }
        let Poll::Ready((received, mut events)) = self.next.as_mut().poll(cx) else { return Poll::Pending };
        let event = match received {
            Ok(event) => Some(event),
            Err(RecvError::Lagged(_)) => {
                let view = self.source.view.lock();
                let sender = self.source.events.lock();
                sender.as_ref().map(|sender| {
                    events = sender.subscribe();
                    MembershipEvent::Resync(view.clone())
                })
            }
            Err(RecvError::Closed) => None,
        };
        self.next = receive(events);
        Poll::Ready(event)
    }
}

impl Membership {
    pub fn new(event_capacity: usize) -> Arc<Self> {
        let events = Mutex::new(Some(broadcast::Sender::new(event_capacity.max(1))));
        Arc::new(Self {
            view: Mutex::default(),
            verified: Mutex::default(),
            local_principal: Mutex::default(),
            events,
            churn: Churn::default(),
        })
    }

    pub fn view(&self) -> Arc<View> {
        self.view.lock().clone()
    }

    /// Once closed: the last view, then the end.
    pub fn subscribe(self: &Arc<Self>) -> MembershipSubscription {
        self.subscribe_open().unwrap_or_else(|| MembershipSubscription {
            first: Some(self.view()),
            next: receive(broadcast::channel(1).1),
            source: self.clone(),
        })
    }

    /// `None` once closed. Snapshot and cursor are taken under one lock so no change slips between them.
    pub fn subscribe_open(self: &Arc<Self>) -> Option<MembershipSubscription> {
        let view = self.view.lock();
        let events = self.events.lock().as_ref()?.subscribe();
        Some(MembershipSubscription { first: Some(view.clone()), next: receive(events), source: self.clone() })
    }

    pub fn close(&self) {
        self.events.lock().take();
    }

    fn send(&self, event: MembershipEvent) {
        if let Some(events) = &*self.events.lock() {
            let _ = events.send(event);
        }
    }

    fn publish(&self, current: &mut Arc<View>, mut next: View, event: impl FnOnce(Arc<View>) -> MembershipEvent) {
        next.sequence = current.sequence + 1;
        *current = Arc::new(next);
        self.send(event(current.clone()));
    }

    /// `nodes` must be validated, sorted and free of duplicate ids.
    pub fn apply(&self, snapshot: Snapshot) -> Arc<[MemberChange]> {
        let mut current = self.view.lock();
        let mut changes = Vec::new();
        let mut left = Vec::new();
        let mut members = Vec::with_capacity(snapshot.nodes.len());
        let old = &current.members;
        let mut oi = 0usize;
        for record in snapshot.nodes {
            while oi < old.len() && old[oi].record.id < record.id {
                left.push(MemberChange::Left(old[oi].record.clone()));
                oi += 1;
            }
            let previous = if oi < old.len() && old[oi].record.id == record.id {
                let p = &old[oi];
                oi += 1;
                Some(p)
            } else {
                None
            };
            let same_boot = previous.is_some_and(|p| p.record.incarnation == record.incarnation);
            match previous {
                None => changes.push(MemberChange::Joined(record.clone())),
                Some(p) if !same_boot => {
                    changes.push(MemberChange::Replaced { previous: p.record.clone(), current: record.clone() })
                }
                Some(p) if p.record != record => {
                    changes.push(MemberChange::Updated { previous: p.record.clone(), current: record.clone() })
                }
                Some(_) => {}
            }
            members.push(Member { reachable: !same_boot || previous.is_some_and(|p| p.reachable), record });
        }
        while oi < old.len() {
            left.push(MemberChange::Left(old[oi].record.clone()));
            oi += 1;
        }
        changes.extend(left);
        for change in &changes {
            match change {
                MemberChange::Joined(_) => self.churn.joined.fetch_add(1, Relaxed),
                MemberChange::Left(_) => self.churn.left.fetch_add(1, Relaxed),
                MemberChange::Replaced { .. } => self.churn.replaced.fetch_add(1, Relaxed),
                _ => 0,
            };
        }
        let changes: Arc<[MemberChange]> = changes.into();
        let mut principals = BTreeMap::new();
        {
            let verified = self.verified.lock();
            let local = self.local_principal.lock();
            for m in &members {
                if let Some((local_id, local_p)) = local.as_ref()
                    && *local_id == m.record.id
                {
                    principals.insert(m.record.id.clone(), local_p.clone());
                } else if let Some((inc, p)) = verified.get(&m.record.id)
                    && (*inc == 0 || m.record.incarnation == 0 || *inc == m.record.incarnation)
                {
                    principals.insert(m.record.id.clone(), p.clone());
                }
            }
        }
        if !changes.is_empty()
            || current.stale.is_some()
            || current.revision != snapshot.revision
            || current.principals != principals
        {
            let next = View { revision: snapshot.revision, members, principals, ..View::default() };
            let event_changes = changes.clone();
            self.publish(&mut current, next, |view| MembershipEvent::Changes { view, changes: event_changes });
        }
        changes
    }

    /// Records a verified peer principal learned from an authenticated TLS session for `(id, incarnation)`.
    /// No-op when `principal` is `None` and nothing is recorded, keeping plaintext views untouched.
    pub fn set_principal(&self, id: &str, incarnation: u128, principal: Option<&PeerPrincipal>) {
        let Some(principal) = principal else { return };
        {
            let mut verified = self.verified.lock();
            if verified.get(id).is_some_and(|(inc, p)| *inc == incarnation && p == principal)
                && self.view.lock().principals.get(id) == Some(principal)
            {
                return;
            }
            if verified.len() >= 8192 && !verified.contains_key(id) {
                verified.pop_first();
            }
            verified.insert(id.to_owned(), (incarnation, principal.clone()));
        }
        let mut current = self.view.lock();
        let Ok(i) = current.index(id) else { return };
        let rec_inc = current.members[i].record.incarnation;
        if rec_inc != 0 && incarnation != 0 && rec_inc != incarnation {
            return;
        }
        if current.principals.get(id) == Some(principal) {
            return;
        }
        let mut next = View::clone(&current);
        next.principals.insert(id.to_owned(), principal.clone());
        self.publish(&mut current, next, |view| MembershipEvent::Changes { view, changes: Arc::from([]) });
    }

    /// Records this node's own verified TLS principal (at start or after `set_tls`).
    pub fn set_local_principal(&self, id: &str, principal: Option<PeerPrincipal>) {
        {
            let mut local = self.local_principal.lock();
            *local = principal.as_ref().map(|p| (id.to_owned(), p.clone()));
        }
        let mut current = self.view.lock();
        let Ok(_) = current.index(id) else { return };
        if current.principals.get(id) == principal.as_ref() {
            return;
        }
        let mut next = View::clone(&current);
        match principal {
            Some(p) => {
                next.principals.insert(id.to_owned(), p);
            }
            None => {
                next.principals.remove(id);
            }
        }
        self.publish(&mut current, next, |view| MembershipEvent::Changes { view, changes: Arc::from([]) });
    }

    pub fn set_reachable(&self, id: &str, incarnation: u128, reachable: bool) {
        let mut current = self.view.lock();
        let Ok(i) = current.index(id) else { return };
        let member = &current.members[i];
        if member.reachable == reachable || member.record.incarnation != incarnation {
            return;
        }
        let mut next = View::clone(&current);
        next.members[i].reachable = reachable;
        let change = if reachable {
            MemberChange::Reachable(id.to_owned())
        } else {
            self.churn.unreachable.fetch_add(1, Relaxed);
            MemberChange::Unreachable(id.to_owned())
        };
        self.publish(&mut current, next, |view| MembershipEvent::Changes { view, changes: vec![change].into() });
    }

    /// Keeps the last good members, marked stale. Repeats of the same error are not re-announced.
    pub fn unavailable(&self, mut error: String) {
        self.churn.discovery_errors.fetch_add(1, Relaxed);
        error.truncate(error.floor_char_boundary(1024));
        let mut current = self.view.lock();
        if current.stale.as_ref() == Some(&error) {
            return;
        }
        let mut next = View::clone(&current);
        next.stale = Some(error.clone());
        self.publish(&mut current, next, |_| MembershipEvent::Unavailable(error));
    }

    /// A view from `ClusterConfig::view_store`, stale until the first live snapshot replaces it. At revision 0: the
    /// provider's own may have moved anywhere since, and a watch from 0 answers with its first view.
    pub(crate) fn cached(&self, nodes: Vec<NodeRecord>) {
        let mut current = self.view.lock();
        let changes: Arc<[_]> = nodes.iter().cloned().map(MemberChange::Joined).collect();
        let members = nodes.into_iter().map(|record| Member { record, reachable: true }).collect();
        let next = View { members, stale: Some(CACHED.into()), cached: true, ..View::default() };
        self.publish(&mut current, next, |view| MembershipEvent::Changes { view, changes });
    }

    /// This node's record as it announces it, while the view is the cached one: a member there as discovery would list
    /// it, so it places keys on itself. Not in another stale view: one that is stale as the node starts, its seeds still
    /// warming up, would list it, and its isolation then would count as one.
    pub(crate) fn announced(&self, record: &NodeRecord) {
        let mut current = self.view.lock();
        let at = current.index(&record.id);
        if !current.cached || at.is_ok_and(|i| current.members[i].record == *record) {
            return;
        }
        let mut next = View::clone(&current);
        let member = Member { record: record.clone(), reachable: true };
        let change = match at {
            Ok(i) => {
                let previous = std::mem::replace(&mut next.members[i], member).record;
                MemberChange::Updated { previous, current: record.clone() }
            }
            Err(i) => {
                next.members.insert(i, member);
                MemberChange::Joined(record.clone())
            }
        };
        let changes = vec![change].into();
        self.publish(&mut current, next, |view| MembershipEvent::Changes { view, changes });
    }

    /// While the view is stale, a newer boot of a member it lists, which a handshake proved (the same id with a
    /// greater incarnation), takes that member's place at its address and metadata, but for the old boot's drain: a
    /// node that restarted while discovery is away is reached again. Whether it did. A record of incarnation 0, from a
    /// static list, takes any boot already.
    pub(crate) fn learn_boot(&self, id: &str, incarnation: u128) -> bool {
        let mut current = self.view.lock();
        let Some(i) = current.stale.as_ref().and_then(|_| current.index(id).ok()) else { return false };
        let previous = &current.members[i].record;
        if previous.incarnation == 0 || previous.incarnation >= incarnation {
            return false;
        }
        let mut record = NodeRecord { incarnation, ..previous.clone() };
        record.metadata.remove(LIFECYCLE);
        record.metadata.remove(LEAVE_REASON);
        let previous = previous.clone();
        let mut next = View::clone(&current);
        next.members[i] = Member { record: record.clone(), reachable: true };
        self.churn.replaced.fetch_add(1, Relaxed);
        let changes = vec![MemberChange::Replaced { previous, current: record }].into();
        self.publish(&mut current, next, |view| MembershipEvent::Changes { view, changes });
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_subscriber_that_falls_behind_resyncs_and_ends_when_the_membership_closes() {
        let membership = Membership::new(1);
        let mut events = membership.subscribe();
        for error in ["one", "two", "three"] {
            membership.unavailable(error.into());
        }
        assert!(matches!(events.next().await, Some(MembershipEvent::Snapshot(_))));
        let resync = events.next().await;
        assert!(matches!(resync, Some(MembershipEvent::Resync(view)) if view.stale.as_deref() == Some("three")));
        membership.unavailable("four".into());
        assert!(matches!(events.next().await, Some(MembershipEvent::Unavailable(e)) if e == "four"));
        membership.close();
        assert!(events.next().await.is_none());
    }

    #[tokio::test]
    async fn a_stale_view_takes_a_newer_boot_a_handshake_proves_and_a_live_view_does_not() {
        let b = |incarnation| NodeRecord {
            id: "b".into(),
            incarnation,
            address: ([10, 0, 0, 2], 7000).into(),
            metadata: [("role".to_owned(), "x".to_owned())].into(),
            version: 3,
        };
        let membership = Membership::new(8);
        // The old boot was draining as it left; its new boot is not.
        let mut leaving = b(5);
        leaving.metadata.extend([(LIFECYCLE.to_owned(), "draining".to_owned()), (LEAVE_REASON.to_owned(), "x".into())]);
        membership.apply(Snapshot { revision: 1, nodes: vec![leaving] });
        assert!(!membership.learn_boot("b", 7), "live");
        membership.set_reachable("b", 5, false);
        membership.unavailable("cut".into());
        assert!(!membership.learn_boot("b", 4), "older");
        assert!(!membership.learn_boot("c", 9), "not listed");
        let mut events = membership.subscribe();
        assert!(membership.learn_boot("b", 7));
        let view = membership.view();
        // The new boot at the old record's address and metadata but its drain, reachable, the view still stale.
        assert_eq!(
            (view.members[0].clone(), view.stale.as_deref()),
            (Member { record: b(7), reachable: true }, Some("cut"))
        );
        assert!(!membership.learn_boot("b", 7), "the same boot again");
        assert!(matches!(events.next().await, Some(MembershipEvent::Snapshot(_))));
        let changes = events.next().await;
        assert!(
            matches!(&changes, Some(MembershipEvent::Changes { changes, .. })
                if matches!(&changes[..], [MemberChange::Replaced { previous, current }]
                    if previous.incarnation == 5 && current.incarnation == 7)),
            "{changes:?}"
        );
    }
}
