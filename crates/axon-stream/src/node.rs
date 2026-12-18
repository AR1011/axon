//! Runs a [`RelayCore`] on a cluster node: serves the stream endpoint, picks parents from
//! membership labels, and moves interests and pushes between nodes.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::ops::Deref;
use std::pin::Pin;
use std::sync::{Arc, Weak};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use axon::{IdHash, Lane};
use axon::{Span, SpanKind, Stream, TraceContext};
use axon_cluster::{
    CallError, Cluster, ClusterError, Member, MemberChange, MembershipEvent, NodeChange, PendingReply, Permit, Permits,
    Placement, Quotas, Rate, Rejection, View, rendezvous,
};
use axon_net::{Identity, Peer};
use bytes::{Buf, Bytes};
use parking_lot::Mutex;
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio::time::Instant;

use crate::core::{
    Claim, CoreConfig, Demand, Item, OpenContinuing, Parents, Push, PushAnswer, PushId, RelayCore, RelayEvent,
    RelayStats, RelayTimings, Reply, StreamInfo, Wake,
};
use crate::disk::{self, DiskConfig, DiskStore, RETAIN_EVERY, RETRY_WRITE, Retention, StreamDiskInfo};
use crate::hub::{
    Access, Authorizer, BranchLimits, DeliveryPolicy, EndReason, FollowMode, FollowPolicy, NamespaceLimit,
    NamespaceLimits, PeerId, PublishError, QueueUsage, StartPosition, StreamError, StreamEvent, SubscribeOptions,
};
use crate::recovery::{CompactLimits, Cursor, Payload, RecoverySource, StreamKey};
use crate::wire;

/// Interests, from a child to its parent.
const ENDPOINT: &str = "axon.stream";
/// Pushes, from a parent to its child, on the lane of their namespace.
const LIVE: &str = "axon.stream.live";
const BULK: &str = "axon.stream.bulk";
const PROTOCOL: u64 = 0x4158_4f4e_5354_524d;
pub(crate) const SCHEMA: u16 = 9;

const RECORDS_NAME: &str = "axon.stream.records";
const RECORDS: Rate = Rate::new(RECORDS_NAME, 0, Duration::from_secs(1));
const BYTES: Rate = Rate::new("axon.stream.bytes", 0, Duration::from_secs(1));
const OPEN: Permits = Permits::new("axon.stream.open", 0);

#[derive(Clone, Debug, Default)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub struct StreamDetail {
    pub streams: Vec<StreamInfo>,
    /// How many streams the node has; `streams` may be a prefix.
    pub total: usize,
    pub events: Vec<RelayEvent>,
}

pub type SharedAuthorizer = Arc<dyn Authorizer + Send + Sync>;

/// A peer by its principal's stream grants. This process, `local:<node>`, may do anything to its own hub; under
/// `CertificateIdentity` or `WorkloadCertIdentity` no peer can claim such an id. When a verified TLS principal
/// is present, grants are checked exclusively against that verified principal.
impl Authorizer for axon_cluster::Rules {
    fn authorize(&self, peer: &PeerId, key: &StreamKey, access: Access) -> bool {
        peer.node.starts_with("local:") || self.allows_stream(&peer.node, key.namespace(), access)
    }

    fn authorize_principal(&self, peer: &PeerId, principal: Option<&str>, key: &StreamKey, access: Access) -> bool {
        if peer.node.starts_with("local:") {
            return true;
        }
        match principal {
            Some(verified) => self.allows_stream_principal(verified, key.namespace(), access),
            None => self.allows_stream(&peer.node, key.namespace(), access),
        }
    }
}

/// Custom per-key parent ranker receiving the stream key and eligible tier members.
pub type ParentRanker = Arc<dyn Fn(&StreamKey, &[Member]) -> Vec<PeerId> + Send + Sync>;

/// How a node ranks eligible upstream parents within each tier for a stream key.
#[derive(Clone, Default)]
pub enum ParentRouting {
    /// Stable per-subscriber ordering (`rendezvous("axon.stream", me, tier)`). Default.
    #[default]
    BySubscriber,
    /// Consistent per-key ordering (`rendezvous("axon.stream", key, tier)`), routing sharded
    /// keys directly to their owning origin on the first attempt.
    ByKey,
    /// Custom per-key parent ranker receiving the stream key and eligible tier members.
    Custom(ParentRanker),
}

#[derive(Clone)]
pub struct StreamNodeConfig {
    pub core: CoreConfig,
    /// Where this node pulls streams it does not originate, most preferred first. Each tier is
    /// a set of labels a parent must advertise; within a tier the order is a rendezvous hash
    /// of this node's id, so children spread over the tier and each keeps a stable choice.
    /// Empty for an origin. A relay's tiers must not match its own children.
    pub upstream: Vec<BTreeMap<String, String>>,
    /// Tiers for the streams of one namespace, when their origins are not where `upstream` looks. See
    /// [`upstream_for`](Self::upstream_for).
    pub upstream_by_namespace: BTreeMap<String, Vec<BTreeMap<String, String>>>,
    /// Per-namespace parent ranking strategy overriding [`ParentRouting::BySubscriber`].
    pub parent_routing: BTreeMap<String, ParentRouting>,
    /// Optional verified TLS principal patterns (`axon_net::PeerPrincipal::matches`) required on default upstream parents.
    /// Empty imposes no principal restriction.
    pub upstream_principals: Vec<String>,
    /// Optional per-namespace verified TLS principal patterns required on upstream parents.
    pub upstream_principals_by_namespace: BTreeMap<String, Vec<String>>,
    pub authorizer: SharedAuthorizer,
    /// How often timers are checked when nothing else wakes the node.
    pub tick: Duration,
    /// How long pushes to a downstream node may fail, or no interest of its arrive, before it is dropped. It bounds how
    /// long a child the cluster's authorizer no longer lets call `axon.stream` is still fed. One lost interest leaves a
    /// healthy child silent for `core.refresh`, the cluster's `request_timeout`, `core.retry_failed` and two ticks,
    /// so `start` refuses an expiry that does not outlast that.
    pub downstream_expiry: Duration,
    /// Where the streams this node originates in some namespaces keep their history, so they survive a restart.
    pub disk: Option<DiskConfig>,
    /// The history the application keeps of some namespaces: see [`history`](Self::history).
    pub history: BTreeMap<String, Arc<dyn RecoverySource>>,
    /// Which keys of some on-demand namespaces are this node's: see [`claim`](Self::claim).
    pub claims: BTreeMap<String, Claim>,
    /// Holds the namespaces' rates and open streams across the cluster; `start` refuses such a limit without it.
    pub quotas: Option<Quotas>,
}

impl StreamNodeConfig {
    pub fn new(upstream: Vec<BTreeMap<String, String>>) -> Self {
        Self {
            core: CoreConfig::default(),
            upstream,
            upstream_by_namespace: BTreeMap::new(),
            parent_routing: BTreeMap::new(),
            upstream_principals: Vec::new(),
            upstream_principals_by_namespace: BTreeMap::new(),
            authorizer: Arc::new(crate::hub::AllowAll),
            tick: Duration::from_millis(200),
            downstream_expiry: Duration::from_secs(10),
            disk: None,
            history: BTreeMap::new(),
            claims: BTreeMap::new(),
            quotas: None,
        }
    }

    /// This node opens the keys of `namespace` when something wants them. A want for a key not open here waits for
    /// the open, however long: it is answered as if the key were open, and the followers under it are told nothing
    /// until the open gives them its position, its state to those that start `SnapshotThenLive`, and every record
    /// after it. [`StreamNode::demand`] says which keys are wanted. A key stays wanted for `linger` after its last
    /// follower leaves, which must outlast a child that reconnects, and a key not open gives its stream slot back as
    /// soon as nothing wants it. A closed key's followers wait for this node to open it again, not for a parent.
    pub fn on_demand(mut self, namespace: impl Into<String>, linger: Duration) -> Self {
        self.core.on_demand.insert(namespace.into(), linger);
        self
    }

    /// Of an on-demand namespace's keys, the ones this node opens: asked when a key not open here is wanted, before the
    /// application is told [`Demand::Wanted`], and again at each membership change and [`StreamNode::reclaim`]. A key
    /// it is not is refused `UnknownStream`, so the child asks its other parents, or, with upstream tiers, pulled from
    /// a parent as any key this node does not originate; the application is told nothing of it. It runs under the
    /// node's lock: it decides at once, from what it holds, and calls nothing on the node. `start` refuses a claim for
    /// a namespace not on demand.
    pub fn claim(
        mut self,
        namespace: impl Into<String>,
        claim: impl Fn(&StreamKey) -> bool + Send + Sync + 'static,
    ) -> Self {
        self.claims.insert(namespace.into(), Arc::new(claim));
        self
    }

    /// A subscription that starts behind the ring of a stream in `namespace` this node originates replays from
    /// `source`, up to the ring, then goes on live. The source must hold every record the stream published, at the
    /// same position, with the same bytes: an application that writes its log before it publishes does. One that reads
    /// answers `Pending` and calls [`StreamNode::history_ready`] once the read is in. It is never asked for a key this
    /// node relays, and takes the place of the [`disk`](Self::disk)'s own history for the namespace.
    pub fn history(mut self, namespace: impl Into<String>, source: Arc<dyn RecoverySource>) -> Self {
        self.history.insert(namespace.into(), source);
        self
    }

    /// Holds the streams of `namespace` to `limits`.
    pub fn limit(mut self, namespace: impl Into<String>, limits: NamespaceLimits) -> Self {
        self.core.namespaces.insert(namespace.into(), limits);
        self
    }

    /// The keys of `namespace` wait on their parents by `timings` instead of `core.timings`.
    pub fn relay_timings(mut self, namespace: impl Into<String>, timings: RelayTimings) -> Self {
        self.core.timings_by_namespace.insert(namespace.into(), timings);
        self
    }

    /// The pushes of `namespace` go on `lane` instead of `Live`: `Bulk` for a namespace that moves much more than this
    /// node's calls, which would queue behind its pushes on `Live`. `start` refuses `Control`.
    pub fn lane(mut self, namespace: impl Into<String>, lane: Lane) -> Self {
        self.core.lanes.insert(namespace.into(), lane);
        self
    }

    /// Streams in `namespace` are pulled from these tiers instead of `upstream`. No tiers (`vec![]`) makes this node
    /// origin-only for the namespace: a stream of it that is not open here is refused `UnknownStream` at once, where
    /// tiers that match no member now leave it waiting for one.
    pub fn upstream_for(mut self, namespace: impl Into<String>, tiers: Vec<BTreeMap<String, String>>) -> Self {
        self.upstream_by_namespace.insert(namespace.into(), tiers);
        self
    }

    /// Requires default upstream parents to hold a verified TLS principal matching `pattern`
    /// (`axon_net::PeerPrincipal::matches`). Multiple calls allow any matching pattern.
    pub fn require_upstream_principal(mut self, pattern: impl Into<String>) -> Self {
        self.upstream_principals.push(pattern.into());
        self
    }

    /// Requires upstream parents for `namespace` to hold a verified TLS principal matching `pattern`
    /// (`axon_net::PeerPrincipal::matches`). Multiple calls allow any matching pattern.
    pub fn require_upstream_principal_for(mut self, namespace: impl Into<String>, pattern: impl Into<String>) -> Self {
        self.upstream_principals_by_namespace.entry(namespace.into()).or_default().push(pattern.into());
        self
    }

    /// Sets the parent ranking strategy for `namespace` (for example [`ParentRouting::ByKey`]
    /// to route sharded keys directly to their owning origin).
    pub fn parent_routing_for(mut self, namespace: impl Into<String>, routing: ParentRouting) -> Self {
        self.parent_routing.insert(namespace.into(), routing);
        self
    }

    /// Overrides the downstream branch queue bounds for `namespace`.
    pub fn branch_limits_for(mut self, namespace: impl Into<String>, limits: BranchLimits) -> Self {
        self.core.branch_by_namespace.insert(namespace.into(), limits);
        self
    }

    /// Enables local compacted state caching on relays for `namespace` within `limits`, allowing
    /// downstream `SnapshotThenLive` subscribers to be served locally without crossing upstream.
    pub fn cache_compacted(mut self, namespace: impl Into<String>, limits: CompactLimits) -> Self {
        self.core.cache_compacted.insert(namespace.into(), limits);
        self
    }
}

enum LocalTarget {
    Single(Arc<Mutex<Inbox>>),
    Mux(Arc<Mutex<MuxState>>),
}

type Ranked = (u64, u64, Vec<PeerId>, BTreeMap<String, Vec<PeerId>>);
/// The push driver of each child and lane.
type Pumps = HashMap<(Arc<str>, Lane), Arc<Notify>>;

struct Inner {
    cluster: Cluster,
    runtime: tokio::runtime::Handle,
    core: Mutex<RelayCore<SharedAuthorizer>>,
    upstream: Vec<BTreeMap<String, String>>,
    upstream_by_namespace: BTreeMap<String, Vec<BTreeMap<String, String>>>,
    parent_routing: BTreeMap<String, ParentRouting>,
    upstream_principals: Vec<String>,
    upstream_principals_by_namespace: BTreeMap<String, Vec<String>>,
    tick: Duration,
    downstream_expiry: Duration,
    kick: Arc<Notify>,
    /// Told after each disk write and whenever an open ends, for the waits on a cursor.
    cursors: Arc<Notify>,
    /// Told whenever a call leaves something queued for the disk, for its writer.
    writes: Arc<Notify>,
    /// The view the parents were last ranked from, and the parents: the default list and one per namespace.
    ranked: Mutex<Ranked>,
    endpoints: Mutex<Vec<u64>>,
    locals: Mutex<HashMap<u64, LocalTarget, IdHash>>,
    /// The on-demand namespaces a `DemandFeed` takes, each with the waker of its next poll. Locked after `core`.
    demand: Mutex<BTreeMap<String, Option<Waker>>>,
    pumps: Mutex<Pumps>,
    tasks: Mutex<Vec<JoinHandle<()>>>,
    /// Only with a namespace limited across the cluster.
    quotas: Option<Quotas>,
    /// Of the streams this node originates in a namespace with `open_streams`.
    permits: Mutex<BTreeMap<StreamKey, Permit>>,
}

/// A hub on a cluster node. Cloning shares it; the last drop, or its last subscription's after it, stops its tasks and
/// gives back its permits.
#[derive(Clone)]
pub struct StreamNode(Arc<Handle>);

/// What the handles and subscriptions share. A task holds `Inner` alone, for a turn or a request (a pump's while it
/// has pushes to send or answer), so the node goes with its last handle, not with whichever reference is last.
struct Handle(Arc<Inner>);

impl Deref for Handle {
    type Target = Arc<Inner>;

    fn deref(&self) -> &Arc<Inner> {
        &self.0
    }
}

impl Drop for Handle {
    fn drop(&mut self) {
        self.0.stop();
    }
}

/// One span per traced batch of `push`, by item index; the batch goes on downstream as that span's child.
fn take_spans(push: &mut Push, from: &str) -> Vec<(u16, Span)> {
    let mut spans = Vec::new();
    for (index, (key, _, item)) in push.items.iter_mut().enumerate() {
        let Item::Batch(batch) = item else { continue };
        let Some(parent) = batch.trace() else { continue };
        if !parent.is_sampled() {
            continue;
        }
        let here = parent.child();
        let mut span = Span::begin(parent, here.span, SpanKind::Stream, key.to_string());
        span.peer = Some(from.into());
        *batch = batch.clone().traced(Some(here));
        spans.push((index as u16, span));
    }
    spans
}

/// Parents for `me`, most preferred first. When `principals` is non-empty, only members holding a verified
/// TLS principal in `view` matching at least one pattern are eligible.
fn candidates(view: &View, me: &str, tiers: &[BTreeMap<String, String>], principals: &[String]) -> Vec<PeerId> {
    candidates_with_hash_key(view, me, me, tiers, principals)
}

fn candidates_with_hash_key(
    view: &View,
    me: &str,
    hash_key: &str,
    tiers: &[BTreeMap<String, String>],
    principals: &[String],
) -> Vec<PeerId> {
    let mut ranked: Vec<PeerId> = Vec::new();
    for tier in tiers {
        let fits = |m: &&Member| {
            m.available()
                && m.record.id != me
                && m.record.has_labels(tier)
                && (principals.is_empty()
                    || view.principal(&m.record.id).is_some_and(|p| principals.iter().any(|pat| p.matches(pat))))
        };
        let mut members: Vec<&Member> = view.members.iter().filter(fits).collect();
        members.retain(|m| !ranked.iter().any(|p| *p.node == *m.record.id));
        while let Some(winner) = rendezvous("axon.stream", hash_key, &members) {
            ranked.push(PeerId::new(&winner.record.id, winner.record.incarnation));
            members.retain(|m| m.record.id != winner.record.id);
        }
    }
    ranked
}

fn candidates_for_key(
    view: &View,
    me: &str,
    key: &StreamKey,
    routing: &ParentRouting,
    tiers: &[BTreeMap<String, String>],
    principals: &[String],
) -> Option<Vec<PeerId>> {
    match routing {
        ParentRouting::BySubscriber => None,
        ParentRouting::ByKey => {
            let hash_key = key.to_string();
            Some(candidates_with_hash_key(view, me, &hash_key, tiers, principals))
        }
        ParentRouting::Custom(ranker) => {
            let mut ranked: Vec<PeerId> = Vec::new();
            for tier in tiers {
                let fits = |m: &&Member| {
                    m.available()
                        && m.record.id != me
                        && m.record.has_labels(tier)
                        && (principals.is_empty()
                            || view
                                .principal(&m.record.id)
                                .is_some_and(|p| principals.iter().any(|pat| p.matches(pat))))
                };
                let eligible: Vec<Member> = view
                    .members
                    .iter()
                    .filter(fits)
                    .filter(|m| !ranked.iter().any(|p| *p.node == *m.record.id))
                    .cloned()
                    .collect();
                if eligible.is_empty() {
                    continue;
                }
                for peer in ranker(key, &eligible) {
                    if let Some(m) = eligible.iter().find(|m| *m.record.id == *peer.node) {
                        let valid = PeerId::new(&m.record.id, m.record.incarnation);
                        if !ranked.iter().any(|p| *p.node == *valid.node) {
                            ranked.push(valid);
                        }
                    }
                }
            }
            Some(ranked)
        }
    }
}

/// The nodes an event takes out of the view. A resync's changes are lost: any member it shows may have left.
fn departed(event: &MembershipEvent, left: &mut BTreeSet<String>) {
    match event {
        MembershipEvent::Changes { changes, .. } => left.extend(changes.iter().filter_map(|change| match change {
            MemberChange::Left(record) => Some(record.id.clone()),
            MemberChange::Updated { current, .. } if current.draining() => Some(current.id.clone()),
            MemberChange::Unreachable(id) => Some(id.clone()),
            _ => None,
        })),
        MembershipEvent::Resync(view) => left.extend(view.members.iter().map(|m| m.record.id.clone())),
        MembershipEvent::Snapshot(_) | MembershipEvent::Unavailable(_) => {}
    }
}

/// Takes a namespace's rates for a batch. One past a rate could never be taken: it is split instead.
fn take(quotas: &Quotas, key: &StreamKey, limits: NamespaceLimits, records: &[Payload]) -> Result<(), StreamError> {
    let (n, bytes) = (records.len() as u64, records.iter().map(Payload::len).sum::<usize>() as u64);
    let rates = [(RECORDS, limits.records_per_sec, n), (BYTES, limits.bytes_per_sec, bytes)];
    if rates.iter().any(|(_, max, cost)| max.is_some_and(|max| *cost > max)) {
        return Err(StreamError::LimitExceeded);
    }
    let costs: Vec<(Rate, u64)> =
        rates.into_iter().filter_map(|(rate, max, cost)| Some((rate.with_max(max?), cost))).collect();
    quotas.take(key.namespace(), &costs).map_err(|denied| {
        let limit = if denied.limit() == RECORDS_NAME { NamespaceLimit::Records } else { NamespaceLimit::Bytes };
        StreamError::QuotaExceeded { namespace: key.namespace().into(), limit, retry_after: Some(denied.retry_after()) }
    })
}

impl Inner {
    /// Static seeds carry no incarnation; then a parent is known by node id alone.
    fn peer(&self, identity: &Identity) -> PeerId {
        let known = self.cluster.view().get(&identity.node_id).is_some_and(|m| m.record.incarnation != 0);
        PeerId::new(&identity.node_id, if known { identity.incarnation } else { 0 })
    }

    /// Tells every other reachable member, a best effort on `Control`, that this node opened `key` at `origin_epoch`.
    /// A member takes it from this node only, as a reason to ask it for the key, and passes it on to no one
    /// (`RelayCore::note_origin_epoch`); its children learn the epoch from its path.
    fn broadcast_advert(self: &Arc<Self>, key: &StreamKey, origin_epoch: u64) {
        if origin_epoch == 0 {
            return;
        }
        let me = &self.cluster.identity().node_id;
        let view = self.cluster.view();
        let mut body: Option<Bytes> = None;
        for m in &view.members {
            if !m.reachable || m.record.id == *me {
                continue;
            }
            let encoded = body.get_or_insert_with(|| wire::encode_advert(key, origin_epoch, me)).clone();
            let (inner, target) = (self.clone(), m.record.id.clone());
            self.runtime.spawn(async move {
                let _ = inner.cluster.request(&target, ENDPOINT, PROTOCOL, SCHEMA, encoded).await;
            });
        }
    }

    /// Handles a one-way `ADVERT` frame on `Control`.
    fn handle_advert(self: &Arc<Self>, peer: &Peer, mut body: Bytes) -> Result<(), Rejection> {
        let (key, origin_epoch, origin_node) = wire::decode_advert(&mut body).ok_or(Rejection::InvalidMessage)?;
        let verified_principal = peer.auth.principal().map(Arc::<str>::from);
        let peer_id = self.peer(&peer.identity);
        self.with(|core| {
            if verified_principal.is_some() {
                core.set_peer_principal(peer_id.node.clone(), verified_principal);
            }
            core.note_origin_epoch(&peer_id, &key, origin_epoch, &origin_node);
        });
        Ok(())
    }

    /// The answer to a call on `lane`: interests on `Control`, pushes on `Live` and `Bulk`.
    fn answer(self: &Arc<Self>, lane: Lane, peer: &Peer, mut body: Bytes) -> Result<Bytes, Rejection> {
        if !body.has_remaining() {
            return Err(Rejection::InvalidMessage);
        }
        let identity = &peer.identity;
        let verified_principal = peer.auth.principal().map(Arc::<str>::from);
        let (kind, now) = (body.get_u8(), Instant::now());
        match (kind, lane == Lane::Control) {
            (wire::INTEREST, true) => {
                let interest = wire::decode_interest(&mut body).ok_or(Rejection::InvalidMessage)?;
                let real = PeerId::new(&identity.node_id, identity.incarnation);
                Ok(
                    match self.with(|core| {
                        if verified_principal.is_some() {
                            core.set_peer_principal(real.node.clone(), verified_principal);
                        }
                        core.handle_interest(&real, interest, now.into_std())
                    }) {
                        Ok(statuses) => [&[wire::ANSWERS][..], &wire::encode_answers(&statuses)].concat().into(),
                        Err(StreamError::OutOfSync) => Bytes::from_static(&[wire::OUT_OF_SYNC]),
                        Err(_) => Bytes::from_static(&[wire::REFUSED]),
                    },
                )
            }
            (wire::PUSH, false) => {
                let (channel, seq, mut push) = wire::decode_push(&mut body).ok_or(Rejection::InvalidMessage)?;
                let (spans, peer_id) = (take_spans(&mut push, &identity.node_id), self.peer(identity));
                let boot = identity.incarnation;
                let answer = self.with(|core| {
                    if verified_principal.is_some() {
                        core.set_peer_principal(peer_id.node.clone(), verified_principal);
                    }
                    core.handle_push(&peer_id, lane, boot, channel, seq, push, now.into_std())
                });
                if let PushAnswer::Applied { unwanted, .. } = &answer {
                    for (_, mut span) in spans.into_iter().filter(|(index, _)| !unwanted.contains(index)) {
                        span.busy = now.elapsed();
                        self.cluster.tracer().record(span);
                    }
                }
                Ok(wire::encode_answer(&answer))
            }
            _ => Err(Rejection::InvalidMessage),
        }
    }

    fn with<T>(self: &Arc<Self>, act: impl FnOnce(&mut RelayCore<SharedAuthorizer>) -> T) -> T {
        let mut wakes = Vec::new();
        let (out, queued) = {
            let mut core = self.core.lock();
            let out = act(&mut core);
            // A woken subscription is filled here, under the lock this call already holds, so its poll takes
            // only its own inbox: the subscribers one publish wakes do not queue on the core.
            let mut small = [0u64; 8];
            let mut local_buf = [0u64; 256];
            let mut local_extra = Vec::new();
            while core.has_wakes() {
                if let Some(n) = core.take_local_wakes_small(&mut small) {
                    let mut touched_core = false;
                    let locals = self.locals.lock();
                    for &id in &small[..n] {
                        if let Some(target) = locals.get(&id) {
                            let waker = match target {
                                LocalTarget::Single(inbox) => {
                                    touched_core = true;
                                    inbox.lock().fill(&mut core, id)
                                }
                                LocalTarget::Mux(mux) => mux.lock().on_wake(id),
                            };
                            if let Some(waker) = waker {
                                waker.wake();
                            }
                        }
                    }
                    if !touched_core {
                        break;
                    }
                    continue;
                }
                local_extra.clear();
                let before_others = wakes.len();
                let n_local = core.take_wakes_split(&mut local_buf, &mut local_extra, &mut wakes);
                if n_local == 0 && wakes.len() == before_others {
                    break;
                }
                if n_local > 0 {
                    let mut touched_core = false;
                    let locals = self.locals.lock();
                    for &id in local_buf[..n_local.min(local_buf.len())].iter().chain(local_extra.iter()) {
                        // Woken at once, not after the loop: measured, a subscriber that runs while the
                        // rest are filled beats a burst of wakes once the lock is free (726 vs 982 ns/record).
                        if let Some(target) = locals.get(&id) {
                            let waker = match target {
                                LocalTarget::Single(inbox) => {
                                    touched_core = true;
                                    inbox.lock().fill(&mut core, id)
                                }
                                LocalTarget::Mux(mux) => mux.lock().on_wake(id),
                            };
                            if let Some(waker) = waker {
                                waker.wake();
                            }
                        }
                    }
                    if !touched_core {
                        break;
                    }
                }
            }
            (out, core.disk_queued())
        };
        if queued {
            self.writes.notify_one();
        }
        if !wakes.is_empty() {
            if wakes.iter().any(|wake| matches!(wake, Wake::Peer(..))) {
                // One lock for the pumps of all the children a publish wakes.
                let mut pumps = self.pumps.lock();
                for wake in &wakes {
                    if let Wake::Peer(node, lane) = wake {
                        self.pump(&mut pumps, node.clone(), *lane);
                    }
                }
            }
            for wake in wakes {
                match wake {
                    Wake::Reconcile => self.kick.notify_one(),
                    Wake::Demand(namespace) => {
                        if let Some(waker) = self.demand.lock().get_mut(&namespace).and_then(Option::take) {
                            waker.wake();
                        }
                    }
                    Wake::Local(_) | Wake::Peer(..) => {}
                }
            }
        }
        out
    }

    /// One task per child and lane, so a `Bulk` backlog never holds a `Live` push up.
    fn pump(self: &Arc<Self>, pumps: &mut Pumps, node: Arc<str>, lane: Lane) {
        let channel = (node, lane);
        if let Some(notify) = pumps.get(&channel) {
            return notify.notify_one();
        }
        let notify = Arc::new(Notify::new());
        notify.notify_one();
        pumps.insert(channel.clone(), notify.clone());
        let weak = Arc::downgrade(self);
        let task = self.runtime.spawn(async move {
            let (node, lane) = &channel;
            loop {
                notify.notified().await;
                let Some(inner) = weak.upgrade() else { return };
                inner.drain(node, *lane, &notify).await;
                // Checked under the lock `pump` takes, so a wake for a returning node is never
                // handed to a task that is about to exit.
                let mut pumps = inner.pumps.lock();
                if inner.core.lock().downstream_peer(node, *lane).is_none() {
                    pumps.remove(&channel);
                    return;
                }
            }
        });
        let mut tasks = self.tasks.lock();
        tasks.retain(|t| !t.is_finished());
        tasks.push(task);
    }

    /// Pushes to one node on one lane while its window and the node cap leave room, each to the boot that asked, and
    /// hands the answers to the core in seq order. After a call that failed with its session, or a push the child
    /// skipped for a gap, it sends again from the first unanswered push a tick later; after a call no session admitted,
    /// that push alone. A push's call has no deadline: on a session that is up it arrives, in order, however slowly,
    /// so sending it again there would only queue a copy behind it. It ends with its answer or the session, and a child
    /// that applies nothing for `downstream_expiry` is dropped
    /// ([`RelayCore::expire_unheard`]). Returns once nothing is left to send or answer, or the node's channel on the lane
    /// is gone.
    async fn drain(self: &Arc<Self>, node: &Arc<str>, lane: Lane, wake: &Notify) {
        const PLAN_BATCH: usize = 8;
        let name = if lane == Lane::Bulk { BULK } else { LIVE };
        let (mut open, mut retry) = (VecDeque::<(PeerId, PushId, PendingReply)>::new(), None::<Instant>);
        let mut plans: Vec<(PeerId, PushId, Arc<crate::core::Push>, usize)> = Vec::with_capacity(PLAN_BATCH);
        let mut answered: Vec<(PeerId, PushId, Option<PushAnswer>)> = Vec::with_capacity(PLAN_BATCH);
        // Reusable encode buffers: once a push is written to the socket and dropped, `try_reclaim`
        // reuses the same physical pages without `mmap`/`munmap` churn on large pushes.
        let mut encode_pool: Vec<bytes::BytesMut> = Vec::with_capacity(8);
        // The go-back count of the last push sent: the core does not go back for a push of an older round, so neither
        // does a failure of one hold the resent pushes a tick.
        let mut round = 0;
        loop {
            let can_send = retry.is_none_or(|at| at <= Instant::now());
            if can_send {
                retry = None;
            }
            let rtt = can_send.then(|| self.cluster.round_trip(node)).flatten();
            let now = Instant::now().into_std();
            plans.clear();
            let channel = self.with(|core| {
                let ch = core.downstream_channel(node, lane)?;
                if can_send && let Some(peer) = core.downstream_peer(node, lane).cloned() {
                    for _ in 0..PLAN_BATCH {
                        let Some((id, push, wire_len)) = core.next_push_plan(node, lane, now, rtt) else {
                            break;
                        };
                        plans.push((peer.clone(), id, push, wire_len));
                    }
                }
                Some(ch)
            });
            let Some(channel) = channel else { return };
            // The node was dropped and asked again before this task saw it: the old channel's calls have no deadline, so
            // they go now, not with the new channel's first push, which a branch waiting for an open on demand delays.
            while open.front().is_some_and(|(_, o, _)| o.channel != channel) {
                open.pop_front();
            }
            if !plans.is_empty() {
                let mut i = 0usize;
                while i < plans.len() {
                    let (ref peer, id, ref push, wire_len) = plans[i];
                    // Encode outside `self.core.lock()` so multi-follower fan-out serializes in parallel.
                    let body = if wire_len >= (64 << 10) {
                        let mut reused = None;
                        for buf in &mut encode_pool {
                            if buf.try_reclaim(wire_len) {
                                reused = Some(wire::encode_push_into(id.channel, id.seq, push, wire_len, buf));
                                break;
                            }
                        }
                        match reused {
                            Some(body) => body,
                            None => {
                                // Round up large push slabs to powers of two (capped at 1 MiB) so slight
                                // push-size variations reclaim the same pre-faulted pages instead of missing.
                                let alloc_cap = wire_len.next_power_of_two().min(1 << 20).max(wire_len);
                                let mut buf = bytes::BytesMut::with_capacity(alloc_cap);
                                let body = wire::encode_push_into(id.channel, id.seq, push, wire_len, &mut buf);
                                if encode_pool.len() < 8 {
                                    encode_pool.push(buf);
                                } else {
                                    encode_pool.remove(0);
                                    encode_pool.push(buf);
                                }
                                body
                            }
                        }
                    } else {
                        wire::encode_push_with_len(id.channel, id.seq, push, wire_len)
                    };
                    // Sent to the boot that asked: a push built from its interests would skip records for the next one.
                    match self
                        .cluster
                        .start_request_to(node, peer.incarnation, name, PROTOCOL, SCHEMA, body, None)
                        .await
                    {
                        Ok(reply) => {
                            let peer = peer.clone();
                            // A push of an older round went again in this one, and one to another boot or channel is
                            // not wanted: their calls go, so they hold no call slot or answer of this round up.
                            while open
                                .front()
                                .is_some_and(|(p, o, _)| (p, o.channel, o.round) != (&peer, id.channel, id.round))
                            {
                                open.pop_front();
                            }
                            round = id.round;
                            open.push_back((peer, id, reply));
                            i += 1;
                        }
                        Err(ClusterError::Call(CallError::StaleNode)) => {
                            let peer = peer.clone();
                            plans.clear();
                            return self.with(|core| core.expire_downstream(&peer, Instant::now().into_std()));
                        }
                        // Never admitted: rewind this plan and any planned after it in reverse order so
                        // `entry.sent` steps back cleanly without touching earlier admitted pushes.
                        Err(_) => {
                            self.with(|core| {
                                for (p, pid, _, _) in plans[i..].iter().rev() {
                                    core.push_unsent(p, lane, *pid);
                                }
                            });
                            plans.clear();
                            retry.get_or_insert_with(|| Instant::now() + self.tick);
                            break;
                        }
                    }
                }
                let full_batch = plans.len() == PLAN_BATCH;
                plans.clear();
                if retry.is_none() && full_batch {
                    continue;
                }
            }
            if open.is_empty() && retry.is_none() {
                return;
            }
            let front = async {
                match open.front_mut() {
                    Some((_, _, reply)) => Some(reply.await),
                    None => std::future::pending().await,
                }
            };
            let first_answer = tokio::select! {
                answer = front => answer,
                () = wake.notified() => None,
                () = tokio::time::sleep_until(retry.unwrap_or_else(Instant::now)), if retry.is_some() => None,
            };
            let Some(first_answer) = first_answer else { continue };
            answered.clear();
            let (peer, id, _) = open.pop_front().expect("answered above");
            let parsed = first_answer.ok().as_deref().and_then(wire::decode_answer);
            answered.push((peer, id, parsed));
            // Coalesce any additional answers that are already ready in FIFO order under one core lock.
            while let Some((_, _, reply)) = open.front_mut() {
                let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
                match std::pin::Pin::new(reply).poll(&mut cx) {
                    std::task::Poll::Ready(ans) => {
                        let (p, pid, _) = open.pop_front().expect("checked");
                        let parsed = ans.ok().as_deref().and_then(wire::decode_answer);
                        answered.push((p, pid, parsed));
                    }
                    std::task::Poll::Pending => break,
                }
            }
            let now = Instant::now().into_std();
            for (_, id, ans) in &answered {
                let gap = |a: &PushAnswer| matches!(a, PushAnswer::Skipped { applied } if *applied < id.seq);
                if id.round == round && ans.as_ref().is_none_or(gap) {
                    retry.get_or_insert_with(|| Instant::now() + self.tick);
                }
            }
            self.with(|core| {
                for (peer, id, ans) in answered.drain(..) {
                    match ans {
                        Some(answer) => core.push_answered(&peer, lane, id, answer, now),
                        None => core.push_failed(&peer, lane, id),
                    }
                }
            });
        }
    }

    fn reconcile(self: &Arc<Self>, left: &BTreeSet<String>) {
        let view = self.cluster.view();
        let (ranked, changed) = {
            let mut ranked = self.ranked.lock();
            let changed = (ranked.0, ranked.1) != (view.sequence, view.revision);
            if changed || view.sequence == 0 {
                let me = &self.cluster.identity().node_id;
                if !self.upstream_principals.is_empty() || !self.upstream_principals_by_namespace.is_empty() {
                    for tier in self.upstream.iter().chain(self.upstream_by_namespace.values().flatten()) {
                        for m in &view.members {
                            if m.available()
                                && m.record.id != *me
                                && m.record.has_labels(tier)
                                && view.principal(&m.record.id).is_none()
                            {
                                self.cluster.probe_peer(&m.record.id);
                            }
                        }
                    }
                }
                let mut by_namespace = BTreeMap::new();
                for (ns, tiers) in &self.upstream_by_namespace {
                    let principals = self
                        .upstream_principals_by_namespace
                        .get(ns)
                        .map_or(&self.upstream_principals[..], Vec::as_slice);
                    by_namespace.insert(ns.clone(), candidates(&view, me, tiers, principals));
                }
                for (ns, principals) in &self.upstream_principals_by_namespace {
                    by_namespace.entry(ns.clone()).or_insert_with(|| candidates(&view, me, &self.upstream, principals));
                }
                *ranked = (
                    view.sequence,
                    view.revision,
                    candidates(&view, me, &self.upstream, &self.upstream_principals),
                    by_namespace,
                );
            }
            ((ranked.2.clone(), ranked.3.clone()), changed)
        };
        let parents = Parents { default: &ranked.0, by_namespace: &ranked.1 };
        let now = Instant::now().into_std();
        let (interests, timeline) = self.with(|core| {
            if changed {
                for m in &view.members {
                    if let Some(p) = view.principal(&m.record.id) {
                        core.set_peer_principal(Arc::from(m.record.id.as_str()), Some(Arc::from(p.as_str())));
                    }
                }
                core.membership_changed(now);
            }
            core.parents_left(left.iter().map(String::as_str), now);
            core.expire_unheard(now, self.downstream_expiry);
            let interests = if self.parent_routing.is_empty() {
                core.reconcile(parents, now)
            } else {
                let me = &self.cluster.identity().node_id;
                core.reconcile_with_routing(
                    parents,
                    |key| {
                        let routing = self.parent_routing.get(key.namespace())?;
                        let tiers =
                            self.upstream_by_namespace.get(key.namespace()).map_or(&self.upstream[..], Vec::as_slice);
                        let principals = self
                            .upstream_principals_by_namespace
                            .get(key.namespace())
                            .map_or(&self.upstream_principals[..], Vec::as_slice);
                        candidates_for_key(&view, me, key, routing, tiers, principals)
                    },
                    now,
                )
            };
            (interests, core.take_timeline())
        });
        for (kind, (stream, detail, streams)) in timeline {
            let subject = if streams == 1 { stream } else { format!("{stream} and {} more", streams - 1) };
            self.cluster.events().record(kind, subject, detail);
        }
        for (parent, interest) in interests {
            let inner = self.clone();
            self.runtime.spawn(async move {
                let body = wire::encode_interest(&interest);
                let reply = inner.cluster.request(&parent.node, ENDPOINT, PROTOCOL, SCHEMA, body).await;
                let reply = match reply {
                    Ok(body) if body.first() == Some(&wire::ANSWERS) => {
                        wire::decode_answers(&mut body.slice(1..)).into()
                    }
                    Ok(body) if body.as_ref() == [wire::OUT_OF_SYNC] => Reply::OutOfSync,
                    _ => Reply::Failed,
                };
                inner.with(|core| core.interest_result(&parent, interest.revision, reply, Instant::now().into_std()));
            });
        }
    }
}

/// Writes what was published to the streams kept on disk, one write at a time: each starts as soon as the last has
/// landed and something waits, and takes all of it, so a record waits for one write in progress at most, never for a
/// tick. A failed write is tried again after `RETRY_WRITE`. After each write it reads the segments that starts behind
/// a ring asked for, and it wakes when one read in and not read from may give up its place.
async fn write_disk(node: Weak<Inner>, writes: Arc<Notify>) {
    loop {
        let Some(inner) = node.upgrade() else { return };
        let (taken, reads, aging, expires) = {
            let mut core = inner.core.lock();
            let taken = core.take_disk_write_plan(axon::trace::unix_micros() / 1000);
            (taken, core.take_disk_reads(Instant::now().into_std()), core.disk_may_retain(), core.disk_unread_ages())
        };
        drop(inner);
        if taken.is_none() && reads.is_none() {
            let retain = aging.then(|| Instant::now() + RETAIN_EVERY);
            match expires.map(Instant::from_std).into_iter().chain(retain).min() {
                Some(at) => {
                    let _ = tokio::time::timeout_at(at, writes.notified()).await;
                }
                None => writes.notified().await,
            }
            continue;
        }
        let mut failed = false;
        if let Some((files, plan)) = taken {
            // Its own task: a store that panics fails this write, which is taken again, and not the writer. It holds
            // the files, and so their directory, until the write lands, after the node is dropped.
            let plan = Arc::new(plan);
            let plan_for_task = plan.clone();
            let write = tokio::spawn(async move {
                let ops = plan_for_task.encode();
                files.apply(ops).await
            });
            let written = write.await.unwrap_or_else(|e| Err(std::io::Error::other(e)));
            failed = written.is_err();
            let retry_plan = if failed { Some(Arc::unwrap_or_clone(plan)) } else { None };
            let Some(inner) = node.upgrade() else { return };
            let told = inner.with(|core| core.disk_written_plan(written, retry_plan));
            inner.cursors.notify_waiters();
            if let Some((kind, detail)) = told {
                inner.cluster.events().record(kind, "", detail);
            }
        }
        if let Some((files, asked)) = reads {
            // A store that panics reads nothing, and the starts that waited on it are reset.
            let unread: Vec<_> = asked.iter().map(|a| (a.clone(), None)).collect();
            let read = tokio::spawn(disk::read_asked(files, asked)).await.unwrap_or(unread);
            let Some(inner) = node.upgrade() else { return };
            inner.with(|core| core.disk_read_in(read, Instant::now().into_std()));
        }
        if failed {
            tokio::time::sleep(RETRY_WRITE).await;
        }
    }
}

impl StreamNode {
    /// Must run inside the cluster's tokio runtime. With a `disk`, it checks every segment of the disk's namespaces
    /// once.
    pub async fn start(cluster: &Cluster, cfg: StreamNodeConfig) -> Result<Self, ClusterError> {
        Self::start_on(cluster, cfg, axon_net::host_tcp()).await
    }

    /// As `start`, on a host with these TCP limits.
    pub(crate) async fn start_on(
        cluster: &Cluster,
        cfg: StreamNodeConfig,
        host: Option<axon_net::HostTcp>,
    ) -> Result<Self, ClusterError> {
        let window = cfg.core.max_push_window as u64;
        let identity = cluster.identity();
        let me = PeerId::new(&identity.node_id, identity.incarnation);
        if cfg.core.lanes.values().any(|lane| *lane == Lane::Control) {
            return Err(ClusterError::Config("a namespace's pushes go on Live or Bulk"));
        }
        if cfg.core.lanes.values().chain([&Lane::Live]).any(|lane| cfg.core.max_push_bytes > cluster.max_frame(*lane)) {
            return Err(ClusterError::Config("max_push_bytes exceeds the max_frame of a lane in use"));
        }
        let lost_interest = cfg.core.refresh + cluster.request_timeout() + cfg.core.retry_failed + 2 * cfg.tick;
        if cfg.downstream_expiry <= lost_interest {
            return Err(ClusterError::Config("downstream_expiry must outlast one lost interest"));
        }
        if cfg.disk.as_ref().is_some_and(|d| d.max_read_segments == 0) {
            return Err(ClusterError::Config("DiskConfig::max_read_segments must be at least 1"));
        }
        if cfg.disk.as_ref().is_some_and(|d| d.unread_expiry.is_zero()) {
            return Err(ClusterError::Config("DiskConfig::unread_expiry must be above 0"));
        }
        let cluster_wide =
            cfg.core.namespaces.values().any(|l| l.records_per_sec.or(l.bytes_per_sec).or(l.open_streams).is_some());
        if cluster_wide && cfg.quotas.is_none() {
            return Err(ClusterError::Config("a namespace's rates and open streams need StreamNodeConfig::quotas"));
        }
        let quotas = cfg.quotas.filter(|_| cluster_wide);
        if cfg.claims.keys().any(|ns| !cfg.core.on_demand.contains_key(ns)) {
            return Err(ClusterError::Config("a claim is for a namespace on demand"));
        }
        let mut core = cfg.core;
        core.relay = !cfg.upstream.is_empty();
        core.relay_by_namespace =
            cfg.upstream_by_namespace.iter().map(|(ns, tiers)| (ns.clone(), !tiers.is_empty())).collect();
        // Interests go on Control.
        core.max_interest_bytes = core.max_interest_bytes.min(cluster.max_frame(Lane::Control));
        let mut core = RelayCore::new(&me, cfg.authorizer, core).map_err(|_| ClusterError::Config("stream limits"))?;
        core.history = cfg.history;
        for (namespace, claim) in cfg.claims {
            core.set_claim(namespace, claim);
        }
        let writer = cfg.disk.is_some();
        if let Some(disk) = cfg.disk {
            let error = |e| ClusterError::Control(format!("the stream disk could not be read: {e}"));
            core.disk = Some(DiskStore::open(disk).await.map_err(error)?);
        }
        let inner = Arc::new(Inner {
            cluster: cluster.clone(),
            runtime: tokio::runtime::Handle::current(),
            core: Mutex::new(core),
            upstream: cfg.upstream,
            upstream_by_namespace: cfg.upstream_by_namespace,
            parent_routing: cfg.parent_routing,
            upstream_principals: cfg.upstream_principals,
            upstream_principals_by_namespace: cfg.upstream_principals_by_namespace,
            tick: cfg.tick,
            downstream_expiry: cfg.downstream_expiry,
            kick: Arc::new(Notify::new()),
            cursors: Arc::new(Notify::new()),
            writes: Arc::new(Notify::new()),
            ranked: Mutex::default(),
            endpoints: Mutex::default(),
            locals: Mutex::default(),
            demand: Mutex::default(),
            pumps: Mutex::default(),
            tasks: Mutex::default(),
            quotas,
            permits: Mutex::default(),
        });
        // Interests are upkeep, on Control; the pushes go on their namespace's lane, the parent's choice.
        for (name, lane) in [(ENDPOINT, Lane::Control), (LIVE, Lane::Live), (BULK, Lane::Bulk)] {
            let weak = Arc::downgrade(&inner);
            let endpoint =
                cluster.endpoint(name, PROTOCOL, SCHEMA).lane(lane).serve_with_peer(move |peer, mut body, reply| {
                    let Some(inner) = weak.upgrade() else { return Err(Rejection::Stopped) };
                    if lane == Lane::Control && body.first() == Some(&wire::ADVERT) {
                        body.advance(1);
                        inner.handle_advert(peer, body)?;
                        if let Some(reply) = reply {
                            let _ = reply.send(Bytes::new());
                        }
                        return Ok(());
                    }
                    let Some(reply) = reply else { return Err(Rejection::InvalidMessage) };
                    reply.send(inner.answer(lane, peer, body)?).map_err(|_| Rejection::InvalidMessage)
                });
            match endpoint {
                Ok(endpoint) => inner.endpoints.lock().push(endpoint),
                Err(e) => {
                    inner.stop();
                    return Err(e);
                }
            }
        }
        let weak = Arc::downgrade(&inner);
        let mut membership = cluster.subscribe();
        let (tick, kick) = (inner.tick, inner.kick.clone());
        let task = tokio::spawn(async move {
            let mut left = BTreeSet::new();
            loop {
                // Every event queued: a parent that left and came back since the last turn is in the view again.
                while let Poll::Ready(event) =
                    std::future::poll_fn(|cx| Poll::Ready(Pin::new(&mut membership).poll_next(cx))).await
                {
                    let Some(event) = event else { return };
                    departed(&event, &mut left);
                }
                match weak.upgrade() {
                    Some(inner) => inner.reconcile(&std::mem::take(&mut left)),
                    None => return,
                }
                tokio::select! {
                    _ = kick.notified() => {}
                    event = membership.next() => match event {
                        Some(event) => departed(&event, &mut left),
                        None => return,
                    },
                    _ = tokio::time::sleep(tick) => {}
                }
            }
        });
        inner.tasks.lock().push(task);
        if writer {
            let task = tokio::spawn(write_disk(Arc::downgrade(&inner), inner.writes.clone()));
            inner.tasks.lock().push(task);
        }
        // One connection moves at most its send buffer a round trip, and is sent at most half the receiver's.
        if let Some(host) = host {
            let short: Vec<String> = [("tcp_wmem", host.wmem_max, window), ("tcp_rmem", host.rmem_max, 2 * window)]
                .into_iter()
                .filter(|(_, max, want)| max < want)
                .map(|(name, max, want)| format!("{name} max is {max}. Set it to {want} or more."))
                .collect();
            if !short.is_empty() {
                let detail = format!(
                    "A far child gets less than the push window of {window} bytes in each round trip. {}",
                    short.join(" ")
                );
                cluster.events().record("host_tcp_limits", "", detail);
            }
        }
        Ok(Self(Arc::new(Handle(inner))))
    }

    /// Makes this node the key's origin. A key it relays becomes its own, and one it already originates is
    /// `AlreadyExists` in any generation: `restart_stream` it, or `close_stream` it first. A generation older than the
    /// one this node relays, or a follower here holds, is `GenerationMismatch`: a generation only goes up. In a
    /// namespace with `open_streams`, the stream holds one of its permits until it closes or this node goes.
    ///
    /// It starts nothing until it is polled, and holds the node until it ends. With a
    /// [`disk`](StreamNodeConfig::disk), opening a stream the disk holds reads its newest segments back first, while
    /// the node's other streams go on: from an actor's handler, hand the future to `cx.submit_future`. Dropped before
    /// it ends, it leaves the key unopened.
    pub fn open_stream(
        &self,
        key: &StreamKey,
        generation: u64,
        policy: DeliveryPolicy,
    ) -> impl Future<Output = Result<(), StreamError>> + Send + 'static {
        self.open(key, generation, policy, None)
    }

    /// Makes this node the key's origin in `after.generation`, going on from `after.sequence + 1`: the stream of a
    /// producer that moved here, which subscribers holding a cursor of that generation follow on with no reset. Its
    /// ring starts empty, and the namespace's [`history`](StreamNodeConfig::history) serves every position up to
    /// `after`, so it must hold them, the same records the old origin published. `InvalidOptions` without one, in a
    /// namespace the [`disk`](StreamNodeConfig::disk) keeps, for a `Compacted` stream, and behind the position this
    /// node already relays in that generation, which would number records again. Otherwise as
    /// [`open_stream`](Self::open_stream).
    ///
    /// The generation goes on only when every position keeps its record: publish a record only once the node that
    /// may take over holds it, and open after the last record this node holds, never writing a position again. The
    /// old origin [`close_stream`](Self::close_stream)s the key once it knows it may no longer publish.
    pub fn open_stream_after(
        &self,
        key: &StreamKey,
        after: Cursor,
        policy: DeliveryPolicy,
    ) -> impl Future<Output = Result<(), StreamError>> + Send + 'static {
        self.open(key, after.generation, policy, Some(after))
    }

    /// Makes this node the key's origin continuing `cfg.generation` at `cfg.next_seq` under fencing
    /// epoch `cfg.origin_epoch`, pre-seeding its ring (and compacted state when `Compacted`) with
    /// `cfg.seed_batches`. Downstream relays prefer the highest `origin_epoch` an origin of `key`
    /// advertises, reject pushes from strictly older epochs while a parent that holds the key shows
    /// the higher one, and splice subscribers across failover at `seq + 1` with zero `ResetRequired`
    /// and zero duplicate or gapped records.
    pub fn open_stream_continuing(&self, key: &StreamKey, cfg: OpenContinuing) -> Result<(), StreamError> {
        let origin_epoch = cfg.origin_epoch;
        let res = self.0.with(|core| {
            let open = core.limits(key).and_then(|l| l.open_streams).filter(|_| !core.originates(key));
            let permit = match (&self.0.quotas, open) {
                (Some(quotas), Some(max)) => Some(
                    quotas
                        .acquire(key.namespace(), &OPEN.with_max(max))
                        .map_err(|denied| core.over_quota(key, NamespaceLimit::OpenStreams, denied.retry_after()))?,
                ),
                _ => None,
            };
            core.open_stream_continuing(key, cfg)?;
            if let Some(permit) = permit {
                self.0.permits.lock().insert(key.clone(), permit);
            }
            Ok(())
        });
        if res.is_ok() && origin_epoch > 0 {
            self.0.0.broadcast_advert(key, origin_epoch);
        }
        res
    }

    /// Atomically opens a [`Compacted`](DeliveryPolicy::Compacted) stream with initial keyed
    /// records already installed in its state before any subscriber or parked follower observes it.
    /// Returns `InvalidOptions` for non-compacted streams or namespaces persisted on disk.
    pub fn open_stream_seeded(
        &self,
        key: &StreamKey,
        generation: u64,
        policy: DeliveryPolicy,
        seed: Vec<Payload>,
    ) -> impl Future<Output = Result<(), StreamError>> + Send + 'static {
        let (node, key) = (self.0.clone(), key.clone());
        async move {
            node.with(|core| {
                let open = core.limits(&key).and_then(|l| l.open_streams).filter(|_| !core.originates(&key));
                let permit = match (&node.quotas, open) {
                    (Some(quotas), Some(max)) => {
                        Some(quotas.acquire(key.namespace(), &OPEN.with_max(max)).map_err(|denied| {
                            core.over_quota(&key, NamespaceLimit::OpenStreams, denied.retry_after())
                        })?)
                    }
                    _ => None,
                };
                core.open_stream_seeded(&key, generation, policy, &seed)?;
                if let Some(permit) = permit {
                    node.permits.lock().insert(key.clone(), permit);
                }
                Ok(())
            })
        }
    }

    fn open(
        &self,
        key: &StreamKey,
        generation: u64,
        policy: DeliveryPolicy,
        after: Option<Cursor>,
    ) -> impl Future<Output = Result<(), StreamError>> + Send + 'static {
        let (node, key) = (self.0.clone(), key.clone());
        async move {
            let reader = match after {
                Some(_) => None,
                None => node.core.lock().disk_read(&key, generation, policy)?,
            };
            let read = match reader {
                Some(reader) => Some(reader.read().await),
                None => None,
            };
            node.with(|core| {
                let open = core.limits(&key).and_then(|l| l.open_streams).filter(|_| !core.originates(&key));
                let permit = match (&node.quotas, open) {
                    (Some(quotas), Some(max)) => {
                        Some(quotas.acquire(key.namespace(), &OPEN.with_max(max)).map_err(|denied| {
                            core.over_quota(&key, NamespaceLimit::OpenStreams, denied.retry_after())
                        })?)
                    }
                    _ => None,
                };
                match after {
                    Some(after) => core.open_stream_after(&key, after, policy)?,
                    None => core.open_read(&key, generation, policy, read)?,
                }
                if let Some(permit) = permit {
                    node.permits.lock().insert(key.clone(), permit);
                }
                Ok(())
            })
        }
    }

    /// Admission is neither delivery nor durability. A rejection returns the records, and none of them was published:
    /// `UnknownStream` when this node does not originate the key (open it again), `LimitExceeded` for a batch past
    /// `hub.max_batch_records`, `hub.max_batch_bytes` or its namespace's rate a second (split it),
    /// `Recovery(InvalidBatch)` for an empty batch or more than one record under `ReplaceableState` or a record that is
    /// not [`keyed`](crate::keyed) under `Compacted`. None of them clears by waiting, and a slow subscriber never
    /// refuses a publish: its `slow_consumer` policy resets, detaches or coalesces it instead. `StateFull` for a batch
    /// that would leave a compacted stream past its limits clears once a publish removes keys. `QuotaExceeded` is the
    /// namespace's ring budget, which its compacted states count toward and closing another of its streams here makes
    /// room in, or its rate, which clears after `retry_after`. A refused batch takes none of the rate.
    ///
    /// On a stream kept on disk the cursor returned is admitted, not yet durable: the records reach subscribers once
    /// they are synced, and [`cursor`](Self::cursor) says how far that is. `Disk(Full)` or `Disk(Failed)` while the
    /// last write failed, and `Disk(Behind)` while `max_unwritten_bytes` wait for the disk, clear once a write
    /// succeeds. A refused batch is not written.
    pub fn publish(&self, key: &StreamKey, records: Vec<Payload>) -> Result<Cursor, PublishError<Vec<Payload>>> {
        let publish = |records: Vec<Payload>, trace| {
            if self.0.quotas.is_none() {
                return self.0.with(|core| core.publish_unrated(key, records, trace));
            }
            let rated = |l: &NamespaceLimits| l.records_per_sec.or(l.bytes_per_sec).is_some();
            self.0.with(|core| {
                let quota = self.0.quotas.as_ref().and_then(|q| Some((q, core.limits(key).filter(rated)?)));
                core.publish_admitted(key, records, trace, |records| {
                    quota.map_or(Ok(()), |(quotas, limits)| take(quotas, key, limits, records))
                })
            })
        };
        let Some(parent) = TraceContext::current() else { return publish(records, None) };
        if !parent.is_sampled() {
            return publish(records, Some(parent));
        }
        let (here, started) = (parent.child(), Instant::now());
        let mut span = Span::begin(parent, here.span, SpanKind::Stream, key.to_string());
        let published = publish(records, Some(here));
        span.busy = started.elapsed();
        span.error = published.as_ref().err().map(|e| e.error.kind());
        self.0.cluster.tracer().record(span);
        published
    }

    /// A [`history`](StreamNodeConfig::history) source's read for `key` is in: the subscriptions it answered
    /// `Pending` are driven again.
    pub fn history_ready(&self, key: &StreamKey) {
        self.0.with(|core| core.history_ready(key));
    }

    pub fn restart_stream(&self, key: &StreamKey, generation: u64) -> Result<(), StreamError> {
        let restarted = self.0.with(|core| core.restart_stream(key, generation));
        self.0.cursors.notify_waiters();
        restarted
    }

    /// Starts a new sequence domain on a [`Compacted`](DeliveryPolicy::Compacted) stream with
    /// initial keyed records atomically installed before resetting subscribers.
    /// Returns `InvalidOptions` for non-compacted streams or namespaces persisted on disk.
    pub fn restart_stream_seeded(
        &self,
        key: &StreamKey,
        generation: u64,
        seed: Vec<Payload>,
    ) -> Result<(), StreamError> {
        let restarted = self.0.with(|core| core.restart_stream_seeded(key, generation, &seed));
        self.0.cursors.notify_waiters();
        restarted
    }

    pub fn close_stream(&self, key: &StreamKey) -> Result<(), StreamError> {
        let closed = self.0.with(|core| {
            self.0.permits.lock().remove(key);
            core.close_stream(key)
        });
        self.0.cursors.notify_waiters();
        closed
    }

    /// The last record subscribers can see. On a stream kept on disk, the last one synced: a crash loses none of
    /// them.
    pub fn cursor(&self, key: &StreamKey) -> Option<Cursor> {
        self.0.core.lock().cursor(key)
    }

    /// Waits until [`cursor`](Self::cursor) reaches `at`, a cursor [`publish`](Self::publish) returned, and returns
    /// it: on a stream kept on disk once the write that holds `at` is synced, so an answer sent after it survives any
    /// crash; at once without a disk. Waiting on the last of several publishes waits for them all.
    ///
    /// `UnknownStream` where this node does not originate the key, or once the open that admitted `at` ends first
    /// (`close_stream`, `restart_stream`, the node dropped): `at` was not confirmed, and [`stored`](Self::stored) on
    /// the next start says what the disk kept. `Recovery(GenerationMismatch)` for another generation than the open's,
    /// `InvalidOptions` for a position never admitted. It waits on through `Disk(Full)` and `Disk(Failed)`, as each
    /// write is tried again: bound it with the caller's own deadline. It never keeps the node alive.
    pub fn wait_cursor(
        &self,
        key: &StreamKey,
        at: Cursor,
    ) -> impl Future<Output = Result<Cursor, StreamError>> + Send + 'static {
        let open = self.0.core.lock().wait_open(key, at);
        let (node, cursors, key) = (Arc::downgrade(&self.0.0), self.0.cursors.clone(), key.clone());
        async move {
            let open = match open? {
                Ok(open) => open,
                Err(visible) => return Ok(visible),
            };
            loop {
                let mut told = std::pin::pin!(cursors.notified());
                told.as_mut().enable();
                let Some(node) = node.upgrade() else { return Err(StreamError::UnknownStream) };
                let reached = node.core.lock().reached(&key, at, open);
                if let Some(reached) = reached {
                    return reached;
                }
                drop(node);
                told.await;
            }
        }
    }

    /// The generation and last record the disk holds of a stream this node has not opened since it started: open
    /// that generation to resume it. `None` for a stream the disk does not hold, and once it is open.
    pub fn stored(&self, key: &StreamKey) -> Option<Cursor> {
        self.0.core.lock().stored(key)
    }

    /// Per-stream disk retention and segment summary for an open durable stream, or `None` if not kept on disk.
    pub fn disk_info(&self, key: &StreamKey) -> Option<StreamDiskInfo> {
        self.0.core.lock().disk_info(key)
    }

    /// Updates the disk retention policy for a configured namespace on both open and future streams and wakes
    /// the disk writer to enforce it immediately. Returns `false` if no disk store or namespace matches.
    pub fn set_disk_retention(&self, retention: Retention) -> bool {
        let updated = self.0.core.lock().set_disk_retention(retention);
        if updated {
            self.0.writes.notify_one();
        }
        updated
    }

    /// Forces a fresh state checkpoint segment roll for an open `Compacted` stream kept on disk so older
    /// segments become eligible for retention pruning immediately. Returns `Ok(false)` when no new records
    /// have been admitted since the last checkpoint segment.
    pub fn compact_disk(&self, key: &StreamKey) -> Result<bool, StreamError> {
        let compacted = self.0.core.lock().compact_disk(key)?;
        if compacted {
            self.0.writes.notify_one();
        }
        Ok(compacted)
    }

    /// Schedules an immediate disk retention sweep across all durable streams without waiting for `RETAIN_EVERY`.
    /// Returns `true` if any stream has segments eligible for retention inspection.
    pub fn prune_disk(&self) -> bool {
        let scheduled = self.0.core.lock().prune_disk();
        if scheduled {
            self.0.writes.notify_one();
        }
        scheduled
    }

    /// On a node with tiers for the key's namespace, subscribing to a stream it does not have starts pulling it; with
    /// none it is `UnknownStream`. A `Live` subscription follows the key: a restart or a close and re-open is a new
    /// `Ready`, not an end.
    pub fn subscribe(&self, key: &StreamKey, options: SubscribeOptions) -> Result<Subscription, StreamError> {
        let inbox = Arc::new(Mutex::new(Inbox { events: VecDeque::new(), behind: true, open: true, waker: None }));
        let id = self.0.with(|core| core.subscribe(key, options))?;
        self.0.locals.lock().insert(id, LocalTarget::Single(inbox.clone()));
        Ok(Subscription { node: self.0.clone(), id, inbox })
    }

    /// Subscribes to `key` with automatic continuity and reset recovery governed by [`FollowMode`].
    /// [`Follower`] implements `axon::Stream<Item = StreamEvent>` and can be attached directly via `cx.attach`.
    pub fn follow(
        &self,
        key: &StreamKey,
        options: SubscribeOptions,
        mode: FollowMode,
    ) -> Result<Follower, StreamError> {
        self.follow_with(key, options, FollowPolicy::from(mode))
    }

    /// Subscribes to `key` with full [`FollowPolicy`] control over reset recovery, bounded retry
    /// backoff on transient subscribe errors, and optional [`StreamEvent::UpstreamInterrupted`]
    /// notifications.
    pub fn follow_with(
        &self,
        key: &StreamKey,
        options: SubscribeOptions,
        policy: FollowPolicy,
    ) -> Result<Follower, StreamError> {
        let sub = self.subscribe(key, options)?;
        let initial_cursor = match options.start {
            StartPosition::After(c) | StartPosition::FollowAfter(c) => Some(c),
            _ => None,
        };
        Ok(Follower {
            node: self.clone(),
            key: key.clone(),
            options,
            policy,
            sub: Some(sub),
            cursor: initial_cursor,
            retry: None,
            resets: 0,
            resubscribes: 0,
            halted: false,
        })
    }

    /// Creates a multiplexed subscription set sharing one waker and draining ready keys in fair
    /// round-robin order. [`StreamMux`] implements `axon::Stream<Item = (StreamKey, StreamEvent)>`
    /// and can be attached directly to an actor via `cx.attach`.
    pub fn mux(&self) -> (MuxHandle, StreamMux) {
        let state = Arc::new(Mutex::new(MuxState::default()));
        let signals = Arc::new(MuxSignals::default());
        (
            MuxHandle { node: self.0.clone(), state: state.clone(), signals: signals.clone() },
            StreamMux {
                node: self.0.clone(),
                state,
                signals,
                retry_sleep: None,
                local_buf: VecDeque::with_capacity(32),
                scratch_picked: Vec::with_capacity(32),
                scratch_polled: Vec::with_capacity(32),
                seen_unsub_gen: 0,
            },
        )
    }

    /// Creates a multiplexed subscription set yielding [`MuxEvent`] (including
    /// [`MuxEvent::MemberLeft`] for [`MuxHandle::follow_members`]).
    pub fn mux_events(&self) -> (MuxHandle, MuxEvents) {
        let (handle, mux) = self.mux();
        (handle, mux.into_events())
    }

    /// Current queued bytes, records, and events for local subscription `id`, or `None` if unknown.
    pub fn subscription_usage(&self, id: u64) -> Option<QueueUsage> {
        self.0.core.lock().subscription_usage(id)
    }

    /// The keys of an on-demand namespace ([`StreamNodeConfig::on_demand`]) wanted now, those in their linger among
    /// them, and the changes after it: open a key told [`Demand::Wanted`], and close one told [`Demand::Unwanted`] when
    /// nothing else needs it open. `Unwanted` comes for a key never opened too, one whose open failed: its close
    /// answers `UnknownStream`. A key wanted again after its close is told `Wanted` again. One feed per namespace at a
    /// time: `AlreadyExists` while another is held, `InvalidOptions` for a namespace not on demand.
    pub fn demand(&self, namespace: &str) -> Result<(Vec<StreamKey>, DemandFeed), StreamError> {
        let wanted = self.0.with(|core| {
            let mut feeds = self.0.demand.lock();
            if feeds.contains_key(namespace) {
                return Err(StreamError::AlreadyExists);
            }
            let wanted = core.wanted(namespace)?;
            feeds.insert(namespace.to_owned(), None);
            Ok(wanted)
        })?;
        Ok((wanted, DemandFeed { node: self.0.clone(), namespace: namespace.to_owned(), taken: VecDeque::new() }))
    }

    /// Asks the claims ([`StreamNodeConfig::claim`]) again, as each membership change does: call it when what a claim
    /// reads changes otherwise. A key waiting here for its open that is no longer this node's is let go, told
    /// [`Demand::Unwanted`] if it was told wanted, and its followers and children ask a parent instead. A key pulled
    /// from a parent that is this node's now is pulled no more, and is told `Wanted`. A key open here stays open: the
    /// application closes the keys it no longer owns.
    pub fn reclaim(&self) {
        self.0.with(RelayCore::reclaim);
    }

    pub fn parent_of(&self, key: &StreamKey) -> Option<String> {
        self.0.core.lock().parent_of(key).map(|p| p.node.to_string())
    }

    /// Swaps the stream authorizer on this running node for instant revocation.
    /// Downstream branches no longer permitted are ended immediately with `EndReason::Revoked`,
    /// and relayed feeds whose verified origin is no longer allowed to publish are refused.
    pub fn set_authorizer(&self, authorizer: SharedAuthorizer) {
        let now = {
            let _clock = self.0.runtime.enter();
            Instant::now().into_std()
        };
        self.0.with(|core| core.update_authorizer(|a| *a = authorizer, now));
    }

    pub fn stats(&self) -> RelayStats {
        self.0.core.lock().stats()
    }

    /// Push tasks alive, one per child and lane being fed; a test checks each ends with its child.
    #[doc(hidden)]
    pub fn pumps(&self) -> usize {
        self.0.pumps.lock().len()
    }

    /// Per-stream positions and recent events. Not sampled by telemetry: it grows with the streams.
    pub fn detail(&self, limit: usize) -> StreamDetail {
        let wall_ms = axon::trace::unix_micros() / 1000;
        // From any thread, on the node's clock.
        let now = {
            let _clock = self.0.runtime.enter();
            Instant::now().into_std()
        };
        let core = self.0.core.lock();
        let (streams, total) = core.streams(limit, now);
        StreamDetail { streams, total, events: core.events(now, wall_ms) }
    }
}

impl Inner {
    fn stop(&self) {
        for endpoint in std::mem::take(&mut *self.endpoints.lock()) {
            self.cluster.unserve(endpoint);
        }
        for task in self.tasks.lock().drain(..) {
            task.abort();
        }
        self.permits.lock().clear();
        // The directory is free for the next node once a write still landing lets it go.
        self.core.lock().disk = None;
        self.cursors.notify_waiters();
    }
}

/// Again for a pump that a task's last turn started after the handle stopped the node.
impl Drop for Inner {
    fn drop(&mut self) {
        self.stop();
    }
}

/// A local subscriber. Dropping it unsubscribes.
pub struct Subscription {
    node: Arc<Handle>,
    id: u64,
    inbox: Arc<Mutex<Inbox>>,
}

/// What the hub has handed one subscription. It takes a fill only when empty, so it holds at
/// most one hub queue's worth and the hub's limits still see a subscriber that falls behind.
struct Inbox {
    events: VecDeque<StreamEvent>,
    /// The hub may hold events a fill left there.
    behind: bool,
    open: bool,
    waker: Option<Waker>,
}

impl Inbox {
    /// Called with the core locked. Returns the waker to wake once this inbox is unlocked.
    fn fill(&mut self, core: &mut RelayCore<SharedAuthorizer>, id: u64) -> Option<Waker> {
        if !self.events.is_empty() {
            self.behind = true;
            return None;
        }
        (self.behind, self.open) = (false, core.fill_inbox(id, &mut self.events));
        self.waker.take()
    }
}

impl Subscription {
    /// The next event; `None` after the terminal one.
    pub async fn next(&mut self) -> Option<StreamEvent> {
        std::future::poll_fn(|cx| Pin::new(&mut *self).poll_next(cx)).await
    }

    /// Current queued bytes, records, and events across the hub branch and local inbox.
    pub fn usage(&self) -> QueueUsage {
        let mut usage = self.node.core.lock().subscription_usage(self.id).unwrap_or_default();
        let inbox = self.inbox.lock();
        for event in &inbox.events {
            match event {
                StreamEvent::Batch(b) | StreamEvent::Replacement { batch: b } => {
                    usage.bytes += b.bytes();
                    usage.records += b.len();
                    usage.events += 1;
                }
                StreamEvent::Snapshot(s) => {
                    usage.bytes += s.bytes();
                    usage.events += 1;
                }
                _ => {}
            }
        }
        usage
    }
}

impl Subscription {
    /// Pops the next immediately available event without blocking or overwriting any registered waker.
    pub(crate) fn try_next(&mut self) -> Option<StreamEvent> {
        loop {
            {
                let mut inbox = self.inbox.lock();
                if let Some(event) = inbox.events.pop_front() {
                    return Some(event);
                }
                if !inbox.open || !inbox.behind {
                    return None;
                }
            }
            let (id, inbox) = (self.id, &self.inbox);
            self.node.with(|core| drop(inbox.lock().fill(core, id)));
        }
    }
}

/// A subscription is a stream of events, so an actor can own it: `cx.attach(subscription, map)`.
impl Stream for Subscription {
    type Item = StreamEvent;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<StreamEvent>> {
        let this = self.get_mut();
        loop {
            {
                let mut inbox = this.inbox.lock();
                if let Some(event) = inbox.events.pop_front() {
                    return Poll::Ready(Some(event));
                }
                if !inbox.open {
                    return Poll::Ready(None);
                }
                if !inbox.behind {
                    // Registered under the lock a fill takes, so a fill cannot slip in unseen.
                    if !inbox.waker.as_ref().is_some_and(|w| w.will_wake(cx.waker())) {
                        inbox.waker = Some(cx.waker().clone());
                    }
                    return Poll::Pending;
                }
            }
            let (id, inbox) = (this.id, &this.inbox);
            this.node.with(|core| drop(inbox.lock().fill(core, id)));
        }
    }
}

impl Drop for Subscription {
    fn drop(&mut self) {
        self.node.locals.lock().remove(&self.id);
        self.node.with(|core| core.unsubscribe(self.id));
    }
}

fn is_transient_subscribe_error(err: &StreamError) -> bool {
    matches!(err, StreamError::LimitExceeded | StreamError::QuotaExceeded { .. } | StreamError::OutOfSync)
}

fn retry_delay(policy: &FollowPolicy, err: &StreamError, failures: u32) -> Duration {
    let base = policy.retry_backoff.delay(failures);
    match err {
        StreamError::QuotaExceeded { retry_after: Some(hint), .. } => base.max(*hint).min(policy.retry_backoff.max),
        _ => base,
    }
}

struct FollowerRetry {
    start: StartPosition,
    failures: u32,
    sleep: Pin<Box<tokio::time::Sleep>>,
}

/// Auto-continuing subscription wrapper created by [`StreamNode::follow`] or
/// [`StreamNode::follow_with`]. Tracks the last applied cursor, transparently re-subscribes
/// according to [`FollowPolicy`], and retries transient subscribe errors (such as
/// [`StreamError::LimitExceeded`]) with bounded [`axon::Backoff`] instead of halting permanently.
impl std::fmt::Debug for Follower {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Follower")
            .field("key", &self.key)
            .field("cursor", &self.cursor)
            .field("resets", &self.resets)
            .field("resubscribes", &self.resubscribes)
            .field("retrying", &self.retry.is_some())
            .field("halted", &self.halted)
            .finish()
    }
}

pub struct Follower {
    node: StreamNode,
    key: StreamKey,
    options: SubscribeOptions,
    policy: FollowPolicy,
    sub: Option<Subscription>,
    cursor: Option<Cursor>,
    retry: Option<FollowerRetry>,
    resets: u64,
    resubscribes: u64,
    halted: bool,
}

impl Follower {
    /// Returns the next event, or `None` once the follower has halted.
    pub async fn next(&mut self) -> Option<StreamEvent> {
        std::future::poll_fn(|cx| Pin::new(&mut *self).poll_next(cx)).await
    }

    /// Last cursor observed from `Ready`, `Batch`, `Replacement`, or `Snapshot`.
    pub fn cursor(&self) -> Option<Cursor> {
        self.cursor
    }

    /// Number of `ResetRequired` events recovered automatically under [`FollowMode::FollowForever`].
    pub fn resets(&self) -> u64 {
        self.resets
    }

    /// Number of automatic re-subscriptions performed.
    pub fn resubscribes(&self) -> u64 {
        self.resubscribes
    }

    /// Current queued bytes, records, and events on the active underlying subscription, if any.
    pub fn usage(&self) -> QueueUsage {
        self.sub.as_ref().map_or_default(Subscription::usage)
    }

    fn note_event(&mut self, event: &StreamEvent) {
        match event {
            StreamEvent::Ready { start: Some(cursor) } => self.cursor = Some(*cursor),
            StreamEvent::Batch(batch) | StreamEvent::Replacement { batch } => self.cursor = Some(batch.cursor()),
            StreamEvent::Snapshot(snapshot) => self.cursor = Some(snapshot.through()),
            _ => {}
        }
    }

    /// Attempts immediate resubscription; schedules a bounded backoff retry on transient errors,
    /// and halts only on permanent errors. Returns `true` if subscribed or scheduled for retry.
    fn resubscribe(&mut self, start: StartPosition) -> bool {
        let opts = SubscribeOptions { start, ..self.options };
        // Drop old subscription first so namespace subscription quotas stay balanced.
        self.sub = None;
        self.retry = None;
        match self.node.subscribe(&self.key, opts) {
            Ok(sub) => {
                self.sub = Some(sub);
                self.resubscribes += 1;
                true
            }
            Err(err) if is_transient_subscribe_error(&err) => {
                let delay = retry_delay(&self.policy, &err, 1);
                self.retry = Some(FollowerRetry { start, failures: 1, sleep: Box::pin(tokio::time::sleep(delay)) });
                true
            }
            Err(_) => {
                self.halted = true;
                false
            }
        }
    }

    fn handle_event(&mut self, event: StreamEvent) -> Option<StreamEvent> {
        self.note_event(&event);
        match event {
            StreamEvent::End(reason) => {
                let transient = matches!(reason, EndReason::StreamClosed | EndReason::UpstreamLost);
                match self.policy.mode {
                    FollowMode::FollowGeneration | FollowMode::FollowForever { .. } if transient => {
                        let start = self.cursor.map(StartPosition::FollowAfter).unwrap_or(self.options.start);
                        if self.resubscribe(start) {
                            return self
                                .policy
                                .report_interruptions
                                .then_some(StreamEvent::UpstreamInterrupted(reason));
                        }
                        Some(StreamEvent::End(reason))
                    }
                    _ => {
                        self.halted = true;
                        Some(StreamEvent::End(reason))
                    }
                }
            }
            StreamEvent::ResetRequired(reason) => match self.policy.mode {
                FollowMode::FollowForever { .. } => {
                    self.resets += 1;
                    self.cursor = None;
                    let next_start = self.policy.next_start_for_reset(reason);
                    let _ = self.resubscribe(next_start);
                    Some(StreamEvent::ResetRequired(reason))
                }
                FollowMode::Once | FollowMode::FollowGeneration => {
                    self.halted = true;
                    Some(StreamEvent::ResetRequired(reason))
                }
            },
            other => Some(other),
        }
    }

    /// Pops the next immediately ready event without blocking or touching any waker.
    pub(crate) fn try_next(&mut self) -> Option<StreamEvent> {
        loop {
            if self.halted || self.retry.is_some() {
                return None;
            }
            let event = self.sub.as_mut()?.try_next()?;
            if let Some(out) = self.handle_event(event) {
                return Some(out);
            }
        }
    }
}

impl Stream for Follower {
    type Item = StreamEvent;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<StreamEvent>> {
        let this = self.get_mut();
        loop {
            if this.halted {
                return Poll::Ready(None);
            }
            if let Some(retry) = this.retry.as_mut() {
                match retry.sleep.as_mut().poll(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(()) => {
                        let start = retry.start;
                        let opts = SubscribeOptions { start, ..this.options };
                        match this.node.subscribe(&this.key, opts) {
                            Ok(sub) => {
                                this.sub = Some(sub);
                                this.resubscribes += 1;
                                this.retry = None;
                                continue;
                            }
                            Err(err) if is_transient_subscribe_error(&err) => {
                                retry.failures = retry.failures.saturating_add(1);
                                let delay = retry_delay(&this.policy, &err, retry.failures);
                                retry.sleep.as_mut().reset(Instant::now() + delay);
                                continue;
                            }
                            Err(_) => {
                                this.retry = None;
                                this.halted = true;
                                return Poll::Ready(None);
                            }
                        }
                    }
                }
            }
            let Some(sub) = this.sub.as_mut() else {
                this.halted = true;
                return Poll::Ready(None);
            };
            match Pin::new(sub).poll_next(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(None) => {
                    this.halted = true;
                    return Poll::Ready(None);
                }
                Poll::Ready(Some(event)) => {
                    if let Some(out) = this.handle_event(event) {
                        return Poll::Ready(Some(out));
                    }
                }
            }
        }
    }
}

/// The changes to what an on-demand namespace's followers want, from [`StreamNode::demand`]. What it has not taken is
/// held at most once per key, and a change undone before it is taken is not told, so a slow reader falls behind by
/// keys, not by changes. An `axon::Stream`, for `cx.attach`; it never ends, and holds the node, as a subscription does.
/// Dropping it lets `demand` give another.
pub struct DemandFeed {
    node: Arc<Handle>,
    namespace: String,
    taken: VecDeque<Demand>,
}

impl DemandFeed {
    pub async fn next(&mut self) -> Option<Demand> {
        std::future::poll_fn(|cx| Pin::new(&mut *self).poll_next(cx)).await
    }
}

impl Stream for DemandFeed {
    type Item = Demand;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Demand>> {
        let this = self.get_mut();
        if this.taken.is_empty() {
            // The waker is set under the lock a change is told under, so none slips in unseen.
            let mut core = this.node.core.lock();
            this.taken.extend(core.take_demand(&this.namespace));
            if this.taken.is_empty() {
                if let Some(waker) = this.node.demand.lock().get_mut(&this.namespace) {
                    *waker = Some(cx.waker().clone());
                }
                return Poll::Pending;
            }
        }
        Poll::Ready(this.taken.pop_front())
    }
}

impl Drop for DemandFeed {
    fn drop(&mut self) {
        self.node.demand.lock().remove(&self.namespace);
    }
}

/// Event yielded by [`StreamMux::next_event`] and [`MuxEvents`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MuxEvent {
    /// A stream event delivered for `StreamKey`.
    Stream(StreamKey, StreamEvent),
    /// A member followed via [`MuxHandle::follow_members`] left the placement set and its stream was unsubscribed.
    MemberLeft(StreamKey),
}

struct MuxFollow {
    options: SubscribeOptions,
    policy: FollowPolicy,
    cursor: Option<Cursor>,
    retry: Option<(StartPosition, u32, Instant)>,
}

struct MuxEntry {
    key: StreamKey,
    sub_id: Option<u64>,
    in_ready: bool,
    follow: Option<MuxFollow>,
}

#[derive(Default)]
struct MuxState {
    next_handle: u64,
    /// Stable external handle id -> entry.
    subs: HashMap<u64, MuxEntry, IdHash>,
    /// Active core subscription id -> external handle id.
    sub_to_handle: HashMap<u64, u64, IdHash>,
    ready: VecDeque<u64>,
    events: VecDeque<MuxEvent>,
    /// Count of entries in `subs` with an active retry timer (`follow.retry.is_some()`).
    /// Lets the steady-state poll path skip `Instant::now()` and any scan over `subs`.
    pending_retries: usize,
    waker: Option<Waker>,
    closed: bool,
}

impl MuxState {
    fn alloc_handle(&mut self) -> u64 {
        self.next_handle = self.next_handle.wrapping_add(1).max(1);
        while self.subs.contains_key(&self.next_handle) {
            self.next_handle = self.next_handle.wrapping_add(1).max(1);
        }
        self.next_handle
    }

    #[inline]
    fn on_wake(&mut self, sub_id: u64) -> Option<Waker> {
        let &handle_id = self.sub_to_handle.get(&sub_id)?;
        let entry = self.subs.get_mut(&handle_id)?;
        if !entry.in_ready {
            entry.in_ready = true;
            self.ready.push_back(handle_id);
        }
        self.waker.take()
    }

    fn push_event(&mut self, event: MuxEvent) -> Option<Waker> {
        if self.closed {
            return None;
        }
        self.events.push_back(event);
        self.waker.take()
    }
}

/// Control handle for dynamically adding and removing subscriptions in a [`StreamMux`].
#[derive(Default)]
struct MuxSignals {
    unsub_gen: std::sync::atomic::AtomicU64,
    control_events: std::sync::atomic::AtomicUsize,
}

#[derive(Clone)]
pub struct MuxHandle {
    node: Arc<Handle>,
    state: Arc<Mutex<MuxState>>,
    signals: Arc<MuxSignals>,
}

impl MuxHandle {
    /// Adds a subscription for `key` to the multiplexed set and returns its subscription id.
    /// Returns `UnknownSubscription` if the paired [`StreamMux`] has been dropped.
    pub fn subscribe(&self, key: &StreamKey, options: SubscribeOptions) -> Result<u64, StreamError> {
        self.insert_entry(key, options, None)
    }

    /// Adds an auto-continuing subscription for `key` governed by `policy` to the multiplexed set,
    /// sharing [`StreamMux`]'s single waker and retry timer. Returns a stable subscription handle id
    /// preserved across automatic re-subscriptions.
    pub fn follow(&self, key: &StreamKey, options: SubscribeOptions, policy: FollowPolicy) -> Result<u64, StreamError> {
        let initial_cursor = match options.start {
            StartPosition::After(c) | StartPosition::FollowAfter(c) => Some(c),
            _ => None,
        };
        let follow = MuxFollow { options, policy, cursor: initial_cursor, retry: None };
        self.insert_entry(key, options, Some(follow))
    }

    /// Dynamically follows `key_for(&member)` for every admitted live member matching `placement`.
    /// Auto-subscribes on join (retrying transient subscribe errors with `policy.retry_backoff`)
    /// and unsubscribes + emits [`MuxEvent::MemberLeft`] on departure. Dropping the returned
    /// [`MemberFollowGuard`] stops watching membership and unsubscribes all member streams it added.
    pub fn follow_members<F>(
        &self,
        placement: Placement,
        key_for: F,
        options: SubscribeOptions,
        policy: FollowPolicy,
    ) -> MemberFollowGuard
    where
        F: Fn(&str) -> StreamKey + Send + Sync + 'static,
    {
        let handle = self.clone();
        let tracked = Arc::new(Mutex::new(BTreeMap::<Arc<str>, (StreamKey, u64)>::new()));
        let tracked_task = tracked.clone();
        let mut changes = self.node.cluster.nodes(&placement).changes();
        let task = self.node.runtime.spawn(async move {
            while let Some(change) = changes.next().await {
                if handle.state.lock().closed {
                    break;
                }
                match change {
                    NodeChange::Joined(member) => {
                        let key = key_for(&member);
                        let id = handle.follow_or_schedule(&key, options, policy.clone());
                        if let Ok(id) = id {
                            let old = tracked_task.lock().insert(member, (key, id));
                            if let Some((_, old_id)) = old {
                                handle.unsubscribe(old_id);
                            }
                        }
                    }
                    NodeChange::Left(member) => {
                        let removed = tracked_task.lock().remove(&member);
                        if let Some((key, id)) = removed {
                            handle.unsubscribe(id);
                            let waker = {
                                let mut st = handle.state.lock();
                                let w = st.push_event(MuxEvent::MemberLeft(key));
                                handle
                                    .signals
                                    .control_events
                                    .store(st.events.len(), std::sync::atomic::Ordering::Release);
                                w
                            };
                            if let Some(waker) = waker {
                                waker.wake();
                            }
                        }
                    }
                }
            }
        });
        MemberFollowGuard { handle: self.clone(), tracked, task: Some(task) }
    }

    fn insert_entry(
        &self,
        key: &StreamKey,
        options: SubscribeOptions,
        follow: Option<MuxFollow>,
    ) -> Result<u64, StreamError> {
        if self.state.lock().closed {
            return Err(StreamError::UnknownSubscription);
        }
        let sub_id = self.node.with(|core| core.subscribe(key, options))?;
        self.node.locals.lock().insert(sub_id, LocalTarget::Mux(self.state.clone()));
        let (handle_id, waker) = {
            let mut state = self.state.lock();
            if state.closed {
                drop(state);
                self.node.locals.lock().remove(&sub_id);
                self.node.with(|core| core.unsubscribe(sub_id));
                return Err(StreamError::UnknownSubscription);
            }
            let handle_id = if follow.is_none() && !state.subs.contains_key(&sub_id) {
                state.next_handle = state.next_handle.max(sub_id);
                sub_id
            } else {
                state.alloc_handle()
            };
            state.subs.insert(handle_id, MuxEntry { key: key.clone(), sub_id: Some(sub_id), in_ready: true, follow });
            state.sub_to_handle.insert(sub_id, handle_id);
            state.ready.push_back(handle_id);
            (handle_id, state.waker.take())
        };
        if let Some(waker) = waker {
            waker.wake();
        }
        Ok(handle_id)
    }

    fn follow_or_schedule(
        &self,
        key: &StreamKey,
        options: SubscribeOptions,
        policy: FollowPolicy,
    ) -> Result<u64, StreamError> {
        match self.follow(key, options, policy.clone()) {
            Ok(id) => Ok(id),
            Err(err) if is_transient_subscribe_error(&err) => {
                let delay = retry_delay(&policy, &err, 1);
                let retry_at = Instant::now() + delay;
                let initial_cursor = match options.start {
                    StartPosition::After(c) | StartPosition::FollowAfter(c) => Some(c),
                    _ => None,
                };
                let follow =
                    MuxFollow { options, policy, cursor: initial_cursor, retry: Some((options.start, 1, retry_at)) };
                let (handle_id, waker) = {
                    let mut state = self.state.lock();
                    if state.closed {
                        return Err(StreamError::UnknownSubscription);
                    }
                    let handle_id = state.alloc_handle();
                    state.subs.insert(
                        handle_id,
                        MuxEntry { key: key.clone(), sub_id: None, in_ready: false, follow: Some(follow) },
                    );
                    state.pending_retries += 1;
                    (handle_id, state.waker.take())
                };
                if let Some(waker) = waker {
                    waker.wake();
                }
                Ok(handle_id)
            }
            Err(err) => Err(err),
        }
    }

    /// Removes subscription `id` from the multiplexed set. Returns `true` if it was present.
    pub fn unsubscribe(&self, id: u64) -> bool {
        let removed = {
            let mut state = self.state.lock();
            match state.subs.remove(&id) {
                Some(entry) => {
                    self.signals.unsub_gen.fetch_add(1, std::sync::atomic::Ordering::Release);
                    if entry.follow.as_ref().is_some_and(|f| f.retry.is_some()) {
                        state.pending_retries = state.pending_retries.saturating_sub(1);
                    }
                    if let Some(sub_id) = entry.sub_id {
                        state.sub_to_handle.remove(&sub_id);
                    }
                    Some(entry.sub_id)
                }
                None => None,
            }
        };
        match removed {
            Some(Some(sub_id)) => {
                self.node.locals.lock().remove(&sub_id);
                self.node.with(|core| core.unsubscribe(sub_id));
                true
            }
            Some(None) => true,
            None => false,
        }
    }

    /// Removes all subscriptions in this multiplexed set matching `key`. Returns how many were removed.
    pub fn unsubscribe_key(&self, key: &StreamKey) -> usize {
        let (count, sub_ids): (usize, Vec<u64>) = {
            let mut state = self.state.lock();
            #[expect(
                clippy::disallowed_methods,
                reason = "sorted immediately below so unsubscribe order is deterministic"
            )]
            let mut handle_ids: Vec<u64> =
                state.subs.iter().filter(|(_, e)| e.key == *key).map(|(&id, _)| id).collect();
            handle_ids.sort_unstable();
            let mut sub_ids = Vec::with_capacity(handle_ids.len());
            if !handle_ids.is_empty() {
                self.signals.unsub_gen.fetch_add(1, std::sync::atomic::Ordering::Release);
            }
            for &hid in &handle_ids {
                if let Some(entry) = state.subs.remove(&hid) {
                    if entry.follow.as_ref().is_some_and(|f| f.retry.is_some()) {
                        state.pending_retries = state.pending_retries.saturating_sub(1);
                    }
                    if let Some(sid) = entry.sub_id {
                        state.sub_to_handle.remove(&sid);
                        sub_ids.push(sid);
                    }
                }
            }
            sub_ids.sort_unstable();
            (handle_ids.len(), sub_ids)
        };
        if !sub_ids.is_empty() {
            {
                let mut locals = self.node.locals.lock();
                for &sid in &sub_ids {
                    locals.remove(&sid);
                }
            }
            self.node.with(|core| {
                for &sid in &sub_ids {
                    core.unsubscribe(sid);
                }
            });
        }
        count
    }

    /// Current queued bytes, records, and events for subscription `id`, if owned by this set.
    pub fn usage(&self, id: u64) -> Option<QueueUsage> {
        let sub_id = self.state.lock().subs.get(&id)?.sub_id;
        match sub_id {
            Some(sid) => self.node.core.lock().subscription_usage(sid),
            None => Some(QueueUsage::default()),
        }
    }

    pub fn len(&self) -> usize {
        self.state.lock().subs.len()
    }

    pub fn is_empty(&self) -> bool {
        self.state.lock().subs.is_empty()
    }

    /// Returns `true` if the paired [`StreamMux`] has been dropped.
    pub fn is_closed(&self) -> bool {
        self.state.lock().closed
    }
}

impl std::fmt::Debug for MuxHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = self.state.lock();
        f.debug_struct("MuxHandle")
            .field("subscriptions", &state.subs.len())
            .field("pending_retries", &state.pending_retries)
            .field("closed", &state.closed)
            .finish()
    }
}

type TrackedMembers = Arc<Mutex<BTreeMap<Arc<str>, (StreamKey, u64)>>>;

/// Guard returned by [`MuxHandle::follow_members`]. Dropping it stops watching cluster membership
/// and unsubscribes all member streams it installed.
pub struct MemberFollowGuard {
    handle: MuxHandle,
    tracked: TrackedMembers,
    task: Option<JoinHandle<()>>,
}

impl std::fmt::Debug for MemberFollowGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemberFollowGuard")
            .field("tracked_members", &self.tracked.lock().len())
            .field("active", &self.task.is_some())
            .finish()
    }
}

impl MemberFollowGuard {
    /// Returns the number of currently tracked member streams.
    pub fn tracked_len(&self) -> usize {
        self.tracked.lock().len()
    }

    /// Stops watching membership and unsubscribes all member streams added by this guard.
    pub fn stop(mut self) {
        self.cleanup();
    }

    fn cleanup(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
        }
        let entries: Vec<(StreamKey, u64)> = std::mem::take(&mut *self.tracked.lock()).into_values().collect();
        for (_, id) in entries {
            self.handle.unsubscribe(id);
        }
    }
}

impl Drop for MemberFollowGuard {
    fn drop(&mut self) {
        self.cleanup();
    }
}

/// Multiplexed stream of `(StreamKey, StreamEvent)` across a dynamic set of subscriptions,
/// sharing one waker and draining ready keys in fair round-robin order.
const MUX_REFILL_BATCH: usize = 32;

pub struct StreamMux {
    node: Arc<Handle>,
    state: Arc<Mutex<MuxState>>,
    signals: Arc<MuxSignals>,
    retry_sleep: Option<(Instant, Pin<Box<tokio::time::Sleep>>)>,
    /// Private round-robin refill buffer amortizing `core.lock()` and `state.lock()` across bursts.
    local_buf: VecDeque<(u64, StreamKey, StreamEvent)>,
    scratch_picked: Vec<(u64, u64, StreamKey)>,
    scratch_polled: Vec<(Option<StreamEvent>, bool, bool)>,
    seen_unsub_gen: u64,
}

impl StreamMux {
    /// Returns the next `(StreamKey, StreamEvent)` from any ready subscription in the set.
    pub async fn next(&mut self) -> Option<(StreamKey, StreamEvent)> {
        std::future::poll_fn(|cx| Pin::new(&mut *self).poll_next(cx)).await
    }

    /// Returns the next [`MuxEvent`] (including [`MuxEvent::MemberLeft`] for member-followed streams).
    pub async fn next_event(&mut self) -> Option<MuxEvent> {
        std::future::poll_fn(|cx| self.poll_next_event(cx)).await
    }

    /// Converts this mux into a [`MuxEvents`] stream yielding [`MuxEvent`] for `cx.attach`.
    pub fn into_events(self) -> MuxEvents {
        MuxEvents(self)
    }

    fn drive_due_retries(&mut self, due_retries: Vec<(u64, StreamKey, SubscribeOptions, FollowPolicy, u32)>) {
        for (hid, key, opts, policy, failures) in due_retries {
            match self.node.with(|core| core.subscribe(&key, opts)) {
                Ok(new_sub_id) => {
                    self.node.locals.lock().insert(new_sub_id, LocalTarget::Mux(self.state.clone()));
                    let mut state = self.state.lock();
                    let MuxState { subs, sub_to_handle, ready, pending_retries, .. } = &mut *state;
                    if let Some(entry) = subs.get_mut(&hid) {
                        entry.sub_id = Some(new_sub_id);
                        if let Some(f) = entry.follow.as_mut()
                            && f.retry.take().is_some()
                        {
                            *pending_retries = pending_retries.saturating_sub(1);
                        }
                        sub_to_handle.insert(new_sub_id, hid);
                        if !entry.in_ready {
                            entry.in_ready = true;
                            ready.push_back(hid);
                        }
                    } else {
                        drop(state);
                        self.node.locals.lock().remove(&new_sub_id);
                        self.node.with(|core| core.unsubscribe(new_sub_id));
                    }
                }
                Err(err) if is_transient_subscribe_error(&err) => {
                    let next_failures = failures.saturating_add(1);
                    let delay = retry_delay(&policy, &err, next_failures);
                    let next_at = Instant::now() + delay;
                    let mut state = self.state.lock();
                    let MuxState { subs, pending_retries, .. } = &mut *state;
                    if let Some(entry) = subs.get_mut(&hid)
                        && let Some(f) = entry.follow.as_mut()
                    {
                        if f.retry.is_none() {
                            *pending_retries += 1;
                        }
                        f.retry = Some((opts.start, next_failures, next_at));
                    }
                }
                Err(_) => {
                    let mut state = self.state.lock();
                    if let Some(entry) = state.subs.remove(&hid)
                        && entry.follow.as_ref().is_some_and(|f| f.retry.is_some())
                    {
                        state.pending_retries = state.pending_retries.saturating_sub(1);
                    }
                }
            }
        }
    }

    fn poll_next_event(&mut self, cx: &mut Context<'_>) -> Poll<Option<MuxEvent>> {
        enum NextStep {
            Control(MuxEvent),
            Retries(Vec<(u64, StreamKey, SubscribeOptions, FollowPolicy, u32)>),
            Refill,
            Pending(Option<Instant>),
        }
        struct ResubscribeWork {
            hid: u64,
            sub_id: u64,
            key: StreamKey,
            open: bool,
            start: StartPosition,
            options: SubscribeOptions,
            policy: FollowPolicy,
            emit: Option<StreamEvent>,
            fallback_event: Option<StreamEvent>,
        }
        loop {
            // 0. Lock-free fast path: serve from private batch buffer when no control event or unsubscribe occurred.
            if !self.local_buf.is_empty() {
                let ctrl = self.signals.control_events.load(std::sync::atomic::Ordering::Acquire);
                let cur_gen = self.signals.unsub_gen.load(std::sync::atomic::Ordering::Acquire);
                if ctrl == 0 && cur_gen == self.seen_unsub_gen {
                    if let Some((_, key, event)) = self.local_buf.pop_front() {
                        return Poll::Ready(Some(MuxEvent::Stream(key, event)));
                    }
                } else {
                    let mut state = self.state.lock();
                    if let Some(ev) = state.events.pop_front() {
                        self.signals.control_events.store(state.events.len(), std::sync::atomic::Ordering::Release);
                        return Poll::Ready(Some(ev));
                    }
                    self.signals.control_events.store(0, std::sync::atomic::Ordering::Release);
                    let fresh_gen = self.signals.unsub_gen.load(std::sync::atomic::Ordering::Acquire);
                    if fresh_gen != self.seen_unsub_gen {
                        self.seen_unsub_gen = fresh_gen;
                        self.local_buf.retain(|(hid, _, _)| state.subs.contains_key(hid));
                    }
                    drop(state);
                    if let Some((_, key, event)) = self.local_buf.pop_front() {
                        return Poll::Ready(Some(MuxEvent::Stream(key, event)));
                    }
                }
            }
            // 1. Under a single lock: drain control events, check retries ONLY when pending_retries > 0,
            // or pop up to MUX_REFILL_BATCH ready subscriptions in fair round-robin order.
            self.scratch_picked.clear();
            let step = {
                let mut state = self.state.lock();
                self.seen_unsub_gen = self.signals.unsub_gen.load(std::sync::atomic::Ordering::Acquire);
                if let Some(ev) = state.events.pop_front() {
                    self.signals.control_events.store(state.events.len(), std::sync::atomic::Ordering::Release);
                    NextStep::Control(ev)
                } else {
                    let mut due_retries = None;
                    if state.pending_retries > 0 {
                        let now = Instant::now();
                        #[expect(clippy::disallowed_methods, reason = "sorted by handle id immediately below")]
                        let mut due: Vec<_> = state
                            .subs
                            .iter()
                            .filter_map(|(&hid, entry)| {
                                let follow = entry.follow.as_ref()?;
                                let (start, failures, at) = follow.retry?;
                                (at <= now).then(|| {
                                    (
                                        hid,
                                        entry.key.clone(),
                                        SubscribeOptions { start, ..follow.options },
                                        follow.policy.clone(),
                                        failures,
                                    )
                                })
                            })
                            .collect();
                        if !due.is_empty() {
                            due.sort_by_key(|(hid, _, _, _, _)| *hid);
                            due_retries = Some(due);
                        }
                    }
                    if let Some(due) = due_retries {
                        NextStep::Retries(due)
                    } else {
                        while self.scratch_picked.len() < MUX_REFILL_BATCH {
                            let Some(hid) = state.ready.pop_front() else { break };
                            if let Some(entry) = state.subs.get_mut(&hid) {
                                entry.in_ready = false;
                                if let Some(sub_id) = entry.sub_id {
                                    self.scratch_picked.push((hid, sub_id, entry.key.clone()));
                                }
                            }
                        }
                        if !self.scratch_picked.is_empty() {
                            NextStep::Refill
                        } else {
                            if !state.waker.as_ref().is_some_and(|w| w.will_wake(cx.waker())) {
                                state.waker = Some(cx.waker().clone());
                            }
                            let next_retry = if state.pending_retries > 0 {
                                #[expect(
                                    clippy::disallowed_methods,
                                    reason = "min() is commutative and order-independent"
                                )]
                                state
                                    .subs
                                    .values()
                                    .filter_map(|e| e.follow.as_ref().and_then(|f| f.retry).map(|(_, _, at)| at))
                                    .min()
                            } else {
                                None
                            };
                            NextStep::Pending(next_retry)
                        }
                    }
                }
            };
            match step {
                NextStep::Control(ev) => return Poll::Ready(Some(ev)),
                NextStep::Retries(due) => {
                    self.drive_due_retries(due);
                    continue;
                }
                NextStep::Pending(next_retry) => {
                    if let Some(when) = next_retry {
                        let sleep = match &mut self.retry_sleep {
                            Some((at, s)) => {
                                if *at != when {
                                    *at = when;
                                    s.as_mut().reset(when);
                                }
                                s
                            }
                            None => &mut self.retry_sleep.insert((when, Box::pin(tokio::time::sleep_until(when)))).1,
                        };
                        if sleep.as_mut().poll(cx).is_ready() {
                            continue;
                        }
                    } else {
                        self.retry_sleep = None;
                    }
                    return Poll::Pending;
                }
                NextStep::Refill => {}
            }
            // 2. Poll all picked subscriptions under ONE `core.lock()`.
            self.scratch_polled.clear();
            let picked = &self.scratch_picked;
            let polled = &mut self.scratch_polled;
            let mut closed_subs = Vec::new();
            self.node.with(|core| {
                for &(_, sub_id, _) in picked {
                    let res = core.poll_mux(sub_id);
                    if !res.2 {
                        closed_subs.push(sub_id);
                    }
                    polled.push(res);
                }
            });
            if !closed_subs.is_empty() {
                let mut locals = self.node.locals.lock();
                for sid in closed_subs {
                    locals.remove(&sid);
                }
            }
            // 3. Apply cursor updates, re-queue `has_more`, and collect events under ONE `state.lock()`.
            let mut resubs: Vec<ResubscribeWork> = Vec::new();
            {
                let mut state = self.state.lock();
                self.seen_unsub_gen = self.signals.unsub_gen.load(std::sync::atomic::Ordering::Acquire);
                let MuxState { subs, sub_to_handle, ready, pending_retries, .. } = &mut *state;
                for ((hid, sub_id, key), (event, has_more, open)) in
                    self.scratch_picked.drain(..).zip(self.scratch_polled.drain(..))
                {
                    let Some(entry) = subs.get_mut(&hid) else {
                        continue;
                    };
                    if entry.sub_id != Some(sub_id) {
                        continue;
                    }
                    let mut resub = None;
                    if let Some(follow) = entry.follow.as_mut() {
                        if let Some(ev) = &event {
                            match ev {
                                StreamEvent::Ready { start: Some(c) } => follow.cursor = Some(*c),
                                StreamEvent::Batch(b) | StreamEvent::Replacement { batch: b } => {
                                    follow.cursor = Some(b.cursor());
                                }
                                StreamEvent::Snapshot(s) => follow.cursor = Some(s.through()),
                                _ => {}
                            }
                        }
                        match &event {
                            Some(StreamEvent::End(reason))
                                if matches!(reason, EndReason::StreamClosed | EndReason::UpstreamLost)
                                    && matches!(
                                        follow.policy.mode,
                                        FollowMode::FollowGeneration | FollowMode::FollowForever { .. }
                                    ) =>
                            {
                                let start =
                                    follow.cursor.map(StartPosition::FollowAfter).unwrap_or(follow.options.start);
                                let emit = follow
                                    .policy
                                    .report_interruptions
                                    .then_some(StreamEvent::UpstreamInterrupted(*reason));
                                let (options, policy) = (follow.options, follow.policy.clone());
                                entry.sub_id = None;
                                sub_to_handle.remove(&sub_id);
                                resub = Some(ResubscribeWork {
                                    hid,
                                    sub_id,
                                    key: key.clone(),
                                    open,
                                    start,
                                    options,
                                    policy,
                                    emit,
                                    fallback_event: event.clone(),
                                });
                            }
                            Some(StreamEvent::ResetRequired(reason))
                                if matches!(follow.policy.mode, FollowMode::FollowForever { .. }) =>
                            {
                                follow.cursor = None;
                                let start = follow.policy.next_start_for_reset(*reason);
                                let (options, policy) = (follow.options, follow.policy.clone());
                                entry.sub_id = None;
                                sub_to_handle.remove(&sub_id);
                                resub = Some(ResubscribeWork {
                                    hid,
                                    sub_id,
                                    key: key.clone(),
                                    open,
                                    start,
                                    options,
                                    policy,
                                    emit: Some(StreamEvent::ResetRequired(*reason)),
                                    fallback_event: event.clone(),
                                });
                            }
                            _ => {}
                        }
                    }
                    if let Some(work) = resub {
                        resubs.push(work);
                    } else {
                        if !open {
                            sub_to_handle.remove(&sub_id);
                            if let Some(removed) = subs.remove(&hid)
                                && removed.follow.as_ref().is_some_and(|f| f.retry.is_some())
                            {
                                *pending_retries = pending_retries.saturating_sub(1);
                            }
                        } else if has_more && !entry.in_ready {
                            entry.in_ready = true;
                            ready.push_back(hid);
                        }
                        if let Some(ev) = event {
                            self.local_buf.push_back((hid, key, ev));
                        }
                    }
                }
            }
            for work in resubs {
                if work.open {
                    self.node.locals.lock().remove(&work.sub_id);
                    self.node.with(|core| core.unsubscribe(work.sub_id));
                }
                let opts = SubscribeOptions { start: work.start, ..work.options };
                match self.node.with(|core| core.subscribe(&work.key, opts)) {
                    Ok(new_sub_id) => {
                        self.node.locals.lock().insert(new_sub_id, LocalTarget::Mux(self.state.clone()));
                        let mut state = self.state.lock();
                        let MuxState { subs, sub_to_handle, ready, pending_retries, .. } = &mut *state;
                        if let Some(entry) = subs.get_mut(&work.hid) {
                            entry.sub_id = Some(new_sub_id);
                            if let Some(f) = entry.follow.as_mut()
                                && f.retry.take().is_some()
                            {
                                *pending_retries = pending_retries.saturating_sub(1);
                            }
                            sub_to_handle.insert(new_sub_id, work.hid);
                            if !entry.in_ready {
                                entry.in_ready = true;
                                ready.push_back(work.hid);
                            }
                        } else {
                            drop(state);
                            self.node.locals.lock().remove(&new_sub_id);
                            self.node.with(|core| core.unsubscribe(new_sub_id));
                        }
                    }
                    Err(err) if is_transient_subscribe_error(&err) => {
                        let delay = retry_delay(&work.policy, &err, 1);
                        let retry_at = Instant::now() + delay;
                        let mut state = self.state.lock();
                        let MuxState { subs, pending_retries, .. } = &mut *state;
                        if let Some(entry) = subs.get_mut(&work.hid)
                            && let Some(f) = entry.follow.as_mut()
                        {
                            if f.retry.is_none() {
                                *pending_retries += 1;
                            }
                            f.retry = Some((work.start, 1, retry_at));
                        }
                    }
                    Err(_) => {
                        let mut state = self.state.lock();
                        if let Some(removed) = state.subs.remove(&work.hid)
                            && removed.follow.as_ref().is_some_and(|f| f.retry.is_some())
                        {
                            state.pending_retries = state.pending_retries.saturating_sub(1);
                        }
                        if let Some(ev) = work.fallback_event {
                            self.local_buf.push_back((work.hid, work.key, ev));
                        }
                        continue;
                    }
                }
                if let Some(ev) = work.emit {
                    self.local_buf.push_back((work.hid, work.key, ev));
                }
            }
            // Loop back to step 0 so any concurrent `unsubscribe()` or control event during
            // refill/resubscribe is applied before delivering buffered items.
            if !self.local_buf.is_empty() {
                continue;
            }
        }
    }
}
impl Stream for StreamMux {
    type Item = (StreamKey, StreamEvent);

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        loop {
            match this.poll_next_event(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(None) => return Poll::Ready(None),
                Poll::Ready(Some(MuxEvent::Stream(key, ev))) => return Poll::Ready(Some((key, ev))),
                Poll::Ready(Some(MuxEvent::MemberLeft(_))) => continue,
            }
        }
    }
}

impl std::fmt::Debug for StreamMux {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = self.state.lock();
        f.debug_struct("StreamMux")
            .field("subscriptions", &state.subs.len())
            .field("ready", &state.ready.len())
            .field("pending_retries", &state.pending_retries)
            .field("closed", &state.closed)
            .finish()
    }
}

/// [`StreamMux`] adapter implementing `axon::Stream<Item = MuxEvent>`.
pub struct MuxEvents(StreamMux);

impl std::fmt::Debug for MuxEvents {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("MuxEvents").field(&self.0).finish()
    }
}

impl MuxEvents {
    pub async fn next(&mut self) -> Option<MuxEvent> {
        self.0.next_event().await
    }
}

impl Stream for MuxEvents {
    type Item = MuxEvent;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.get_mut().0.poll_next_event(cx)
    }
}

impl Drop for StreamMux {
    fn drop(&mut self) {
        let sub_ids: Vec<u64> = {
            let mut state = self.state.lock();
            state.closed = true;
            state.ready.clear();
            state.events.clear();
            state.pending_retries = 0;
            state.waker = None;
            state.sub_to_handle.clear();
            #[expect(
                clippy::disallowed_methods,
                reason = "sorted immediately below so unsubscribe order is deterministic"
            )]
            let mut sub_ids: Vec<u64> =
                std::mem::take(&mut state.subs).into_values().filter_map(|e| e.sub_id).collect();
            sub_ids.sort_unstable();
            sub_ids
        };
        if !sub_ids.is_empty() {
            {
                let mut locals = self.node.locals.lock();
                for &id in &sub_ids {
                    locals.remove(&id);
                }
            }
            self.node.with(|core| {
                for &id in &sub_ids {
                    core.unsubscribe(id);
                }
            });
        }
    }
}

#[cfg(test)]
mod tests;
