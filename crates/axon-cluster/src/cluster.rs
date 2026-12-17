use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::time::Duration;

use axon::files::Files;
use axon::{
    ActorHandle, ActorSystem, ExtensionFuture, LeaveReason, LifecycleHandle, Reject, RejectReason, SupervisedHandle,
    SystemExtension, WeakActorSystem,
};
use axon_net::{AcceptLimits, Backoff, Identity, Lane, LinkTimings, Peer, PeerPrincipal};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use parking_lot::{Mutex, RwLock};
use tokio::sync::{Notify, Semaphore, watch};
use tokio::time::{Instant, timeout, timeout_at};

use crate::discovery::{
    BoxFuture, Caught, DRAINING, Discovery, KINDS, LEAVE_REASON, LIFECYCLE, NodeRecord, ProviderInfo, Snapshot,
    check_nodes,
};
use crate::engine::{Admit, Authorizer, Engine, EngineConfig, EngineStats, Entry, Target, Tls, Waiting};
use crate::membership::{MemberChange, Membership, MembershipEvent, MembershipSubscription, View};
use crate::ownership::{LeaseCasOutcome, LeaseSnapshot, OwnershipAuthority};
use crate::spawn::{ExitJob, Kind, LeaseShards, SlotKey};

pub(crate) type TakingMap = HashMap<SlotKey, usize>;
pub(crate) type WatchMap = BTreeMap<Arc<str>, BTreeMap<Arc<str>, Arc<Notify>>>;
use crate::wire::*;
use crate::{ClusterError, DiscoveryError, FallbackRef, NamedRef, Nodes, Placement, Rejection, RemoteRef, ServiceRef};

const MAX_CONTROL_REQUEST: usize = 64 << 10;
const CONTROL_TIMEOUT: Duration = Duration::from_secs(4);

pub struct ClusterConfig {
    pub bind: SocketAddr,
    /// The address peers dial. Defaults to the bound address; a port of 0 takes the bound port.
    pub advertise: Option<SocketAddr>,
    pub transport: axon_net::Config,
    /// Timings for the links to peers that share this node's value of a label, apart from the transport's, which the
    /// rest keep.
    pub near: Option<Near>,
    pub tls: Option<Tls>,
    pub discovery: Arc<dyn Discovery>,
    /// Where the node keeps its last live view, as the file `view`, written at most once per `poll_interval`. A node
    /// that restarts while discovery cannot list it, as when its region is cut from most seeds, starts from that view,
    /// stale, rather than with none; peers whose views are stale too take its new boot from their handshakes with it.
    /// A file that is missing or does not read starts the node with an empty view.
    pub view_store: Option<Arc<dyn Files>>,
    /// Maximum age of a cached view loaded from [`view_store`](Self::view_store) on startup. When set, cached views
    /// older than this duration (or without a timestamp) are ignored. `None` imposes no age limit.
    pub view_max_age: Option<Duration>,
    /// Advertised in discovery metadata and matched by `Placement`. Bounded so that every provider, Consul included,
    /// takes them: at most 60 entries, the cluster's own `axon.*` ones included, keys of 1 to 60 bytes with no control
    /// character, and values of at most 512 bytes.
    pub labels: BTreeMap<String, String>,
    pub authorizer: Option<Arc<dyn Authorizer>>,
    /// Makes keyed actors strictly owned: a lease is taken before each one starts, for every kind not registered
    /// [`unleased`](crate::KindBuilder::unleased).
    pub ownership: Option<Arc<dyn OwnershipAuthority>>,
    pub accept: AcceptLimits,
    /// Redials of a peer. Its `max` (2 s) bounds how long calls wait once a cut to a listed peer heals.
    pub backoff: Backoff,
    pub request_timeout: Duration,
    pub operation_timeout: Duration,
    pub poll_interval: Duration,
    /// Takes the place of `poll_interval` when the discovery provider reports changes by itself.
    pub resync_interval: Duration,
    pub heartbeat_interval: Duration,
    /// How often the leases are renewed. Defaults to 2/5 of the grace.
    pub lease_renew_interval: Option<Duration>,
    /// A strictly-owned actor stops this long after the last renew that extended its lease was sent, answered or not.
    /// Defaults to 7/8 of the authority's [`hold`](OwnershipAuthority::hold), or 5 s when it has none. Keep it well
    /// inside the lease TTL.
    pub lease_grace: Option<Duration>,
    /// How long discovery may fail to hear this node, or to answer it, before the node asks its peers
    /// whether they still list it, and stops its keyed actors if none does. Keep it well inside the
    /// discovery provider's TTL.
    pub heartbeat_grace: Duration,
    pub route_ttl: Duration,
    /// An outbound link that has carried no call for this long is closed; the next call dials again.
    pub idle_link_timeout: Duration,
    /// How long after a membership change keyed actors are moved to their new owners. Changes within it move keys
    /// together.
    pub rebalance_settle: Duration,
    pub max_nodes: usize,
    pub max_peers: usize,
    pub max_pending: usize,
    pub max_inbound_replies: usize,
    pub max_endpoints: usize,
    /// Most actors other nodes may have this one run, as counted by `ClusterStats::spawned`; past it a start is refused
    /// `SpawnRefusal::Capacity`. `RuntimeConfig::max_actors` and `PaxosConfig::max_leases` bound keyed actors too.
    pub max_spawned: usize,
    /// Control requests served at once; the rest wait up to `control_queue_wait`.
    pub max_control_handlers: usize,
    pub control_queue_wait: Duration,
    /// A control reply is one frame, so it is also bounded by the session's `max_frame`.
    pub max_control_response: usize,
    /// Compress control requests and replies even when the transport codec is none.
    pub compress_control: bool,
    /// Optional custom load metric reported by `axon.load` for [`Strategy::LeastLoaded`](crate::Strategy::LeastLoaded)
    /// placement. Lower values indicate less load. When `None`, reports the local actor count.
    pub load_reporter: Option<Arc<dyn Fn() -> u64 + Send + Sync>>,
    pub lookup_parallelism: usize,
    pub event_capacity: usize,
}

/// A peer whose record has this node's value of `label` (for example `region`) is near: each of its lanes runs these
/// timings in place of the transport's. Every other peer, and every peer of a node without the label, runs the
/// transport's. A dial knows the peer from its record; an accepted session from the view, once the handshake named
/// the peer, and a peer not listed yet runs the transport's until its next session.
#[derive(Clone, Debug)]
pub struct Near {
    pub label: String,
    pub timings: LinkTimings,
}

impl ClusterConfig {
    /// Tightens the transport keepalive to 1 s / 4 s idle: it is the cluster's failure detector. A dial's connect gets
    /// 1.5 s, or the handshake timeout where that is shorter, so a SYN lost once, which the kernel sends again at 1 s,
    /// still connects. `Cluster::start` tightens the idle timeout further to the ownership authority's
    /// [`hold`](OwnershipAuthority::hold) when that is shorter, and the keepalive and the connect to a quarter of it:
    /// on every link. With [`near`](Self::near) set it does so on the near links only, refusing a near idle above the
    /// hold rather than lowering it, and leaves the other links on the transport's.
    pub fn new(bind: SocketAddr, mut transport: axon_net::Config, discovery: impl Discovery) -> Self {
        transport.keepalive_interval = Duration::from_secs(1);
        transport.idle_timeout = Duration::from_secs(4);
        // `validate` refuses a connect longer than the handshake it is part of.
        transport.connect_timeout = Duration::from_millis(1500).min(transport.handshake_timeout);
        Self {
            bind,
            advertise: None,
            transport,
            near: None,
            tls: None,
            discovery: Arc::new(discovery),
            view_store: None,
            view_max_age: None,
            labels: BTreeMap::new(),
            authorizer: None,
            ownership: None,
            accept: AcceptLimits::default(),
            backoff: Backoff { max: Duration::from_secs(2), ..Backoff::default() },
            request_timeout: Duration::from_secs(5),
            operation_timeout: Duration::from_secs(5),
            poll_interval: Duration::from_secs(1),
            resync_interval: Duration::from_secs(30),
            heartbeat_interval: Duration::from_secs(1),
            lease_renew_interval: None,
            lease_grace: None,
            heartbeat_grace: Duration::from_secs(5),
            route_ttl: Duration::from_secs(5),
            idle_link_timeout: Duration::from_secs(300),
            rebalance_settle: Duration::from_millis(500),
            max_nodes: 4096,
            max_peers: 4096,
            max_pending: 4096,
            max_inbound_replies: 4096,
            max_endpoints: 1 << 20,
            max_spawned: 1 << 16,
            max_control_handlers: 8,
            control_queue_wait: Duration::from_secs(1),
            max_control_response: 16 << 20,
            compress_control: true,
            load_reporter: None,
            lookup_parallelism: 8,
            event_capacity: 256,
        }
    }
}

/// Options controlling cooperative node drain via [`Cluster::begin_drain_with`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DrainOptions {
    /// Cooperatively drain and hand off locally hosted keyed actors to their new owners. Default: `true`.
    pub handoff_keyed: bool,
    /// Automatically close fences and release standalone leases acquired via [`Cluster::leases`]. Default: `true`.
    pub release_leases: bool,
    /// Maximum time each keyed actor is given to drain before stopping during handoff.
    /// Defaults to [`ClusterConfig::operation_timeout`].
    pub handoff_timeout: Option<Duration>,
}

impl Default for DrainOptions {
    fn default() -> Self {
        Self { handoff_keyed: true, release_leases: true, handoff_timeout: None }
    }
}

impl DrainOptions {
    pub fn handoff_keyed(mut self, enabled: bool) -> Self {
        self.handoff_keyed = enabled;
        self
    }

    pub fn release_leases(mut self, enabled: bool) -> Self {
        self.release_leases = enabled;
        self
    }

    pub fn handoff_timeout(mut self, timeout: Duration) -> Self {
        self.handoff_timeout = Some(timeout);
        self
    }
}

/// Point-in-time progress of a cooperative node drain, from [`Cluster::drain_status`] and [`Cluster::wait_drained`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub struct DrainStatus {
    pub draining: bool,
    pub hosted_keys: usize,
    pub handoffs_in_flight: usize,
    pub standalone_leases: usize,
    pub inbound_replies_in_flight: usize,
}

impl DrainStatus {
    /// True once the node is draining and no hosted keys, handoffs, standalone leases, or
    /// in-flight inbound remote replies remain.
    pub fn is_drained(&self) -> bool {
        self.draining
            && self.hosted_keys == 0
            && self.handoffs_in_flight == 0
            && self.standalone_leases == 0
            && self.inbound_replies_in_flight == 0
    }
}

/// Who may call a control service. Judged on the authenticated session identity, never on
/// anything in the request.
#[derive(Clone, Debug, Default)]
pub enum AccessPolicy {
    #[default]
    Deny,
    Nodes(BTreeSet<String>),
    /// Peers whose verified TLS principal matches at least one pattern (`axon_net::PeerPrincipal::matches`).
    Principals(BTreeSet<String>),
    Cluster,
}

/// A raw endpoint before it is served: [`Cluster::endpoint`].
pub struct EndpointBuilder<'a> {
    cluster: &'a Cluster,
    name: &'a str,
    protocol: u64,
    protocol_name: Option<&'a str>,
    schema: u16,
    lane: Lane,
}

impl<'a> EndpointBuilder<'a> {
    /// The lane its calls take. `Control` is axon's own: only a name under `axon.` takes it.
    pub fn lane(mut self, lane: Lane) -> Self {
        self.lane = lane;
        self
    }

    /// Human-readable label for `protocol` in [`LinkMeter::protocol`](crate::LinkMeter::protocol).
    pub fn protocol_name(mut self, name: &'a str) -> Self {
        self.protocol_name = Some(name);
        self
    }

    /// As [`Cluster::serve`].
    pub fn serve<F>(self, handler: F) -> Result<u64, ClusterError>
    where
        F: Fn(&Identity, Bytes, Option<crate::Reply>) -> Result<(), Rejection> + Send + Sync + 'static,
    {
        let Self { cluster, name, protocol, protocol_name, schema, lane } = self;
        if lane == Lane::Control && !name.starts_with("axon.") {
            return Err(ClusterError::Config("Lane::Control takes only endpoints named axon.*"));
        }
        if let Some(label) = protocol_name {
            cluster.register_protocol_name(protocol, label);
        }
        let admit: Admit = Arc::new(move |peer, body, reply| handler(&peer.identity, body, reply).map(|()| None));
        cluster.0.engine.register(None, true, Entry { name: name.into(), protocol, schema, lane, epoch: 0, admit })
    }

    /// Like [`serve`](Self::serve), exposing the authenticated session's [`Peer`] metadata
    /// (including verified [`Peer::principal`](axon_net::Peer::principal)) to the handler.
    pub fn serve_with_peer<F>(self, handler: F) -> Result<u64, ClusterError>
    where
        F: Fn(&Peer, Bytes, Option<crate::Reply>) -> Result<(), Rejection> + Send + Sync + 'static,
    {
        let Self { cluster, name, protocol, protocol_name, schema, lane } = self;
        if lane == Lane::Control && !name.starts_with("axon.") {
            return Err(ClusterError::Config("Lane::Control takes only endpoints named axon.*"));
        }
        if let Some(label) = protocol_name {
            cluster.register_protocol_name(protocol, label);
        }
        let admit: Admit = Arc::new(move |peer, body, reply| handler(peer, body, reply).map(|()| None));
        cluster.0.engine.register(None, true, Entry { name: name.into(), protocol, schema, lane, epoch: 0, admit })
    }
}

pub struct ControlRequest {
    pub peer: Identity,
    /// Verified TLS peer principal of the calling session, if authenticated via TLS certificate.
    pub principal: Option<PeerPrincipal>,
    pub body: Bytes,
    pub max_response: usize,
}

pub(crate) struct Route {
    pub incarnation: u128,
    pub epoch: u64,
    pub protocol: u64,
    /// Each schema the name is served at, the endpoint that takes it and the lane it is served on.
    pub endpoints: Arc<[Endpoint]>,
}

/// An endpoint id, its schema and its lane: one entry of a route.
pub(crate) type Endpoint = (u64, u16, Lane);

impl Route {
    /// The endpoint that takes `schema` of `protocol`, or any for the reserved protocol 0, `Unaddressed`. A call
    /// carries its target's protocol, and no endpoint takes 0: one made with it is refused `ProtocolMismatch`.
    pub fn target(&self, node: Arc<str>, protocol: u64, schema: u16) -> Result<Target, ClusterError> {
        if protocol != 0 && protocol != self.protocol {
            return Err(ClusterError::ProtocolMismatch);
        }
        let Some(&(endpoint, schema, lane)) = self.endpoints.iter().find(|(_, s, _)| protocol == 0 || *s == schema)
        else {
            let mut served: Vec<u16> = self.endpoints.iter().map(|(_, s, _)| *s).collect();
            served.sort_unstable();
            return Err(ClusterError::SchemaMismatch { wanted: schema, served });
        };
        Ok(Target { node, incarnation: self.incarnation, endpoint, protocol, schema, lane })
    }

    /// `protocol u64 | (endpoint u64 | schema u16 | lane u8)+`
    pub fn put(out: &mut BytesMut, protocol: u64, endpoints: impl IntoIterator<Item = Endpoint>) {
        out.put_u64(protocol);
        for (endpoint, schema, lane) in endpoints {
            out.put_u64(endpoint);
            out.put_u16(schema);
            out.put_u8(lane.byte());
        }
    }

    /// `None` for a malformed route, one with a lane this build does not know among them.
    pub fn decode(incarnation: u128, body: Bytes) -> Option<Self> {
        Self::decode_with_epoch(incarnation, 0, body)
    }

    fn decode_with_epoch(incarnation: u128, epoch: u64, mut body: Bytes) -> Option<Self> {
        if body.len() < 19 || body.len() % 11 != 8 {
            return None;
        }
        let protocol = body.get_u64();
        let endpoints = std::iter::from_fn(|| {
            body.has_remaining().then(|| Some((body.get_u64(), body.get_u16(), Lane::from_byte(body.get_u8())?)))
        });
        Some(Self { incarnation, epoch, protocol, endpoints: endpoints.collect::<Option<_>>()? })
    }

    /// Decodes a `DIRECTORY` reply: `1 | route` (epoch 0) or `2 | epoch u64 | route`.
    pub fn decode_answer(incarnation: u128, answer: Bytes) -> Option<Self> {
        match answer.first() {
            Some(&1) => Self::decode_with_epoch(incarnation, 0, answer.slice(1..)),
            Some(&2) if answer.len() >= 9 => {
                let mut rest = answer.slice(1..);
                let epoch = rest.get_u64();
                Self::decode_with_epoch(incarnation, epoch, rest)
            }
            _ => None,
        }
    }
}

/// One `SCHEMA` of a protocol, decoded straight into an actor's mailbox.
pub(crate) struct Schema<M> {
    pub protocol: u64,
    pub protocol_name: &'static str,
    pub schema: u16,
    pub lane: Lane,
    pub decode: fn(Bytes, Option<crate::Reply>) -> Result<M, Rejection>,
}

/// A protocol takes `Live` or `Bulk`: `publish` and `kind` refuse `Control`, axon's own.
pub(crate) fn refuse_control(lane: Lane) -> Result<(), ClusterError> {
    match lane {
        Lane::Control => Err(ClusterError::Config("Lane::Control is axon's own: a protocol takes Live or Bulk")),
        Lane::Live | Lane::Bulk => Ok(()),
    }
}

impl<M> Clone for Schema<M> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<M> Copy for Schema<M> {}

impl<M> Schema<M> {
    pub fn of<P: ActorProtocol<Mailbox = M>>() -> Self {
        let decode = |body, reply: Option<crate::Reply>| P::decode(body, reply.map(|r| r.typed(P::encode_reply)));
        Self { protocol: P::ID, protocol_name: P::NAME, schema: P::SCHEMA, lane: P::LANE, decode }
    }
}

#[derive(Default)]
struct Routes {
    stale_mark: u64,
    total: usize,
    by_node: HashMap<Arc<str>, HashMap<String, (Instant, Route)>>,
}

#[derive(Default)]
pub(crate) struct Counters {
    pub route_hits: AtomicU64,
    pub route_misses: AtomicU64,
    pub spawn_requests: AtomicU64,
    pub spawn_refused: AtomicU64,
    pub handoffs: AtomicU64,
    pub handoffs_failed: AtomicU64,
    pub keyed_failed: AtomicU64,
    pub leases_lost: AtomicU64,
    pub heartbeat_failures: AtomicU64,
    pub isolations: AtomicU64,
}

#[derive(Clone, Debug, Default)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub struct ClusterStats {
    pub engine: EngineStats,
    pub members: usize,
    pub unreachable: usize,
    pub joined: u64,
    pub left: u64,
    pub replaced: u64,
    pub became_unreachable: u64,
    pub discovery_errors: u64,
    pub heartbeat_failures: u64,
    pub last_heartbeat_error: Option<String>,
    pub route_hits: u64,
    pub route_misses: u64,
    /// Starts other nodes asked for, keyed or not, from the reservation before the lease to the actor's end: it counts
    /// starts still waiting for a lease and actors still draining.
    pub spawned: usize,
    pub spawn_requests: u64,
    pub spawn_refused: u64,
    pub handoffs: u64,
    /// Keyed actors this node gave up whose new owner did not start them. They start again on the next `get_or_spawn`.
    pub handoffs_failed: u64,
    /// Keyed actors that stopped on a failure of their own (a handler error, a panic, a start that failed) and
    /// were not restarted. The next `get_or_spawn` starts the key again.
    pub keyed_failed: u64,
    /// Keys whose lease this node gave up because it could not be renewed.
    pub leases_lost: u64,
    /// Times this node stopped its keyed actors because no peer could confirm its membership.
    pub isolations: u64,
    pub isolated: bool,
    /// [`Cluster::is_draining`].
    pub draining: bool,
    /// [`Cluster::warming`].
    pub warming: bool,
    /// [`Cluster::quotas_starting`].
    pub quotas_starting: bool,
    /// Keys of eager kinds due to start again here, each until it starts, runs elsewhere, or a minute and a lease
    /// after its first try.
    pub eager_waiting: usize,
    /// Questions about a node gone, or this one restarted, that the ownership authority has not answered yet: each a gone
    /// node's for 30 s, this node's own for a minute and a lease.
    pub eager_asking: usize,
    pub discovery: ProviderInfo,
    /// `None` when keyed actors are unique per membership view only.
    pub ownership: Option<ProviderInfo>,
    /// `None` without [`Quotas`](crate::Quotas).
    pub quotas: Option<crate::QuotaStats>,
    /// What crossed this node's links, by region pair, lane, direction and protocol, for its life: every link, up or
    /// down or closed.
    pub links: Vec<crate::LinkMeter>,
}

pub(crate) struct Inner {
    pub engine: Arc<Engine>,
    pub bound: SocketAddr,
    pub system: WeakActorSystem,
    pub discovery: Arc<dyn Discovery>,
    pub ownership: Option<Arc<dyn OwnershipAuthority>>,
    pub record: Mutex<NodeRecord>,
    pub kinds: RwLock<BTreeMap<String, Arc<Kind>>>,
    /// Interned placements shared across live keyed actors.
    pub placements: RwLock<Vec<std::sync::Weak<Placement>>>,
    /// Exited spawned actors awaiting endpoint unregistration, slot vacate, and lease release.
    pub exits: Mutex<VecDeque<ExitJob>>,
    pub exit_notify: Notify,
    /// The leases held here (and recently lost ones awaiting release), sharded by lease name.
    pub leases: LeaseShards,
    pub lease_wake: Notify,
    pub lease_grace: Duration,
    pub lease_renew: Duration,
    /// Set by a grant that answered late (`renew_soon`), for the renew loop: when to renew, the last such grant, and
    /// the latest deadline of those grants.
    pub renew_by: Mutex<Option<(Instant, Instant, Instant)>>,
    /// One per shard of keys: a key is started, and cleared after it ends, under its gate.
    pub gates: Box<[Arc<tokio::sync::Mutex<()>>]>,
    /// Bumped under `unique` whenever every keyed actor is told to stop, so a start in flight notices.
    pub sweeps: AtomicU64,
    /// Bumped with `sweeps`, and also when only the keyed actors that hold no lease are told to stop.
    pub unleased_sweeps: AtomicU64,
    pub rebalance_settle: Duration,
    resync_interval: Duration,
    /// A leave's hand-offs, each under way from its actor's end, and the drain of `eager`, which `finish_leaving`
    /// waits for.
    pub handoff: Mutex<tokio::task::JoinSet<()>>,
    /// Read by each lease release under way, which the leases map no longer lists: `release_all` waits for them.
    pub releasing: Arc<tokio::sync::RwLock<()>>,
    /// Hand-offs to this node under way, by key.
    pub taking: Mutex<TakingMap>,
    /// When the draining record has been up a poll interval.
    withdraw_after: Mutex<Instant>,
    /// Keys asked of their new owner at once. A quarter of `max_pending`, at most 256, so a join that moves many keys
    /// paces itself instead of having the calls beyond it refused `Busy`, and leaves room for other calls.
    pub respawns: Semaphore,
    pub spawned: AtomicUsize,
    /// The last `SpawnContext::start` handed out. Its own `Arc`, as a supervised kind's restarts count it too.
    pub starts: Arc<AtomicU64>,
    pub spread: AtomicUsize,
    pub rebalance: Notify,
    /// The watches held here, by key: woken when its actor starts, ends or loses its lease.
    pub watches: Mutex<WatchMap>,
    pub watch_count: AtomicUsize,
    pub counters: Counters,
    pub operation_timeout: Duration,
    pub max_spawned: usize,
    routes: RwLock<Routes>,
    pub(crate) route_gen: AtomicU64,
    pub(crate) route_ttl: Duration,
    max_nodes: usize,
    lookup_parallelism: usize,
    control_slots: Arc<Semaphore>,
    control_queue_wait: Duration,
    max_control_response: usize,
    compress_control: bool,
    pub load_reporter: Option<Arc<dyn Fn() -> u64 + Send + Sync>>,
    /// Set once `begin_drain` or `begin_leaving` has been called; refuses new spawns/handoffs and flips readiness.
    pub draining: AtomicBool,
    pub drain_reason: Mutex<Option<String>>,
    pub drain_state: watch::Sender<bool>,
    pub drain_progress: Notify,
    pub handoffs_in_flight: AtomicUsize,
    heartbeat_error: Mutex<Option<String>>,
    pub heartbeat_grace: Duration,
    /// Discovery drops this node before `heartbeat_interval + 3/2 heartbeat_grace`, by which an isolated node stops
    /// the keys it does not hold a lease for: they would run twice in between.
    pub isolates_late: bool,
    heartbeat_ok: Mutex<Instant>,
    snapshot_ok: Mutex<Instant>,
    /// Held from asking discovery for a snapshot to applying it, so no answer replaces one asked for after it.
    refreshing: tokio::sync::Mutex<()>,
    /// Snapshots applied or failed: a watched answer is dropped if one was done while it was on its way.
    refreshes: AtomicU64,
    /// Set while discovery cannot hear this node and no peer vouches for it: no keyed actor starts here.
    pub isolated: AtomicBool,
    /// Since when this isolated node has been heard with no gap that fails the check again: it rejoins once that is a
    /// `heartbeat_grace` ago.
    pub heard_since: Mutex<Option<Instant>>,
    /// Heard once since it started, or listed in its own view as it isolated: `Inner::set_isolated`.
    pub joined: AtomicBool,
    /// The ownership authority's `warming` as the heartbeat last saw it, so each change is one event.
    warming: AtomicBool,
    /// Keys of eager kinds due to start again here, one entry each whatever listed it.
    pub eager: Mutex<crate::spawn::Waiting>,
    /// What the eager asker is to ask the authority, posted by the rebalance loop, which wakes it through `eager_posted`.
    pub asking: Mutex<crate::spawn::Asking>,
    pub eager_posted: Notify,
    /// The system's event log, kept here for what records into it without the system: keyed moves, streams.
    pub events: Arc<axon::EventLog>,
    pub clock: axon::Clock,
    pub tasks: Mutex<Vec<tokio::task::JoinHandle<()>>>,
    pub quotas: std::sync::OnceLock<Arc<crate::quota::Shared>>,
}

#[derive(Clone)]
pub struct Cluster(pub(crate) Arc<Inner>);

/// A handle that does not keep the cluster alive, for what the cluster itself holds: an ownership authority and a
/// kind's factory keep one, or the cluster could never drop. A factory gets one from
/// [`SpawnContext::cluster`](crate::SpawnContext::cluster). Any other code, an actor included, may hold a `Cluster`.
#[derive(Clone, Debug)]
pub struct WeakCluster(pub(crate) std::sync::Weak<Inner>);

impl WeakCluster {
    pub fn upgrade(&self) -> Option<Cluster> {
        self.0.upgrade().map(Cluster)
    }
}

/// The answer to a request [`start_request_to`](Cluster::start_request_to) admitted, due when that call said after its
/// admission, or with no deadline. Until it ends or is dropped it holds a call slot, and the request is counted and
/// traced as one call.
#[must_use = "dropping it abandons the request"]
pub struct PendingReply(BoxFuture<'static, Result<Bytes, ClusterError>>);

impl Future for PendingReply {
    type Output = Result<Bytes, ClusterError>;

    fn poll(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<Self::Output> {
        self.0.as_mut().poll(cx)
    }
}

impl Cluster {
    /// Binds, registers with discovery, takes a first membership snapshot, and attaches to
    /// the system so that `system.shutdown()` leaves the cluster gracefully.
    pub async fn start(system: &ActorSystem, cfg: ClusterConfig) -> Result<Self, ClusterError> {
        let advertised = cfg.advertise.unwrap_or(cfg.bind);
        let view_store = cfg.view_store.clone();
        let view_max_age = cfg.view_max_age;
        if advertised.ip().is_unspecified() {
            return Err(ClusterError::Config("binding a wildcard address requires `advertise`"));
        }
        if cfg.heartbeat_grace.is_zero() {
            return Err(ClusterError::Config("heartbeat_grace must be above zero"));
        }
        let hold = cfg.ownership.as_ref().and_then(|o| o.hold());
        let lease_grace = cfg.lease_grace.or(hold.map(|h| h * 7 / 8)).unwrap_or(Duration::from_secs(5));
        if hold.is_some_and(|hold| lease_grace > hold) {
            return Err(ClusterError::Config(
                "lease_grace must end before the holder's lease: lower it or raise the lease",
            ));
        }
        let renew_every = cfg.lease_renew_interval.unwrap_or(lease_grace * 2 / 5);
        if renew_every.is_zero() {
            return Err(ClusterError::Config("lease_renew_interval must be above zero"));
        }
        // A node that isolates after its peers dropped it runs its keys twice in between; a lease fences them instead.
        // With an authority, `register` checks it for each unleased kind.
        let stops_within = cfg.heartbeat_interval.saturating_add(cfg.heartbeat_grace.saturating_mul(3) / 2);
        let isolates_late = cfg.discovery.drops_after().is_some_and(|drops| stops_within >= drops);
        if cfg.ownership.is_none() && isolates_late {
            return Err(ClusterError::Config(
                "heartbeat_interval + 3/2 heartbeat_grace must be under the discovery's drops_after without an \
                 ownership authority",
            ));
        }
        let mut transport = cfg.transport;
        // A holder silent for a whole lease holds nothing. A session that quiet is not trusted, or a caller holding one
        // would send the holder's keys there until the idle timeout, long after the lease let them go. With `near` only
        // near links are held to it: over a far one that costs liveness only, since the holder's fence stops its actors
        // at `lease_grace`, and a far caller walks on after its idle and a connect.
        let near = match cfg.near {
            Some(mut near) => {
                if let Some(hold) = hold {
                    if near.timings.idle > hold {
                        return Err(ClusterError::Config("near idle must be at most the ownership authority's hold"));
                    }
                    near.timings.keepalive = near.timings.keepalive.min(hold / 4);
                    near.timings.connect = near.timings.connect.min(hold / 4);
                }
                near.timings.validate(&transport)?;
                cfg.labels.get(&near.label).cloned().map(|value| (near, value))
            }
            None => {
                if let Some(hold) = hold.filter(|hold| *hold < transport.idle_timeout) {
                    transport.idle_timeout = hold;
                    transport.keepalive_interval = transport.keepalive_interval.min(hold / 4);
                    transport.connect_timeout = transport.connect_timeout.min(hold / 4);
                }
                None
            }
        };
        let membership = Membership::new(cfg.event_capacity);
        let engine_cfg = EngineConfig {
            transport,
            near,
            backoff: cfg.backoff,
            request_timeout: cfg.request_timeout,
            poll_interval: cfg.poll_interval,
            idle_link_timeout: cfg.idle_link_timeout,
            max_peers: cfg.max_peers,
            max_pending: cfg.max_pending,
            max_inbound_replies: cfg.max_inbound_replies,
            max_endpoints: cfg.max_endpoints,
            tracer: system.tracer().clone(),
            dead: system.dead_letters().clone(),
            events: system.events().clone(),
        };
        let (engine, bound) =
            Engine::start(cfg.bind, cfg.accept, engine_cfg, cfg.tls, cfg.authorizer, membership).await?;
        let identity = &engine.local.identity;
        let mut address = cfg.advertise.unwrap_or(bound);
        if address.port() == 0 {
            address.set_port(bound.port());
        }
        let record = NodeRecord {
            id: identity.node_id.clone(),
            incarnation: identity.incarnation,
            address,
            metadata: cfg.labels,
            version: 0,
        };
        if let Err(error) = record.validate() {
            engine.close();
            engine.released().await;
            return Err(error.into());
        }
        engine.init_local_principal(&record);
        let inner = Arc::new(Inner {
            engine,
            bound,
            system: system.downgrade(),
            events: system.events().clone(),
            clock: system.clock().clone(),
            discovery: Arc::new(Caught(cfg.discovery)),
            ownership: cfg.ownership.map(|o| Arc::new(Caught(o)) as Arc<dyn OwnershipAuthority>),
            record: Mutex::new(record),
            kinds: RwLock::default(),
            placements: RwLock::default(),
            exits: Mutex::default(),
            exit_notify: Notify::new(),
            leases: LeaseShards::default(),
            lease_wake: Notify::new(),
            lease_grace,
            lease_renew: renew_every,
            renew_by: Mutex::default(),
            gates: (0..1024).map(|_| Arc::new(tokio::sync::Mutex::new(()))).collect(),
            sweeps: AtomicU64::new(0),
            unleased_sweeps: AtomicU64::new(0),
            rebalance_settle: cfg.rebalance_settle,
            resync_interval: cfg.resync_interval,
            handoff: Mutex::default(),
            releasing: Arc::default(),
            taking: Mutex::default(),
            withdraw_after: Mutex::new(Instant::now()),
            respawns: Semaphore::new((cfg.max_pending / 4).clamp(1, 256)),
            spawned: AtomicUsize::new(0),
            starts: Arc::default(),
            spread: AtomicUsize::new(0),
            rebalance: Notify::new(),
            watches: Mutex::default(),
            watch_count: AtomicUsize::new(0),
            counters: Counters::default(),
            operation_timeout: cfg.operation_timeout,
            max_spawned: cfg.max_spawned,
            routes: RwLock::default(),
            route_gen: AtomicU64::new(0),
            route_ttl: cfg.route_ttl,
            max_nodes: cfg.max_nodes,
            lookup_parallelism: cfg.lookup_parallelism.max(1),
            control_slots: Arc::new(Semaphore::new(cfg.max_control_handlers)),
            control_queue_wait: cfg.control_queue_wait,
            max_control_response: cfg.max_control_response.max(1024),
            compress_control: cfg.compress_control,
            load_reporter: cfg.load_reporter,
            draining: AtomicBool::new(false),
            drain_reason: Mutex::default(),
            drain_state: watch::channel(false).0,
            drain_progress: Notify::new(),
            handoffs_in_flight: AtomicUsize::new(0),
            heartbeat_error: Mutex::default(),
            heartbeat_grace: cfg.heartbeat_grace,
            isolates_late,
            heartbeat_ok: Mutex::new(Instant::now()),
            snapshot_ok: Mutex::new(Instant::now()),
            refreshing: tokio::sync::Mutex::default(),
            refreshes: AtomicU64::new(0),
            isolated: AtomicBool::new(false),
            heard_since: Mutex::default(),
            joined: AtomicBool::new(false),
            warming: AtomicBool::new(false),
            eager: Mutex::default(),
            asking: Mutex::default(),
            eager_posted: Notify::new(),
            tasks: Mutex::default(),
            quotas: std::sync::OnceLock::new(),
        });
        inner.discovery.attach(&inner.events);
        let started = async {
            if let Some(files) = &view_store {
                let now_ms = axon::trace::unix_micros() / 1000;
                let cached = timeout(
                    inner.operation_timeout,
                    crate::view_file::load(&**files, inner.local_node(), view_max_age, now_ms),
                );
                if let Ok(Some(nodes)) = cached.await
                    && nodes.len() <= inner.max_nodes
                {
                    inner.engine.membership.cached(nodes);
                }
            }
            inner.register_system_endpoints()?;
            if let Some(authority) = &inner.ownership {
                authority.attach(&Cluster(inner.clone())).await?;
            }
            inner.announce_until(Instant::now() + inner.operation_timeout * 3).await?;
            inner.refresh().await;
            let (poll, heartbeat) = (cfg.poll_interval, cfg.heartbeat_interval);
            let mut tasks = vec![
                tokio::spawn(inner.clone().poll_loop(poll, heartbeat)),
                tokio::spawn(inner.clone().rebalance_loop()),
            ];
            for _ in 0..8 {
                tasks.push(tokio::spawn(inner.clone().exit_worker_loop()));
            }
            if let Some(files) = view_store.clone() {
                tasks.push(tokio::spawn(crate::view_file::keep(files, inner.engine.membership.clone(), poll)));
            }
            if inner.ownership.is_some() {
                tasks.push(tokio::spawn(inner.clone().renew_loop()));
                tasks.push(tokio::spawn(inner.clone().eager_loop()));
            }
            *inner.tasks.lock() = tasks;
            system.attach_extension(Arc::new(Extension(inner.clone())))?;
            Ok::<(), ClusterError>(())
        }
        .await;
        if let Err(error) = started {
            // A register that timed out may still have landed.
            let _ = inner.withdraw().await;
            inner.close();
            inner.engine.released().await;
            return Err(error);
        }
        Ok(Self(inner))
    }

    /// Returns the owning [`ActorSystem`], if it is still running.
    pub fn system(&self) -> Option<ActorSystem> {
        self.0.system.upgrade()
    }

    pub fn downgrade(&self) -> WeakCluster {
        WeakCluster(Arc::downgrade(&self.0))
    }

    pub fn identity(&self) -> &Identity {
        &self.0.engine.local.identity
    }

    /// Verified TLS principal of `node` learned from an authenticated session (or this node's own TLS cert).
    pub fn peer_principal(&self, node: &str) -> Option<PeerPrincipal> {
        self.view().principal(node).cloned()
    }

    /// Initiates a non-blocking TLS handshake to `node` if its verified principal is not yet known in the view.
    pub fn probe_peer(&self, node: &str) {
        self.0.engine.probe_peer(&Arc::from(node));
    }

    /// Ensures label-matching candidates have completed a TLS handshake before principal-bound placement runs.
    pub(crate) async fn verify_placement_principals(&self, kind: Option<&str>, placement: &Placement) {
        self.0.verify_placement_principals(kind, placement).await;
    }

    /// The address the listener is bound to, which `advertise` may hide from the record.
    pub fn local_addr(&self) -> SocketAddr {
        self.0.bound
    }

    /// Swaps the certificates this node serves and dials with. New sessions use them; sessions already up keep theirs
    /// until they end. Refused, changing nothing, on a node started without TLS, or when the certificates would not
    /// pass as this node: a handshake with themselves under the name peers dial it by (its id when that is a server
    /// name, else its address), and its authenticator taking what each side shows as its id.
    pub fn set_tls(&self, tls: Tls) -> Result<(), ClusterError> {
        self.0.engine.set_tls(tls, &self.record()).map_err(ClusterError::Config)?;
        self.0.events.record("tls_rotated", "", "new sessions and redials take the new certificates");
        Ok(())
    }

    /// Swaps what decides the calls, spawns and watches peers may make; `None` allows every authenticated peer
    /// everything. Each one that arrives after it returns is checked by the new one. What was admitted before runs to
    /// its end: a request answers, and a watch's held question answers, after which the watch asks again and, refused,
    /// ends. A stream the peer follows stops too: its interest refreshes are refused, and its parent stream node drops a
    /// child it has not heard from for `StreamNodeConfig::downstream_expiry` (checked every `tick`).
    pub fn set_authorizer(&self, authorizer: Option<Arc<dyn Authorizer>>) {
        let detail = if authorizer.is_some() { "set" } else { "removed: every authenticated peer is allowed" };
        self.0.engine.set_authorizer(authorizer);
        self.0.events.record("authorizer_changed", "", detail);
    }

    /// This node's discovery record, including the address peers dial.
    pub fn record(&self) -> NodeRecord {
        self.0.record.lock().clone()
    }

    /// Sets or clears one entry of this node's discovery metadata and announces it. The keys
    /// the cluster maintains itself are refused, and so is an entry past the bounds `ClusterConfig::labels` names.
    pub async fn set_metadata(&self, key: &str, value: Option<&str>) -> Result<(), ClusterError> {
        if [LIFECYCLE, LEAVE_REASON, KINDS, crate::quota::METADATA].contains(&key) {
            return Err(ClusterError::Config("that metadata key belongs to the cluster"));
        }
        self.0.put_metadata(key, value).await
    }

    pub fn view(&self) -> Arc<View> {
        self.0.engine.membership.view()
    }

    pub fn subscribe(&self) -> MembershipSubscription {
        self.0.engine.membership.subscribe()
    }

    /// The first view, current or later, that satisfies `ready`, or `Closed` if the cluster shuts down before one
    /// does. It has no deadline: wrap it in `tokio::time::timeout`.
    pub async fn wait_view(&self, mut ready: impl FnMut(&View) -> bool) -> Result<Arc<View>, ClusterError> {
        let mut events = self.subscribe();
        while let Some(event) = events.next().await {
            let view = match event {
                MembershipEvent::Snapshot(view)
                | MembershipEvent::Changes { view, .. }
                | MembershipEvent::Resync(view) => view,
                // It marks the view stale without carrying it.
                MembershipEvent::Unavailable(_) => self.view(),
            };
            if ready(&view) {
                return Ok(view);
            }
        }
        Err(ClusterError::Closed)
    }

    /// Makes a running actor callable by name from any node. Withdrawn when the actor exits. A name takes one
    /// protocol `ID` and each of its `SCHEMA`s once: publish it again at another schema to serve both side by side.
    pub fn publish<P: ActorProtocol>(
        &self,
        actor: &ActorHandle<P::Mailbox>,
        name: &str,
    ) -> Result<RemoteRef<P>, ClusterError> {
        self.publish_epoch(actor, name, 0)
    }

    /// Like [`publish`](Self::publish), tagging the publication with a monotonic fencing `epoch`.
    /// During failover overlap where multiple nodes publish `name` with distinct epochs, [`resolve`](Self::resolve)
    /// and [`NamedRef`] deterministically select the single highest-epoch publisher instead of returning
    /// [`ClusterError::Ambiguous`]. Equal highest epochs still return `Ambiguous`.
    pub fn publish_epoch<P: ActorProtocol>(
        &self,
        actor: &ActorHandle<P::Mailbox>,
        name: &str,
        epoch: u64,
    ) -> Result<RemoteRef<P>, ClusterError> {
        if name.is_empty() || name.len() > 256 {
            return Err(ClusterError::Config("name must be 1..=256 bytes"));
        }
        let endpoint = self.0.expose_epoch(actor, Schema::of::<P>(), name.into(), true, true, epoch)?;
        let (node, incarnation) = (self.0.local_node().into(), self.0.engine.local.identity.incarnation);
        let target = Target { node, incarnation, endpoint, protocol: P::ID, schema: P::SCHEMA, lane: P::LANE };
        Ok(RemoteRef::new(self.0.engine.clone(), target, (epoch > 0).then_some(epoch)))
    }

    /// Fenced: once this returns, nothing more is admitted through the reference.
    pub fn unpublish<P: WireProtocol>(&self, reference: &RemoteRef<P>) {
        let (target, local) = (reference.target(), &self.0.engine.local.identity);
        if *target.node == *local.node_id && target.incarnation == local.incarnation {
            self.0.engine.unregister(target.endpoint);
        }
    }

    pub async fn resolve_on<P: WireProtocol>(&self, node: &str, name: &str) -> Result<RemoteRef<P>, ClusterError> {
        let (target, epoch) = self.0.route_on_epoch(&node.into(), name, P::ID, P::SCHEMA).await?;
        Ok(RemoteRef::new(self.0.engine.clone(), target, (epoch > 0).then_some(epoch)))
    }

    /// Every instance published under `name` on an available node, and each node that could not be asked with why:
    /// absent answers are never guessed. The nodes are asked side by side, so a silent one costs a request timeout, and
    /// fails `NotSent`, `Retry::Later`: a lookup sends nothing to the actor.
    pub async fn resolve_all<P: WireProtocol>(&self, name: &str) -> (Vec<RemoteRef<P>>, Vec<(String, ClusterError)>) {
        self.resolve_all_among(name, &Placement::default()).await
    }

    /// [`resolve_all`](Self::resolve_all) of the available nodes that carry every `required` label of `placement`; its
    /// `preferred` labels and `strategy` play no part. A silent node it leaves out costs nothing.
    pub async fn resolve_all_among<P: WireProtocol>(
        &self,
        name: &str,
        placement: &Placement,
    ) -> (Vec<RemoteRef<P>>, Vec<(String, ClusterError)>) {
        let nodes = self.view().admitted_cached(placement);
        let (mut found, mut failed) = (Vec::new(), Vec::new());
        let mut misses: Vec<Arc<str>> = Vec::new();
        for node in nodes.iter() {
            match self.0.route_cached_epoch(node, name, P::ID, P::SCHEMA) {
                Some(Ok((target, epoch))) => {
                    found.push(RemoteRef::new(self.0.engine.clone(), target, (epoch > 0).then_some(epoch)));
                }
                Some(Err(ClusterError::NotFound)) => {}
                Some(Err(error)) => failed.push((node.to_string(), error)),
                None => misses.push(node.clone()),
            }
        }
        if !misses.is_empty() {
            let inner = &self.0;
            let futures: Vec<_> = misses
                .into_iter()
                .map(|node| {
                    Box::pin(async move {
                        let res = inner.route_on_epoch(&node, name, P::ID, P::SCHEMA).await;
                        (node, res)
                    })
                        as crate::remote::ScopedFut<'_, (Arc<str>, Result<(Target, u64), ClusterError>)>
                })
                .collect();
            let results = crate::remote::BoundedConcurrent::new(futures, self.0.lookup_parallelism).await;
            for (node, res) in results {
                match res {
                    Ok((target, epoch)) => {
                        found.push(RemoteRef::new(self.0.engine.clone(), target, (epoch > 0).then_some(epoch)));
                    }
                    Err(ClusterError::NotFound) => {}
                    Err(error) => failed.push((node.to_string(), error)),
                }
            }
        }
        (found, failed)
    }

    /// The single instance published under `name` anywhere in the cluster (or the unique highest-epoch publisher
    /// when multiple nodes publish with distinct epochs). A node that cannot be asked fails it.
    pub async fn resolve<P: WireProtocol>(&self, name: &str) -> Result<RemoteRef<P>, ClusterError> {
        self.resolve_among(name, &Placement::default()).await
    }

    pub(crate) async fn resolve_among<P: WireProtocol>(
        &self,
        name: &str,
        placement: &Placement,
    ) -> Result<RemoteRef<P>, ClusterError> {
        let (found, failed) = self.resolve_all_among::<P>(name, placement).await;
        if let Some((_, error)) = failed.into_iter().next() {
            return Err(error);
        }
        let mut best: Option<(u64, RemoteRef<P>)> = None;
        let mut ties = 0usize;
        for candidate in found {
            let epoch = candidate.epoch().unwrap_or(0);
            match &best {
                None => {
                    best = Some((epoch, candidate));
                    ties = 1;
                }
                Some((best_epoch, _)) if epoch > *best_epoch => {
                    best = Some((epoch, candidate));
                    ties = 1;
                }
                Some((best_epoch, _)) if epoch == *best_epoch => {
                    ties += 1;
                }
                Some(_) => {}
            }
        }
        match (best, ties) {
            (None, _) => Err(ClusterError::NotFound),
            (Some((_, winner)), 1) => Ok(winner),
            (Some(_), n) => Err(ClusterError::Ambiguous(n)),
        }
    }

    /// The live set of the available nodes, this one too, that carry every `required` label of `placement`; its
    /// `preferred` labels and `strategy` play no part. No I/O, no task, and the cluster held weakly.
    pub fn nodes(&self, placement: &Placement) -> Nodes {
        Nodes::new(self.downgrade(), placement)
    }

    /// A reference that resolves `name` on its first call, and again after a call fails with
    /// [`Retry::Resolve`](crate::Retry::Resolve). [`among`](NamedRef::among) narrows the nodes it asks. No I/O here.
    pub fn named<P: WireProtocol>(&self, name: &str) -> NamedRef<P> {
        NamedRef::new(self.downgrade(), name, &Placement::default())
    }

    /// Client-side rolling-upgrade reference for `name`: calls `New` first, falls back to `Old` on
    /// `SchemaMismatch`, caches the downgraded mark, and probes `New` at most once per `probe_every` until upgraded.
    pub fn named_with_fallback<New: WireProtocol, Old: WireProtocol>(
        &self,
        name: &str,
        probe_every: Duration,
    ) -> FallbackRef<New, Old> {
        FallbackRef::new(self.downgrade(), name, &Placement::default(), probe_every)
    }

    /// A multi-replica ranked failover client for endpoints published under `name` on healthy,
    /// non-draining nodes matching `placement`. No I/O here.
    pub fn service<P: WireProtocol>(&self, name: &str, placement: &Placement) -> ServiceRef<P> {
        ServiceRef::new(self.downgrade(), name, placement)
    }

    /// Serves a bounded request/response endpoint for node-to-node management traffic.
    pub fn serve_control<F, Fut>(&self, service: &str, policy: AccessPolicy, handler: F) -> Result<(), ClusterError>
    where
        F: Fn(ControlRequest) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Bytes, String>> + Send + 'static,
    {
        let (slots, tokio, handler) = (self.0.control_slots.clone(), self.0.engine.tokio.clone(), Arc::new(handler));
        let (queue_wait, max, compress) =
            (self.0.control_queue_wait, self.0.max_control_response, self.0.compress_control);
        let admit: Admit = Arc::new(move |peer, body, reply| {
            let allowed = match &policy {
                AccessPolicy::Deny => false,
                AccessPolicy::Nodes(nodes) => nodes.contains(&peer.identity.node_id),
                AccessPolicy::Principals(patterns) => {
                    peer.auth.principal.as_ref().is_some_and(|p| patterns.iter().any(|pat| p.matches(pat)))
                }
                AccessPolicy::Cluster => true,
            };
            if !allowed {
                return Err(Rejection::Forbidden);
            }
            let reply = reply.filter(|_| body.len() <= MAX_CONTROL_REQUEST).ok_or(Rejection::InvalidMessage)?;
            if compress {
                reply.compress();
            }
            let max_response = reply.max_payload().min(max) - 1;
            let (slots, handler, peer, principal) =
                (slots.clone(), handler.clone(), peer.identity.clone(), peer.auth.principal.clone());
            tokio.spawn(async move {
                let queued = Instant::now();
                let result = match timeout(queue_wait, slots.acquire_owned()).await {
                    Ok(Ok(_slot)) => {
                        // Waiting and working share one budget, inside the default 5 s `request_timeout`.
                        let budget = CONTROL_TIMEOUT.saturating_sub(queued.elapsed());
                        let work = handler(ControlRequest { peer, principal, body, max_response });
                        timeout(budget, work).await.unwrap_or_else(|_| Err("handler timed out".into()))
                    }
                    _ => Err("busy: too many control requests in flight".into()),
                };
                let result =
                    result.and_then(|b| if b.len() > max_response { Err("response too large".into()) } else { Ok(b) });
                let _ = reply.send(encode_result(result.map_err(|e| (1, e))));
            });
            Ok(None)
        });
        let (name, protocol, schema) = (service.into(), CONTROL_PROTOCOL, SYSTEM_SCHEMA);
        let entry = Entry { name, protocol, schema, lane: Lane::Live, epoch: 0, admit };
        self.0.engine.register(None, true, entry).map(drop)
    }

    pub async fn control(&self, node: &str, service: &str, body: Bytes) -> Result<Bytes, ClusterError> {
        let target = self.0.route_on(&node.into(), service, CONTROL_PROTOCOL, SYSTEM_SCHEMA).await?;
        let reply = self.0.engine.call_with(&target, REQUEST, body, self.0.compress_control, None).await?;
        let reply = reply.ok_or(crate::CallError::NoReply)?;
        decode_result(reply).map_err(|(_, message)| ClusterError::Control(message))
    }

    /// Serves a raw endpoint on `Lane::Live`. The handler runs on the session's read path, in arrival order per
    /// peer and lane: it must not block. Dropping the reply answers the caller with `NoReply`.
    /// Returns the id [`unserve`](Self::unserve) takes.
    pub fn serve<F>(&self, name: &str, protocol: u64, schema: u16, handler: F) -> Result<u64, ClusterError>
    where
        F: Fn(&Identity, Bytes, Option<crate::Reply>) -> Result<(), Rejection> + Send + Sync + 'static,
    {
        self.endpoint(name, protocol, schema).serve(handler)
    }

    /// A raw endpoint to serve, on `Lane::Live` unless [`lane`](EndpointBuilder::lane) says otherwise.
    pub fn endpoint<'a>(&'a self, name: &'a str, protocol: u64, schema: u16) -> EndpointBuilder<'a> {
        EndpointBuilder { cluster: self, name, protocol, protocol_name: None, schema, lane: Lane::Live }
    }

    /// Registers a human-readable protocol name for `protocol`, so [`LinkMeter::protocol`](crate::LinkMeter::protocol)
    /// renders it instead of 16 hex digits. Named [`WireProtocol`] / [`Contract`](crate::Contract) types register
    /// their [`WireProtocol::NAME`] automatically when published or resolved.
    pub fn register_protocol_name(&self, protocol: u64, name: &str) {
        self.0.engine.meters.register_protocol_name(protocol, name);
    }

    /// Once this returns the endpoint's handler is not running and its name is free.
    pub fn unserve(&self, endpoint: u64) {
        self.0.engine.unregister(endpoint);
    }

    /// This node's timeline: keyed actors acquired, lost, handed off and restarted eagerly; streams losing their parent;
    /// a `Live` or `Bulk` session lost and back while `Control` stays up (`lane_down`, `lane_up`); a lane's congestion
    /// control its sockets refused (`tcp_congestion_refused`, once a lane).
    pub fn events(&self) -> &Arc<axon::EventLog> {
        &self.0.events
    }

    /// The system's clock, which what this node serves reads its time from.
    pub fn clock(&self) -> &axon::Clock {
        &self.0.clock
    }

    pub fn tracer(&self) -> &Arc<axon::Tracer> {
        &self.0.engine.cfg.tracer
    }

    /// The largest call body this node's sessions on `lane` carry: the frame, less the 8 bytes of the call's contract
    /// id. A call's deadline and window take room from it too, and a reply may be 8 bytes larger.
    pub fn max_frame(&self, lane: Lane) -> usize {
        self.0.engine.cfg.transport.lanes.get(lane).limits.max_frame.saturating_sub(CONTRACT_LEN)
    }

    /// How long a [`request`](Self::request) waits for its reply.
    pub fn request_timeout(&self) -> Duration {
        self.0.engine.cfg.request_timeout
    }

    /// One request to a [`serve`](Self::serve) endpoint on `node`, bounded by `request_timeout`. `protocol` is the
    /// endpoint's: the serving node refuses another, 0 included, `Rejected(ProtocolMismatch)`.
    pub async fn request(
        &self,
        node: &str,
        name: &str,
        protocol: u64,
        schema: u16,
        body: Bytes,
    ) -> Result<Bytes, ClusterError> {
        let target = match self.0.route_cached_epoch(node, name, protocol, schema) {
            Some(res) => res?.0,
            None => self.0.route_on(&node.into(), name, protocol, schema).await?,
        };
        Ok(self.0.engine.call(&target, REQUEST, body).await?.ok_or(crate::CallError::NoReply)?)
    }

    /// A [`request`](Self::request) to one boot of `node`, `incarnation`: once another boot replaced it, the request is
    /// refused unsent with `StaleNode`, so one sent again after a failure never reaches a boot it was not meant for.
    /// Its answer is due `request_timeout` after the session admits it, as [`start_request_to`](Self::start_request_to)'s.
    pub async fn request_to(
        &self,
        node: &str,
        incarnation: u128,
        name: &str,
        protocol: u64,
        schema: u16,
        body: Bytes,
    ) -> Result<Bytes, ClusterError> {
        let due = Some(self.request_timeout());
        self.start_request_to(node, incarnation, name, protocol, schema, body, due).await?.await
    }

    /// A [`request_to`](Self::request_to) that returns once the session admits it, within `request_timeout`, so that
    /// the next one can follow without waiting for this one's answer. A session sends its frames in the order it
    /// admits them. The answer is due `due` after the admission. With `None` it has no deadline and ends with the
    /// answer, the session, or a drop of the `PendingReply`: for a caller that bounds the wait itself, since on a
    /// session that is up the request arrives however long its queue is.
    #[expect(clippy::too_many_arguments, reason = "request_to's, and when the answer is due")]
    pub async fn start_request_to(
        &self,
        node: &str,
        incarnation: u128,
        name: &str,
        protocol: u64,
        schema: u16,
        body: Bytes,
        due: Option<Duration>,
    ) -> Result<PendingReply, ClusterError> {
        let target = self.0.route_on(&node.into(), name, protocol, schema).await?;
        if target.incarnation != incarnation {
            return Err(crate::CallError::StaleNode.into());
        }
        let answer = self.0.engine.start_request(&target, body, due).await?;
        Ok(PendingReply(Box::pin(async move { Ok(answer.await?.ok_or(crate::CallError::NoReply)?) })))
    }

    /// The shortest of the last four keepalive round trips on the session this node calls `node` on; `None` before the
    /// first answer to one, or without a session.
    pub fn round_trip(&self, node: &str) -> Option<Duration> {
        self.0.engine.round_trip(node)
    }

    /// Whether discovery cannot hear this node and no peer vouches for it, so its keyed actors are down.
    pub fn isolated(&self) -> bool {
        self.0.isolated.load(Relaxed)
    }

    /// Current connectivity state of the configured discovery provider (`Live`, `Thawing`, or `Frozen`).
    pub fn discovery_status(&self) -> crate::DiscoveryStatus {
        self.0.discovery.status()
    }

    /// Begins a cooperative node drain before [`ActorSystem::shutdown`]: announces `axon.lifecycle = draining`,
    /// flips readiness checks to not-ready, refuses new remote spawns and handoffs, keeps existing published
    /// endpoints live for in-flight traffic, releases standalone leases, and cooperatively hands off hosted
    /// keyed actors to their new owners. Idempotent.
    pub async fn begin_drain(&self, reason: impl Into<String>) -> Result<(), ClusterError> {
        self.begin_drain_with(reason, DrainOptions::default()).await
    }

    /// Like [`begin_drain`](Self::begin_drain) with explicit [`DrainOptions`].
    pub async fn begin_drain_with(&self, reason: impl Into<String>, options: DrainOptions) -> Result<(), ClusterError> {
        let mut reason = reason.into();
        reason.truncate(reason.floor_char_boundary(crate::discovery::MAX_VALUE));
        let first = !self.0.draining.swap(true, Relaxed);
        if first {
            *self.0.drain_reason.lock() = Some(reason.clone());
            self.0.drain_state.send_replace(true);
            self.0.events.record("draining", "", &reason);
            {
                let mut record = self.0.record.lock();
                record.metadata.insert(LIFECYCLE.into(), DRAINING.into());
                record.metadata.insert(LEAVE_REASON.into(), reason);
            }
            *self.0.withdraw_after.lock() = Instant::now() + self.0.engine.cfg.poll_interval;
            self.0.announce().await?;
            self.0.refresh().await;
        }
        if options.release_leases {
            self.0.release_standalone_leases().await;
        }
        if options.handoff_keyed {
            let handoff_timeout = options.handoff_timeout.unwrap_or(self.0.operation_timeout);
            self.0.hand_off_draining(handoff_timeout);
        }
        self.0.drain_progress.notify_waiters();
        Ok(())
    }

    /// Whether this node has entered cooperative drain or shutdown.
    pub fn is_draining(&self) -> bool {
        self.0.draining.load(Relaxed) || !self.0.engine.open.load(Relaxed)
    }

    /// The reason recorded when [`begin_drain`](Self::begin_drain) or shutdown began, if draining.
    pub fn drain_reason(&self) -> Option<String> {
        self.0.drain_reason.lock().clone()
    }

    /// Resolves once this node enters drain or closes (immediately if already draining or closed).
    pub async fn wait_draining(&self) {
        if self.is_draining() || self.0.engine.is_closed() {
            return;
        }
        let mut rx = self.0.drain_state.subscribe();
        while !*rx.borrow_and_update() && !self.0.engine.is_closed() {
            if rx.changed().await.is_err() {
                break;
            }
        }
    }

    /// Point-in-time counts of remaining work on this draining node.
    pub fn drain_status(&self) -> DrainStatus {
        DrainStatus {
            draining: self.is_draining(),
            hosted_keys: self.0.hosted_key_count(),
            handoffs_in_flight: self.0.handoffs_in_flight.load(Relaxed),
            standalone_leases: self.0.leases.standalone_count(),
            inbound_replies_in_flight: self.0.engine.inbound_replies_in_flight(),
        }
    }

    /// Waits until [`DrainStatus::is_drained`] becomes true or `budget` elapses, returning the latest status.
    pub async fn wait_drained(&self, budget: Duration) -> DrainStatus {
        let deadline = Instant::now() + budget;
        loop {
            let notified = self.0.drain_progress.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let status = self.drain_status();
            if status.is_drained() || self.0.engine.is_closed() {
                return status;
            }
            let now = Instant::now();
            if now >= deadline {
                return status;
            }
            // Inbound replies do not notify `drain_progress`, so bound each wait to 25 ms when replies remain.
            let step = (now + Duration::from_millis(25)).min(deadline);
            let _ = timeout_at(step, notified).await;
        }
    }

    /// Whether the ownership authority still refuses grants after its start ([`OwnershipAuthority::warming`]).
    pub fn warming(&self) -> bool {
        self.0.ownership.as_ref().is_some_and(|o| o.warming())
    }

    /// Returns a first-class client for acquiring and updating fenced standalone leases that share
    /// this cluster's renewal loop, or `None` when [`ClusterConfig::ownership`] is not configured.
    pub fn leases(&self) -> Option<LeaseClient> {
        self.0.ownership.is_some().then(|| LeaseClient { cluster: self.clone() })
    }

    /// Whether this node's [`Quotas`](crate::Quotas) replica is still pulling the other replicas' rows after its start,
    /// so that its grants do not count yet. `/readyz` waits for it; a pull after a handover does not hold it.
    pub fn quotas_starting(&self) -> bool {
        self.0.quotas.get().is_some_and(|q| q.starting())
    }

    pub fn stats(&self) -> ClusterStats {
        let (inner, view) = (&self.0, self.view());
        let (churn, c) = (&inner.engine.membership.churn, &inner.counters);
        // Copied out, so the record's lock is not held across the read of every link.
        let region = inner.record.lock().label("region").unwrap_or("").to_owned();
        ClusterStats {
            engine: inner.engine.stats(),
            members: view.members.len(),
            unreachable: view.members.iter().filter(|m| !m.reachable).count(),
            joined: churn.joined.load(Relaxed),
            left: churn.left.load(Relaxed),
            replaced: churn.replaced.load(Relaxed),
            became_unreachable: churn.unreachable.load(Relaxed),
            discovery_errors: churn.discovery_errors.load(Relaxed),
            heartbeat_failures: c.heartbeat_failures.load(Relaxed),
            last_heartbeat_error: inner.heartbeat_error.lock().clone(),
            route_hits: c.route_hits.load(Relaxed),
            route_misses: c.route_misses.load(Relaxed),
            spawned: inner.spawned.load(Relaxed),
            spawn_requests: c.spawn_requests.load(Relaxed),
            spawn_refused: c.spawn_refused.load(Relaxed),
            handoffs: c.handoffs.load(Relaxed),
            handoffs_failed: c.handoffs_failed.load(Relaxed),
            keyed_failed: c.keyed_failed.load(Relaxed),
            leases_lost: c.leases_lost.load(Relaxed),
            isolations: c.isolations.load(Relaxed),
            isolated: inner.isolated.load(Relaxed),
            draining: self.is_draining(),
            warming: self.warming(),
            quotas_starting: self.quotas_starting(),
            eager_waiting: inner.eager.lock().keys.len(),
            eager_asking: inner.asking.lock().nodes.len(),
            discovery: inner.discovery.describe(),
            ownership: inner.ownership.as_ref().map(|o| o.describe()),
            quotas: inner.quotas.get().map(|q| q.stats()),
            links: inner.engine.meters.read(&region),
        }
    }
}

/// First-class client for standalone fenced leases managed by [`Cluster`]'s renewal loop.
#[derive(Clone)]
pub struct LeaseClient {
    cluster: Cluster,
}

impl LeaseClient {
    fn authority(&self) -> Result<&Arc<dyn OwnershipAuthority>, crate::OwnershipError> {
        self.cluster
            .0
            .ownership
            .as_ref()
            .ok_or_else(|| crate::OwnershipError::Unavailable("cluster has no ownership authority".into()))
    }

    /// Read-only quorum inspect of `key`, returning the active holder, highest epoch, and
    /// latest committed opaque metadata payload without mutating any acceptor promise.
    pub async fn get(&self, key: &str) -> Result<LeaseSnapshot, crate::OwnershipError> {
        self.authority()?.inspect(key).await
    }

    /// Acquires `key` and registers it with the cluster's single renewal loop. Dropping the
    /// returned [`LeaseGuard`] releases the lease cleanly.
    pub async fn acquire(&self, key: &str) -> Result<LeaseGuard, crate::OwnershipError> {
        self.acquire_with(key, crate::LeaseOptions::default()).await
    }

    /// Acquires `key` with [`LeaseOptions`](crate::LeaseOptions) (for example liveness-gated renewal)
    /// and registers it with the cluster's single renewal loop.
    pub async fn acquire_with(
        &self,
        key: &str,
        opts: crate::LeaseOptions,
    ) -> Result<LeaseGuard, crate::OwnershipError> {
        if !self.cluster.0.accepting_work() {
            return Err(crate::OwnershipError::Unavailable("node is draining".into()));
        }
        let authority = self.authority()?.clone();
        let asked = Instant::now();
        let epoch = authority.acquire(key).await?;
        let key_arc: Arc<str> = Arc::from(key);
        let has_liveness = opts.liveness.is_some();
        let (fence, loss) = match self.cluster.0.leases.hold_standalone_with(
            &key_arc,
            epoch,
            asked,
            self.cluster.0.lease_grace,
            self.cluster.clock(),
            opts.liveness,
        ) {
            Ok(pair) => pair,
            Err(err) => {
                let _ = authority.release(key, epoch).await;
                return Err(err);
            }
        };
        self.cluster.0.renew_soon(asked);
        if has_liveness {
            self.cluster.0.lease_wake.notify_one();
        }
        if !self.cluster.0.accepting_work() {
            fence.hold_for(Duration::ZERO);
            loss.fire();
            self.cluster.0.leases.remove_if_epoch(&key_arc, epoch);
            let _ = authority.release(key, epoch).await;
            return Err(crate::OwnershipError::Unavailable("node is draining".into()));
        }
        Ok(LeaseGuard {
            cluster: self.cluster.clone(),
            key: key_arc,
            epoch,
            fence,
            loss,
            released: AtomicBool::new(false),
        })
    }

    /// Acquires `key`, registers it with the renewal loop, and reads its latest committed
    /// metadata payload from a quorum.
    pub async fn acquire_with_value(&self, key: &str) -> Result<(LeaseGuard, Option<Bytes>), crate::OwnershipError> {
        self.acquire_with_value_opts(key, crate::LeaseOptions::default()).await
    }

    /// Acquires `key` with [`LeaseOptions`](crate::LeaseOptions), registers it with the renewal
    /// loop, and reads its latest committed metadata payload from a quorum.
    pub async fn acquire_with_value_opts(
        &self,
        key: &str,
        opts: crate::LeaseOptions,
    ) -> Result<(LeaseGuard, Option<Bytes>), crate::OwnershipError> {
        let guard = self.acquire_with(key, opts).await?;
        let snap = guard.get().await?;
        if !guard.is_valid() {
            return Err(crate::OwnershipError::Lost);
        }
        Ok((guard, snap.value))
    }

    /// Creates a push-backed [`LeaseWatch`] for `key` with automatic fallback resync, avoiding
    /// high-frequency idle quorum polling.
    pub fn watch(&self, key: &str) -> LeaseWatch {
        let fallback_resync = self
            .cluster
            .0
            .ownership
            .as_ref()
            .and_then(|o| o.hold())
            .map_or(Duration::from_secs(2), |h| (h / 2).clamp(Duration::from_millis(200), Duration::from_secs(5)));
        LeaseWatch { client: self.clone(), key: Arc::from(key), latest: None, fallback_resync }
    }
}

impl std::fmt::Debug for LeaseClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LeaseClient").field("node", &self.cluster.identity().node_id).finish()
    }
}

/// Push/long-poll watcher for a lease key's ownership and committed metadata payload.
pub struct LeaseWatch {
    client: LeaseClient,
    key: Arc<str>,
    latest: Option<LeaseSnapshot>,
    fallback_resync: Duration,
}

impl std::fmt::Debug for LeaseWatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LeaseWatch")
            .field("key", &self.key)
            .field("latest", &self.latest)
            .field("fallback_resync", &self.fallback_resync)
            .finish()
    }
}

impl LeaseWatch {
    /// Returns the lease key watched by this handle.
    pub fn key(&self) -> &str {
        &self.key
    }

    /// Overrides the maximum interval between fallback quorum resyncs if no push notification arrives.
    pub fn with_fallback_resync(mut self, interval: Duration) -> Self {
        self.fallback_resync = interval;
        self
    }

    /// Returns the most recently observed [`LeaseSnapshot`], if any.
    pub fn latest(&self) -> Option<&LeaseSnapshot> {
        self.latest.as_ref()
    }

    /// Waits for the initial snapshot (on the first call) or the next change to the lease's holder,
    /// epoch, or committed metadata payload, updating [`latest`](Self::latest) and returning it.
    pub async fn changed(&mut self) -> Result<LeaseSnapshot, crate::OwnershipError> {
        let authority = self.client.authority()?.clone();
        loop {
            let snap = authority.wait_change(&self.key, self.latest.as_ref(), self.fallback_resync).await?;
            if self.latest.as_ref() != Some(&snap) {
                self.latest = Some(snap.clone());
                return Ok(snap);
            }
        }
    }
}

/// RAII handle to a standalone fenced lease renewed automatically by [`Cluster`].
/// Dropping it releases the lease if [`release`](Self::release) was not called.
pub struct LeaseGuard {
    cluster: Cluster,
    key: Arc<str>,
    epoch: u64,
    fence: axon::Fence,
    loss: Arc<crate::spawn::LeaseLoss>,
    released: AtomicBool,
}

impl std::fmt::Debug for LeaseGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LeaseGuard")
            .field("key", &self.key)
            .field("epoch", &self.epoch)
            .field("valid", &self.is_valid())
            .finish()
    }
}

impl LeaseGuard {
    pub fn key(&self) -> &str {
        &self.key
    }

    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    pub fn fence(&self) -> axon::Fence {
        self.fence.clone()
    }

    pub fn is_valid(&self) -> bool {
        !self.released.load(Relaxed) && !self.loss.is_lost() && self.fence.is_open()
    }

    /// Resolves the moment this lease is lost, fenced, liveness-staled, transferred, or released.
    pub async fn lost(&self) {
        loop {
            if !self.is_valid() {
                return;
            }
            let mut notified = std::pin::pin!(self.loss.notified());
            notified.as_mut().enable();
            if !self.is_valid() {
                return;
            }
            let rem = self.fence.remaining();
            if rem.is_zero() {
                return;
            }
            let _ = tokio::time::timeout(rem, notified).await;
        }
    }

    /// Read-only quorum inspect of this lease key's ownership and metadata payload.
    pub async fn get(&self) -> Result<LeaseSnapshot, crate::OwnershipError> {
        let authority = self
            .cluster
            .0
            .ownership
            .as_ref()
            .ok_or_else(|| crate::OwnershipError::Unavailable("cluster has no ownership authority".into()))?;
        authority.inspect(&self.key).await
    }

    /// Epoch-fenced write of an optional opaque metadata payload (at most
    /// [`MAX_LEASE_VALUE_BYTES`](crate::MAX_LEASE_VALUE_BYTES)) bound to this lease.
    pub async fn set_value(&self, value: Option<Bytes>) -> Result<u64, crate::OwnershipError> {
        if !self.is_valid() {
            return Err(crate::OwnershipError::Lost);
        }
        let authority = self
            .cluster
            .0
            .ownership
            .as_ref()
            .ok_or_else(|| crate::OwnershipError::Unavailable("cluster has no ownership authority".into()))?;
        authority.set_value(&self.key, self.epoch, value).await
    }

    /// Epoch-fenced compare-and-set of the opaque metadata payload bound to this lease.
    pub async fn compare_and_set_value(
        &self,
        expected: Option<Bytes>,
        value: Option<Bytes>,
    ) -> Result<LeaseCasOutcome, crate::OwnershipError> {
        if !self.is_valid() {
            return Err(crate::OwnershipError::Lost);
        }
        let authority = self
            .cluster
            .0
            .ownership
            .as_ref()
            .ok_or_else(|| crate::OwnershipError::Unavailable("cluster has no ownership authority".into()))?;
        authority.compare_and_set_value(&self.key, self.epoch, expected, value).await
    }

    /// Atomically transfers this lease to `target_node`: sets a short acceptor-enforced
    /// `preferred_next` lasting `grace`, optionally updates the committed value when `value` is
    /// `Some(_)`, and releases the lease in one quorum round so `target_node` acquires immediately
    /// while non-target contenders see `OwnershipError::Held(Some(target_node))` during `grace`.
    pub async fn transfer_to(
        self,
        target_node: &str,
        value: Option<Bytes>,
        grace: Duration,
    ) -> Result<(), crate::OwnershipError> {
        let valid = self.is_valid();
        if self.released.swap(true, Relaxed) {
            return Err(crate::OwnershipError::Lost);
        }
        self.fence.hold_for(Duration::ZERO);
        self.loss.fire();
        self.cluster.0.leases.remove_if_epoch(&self.key, self.epoch);
        self.cluster.0.drain_progress.notify_waiters();
        if !valid {
            return Err(crate::OwnershipError::Lost);
        }
        let authority = self
            .cluster
            .0
            .ownership
            .as_ref()
            .ok_or_else(|| crate::OwnershipError::Unavailable("cluster has no ownership authority".into()))?;
        authority.transfer_to(&self.key, self.epoch, target_node, value, grace).await
    }

    /// Explicitly releases the lease and removes it from the cluster's renewal table.
    pub async fn release(self) -> Result<(), crate::OwnershipError> {
        if self.released.swap(true, Relaxed) {
            return Ok(());
        }
        self.fence.hold_for(Duration::ZERO);
        self.loss.fire();
        self.cluster.0.leases.remove_if_epoch(&self.key, self.epoch);
        self.cluster.0.drain_progress.notify_waiters();
        if let Some(authority) = &self.cluster.0.ownership {
            authority.release(&self.key, self.epoch).await?;
        }
        Ok(())
    }
}

impl Drop for LeaseGuard {
    fn drop(&mut self) {
        if self.released.swap(true, Relaxed) {
            return;
        }
        self.fence.hold_for(Duration::ZERO);
        self.loss.fire();
        self.cluster.0.leases.remove_if_epoch(&self.key, self.epoch);
        self.cluster.0.drain_progress.notify_waiters();
        if let Some(authority) = self.cluster.0.ownership.clone() {
            let (key, epoch) = (self.key.clone(), self.epoch);
            self.cluster.0.engine.tokio.spawn(async move {
                let _ = authority.release(&key, epoch).await;
            });
        }
    }
}

/// `0 | body` or `code | utf-8 message`.
pub(crate) fn encode_result(result: Result<Bytes, (u8, String)>) -> Bytes {
    let (code, body) = match result {
        Ok(body) => (0, body),
        Err((code, message)) => (code.max(1), Bytes::from(message)),
    };
    let mut out = BytesMut::with_capacity(1 + body.len());
    out.put_u8(code);
    out.put_slice(&body);
    out.freeze()
}

pub(crate) fn decode_result(mut body: Bytes) -> Result<Bytes, (u8, String)> {
    match body.try_get_u8() {
        Ok(0) => Ok(body),
        Ok(code) => Err((code, String::from_utf8_lossy(&body).into_owned())),
        Err(_) => Err((u8::MAX, "empty response".into())),
    }
}

impl Inner {
    pub fn local_node(&self) -> &str {
        &self.engine.local.identity.node_id
    }

    /// True while this node is open and has not begun cooperative drain.
    pub(crate) fn accepting_work(&self) -> bool {
        self.engine.open.load(Relaxed) && !self.draining.load(Relaxed)
    }

    /// Ensures label-matching candidates have completed a TLS handshake before principal-bound placement runs.
    pub(crate) async fn verify_placement_principals(&self, kind: Option<&str>, placement: &Placement) {
        if placement.required_principals.is_empty() || !self.engine.has_tls() {
            return;
        }
        let me = self.local_node();
        let view = self.engine.membership.view();
        let pending: Vec<Arc<str>> = view
            .members
            .iter()
            .filter(|m| {
                m.available()
                    && m.record.id != me
                    && m.record.has_labels(&placement.required)
                    && kind.is_none_or(|k| m.record.has_kind(k))
                    && view.principal(&m.record.id).is_none()
            })
            .map(|m| Arc::<str>::from(m.record.id.as_str()))
            .collect();
        if pending.is_empty() {
            return;
        }
        let deadline = Instant::now() + self.operation_timeout;
        let mut tasks = tokio::task::JoinSet::new();
        for node in pending {
            let engine = self.engine.clone();
            tasks.spawn(async move { engine.verify_peer(&node, deadline).await });
        }
        while tasks.join_next().await.is_some() {}
    }

    /// Registers an endpoint that decodes straight into the actor's mailbox.
    pub fn expose<M: Send + 'static>(
        &self,
        actor: &ActorHandle<M>,
        schema: Schema<M>,
        name: Arc<str>,
        published: bool,
        watch_exit: bool,
    ) -> Result<u64, ClusterError> {
        self.expose_epoch(actor, schema, name, published, watch_exit, 0)
    }

    pub fn expose_epoch<M: Send + 'static>(
        &self,
        actor: &ActorHandle<M>,
        schema: Schema<M>,
        name: Arc<str>,
        published: bool,
        watch_exit: bool,
        epoch: u64,
    ) -> Result<u64, ClusterError> {
        let address = actor.address.clone();
        let admit = move |message| address.try_tell(message).map(|_| None).map_err(refused);
        self.expose_to(admit, schema, &actor.lifecycle, name, published, watch_exit, epoch)
    }

    /// An endpoint on whichever generation of a supervised actor is running. Between two, a send or a request waits
    /// for the next as a local `send` does.
    pub fn expose_supervised<M: Send + 'static>(
        &self,
        actor: &SupervisedHandle<M>,
        schema: Schema<M>,
        name: Arc<str>,
        published: bool,
        watch_exit: bool,
    ) -> Result<u64, ClusterError> {
        let supervised = actor.clone();
        let admit = move |message| match supervised.tell(message) {
            // Between generations, or one ended as it was reached.
            Err(Reject { reason: RejectReason::NotReady | RejectReason::Closed, message }) => {
                let supervised = supervised.clone();
                let wait: Waiting = Box::pin(async move { supervised.send(message).await.map(drop).map_err(refused) });
                Ok(Some(wait))
            }
            told => told.map(|_| None).map_err(refused),
        };
        self.expose_to(admit, schema, &actor.lifecycle, name, published, watch_exit, 0)
    }

    #[expect(clippy::too_many_arguments, reason = "internal helper shared by expose variants")]
    fn expose_to<M: Send + 'static>(
        &self,
        admit: impl Fn(M) -> Result<Option<Waiting>, Rejection> + Send + Sync + 'static,
        Schema { protocol, protocol_name, schema, lane, decode }: Schema<M>,
        lifecycle: &LifecycleHandle,
        name: Arc<str>,
        published: bool,
        watch_exit: bool,
        epoch: u64,
    ) -> Result<u64, ClusterError> {
        if protocol == 0 {
            return Err(ClusterError::Config("protocol ID 0 is reserved for Unaddressed"));
        }
        refuse_control(lane)?;
        if !protocol_name.is_empty() {
            self.engine.meters.register_protocol_name(protocol, protocol_name);
        }
        let admit: Admit = Arc::new(move |_, body, reply| admit(decode(body, reply)?));
        let endpoint = self.engine.register(None, published, Entry { name, protocol, schema, lane, epoch, admit })?;
        if watch_exit {
            Arc::new(UnregisterOnExit {
                engine: self.engine.clone(),
                lifecycle: lifecycle.clone(),
                endpoint,
                done: AtomicBool::new(false),
            })
            .arm();
        }
        Ok(endpoint)
    }

    /// Evicts cached directory routes for `name` (on `node`, or across all nodes when `node` is `None`).
    pub(crate) fn invalidate_route(&self, node: Option<&str>, name: &str) {
        let mut routes = self.routes.write();
        match node {
            Some(node) => {
                if let Some(per_node) = routes.by_node.get_mut(node)
                    && per_node.remove(name).is_some()
                {
                    routes.total = routes.total.saturating_sub(1);
                }
            }
            None => {
                let mut removed = 0usize;
                #[expect(
                    clippy::disallowed_methods,
                    clippy::iter_over_hash_type,
                    reason = "removing one key per node; iteration order cannot matter"
                )]
                for per_node in routes.by_node.values_mut() {
                    if per_node.remove(name).is_some() {
                        removed += 1;
                    }
                }
                routes.total = routes.total.saturating_sub(removed);
            }
        }
        self.route_gen.fetch_add(1, std::sync::atomic::Ordering::Release);
    }

    /// Synchronous zero-allocation route cache lookup; returns `None` on miss or schema mismatch.
    pub(crate) fn route_cached_with_expiry(
        &self,
        node: &Arc<str>,
        name: &str,
        protocol: u64,
        schema: u16,
        now: Instant,
    ) -> Option<(Result<Target, ClusterError>, Instant)> {
        let mark = self.engine.stale_routes.load(Relaxed);
        {
            let routes = self.routes.read();
            if routes.stale_mark == mark {
                let &(expires, ref route) = routes.by_node.get(node.as_ref())?.get(name)?;
                if expires <= now {
                    return None;
                }
                return match route.target(node.clone(), protocol, schema) {
                    Err(ClusterError::SchemaMismatch { .. }) => None,
                    target => {
                        self.counters.route_hits.fetch_add(1, Relaxed);
                        Some((target, expires))
                    }
                };
            }
        }
        let mut routes = self.routes.write();
        if std::mem::replace(&mut routes.stale_mark, mark) != mark {
            routes.by_node.clear();
            routes.total = 0;
        }
        None
    }

    pub(crate) fn route_cached_epoch(
        &self,
        node: &str,
        name: &str,
        protocol: u64,
        schema: u16,
    ) -> Option<Result<(Target, u64), ClusterError>> {
        let mark = self.engine.stale_routes.load(Relaxed);
        {
            let routes = self.routes.read();
            if routes.stale_mark == mark {
                let (node_key, by_name) = routes.by_node.get_key_value(node)?;
                let cached = by_name.get(name).filter(|(expires, _)| *expires > Instant::now());
                return match cached
                    .map(|(_, route)| route.target(node_key.clone(), protocol, schema).map(|t| (t, route.epoch)))
                {
                    None | Some(Err(ClusterError::SchemaMismatch { .. })) => None,
                    Some(target) => {
                        self.counters.route_hits.fetch_add(1, Relaxed);
                        Some(target)
                    }
                };
            }
        }
        let mut routes = self.routes.write();
        if std::mem::replace(&mut routes.stale_mark, mark) != mark {
            routes.by_node.clear();
            routes.total = 0;
        }
        None
    }

    /// Where `name` on `node` takes `schema` of `protocol`, from the route cache or the node's directory.
    pub(crate) async fn route_on(
        &self,
        node: &Arc<str>,
        name: &str,
        protocol: u64,
        schema: u16,
    ) -> Result<Target, ClusterError> {
        self.route_on_epoch(node, name, protocol, schema).await.map(|(target, _)| target)
    }

    pub(crate) async fn route_on_epoch(
        &self,
        node: &Arc<str>,
        name: &str,
        protocol: u64,
        schema: u16,
    ) -> Result<(Target, u64), ClusterError> {
        if let Some(target) = self.route_cached_epoch(node, name, protocol, schema) {
            return target;
        }
        self.counters.route_misses.fetch_add(1, Relaxed);
        let asked = self.engine.ask(node.clone(), DIRECTORY, Bytes::copy_from_slice(name.as_bytes())).await;
        let (incarnation, answer) = asked.map_err(crate::CallError::of_lookup)?;
        let answer = answer.unwrap_or_default();
        let route = Route::decode_answer(incarnation, answer).ok_or(ClusterError::NotFound)?;
        let epoch = route.epoch;
        let target = route.target(node.clone(), protocol, schema).map(|t| (t, epoch));
        let mut routes = self.routes.write();
        // Read under the lock `apply` clears the routes under, after it has taken the new view: an answer from a boot
        // the view has replaced meanwhile is not kept past that clear.
        let current = self.engine.membership.view().get(node).is_some_and(|m| m.record.incarnation == incarnation);
        if !current {
            return target;
        }
        if routes.total >= 4096 {
            routes.by_node.clear();
            routes.total = 0;
        }
        let per_node = routes.by_node.entry(node.clone()).or_default();
        if per_node.insert(name.to_owned(), (Instant::now() + self.route_ttl, route)).is_none() {
            routes.total += 1;
        }
        target
    }

    pub async fn put_metadata(&self, key: &str, value: Option<&str>) -> Result<(), ClusterError> {
        {
            let mut record = self.record.lock();
            if let Some(value) = value {
                if !axon::valid_text(key, crate::discovery::MAX_KEY) || value.len() > crate::discovery::MAX_VALUE {
                    return Err(DiscoveryError::Invalid("metadata entry").into());
                }
                if !record.metadata.contains_key(key) && record.metadata.len() >= crate::discovery::MAX_METADATA {
                    return Err(DiscoveryError::Invalid("too many metadata entries").into());
                }
                if let Some(existing) = record.metadata.get_mut(key) {
                    existing.clear();
                    existing.push_str(value);
                } else {
                    record.metadata.insert(key.to_owned(), value.to_owned());
                }
            } else {
                record.metadata.remove(key);
            }
        }
        self.announce().await?;
        self.refresh().await;
        Ok(())
    }

    /// Writes this node's record to discovery. A read-only provider is not an error.
    pub async fn announce(&self) -> Result<(), ClusterError> {
        let record = self.record.lock().clone();
        record.validate()?;
        self.engine.membership.announced(&record);
        match timeout(self.operation_timeout, self.discovery.register(&record)).await {
            Ok(Ok(())) | Ok(Err(DiscoveryError::ReadOnly)) => Ok(()),
            Ok(Err(error)) => Err(error.into()),
            Err(_) => Err(DiscoveryError::Unavailable("register timed out".into()).into()),
        }
    }

    /// Discovery restarting while a node starts is common on the same host; keep trying until `deadline`.
    /// Only an unavailable provider is worth waiting for; a stale or invalid record stays so.
    async fn announce_until(&self, deadline: Instant) -> Result<(), ClusterError> {
        loop {
            match self.announce().await {
                Err(ClusterError::Discovery(DiscoveryError::Unavailable(_)))
                    if Instant::now() + self.engine.cfg.poll_interval < deadline =>
                {
                    self.engine.membership.churn.discovery_errors.fetch_add(1, Relaxed);
                    tokio::time::sleep(self.engine.cfg.poll_interval).await;
                }
                result => return result,
            }
        }
    }

    async fn withdraw(&self) -> Result<(), String> {
        let (id, incarnation) = (self.local_node(), self.engine.local.identity.incarnation);
        match timeout(self.operation_timeout, self.discovery.unregister(id, incarnation)).await {
            Ok(Ok(())) | Ok(Err(DiscoveryError::ReadOnly)) => Ok(()),
            Ok(Err(error)) => Err(format!("unregister: {error}")),
            Err(_) => Err("unregister timed out".into()),
        }
    }

    /// Returns once a snapshot asked for after the call has been applied, or has failed.
    pub async fn refresh(&self) {
        let done = self.refreshes.load(Relaxed);
        let turn = self.refreshing.lock().await;
        // The second refresh done since this call came was asked for after it: callers that queued behind one
        // snapshot share the next, so none waits more than two. Waiting for one alone would mean a snapshot of its
        // own per caller, asked beside the one out: a burst of spawns sent to a node that no longer owns their keys
        // would ask discovery once each.
        if self.refreshes.load(Relaxed) < done + 2 {
            self.snapshot(turn).await;
        }
    }

    async fn snapshot(&self, _turn: tokio::sync::MutexGuard<'_, ()>) {
        match timeout(self.operation_timeout, self.discovery.snapshot()).await {
            Ok(Ok(snapshot)) => _ = self.apply(snapshot),
            Ok(Err(error)) => self.unavailable(error.to_string()),
            Err(_) => self.unavailable("snapshot timed out".into()),
        }
        // ponytail: counted after the apply and inside the lock, or a watched answer that passed the check could
        // land over this snapshot; the tests cannot hit windows that narrow.
        self.refreshes.fetch_add(1, Relaxed);
    }

    /// A watch, with the refreshes done before it was asked for.
    fn watch(&self) -> Option<BoxFuture<'_, (u64, Result<Snapshot, DiscoveryError>)>> {
        let refreshes = self.refreshes.load(Relaxed);
        let next = self.discovery.watch(self.engine.membership.view().revision)?;
        Some(Box::pin(async move { (refreshes, next.await) }))
    }

    /// `snapshot_ok` tells how long discovery has been failing, and a provider that is watched may not have
    /// been asked for a while: the first failure counts from now, not from the last answer. A cached view is stale
    /// before any failure; its first one counts from now too.
    fn unavailable(&self, error: String) {
        let view = self.engine.membership.view();
        if view.stale.is_none() || (view.cached && view.stale.as_deref() == Some(crate::membership::CACHED)) {
            *self.snapshot_ok.lock() = Instant::now();
        }
        self.engine.membership.unavailable(error);
    }

    /// Whether membership changed.
    fn apply(&self, mut snapshot: Snapshot) -> bool {
        let membership = &self.engine.membership;
        *self.snapshot_ok.lock() = Instant::now();
        if snapshot.nodes.len() > self.max_nodes || check_nodes(&mut snapshot.nodes).is_err() {
            membership.unavailable("invalid snapshot".into());
            return false;
        }
        let changes = membership.apply(snapshot);
        if changes.is_empty() {
            return false;
        }
        let mut invalidate_peers: Vec<&str> = Vec::new();
        for change in &*changes {
            match change {
                MemberChange::Left(node) => {
                    self.engine.reset_peer(&node.id);
                    invalidate_peers.push(node.id.as_str());
                }
                MemberChange::Replaced { previous, .. } => {
                    self.engine.reset_peer(&previous.id);
                    invalidate_peers.push(previous.id.as_str());
                }
                MemberChange::Updated { previous, current } if previous.address != current.address => {
                    self.engine.reset_peer(&previous.id);
                    invalidate_peers.push(previous.id.as_str());
                }
                MemberChange::Updated { previous, current } if !previous.draining() && current.draining() => {
                    invalidate_peers.push(current.id.as_str());
                }
                _ => {}
            }
        }
        if !invalidate_peers.is_empty() {
            let mut routes = self.routes.write();
            for peer in invalidate_peers {
                if let Some(removed) = routes.by_node.remove(peer) {
                    routes.total = routes.total.saturating_sub(removed.len());
                }
            }
            self.route_gen.fetch_add(1, std::sync::atomic::Ordering::Release);
        }
        self.rebalance.notify_one();
        true
    }

    async fn poll_loop(self: Arc<Self>, poll: Duration, heartbeat: Duration) {
        let mut watch = self.watch();
        let pause = poll;
        let mut poll = tokio::time::interval(if watch.is_some() { self.resync_interval } else { poll });
        let mut heartbeat = tokio::time::interval(heartbeat);
        let mut changes = self.engine.membership.subscribe();
        let mut resync: Option<BoxFuture<'_, ()>> = None;
        loop {
            tokio::select! {
                // This loop also beats: it never waits behind another caller's snapshot, which does a tick's job.
                _ = poll.tick() => if let Ok(turn) = self.refreshing.try_lock() {
                    self.snapshot(turn).await
                },
                watched = async { watch.as_mut().expect("guarded").await }, if watch.is_some() => {
                    let (refreshes, watched) = watched;
                    let news = match (self.refreshing.try_lock(), watched) {
                        // A snapshot is out: drop the answer, and pause, so a watch that answers at once does not
                        // spin until the snapshot lands.
                        (Err(_), _) => false,
                        // One landed while this answer was on its way: drop the answer and watch again from it.
                        (Ok(_turn), _) if self.refreshes.load(Relaxed) != refreshes => true,
                        (Ok(_turn), Ok(snapshot)) => {
                            // An answer at the revision asked after (Consul's wait expiring) is no news, but needs
                            // no pause either.
                            let seen = snapshot.revision == self.engine.membership.view().revision;
                            self.apply(snapshot) || seen
                        }
                        (Ok(_turn), Err(error)) => {
                            self.unavailable(error.to_string());
                            false
                        }
                    };
                    // Without news, never faster than polling would be: a provider's revision can move for
                    // reasons that have nothing to do with membership, and a failing one answers at once.
                    let this = &self;
                    watch = Some(Box::pin(async move {
                        if !news {
                            tokio::time::sleep(pause).await;
                        }
                        match this.watch() {
                            Some(next) => next.await,
                            None => std::future::pending().await,
                        }
                    }));
                }
                _ = async { resync.as_mut().expect("guarded").await }, if resync.is_some() => resync = None,
                _ = heartbeat.tick() => {
                    // A watch answers once the revision moves, and discovery may come back at the one a stale view
                    // has: the rebalance pass, which skips a stale view, would wait for the resync. Beside the
                    // heartbeat, not before it, so a snapshot that hangs does not hold the heartbeat back.
                    if watch.is_some() && resync.is_none() && self.engine.membership.view().stale.is_some() {
                        let this = &self;
                        resync = Some(Box::pin(async move {
                            if let Ok(turn) = this.refreshing.try_lock() {
                                this.snapshot(turn).await
                            }
                        }));
                    }
                    self.heartbeat().await
                }
                // Reachability changes come from peer tasks, not from refresh.
                _ = changes.next() => self.rebalance.notify_one(),
            }
            if self.engine.is_closed() {
                return;
            }
        }
    }

    async fn heartbeat(self: &Arc<Self>) {
        let (id, incarnation) = (self.local_node(), self.engine.local.identity.incarnation);
        // A hung provider must not delay the isolation check past the provider's TTL.
        let limit = self.operation_timeout.min(self.heartbeat_grace / 2);
        let deadline = Instant::now() + limit;
        let error = match timeout_at(deadline, self.discovery.heartbeat(id, incarnation)).await {
            Ok(Ok(())) => None,
            Ok(Err(error)) => Some(error.to_string()),
            Err(_) => Some("heartbeat timed out".into()),
        };
        let mut heard = error.is_none();
        if !heard {
            self.counters.heartbeat_failures.fetch_add(1, Relaxed);
            // The provider may have forgotten us (an agent restart); put the record back. A register can be taken
            // without being heard (seeds take one while frozen), so only the heartbeat after it says so.
            let record = self.record.lock().clone();
            heard = matches!(timeout_at(deadline, self.discovery.register(&record)).await, Ok(Ok(())))
                && matches!(timeout_at(deadline, self.discovery.heartbeat(id, incarnation)).await, Ok(Ok(())));
        }
        *self.heartbeat_error.lock() = error;
        if heard {
            *self.heartbeat_ok.lock() = Instant::now();
        }
        // An agent cut off from its servers still takes heartbeats, but it cannot answer a snapshot.
        let blind =
            self.engine.membership.view().stale.is_some() && self.snapshot_ok.lock().elapsed() >= self.heartbeat_grace;
        if blind || self.heartbeat_ok.lock().elapsed() >= self.heartbeat_grace {
            self.check_isolation(limit).await;
        } else {
            self.rejoined(heard);
        }
        let warming = self.ownership.as_ref().is_some_and(|o| o.warming());
        if self.warming.swap(warming, Relaxed) != warming {
            let (kind, detail) = match warming {
                true => ("acceptor_warming", "the ownership authority refuses grants until it is warm"),
                false => ("acceptor_warm", "the ownership authority grants again"),
            };
            self.events.record(kind, "", detail);
        }
    }

    async fn begin_leaving(self: &Arc<Self>, mut reason: String) -> Result<(), String> {
        self.engine.open.store(false, Relaxed);
        let first = !self.draining.swap(true, Relaxed);
        self.drain_state.send_replace(true);
        reason.truncate(reason.floor_char_boundary(crate::discovery::MAX_VALUE));
        if first {
            *self.drain_reason.lock() = Some(reason.clone());
            {
                let mut record = self.record.lock();
                record.metadata.insert(LIFECYCLE.into(), DRAINING.into());
                record.metadata.insert(LEAVE_REASON.into(), reason);
            }
            self.hand_off();
            // Before the register, which the leaving phase may cut off once it landed.
            *self.withdraw_after.lock() = Instant::now() + self.engine.cfg.poll_interval;
            self.announce().await.map_err(|e| e.to_string())?;
            self.refresh().await;
        } else {
            // Already announced draining via `begin_drain`: only hand off any remaining non-handing keys.
            self.hand_off();
        }
        Ok(())
    }

    async fn finish_leaving(self: &Arc<Self>, budget: Duration) -> Result<(), String> {
        let deadline = Instant::now() + budget;
        // Until none is left: a hand-off no owner took, or an actor whose lease lapsed meanwhile, adds a restart.
        let handed = async {
            loop {
                let handing = std::mem::take(&mut *self.handoff.lock());
                if handing.is_empty() {
                    break;
                }
                handing.join_all().await;
            }
        };
        let _ = tokio::time::timeout_at(deadline - budget * 5 / 8, handed).await;
        // Peers that poll discovery see the drain, and its reason, only if the record outlasts a poll: a leave
        // withdrawn sooner reads as a crash. Before the authority closes, so leases still held keep being renewed,
        // and within the hand-off's share of the budget.
        let shown = *self.withdraw_after.lock();
        tokio::time::sleep_until(shown.min(deadline - budget * 5 / 8)).await;
        if let Some(authority) = &self.ownership {
            // Actors the hand-off did not stop must not run on leases given up here or by the authority.
            self.leases.close_all_fences();
            // A release under way can take an operation_timeout: waiting it out must not cost the close its turn, which
            // gives up the rest at once where the authority can (a Consul session). One still under way goes on alone
            // and may land after the close, which gave that lease up already.
            let _ = tokio::time::timeout_at(deadline - budget * 9 / 16, self.release_all()).await;
            let _ = tokio::time::timeout_at(deadline - budget / 2, authority.close()).await;
        }
        self.stop_tasks();
        let withdrawn = tokio::time::timeout_at(deadline - budget / 4, self.withdraw()).await;
        let withdrawn = withdrawn.unwrap_or_else(|_| Err("unregister timed out".into()));
        self.engine.shutdown(deadline).await;
        withdrawn
    }

    fn stop_tasks(&self) {
        self.tasks.lock().drain(..).for_each(|task| task.abort());
        self.handoff.lock().abort_all();
    }

    fn close(&self) {
        self.engine.close();
        self.drain_state.send_replace(true);
        self.drain_progress.notify_waiters();
        self.stop_tasks();
        self.exits.lock().clear();
    }
}

impl Drop for Inner {
    fn drop(&mut self) {
        self.close();
    }
}

struct Extension(Arc<Inner>);

impl SystemExtension for Extension {
    fn name(&self) -> &str {
        "cluster"
    }

    fn leaving(&self, reason: &LeaveReason, budget: Duration) -> ExtensionFuture {
        let (inner, reason) = (self.0.clone(), format!("{reason:?}"));
        Box::pin(async move {
            timeout(budget, inner.begin_leaving(reason)).await.unwrap_or_else(|_| Err("announce timed out".into()))
        })
    }

    fn shutdown(&self, budget: Duration) -> ExtensionFuture {
        let inner = self.0.clone();
        Box::pin(async move { inner.finish_leaving(budget).await })
    }

    fn close(&self) {
        self.0.close();
    }
}

fn refused<M>(rejected: Reject<M>) -> Rejection {
    match rejected.reason {
        RejectReason::Full | RejectReason::WaiterLimit => Rejection::Full,
        RejectReason::TooLarge => Rejection::InvalidMessage,
        _ => Rejection::Stopped,
    }
}

/// Unregisters a published endpoint when its actor exits, without pinning a tokio task per actor.
struct UnregisterOnExit {
    engine: Arc<Engine>,
    lifecycle: LifecycleHandle,
    endpoint: u64,
    done: AtomicBool,
}

impl UnregisterOnExit {
    fn arm(self: Arc<Self>) {
        if self.done.load(Relaxed) {
            return;
        }
        let waker = std::task::Waker::from(self.clone());
        let mut cx = std::task::Context::from_waker(&waker);
        let mut join = self.lifecycle.join();
        if std::pin::Pin::new(&mut join).poll(&mut cx).is_ready() && !self.done.swap(true, Relaxed) {
            self.engine.unregister(self.endpoint);
        }
    }
}

impl std::task::Wake for UnregisterOnExit {
    fn wake(self: Arc<Self>) {
        self.arm();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.clone().arm();
    }
}

#[cfg(test)]
mod tests {
    use std::pin::pin;
    use std::task::Poll;

    use super::*;
    use crate::MemoryDiscovery;
    use crate::engine::tests::node;

    /// `protocol u64 | (endpoint u64 | schema u16 | lane u8)+`: the serving node's lane for each endpoint, and a lane
    /// byte this build does not know refuses the whole route.
    #[test]
    fn a_route_with_an_unknown_lane_byte_is_refused() {
        let route = |lanes: &[u8]| {
            let mut out = BytesMut::new();
            out.put_u64(3);
            for (i, lane) in lanes.iter().enumerate() {
                out.put_u64(17 + i as u64);
                out.put_u16(2 + i as u16);
                out.put_u8(*lane);
            }
            Route::decode(9, out.freeze())
        };
        let known = route(&[2, 1]).expect("lanes Bulk and Live");
        let target = |schema| known.target("b".into(), 3, schema).unwrap();
        assert_eq!((target(2).endpoint, target(2).lane), (17, Lane::Bulk));
        assert_eq!((target(3).endpoint, target(3).lane), (18, Lane::Live));
        assert!(route(&[1, 3]).is_none(), "lane 3");
        assert!(route(&[]).is_none(), "no endpoint");
        // A route from a build before the lane byte, 10 bytes an endpoint, of up to 10 schemas.
        for n in 1..=10u64 {
            let mut out = BytesMut::new();
            out.put_u64(3);
            for i in 0..n {
                out.put_u64(17 + i);
                out.put_u16(2);
            }
            assert!(Route::decode(9, out.freeze()).is_none(), "{n} endpoints without lanes");
        }
    }

    /// A lookup the old boot answered, back after the view took b's new boot and cleared the routes, is not cached:
    /// the next one asks the new boot rather than send its callers to the old one for `route_ttl`.
    #[tokio::test]
    async fn a_lookup_the_replaced_boot_answered_is_not_cached() {
        let discovery = MemoryDiscovery::new();
        let (old_system, old) = node("b", discovery.clone()).await;
        // A later millisecond: an incarnation is `unix millis << 64 | random`.
        tokio::time::sleep(Duration::from_millis(2)).await;
        let (new_system, new) = node("b", MemoryDiscovery::new()).await;
        for b in [&old, &new] {
            b.serve("svc", 7, 1, |_, _, _| Ok(())).unwrap();
        }
        let (a_system, a) = node("a", discovery.clone()).await;
        let b: Arc<str> = "b".into();
        // The link up, so that the lookup's first poll sends it.
        assert_eq!(a.0.engine.incarnation_of(&b).await.unwrap(), old.record().incarnation);

        let mut lookup = pin!(a.0.route_on(&b, "svc", 7, 1));
        // Polled until the old boot's answer is in, and not after.
        loop {
            std::future::poll_fn(|cx| {
                assert!(lookup.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            tokio::time::sleep(Duration::from_millis(10)).await;
            if a.0.engine.stats().peers.iter().all(|peer| peer.pending == 0) {
                break;
            }
        }
        discovery.register(&new.record()).await.unwrap();
        a.0.refresh().await;
        assert_eq!(a.0.engine.membership.view().get("b").unwrap().record.incarnation, new.record().incarnation);
        assert_eq!(lookup.await.unwrap().incarnation, old.record().incarnation);
        // The link to the old boot closes, and the new boot's is dialled.
        tokio::time::sleep(Duration::from_millis(50)).await;
        let again = a.0.route_on(&b, "svc", 7, 1).await.unwrap();
        assert_eq!(again.incarnation, new.record().incarnation, "a route to the old boot was cached");

        for system in [a_system, old_system, new_system] {
            system.shutdown().await.unwrap();
        }
    }
}
