//! One node of a stream tree, as a state machine: a hub, a history ring, the branches it
//! feeds downstream and the parents it pulls from. No sockets, no clock, no tasks; the
//! driver moves the messages and says what time it is.
//!
//! Every hop keeps the origin's generation and sequence numbers, so any parent can continue
//! any child: a switch subscribes to the new parent after the child's position while the old
//! one still feeds it, and the hub drops the overlap by position. A child never sees a
//! duplicate or a gap, only an explicit reset when nobody holds the history it needs.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::ops::Bound::{Excluded, Unbounded};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axon::{IdHash, Lane};
use bytes::Bytes;

#[cfg(test)]
use crate::disk::FileOp;
use crate::disk::{
    Asked, DiskRead, DiskStats, DiskStore, DiskWritePlan, Files, ReadError, Resume, Retention, SegmentRead,
    StreamDiskInfo,
};
use crate::hub::*;
use crate::recovery::*;
use crate::wire;

pub const STATUSES: [&str; 8] = [
    "ok",
    "forbidden",
    "unknown_stream",
    "history_unavailable",
    "generation_mismatch",
    "unavailable",
    "limit_exceeded",
    "loop",
];

/// Where a node pulls from, most preferred first: one list, or one per namespace with `default` for the rest.
#[derive(Clone, Copy)]
pub struct Parents<'a> {
    pub default: &'a [PeerId],
    pub by_namespace: &'a BTreeMap<String, Vec<PeerId>>,
}

static NO_NAMESPACES: BTreeMap<String, Vec<PeerId>> = BTreeMap::new();

impl<'a, T: AsRef<[PeerId]> + ?Sized> From<&'a T> for Parents<'a> {
    fn from(default: &'a T) -> Self {
        Self { default: default.as_ref(), by_namespace: &NO_NAMESPACES }
    }
}

impl Parents<'_> {
    fn for_key(&self, key: &StreamKey) -> &[PeerId] {
        self.by_namespace.get(key.namespace()).map_or(self.default, Vec::as_slice)
    }

    /// Every parent once, in order of first mention.
    fn all(&self) -> Vec<PeerId> {
        let mut all: Vec<PeerId> = Vec::new();
        for peer in self.default.iter().chain(self.by_namespace.values().flatten()) {
            if !all.contains(peer) {
                all.push(peer.clone());
            }
        }
        all
    }
}

/// Whether a parent serves a wanted key, or why not. Indexes [`STATUSES`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Status {
    Ok,
    Forbidden,
    UnknownStream,
    HistoryUnavailable,
    GenerationMismatch,
    /// The parent has lost its own upstream.
    Unavailable,
    LimitExceeded,
    /// Never sent: what a child makes of an answer whose path names the child, or is [`MAX_PATH`] long.
    Loop,
}

/// The most nodes between an origin and a child, which bounds the depth of a tree.
pub const MAX_PATH: usize = 32;

/// Maximum push items held per link while waiting for its path and origin authorization to arrive.
const MAX_HELD_ITEMS: usize = 64;

/// Parameters for [`StreamNode::open_stream_continuing`](crate::StreamNode::open_stream_continuing)
/// and [`RelayCore::open_stream_continuing`], opening an origin stream that continues an existing
/// sequence domain at `next_seq` under a monotonic `origin_epoch`.
#[derive(Clone, Debug)]
pub struct OpenContinuing {
    pub generation: u64,
    pub origin_epoch: u64,
    pub seed_batches: Vec<SequencedBatch>,
    pub next_seq: u64,
    pub policy: DeliveryPolicy,
}

impl OpenContinuing {
    /// Creates parameters for opening a continuing origin stream with no initial seed batches.
    pub fn new(generation: u64, origin_epoch: u64, next_seq: u64, policy: DeliveryPolicy) -> Self {
        Self { generation, origin_epoch, seed_batches: Vec::new(), next_seq, policy }
    }

    /// Attaches contiguous seed batches ending at `next_seq - 1`.
    pub fn with_seed_batches(mut self, seed_batches: Vec<SequencedBatch>) -> Self {
        self.seed_batches = seed_batches;
        self
    }
}

/// A parent's answer for one wanted key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Answer {
    pub status: Status,
    /// The nodes the stream crosses, from its origin (when `origin` is true) to the parent. Empty unless `status` is `Ok`.
    pub path: Vec<Arc<str>>,
    /// True when `path[0]` is a known origin of the stream (local origin or propagated from an `origin: true` path).
    pub origin: bool,
    /// Monotonic fencing epoch of the origin (`0` for streams opened with `open_stream*`).
    pub origin_epoch: u64,
}

impl From<Status> for Answer {
    fn from(status: Status) -> Self {
        Self { status, path: Vec::new(), origin: false, origin_epoch: 0 }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Want {
    pub key: StreamKey,
    /// Names one branch: a new epoch asks the parent to start over from `start`.
    pub epoch: u32,
    /// `Live`, `After` or `First`. Only read when the parent creates the branch.
    pub start: StartPosition,
    /// The branch also carries the stream's state: an [`Item::Snapshot`] behind every record it covers.
    pub snapshot: bool,
}

/// A change to what a child wants from one parent. With neither wants nor drops it only checks `base`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Interest {
    pub revision: u64,
    /// The last revision the child knows this parent applied, 0 when the parent holds nothing for it.
    /// A parent at another revision answers `OutOfSync` and the child sends the whole set again.
    pub base: u64,
    /// `wants` is everything the child wants among the keys in `(from, to]`, `None` being open:
    /// the parent drops what else it holds there. `base` is not checked when `from` is `None`.
    pub whole: Option<(Option<StreamKey>, Option<StreamKey>)>,
    pub wants: Vec<Want>,
    pub drops: Vec<StreamKey>,
}

/// What came back for an [`Interest`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Reply {
    /// One per want, in order.
    Answers(Vec<Answer>),
    OutOfSync,
    Failed,
}

impl From<Result<Vec<Answer>, StreamError>> for Reply {
    fn from(result: Result<Vec<Answer>, StreamError>) -> Self {
        match result {
            Ok(answers) => Self::Answers(answers),
            Err(StreamError::OutOfSync) => Self::OutOfSync,
            Err(_) => Self::Failed,
        }
    }
}

impl From<Option<Vec<Answer>>> for Reply {
    fn from(answers: Option<Vec<Answer>>) -> Self {
        answers.map_or(Self::Failed, Self::Answers)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Item {
    /// Where the branch starts, once the parent knows its own position.
    Ready(Cursor),
    Batch(SequencedBatch),
    CaughtUp,
    Reset(ResetReason),
    End(EndReason),
    /// The nodes the stream now crosses down to the parent, whether `path[0]` is a known origin,
    /// and the origin's fencing epoch, as in an [`Answer`].
    Path {
        path: Vec<Arc<str>>,
        origin: bool,
        origin_epoch: u64,
    },
    Snapshot(Snapshot),
}

/// Safe to deliver more than once: batches are deduplicated by position.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Push {
    pub items: Vec<(StreamKey, u32, Item)>,
}

/// One push to a downstream node: its channel, its number on the channel from 1, and the go-backs of the channel
/// before it went out, so an answer to a push sent before a go-back does not go back again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PushId {
    pub channel: u64,
    pub seq: u64,
    pub(crate) round: u64,
}

/// What a child answers a push.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PushAnswer {
    /// The push was the next of its channel and was applied: `applied` is its seq. `unwanted` indexes its items whose
    /// branch the child no longer wants.
    Applied { applied: u64, unwanted: Vec<u16> },
    /// Not applied: the child had it already, or lacks one before it. `applied` is the last it applied.
    Skipped { applied: u64 },
    /// The push is of a parent boot or channel the child no longer follows, or of a channel it never followed.
    Retired,
}

/// The reasons a child does not apply a push, by [`RelayStats::push_skipped`].
pub const PUSH_SKIPPED: [&str; 3] = ["duplicate", "gap", "retired"];
const DUPLICATE: usize = 0;
const GAP: usize = 1;
const RETIRED: usize = 2;

/// The most pushes in flight on one channel.
pub const MAX_PUSHES_IN_FLIGHT: usize = 64;

/// Calls every channel's pushes past its first may hold at once: a quarter of a cluster's default `max_pending`.
pub const PUSH_SLOTS: usize = 1024;

/// The earlier boots of one parent a child keeps, so their late pushes are refused.
const MAX_RETIRED: usize = 4;

/// Delivery-rate samples one channel keeps.
const MAX_RATES: usize = 64;

/// The keys of one on-demand namespace that wait for their open at once, where its `NamespaceLimits` name none.
const PARKED_KEYS: usize = 1024;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Wake {
    Local(u64),
    /// The downstream node has events to push on the lane. Given once, and again only after
    /// [`next_push`](RelayCore::next_push) for the node and lane has returned `None`: ask until it does.
    Peer(Arc<str>, Lane),
    Reconcile,
    /// The namespace's [`Demand`] changes wait to be taken, where none did.
    Demand(String),
}

/// A change in whether anything wants a key of an on-demand namespace ([`CoreConfig::on_demand`]): its followers on this
/// node and under it. For one key they alternate, from `Wanted`, except that a key closed while it is wanted is told
/// `Wanted` again.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Demand {
    /// Something wants the key, where nothing did.
    Wanted(StreamKey),
    /// Nothing has wanted the key for its namespace's linger.
    Unwanted(StreamKey),
}

/// Whether a key of an on-demand namespace is this node's to open: `false` answers a want for it `UnknownStream` while
/// it is not open here, as a node without the namespace on demand would, and tells the application nothing of it. Asked
/// again before each [`Demand::Wanted`] and at [`RelayCore::reclaim`], so its answer may change. It runs under the
/// node's lock, so it decides at once and calls nothing on the node.
pub type Claim = Arc<dyn Fn(&StreamKey) -> bool + Send + Sync>;

/// How long a pulled key waits on its parents. Per key, so per namespace: a namespace whose origins are far away waits
/// longer than one beside them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RelayTimings {
    /// After this long without a parent, the key's downstream branches end with `UpstreamLost` and its followers are
    /// told `OriginLost`. A key whose every parent refuses its position waits this long after the newest appeared.
    pub upstream_timeout: Duration,
    /// How long a better parent must stay available before a key moves back to it.
    pub hold_down: Duration,
}

impl Default for RelayTimings {
    fn default() -> Self {
        Self { upstream_timeout: Duration::from_secs(3), hold_down: Duration::from_secs(10) }
    }
}

#[derive(Clone, Debug)]
pub struct CoreConfig {
    pub hub: HubLimits,
    pub store: MemoryLimits,
    /// Smaller or larger history rings for some namespaces: with many streams, the rings are the memory.
    /// A ring smaller than a batch keeps the batch's tail.
    pub rings: Vec<RingLimits>,
    /// Limits of some namespaces. This core holds their subscriptions and ring bytes; a `StreamNode` holds the rest
    /// through its `quotas`.
    pub namespaces: BTreeMap<String, NamespaceLimits>,
    /// Queue bounds of each downstream branch.
    pub branch: BranchLimits,
    /// Per-namespace downstream branch queue bounds overriding [`branch`](Self::branch).
    pub branch_by_namespace: BTreeMap<String, BranchLimits>,
    /// Namespaces for which relays maintain a bounded local `MemoryState` cache so downstream
    /// `SnapshotThenLive` subscribers are served locally without crossing upstream to the origin.
    pub cache_compacted: BTreeMap<String, CompactLimits>,
    /// Whether this node pulls streams it does not originate from a parent, in every namespace without its own answer
    /// in `relay_by_namespace`. A `StreamNode` sets both from its tiers.
    pub relay: bool,
    /// Namespaces that differ from `relay`: `false` for one this node has nowhere to pull from, whose unknown streams
    /// are refused `UnknownStream` instead of waiting on a parent that cannot come; `true` for one with parents of its
    /// own on a node that otherwise only originates.
    pub relay_by_namespace: BTreeMap<String, bool>,
    /// The timings of every namespace without its own in `timings_by_namespace`.
    pub timings: RelayTimings,
    pub timings_by_namespace: BTreeMap<String, RelayTimings>,
    /// How long an upstream interest outlives its last listener.
    pub linger: Duration,
    /// Namespaces whose keys this node opens when they are wanted, each with how long a key stays wanted after its last
    /// follower: a want for a key not open here waits for the open instead of being refused `UnknownStream`, and
    /// [`take_demand`](RelayCore::take_demand) says which keys to open and which to close.
    /// `NamespaceLimits::parked_keys` caps the keys of each that wait at once.
    pub on_demand: BTreeMap<String, Duration>,
    /// How long a parent that refused a stream is left alone; doubles per refusal, up to 32 times this.
    pub retry_refused: Duration,
    pub retry_failed: Duration,
    /// How often a parent with nothing to be told is asked whether it still holds this node's set.
    pub refresh: Duration,
    /// How often the whole wanted set is sent again, which repairs whatever the two sides disagree on.
    pub resync: Duration,
    /// The most wants and drops in one interest; a larger change goes out in several.
    pub max_keys_per_interest: usize,
    /// The largest encoded push. It must fit the smallest `max_frame` of the sessions it crosses
    /// and hold the largest batch the hub admits.
    pub max_push_bytes: usize,
    /// The most batches in one push; a branch must hold this many events. A push also carries at most
    /// `hub.max_batch_records` records of each stream. The child hands each push to its subscribers at once: the
    /// default `BranchLimits` hold what the default config has in flight of one stream.
    pub max_push_items: usize,
    /// The most bytes in flight to one child: its window grows from `2 × max_push_bytes` to three times its delivery
    /// rate times the round trip, up to this. At least `max_push_bytes`.
    pub max_push_window: usize,
    /// The most bytes in flight to every child together, past each one's first push, shared fairly between the busy
    /// ones. At least `max_push_window`.
    pub max_push_inflight: usize,
    /// A channel whose round trip is at least this long sends what is published at once, up to its window, even while
    /// a push that took all there was is in flight. Below it, or with `None` (the default), what is published then
    /// waits for that push's answer and goes in one push (Nagle's rule, spec/push-window.md §2.4): fewer calls, but at
    /// most one push per round trip, so on a long link with loss a record can wait several round trips. Past it, a call
    /// per publish while pushes are in flight: `scale streams 50000` with every child far took 4.59 cores against 3.85
    /// and 67 k pushes a second against 22 k (crates/axon/guide/benchmarks.md, No push delay at scale).
    pub no_delay_rtt: Option<Duration>,
    /// The lane each namespace's pushes go on, `Live` for a namespace not named: a channel, its window and its pushes
    /// are per child and lane, and a push carries the namespaces of one lane only.
    pub lanes: BTreeMap<String, Lane>,
    /// The largest encoded interest, where under `max_push_bytes`: `StreamNode::start` makes it Control's `max_frame`.
    /// It must hold three of the largest wants.
    pub max_interest_bytes: usize,
}

impl Default for CoreConfig {
    fn default() -> Self {
        Self {
            hub: HubLimits { max_batch_bytes: 512 << 10, ..Default::default() },
            store: MemoryLimits { max_streams: 4096, ..Default::default() },
            rings: Vec::new(),
            namespaces: BTreeMap::new(),
            branch: BranchLimits::BRANCH,
            branch_by_namespace: BTreeMap::new(),
            cache_compacted: BTreeMap::new(),
            relay: true,
            relay_by_namespace: BTreeMap::new(),
            timings: RelayTimings::default(),
            timings_by_namespace: BTreeMap::new(),
            linger: Duration::from_secs(5),
            on_demand: BTreeMap::new(),
            retry_refused: Duration::from_secs(2),
            retry_failed: Duration::from_millis(500),
            refresh: Duration::from_secs(2),
            resync: Duration::from_secs(60),
            max_keys_per_interest: 4096,
            max_push_bytes: (1 << 20) - 64,
            max_push_items: 1024,
            max_push_window: 64 << 20,
            max_push_inflight: 256 << 20,
            no_delay_rtt: None,
            lanes: BTreeMap::new(),
            max_interest_bytes: usize::MAX,
        }
    }
}

impl CoreConfig {
    /// Whether this node pulls the streams of `key`'s namespace that it does not originate.
    #[inline]
    fn relays(&self, key: &StreamKey) -> bool {
        if self.relay_by_namespace.is_empty() {
            return self.relay;
        }
        self.relay_by_namespace.get(key.namespace()).copied().unwrap_or(self.relay)
    }

    #[inline]
    fn timings(&self, key: &StreamKey) -> RelayTimings {
        if self.timings_by_namespace.is_empty() {
            return self.timings;
        }
        self.timings_by_namespace.get(key.namespace()).copied().unwrap_or(self.timings)
    }

    /// The lane of `key`'s pushes.
    #[inline]
    pub fn lane(&self, key: &StreamKey) -> Lane {
        if self.lanes.is_empty() {
            return Lane::Live;
        }
        self.lanes.get(key.namespace()).copied().unwrap_or(Lane::Live)
    }

    /// The downstream branch queue limits for `key`.
    #[inline]
    pub fn branch_for(&self, key: &StreamKey) -> BranchLimits {
        if self.branch_by_namespace.is_empty() {
            return self.branch;
        }
        self.branch_by_namespace.get(key.namespace()).copied().unwrap_or(self.branch)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub struct ParentStats {
    pub node: String,
    pub keys: usize,
    pub joining: usize,
}

/// One child's channel on one lane.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub struct DownstreamStats {
    pub node: String,
    pub lane: Lane,
    /// Of this lane's namespaces.
    pub branches: usize,
    /// Queued for this node across its branches of this lane, past what is in flight.
    pub queued_bytes: usize,
    /// Record payload pushed to this node since it last joined.
    pub pushed_bytes: u64,
    pub pushed_records: u64,
    /// The channel its pushes go out on, from 1 for each boot of this node.
    pub channel: u64,
    /// The bytes it may have in flight, as last worked out.
    pub window_bytes: usize,
    pub inflight_bytes: usize,
    pub inflight_pushes: usize,
    /// The round trip to it the driver last gave.
    pub round_trip_us: Option<u64>,
    /// Bytes a second, the largest recent sample.
    pub delivery_rate: u64,
    /// Pushes sent to it again after a failure or a gap.
    pub resent: u64,
    /// Pushes no session admitted, put back to go again alone.
    pub unsent: u64,
}

/// One stream on one node, for tooling. Never sampled: ask for it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub struct StreamInfo {
    pub namespace: String,
    pub name: String,
    /// `None` until a pulled stream learns its position.
    pub generation: Option<u64>,
    pub sequence: Option<u64>,
    pub origin: bool,
    pub parent: Option<String>,
    pub joining: Option<String>,
    /// The nodes the stream crosses to reach this one, origin first. Empty until the parent has answered.
    pub path: Vec<String>,
    /// Parents left alone for now, each with its answer: `relay-1 answered loop`.
    pub refused: Vec<String>,
    pub local_subscribers: usize,
    pub downstream_branches: usize,
}

/// Something that happened to a pulled stream or a downstream node.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub struct RelayEvent {
    pub time_ms: u64,
    /// One of parent_chosen, parent_lost, parent_restored, switched, refused, reset, orphaned, downstream_expired.
    pub kind: &'static str,
    /// Empty for an event about a node rather than a stream.
    pub stream: String,
    pub detail: String,
}

const MAX_EVENTS: usize = 256;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub struct RelayStats {
    pub hub: HubStats,
    /// Streams this node publishes.
    pub originated: usize,
    /// Streams pulled from a parent.
    pub feeds: usize,
    /// Pulled streams with no parent right now.
    pub orphaned: usize,
    pub parents: Vec<ParentStats>,
    pub downstream: Vec<DownstreamStats>,
    /// A parent went away under a stream.
    pub parents_lost: u64,
    /// A stream finished moving to a better parent.
    pub switches: u64,
    pub interests_sent: u64,
    pub interests_failed: u64,
    /// Wants and drops sent in those interests.
    pub interest_keys: u64,
    /// A parent did not hold the revision a change was built on, so the whole set went out again.
    pub resyncs: u64,
    /// Record payload held in this node's history rings and compacted streams' state.
    pub retained_bytes: usize,
    /// By [`STATUSES`].
    pub refusals: [u64; 8],
    pub pushes_in: u64,
    pub pushes_out: u64,
    pub push_bytes_in: u64,
    pub push_bytes_out: u64,
    pub unwanted_items: u64,
    /// Pushes sent again after a failure or a gap.
    pub push_resent: u64,
    /// Pushes no session admitted, put back to go again alone.
    pub push_unsent: u64,
    /// Pushes this node, as a child, did not apply, by [`PUSH_SKIPPED`].
    pub push_skipped: [u64; 3],
    /// Times a channel had to wait for the node-wide cap, `max_push_inflight` or [`PUSH_SLOTS`].
    pub push_capped: u64,
    /// A pulled stream broke continuity for its local subscribers.
    pub local_resets: u64,
    /// The history this node keeps on disk for the streams it originates, with a `StreamNodeConfig::disk`.
    pub disk: Option<DiskStats>,
    pub downstream_expired: u64,
    /// Per-namespace stream gauges and cumulative counters in namespace order.
    #[cfg_attr(feature = "serde", serde(default, skip_serializing_if = "Vec::is_empty"))]
    pub namespaces: Vec<NamespaceStats>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Link {
    peer: PeerId,
    epoch: u32,
}

impl Link {
    #[inline]
    fn matches(&self, peer: &PeerId, epoch: u32) -> bool {
        self.epoch == epoch && self.peer == *peer
    }
}

struct Refusal {
    until: Instant,
    status: Status,
    /// The doublings of `retry_refused` the next refusal waits.
    strikes: u32,
    /// The position refused.
    at: Option<Cursor>,
}

/// `(epoch, upstream_path, origin_known, origin_epoch)` for a live link of a [`Feed`].
type FeedPath = (u32, Arc<[Arc<str>]>, bool, u64);
type PathInfoRef<'a> = (&'a Arc<[Arc<str>]>, bool, u64);
type OwnedPathInfo = (Arc<[Arc<str>]>, bool, u64);

#[derive(Default)]
struct Feed {
    current: Option<Link>,
    /// A better parent catching up while `current` still feeds the stream.
    joining: Option<Link>,
    refused: Vec<(PeerId, Refusal)>,
    idle_since: Option<Instant>,
    orphaned_since: Option<Instant>,
    orphan_told: bool,
    /// The followers were told the origin is lost, and no parent has fed the key since.
    lost_told: bool,
    /// When the membership last changed, until a parent refuses the key as unavailable or unknown.
    view_changed: Option<Instant>,
    /// The position this node held when a parent that lacks the key was first among the refusals that leave it with
    /// no parent for that position, and when. A reset, a close here or a parent that catches this node up clears it.
    lacked: Option<(Option<Cursor>, Instant)>,
    /// The earliest of `wants`, which the parents are asked from while this node has no position for the stream.
    wanted_from: StartPosition,
    /// The start each subscription and branch on this node asked for, by id, while it had no position.
    wants: BTreeMap<u64, StartPosition>,
    /// A start asked on top of `wanted_from`, a best effort: `After` the position the stream closed at here, so a
    /// reopen of its generation goes on from it, then `First`, so a new generation is taken from its record 1. A
    /// parent that cannot give one moves it to the next.
    first: Option<StartPosition>,
    /// This node gave up the key's history after taking a generation: a newer one is taken from its record 1 too.
    gave_up: bool,
    /// The newest generation this node took up. A parent that shows an older one is behind the origin.
    generation: u64,
    /// The fence: the highest origin epoch a parent in `shown` shows. A parent behind it is refused.
    origin_epoch: u64,
    /// Last reported origin epoch per candidate peer, used to prefer higher-epoch parents and fence stale ones.
    peer_epochs: Vec<(PeerId, u64)>,
    /// The origin epoch each parent last showed in a path from an origin, while it is a candidate and holds the key.
    shown: Vec<(PeerId, u64)>,
    /// The path, origin flag, and origin epoch each live link's parent last gave, by link epoch (at most two live links).
    paths: Vec<FeedPath>,
    /// The last path a parent gave from the stream's source, origin first. A path from a node on it past the source,
    /// as a relay that lost its own parent gives, does not replace it.
    source: Arc<[Arc<str>]>,
    /// The upstream path, origin flag, and origin epoch the children were last told.
    told: (Arc<[Arc<str>]>, bool, u64),
    /// Initial push items held per link epoch while waiting for that link's path and origin authorization.
    held: Vec<(u32, VecDeque<Item>)>,
    /// Something on this node waits for the state: each new branch asks for it until one arrives.
    wants_snapshot: bool,
}

impl Feed {
    /// The path the current parent last gave, origin first.
    #[inline]
    fn upstream(&self) -> &[Arc<str>] {
        let Some(current) = &self.current else { return &[] };
        self.paths.iter().find(|(e, _, _, _)| *e == current.epoch).map_or(&[], |(_, path, _, _)| path)
    }

    #[inline]
    fn upstream_origin(&self) -> bool {
        let Some(current) = &self.current else { return false };
        self.paths.iter().find(|(e, _, _, _)| *e == current.epoch).is_some_and(|(_, _, origin, _)| *origin)
    }

    #[inline]
    fn upstream_origin_epoch(&self) -> u64 {
        let Some(current) = &self.current else { return self.origin_epoch };
        self.paths.iter().find(|(e, _, _, _)| *e == current.epoch).map_or(self.origin_epoch, |(_, _, _, oe)| *oe)
    }

    #[inline]
    fn upstream_info(&self) -> Option<PathInfoRef<'_>> {
        let current = self.current.as_ref()?;
        self.paths.iter().find(|(e, _, _, _)| *e == current.epoch).map(|(_, path, origin, oe)| (path, *origin, *oe))
    }

    #[inline]
    fn path_info(&self, epoch: u32) -> Option<PathInfoRef<'_>> {
        self.paths.iter().find(|(e, _, _, _)| *e == epoch).map(|(_, path, origin, oe)| (path, *origin, *oe))
    }

    #[inline]
    fn peer_epoch(&self, peer: &PeerId) -> Option<u64> {
        self.peer_epochs.iter().find(|(p, _)| p == peer).map(|(_, e)| *e)
    }

    fn set_peer_epoch(&mut self, peer: &PeerId, origin_epoch: u64) {
        if let Some((_, existing)) = self.peer_epochs.iter_mut().find(|(p, _)| p == peer) {
            *existing = origin_epoch;
        } else {
            self.peer_epochs.push((peer.clone(), origin_epoch));
        }
    }

    /// Sets the epoch `peer` shows: `Some` from a path that reaches an origin, `None` once it shows none. An epoch fences
    /// only while a parent that holds the key shows it.
    fn show(&mut self, peer: &PeerId, epoch: Option<u64>, now: Instant) {
        match (self.shown.iter().position(|(p, _)| p == peer), epoch) {
            (Some(i), Some(epoch)) => self.shown[i].1 = epoch,
            (Some(i), None) => drop(self.shown.swap_remove(i)),
            (None, Some(epoch)) if epoch > 0 => self.shown.push((peer.clone(), epoch)),
            (None, _) => return,
        }
        self.refence(now);
    }

    /// Sets the fence to the highest epoch a parent shows. Where it falls, the parents refused as behind it are asked
    /// again at once.
    fn refence(&mut self, now: Instant) {
        let fence = self.shown.iter().map(|(_, e)| *e).max().unwrap_or(0);
        if fence < self.origin_epoch {
            for (_, r) in &mut self.refused {
                if r.status == Status::GenerationMismatch {
                    r.until = r.until.min(now);
                }
            }
        }
        self.origin_epoch = fence;
    }

    #[inline]
    fn links(&self) -> impl Iterator<Item = &Link> {
        self.current.iter().chain(&self.joining)
    }

    #[inline]
    fn refused_get(&self, peer: &PeerId) -> Option<&Refusal> {
        self.refused.iter().find(|(p, _)| p == peer).map(|(_, r)| r)
    }

    fn refused_insert(&mut self, peer: PeerId, refusal: Refusal) -> Option<Refusal> {
        if let Some((_, existing)) = self.refused.iter_mut().find(|(p, _)| *p == peer) {
            return Some(std::mem::replace(existing, refusal));
        }
        self.refused.push((peer, refusal));
        None
    }

    fn refused_remove(&mut self, peer: &PeerId) {
        if let Some(pos) = self.refused.iter().position(|(p, _)| p == peer) {
            self.refused.swap_remove(pos);
        }
    }

    fn set_path(&mut self, epoch: u32, path: Arc<[Arc<str>]>, origin: bool, origin_epoch: u64) {
        if let Some((_, existing_path, existing_origin, existing_oe)) =
            self.paths.iter_mut().find(|(e, _, _, _)| *e == epoch)
        {
            *existing_path = path;
            *existing_origin = origin;
            *existing_oe = origin_epoch;
        } else {
            self.paths.push((epoch, path, origin, origin_epoch));
        }
    }

    fn take_path(&mut self, epoch: u32) -> Option<OwnedPathInfo> {
        let pos = self.paths.iter().position(|(e, _, _, _)| *e == epoch)?;
        let (_, path, origin, oe) = self.paths.swap_remove(pos);
        Some((path, origin, oe))
    }

    fn push_held(&mut self, epoch: u32, item: Item) -> bool {
        if let Some((_, queue)) = self.held.iter_mut().find(|(e, _)| *e == epoch) {
            if queue.len() >= MAX_HELD_ITEMS {
                return false;
            }
            queue.push_back(item);
            return true;
        }
        let mut queue = VecDeque::with_capacity(4);
        queue.push_back(item);
        self.held.push((epoch, queue));
        true
    }

    fn take_held(&mut self, epoch: u32) -> Option<VecDeque<Item>> {
        let pos = self.held.iter().position(|(e, _)| *e == epoch)?;
        Some(self.held.swap_remove(pos).1)
    }

    fn retain_live(&mut self) {
        let cur = self.current.as_ref().map(|l| l.epoch);
        let join = self.joining.as_ref().map(|l| l.epoch);
        let live = |e: u32| cur == Some(e) || join == Some(e);
        self.paths.retain(|(e, _, _, _)| live(*e));
        self.held.retain(|(e, _)| live(*e));
    }
}

/// The path, origin flag, and origin epoch a child of this node is told: the one this node pulls over, then this node.
/// When `feed` is `None`, this node originates the stream so `origin` is true and `local_epoch` is used.
fn path_through(feed: Option<&Feed>, me: &Arc<str>, local_epoch: u64) -> (Vec<Arc<str>>, bool, u64) {
    let (up, origin, oe) = match feed {
        None => (&[][..], true, local_epoch),
        Some(f) => (f.upstream(), f.upstream_origin(), f.upstream_origin_epoch()),
    };
    let mut out = Vec::with_capacity(up.len() + 1);
    out.extend(up.iter().cloned());
    out.push(me.clone());
    (out, origin, oe)
}

/// O(1) deduplicating set of dirty keys, sorted once when drained in `reconcile`.
#[derive(Default)]
struct DirtySet {
    set: HashSet<StreamKey, IdHash>,
    list: Vec<StreamKey>,
}

impl DirtySet {
    #[inline]
    fn insert(&mut self, key: StreamKey) -> bool {
        if self.set.insert(key.clone()) {
            self.list.push(key);
            true
        } else {
            false
        }
    }

    fn extend(&mut self, keys: impl IntoIterator<Item = StreamKey>) {
        for key in keys {
            self.insert(key);
        }
    }

    fn take_sorted(&mut self) -> Vec<StreamKey> {
        if self.list.is_empty() {
            return Vec::new();
        }
        self.set.clear();
        let mut out = std::mem::take(&mut self.list);
        if out.len() > 1 {
            out.sort_unstable();
        }
        out
    }
}

/// Coalesced level-triggered wake notifications, emitted in deterministic first-seen order.
#[derive(Default)]
struct Wakes {
    reconcile: bool,
    local_base: u64,
    local_bits: Vec<u64>,
    local_overflow: HashSet<u64, IdHash>,
    local_order: Vec<u64>,
    peers: Vec<(Arc<str>, Lane)>,
    demand: BTreeSet<String>,
}

impl Wakes {
    const LOCAL_BITS_MAX: u64 = 65_536;

    #[inline]
    fn reconcile(&mut self) {
        self.reconcile = true;
    }

    #[inline]
    fn local(&mut self, id: u64) {
        if self.local_order.is_empty() && (id < self.local_base || id - self.local_base >= Self::LOCAL_BITS_MAX) {
            self.local_base =
                if id < Self::LOCAL_BITS_MAX { 0 } else { (id & !63).saturating_sub(Self::LOCAL_BITS_MAX / 2) };
            self.local_bits.clear();
        }
        if id >= self.local_base {
            let off = id - self.local_base;
            if off < Self::LOCAL_BITS_MAX {
                let word = (off >> 6) as usize;
                let mask = 1u64 << (off & 63);
                if word >= self.local_bits.len() {
                    self.local_bits.resize(word + 1, 0);
                }
                if (self.local_bits[word] & mask) == 0 {
                    self.local_bits[word] |= mask;
                    self.local_order.push(id);
                }
                return;
            }
        }
        if self.local_overflow.insert(id) {
            self.local_order.push(id);
        }
    }

    #[inline]
    fn peer(&mut self, node: &Arc<str>, lane: Lane) {
        if !self.peers.iter().any(|(n, l)| *l == lane && (Arc::ptr_eq(n, node) || n == node)) {
            self.peers.push((node.clone(), lane));
        }
    }

    fn demand(&mut self, namespace: &str) {
        if !self.demand.contains(namespace) {
            self.demand.insert(namespace.to_owned());
        }
    }

    #[inline]
    fn is_empty(&self) -> bool {
        !self.reconcile && self.local_order.is_empty() && self.peers.is_empty() && self.demand.is_empty()
    }

    /// Zero-allocation fast path when only `1..=8` local wakes are pending.
    /// Returns `Some(count)` if handled in `out`, or `None` if empty or non-local/larger wakes exist.
    #[inline]
    fn take_local_only_small(&mut self, out: &mut [u64; 8]) -> Option<usize> {
        let n = self.local_order.len();
        if n == 0 || n > out.len() || self.reconcile || !self.peers.is_empty() || !self.demand.is_empty() {
            return None;
        }
        for (i, id) in self.local_order.drain(..).enumerate() {
            out[i] = id;
            if id >= self.local_base {
                let off = id - self.local_base;
                if off < Self::LOCAL_BITS_MAX {
                    let word = (off >> 6) as usize;
                    if word < self.local_bits.len() {
                        self.local_bits[word] &= !(1u64 << (off & 63));
                    }
                    continue;
                }
            }
            if !self.local_overflow.is_empty() {
                self.local_overflow.remove(&id);
            }
        }
        Some(n)
    }

    /// Splits pending wakes into a stack buffer of local subscription ids (overflowing into `local_extra`
    /// only if more than `local_buf.len()` are pending) and non-local wakes appended to `others`.
    fn take_split(&mut self, local_buf: &mut [u64], local_extra: &mut Vec<u64>, others: &mut Vec<Wake>) -> usize {
        let mut inline = 0usize;
        for id in self.local_order.drain(..) {
            if inline < local_buf.len() {
                local_buf[inline] = id;
                inline += 1;
            } else {
                local_extra.push(id);
            }
        }
        if !self.local_bits.is_empty() {
            self.local_bits.fill(0);
        }
        if !self.local_overflow.is_empty() {
            self.local_overflow.clear();
        }
        for (node, lane) in self.peers.drain(..) {
            others.push(Wake::Peer(node, lane));
        }
        if std::mem::take(&mut self.reconcile) {
            others.push(Wake::Reconcile);
        }
        for ns in std::mem::take(&mut self.demand) {
            others.push(Wake::Demand(ns));
        }
        inline
    }

    fn take(&mut self) -> Vec<Wake> {
        let cap = usize::from(self.reconcile) + self.local_order.len() + self.peers.len() + self.demand.len();
        if cap == 0 {
            return Vec::new();
        }
        let mut out = Vec::with_capacity(cap);
        for id in self.local_order.drain(..) {
            out.push(Wake::Local(id));
        }
        if !self.local_bits.is_empty() {
            self.local_bits.fill(0);
        }
        if !self.local_overflow.is_empty() {
            self.local_overflow.clear();
        }
        for (node, lane) in self.peers.drain(..) {
            out.push(Wake::Peer(node, lane));
        }
        if std::mem::take(&mut self.reconcile) {
            out.push(Wake::Reconcile);
        }
        for ns in std::mem::take(&mut self.demand) {
            out.push(Wake::Demand(ns));
        }
        out
    }
}

struct Sent {
    revision: u64,
    wants: Vec<(StreamKey, u32)>,
    drops: Vec<StreamKey>,
    whole: Option<(Option<StreamKey>, Option<StreamKey>)>,
}

/// O(1)-insert pending key set sorted lazily on demand for deterministic interest batching.
#[derive(Default)]
struct PendingKeys {
    set: HashSet<StreamKey, IdHash>,
    sorted: VecDeque<StreamKey>,
    unsorted: Vec<StreamKey>,
}

impl PendingKeys {
    #[inline]
    fn insert(&mut self, key: StreamKey) {
        if self.set.insert(key.clone()) {
            self.unsorted.push(key);
        }
    }

    fn extend(&mut self, keys: impl IntoIterator<Item = StreamKey>) {
        for key in keys {
            self.insert(key);
        }
    }

    #[inline]
    fn is_empty(&self) -> bool {
        self.set.is_empty()
    }

    fn prepare(&mut self) {
        if !self.unsorted.is_empty() {
            if !self.sorted.is_empty() {
                self.unsorted.extend(self.sorted.drain(..));
            }
            self.unsorted.retain(|k| self.set.contains(k));
            self.unsorted.sort_unstable();
            self.unsorted.dedup();
            self.sorted = std::mem::take(&mut self.unsorted).into();
        }
        while self.sorted.front().is_some_and(|k| !self.set.contains(k)) {
            self.sorted.pop_front();
        }
    }
}

#[derive(Default)]
struct Parent {
    /// The branches this parent is known to hold, by epoch.
    acked: HashMap<StreamKey, u32, IdHash>,
    base: u64,
    /// Keys whose link to this parent may differ from `acked`.
    pending: PendingKeys,
    /// While the whole set is going out again: the last key sent so far.
    sync: Option<Option<StreamKey>>,
    inflight: Option<Sent>,
    retry_at: Option<Instant>,
    refresh_at: Option<Instant>,
    resync_at: Option<Instant>,
}

struct Downstream {
    peer: PeerId,
    revision: u64,
    branches: HashMap<StreamKey, (u32, u64), IdHash>,
    /// When its last interest arrived.
    heard: Instant,
    /// By lane, a channel for each lane it has had a branch on, kept while the child is.
    lanes: [Option<Channel>; 3],
}

impl Downstream {
    fn lane(&mut self, lane: Lane) -> Option<&mut Channel> {
        self.lanes[lane as usize].as_mut()
    }

    fn each(&self) -> impl Iterator<Item = (Lane, &Channel)> {
        [Lane::Control, Lane::Live, Lane::Bulk].into_iter().zip(&self.lanes).filter_map(|(l, c)| Some((l, c.as_ref()?)))
    }

    /// Its pumps, one per lane.
    fn wake_lanes(&self, wakes: &mut Wakes) {
        for (lane, _) in self.each() {
            wakes.peer(&self.peer.node, lane);
        }
    }
}

/// Bitset-backed ordered set of ready branch subscription ids, with `BTreeSet` overflow for sparse ids.
#[derive(Default)]
struct ReadySet {
    base: u64,
    words: Vec<u64>,
    len: usize,
    overflow: BTreeSet<u64>,
}

impl ReadySet {
    const MAX_BITS: u64 = 65_536;

    #[inline]
    fn len(&self) -> usize {
        self.len
    }

    #[inline]
    fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[cfg(test)]
    fn contains(&self, id: &u64) -> bool {
        let id = *id;
        if id >= self.base {
            let off = id - self.base;
            let word = (off >> 6) as usize;
            if word < self.words.len() {
                return (self.words[word] & (1u64 << (off & 63))) != 0;
            }
        }
        self.overflow.contains(&id)
    }

    #[inline]
    fn insert(&mut self, id: u64) {
        if self.len == 0 && (id < self.base || id - self.base >= Self::MAX_BITS) {
            self.words.clear();
            self.base = if id < Self::MAX_BITS { 0 } else { (id & !63).saturating_sub(Self::MAX_BITS / 2) };
        }
        if id >= self.base {
            let off = id - self.base;
            if off < Self::MAX_BITS {
                let word = (off >> 6) as usize;
                let mask = 1u64 << (off & 63);
                if word >= self.words.len() {
                    self.words.resize(word + 1, 0);
                }
                if (self.words[word] & mask) == 0 {
                    self.words[word] |= mask;
                    self.len += 1;
                }
                return;
            }
        }
        if self.overflow.insert(id) {
            self.len += 1;
        }
    }

    #[inline]
    fn remove(&mut self, id: u64) {
        if id >= self.base {
            let off = id - self.base;
            let word = (off >> 6) as usize;
            if word < self.words.len() {
                let mask = 1u64 << (off & 63);
                if (self.words[word] & mask) != 0 {
                    self.words[word] &= !mask;
                    self.len -= 1;
                }
                return;
            }
        }
        if self.overflow.remove(&id) {
            self.len -= 1;
        }
    }

    /// Appends up to `limit` ready ids in ascending wrap-around order starting at `resume`.
    fn collect_from(&self, resume: u64, limit: usize, out: &mut Vec<u64>) {
        if limit == 0 || self.len == 0 {
            return;
        }
        if self.overflow.is_empty() {
            self.collect_words_range(resume, u64::MAX, limit, out);
            if out.len() < limit && resume > self.base {
                self.collect_words_range(0, resume - 1, limit, out);
            }
            return;
        }
        let mut all = Vec::with_capacity(self.len);
        self.collect_words_range(0, u64::MAX, self.len, &mut all);
        let bit_len = all.len();
        all.extend(self.overflow.iter().copied());
        if bit_len > 0 && !self.overflow.is_empty() {
            all.sort_unstable();
        }
        let split = all.partition_point(|&id| id < resume);
        out.extend(all[split..].iter().chain(&all[..split]).take(limit).copied());
    }

    #[inline]
    fn collect_words_range(&self, lo: u64, hi: u64, limit: usize, out: &mut Vec<u64>) {
        if self.words.is_empty() || lo > hi || out.len() >= limit {
            return;
        }
        let max_id = self.base.saturating_add((self.words.len() as u64) * 64).saturating_sub(1);
        if hi < self.base || lo > max_id {
            return;
        }
        let start = lo.max(self.base) - self.base;
        let end = hi.min(max_id) - self.base;
        let first_word = (start >> 6) as usize;
        let last_word = (end >> 6) as usize;
        for w in first_word..=last_word {
            let mut bits = self.words[w];
            if bits == 0 {
                continue;
            }
            if w == first_word {
                bits &= !0u64 << (start & 63);
            }
            if w == last_word {
                let end_bit = (end & 63) as u32;
                if end_bit < 63 {
                    bits &= (1u64 << (end_bit + 1)) - 1;
                }
            }
            let word_base = self.base + (w as u64) * 64;
            while bits != 0 {
                let tz = bits.trailing_zeros() as u64;
                out.push(word_base + tz);
                if out.len() == limit {
                    return;
                }
                bits &= bits - 1;
            }
        }
    }
}

/// The pushes to one child on one lane.
#[derive(Default)]
struct Channel {
    /// Of the child's branches, those of this lane's namespaces: subscription id -> epoch.
    branches: HashMap<u64, u32, IdHash>,
    /// Of `branches`, those that may have something to push.
    ready: ReadySet,
    /// Where the next push starts, so a push that fills up does not starve the branches after it.
    resume: u64,
    /// Streams whose path changed since this child was told.
    paths: BTreeSet<StreamKey>,
    pushed_bytes: u64,
    pushed_records: u64,
    channel: u64,
    acked: u64,
    /// The pushes the child has not acknowledged, from seq `acked + 1` on.
    unacked: VecDeque<Unacked>,
    /// Of `unacked`, how many went out since the last go-back: the rest go out again first.
    sent: usize,
    /// Go-backs so far.
    round: u64,
    /// Encoded bytes in `unacked`.
    inflight: usize,
    /// Encoded bytes of the pushes the child acknowledged.
    delivered: u64,
    /// Delivery-rate samples in bytes a second, each with when it was taken, the largest first: each one is larger than
    /// every later one.
    rates: VecDeque<(Instant, u64)>,
    rtt: Option<Duration>,
    window: usize,
    /// Since when the child has applied nothing while a push waits: since the oldest unacknowledged push went, or the
    /// child last applied one, whichever is later. `None` while nothing is unacknowledged.
    waiting: Option<Instant>,
    resent: u64,
    unsent: u64,
    /// The hub's resets and ends when the last push went, under half full with all there was: what is published while
    /// it is in flight waits for an answer and goes in one push, not a call for each publish, unless a reset or an end
    /// comes.
    drained: Option<u64>,
    /// A publish has woken the channel's pump, which has not yet found nothing to send. Until it does, a publish
    /// wakes it no further: whoever takes a [`Wake::Peer`] asks [`next_push`](RelayCore::next_push) until `None`.
    peer_woken: bool,
}

impl Channel {
    /// Every unacknowledged push goes out again, in order, and the window starts again from its floor.
    fn go_back(&mut self) {
        (self.sent, self.round) = (0, self.round + 1);
        self.rates.clear();
    }

    /// Bytes and pushes in flight past the first, which the node-wide cap counts.
    fn past_first(&self) -> (usize, usize) {
        let first = self.unacked.front().map_or(0, |push| push.wire_len);
        (self.inflight - first, self.unacked.len().saturating_sub(1))
    }

    /// Has a push in flight or perhaps one to send.
    fn busy(&self) -> bool {
        !self.unacked.is_empty() || !self.ready.is_empty() || !self.paths.is_empty()
    }

    /// A sample on the answer to a push sent at `at`, when `delivered` bytes had been acknowledged.
    fn sample(&mut self, now: Instant, at: Instant, delivered: u64) {
        let Some(elapsed) = now.checked_duration_since(at).filter(|e| !e.is_zero()) else { return };
        let rate = (u128::from(self.delivered - delivered) * 1_000_000_000 / elapsed.as_nanos()) as u64;
        while self.rates.back().is_some_and(|(_, r)| *r <= rate) {
            self.rates.pop_back();
        }
        if self.rates.len() == MAX_RATES {
            self.rates.pop_front();
        }
        self.rates.push_back((now, rate));
    }

    /// Three times the delivery rate times the round trip, from twice the largest push up to `max_push_window`. The
    /// rate is the largest sample of the last ten round trips, or the last second if that is longer. A lost packet
    /// holds a push's answer about one round trip more, so at twice the rate a window under loss never grows
    /// (spec/push-window.md §2.4).
    fn window(&mut self, cfg: &CoreConfig, now: Instant) -> usize {
        let floor = (2 * cfg.max_push_bytes).min(cfg.max_push_window);
        let Some(rtt) = self.rtt.filter(|rtt| !rtt.is_zero()) else { return floor };
        let horizon = rtt.saturating_mul(10).max(Duration::from_secs(1));
        while self.rates.front().is_some_and(|(at, _)| now.saturating_duration_since(*at) > horizon) {
            self.rates.pop_front();
        }
        let rate = self.rates.front().map_or(0, |(_, rate)| *rate);
        let want = 3 * u128::from(rate) * rtt.as_nanos() / 1_000_000_000;
        usize::try_from(want).unwrap_or(usize::MAX).clamp(floor, cfg.max_push_window)
    }
}

/// A push sent and not yet acknowledged: sent again, byte for byte, until it is.
struct Unacked {
    push: Arc<Push>,
    wire_len: usize,
    /// What it took of each branch, by subscription id.
    charges: Vec<(u64, QueueUsage)>,
    sent_at: Instant,
    /// The channel's `delivered` when it was sent.
    delivered: u64,
    /// Its last call never left (`push_unsent`): its next send is not a resend.
    unsent: bool,
}

/// The channels a child follows of one parent's pushes in its latest boot.
struct Followed {
    boot: u128,
    /// By lane, the channel and the last push applied of it.
    lanes: [Option<(u64, u64)>; 3],
    /// Earlier boots of the parent, oldest first: their pushes are refused on every lane.
    retired: VecDeque<u128>,
}

/// Whether `start` asks for records that `than` does not.
fn earlier(start: StartPosition, than: StartPosition) -> bool {
    match (start, than) {
        (StartPosition::First, StartPosition::First) => false,
        (StartPosition::First, _) | (StartPosition::After(_), StartPosition::Live) => true,
        (StartPosition::After(a), StartPosition::After(b)) => a.generation == b.generation && a.sequence < b.sequence,
        _ => false,
    }
}

/// What an origin's subscriptions replay from: the ring where it holds the start, otherwise the namespace's history
/// for the whole span up to the cut. The two never meet inside one read.
struct History {
    ring: Arc<Mutex<MemoryStore>>,
    behind: Arc<dyn RecoverySource>,
}

impl RecoverySource for History {
    fn available_range(&self, key: &StreamKey) -> Result<ReplayRange, RecoveryError> {
        let ring = lock(&self.ring).available_range(key)?;
        Ok(match self.behind.available_range(key) {
            Ok(h) if h.generation == ring.generation && h.first < ring.first && h.last + 1 >= ring.first => {
                ReplayRange { first: h.first, ..ring }
            }
            _ => ring,
        })
    }

    fn read_after(
        &self,
        key: &StreamKey,
        after: Cursor,
        through: u64,
        bounds: ReadBounds,
    ) -> Result<Vec<SequencedBatch>, RecoveryError> {
        let ring = lock(&self.ring);
        if ring.available_range(key)?.first <= after.sequence + 1 {
            return ring.read_after(key, after, through, bounds);
        }
        drop(ring);
        self.behind.read_after(key, after, through, bounds)
    }
}

/// Downstream peers stored in sorted node-id order, using pointer identity on small sets for fast hot-path lookups.
#[derive(Default)]
struct Downstreams(Vec<(Arc<str>, Downstream)>);

impl Downstreams {
    #[inline]
    fn get(&self, node: &str) -> Option<&Downstream> {
        if self.0.len() <= 8 {
            return self.0.iter().find(|(k, _)| &**k == node).map(|(_, v)| v);
        }
        let idx = self.0.binary_search_by(|(k, _)| k.as_ref().cmp(node)).ok()?;
        Some(&self.0[idx].1)
    }

    #[inline]
    fn get_mut(&mut self, node: &str) -> Option<&mut Downstream> {
        if self.0.len() <= 8 {
            return self.0.iter_mut().find(|(k, _)| &**k == node).map(|(_, v)| v);
        }
        let idx = self.0.binary_search_by(|(k, _)| k.as_ref().cmp(node)).ok()?;
        Some(&mut self.0[idx].1)
    }

    #[inline]
    fn get_mut_arc(&mut self, node: &Arc<str>) -> Option<&mut Downstream> {
        if self.0.len() <= 8 {
            return self.0.iter_mut().find(|(k, _)| Arc::ptr_eq(k, node) || **k == **node).map(|(_, v)| v);
        }
        let idx = self.0.binary_search_by(|(k, _)| k.as_ref().cmp(node.as_ref())).ok()?;
        Some(&mut self.0[idx].1)
    }

    fn get_or_insert_with(&mut self, node: Arc<str>, init: impl FnOnce() -> Downstream) -> &mut Downstream {
        match self.0.binary_search_by(|(k, _)| k.as_ref().cmp(node.as_ref())) {
            Ok(idx) => &mut self.0[idx].1,
            Err(idx) => {
                self.0.insert(idx, (node, init()));
                &mut self.0[idx].1
            }
        }
    }

    fn remove(&mut self, node: &str) -> Option<Downstream> {
        let idx = self.0.binary_search_by(|(k, _)| k.as_ref().cmp(node)).ok()?;
        Some(self.0.remove(idx).1)
    }

    #[inline]
    fn values(&self) -> impl Iterator<Item = &Downstream> {
        self.0.iter().map(|(_, v)| v)
    }
}

#[cfg(test)]
impl std::ops::Index<&str> for Downstreams {
    type Output = Downstream;
    fn index(&self, node: &str) -> &Self::Output {
        self.get(node).expect("downstream peer present")
    }
}

/// Inline storage for up to two downstream branches per stream (avoids heap allocations in common relay trees).
struct FedBranches {
    lane: Lane,
    first: (Arc<str>, u64),
    second: Option<(Arc<str>, u64)>,
    rest: Vec<(Arc<str>, u64)>,
}

impl FedBranches {
    #[inline]
    fn new(lane: Lane, item: (Arc<str>, u64)) -> Self {
        Self { lane, first: item, second: None, rest: Vec::new() }
    }

    #[inline]
    fn push(&mut self, item: (Arc<str>, u64)) {
        if self.second.is_none() && self.rest.is_empty() {
            self.second = Some(item);
        } else {
            self.rest.push(item);
        }
    }

    /// Removes entries matching `id`; returns `true` when no branches remain.
    fn remove_id(&mut self, id: u64) -> bool {
        if !self.rest.is_empty() {
            self.rest.retain(|(_, i)| *i != id);
        }
        if self.second.as_ref().is_some_and(|(_, i)| *i == id) {
            self.second = if self.rest.is_empty() { None } else { Some(self.rest.remove(0)) };
        }
        if self.first.1 == id {
            if let Some(next) = self.second.take() {
                self.first = next;
                if !self.rest.is_empty() {
                    self.second = Some(self.rest.remove(0));
                }
            } else {
                return true;
            }
        }
        false
    }

    #[inline]
    fn len(&self) -> usize {
        1 + usize::from(self.second.is_some()) + self.rest.len()
    }

    #[inline]
    fn iter(&self) -> impl Iterator<Item = &(Arc<str>, u64)> {
        std::iter::once(&self.first).chain(self.second.iter()).chain(self.rest.iter())
    }
}

/// Inline storage for the common single local watcher per stream (avoids a `Vec` allocation per stream).
struct Watchers {
    first: u64,
    rest: Vec<u64>,
}

impl Watchers {
    #[inline]
    fn new(id: u64) -> Self {
        Self { first: id, rest: Vec::new() }
    }

    #[inline]
    fn push(&mut self, id: u64) {
        self.rest.push(id);
    }

    /// Removes entries matching `id`; returns `true` when no watchers remain.
    fn remove_id(&mut self, id: u64) -> bool {
        if !self.rest.is_empty() {
            self.rest.retain(|i| *i != id);
        }
        if self.first == id {
            if self.rest.is_empty() {
                return true;
            }
            self.first = self.rest.remove(0);
        }
        false
    }

    #[inline]
    fn len(&self) -> usize {
        1 + self.rest.len()
    }

    #[inline]
    fn iter(&self) -> impl Iterator<Item = u64> + '_ {
        std::iter::once(self.first).chain(self.rest.iter().copied())
    }
}

pub struct RelayCore<A: Authorizer = AllowAll> {
    cfg: CoreConfig,
    me: Arc<str>,
    local: PeerId,
    hub: StreamHub<A>,
    store: Arc<Mutex<MemoryStore>>,
    /// Keeps the history of the streams it originates in the store's namespaces on disk.
    pub(crate) disk: Option<DiskStore>,
    /// The history each namespace's application keeps, behind the ring of the streams this node originates.
    pub(crate) history: BTreeMap<String, Arc<dyn RecoverySource>>,
    /// Of the on-demand namespaces, those whose keys are not all this node's.
    claims: BTreeMap<String, Claim>,
    originated: HashSet<StreamKey, IdHash>,
    /// Monotonic origin epoch for each locally originated stream (omitted / 0 for `open_stream*`).
    origin_epochs: HashMap<StreamKey, u64, IdHash>,
    /// Keys of on-demand namespaces wanted here and not open: each a relay stream with no parent and no position, which
    /// the open makes this node's own.
    parked: BTreeSet<StreamKey>,
    /// The keys of on-demand namespaces last told wanted, each with since when nothing has wanted it.
    wanted: BTreeMap<StreamKey, Option<Instant>>,
    /// Keys whose demand may have started or ended, and when a key's linger is up.
    crossed: BTreeSet<StreamKey>,
    lingers: BTreeSet<(Instant, StreamKey)>,
    /// The demand changes not taken yet, `true` for `Wanted`: one undoes its opposite.
    told: BTreeMap<StreamKey, bool>,
    // Hash-indexed for O(1) lookup by precomputed StreamKey hash; `feed_keys` keeps deterministic key order.
    feeds: HashMap<StreamKey, Feed, IdHash>,
    feed_keys: BTreeSet<StreamKey>,
    parents: BTreeMap<PeerId, Parent>,
    downstream: Downstreams,
    /// The next downstream's channel: from 1 for each boot of this node, never the same twice.
    next_channel: u64,
    /// Downstream channels that waited for the node-wide cap, woken when it frees.
    capped: BTreeSet<(Arc<str>, Lane)>,
    /// The channels this node follows of each parent's pushes, until the parent leaves the view.
    channels: BTreeMap<Arc<str>, Followed>,
    /// The downstream nodes holding a branch of each stream, with the key's lane and each branch's subscription id.
    fed: HashMap<StreamKey, FedBranches, IdHash>,
    watchers: HashMap<StreamKey, Watchers, IdHash>,
    available_since: BTreeMap<PeerId, Instant>,
    candidates: Vec<PeerId>,
    by_namespace: BTreeMap<String, Vec<PeerId>>,
    /// Pulled streams to look at in the next `reconcile`, and when to look at one again.
    dirty: DirtySet,
    timers: BTreeMap<Instant, Vec<StreamKey>>,
    next_epoch: u32,
    revision: u64,
    wakes: Wakes,
    scratch_pass: Vec<u64>,
    scratch_store: Vec<(StreamKey, Option<Cursor>, SequencedBatch)>,
    stats: RelayStats,
    events: VecDeque<(Instant, &'static str, String, String)>,
    /// What a cluster's timeline keeps, until [`take_timeline`](Self::take_timeline): per kind, the first stream, its
    /// detail and how many streams. One entry per kind, so a relay crash under a thousand streams is one event.
    timeline: BTreeMap<&'static str, (String, String, u64)>,
}

impl<A: Authorizer> RelayCore<A> {
    /// The authorizer sees downstream nodes by node id and this process as `local:<node>`.
    pub fn new(me: &PeerId, authorizer: A, cfg: CoreConfig) -> Result<Self, StreamError> {
        let h = &cfg.hub;
        // Any one batch the hub admits must fit a ring, a branch and an otherwise empty push.
        let largest =
            h.max_batch_bytes + 4 * h.max_batch_records + h.max_key_bytes + wire::PUSH_HEADER + wire::ITEM_FIXED;
        if cfg.rings.iter().any(|r| r.max_records == 0 || r.max_bytes == 0)
            || cfg.store.max_records_per_stream < h.max_batch_records
            || cfg.store.max_bytes_per_stream < h.max_batch_bytes
            || cfg.store.max_streams < h.max_streams
            || cfg.branch.max_records < h.max_batch_records
            || cfg.branch.max_bytes < h.max_batch_bytes
            || cfg.max_push_bytes < largest
            || cfg.max_push_window < cfg.max_push_bytes
            || cfg.max_push_inflight < cfg.max_push_window
            || !(1..=1 << 16).contains(&cfg.max_push_items)
            || cfg.branch.max_events < cfg.max_push_items
            || cfg.branch_by_namespace.values().any(|b| {
                b.max_records < h.max_batch_records
                    || b.max_bytes < h.max_batch_bytes
                    || b.max_events < cfg.max_push_items
            })
            || cfg.cache_compacted.values().any(|l| l.max_keys == 0 || l.max_bytes == 0)
            || cfg.max_keys_per_interest == 0
            || cfg.max_push_bytes.min(cfg.max_interest_bytes)
                < wire::INTEREST_HEADER + 3 * (wire::WANT_HEADER + h.max_key_bytes)
            || h.max_key_bytes > u16::MAX as usize
        {
            return Err(StreamError::InvalidOptions);
        }
        let local = PeerId::new(&format!("local:{}", me.node), me.incarnation);
        let mut hub = StreamHub::new(authorizer, cfg.hub)?
            .with_namespaces(&local, &cfg.namespaces)
            .watching(cfg.on_demand.keys());
        hub.open_session(&local)?;
        let store = MemoryStore::new(cfg.store)
            .map_err(|_| StreamError::InvalidOptions)?
            .with_rings(cfg.rings.clone())
            .with_namespaces(&cfg.namespaces);
        Ok(Self {
            cfg,
            me: me.node.clone(),
            local,
            hub,
            store: Arc::new(Mutex::new(store)),
            disk: None,
            history: BTreeMap::new(),
            claims: BTreeMap::new(),
            originated: HashSet::default(),
            origin_epochs: HashMap::default(),
            parked: BTreeSet::new(),
            wanted: BTreeMap::new(),
            crossed: BTreeSet::new(),
            lingers: BTreeSet::new(),
            told: BTreeMap::new(),
            feeds: HashMap::default(),
            feed_keys: BTreeSet::new(),
            parents: BTreeMap::new(),
            downstream: Downstreams::default(),
            next_channel: 1,
            capped: BTreeSet::new(),
            channels: BTreeMap::new(),
            fed: HashMap::default(),
            watchers: HashMap::default(),
            available_since: BTreeMap::new(),
            candidates: Vec::new(),
            by_namespace: BTreeMap::new(),
            dirty: DirtySet::default(),
            timers: BTreeMap::new(),
            next_epoch: 1,
            revision: 0,
            wakes: Wakes::default(),
            scratch_pass: Vec::new(),
            scratch_store: Vec::new(),
            stats: RelayStats::default(),
            events: VecDeque::new(),
            timeline: BTreeMap::new(),
        })
    }

    #[inline]
    pub(crate) fn has_wakes(&self) -> bool {
        !self.wakes.is_empty() || self.hub.has_crossed()
    }

    /// Zero-allocation fast path when only `1..=8` local wakes are pending and no watched demand crossed.
    #[inline]
    pub(crate) fn take_local_wakes_small(&mut self, out: &mut [u64; 8]) -> Option<usize> {
        if self.hub.has_crossed() {
            return None;
        }
        self.wakes.take_local_only_small(out)
    }

    /// Splits pending wakes into stack-backed local ids (`local_buf` + overflow `local_extra`) and non-local wakes.
    #[inline]
    pub(crate) fn take_wakes_split(
        &mut self,
        local_buf: &mut [u64],
        local_extra: &mut Vec<u64>,
        others: &mut Vec<Wake>,
    ) -> usize {
        if self.hub.has_crossed() {
            let crossed = self.hub.take_crossed();
            self.crossed.extend(crossed);
            self.wakes.reconcile();
        }
        self.wakes.take_split(local_buf, local_extra, others)
    }

    pub fn take_wakes(&mut self) -> Vec<Wake> {
        if self.hub.has_crossed() {
            let crossed = self.hub.take_crossed();
            self.crossed.extend(crossed);
            self.wakes.reconcile();
        }
        self.wakes.take()
    }

    fn wake_key(&mut self, key: &StreamKey) {
        if !self.watchers.is_empty()
            && let Some(ids) = self.watchers.get(key)
        {
            for id in ids.iter() {
                self.wakes.local(id);
            }
        }
        if self.fed.is_empty() {
            return;
        }
        let Some(fed) = self.fed.get(key) else { return };
        let lane = fed.lane;
        let terminals = self.hub.terminals();
        let no_delay_rtt = self.cfg.no_delay_rtt;
        let least = self.cfg.max_push_bytes / 2;
        for (node, id) in fed.iter() {
            if let Some(channel) = self.downstream.get_mut_arc(node).and_then(|d| d.lane(lane)) {
                channel.ready.insert(*id);
                let nagle_blocked = !channel.unacked.is_empty()
                    && channel.drained == Some(terminals)
                    && !channel.rtt.zip(no_delay_rtt).is_some_and(|(rtt, at)| rtt >= at);
                let window_blocked = !channel.unacked.is_empty()
                    && (channel.unacked.len() >= MAX_PUSHES_IN_FLIGHT
                        || (channel.window > 0 && channel.window.saturating_sub(channel.inflight) < least));
                if !nagle_blocked && !window_blocked && !channel.peer_woken {
                    channel.peer_woken = true;
                    self.wakes.peer(node, lane);
                }
            } else {
                self.wakes.peer(node, lane);
            }
        }
    }

    /// Has `reconcile` look at a pulled stream whose demand or links changed.
    fn touch(&mut self, key: &StreamKey) {
        if self.feeds.contains_key(key) && self.dirty.insert(key.clone()) {
            self.wakes.reconcile();
        }
    }

    /// Each node this one feeds the key asks again from its own position.
    fn rebranch_children(&mut self, key: &StreamKey) {
        if let Some(nodes) = self.fed.get(key) {
            for (_, id) in nodes.iter() {
                self.hub.reset(*id, ResetReason::Gap);
            }
        }
    }

    fn unfeed(&mut self, key: &StreamKey) {
        self.feeds.remove(key);
        self.feed_keys.remove(key);
        for parent in self.parents.values_mut().filter(|p| p.acked.contains_key(key)) {
            parent.pending.insert(key.clone());
        }
        self.wakes.reconcile();
    }

    fn drop_branch(&mut self, node: &str, key: &StreamKey) {
        let Some((_, id)) = self.downstream.get_mut(node).and_then(|d| d.branches.remove(key)) else { return };
        self.forget_branch(node, key, id);
    }

    fn forget_branch(&mut self, node: &str, key: &StreamKey, id: u64) {
        if let Some(channel) = self.downstream.get_mut(node).and_then(|d| d.lane(self.cfg.lane(key))) {
            channel.ready.remove(id);
            channel.branches.remove(&id);
        }
        if let Some(nodes) = self.fed.get_mut(key)
            && nodes.remove_id(id)
        {
            self.fed.remove(key);
        }
        self.hub.forget(id);
        self.want_from(key, None);
        self.touch(key);
    }

    /// Its pumps are woken: parked, they find no channel and end.
    fn drop_downstream(&mut self, node: &str) {
        let Some(entry) = self.downstream.remove(node) else { return };
        #[expect(clippy::disallowed_methods, reason = "sorted by key immediately below so drops stay deterministic")]
        let mut dropped: Vec<(StreamKey, u64)> = entry.branches.iter().map(|(k, (_, id))| (k.clone(), *id)).collect();
        dropped.sort_by(|a, b| a.0.cmp(&b.0));
        for (key, id) in &dropped {
            self.forget_branch(node, key, *id);
        }
        if entry.each().any(|(_, c)| !c.unacked.is_empty()) {
            self.wake_capped();
        }
        entry.wake_lanes(&mut self.wakes);
    }

    /// The channels that waited for the node-wide cap try again.
    fn wake_capped(&mut self) {
        for (node, lane) in std::mem::take(&mut self.capped) {
            self.wakes.peer(&node, lane);
        }
    }

    fn note(&mut self, now: Instant, kind: &'static str, key: Option<&StreamKey>, detail: String) {
        if self.events.len() == MAX_EVENTS {
            self.events.pop_front();
        }
        let stream = key.map(ToString::to_string).unwrap_or_default();
        if matches!(kind, "parent_lost" | "reset" | "orphaned" | "parent_restored") {
            self.timeline.entry(kind).or_insert_with(|| (stream.clone(), detail.clone(), 0)).2 += 1;
        }
        self.events.push_back((now, kind, stream, detail));
    }

    // ---- origin ----

    pub fn open_stream(&mut self, key: &StreamKey, generation: u64, policy: DeliveryPolicy) -> Result<(), StreamError> {
        self.open_read(key, generation, policy, None)
    }

    /// Atomically opens a [`Compacted`](DeliveryPolicy::Compacted) stream with initial keyed
    /// records already installed in its state before any subscriber or parked follower observes it.
    /// Returns `InvalidOptions` for non-compacted streams or namespaces persisted on disk.
    pub fn open_stream_seeded(
        &mut self,
        key: &StreamKey,
        generation: u64,
        policy: DeliveryPolicy,
        seed: &[Payload],
    ) -> Result<(), StreamError> {
        let on_disk = self.disk.as_ref().is_some_and(|d| d.holds(key));
        if on_disk || compacted(policy).is_none() {
            return Err(StreamError::InvalidOptions);
        }
        self.open_seeded_inner(key, generation, policy, seed)
    }

    /// Opens the key in `after.generation` from `after.sequence + 1`, with an empty ring and the namespace's
    /// [`history`](Self::set_history) behind it, which serves every position up to `after`. `InvalidOptions` without
    /// one, on a key the disk keeps (it numbers a generation from record 1), for a `Compacted` stream (the history
    /// holds no state), and `after` this node's own position in its generation, which would number records again;
    /// `GenerationMismatch` in a generation older than the node or its followers hold, as for `open_stream`.
    pub fn open_stream_after(
        &mut self,
        key: &StreamKey,
        after: Cursor,
        policy: DeliveryPolicy,
    ) -> Result<(), StreamError> {
        let on_disk = self.disk.as_ref().is_some_and(|d| d.holds(key));
        let behind = self.cursor(key).is_some_and(|c| c.generation == after.generation && c.sequence > after.sequence);
        let refused = on_disk || behind || after.sequence == u64::MAX || compacted(policy).is_some();
        if refused || !self.history.contains_key(key.namespace()) {
            return Err(StreamError::InvalidOptions);
        }
        self.open(key, after.generation, policy, None, Some(after))
    }

    /// Opens `key` as an origin continuing `cfg.generation` at `cfg.next_seq` under fencing epoch
    /// `cfg.origin_epoch`, pre-seeding its ring (and compacted state when `Compacted`) with
    /// `cfg.seed_batches`. Downstream relays prefer the highest `origin_epoch` an origin of `key`
    /// advertises, reject pushes from strictly older epochs while a parent that holds the key shows
    /// the higher one, and splice subscribers across failover at `seq + 1` without `ResetRequired`.
    pub fn open_stream_continuing(&mut self, key: &StreamKey, cfg: OpenContinuing) -> Result<(), StreamError> {
        let OpenContinuing { generation, origin_epoch, seed_batches, next_seq, policy } = cfg;
        self.hub.allowed(&self.local, key, Access::Publish)?;
        let on_disk = self.disk.as_ref().is_some_and(|d| d.holds(key));
        if on_disk || next_seq == 0 {
            return Err(StreamError::InvalidOptions);
        }
        if let DeliveryPolicy::Compacted(l) = policy {
            let max = self.cfg.max_push_bytes.min(self.cfg.branch_for(key).max_bytes);
            if l.max_keys == 0
                || l.max_bytes == 0
                || l.max_keys > max
                || l.max_bytes > max
                || wire::item_len(key, l.max_bytes, l.max_keys) + wire::PUSH_HEADER > max
            {
                return Err(StreamError::InvalidOptions);
            }
        }
        // Validate seed batches: same generation, strictly contiguous, ending at `next_seq - 1`.
        let mut expected_first: Option<u64> = None;
        for batch in &seed_batches {
            if batch.generation() != generation {
                return Err(RecoveryError::GenerationMismatch.into());
            }
            if let Some(exp) = expected_first
                && batch.first() != exp
            {
                return Err(StreamError::InvalidOptions);
            }
            if policy == DeliveryPolicy::ReplaceableState && batch.len() != 1 {
                return Err(RecoveryError::InvalidBatch.into());
            }
            expected_first = Some(batch.last().checked_add(1).ok_or(RecoveryError::PositionOverflow)?);
        }
        if let Some(end_next) = expected_first
            && end_next != next_seq
        {
            return Err(StreamError::InvalidOptions);
        }
        let cursor = Cursor { generation, sequence: next_seq - 1 };
        let behind = self.cursor(key).is_some_and(|c| c.generation == generation && c.sequence >= next_seq);
        if behind {
            return Err(StreamError::InvalidOptions);
        }
        self.may_open(key, generation)?;
        // Preview compacted state before detaching any existing relay feed.
        let (state_bytes, latest) = if let Some(limits) = compacted(policy) {
            let mut preview = MemoryState::new(limits);
            for batch in &seed_batches {
                preview.apply(batch.records(), &mut |_| Ok(()))?;
            }
            (preview.bytes(), preview.latest_cached())
        } else {
            (0, Arc::from([]))
        };
        let pulled = self.feeds.contains_key(key);
        let last = self.cursor(key);
        if pulled {
            self.wake_key(key);
            self.rebranch_children(key);
            let _ = self.hub.close_stream(&self.local, key, EndReason::StreamClosed);
            lock(&self.store).remove(key);
            self.unfeed(key);
        }
        let opened = (|| {
            let parked = self.parked.contains(key);
            if self.hub.has_stream(key) && !parked {
                return Err(StreamError::AlreadyExists);
            }
            let start = seed_batches.first().map_or(cursor.sequence, |b| b.first() - 1);
            let mut store = lock(&self.store);
            store.remove(key);
            store.open_origin(key, Cursor { generation, sequence: start })?;
            if state_bytes > 0 {
                if store.ring_room(key).is_some_and(|room| state_bytes > room) {
                    store.remove(key);
                    drop(store);
                    return Err(self.hub.refuse(key, NamespaceLimit::RingBytes, None));
                }
                store.hold_state(key, state_bytes);
            }
            for batch in &seed_batches {
                if let Err(err) = store.append(key, batch) {
                    store.remove(key);
                    drop(store);
                    return Err(err.into());
                }
            }
            drop(store);
            let local = &self.local;
            let history = self.origin_history(key);
            let res = if parked {
                self.hub.adopt_origin(local, key, cursor, policy, &latest, Some(history))
            } else {
                self.hub.resume_stream(local, key, cursor, policy, &latest, history)
            };
            if let Err(error) = res {
                lock(&self.store).remove(key);
                return Err(error);
            }
            if self.parked.remove(key) {
                self.wake_key(key);
            }
            self.originated.insert(key.clone());
            if origin_epoch != 0 {
                self.origin_epochs.insert(key.clone(), origin_epoch);
            } else {
                self.origin_epochs.remove(key);
            }
            self.wake_key(key);
            // Notify any downstream children already attached to this key of the new origin path/epoch.
            if let Some(fed) = self.fed.get(key) {
                let lane = fed.lane;
                for (node, _) in fed.iter() {
                    let channel = self.downstream.get_mut_arc(node).and_then(|d| d.lane(lane));
                    if channel.is_some_and(|channel| channel.paths.insert(key.clone())) {
                        self.wakes.peer(node, lane);
                    }
                }
            }
            Ok(())
        })();
        if opened.is_err() && pulled {
            self.repull(key, last);
        }
        opened
    }

    /// Takes an advertisement from `from` that it opened `key` as its origin at `origin_epoch`. Only an origin speaks
    /// for itself: an advert from any other node, which no relay can vouch for, is dropped. It moves no fence either:
    /// it makes `from` the parent to ask, and the fence rises once `from` shows that epoch on a link that serves the key
    /// (`learn_path`). A sender that lacks the key answers `UnknownStream` and is asked again only at that refusal's
    /// backoff, while the parent the node follows goes on feeding it.
    pub fn note_origin_epoch(&mut self, from: &PeerId, key: &StreamKey, origin_epoch: u64, origin_node: &str) {
        if origin_epoch == 0 || *from.node != *origin_node || !self.origin_allowed(&from.node, key) {
            return;
        }
        let Some(feed) = self.feeds.get_mut(key) else { return };
        if feed.peer_epoch(from).is_some_and(|known| known >= origin_epoch) {
            return;
        }
        feed.set_peer_epoch(from, origin_epoch);
        feed.refused_remove(from);
        self.dirty.insert(key.clone());
        self.wakes.reconcile();
    }

    /// Current origin epoch of a locally originated or relayed stream, if known.
    pub fn origin_epoch_of(&self, key: &StreamKey) -> u64 {
        if self.originated.contains(key) {
            self.origin_epochs.get(key).copied().unwrap_or(0)
        } else {
            self.feeds.get(key).map_or(0, |f| f.origin_epoch)
        }
    }

    /// The history the application keeps of a namespace, behind the ring of the streams this node originates in it.
    pub fn set_history(&mut self, namespace: impl Into<String>, source: Arc<dyn RecoverySource>) {
        self.history.insert(namespace.into(), source);
    }

    /// Which keys of an on-demand namespace are this node's: asked when a key not open here is wanted, before it is
    /// told [`Demand::Wanted`], and again for the keys waiting here or pulled at [`reclaim`](Self::reclaim). Without
    /// one, every key of the namespace is.
    pub fn set_claim(&mut self, namespace: impl Into<String>, claim: Claim) {
        self.claims.insert(namespace.into(), claim);
    }

    /// What an open of the key reads from disk first, without the core: `None` when it reads nothing. An open the
    /// node refuses reads nothing.
    pub(crate) fn disk_read(
        &self,
        key: &StreamKey,
        generation: u64,
        policy: DeliveryPolicy,
    ) -> Result<Option<DiskRead>, StreamError> {
        self.may_open(key, generation)?;
        match self.disk.as_ref().filter(|d| d.holds(key)) {
            Some(disk) => disk.reader(key, generation, policy, lock(&self.store).ring_limits(key)),
            None => Ok(None),
        }
    }

    /// [`open_stream`](Self::open_stream) with what [`disk_read`](Self::disk_read) asked for, read. A read is dropped
    /// when the disk no longer holds the key unopened: another open took it meanwhile.
    pub(crate) fn open_read(
        &mut self,
        key: &StreamKey,
        generation: u64,
        policy: DeliveryPolicy,
        read: Option<Result<Resume, ReadError>>,
    ) -> Result<(), StreamError> {
        self.open(key, generation, policy, read, None)
    }

    fn may_open(&self, key: &StreamKey, generation: u64) -> Result<(), StreamError> {
        // The key conflicts before its generation does: `restart_stream` it, or close it first.
        if self.originated.contains(key) {
            return Err(StreamError::AlreadyExists);
        }
        // A generation only goes up: the node's followers would move back to an older one.
        if self.hub.newest_generation(key).is_some_and(|newest| newest > generation) {
            return Err(RecoveryError::GenerationMismatch.into());
        }
        Ok(())
    }

    /// An open at record 1 of `generation`, or after the disk's `read`, or `after` a position.
    fn open(
        &mut self,
        key: &StreamKey,
        generation: u64,
        policy: DeliveryPolicy,
        read: Option<Result<Resume, ReadError>>,
        after: Option<Cursor>,
    ) -> Result<(), StreamError> {
        // Opening a key this node pulls makes it the origin: the producer moved here, after a crash its old node
        // never closed the key, or followers of a key this node closed, its own or its children's, made it pull the
        // key. A node that may not publish the key keeps relaying it.
        self.hub.allowed(&self.local, key, Access::Publish)?;
        // The whole state goes to a child in one push item and waits in one branch. Refused before a key this node
        // pulls is let go, as the hub would refuse it after.
        if let DeliveryPolicy::Compacted(l) = policy {
            let max = self.cfg.max_push_bytes.min(self.cfg.branch_for(key).max_bytes);
            // Each bound alone first, so the sum cannot overflow.
            if l.max_keys == 0
                || l.max_bytes == 0
                || l.max_keys > max
                || l.max_bytes > max
                || wire::item_len(key, l.max_bytes, l.max_keys) + wire::PUSH_HEADER > max
            {
                return Err(StreamError::InvalidOptions);
            }
        }
        self.may_open(key, generation)?;
        let pulled = self.feeds.contains_key(key);
        let last = self.cursor(key);
        if pulled {
            self.wake_key(key);
            // Not a close to the children: the same generation resumed from disk goes on where each was, and another
            // is answered as one.
            self.rebranch_children(key);
            let _ = self.hub.close_stream(&self.local, key, EndReason::StreamClosed);
            lock(&self.store).remove(key);
            self.unfeed(key);
        }
        let opened = self.originate(key, generation, policy, read, after);
        if opened.is_err() && pulled {
            // A refused open leaves the key pulled for its followers, as a close does.
            self.repull(key, last);
        }
        opened
    }

    fn originate(
        &mut self,
        key: &StreamKey,
        generation: u64,
        policy: DeliveryPolicy,
        read: Option<Result<Resume, ReadError>>,
        after: Option<Cursor>,
    ) -> Result<(), StreamError> {
        let parked = self.parked.contains(key);
        if self.hub.has_stream(key) && !parked {
            return Err(StreamError::AlreadyExists);
        }
        // The disk holds what it held when `read` was asked for until an open takes it.
        let read = self.disk_read(key, generation, policy)?.map(|_| read.expect("the disk only gives up keys it held"));
        let resume =
            read.map(|r| r.map_err(|e| self.disk.as_mut().expect("read from it").read_failed(e))).transpose()?;
        // An open after a position is a resume with nothing read: the history source holds what came before.
        let empty = |through: Cursor| Resume { through, first: through.sequence + 1, batches: vec![], latest: vec![] };
        let resume = resume.or(after.map(empty));
        let mut store = lock(&self.store);
        store.remove(key);
        let start = resume.as_ref().map_or(0, |r| r.first - 1);
        store.open_origin(key, Cursor { generation, sequence: start })?;
        if let Some(r) = &resume {
            // A resumed state is held to the namespace's budget as a published one: past it, the open is refused.
            let state = r.latest.iter().map(Payload::len).sum();
            if store.ring_room(key).is_some_and(|room| state > room) {
                store.remove(key);
                drop(store);
                return Err(self.hub.refuse(key, NamespaceLimit::RingBytes, None));
            }
            store.hold_state(key, state);
            for batch in &r.batches {
                let _ = store.append(key, batch);
            }
        }
        drop(store);
        // Followers hear of the open last, so a refusal shows them nothing.
        // A parked key's followers, its children's branches among them, go on from the open where they wait.
        let local = &self.local;
        let opened = match &resume {
            Some(r) if parked => {
                self.hub.adopt_origin(local, key, r.through, policy, &r.latest, Some(self.origin_history(key)))
            }
            None if parked => self.hub.adopt_origin(local, key, Cursor { generation, sequence: 0 }, policy, &[], None),
            Some(r) => self.hub.resume_stream(local, key, r.through, policy, &r.latest, self.origin_history(key)),
            None => self.hub.open_stream(local, key, generation, policy),
        };
        if let Err(error) = opened {
            lock(&self.store).remove(key);
            return Err(error);
        }
        if self.parked.remove(key) {
            self.wake_key(key);
        }
        if let Some(disk) = self.disk.as_mut().filter(|d| d.holds(key)) {
            disk.open_stream(key, generation, policy, resume.as_ref().map_or(&[], |r| &r.latest));
        }
        self.originated.insert(key.clone());
        Ok(())
    }

    pub fn publish(&mut self, key: &StreamKey, records: Vec<Payload>) -> Result<Cursor, PublishError<Vec<Payload>>> {
        self.publish_unrated(key, records, None)
    }

    /// Fast path for [`publish_admitted`](Self::publish_admitted) when no external rate quota applies.
    pub(crate) fn publish_unrated(
        &mut self,
        key: &StreamKey,
        records: Vec<Payload>,
        trace: Option<axon::TraceContext>,
    ) -> Result<Cursor, PublishError<Vec<Payload>>> {
        if !self.originated.contains(key) {
            return Err(PublishError { error: StreamError::UnknownStream, returned: records });
        }
        let mut store = lock(&self.store);
        let room = store.ring_room(key);
        if room.is_none() {
            if let Some(disk) = self.disk.as_mut().filter(|d| d.holds(key)) {
                match self.hub.check_publish(&self.local, key, &records) {
                    Ok(()) => {
                        let (cursor, state_bytes) = disk
                            .admit_unadmitted(key, records, trace)
                            .inspect_err(|e| self.hub.count_rejected(&e.error))?;
                        if let Some(state) = state_bytes {
                            store.hold_state(key, state);
                        }
                        return Ok(cursor);
                    }
                    Err(error) => return Err(PublishError { error, returned: records }),
                }
            }
            let (batch, state_bytes) = self.hub.publish_unadmitted(&self.local, key, records, trace)?;
            if let Some(state) = state_bytes {
                store.hold_state(key, state);
            }
            let cursor = batch.cursor();
            let _ = store.append(key, &batch);
            drop(store);
            self.wake_key(key);
            return Ok(cursor);
        }
        drop(store);
        self.publish_admitted(key, records, trace, |_| Ok(()))
    }

    /// Publishes once the batch has passed every check of the hub and the ring, and then `admit`.
    pub(crate) fn publish_admitted(
        &mut self,
        key: &StreamKey,
        records: Vec<Payload>,
        trace: Option<axon::TraceContext>,
        admit: impl FnOnce(&[Payload]) -> Result<(), StreamError>,
    ) -> Result<Cursor, PublishError<Vec<Payload>>> {
        if !self.originated.contains(key) {
            return Err(PublishError { error: StreamError::UnknownStream, returned: records });
        }
        // The hub never reads the store while it publishes.
        let mut store = lock(&self.store);
        let room = store.ring_room(key);
        let mut held = None;
        let admit = |records: &[Payload], state: Option<usize>| {
            // The records and the compacted state they leave fit what the namespace's ring budget leaves: the state
            // is memory this node holds for the namespace too, and cannot give up its oldest.
            if room.is_some_and(|room| records.iter().map(Payload::len).sum::<usize>() + state.unwrap_or(0) > room) {
                let (namespace, limit) = (key.namespace().into(), NamespaceLimit::RingBytes);
                return Err(StreamError::QuotaExceeded { namespace, limit, retry_after: None });
            }
            admit(records)?;
            held = state;
            Ok(())
        };
        // Held until it is synced: `disk_written` hands it on. The state it would leave is charged at once, as it is
        // held from now.
        let published = match self.disk.as_mut().filter(|d| d.holds(key)) {
            Some(disk) => match self.hub.check_publish(&self.local, key, &records) {
                Ok(()) => disk.admit(key, records, trace, admit).inspect_err(|e| self.hub.count_rejected(&e.error)),
                Err(error) => Err(PublishError { error, returned: records }),
            }
            .map(|cursor| (cursor, None)),
            None => self.hub.publish_admitted(&self.local, key, records, trace, admit).map(|b| (b.cursor(), Some(b))),
        };
        // Set only by an admit that passed, the last check of either.
        if let Some(state) = held {
            store.hold_state(key, state);
        }
        let (cursor, batch) = published?;
        if let Some(batch) = batch {
            let _ = store.append(key, &batch);
            drop(store);
            self.wake_key(key);
        }
        Ok(cursor)
    }

    pub(crate) fn originates(&self, key: &StreamKey) -> bool {
        self.originated.contains(key)
    }

    pub(crate) fn limits(&self, key: &StreamKey) -> Option<NamespaceLimits> {
        self.cfg.namespaces.get(key.namespace()).copied()
    }

    /// Counts a refusal at a limit this core does not hold itself.
    pub(crate) fn over_quota(&mut self, key: &StreamKey, limit: NamespaceLimit, retry_after: Duration) -> StreamError {
        self.hub.refuse(key, limit, Some(retry_after))
    }

    pub fn restart_stream(&mut self, key: &StreamKey, generation: u64) -> Result<(), StreamError> {
        if !self.originated.contains(key) {
            return Err(StreamError::UnknownStream);
        }
        self.hub.restart_stream(&self.local, key, generation)?;
        lock(&self.store).restart(key, generation)?;
        if let Some(disk) = &mut self.disk {
            disk.restart(key, generation);
        }
        self.wake_key(key);
        Ok(())
    }

    /// Starts a new sequence domain on an originated [`Compacted`](DeliveryPolicy::Compacted)
    /// stream with initial keyed records atomically installed before subscribers are reset.
    /// Returns `InvalidOptions` for non-compacted streams or namespaces persisted on disk.
    pub fn restart_stream_seeded(
        &mut self,
        key: &StreamKey,
        generation: u64,
        seed: &[Payload],
    ) -> Result<(), StreamError> {
        if !self.originated.contains(key) {
            return Err(StreamError::UnknownStream);
        }
        if self.disk.as_ref().is_some_and(|d| d.holds(key)) {
            return Err(StreamError::InvalidOptions);
        }
        let mut store = lock(&self.store);
        let room = store.ring_room(key);
        let mut state_bytes = 0usize;
        let restarted = self.hub.restart_stream_seeded_admitted(&self.local, key, generation, seed, |bytes| {
            if room.is_some_and(|r| bytes > r) {
                return Err(StreamError::QuotaExceeded {
                    namespace: key.namespace().into(),
                    limit: NamespaceLimit::RingBytes,
                    retry_after: None,
                });
            }
            state_bytes = bytes;
            Ok(())
        });
        if let Err(err) = restarted {
            drop(store);
            if matches!(err, StreamError::QuotaExceeded { .. }) {
                let _ = self.hub.refuse(key, NamespaceLimit::RingBytes, None);
            }
            return Err(err);
        }
        store.restart(key, generation)?;
        store.hold_state(key, state_bytes);
        drop(store);
        self.wake_key(key);
        Ok(())
    }

    fn open_seeded_inner(
        &mut self,
        key: &StreamKey,
        generation: u64,
        policy: DeliveryPolicy,
        seed: &[Payload],
    ) -> Result<(), StreamError> {
        self.hub.allowed(&self.local, key, Access::Publish)?;
        let Some(limits) = compacted(policy) else {
            return Err(StreamError::InvalidOptions);
        };
        let max = self.cfg.max_push_bytes.min(self.cfg.branch_for(key).max_bytes);
        if limits.max_keys == 0
            || limits.max_bytes == 0
            || limits.max_keys > max
            || limits.max_bytes > max
            || wire::item_len(key, limits.max_bytes, limits.max_keys) + wire::PUSH_HEADER > max
        {
            return Err(StreamError::InvalidOptions);
        }
        self.may_open(key, generation)?;
        // Validate seed records and limits before detaching any existing relay feed or mutating state.
        let mut preview = MemoryState::new(limits);
        preview.apply(seed, &mut |_| Ok(()))?;
        let state_bytes = preview.bytes();
        let latest = preview.latest_cached();
        let pulled = self.feeds.contains_key(key);
        let last = self.cursor(key);
        if pulled {
            self.wake_key(key);
            self.rebranch_children(key);
            let _ = self.hub.close_stream(&self.local, key, EndReason::StreamClosed);
            lock(&self.store).remove(key);
            self.unfeed(key);
        }
        let opened = (|| {
            let parked = self.parked.contains(key);
            if self.hub.has_stream(key) && !parked {
                return Err(StreamError::AlreadyExists);
            }
            let mut store = lock(&self.store);
            store.remove(key);
            store.open_origin(key, Cursor { generation, sequence: 0 })?;
            if store.ring_room(key).is_some_and(|room| state_bytes > room) {
                store.remove(key);
                drop(store);
                return Err(self.hub.refuse(key, NamespaceLimit::RingBytes, None));
            }
            store.hold_state(key, state_bytes);
            drop(store);
            let local = &self.local;
            let res = if parked {
                self.hub.adopt_origin(local, key, Cursor { generation, sequence: 0 }, policy, &latest, None)
            } else {
                self.hub.open_stream_seeded(local, key, generation, policy, &latest)
            };
            if let Err(error) = res {
                lock(&self.store).remove(key);
                return Err(error);
            }
            if self.parked.remove(key) {
                self.wake_key(key);
            }
            self.originated.insert(key.clone());
            Ok(())
        })();
        if opened.is_err() && pulled {
            self.repull(key, last);
        }
        opened
    }

    /// Current queued bytes, records, and events for local subscription `id`, or `None` if unknown.
    pub fn subscription_usage(&self, id: u64) -> Option<QueueUsage> {
        self.hub.subscription_usage(id)
    }

    pub fn close_stream(&mut self, key: &StreamKey) -> Result<(), StreamError> {
        if !self.originated.remove(key) {
            return Err(StreamError::UnknownStream);
        }
        self.origin_epochs.remove(key);
        // A key this node opens is its to open again: its followers wait for that, not a parent.
        self.end_stream(key, !self.claimed(key))?;
        if self.cfg.on_demand.contains_key(key.namespace()) {
            // Told afresh: a key still wanted is told `Wanted` again, while the claim takes it, for the application to
            // open it again.
            self.unwant(key);
            self.told.remove(key);
            self.crossed.insert(key.clone());
            self.wakes.reconcile();
        }
        if let Some(disk) = &mut self.disk {
            disk.close(key);
        }
        Ok(())
    }

    /// Closes the key's stream here, whether this node originated or pulled it, and pulls it again for the followers
    /// that wait when `pull`.
    fn end_stream(&mut self, key: &StreamKey, pull: bool) -> Result<(), StreamError> {
        self.wake_key(key);
        let last = self.cursor(key);
        self.hub.close_stream(&self.local, key, EndReason::StreamClosed)?;
        lock(&self.store).remove(key);
        if pull {
            self.repull(key, last);
        }
        Ok(())
    }

    /// The delivery policy used when this node opens a relay stream for `key`.
    fn relay_policy(&self, key: &StreamKey) -> DeliveryPolicy {
        self.cfg
            .cache_compacted
            .get(key.namespace())
            .copied()
            .map_or(DeliveryPolicy::ReplayRequired, DeliveryPolicy::Compacted)
    }

    /// For a key this node has no stream of: local followers that still want it wait on an empty relay stream for it
    /// to be opened again, here or on another node. It is asked of the parents at the refusal backoff, after `last`,
    /// the position it closed at, so an open of the same generation goes on from there; then from its record 1, as
    /// the next generation may be any number, older too: the generation the feed took is forgotten, so a parent is
    /// refused as behind only within the next open, and the parked followers get a `Ready` of it before its records
    /// (a `FollowAfter` one at another generation ends `ResetRequired(GenerationChanged)`).
    /// The node's own open is still refused below a follower's generation (`newest_generation`): its caller sees that.
    fn repull(&mut self, key: &StreamKey, last: Option<Cursor>) {
        if self.hub.demand_count(key) == 0 || !self.cfg.relays(key) {
            if self.feeds.contains_key(key) {
                self.unfeed(key);
            }
            return;
        }
        let policy = self.relay_policy(key);
        let _ = self.hub.open_relay_stream(&self.local, key, policy);
        if !self.feeds.contains_key(key) {
            self.feed_keys.insert(key.clone());
        }
        let feed = self.feeds.entry(key.clone()).or_default();
        (feed.current, feed.wanted_from, feed.gave_up, feed.generation) = (None, StartPosition::Live, false, 0);
        feed.lacked = None;
        feed.first = Some(last.map_or(StartPosition::First, StartPosition::After));
        // What the followers parked at the close hold is asked for, so they go on without a gap.
        feed.wants = self.hub.waiting(key).into_iter().collect();
        self.want_from(key, None);
        self.touch(key);
    }

    /// The generation and last record the disk holds of a stream not opened since the node started.
    pub(crate) fn stored(&self, key: &StreamKey) -> Option<Cursor> {
        self.disk.as_ref()?.stored(key)
    }

    pub(crate) fn disk_info(&self, key: &StreamKey) -> Option<StreamDiskInfo> {
        self.disk.as_ref()?.stream_info(key)
    }

    pub(crate) fn set_disk_retention(&mut self, retention: Retention) -> bool {
        self.disk.as_mut().is_some_and(|disk| disk.set_retention(retention))
    }

    pub(crate) fn compact_disk(&mut self, key: &StreamKey) -> Result<bool, StreamError> {
        let Some(disk) = &mut self.disk else {
            return Err(StreamError::UnknownStream);
        };
        disk.compact_stream(key)
    }

    pub(crate) fn prune_disk(&mut self) -> bool {
        self.disk.as_mut().is_some_and(DiskStore::prune_now)
    }

    /// The ops of the next write of what was published to streams kept on disk, with the store's `Files`: hand them
    /// to it and the result to [`disk_written`](Self::disk_written), one write at a time. `now_ms` is the wall clock,
    /// which names new segments and ages old ones.
    #[cfg(test)]
    pub(crate) fn take_disk_writes(&mut self, now_ms: u64) -> Option<(Arc<dyn Files>, Vec<FileOp>)> {
        let disk = self.disk.as_mut()?;
        Some((disk.files(), disk.take(now_ms)?))
    }

    /// Collects the next disk write plan without encoding frames or computing CRCs while `core` is locked.
    pub(crate) fn take_disk_write_plan(&mut self, now_ms: u64) -> Option<(Arc<dyn Files>, DiskWritePlan)> {
        let disk = self.disk.as_mut()?;
        Some((disk.files(), disk.take_plan(now_ms)?))
    }

    /// The segments starts behind a ring wait on: read them with `disk::read_asked`, without the core, and hand them
    /// to [`disk_read_in`](Self::disk_read_in). Take them again at [`disk_unread_ages`](Self::disk_unread_ages).
    pub(crate) fn take_disk_reads(&self, now: Instant) -> Option<(Arc<dyn Files>, Vec<Asked>)> {
        self.disk.as_ref()?.take_reads(now)
    }

    pub(crate) fn disk_read_in(&mut self, read: Vec<SegmentRead>, now: Instant) {
        let Some(disk) = &self.disk else { return };
        for key in disk.read_in(read, now) {
            self.history_ready(&key);
        }
    }

    /// When a segment read in that no start has read from may give up its place to the starts waiting for one.
    pub(crate) fn disk_unread_ages(&self) -> Option<Instant> {
        self.disk.as_ref()?.unread_ages()
    }

    /// Whether a write or a segment read waits to be taken.
    pub(crate) fn disk_queued(&self) -> bool {
        self.disk.as_ref().is_some_and(DiskStore::queued)
    }

    /// Whether retention may yet remove a segment, and a write be due with nothing published.
    pub(crate) fn disk_may_retain(&self) -> bool {
        self.disk.as_ref().is_some_and(DiskStore::may_retain)
    }

    /// Hands on what the write made durable. A failed write is taken again, and publishes are refused until one
    /// succeeds.
    ///
    /// Returns the event for the timeline when the write started or ended a run of failures.
    #[cfg(test)]
    pub(crate) fn disk_written(&mut self, result: std::io::Result<()>) -> Option<(&'static str, String)> {
        self.disk_written_plan(result, None)
    }

    pub(crate) fn disk_written_plan(
        &mut self,
        result: std::io::Result<()>,
        retry: Option<DiskWritePlan>,
    ) -> Option<(&'static str, String)> {
        let disk = self.disk.as_mut()?;
        let failing = disk.failing();
        let mut woken = BTreeSet::new();
        let written = disk.written_with_plan(result, retry);
        if !written.is_empty() {
            let mut store = lock(&self.store);
            for (key, batch) in written {
                if self.hub.commit_admitted(&key, &batch) {
                    let _ = store.append(&key, &batch);
                    woken.insert(key);
                }
            }
        }
        let told = match (failing, disk.failing()) {
            (None, Some(_)) => Some(("disk_failing", disk.stats().error.unwrap_or_default())),
            (Some(_), None) => Some(("disk_recovered", "a write succeeded".to_owned())),
            _ => None,
        };
        for key in woken {
            self.wake_key(&key);
        }
        told
    }

    pub fn cursor(&self, key: &StreamKey) -> Option<Cursor> {
        self.hub.cursor(key).ok().flatten()
    }

    /// What a wait for `at` to be visible waits on: `Ok(id)` of the key's open on disk, or `Err(cursor)`, the cursor
    /// now, of a stream not kept on disk, whose admitted records are visible at once.
    pub(crate) fn wait_open(&self, key: &StreamKey, at: Cursor) -> Result<Result<u64, Cursor>, StreamError> {
        if !self.originated.contains(key) {
            return Err(StreamError::UnknownStream);
        }
        let (open, generation, next) = match self.disk.as_ref().and_then(|d| d.open_of(key)) {
            Some((id, generation, next)) => (Ok(id), generation, next),
            None => {
                let cursor = self.cursor(key).ok_or(StreamError::UnknownStream)?;
                (Err(cursor), cursor.generation, cursor.sequence + 1)
            }
        };
        if at.generation != generation {
            return Err(RecoveryError::GenerationMismatch.into());
        }
        if at.sequence >= next {
            return Err(StreamError::InvalidOptions);
        }
        Ok(open)
    }

    /// The cursor once it is at or past `at` in the open on disk [`wait_open`](Self::wait_open) gave,
    /// `UnknownStream` once that open has ended, and `None` while its write is still to come.
    pub(crate) fn reached(&self, key: &StreamKey, at: Cursor, open: u64) -> Option<Result<Cursor, StreamError>> {
        if !self.disk.as_ref().and_then(|d| d.open_of(key)).is_some_and(|(id, ..)| id == open) {
            return Some(Err(StreamError::UnknownStream));
        }
        self.cursor(key).filter(|c| c.generation == at.generation && c.sequence >= at.sequence).map(Ok)
    }

    // ---- local subscribers ----

    /// What a subscription to the key replays from: its ring, with the namespace's history behind it on a key this
    /// node originates. A relay passes a start behind its ring on as `HistoryUnavailable`.
    fn history(&self, key: &StreamKey) -> Arc<dyn RecoverySource> {
        if self.originated.contains(key) { self.origin_history(key) } else { self.store.clone() }
    }

    /// What subscriptions to a key this node originates, or opens, replay from.
    fn origin_history(&self, key: &StreamKey) -> Arc<dyn RecoverySource> {
        match self.history.get(key.namespace()).cloned().or_else(|| self.disk.as_ref()?.history(key)) {
            Some(behind) => Arc::new(History { ring: self.store.clone(), behind }),
            None => self.store.clone(),
        }
    }

    /// The read a history source answered `Pending` for is in: the subscriptions that wait on it are driven again.
    pub fn history_ready(&mut self, key: &StreamKey) {
        if !self.hub.history_ready(key).is_empty() {
            self.wake_key(key);
        }
    }

    /// On a relay, subscribing to a stream this node does not have yet starts pulling it.
    pub fn subscribe(&mut self, key: &StreamKey, options: SubscribeOptions) -> Result<u64, StreamError> {
        self.ensure_stream(key)?;
        let id = match options.start {
            StartPosition::Live => self.hub.follow(&self.local, key, options)?,
            StartPosition::SnapshotThenLive => {
                let id = self.hub.subscribe(&self.local, key, options, Some(self.history(key)))?;
                if !self.hub.has_local_snapshot(key) {
                    self.ask_snapshot(key);
                }
                id
            }
            start => {
                let id = self.hub.subscribe(&self.local, key, options, Some(self.history(key)))?;
                self.want_from(key, Some((id, start.upstream())));
                id
            }
        };
        // A follower, `Live` or `FollowAfter`, that comes after the loss is told it too.
        if self.feeds.get(key).is_some_and(|f| f.lost_told) {
            self.hub.origin_lost(id);
        }
        match self.watchers.get_mut(key) {
            Some(ids) => ids.push(id),
            None => {
                self.watchers.insert(key.clone(), Watchers::new(id));
            }
        }
        self.wakes.reconcile();
        Ok(id)
    }

    /// Single-lookup poll for [`StreamMux`](crate::StreamMux), returning `(event, has_more, open)`.
    #[inline]
    pub(crate) fn poll_mux(&mut self, id: u64) -> (Option<StreamEvent>, bool, bool) {
        if let Ok(res) = self.hub.poll_mux_fast(id) {
            return res;
        }
        let event = self.poll(id);
        let open = self.hub.contains(id);
        let has_more = open && self.hub.is_pollable(id);
        (event, has_more, open)
    }

    /// `None` means nothing yet; check [`is_subscribed`](Self::is_subscribed) to tell that from the end.
    #[inline]
    pub fn poll(&mut self, id: u64) -> Option<StreamEvent> {
        if let Ok(event) = self.hub.poll_if_live(id) {
            return event;
        }
        if self.hub.reads_history(id) && !self.hub.pollable(id) {
            let _ = self.hub.drive_recovery(id, ReadBounds { max_records: usize::MAX, max_bytes: usize::MAX });
        }
        let ended = self.hub.subscription(id).filter(|(_, ended)| *ended).map(|(key, _)| key.clone());
        let event = self.hub.poll(id)?;
        if let Some(key) = ended {
            self.unwatch(&key, id);
        }
        Some(event)
    }

    pub fn is_subscribed(&self, id: u64) -> bool {
        self.hub.contains(id)
    }

    /// Drains all queued events for `id` into `dst` and returns whether `id` remains subscribed.
    #[inline]
    pub(crate) fn fill_inbox(&mut self, id: u64, dst: &mut VecDeque<StreamEvent>) -> bool {
        if let Ok(open) = self.hub.drain_live_into(id, dst) {
            return open;
        }
        while let Some(event) = self.poll(id) {
            dst.push_back(event);
        }
        self.is_subscribed(id)
    }

    pub fn unsubscribe(&mut self, id: u64) {
        let key = self.hub.subscription(id).map(|(key, _)| key.clone());
        self.hub.forget(id);
        if let Some(key) = key {
            self.unwatch(&key, id);
        }
    }

    fn unwatch(&mut self, key: &StreamKey, id: u64) {
        if let Some(ids) = self.watchers.get_mut(key)
            && ids.remove_id(id)
        {
            self.watchers.remove(key);
        }
        self.want_from(key, None);
        self.touch(key);
    }

    /// Asks for a stream this node has no position for from the earliest start a subscription or branch still open
    /// on it wants, and asks again when that moves: one that ended or moved on holds the others back no more.
    fn want_from(&mut self, key: &StreamKey, want: Option<(u64, StartPosition)>) {
        let Some(feed) = self.feeds.get_mut(key) else { return };
        if self.hub.cursor(key) != Ok(None) {
            return;
        }
        let hub = &self.hub;
        feed.wants.retain(|id, _| hub.subscription(*id).is_some_and(|(_, done)| !done));
        feed.wants.extend(want);
        let from = feed.wants.values().fold(StartPosition::Live, |from, &s| if earlier(s, from) { s } else { from });
        if from != feed.wanted_from {
            feed.wanted_from = from;
            self.rebranch_all(key);
        }
    }

    /// Only an origin holds a stream's state: a relay asks its parents for it.
    fn ask_snapshot(&mut self, key: &StreamKey) {
        let Some(feed) = self.feeds.get_mut(key).filter(|f| !f.wants_snapshot) else { return };
        feed.wants_snapshot = true;
        self.rebranch_all(key);
    }

    fn rebranch_all(&mut self, key: &StreamKey) {
        let Some(feed) = self.feeds.get(key) else { return };
        for link in feed.links().cloned().collect::<Vec<_>>() {
            self.rebranch(key, &link);
        }
    }

    fn ensure_stream(&mut self, key: &StreamKey) -> Result<(), StreamError> {
        if self.hub.has_stream(key) {
            self.touch(key);
            return Ok(());
        }
        if self.claimed(key) {
            let (ns, max) = (key.namespace(), self.limits(key).and_then(|l| l.parked_keys).unwrap_or(PARKED_KEYS));
            let parked = self.parked.range(StreamKey::new(ns, "")..).take_while(|k| k.namespace() == ns);
            if parked.take(max).count() >= max {
                return Err(StreamError::LimitExceeded);
            }
            // No parent: it waits for this node to open it, however long that takes.
            self.hub.open_relay_stream(&self.local, key, DeliveryPolicy::ReplayRequired)?;
            self.parked.insert(key.clone());
            // Let go at the next reconcile should no want hold it.
            self.crossed.insert(key.clone());
            self.wakes.reconcile();
            return Ok(());
        }
        if !self.cfg.relays(key) {
            return Err(StreamError::UnknownStream);
        }
        let policy = self.relay_policy(key);
        self.hub.open_relay_stream(&self.local, key, policy)?;
        self.feeds.insert(key.clone(), Feed::default());
        self.feed_keys.insert(key.clone());
        self.touch(key);
        Ok(())
    }

    // ---- demand of the on-demand namespaces ----

    /// Tells the keys whose demand started, and those whose demand ended a linger ago, and lets go of a parked key
    /// as soon as nothing wants it.
    fn settle_demand(&mut self, now: Instant) {
        self.crossed.extend(self.hub.take_crossed());
        while self.lingers.first().is_some_and(|(at, _)| *at <= now) {
            self.crossed.extend(self.lingers.pop_first().map(|(_, key)| key));
        }
        for key in std::mem::take(&mut self.crossed) {
            let Some(&linger) = self.cfg.on_demand.get(key.namespace()) else { continue };
            if self.hub.demand_count(&key) > 0 {
                match self.wanted.get(&key).copied() {
                    Some(None) => {}
                    // Wanted again within its linger.
                    Some(Some(since)) => {
                        self.wanted.insert(key.clone(), None);
                        self.lingers.remove(&(since + linger, key));
                    }
                    // Asked again, so a key the application has finished with, or another node opens now, is not told.
                    None if self.claimed(&key) => {
                        self.wanted.insert(key.clone(), None);
                        self.tell(&key, true);
                    }
                    None => self.disown(&key),
                }
                continue;
            }
            // The placeholder goes now, so its stream slot comes back at once: a want within the linger parks it again.
            if self.parked.remove(&key) {
                let _ = self.hub.close_stream(&self.local, &key, EndReason::StreamClosed);
            }
            // Not told: a key parked for a want refused after all.
            if let Some(since) = self.wanted.get_mut(&key) {
                let since = *since.get_or_insert(now);
                if now < since + linger {
                    self.lingers.insert((since + linger, key));
                    continue;
                }
                self.wanted.remove(&key);
                self.tell(&key, false);
            }
        }
    }

    /// Whether this node opens the key: one of an on-demand namespace that its claim, if any, takes.
    fn claimed(&self, key: &StreamKey) -> bool {
        let ns = key.namespace();
        self.cfg.on_demand.contains_key(ns) && self.claims.get(ns).is_none_or(|claim| claim(key))
    }

    /// Forgets that the key is wanted, and its linger: whether it was.
    fn unwant(&mut self, key: &StreamKey) -> bool {
        let Some(since) = self.wanted.remove(key) else { return false };
        if let (Some(since), Some(linger)) = (since, self.cfg.on_demand.get(key.namespace())) {
            self.lingers.remove(&(since + *linger, key.clone()));
        }
        true
    }

    /// A key not open here that this node no longer opens: told [`Demand::Unwanted`] if it was told wanted, and its
    /// followers, its children's among them, ask a parent instead, as after a close.
    fn disown(&mut self, key: &StreamKey) {
        if self.unwant(key) {
            self.tell(key, false);
        }
        if self.parked.remove(key) {
            let _ = self.end_stream(key, true);
        } else if !self.hub.has_stream(key) {
            self.repull(key, None);
        }
    }

    /// Asks the claims again, as each membership change does; call it when what a claim reads changes otherwise. A key
    /// waiting here for its open that the claim no longer takes is let go, and its followers and children ask a parent
    /// instead. A key pulled from a parent that the claim takes now is pulled no more: its followers wait for this
    /// node's open, and it is told [`Demand::Wanted`] while it is wanted. So is a wanted key with no stream here, whose
    /// followers wait with nothing to pull from: let go, or closed, while the claim refused it. A key open here stays
    /// open: the application closes it.
    pub fn reclaim(&mut self) {
        let claims = &self.claims;
        let asked = |key: &&StreamKey| claims.contains_key(key.namespace());
        let pulled: Vec<StreamKey> = self.feed_keys.iter().filter(asked).cloned().collect();
        let waiting: BTreeSet<StreamKey> =
            self.parked.iter().chain(self.wanted.keys()).filter(asked).cloned().collect();
        let unheld: Vec<StreamKey> =
            self.hub.demanded().filter(asked).filter(|key| !self.hub.has_stream(key)).cloned().collect();
        for key in unheld {
            if self.claimed(&key) {
                self.crossed.insert(key);
                self.wakes.reconcile();
            }
        }
        for key in pulled {
            if self.claimed(&key) {
                let _ = self.end_stream(&key, false);
                self.unfeed(&key);
                self.crossed.insert(key);
            }
        }
        for key in waiting {
            if !self.originated.contains(&key) && !self.claimed(&key) {
                self.disown(&key);
            }
        }
    }

    fn tell(&mut self, key: &StreamKey, wanted: bool) {
        let ns = key.namespace();
        if self.told.range(StreamKey::new(ns, "")..).next().is_none_or(|(k, _)| k.namespace() != ns) {
            self.wakes.demand(ns);
        }
        if self.told.remove(key).is_none() {
            self.told.insert(key.clone(), wanted);
        }
    }

    /// The keys of an on-demand namespace told wanted, those that wait out their linger among them, in key order. Then
    /// [`take_demand`](Self::take_demand) gives the changes after it. `InvalidOptions` for a namespace not on demand.
    pub fn wanted(&mut self, namespace: &str) -> Result<Vec<StreamKey>, StreamError> {
        if !self.cfg.on_demand.contains_key(namespace) {
            return Err(StreamError::InvalidOptions);
        }
        self.take_demand(namespace);
        let from = StreamKey::new(namespace, "");
        Ok(self.wanted.range(from..).map(|(k, _)| k).take_while(|k| k.namespace() == namespace).cloned().collect())
    }

    /// The changes to an on-demand namespace's demand since the last call, or since [`wanted`](Self::wanted), in key
    /// order and at most one per key: a change undone before it is taken is not told.
    pub fn take_demand(&mut self, namespace: &str) -> Vec<Demand> {
        let from = StreamKey::new(namespace, "");
        let keys: Vec<StreamKey> =
            self.told.range(from..).map(|(k, _)| k).take_while(|k| k.namespace() == namespace).cloned().collect();
        let told = keys.into_iter().map(|key| (self.told.remove(&key), key));
        told.map(|(wanted, key)| if wanted == Some(true) { Demand::Wanted(key) } else { Demand::Unwanted(key) })
            .collect()
    }

    // ---- downstream: this node as a parent ----

    /// `peer` is the authenticated peer, never something from the message.
    pub fn handle_interest(
        &mut self,
        peer: &PeerId,
        interest: Interest,
        now: Instant,
    ) -> Result<Vec<Answer>, StreamError> {
        if peer.node == self.local.node {
            return Err(StreamError::Forbidden);
        }
        if self.downstream.get(&peer.node).is_some_and(|d| d.peer != *peer) {
            self.drop_downstream(&peer.node);
        }
        let held = self.downstream.get_mut(&peer.node).map_or(0, |d| {
            d.heard = now;
            d.revision
        });
        if interest.revision < held {
            return Err(StreamError::StaleRevision);
        }
        if interest.base != held && !matches!(interest.whole, Some((None, _))) {
            return Err(StreamError::OutOfSync);
        }
        let Interest { revision, whole, wants, mut drops, .. } = interest;
        if whole.is_none() && wants.is_empty() && drops.is_empty() {
            return Ok(Vec::new());
        }
        if let Some((Some(from), Some(to))) = &whole
            && from >= to
        {
            return Err(StreamError::InvalidOptions);
        }
        self.hub.open_session(peer)?;
        let entry = self.downstream.get_or_insert_with(peer.node.clone(), || Downstream {
            peer: peer.clone(),
            heard: now,
            revision: 0,
            branches: HashMap::default(),
            lanes: Default::default(),
        });
        entry.revision = revision;
        if let Some((from, to)) = &whole {
            let wanted: HashSet<&StreamKey, IdHash> = wants.iter().map(|w| &w.key).collect();
            #[expect(
                clippy::disallowed_methods,
                reason = "sorted by key immediately below so drops stay deterministic"
            )]
            let mut extra: Vec<StreamKey> = entry
                .branches
                .keys()
                .filter(|k| {
                    from.as_ref().is_none_or(|f| *k > f) && to.as_ref().is_none_or(|t| *k <= t) && !wanted.contains(k)
                })
                .cloned()
                .collect();
            extra.sort();
            drops.extend(extra);
        }
        for key in &drops {
            self.drop_branch(&peer.node, key);
        }
        let mut statuses = Vec::with_capacity(wants.len());
        for want in &wants {
            let existing = self.downstream.get(&peer.node).expect("inserted above").branches.get(&want.key).copied();
            if let Some((epoch, id)) = existing {
                if epoch == want.epoch && self.hub.contains(id) {
                    statuses.push(self.answer(&want.key));
                    continue;
                }
                self.drop_branch(&peer.node, &want.key);
            }
            match self.open_branch(peer, want, now) {
                Ok(id) => {
                    let lane = self.cfg.lane(&want.key);
                    let entry = self.downstream.get_mut_arc(&peer.node).expect("inserted above");
                    entry.branches.insert(want.key.clone(), (want.epoch, id));
                    // A channel's number is new to the child on every lane: from 1 for each boot of this node.
                    let channel = entry.lanes[lane as usize].get_or_insert_with(|| {
                        self.next_channel += 1;
                        Channel { channel: self.next_channel - 1, ..Default::default() }
                    });
                    channel.ready.insert(id);
                    channel.branches.insert(id, want.epoch);
                    match self.fed.get_mut(&want.key) {
                        Some(fed) => fed.push((peer.node.clone(), id)),
                        None => {
                            self.fed.insert(want.key.clone(), FedBranches::new(lane, (peer.node.clone(), id)));
                        }
                    }
                    statuses.push(self.answer(&want.key));
                }
                Err(status) => statuses.push(status.into()),
            }
        }
        let entry = self.downstream.get(&peer.node).expect("inserted above");
        if entry.branches.is_empty() {
            // A child that wants nothing holds nothing here: no entry, no session.
            self.drop_downstream(&peer.node);
            let _ = self.hub.expire_session(peer);
        } else {
            entry.wake_lanes(&mut self.wakes);
        }
        self.wakes.reconcile();
        Ok(statuses)
    }

    fn upstream(&self, key: &StreamKey) -> &[Arc<str>] {
        self.feeds.get(key).map_or(&[], Feed::upstream)
    }

    /// Tells the children of a stream whose upstream path, origin flag, or origin epoch is no longer the one they were told.
    fn announce(&mut self, key: &StreamKey) {
        let Some(feed) = self.feeds.get_mut(key) else { return };
        let next: (Arc<[Arc<str>]>, bool, u64) = match feed.upstream_info() {
            Some((p, orig, oe)) if **p == *feed.told.0 && orig == feed.told.1 && oe == feed.told.2 => return,
            Some((p, orig, oe)) => (p.clone(), orig, oe),
            None if feed.told.0.is_empty() && !feed.told.1 && feed.told.2 == feed.origin_epoch => return,
            None => (Arc::from([]), false, feed.origin_epoch),
        };
        feed.told = next;
        let Some(fed) = self.fed.get(key) else { return };
        let lane = fed.lane;
        for (node, _) in fed.iter() {
            let channel = self.downstream.get_mut_arc(node).and_then(|d| d.lane(lane));
            if channel.is_some_and(|channel| channel.paths.insert(key.clone())) {
                self.wakes.peer(node, lane);
            }
        }
    }

    /// Checks whether `node` is authorized to originate (`Access::Publish`) `key`.
    fn origin_allowed(&self, node: &Arc<str>, key: &StreamKey) -> bool {
        let peer = PeerId { node: node.clone(), incarnation: 0 };
        self.hub.check_peer(&peer, key, Access::Publish)
    }

    /// Records or clears the verified transport principal for `node`.
    pub fn set_peer_principal(&mut self, node: Arc<str>, principal: Option<Arc<str>>) {
        self.hub.set_peer_principal(node, principal);
    }

    /// Swaps or mutates the stream authorizer, synchronously revoking unauthorized downstream branches
    /// and refusing relayed feeds whose verified origin is no longer allowed to publish.
    pub fn update_authorizer(&mut self, change: impl FnOnce(&mut A), now: Instant) {
        self.hub.update_authorizer(change);
        #[expect(clippy::disallowed_methods, reason = "sorted immediately below so iteration order is deterministic")]
        let mut keys: Vec<StreamKey> = self.originated.iter().chain(self.feed_keys.iter()).cloned().collect();
        keys.sort();
        for key in &keys {
            self.wake_key(key);
        }
        let mut denied_origins: Vec<(StreamKey, PeerId, u32)> = Vec::new();
        for key in &keys {
            let Some(feed) = self.feeds.get(key) else { continue };
            for link in feed.links() {
                if let Some((path, true, _)) = feed.path_info(link.epoch)
                    && !path.first().is_some_and(|orig| self.origin_allowed(orig, key))
                {
                    denied_origins.push((key.clone(), link.peer.clone(), link.epoch));
                }
            }
        }
        for (key, parent, epoch) in denied_origins {
            self.refuse_origin(&key, &parent, epoch, now);
        }
    }

    /// A parent's path for one link: a loop, unauthorized origin, or strictly older origin epoch refuses the parent;
    /// anything else is kept, passed on, and releases any items held waiting for the path.
    #[allow(clippy::too_many_arguments)]
    fn learn_path(
        &mut self,
        key: &StreamKey,
        parent: &PeerId,
        epoch: u32,
        path: Vec<Arc<str>>,
        origin: bool,
        origin_epoch: u64,
        now: Instant,
    ) {
        if path.len() >= MAX_PATH || path.contains(&self.me) {
            return self.refuse(key, parent, epoch, Status::Loop, now);
        }
        if origin && !path.first().is_some_and(|orig| self.origin_allowed(orig, key)) {
            return self.refuse_origin(key, parent, epoch, now);
        }
        let can_release = origin || self.origin_allowed(&parent.node, key);
        let mut stale_current: Option<Link> = None;
        let held = {
            let Some(feed) = self.feeds.get_mut(key) else { return };
            // Only a path from an origin shows an epoch: a parent with none, as a relay that lost its own, shows none
            // and passes on no fence above this node's.
            let before = feed.origin_epoch;
            feed.show(parent, origin.then_some(origin_epoch), now);
            if feed.origin_epoch < before {
                // The parents refused behind the old fence are asked again on this turn, not at their backoff.
                self.dirty.insert(key.clone());
                self.wakes.reconcile();
            }
            let origin_epoch = if origin { origin_epoch } else { origin_epoch.min(feed.origin_epoch) };
            feed.set_peer_epoch(parent, origin_epoch);
            if origin_epoch < feed.origin_epoch {
                return self.refuse_inner(key, parent, epoch, Status::GenerationMismatch, now, false);
            }
            if origin_epoch > before
                && let Some(cur) = &feed.current
                && cur.epoch != epoch
                && feed.path_info(cur.epoch).is_some_and(|(_, _, oe)| oe < origin_epoch)
            {
                stale_current = Some(cur.clone());
            }
            feed.refused_remove(parent);
            let cur_epoch = feed.current.as_ref().map(|l| l.epoch);
            let join_epoch = feed.joining.as_ref().map(|l| l.epoch);
            let live = |e: u32| cur_epoch == Some(e) || join_epoch == Some(e);
            if live(epoch) {
                let shared: Arc<[Arc<str>]> = Arc::from(path);
                if !feed.source.iter().skip(1).any(|n| shared.first() == Some(n)) {
                    feed.source = shared.clone();
                }
                feed.set_path(epoch, shared, origin, origin_epoch);
            }
            feed.retain_live();
            if live(epoch) && can_release { feed.take_held(epoch) } else { None }
        };
        if let Some(stale) = stale_current {
            self.refuse_inner(key, &stale.peer, stale.epoch, Status::GenerationMismatch, now, false);
            // If the higher-epoch link was `joining`, promote it immediately to `current`.
            if let Some(feed) = self.feeds.get_mut(key)
                && feed.current.is_none()
                && feed.joining.as_ref().is_some_and(|j| j.matches(parent, epoch))
            {
                feed.current = feed.joining.take();
                self.stats.switches += 1;
                self.touch(key);
            }
        }
        self.announce(key);
        if let Some(items) = held {
            for item in items {
                self.apply_verified_item(key, parent, epoch, item, now);
            }
            self.flush_store();
        }
    }

    fn answer(&self, key: &StreamKey) -> Answer {
        let local_epoch = self.origin_epochs.get(key).copied().unwrap_or(0);
        let (path, origin, origin_epoch) = path_through(self.feeds.get(key), &self.me, local_epoch);
        Answer { status: Status::Ok, path, origin, origin_epoch }
    }

    fn open_branch(&mut self, peer: &PeerId, want: &Want, now: Instant) -> Result<u64, Status> {
        self.hub.allowed(peer, &want.key, Access::Subscribe).map_err(|_| Status::Forbidden)?;
        if want.snapshot {
            self.hub.allowed(peer, &want.key, Access::Snapshot).map_err(|_| Status::Forbidden)?;
        }
        self.ensure_stream(&want.key).map_err(|e| match e {
            StreamError::UnknownStream => Status::UnknownStream,
            _ => Status::LimitExceeded,
        })?;
        let cut = self.hub.cursor(&want.key).ok().flatten();
        if let Some(feed) = self.feeds.get(&want.key)
            && feed
                .orphaned_since
                .is_some_and(|since| now.duration_since(since) >= self.cfg.timings(&want.key).upstream_timeout)
        {
            return Err(Status::Unavailable);
        }
        // A child ahead of this node starts live: what it already has is dropped by position, and one on a newer
        // generation refuses this node's Ready as behind the origin. So does a child asking before this node has a
        // position: the parents are asked from the child's start.
        let start = match (want.start, cut) {
            (StartPosition::After(after), Some(cut)) if after.generation < cut.generation => {
                return Err(Status::GenerationMismatch);
            }
            (StartPosition::After(after), Some(cut))
                if after.generation == cut.generation && after.sequence < cut.sequence =>
            {
                want.start
            }
            (StartPosition::First, Some(_)) => want.start,
            // Waits for this node to open the key, and replays from the open's history if the open is past it.
            (StartPosition::After(_) | StartPosition::First, None) if self.parked.contains(&want.key) => want.start,
            _ => StartPosition::Live,
        };
        let options = SubscribeOptions {
            start,
            slow_consumer: SlowConsumerPolicy::Reset,
            limits: self.cfg.branch_for(&want.key),
        };
        let id = self.hub.subscribe(peer, &want.key, options, Some(self.history(&want.key))).map_err(|e| match e {
            // Subscribe and Snapshot passed above, and the start is `After` or `First`: only Replay was denied. A start
            // this node may not replay is one it cannot give, so the child takes the stream live, as from a parent
            // without the history, and does not ask for the position forever.
            StreamError::Forbidden => Status::HistoryUnavailable,
            StreamError::Recovery(RecoveryError::HistoryUnavailable) => Status::HistoryUnavailable,
            StreamError::Recovery(RecoveryError::GenerationMismatch) => Status::GenerationMismatch,
            StreamError::LimitExceeded | StreamError::QuotaExceeded { .. } => Status::LimitExceeded,
            _ => Status::Unavailable,
        })?;
        // Only a child that may replay can make this node pull history for it.
        if self.hub.allowed(peer, &want.key, Access::Replay).is_ok() {
            self.want_from(&want.key, Some((id, want.start)));
        }
        if want.snapshot && self.hub.want_snapshot(id) {
            self.ask_snapshot(&want.key);
        }
        Ok(id)
    }

    /// The boot of a downstream node with a channel on `lane`.
    pub fn downstream_peer(&self, node: &str, lane: Lane) -> Option<&PeerId> {
        self.downstream.get(node).filter(|d| d.lanes[lane as usize].is_some()).map(|d| &d.peer)
    }

    /// The number of a downstream node's channel on `lane`: a new one each time the node is dropped and asks again.
    pub fn downstream_channel(&self, node: &str, lane: Lane) -> Option<u64> {
        self.downstream.get(node)?.lanes[lane as usize].as_ref().map(|c| c.channel)
    }

    pub fn downstream_peers(&self) -> Vec<PeerId> {
        self.downstream.values().map(|d| d.peer.clone()).collect()
    }

    /// The next push for one downstream node on one lane, with its id on that channel: first a push to send again
    /// after a go-back, byte for byte, in seq order; then a new one while the channel's window and the node-wide cap
    /// leave room, taking a stream's events only while what it has in flight is under half its branch. `rtt` is the
    /// round trip to the node, `None` before one is known: the window is then its floor. A push carries the
    /// namespaces of `lane` only.
    pub fn next_push(
        &mut self,
        node: &str,
        lane: Lane,
        now: Instant,
        rtt: Option<Duration>,
    ) -> Option<(PushId, Bytes)> {
        let (id, push, wire_len) = self.next_push_plan(node, lane, now, rtt)?;
        Some((id, wire::encode_push_with_len(id.channel, id.seq, &push, wire_len)))
    }

    /// [`next_push`](Self::next_push) before it is encoded, with its encoded length: a node encodes it once the
    /// core's lock is free, so the pumps of a stream's children encode side by side.
    pub(crate) fn next_push_plan(
        &mut self,
        node: &str,
        lane: Lane,
        now: Instant,
        rtt: Option<Duration>,
    ) -> Option<(PushId, Arc<Push>, usize)> {
        let plan = self.plan_push(node, lane, now, rtt);
        // Nothing to send, whichever way: the channel's next publish wakes its pump again.
        if plan.is_none()
            && let Some(channel) = self.downstream.get_mut(node).and_then(|d| d.lane(lane))
        {
            channel.peer_woken = false;
        }
        plan
    }

    fn plan_push(
        &mut self,
        node: &str,
        lane: Lane,
        now: Instant,
        rtt: Option<Duration>,
    ) -> Option<(PushId, Arc<Push>, usize)> {
        let entry = self.downstream.get_mut(node)?.lane(lane)?;
        entry.rtt = rtt;
        if let Some(push) = entry.unacked.get_mut(entry.sent) {
            (push.sent_at, push.delivered) = (now, entry.delivered);
            entry.sent += 1;
            if !std::mem::take(&mut push.unsent) {
                entry.resent += 1;
                self.stats.push_resent += 1;
            }
            let id = PushId { channel: entry.channel, seq: entry.acked + entry.sent as u64, round: entry.round };
            return Some((id, push.push.clone(), push.wire_len));
        }
        // The first push in flight always goes, so a channel is never slower than one push per round trip. Another
        // goes while at least half a push fits the window and the node-wide cap, and the last one was not `drained`
        // (unless the round trip is `no_delay_rtt` or longer): a smaller one would cost a call for little.
        let (mut budget, least) = (self.cfg.max_push_bytes, self.cfg.max_push_bytes / 2);
        if !entry.unacked.is_empty() {
            entry.window = entry.window(&self.cfg, now);
            budget = budget.min(entry.window.saturating_sub(entry.inflight));
            let no_delay = rtt.zip(self.cfg.no_delay_rtt).is_some_and(|(rtt, at)| rtt >= at);
            let waits = !entry.ready.is_empty() || !entry.paths.is_empty();
            if !waits
                || (!no_delay && entry.drained == Some(self.hub.terminals()))
                || entry.unacked.len() >= MAX_PUSHES_IN_FLIGHT
                || budget < least
            {
                return None;
            }
            let (room, slots) = self.cap_room(node, lane);
            if slots == 0 || room < least {
                // Once a wait: a channel asked again before the cap frees room still waits the same wait.
                let peer_node = self.downstream.get(node).expect("looked up above").peer.node.clone();
                if self.capped.insert((peer_node, lane)) {
                    self.stats.push_capped += 1;
                }
                return None;
            }
            budget = budget.min(room);
        }
        let Self { hub, downstream, cfg, stats, feeds, origin_epochs, me, scratch_pass, .. } = self;
        let Downstream { branches, lanes, .. } = downstream.get_mut(node).expect("looked up above");
        let entry = lanes[lane as usize].as_mut().expect("looked up above");
        let half = |key: &StreamKey, f: QueueUsage| {
            let b = cfg.branch_for(key);
            f.bytes >= b.max_bytes / 2 || f.records >= b.max_records / 2 || f.events >= b.max_events / 2
        };
        let init_cap = (entry.ready.len() + entry.paths.len()).min(cfg.max_push_items);
        let (mut push, mut encoded, mut bytes) = (Push { items: Vec::with_capacity(init_cap) }, wire::PUSH_HEADER, 0);
        while let Some(key) = entry.paths.pop_first() {
            let Some((epoch, _)) = branches.get(&key) else { continue };
            let local_epoch = origin_epochs.get(&key).copied().unwrap_or(0);
            let (path, origin, origin_epoch) = path_through(feeds.get(&key), me, local_epoch);
            let len = wire::item_len(&key, wire::path_len_with_epoch(&path, origin_epoch), 0);
            if push.items.len() >= cfg.max_push_items || encoded + len > budget {
                entry.paths.insert(key);
                break;
            }
            encoded += len;
            push.items.push((key, *epoch, Item::Path { path, origin, origin_epoch }));
        }
        // One item from each ready branch per pass, from where the last push stopped.
        // It ends full, or once every ready branch in a row had nothing that could go: the ones with
        // something may lie anywhere past the ones without.
        let (mut records_out, mut done, mut stopped, mut idle) = (0, Vec::new(), None, 0);
        // What each stream's events take of its branch, one charge each: its records are what the push holds of it.
        let mut charges: Vec<(u64, QueueUsage)> = Vec::with_capacity(init_cap);
        let mut charge_idx: Option<HashMap<u64, usize, IdHash>> = None;
        let mut pass_num = 0usize;
        // One ready branch, as when a stream fans out to many children: the passes below, without what each costs
        // to find the one branch again and its charge so far.
        if entry.ready.len() == 1 && push.items.len() < cfg.max_push_items {
            scratch_pass.clear();
            entry.ready.collect_from(entry.resume, 1, scratch_pass);
            if let Some(&id) = scratch_pass.first() {
                entry.resume = id + 1;
                if let Some(probe0) = hub.probe_branch(id) {
                    let key = probe0.key.clone();
                    let bare = wire::item_len(&key, 0, 0);
                    let epoch = entry.branches.get(&id).copied().unwrap_or(0);
                    let mut total_charge = QueueUsage::default();
                    let mut took = 0usize;
                    while push.items.len() < cfg.max_push_items {
                        let Some(probe) = hub.probe_branch(id) else {
                            entry.ready.remove(id);
                            break;
                        };
                        let Some(room) = budget.checked_sub(encoded + bare) else {
                            stopped.get_or_insert(id);
                            break;
                        };
                        if !probe.ended && !entry.unacked.is_empty() && half(&key, probe.inflight) {
                            entry.ready.remove(id);
                            break;
                        }
                        let mut next_size = probe.next_size;
                        if probe.reads_history && !probe.pollable {
                            let max_records = (cfg.hub.max_batch_records - took).min(room / 8);
                            if max_records == 0 {
                                stopped.get_or_insert(id);
                                break;
                            }
                            let _ =
                                hub.drive_recovery(id, ReadBounds { max_records, max_bytes: room - 4 * max_records });
                            next_size = hub.next_size(id);
                        }
                        let Some((mut size, records)) = next_size else {
                            if !hub.reads_history(id) {
                                entry.ready.remove(id);
                            }
                            break;
                        };
                        if records == 0 && wire::PUSH_HEADER + bare + size > cfg.max_push_bytes {
                            hub.end(id, EndReason::SlowConsumer);
                            size = 0;
                        }
                        if size + 4 * records > room || took + records > cfg.hub.max_batch_records {
                            stopped.get_or_insert(id);
                            break;
                        }
                        let Some((event, charge, more)) = hub.poll_charged_more(id) else { break };
                        if !more {
                            entry.ready.remove(id);
                        }
                        let item = match event {
                            StreamEvent::Ready { start: Some(start) } => Item::Ready(start),
                            StreamEvent::Batch(batch) => Item::Batch(batch),
                            StreamEvent::CaughtUp { .. } => Item::CaughtUp,
                            StreamEvent::ResetRequired(reason) => Item::Reset(reason),
                            StreamEvent::End(reason) => Item::End(reason),
                            StreamEvent::Snapshot(snapshot) => Item::Snapshot(snapshot),
                            _ => {
                                if charge != QueueUsage::default() && hub.discharge(id, charge) {
                                    entry.ready.insert(id);
                                }
                                // On while it is ready, as the passes below go.
                                if entry.ready.is_empty() {
                                    break;
                                }
                                continue;
                            }
                        };
                        total_charge.add(charge);
                        took += charge.records;
                        encoded += bare + size + 4 * records;
                        bytes += size;
                        records_out += records;
                        if matches!(item, Item::Reset(_) | Item::End(_)) {
                            done.push(key.clone());
                        }
                        push.items.push((key.clone(), epoch, item));
                        if !more {
                            break;
                        }
                    }
                    if total_charge != QueueUsage::default() {
                        charges.push((id, total_charge));
                    }
                } else {
                    entry.ready.remove(id);
                }
            }
            idle = entry.ready.len();
        }
        while push.items.len() < cfg.max_push_items && idle < entry.ready.len() {
            let room = cfg.max_push_items - push.items.len();
            scratch_pass.clear();
            entry.ready.collect_from(entry.resume, room, scratch_pass);
            if pass_num > 0 && charge_idx.is_none() && charges.len() > 16 {
                charge_idx = Some(charges.iter().enumerate().map(|(i, (id, _))| (*id, i)).collect());
            }
            for &id in scratch_pass.iter() {
                (entry.resume, idle) = (id + 1, idle + 1);
                let Some(probe) = hub.probe_branch(id) else {
                    entry.ready.remove(id);
                    continue;
                };
                let bare = wire::item_len(probe.key, 0, 0);
                let ended = probe.ended;
                let inflight = probe.inflight;
                let reads_history = probe.reads_history;
                let pollable = probe.pollable;
                let mut next_size = probe.next_size;
                // What a batch may still add: the push never outgrows its budget encoded.
                let Some(room) = budget.checked_sub(encoded + bare) else {
                    stopped.get_or_insert(id);
                    continue;
                };
                // Half its branch in flight: the rest waits in the branch, where a child that falls behind fills it. The
                // answer that gives a charge back makes it ready again.
                if !ended && !entry.unacked.is_empty() && half(probe.key, inflight) {
                    entry.ready.remove(id);
                    continue;
                }
                let took = if pass_num == 0 {
                    0
                } else if let Some(map) = &charge_idx {
                    map.get(&id).map_or(0, |&i| charges[i].1.records)
                } else {
                    charges.iter().find(|(cid, _)| *cid == id).map_or(0, |(_, c)| c.records)
                };
                if reads_history && !pollable {
                    let max_records = (cfg.hub.max_batch_records - took).min(room / 8);
                    if max_records == 0 {
                        stopped.get_or_insert(id);
                        continue;
                    }
                    let _ = hub.drive_recovery(id, ReadBounds { max_records, max_bytes: room - 4 * max_records });
                    next_size = hub.next_size(id);
                }
                let Some((mut size, records)) = next_size else {
                    if !hub.reads_history(id) {
                        entry.ready.remove(id);
                    }
                    continue;
                };
                // A state too large for this node's pushes, whose parent's were larger: the child cannot have it here.
                if records == 0 && wire::PUSH_HEADER + bare + size > cfg.max_push_bytes {
                    hub.end(id, EndReason::SlowConsumer);
                    size = 0;
                }
                // Nor one full batch of records of a stream, which every branch holds, so a whole push fits an empty
                // one.
                if size + 4 * records > room || took + records > cfg.hub.max_batch_records {
                    stopped.get_or_insert(id);
                    continue;
                }
                let key = hub.subscription(id).expect("sized above").0.clone();
                let Some((event, charge, more)) = hub.poll_charged_more(id) else { continue };
                if !more {
                    entry.ready.remove(id);
                }
                let item = match event {
                    StreamEvent::Ready { start: Some(start) } => Item::Ready(start),
                    StreamEvent::Batch(batch) => Item::Batch(batch),
                    StreamEvent::CaughtUp { .. } => Item::CaughtUp,
                    StreamEvent::ResetRequired(reason) => Item::Reset(reason),
                    StreamEvent::End(reason) => Item::End(reason),
                    StreamEvent::Snapshot(snapshot) => Item::Snapshot(snapshot),
                    _ => {
                        if charge != QueueUsage::default() && hub.discharge(id, charge) {
                            entry.ready.insert(id);
                        }
                        idle = 0;
                        continue;
                    }
                };
                if charge != QueueUsage::default() {
                    if pass_num == 0 {
                        charges.push((id, charge));
                    } else if let Some(map) = &mut charge_idx {
                        if let Some(&idx) = map.get(&id) {
                            charges[idx].1.add(charge);
                        } else {
                            let idx = charges.len();
                            charges.push((id, charge));
                            map.insert(id, idx);
                        }
                    } else if let Some((_, existing)) = charges.iter_mut().find(|(cid, _)| *cid == id) {
                        existing.add(charge);
                    } else {
                        charges.push((id, charge));
                    }
                }
                idle = 0;
                encoded += bare + size + 4 * records;
                bytes += size;
                records_out += records;
                if matches!(item, Item::Reset(_) | Item::End(_)) {
                    done.push(key.clone());
                }
                let epoch = entry.branches.get(&id).copied().unwrap_or(0);
                push.items.push((key, epoch, item));
            }
            pass_num += 1;
        }
        // A branch whose next batch did not fit goes first next time: an empty push holds any batch.
        if let Some(id) = stopped {
            entry.resume = id;
        }
        if push.items.is_empty() {
            return None;
        }
        // Under half a push, and nothing left out for room: a branch reading back from its ring has more each pass.
        let drained =
            encoded < least && stopped.is_none() && entry.paths.is_empty() && push.items.len() < cfg.max_push_items;
        entry.drained = drained.then(|| hub.terminals());
        stats.pushes_out += 1;
        stats.push_bytes_out += bytes as u64;
        entry.pushed_bytes += bytes as u64;
        entry.pushed_records += records_out as u64;
        let seq = entry.acked + entry.unacked.len() as u64 + 1;
        let wire_len = wire::exact_push_len(&push);
        let push = Arc::new(push);
        let (sent_at, delivered) = (now, entry.delivered);
        entry.unacked.push_back(Unacked { push: push.clone(), wire_len, charges, sent_at, delivered, unsent: false });
        (entry.inflight, entry.sent) = (entry.inflight + wire_len, entry.sent + 1);
        entry.waiting.get_or_insert(now);
        let id = PushId { channel: entry.channel, seq, round: entry.round };
        for key in done {
            self.drop_branch(node, &key);
        }
        Some((id, push, wire_len))
    }

    /// Every channel, with its child and lane.
    fn channels(&self) -> impl Iterator<Item = (&Downstream, Lane, &Channel)> {
        self.downstream.values().flat_map(|d| d.each().map(move |(lane, c)| (d, lane, c)))
    }

    /// Room under the node-wide cap for one more push to `node` on `lane`: bytes, and call slots. Of the cap, each busy
    /// channel may hold its share past its first push, the cap over the number of busy channels; more only while what is
    /// left keeps every other busy channel its share.
    fn cap_room(&self, node: &str, lane: Lane) -> (usize, usize) {
        let mut held = (0usize, 0usize);
        let mut busy_count = 0usize;
        let mut mine = (0usize, 0usize);
        let mut inline_others = [(0usize, 0usize); 32];
        let mut inline_len = 0usize;
        let mut extra_others: Vec<(usize, usize)> = Vec::new();
        // Single pass over all channels.
        for (d, l, c) in self.channels() {
            let pf = c.past_first();
            held.0 += pf.0;
            held.1 += pf.1;
            if c.busy() {
                busy_count += 1;
                if (&*d.peer.node, l) == (node, lane) {
                    mine = pf;
                } else if inline_len < inline_others.len() {
                    inline_others[inline_len] = pf;
                    inline_len += 1;
                } else {
                    extra_others.push(pf);
                }
            }
        }
        let share = (self.cfg.max_push_inflight / busy_count.max(1), PUSH_SLOTS / busy_count.max(1));
        let mut owed = (0usize, 0usize);
        for &(bytes, pushes) in inline_others[..inline_len].iter().chain(extra_others.iter()) {
            owed.0 += share.0.saturating_sub(bytes);
            owed.1 += share.1.saturating_sub(pushes);
        }
        let free = (self.cfg.max_push_inflight.saturating_sub(held.0), PUSH_SLOTS.saturating_sub(held.1));
        let room = |free: usize, share: usize, mine: usize, owed: usize| {
            free.min(share.saturating_sub(mine).max(free.saturating_sub(owed)))
        };
        (room(free.0, share.0, mine.0, owed.0), room(free.1, share.1, mine.1, owed.1))
    }

    /// The channel of a downstream node on a lane, while `peer` is its boot.
    fn channel(&mut self, peer: &PeerId, lane: Lane) -> Option<&mut Channel> {
        self.downstream.get_mut(&peer.node).filter(|d| d.peer == *peer)?.lane(lane)
    }

    /// The child's answer to push `id`, sent to `peer` on `lane`: the pushes it applied free what they held, a gap
    /// sends again every push from the first it lacks, and `Retired`, or an `applied` past the last push sent, drops
    /// the node, whose next interest makes new channels. An answer for another channel, or one behind what the child
    /// acknowledged before, changes nothing.
    pub fn push_answered(&mut self, peer: &PeerId, lane: Lane, id: PushId, answer: PushAnswer, now: Instant) {
        if !self.channel(peer, lane).is_some_and(|c| c.channel == id.channel) {
            return;
        }
        let (applied, unwanted) = match answer {
            PushAnswer::Retired => return self.expire(peer, now, "retired its channel"),
            PushAnswer::Applied { applied, unwanted } => (applied, Some(unwanted)),
            PushAnswer::Skipped { applied } => (applied, None),
        };
        let entry = self.channel(peer, lane).expect("looked up above");
        // A child cannot have applied what it was not sent: one that says so is wrong about the channel, and freeing
        // what it says it applied could lose pushes it never did.
        if applied > entry.acked + entry.unacked.len() as u64 {
            return self.expire(peer, now, "answered past its pushes");
        }
        if applied < entry.acked {
            // An answer to a push not yet answered, sent since the last go-back, below what the child answered before:
            // the child went back, and nothing more on this channel would be applied. An older answer that came late
            // changes nothing.
            if id.seq > entry.acked && id.round == entry.round {
                self.expire(peer, now, "went back on its pushes");
            }
            return;
        }
        let answered = id.seq.checked_sub(entry.acked + 1).and_then(|i| entry.unacked.get(i as usize));
        let sample = answered.map(|push| (push.sent_at, push.delivered)).filter(|_| id.round == entry.round);
        let dropped: Vec<(StreamKey, u32)> = match (answered, &unwanted) {
            (Some(push), Some(unwanted)) if !unwanted.is_empty() => unwanted
                .iter()
                .filter_map(|i| push.push.items.get(*i as usize).map(|(k, e, _)| (k.clone(), *e)))
                .collect(),
            _ => Vec::new(),
        };
        let popped = entry.acked < applied;
        let mut freed: Vec<(u64, QueueUsage)> = Vec::new();
        while entry.acked < applied
            && let Some(push) = entry.unacked.pop_front()
        {
            (entry.acked, entry.sent) = (entry.acked + 1, entry.sent.saturating_sub(1));
            entry.inflight -= push.wire_len;
            entry.delivered += push.wire_len as u64;
            if freed.is_empty() {
                freed = push.charges;
            } else {
                freed.extend(push.charges);
            }
        }
        // Only progress counts as heard: a child that answers each push `Skipped` without taking it waits on. What was
        // published since may go now, one push for each answer.
        if popped {
            entry.waiting = (!entry.unacked.is_empty()).then_some(now);
            entry.drained = None;
        }
        match (unwanted, sample) {
            (Some(_), Some((at, delivered))) => entry.sample(now, at, delivered),
            // A push came before one it follows: they go out again, in order.
            (None, _) if applied < id.seq && id.round == entry.round => entry.go_back(),
            _ => {}
        }
        // Bytes freed, with or without a charge (a push of paths or control events has none): this channel's window
        // and the capped channels may go. What the child applied leaves its branches: a branch held at half in flight,
        // or a state held for room, can go now.
        if popped {
            self.wake_capped();
            let Self { hub, downstream, wakes, .. } = self;
            let entry = downstream
                .get_mut(&peer.node)
                .filter(|d| d.peer == *peer)
                .and_then(|d| d.lane(lane))
                .expect("looked up above");
            for (sub, charge) in freed {
                if hub.discharge(sub, charge) {
                    entry.ready.insert(sub);
                }
            }
            if !entry.ready.is_empty() || !entry.paths.is_empty() {
                wakes.peer(&peer.node, lane);
            }
        }
        for (key, epoch) in dropped {
            if self.downstream.get(&peer.node).is_some_and(|d| d.branches.get(&key).is_some_and(|(e, _)| *e == epoch)) {
                self.drop_branch(&peer.node, &key);
            }
        }
    }

    /// A call carrying push `id` to `peer` on `lane` failed with the session it went on: every unacknowledged push of
    /// the channel goes out again from the oldest, on the next [`next_push`](Self::next_push), which a driver calls a
    /// tick later. A push's call has no deadline of its own, so a session that is only slow fails none: what went on it
    /// arrives, in order, or the session ends. A failure of a push sent before the last go-back changes nothing.
    pub fn push_failed(&mut self, peer: &PeerId, lane: Lane, id: PushId) {
        let Some(entry) = self.channel(peer, lane).filter(|c| c.channel == id.channel) else { return };
        if id.round == entry.round && id.seq > entry.acked {
            entry.go_back();
        }
    }

    /// The call for push `id`, the last [`next_push`](Self::next_push) gave for `peer` on `lane`, never left: no
    /// session admitted it (`Busy`, no room in the outbox within `request_timeout`, no route or session). That push
    /// alone goes out again, on the next `next_push`, which a driver calls a tick later, and it does not count as
    /// resent. The pushes before it are on their session, which may be up: sending them again would queue copies
    /// behind them. Should that session fail, their own calls go back. A push already waiting to go again changes
    /// nothing; any other is as [`push_failed`](Self::push_failed).
    pub fn push_unsent(&mut self, peer: &PeerId, lane: Lane, id: PushId) {
        let Some(entry) = self.channel(peer, lane).filter(|c| c.channel == id.channel) else { return };
        let at = id.seq.checked_sub(entry.acked + 1).map(|i| i as usize).filter(|_| id.round == entry.round);
        match at {
            Some(at) if at + 1 == entry.sent => {
                entry.sent = at;
                entry.unacked[at].unsent = true;
                entry.unsent += 1;
                self.stats.push_unsent += 1;
            }
            Some(at) if at >= entry.sent => {}
            _ => self.push_failed(peer, lane, id),
        }
    }

    /// Gives up on a downstream node the driver could not reach for too long.
    pub fn expire_downstream(&mut self, peer: &PeerId, now: Instant) {
        if self.downstream.get(&peer.node).is_some_and(|d| d.peer == *peer) {
            self.expire(peer, now, "could not be reached");
        }
    }

    /// Gives up on the downstream nodes whose last interest arrived `after` ago or earlier, or that on any lane have
    /// applied no push for `after` while one waits. A child asks at least every `refresh`, so one this long silent is
    /// gone, or no longer let ask: records are pushed, not asked for, and nothing else would stop them. Its interests
    /// cover every lane, so a lane its pushes cannot reach drops all of it, and it asks again for the rest.
    pub fn expire_unheard(&mut self, now: Instant, after: Duration) {
        let past = |at: Instant| now.saturating_duration_since(at) >= after;
        let gone: Vec<_> = self
            .downstream
            .values()
            .filter_map(|d| match (past(d.heard), d.each().any(|(_, c)| c.waiting.is_some_and(past))) {
                (true, _) => Some((d.peer.clone(), "was not heard from")),
                (false, true) => Some((d.peer.clone(), "could not be reached")),
                _ => None,
            })
            .collect();
        for (peer, why) in gone {
            self.expire(&peer, now, why);
        }
    }

    fn expire(&mut self, peer: &PeerId, now: Instant, why: &str) {
        self.drop_downstream(&peer.node);
        let _ = self.hub.expire_session(peer);
        self.stats.downstream_expired += 1;
        self.note(now, "downstream_expired", None, format!("{} {why}", peer.node));
        self.wakes.reconcile();
    }

    // ---- upstream: this node as a child ----

    fn local_reset(&mut self, key: &StreamKey, reason: ResetReason, now: Instant) {
        if self.hub.cursor(key).ok().flatten().is_some() {
            self.stats.local_resets += 1;
            self.note(now, "reset", Some(key), RESET_REASONS[reason as usize].replace('_', " "));
            if reason == ResetReason::HistoryUnavailable {
                // What this node lost may be behind a child, or held by the child's other parents: a child is
                // refused only if no parent holds its own position either.
                self.rebranch_children(key);
            }
        }
        let _ = self.hub.reset_relay_stream(&self.local, key, reason);
        if let Some(feed) = self.feeds.get_mut(key) {
            // A new generation is fetched from its record 1, as the origin's own followers see it.
            feed.wanted_from = StartPosition::Live;
            feed.first = (reason == ResetReason::GenerationChanged).then_some(StartPosition::First);
            feed.wants.clear();
            feed.gave_up = reason == ResetReason::HistoryUnavailable && feed.generation > 0;
            feed.lacked = None;
        }
        lock(&self.store).remove(key);
        self.wake_key(key);
    }

    /// Refuses a parent whose verified origin is not authorized to publish `key`, bypassing
    /// best-effort start and snapshot rebranching so the unauthorized parent is dropped immediately.
    fn refuse_origin(&mut self, key: &StreamKey, peer: &PeerId, epoch: u32, now: Instant) {
        if let Some(feed) = self.feeds.get_mut(key) {
            feed.peer_epochs.retain(|(p, _)| p != peer);
            feed.show(peer, None, now);
            self.dirty.insert(key.clone());
            self.wakes.reconcile();
        }
        self.refuse_inner(key, peer, epoch, Status::Forbidden, now, false);
    }

    fn refuse(&mut self, key: &StreamKey, peer: &PeerId, epoch: u32, status: Status, now: Instant) {
        self.refuse_inner(key, peer, epoch, status, now, true);
    }

    fn refuse_inner(
        &mut self,
        key: &StreamKey,
        peer: &PeerId,
        epoch: u32,
        status: Status,
        now: Instant,
        may_rebranch: bool,
    ) {
        self.stats.refusals[status as usize] += 1;
        let at = self.cursor(key);
        let Some(feed) = self.feeds.get_mut(key) else { return };
        // A parent that lacks the key, or whose path loops, shows no epoch of it, whatever it showed before (an origin
        // not allowed is `refuse_origin`). A parent that answers `Forbidden` or revokes this node still holds the key,
        // and its epoch still fences. What it advertised stays: an answer sent before its open can come after it.
        if matches!(status, Status::UnknownStream | Status::Loop) {
            feed.show(peer, None, now);
            self.dirty.insert(key.clone());
            self.wakes.reconcile();
        }
        let link = Link { peer: peer.clone(), epoch };
        let followed = feed.links().any(|l| *l == link);
        // The position closed at, then record 1 of a new generation, are a best effort: a parent that cannot give one
        // is asked for the next, then for what is wanted.
        if may_rebranch
            && followed
            && at.is_none()
            && let Some(tried) = feed.first
            && matches!(status, Status::Forbidden | Status::HistoryUnavailable | Status::GenerationMismatch)
        {
            feed.first = matches!(tried, StartPosition::After(_)).then_some(StartPosition::First);
            return self.rebranch(key, &link);
        }
        // Perhaps only the state was refused: its waits end, and the records are asked for without it.
        if may_rebranch && status == Status::Forbidden && feed.wants_snapshot && followed {
            return self.give_up_state(key, &link, EndReason::Revoked);
        }
        if feed.joining.as_ref() == Some(&link) {
            feed.joining = None;
        } else if feed.current.as_ref() == Some(&link) {
            feed.current = None;
        } else {
            return;
        }
        feed.retain_live();
        // A parent asked again past its longest backoff, as in a later lack of the key, starts its strikes afresh.
        let recent = |r: &&Refusal| now < r.until + self.cfg.retry_refused * (1 << 5);
        let strikes = feed.refused_get(peer).filter(recent).map_or(0, |r| r.strikes).min(5);
        // The parent answers from its own view, which may not have the change this node saw yet: its first refusal
        // within a backoff of the change is asked again at once, as a refusal before the change was, without a strike.
        let mended = matches!(status, Status::Unavailable | Status::UnknownStream);
        let lagging = mended && feed.view_changed.take().is_some_and(|at| now < at + self.cfg.retry_refused);
        let entry = if lagging {
            Refusal { until: now, status, strikes, at }
        } else {
            Refusal { until: now + self.cfg.retry_refused * (1 << strikes), status, strikes: strikes + 1, at }
        };
        let before = feed.refused_insert(peer.clone(), entry);
        // Retries of a parent that keeps giving the same answer stay out of the feed.
        if before.is_none_or(|r| r.status != status) {
            let detail = format!("{} answered {}", peer.node, STATUSES[status as usize].replace('_', " "));
            self.note(now, "refused", Some(key), detail);
        }
        self.announce(key);
        self.touch(key);
    }

    /// The state cannot reach this node from `link`: what waits for it here ends with `reason`, and the link is asked
    /// again for the records alone.
    fn give_up_state(&mut self, key: &StreamKey, link: &Link, reason: EndReason) {
        if let Some(feed) = self.feeds.get_mut(key) {
            feed.wants_snapshot = false;
        }
        self.hub.end_state_waits(key, reason);
        self.wake_key(key);
        self.rebranch(key, link);
    }

    /// Asks the same parent for a fresh branch from the current position.
    fn rebranch(&mut self, key: &StreamKey, link: &Link) {
        self.next_epoch = self.next_epoch.wrapping_add(1);
        let epoch = self.next_epoch;
        let Some(feed) = self.feeds.get_mut(key) else { return };
        let mut moved = false;
        for slot in [&mut feed.current, &mut feed.joining] {
            if slot.as_ref() == Some(link) {
                *slot = Some(Link { peer: link.peer.clone(), epoch });
                moved = true;
            }
        }
        if moved && let Some((path, origin, oe)) = feed.take_path(link.epoch) {
            feed.set_path(epoch, path, origin, oe);
        }
        feed.retain_live();
        self.touch(key);
    }

    /// Push `seq` of `channel` from parent `from` on `lane` in its boot `boot`, the session's incarnation, which `from`
    /// may not carry: applied only when it is the next of the channel this node follows of that parent on that lane. A
    /// new boot of the parent retires the one before on every lane, whose late pushes are refused, as are those of an
    /// older channel and those this node cannot place, of a channel it never followed past its first push. The
    /// parent's lane for a namespace wins: the push is not checked against this node's.
    #[expect(clippy::too_many_arguments, reason = "the push's place: who sent it on which lane and channel")]
    pub fn handle_push(
        &mut self,
        from: &PeerId,
        lane: Lane,
        boot: u128,
        channel: u64,
        seq: u64,
        push: Push,
        now: Instant,
    ) -> PushAnswer {
        if seq == 1 && !self.channels.contains_key(&*from.node) {
            let lanes = [None; 3];
            self.channels.insert(from.node.clone(), Followed { boot, lanes, retired: VecDeque::new() });
        }
        let Some(f) = self.channels.get_mut(&*from.node).filter(|f| !f.retired.contains(&boot)) else {
            self.stats.push_skipped[RETIRED] += 1;
            return PushAnswer::Retired;
        };
        let slot = lane as usize;
        if f.boot != boot {
            if f.retired.len() == MAX_RETIRED {
                f.retired.pop_front();
            }
            f.retired.push_back(f.boot);
            let followed = f.lanes[slot].is_some();
            (f.boot, f.lanes) = (boot, [None; 3]);
            f.lanes[slot] = followed.then_some((channel, 0));
        }
        let slot = &mut f.lanes[slot];
        match *slot {
            Some((c, _)) if channel == c => {}
            Some((c, _)) if channel > c => *slot = Some((channel, 0)),
            None if seq == 1 => *slot = Some((channel, 0)),
            _ => {
                self.stats.push_skipped[RETIRED] += 1;
                return PushAnswer::Retired;
            }
        }
        let (_, applied) = slot.as_mut().expect("set above");
        if seq.checked_sub(1) != Some(*applied) {
            let applied = *applied;
            self.stats.push_skipped[if seq <= applied { DUPLICATE } else { GAP }] += 1;
            return PushAnswer::Skipped { applied };
        }
        *applied = seq;
        PushAnswer::Applied { applied: seq, unwanted: self.apply_push(from, push, now) }
    }

    /// Flushes batched relay ring updates under a single store lock.
    fn flush_store(&mut self) {
        if self.scratch_store.is_empty() {
            return;
        }
        let mut store = lock(&self.store);
        for (key, adopt, batch) in self.scratch_store.drain(..) {
            if let Some(start) = adopt {
                store.remove(&key);
                let _ = store.open_at(&key, start);
            }
            let _ = store.append(&key, &batch);
        }
    }

    /// Returns the indexes of items this node does not want from `from`.
    fn apply_push(&mut self, from: &PeerId, push: Push, now: Instant) -> Vec<u16> {
        self.stats.pushes_in += 1;
        let mut unwanted = Vec::new();
        for (index, (key, epoch, item)) in push.items.into_iter().enumerate() {
            let Some(feed) = self.feeds.get(&key) else {
                unwanted.push(index as u16);
                self.stats.unwanted_items += 1;
                continue;
            };
            let current = feed.current.as_ref().is_some_and(|l| l.matches(from, epoch));
            let joining = !current && feed.joining.as_ref().is_some_and(|l| l.matches(from, epoch));
            if !current && !joining {
                unwanted.push(index as u16);
                self.stats.unwanted_items += 1;
                continue;
            }
            match item {
                Item::Path { path, origin, origin_epoch } => {
                    self.flush_store();
                    self.learn_path(&key, from, epoch, path, origin, origin_epoch, now);
                    continue;
                }
                Item::End(_) => {
                    self.apply_verified_item(&key, from, epoch, item, now);
                    continue;
                }
                _ => {}
            }
            let min_oe = feed.origin_epoch;
            let (verified, stale_epoch) = match feed.path_info(epoch) {
                Some((_, _, oe)) if oe < min_oe => (false, true),
                Some((_, true, _)) => (true, false),
                Some((_, false, _)) => (self.origin_allowed(&from.node, &key), false),
                None => (false, false),
            };
            if stale_epoch {
                unwanted.push(index as u16);
                self.stats.unwanted_items += 1;
                self.flush_store();
                self.refuse_inner(&key, from, epoch, Status::GenerationMismatch, now, false);
                continue;
            }
            if !verified {
                let held_ok = self.feeds.get_mut(&key).is_some_and(|f| f.push_held(epoch, item));
                if !held_ok {
                    self.flush_store();
                    self.refuse_origin(&key, from, epoch, now);
                }
                continue;
            }
            self.apply_verified_item(&key, from, epoch, item, now);
        }
        self.flush_store();
        unwanted
    }

    /// Applies one push item whose link's path/origin authorization has already passed (or terminal `End`).
    fn apply_verified_item(&mut self, key: &StreamKey, from: &PeerId, epoch: u32, item: Item, now: Instant) {
        let Some(feed) = self.feeds.get(key) else { return };
        let current = feed.current.as_ref().is_some_and(|l| l.matches(from, epoch));
        let joining = !current && feed.joining.as_ref().is_some_and(|l| l.matches(from, epoch));
        if !current && !joining {
            return;
        }
        let feed_gen = feed.generation;
        let feed_lost_told = feed.lost_told;
        if let Item::Batch(batch) = item {
            let batch_gen = batch.generation();
            if batch_gen < feed_gen {
                self.flush_store();
                self.refuse(key, from, epoch, Status::GenerationMismatch, now);
                return;
            }
            self.stats.push_bytes_in += batch.bytes() as u64;
            let steady = batch_gen <= feed_gen && !feed_lost_told;
            match self.hub.accept_relay_batch(&self.local, key, batch) {
                Ok((Some(fresh), adopted)) => {
                    let adopt = adopted.then(|| Cursor { generation: fresh.generation(), sequence: fresh.first() - 1 });
                    self.wake_key(key);
                    if steady {
                        self.scratch_store.push((key.clone(), adopt, fresh));
                        return;
                    }
                    self.scratch_store.push((key.clone(), adopt, fresh));
                }
                Ok((None, _)) => {
                    if steady {
                        return;
                    }
                }
                Err(PublishError { error: StreamError::Recovery(RecoveryError::GenerationMismatch), returned })
                    if current =>
                {
                    self.flush_store();
                    self.local_reset(key, ResetReason::GenerationChanged, now);
                    let start = Cursor { generation: returned.generation(), sequence: returned.first() - 1 };
                    self.adopt_ring(key, start);
                    if let Ok((Some(fresh), _)) = self.hub.accept_relay_batch(&self.local, key, returned) {
                        self.wake_key(key);
                        self.scratch_store.push((key.clone(), None, fresh));
                    }
                }
                Err(PublishError {
                    error: StreamError::Recovery(RecoveryError::Gap { .. } | RecoveryError::GenerationMismatch),
                    ..
                }) => {
                    self.flush_store();
                    self.refuse(key, from, epoch, Status::HistoryUnavailable, now);
                }
                Err(_) => {
                    if steady {
                        return;
                    }
                }
            }
            let Some(feed) = self.feeds.get_mut(key) else { return };
            if let Some(taken) = self.hub.cursor(key).ok().flatten().map(|c| c.generation) {
                feed.generation = feed.generation.max(taken);
            }
            if feed.lost_told && feed.links().any(|l| l.matches(from, epoch)) {
                feed.lost_told = false;
            }
            return;
        }
        self.flush_store();
        let shown = match &item {
            Item::Ready(start) => Some(start.generation),
            Item::Snapshot(snapshot) => Some(snapshot.through().generation),
            _ => None,
        };
        if shown.is_some_and(|g| g < feed_gen) {
            self.refuse(key, from, epoch, Status::GenerationMismatch, now);
            return;
        }
        match item {
            Item::Ready(start) => {
                let at = self.cursor(key);
                let feed = self.feeds.get_mut(key).expect("looked up above");
                if current && at.is_some_and(|c| c.generation < start.generation) {
                    // The parent that fed the old generation moved on: take the new one from its record 1.
                    let link = Link { peer: from.clone(), epoch };
                    self.local_reset(key, ResetReason::GenerationChanged, now);
                    self.rebranch(key, &link);
                } else if current && feed.gave_up && start.generation > feed.generation && start.sequence > 0 {
                    // Given up, the position is not continued: a newer generation is, from its record 1.
                    (feed.first, feed.gave_up, feed.generation) = (Some(StartPosition::First), false, start.generation);
                    let link = Link { peer: from.clone(), epoch };
                    self.rebranch(key, &link);
                } else if self.hub.adopt_relay_stream(&self.local, key, start) == Ok(true) {
                    self.adopt_ring(key, start);
                    self.wake_key(key);
                } else if at.is_some_and(|c| c.generation != start.generation || c.sequence < start.sequence) {
                    // The branch starts past this node's position: the parent cannot continue it.
                    self.refuse(key, from, epoch, Status::HistoryUnavailable, now);
                }
            }
            Item::Batch(_) => unreachable!("handled above"),
            Item::CaughtUp if joining => {
                let feed = self.feeds.get_mut(key).expect("looked up above");
                feed.lacked = None;
                let old = std::mem::replace(&mut feed.current, feed.joining.take());
                self.stats.switches += 1;
                let detail = match old {
                    Some(l) => format!("moved to {} from {}", from.node, l.peer.node),
                    None => format!("moved to {}", from.node),
                };
                self.note(now, "switched", Some(key), detail);
                self.announce(key);
                self.touch(key);
            }
            // A parent that caught this node up holds its position: a later lack of one waits from then.
            Item::CaughtUp => self.feeds.get_mut(key).expect("looked up above").lacked = None,
            Item::Reset(ResetReason::GenerationChanged) if current => {
                let link = Link { peer: from.clone(), epoch };
                self.local_reset(key, ResetReason::GenerationChanged, now);
                self.rebranch(key, &link);
            }
            Item::Reset(ResetReason::HistoryUnavailable | ResetReason::GenerationChanged) => {
                self.refuse(key, from, epoch, Status::HistoryUnavailable, now);
            }
            Item::Reset(_) => {
                let link = Link { peer: from.clone(), epoch };
                self.rebranch(key, &link);
            }
            Item::End(EndReason::StreamClosed) if current => {
                if self.feeds.get(key).is_some_and(|f| f.joining.is_some()) {
                    self.refuse(key, from, epoch, Status::Unavailable, now);
                } else {
                    let _ = self.end_stream(key, true);
                }
            }
            Item::Path { path, origin, origin_epoch } => {
                self.learn_path(key, from, epoch, path, origin, origin_epoch, now);
            }
            Item::Snapshot(snapshot) => {
                let accepted =
                    self.hub.accept_snapshot_with_ring(&self.local, key, snapshot, Some(&*self.store)).is_ok();
                let feed = self.feeds.get_mut(key).expect("looked up above");
                if accepted {
                    feed.wants_snapshot = false;
                    self.wake_key(key);
                } else if feed.wants_snapshot {
                    // One behind the records it covers, from a parent this node could not follow: ask again.
                    let link = Link { peer: from.clone(), epoch };
                    self.rebranch(key, &link);
                }
            }
            Item::End(EndReason::Revoked) => self.refuse(key, from, epoch, Status::Forbidden, now),
            // A branch always resets a slow child: this one could not carry the state.
            Item::End(EndReason::SlowConsumer) if self.feeds.get(key).is_some_and(|f| f.wants_snapshot) => {
                let link = Link { peer: from.clone(), epoch };
                self.give_up_state(key, &link, EndReason::SlowConsumer);
            }
            Item::End(_) => self.refuse(key, from, epoch, Status::Unavailable, now),
        }
        let Some(feed) = self.feeds.get_mut(key) else { return };
        if let Some(taken) = self.hub.cursor(key).ok().flatten().map(|c| c.generation) {
            feed.generation = feed.generation.max(taken);
        }
        // A position from a link still in use: the origin is reachable again.
        if feed.lost_told && shown.is_some() && feed.links().any(|l| l.matches(from, epoch)) {
            feed.lost_told = false;
        }
    }

    /// The ring of a pulled stream starts over after `start`.
    fn adopt_ring(&self, key: &StreamKey, start: Cursor) {
        let mut store = lock(&self.store);
        store.remove(key);
        let _ = store.open_at(key, start);
    }

    /// Decides which parent feeds each pulled stream and returns the interests to send. It looks
    /// only at the streams something happened to, or all of them when the parents changed.
    /// `upstream` are the reachable parents, most preferred first, never this node.
    pub fn reconcile<'a>(&mut self, upstream: impl Into<Parents<'a>>, now: Instant) -> Vec<(PeerId, Interest)> {
        self.reconcile_with_routing(upstream, |_| None, now)
    }

    /// Like [`reconcile`](Self::reconcile), allowing per-key parent ordering overrides (for
    /// example key-sharded consistent routing). Any peer returned by `rank_key` must also appear
    /// in `upstream`.
    pub fn reconcile_with_routing<'a>(
        &mut self,
        upstream: impl Into<Parents<'a>>,
        rank_key: impl Fn(&StreamKey) -> Option<Vec<PeerId>>,
        now: Instant,
    ) -> Vec<(PeerId, Interest)> {
        self.settle_demand(now);
        let upstream = upstream.into();
        let all = upstream.all();
        if self.candidates != all || self.by_namespace != *upstream.by_namespace {
            (self.candidates, self.by_namespace) = (all, upstream.by_namespace.clone());
            self.available_since.retain(|p, _| self.candidates.contains(p));
            for peer in &self.candidates {
                self.available_since.entry(peer.clone()).or_insert(now);
            }
            self.dirty.extend(self.feed_keys.iter().cloned());
        }
        while self.timers.first_key_value().is_some_and(|(at, _)| *at <= now) {
            if let Some((_, keys)) = self.timers.pop_first() {
                self.dirty.extend(keys);
            }
        }
        let keys = self.dirty.take_sorted();
        let (mut expired, mut broken, mut orphans, mut unreached, mut notes) =
            (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new());
        let mut epoch = self.next_epoch;
        for key in &keys {
            let Some(feed) = self.feeds.get_mut(key) else { continue };
            let routed = rank_key(key);
            let candidates: &[PeerId] = routed.as_deref().unwrap_or_else(|| upstream.for_key(key));
            let timings = self.cfg.timings(key);
            let mut again: Option<Instant> = None;
            let mut at = |when: Instant| again = Some(again.map_or(when, |a| a.min(when)));
            if self.hub.demand_count(key) == 0 {
                let since = *feed.idle_since.get_or_insert(now);
                if now.duration_since(since) >= self.cfg.linger {
                    expired.push(key.clone());
                    continue;
                }
                at(since + self.cfg.linger);
            } else {
                feed.idle_since = None;
            }
            if let Some(lost) = feed.current.take_if(|l| !candidates.contains(&l.peer)) {
                self.stats.parents_lost += 1;
                notes.push(("parent_lost", key.clone(), format!("{} is gone", lost.peer.node)));
            }
            if feed.joining.as_ref().is_some_and(|l| !candidates.contains(&l.peer)) {
                feed.joining = None;
            }
            // An epoch fences while a parent shows it: one gone, or back at another incarnation, shows none.
            if !feed.shown.is_empty() {
                feed.shown.retain(|(p, _)| candidates.contains(p));
                feed.refence(now);
            }
            if !feed.refused.is_empty() {
                feed.refused.retain(|(peer, _)| candidates.contains(peer));
                // A parent that refused a position this node has since left may hold the one it is at: with no parent,
                // it is asked again before the position is given up.
                if feed.current.is_none() {
                    let position = self.hub.cursor(key).ok().flatten();
                    for (_, r) in &mut feed.refused {
                        if r.at != position
                            && matches!(r.status, Status::HistoryUnavailable | Status::GenerationMismatch)
                        {
                            r.until = now;
                        }
                    }
                }
                for (_, r) in &feed.refused {
                    if r.until > now {
                        at(r.until);
                    }
                }
            }
            // Drop a current parent whose confirmed origin_epoch is strictly behind `feed.origin_epoch`.
            let min_oe = feed.origin_epoch;
            if let Some(cur) = &feed.current
                && feed
                    .path_info(cur.epoch)
                    .map(|(_, _, oe)| oe)
                    .or_else(|| feed.peer_epoch(&cur.peer))
                    .is_some_and(|oe| oe < min_oe)
            {
                feed.current = None;
                feed.retain_live();
            }
            let refused_map = &feed.refused;
            let refused_get = |peer: &PeerId| refused_map.iter().find(|(p, _)| p == peer).map(|(_, r)| r);
            let refused = |peer: &PeerId| refused_get(peer).is_some_and(|r| r.until > now);
            let rank = |peer: &PeerId| candidates.iter().position(|c| c == peer);
            // Every parent refused the key, for a reason `ok` accepts.
            let every = |ok: &dyn Fn(&Refusal) -> bool| {
                !candidates.is_empty() && candidates.iter().all(|p| refused_get(p).is_some_and(ok))
            };
            let known_oe = |peer: &PeerId| feed.peer_epoch(peer);
            // Prefer the highest known origin_epoch among non-refused candidates that are not known to be stale;
            // break ties by candidate rank.
            let desired = candidates
                .iter()
                .filter(|p| !refused(p) && !known_oe(p).is_some_and(|oe| oe < min_oe))
                .max_by(|a, b| {
                    let ea = known_oe(a).unwrap_or(0);
                    let eb = known_oe(b).unwrap_or(0);
                    ea.cmp(&eb).then_with(|| rank(b).cmp(&rank(a)))
                });
            let cur_oe = feed
                .current
                .as_ref()
                .map(|c| feed.path_info(c.epoch).map_or_else(|| known_oe(&c.peer).unwrap_or(0), |(_, _, oe)| oe));
            let mut link = |peer: &PeerId| {
                epoch = epoch.wrapping_add(1);
                Some(Link { peer: peer.clone(), epoch })
            };
            let mut stranded = false;
            match (&feed.current, desired) {
                (None, Some(peer)) => {
                    (feed.current, feed.joining) = (link(peer), None);
                    notes.push(("parent_chosen", key.clone(), format!("pulling from {}", peer.node)));
                    if feed.orphan_told {
                        notes.push(("parent_restored", key.clone(), format!("pulling from {}", peer.node)));
                    }
                }
                (Some(_), Some(peer)) if known_oe(peer).unwrap_or(0) > cur_oe.unwrap_or(0) => {
                    if feed.joining.as_ref().is_none_or(|j| j.peer != *peer) {
                        feed.joining = link(peer);
                    }
                }
                (Some(current), Some(peer)) if rank(peer) < rank(&current.peer) => {
                    let stable = self.available_since[peer] + timings.hold_down;
                    if now < stable {
                        at(stable);
                    } else if feed.joining.as_ref().is_none_or(|j| j.peer != *peer) {
                        feed.joining = link(peer);
                    }
                }
                (Some(_), _) => feed.joining = None,
                (None, None) => {
                    let position = |r: &Refusal| {
                        r.until > now && matches!(r.status, Status::HistoryUnavailable | Status::GenerationMismatch)
                    };
                    let any_position = candidates.iter().any(|p| refused_get(p).is_some_and(position));
                    if any_position && every(&|r| position(r) || (r.until > now && r.status == Status::UnknownStream)) {
                        // Candidates show up one by one: after a heal, a relay that restarted and took the key up live
                        // can answer before the origin, which holds the history, is back in view. A source that does not
                        // relay lacks the key between a close and an open in the same generation: it is waited for from
                        // when it first left this node so at this position, which its retries and a change in the view
                        // do not move. A source in view that refuses the position as past what it holds has the key
                        // open, so no parent that lacks the key is waited for.
                        let source = feed.source.first();
                        let open = candidates.iter().any(|p| {
                            Some(&p.node) == source
                                && refused_get(p)
                                    .is_some_and(|r| r.until > now && r.status == Status::HistoryUnavailable)
                        });
                        let lacking = !open
                            && candidates
                                .iter()
                                .any(|p| refused_get(p).is_some_and(|r| r.status == Status::UnknownStream));
                        let lacked = lacking.then(|| {
                            let at = self.hub.cursor(key).ok().flatten();
                            match feed.lacked {
                                Some((held, since)) if held == at => since,
                                _ => feed.lacked.insert((at, now)).1,
                            }
                        });
                        let newest = candidates.iter().map(|p| self.available_since[p]).chain(lacked).max();
                        match newest.map(|since| since + timings.upstream_timeout) {
                            Some(settled) if now < settled => at(settled),
                            _ => broken.push(key.clone()),
                        }
                        stranded = true;
                    }
                }
            }
            // A key every parent reports as unknown is closed, not unreachable: the followers are told the origin is
            // lost, as when every parent has lost its own upstream, and wait for it.
            let closed = !refused_map.is_empty() && every(&|r| r.status == Status::UnknownStream);
            if !refused_map.is_empty() && every(&|r| matches!(r.status, Status::UnknownStream | Status::Unavailable)) {
                unreached.push(key.clone());
            }
            // Parents that refuse only the position are reachable: the key is not orphaned while they are waited for.
            if feed.current.is_some() || closed || stranded {
                (feed.orphaned_since, feed.orphan_told) = (None, false);
            } else if !feed.orphan_told {
                let since = *feed.orphaned_since.get_or_insert(now);
                if now.duration_since(since) >= timings.upstream_timeout {
                    feed.orphan_told = true;
                    orphans.push(key.clone());
                } else {
                    at(since + timings.upstream_timeout);
                }
            }
            if let Some(when) = again {
                self.timers.entry(when).or_default().push(key.clone());
            }
        }
        self.next_epoch = epoch;
        for (kind, key, detail) in notes {
            self.note(now, kind, Some(&key), detail);
            self.announce(&key);
        }
        for key in expired {
            self.unfeed(&key);
            let _ = self.hub.close_stream(&self.local, &key, EndReason::StreamClosed);
            lock(&self.store).remove(&key);
        }
        for key in broken {
            self.local_reset(&key, ResetReason::HistoryUnavailable, now);
            let feed = self.feeds.get_mut(&key).expect("still pulled");
            // Retry now, but keep the strikes: a parent that stays behind is asked at the backoff, not every round trip.
            for (_, r) in &mut feed.refused {
                r.until = now;
            }
            self.touch(&key);
        }
        for key in orphans {
            self.note(now, "orphaned", Some(&key), "no parent is reachable; downstream branches ended".into());
            if let Some(nodes) = self.fed.get(&key) {
                for (_, id) in nodes.iter() {
                    self.hub.end(*id, EndReason::UpstreamLost);
                }
            }
            self.wake_key(&key);
            unreached.push(key);
        }
        for key in unreached {
            let Some(feed) = self.feeds.get_mut(&key) else { continue };
            // Only a position can be lost: a key never fed here has nothing to tell.
            if !feed.lost_told && self.hub.cursor(&key).ok().flatten().is_some() {
                feed.lost_told = true;
                if let Some(ids) = self.watchers.get(&key) {
                    for id in ids.iter() {
                        self.hub.origin_lost(id);
                    }
                }
                self.wake_key(&key);
            }
        }
        // Whatever was looked at may now differ from what its parents hold.
        for key in keys {
            if let Some(feed) = self.feeds.get(&key) {
                for link in feed.links() {
                    if let Some(parent) = self.parents.get_mut(&link.peer) {
                        parent.pending.insert(key.clone());
                    } else {
                        let mut parent = Parent::default();
                        parent.pending.insert(key.clone());
                        self.parents.insert(link.peer.clone(), parent);
                    }
                }
            }
            for parent in self.parents.values_mut().filter(|p| p.acked.contains_key(&key)) {
                parent.pending.insert(key.clone());
            }
        }

        let Self { parents, feeds, feed_keys, hub, cfg, stats, revision, candidates, .. } = self;
        let mut out = Vec::new();
        parents.retain(|peer, parent| {
            if parent.inflight.is_some() {
                return true;
            }
            if !candidates.contains(peer) {
                return false;
            }
            if parent.retry_at.is_some_and(|at| now < at) {
                return true;
            }
            let linked = |feed: &Feed| feed.links().find(|l| l.peer == *peer).map(|l| l.epoch);
            let want = |key: &StreamKey, feed: &Feed, epoch| {
                let from = feed.first.filter(|s| !earlier(feed.wanted_from, *s)).unwrap_or(feed.wanted_from);
                let start = hub.cursor(key).ok().flatten().map_or(from, StartPosition::After);
                Want { key: key.clone(), epoch, start, snapshot: feed.wants_snapshot }
            };
            if parent.sync.is_none() && !parent.acked.is_empty() && parent.resync_at.is_some_and(|at| now >= at) {
                parent.sync = Some(None);
            }
            let mut interest = Interest { base: parent.base, ..Default::default() };
            let mut room = cfg.max_push_bytes.min(cfg.max_interest_bytes)
                - wire::INTEREST_HEADER
                - 2 * (wire::WANT_HEADER + cfg.hub.max_key_bytes);
            let mut fits = |interest: &Interest, key: &StreamKey| {
                let len = wire::want_len(key);
                let fits = interest.wants.len() + interest.drops.len() < cfg.max_keys_per_interest && len <= room;
                room -= if fits { len } else { 0 };
                fits
            };
            if let Some(from) = parent.sync.clone() {
                let mut to = None;
                let bounds = (from.as_ref().map_or(Unbounded, Excluded), Unbounded);
                for key in feed_keys.range::<StreamKey, _>(bounds) {
                    let Some(feed) = feeds.get(key) else { continue };
                    let Some(epoch) = linked(feed) else { continue };
                    if !fits(&interest, key) {
                        to = interest.wants.last().map(|w| w.key.clone());
                        break;
                    }
                    interest.wants.push(want(key, feed, epoch));
                }
                interest.whole = Some((from, to));
            } else {
                // Scan `pending` in sorted order and pop already-converged prefix entries in O(1).
                parent.pending.prepare();
                let mut drop_front = 0usize;
                let mut prefix = true;
                for key in &parent.pending.sorted {
                    if !parent.pending.set.contains(key) {
                        if prefix {
                            drop_front += 1;
                        }
                        continue;
                    }
                    let feed = feeds.get(key);
                    let epoch = feed.and_then(linked);
                    if epoch == parent.acked.get(key).copied() {
                        parent.pending.set.remove(key);
                        if prefix {
                            drop_front += 1;
                        }
                        continue;
                    }
                    prefix = false;
                    if !fits(&interest, key) {
                        break;
                    }
                    match (feed, epoch) {
                        (Some(feed), Some(epoch)) => interest.wants.push(want(key, feed, epoch)),
                        _ => interest.drops.push(key.clone()),
                    }
                }
                for _ in 0..drop_front {
                    parent.pending.sorted.pop_front();
                }
                let due = !parent.acked.is_empty() && parent.refresh_at.is_none_or(|at| now >= at);
                if interest.wants.is_empty() && interest.drops.is_empty() && !due {
                    return !(parent.acked.is_empty() && parent.pending.is_empty());
                }
            }
            *revision += 1;
            interest.revision = *revision;
            stats.interests_sent += 1;
            stats.interest_keys += (interest.wants.len() + interest.drops.len()) as u64;
            parent.inflight = Some(Sent {
                revision: *revision,
                wants: interest.wants.iter().map(|w| (w.key.clone(), w.epoch)).collect(),
                drops: interest.drops.clone(),
                whole: interest.whole.clone(),
            });
            out.push((peer.clone(), interest));
            true
        });
        out
    }

    /// The membership changed, which may have mended a parent's refusal for a lost upstream, an unknown key or a loop:
    /// such a parent is asked again at the next `reconcile`, its backoff started over, and so is one that refuses for a
    /// lost upstream or an unknown key within `retry_refused`. It may have moved keys to or from this node too: the
    /// claims are asked again.
    #[cfg(feature = "cluster")]
    pub(crate) fn membership_changed(&mut self, now: Instant) {
        for key in &self.feed_keys {
            let Some(feed) = self.feeds.get_mut(key) else { continue };
            feed.view_changed = Some(now);
            if !feed.refused.is_empty() {
                let before = feed.refused.len();
                feed.refused
                    .retain(|(_, r)| !matches!(r.status, Status::Unavailable | Status::UnknownStream | Status::Loop));
                if feed.refused.len() != before {
                    self.dirty.insert(key.clone());
                }
            }
        }
        self.reclaim();
    }

    /// Nodes that left the view since the last [`reconcile`](Self::reconcile), and may be back in it already, which
    /// the next one would not see: a parent on one is taken as new, its time of appearing renewed and its refusals
    /// dropped.
    pub fn parents_left<'a>(&mut self, nodes: impl IntoIterator<Item = &'a str>, now: Instant) {
        for node in nodes {
            self.channels.remove(node);
            let on = |peer: &PeerId| *peer.node == *node;
            self.available_since.iter_mut().filter(|(p, _)| on(p)).for_each(|(_, since)| *since = now);
            for key in &self.feed_keys {
                let Some(feed) = self.feeds.get_mut(key) else { continue };
                if !feed.refused.is_empty() {
                    let before = feed.refused.len();
                    feed.refused.retain(|(p, _)| !on(p));
                    if feed.refused.len() != before {
                        self.dirty.insert(key.clone());
                    }
                }
            }
        }
    }

    /// What came back for an interest returned by [`reconcile`](Self::reconcile).
    pub fn interest_result(&mut self, parent: &PeerId, revision: u64, reply: impl Into<Reply>, now: Instant) {
        let Some(entry) = self.parents.get_mut(parent) else { return };
        let Some(sent) = entry.inflight.take_if(|sent| sent.revision == revision) else { return };
        self.wakes.reconcile();
        let answers = match reply.into() {
            Reply::Answers(answers) if answers.len() == sent.wants.len() => answers,
            Reply::OutOfSync => {
                self.stats.resyncs += 1;
                entry.acked.clear();
                (entry.base, entry.sync) = (0, Some(None));
                // The parent holds nothing of this child, or another revision of it: what the child followed of its
                // pushes may be a boot it retired wrongly, and the parent's next channel starts from 1 anyway.
                self.channels.remove(&*parent.node);
                return;
            }
            _ => {
                self.stats.interests_failed += 1;
                entry.retry_at = Some(now + self.cfg.retry_failed);
                return;
            }
        };
        (entry.retry_at, entry.refresh_at) = (None, Some(now + self.cfg.refresh));
        if sent.whole.is_some() || !sent.wants.is_empty() || !sent.drops.is_empty() {
            // A check changes nothing on the parent, so a lost answer to one costs nothing.
            entry.base = revision;
        }
        entry.resync_at.get_or_insert(now + self.cfg.resync);
        if let Some((from, to)) = &sent.whole {
            #[expect(clippy::disallowed_methods, reason = "every key in bounds is removed independently")]
            let stale: Vec<StreamKey> = entry
                .acked
                .keys()
                .filter(|k| from.as_ref().is_none_or(|f| *k > f) && to.as_ref().is_none_or(|t| *k <= t))
                .cloned()
                .collect();
            for key in stale {
                entry.acked.remove(&key);
            }
            entry.sync = to.clone().map(Some);
            entry.pending.extend(sent.wants.iter().map(|(key, _)| key.clone()));
            if to.is_none() {
                entry.resync_at = Some(now + self.cfg.resync);
            }
        }
        for key in &sent.drops {
            entry.acked.remove(key);
        }
        for ((key, epoch), answer) in sent.wants.iter().zip(&answers) {
            match answer.status {
                Status::Ok => entry.acked.insert(key.clone(), *epoch),
                _ => entry.acked.remove(key),
            };
        }
        if entry.acked.is_empty() {
            // The parent drops a child it holds nothing for, and with it the revision.
            entry.base = 0;
        }
        for ((key, epoch), Answer { status, path, origin, origin_epoch }) in sent.wants.into_iter().zip(answers) {
            let feed = self.feeds.get(&key);
            let current = feed.is_some_and(|f| f.current.as_ref().is_some_and(|l| l.matches(parent, epoch)));
            // A best-effort start of a stream with no position is refused as any other: the next one is asked.
            let tries_first = feed.is_some_and(|f| f.first.is_some());
            match status {
                Status::Ok => self.learn_path(&key, parent, epoch, path, origin, origin_epoch, now),
                Status::GenerationMismatch if current && !(tries_first && self.cursor(&key).is_none()) => {
                    let link = Link { peer: parent.clone(), epoch };
                    self.local_reset(&key, ResetReason::GenerationChanged, now);
                    self.rebranch(&key, &link);
                }
                status => self.refuse(&key, parent, epoch, status, now),
            }
        }
    }

    /// The parent of each pulled stream, for tests and tooling.
    pub fn parent_of(&self, key: &StreamKey) -> Option<&PeerId> {
        self.feeds.get(key)?.current.as_ref().map(|l| &l.peer)
    }

    /// The first `limit` streams in key order, and how many there are.
    pub fn streams(&self, limit: usize, now: Instant) -> (Vec<StreamInfo>, usize) {
        #[expect(clippy::disallowed_methods, reason = "the hash order never shows: sorted on the next line")]
        let mut keys: Vec<&StreamKey> = self.originated.iter().chain(self.feed_keys.iter()).collect();
        keys.sort();
        let list = keys.iter().take(limit).map(|key| {
            let (cursor, feed) = (self.cursor(key), self.feeds.get(*key));
            let local = self.watchers.get(*key).map_or(0, Watchers::len);
            let downstream = self.fed.get(*key).map_or(0, FedBranches::len);
            let node = |link: &Option<Link>| link.as_ref().map(|l| l.peer.node.to_string());
            let mut refused: Vec<String> = (feed.iter().flat_map(|f| &f.refused))
                .filter(|(_, r)| r.until > now)
                .map(|(peer, r)| format!("{} answered {}", peer.node, STATUSES[r.status as usize].replace('_', " ")))
                .collect();
            refused.sort();
            StreamInfo {
                namespace: key.namespace().to_string(),
                name: key.name().to_string(),
                generation: cursor.map(|c| c.generation),
                sequence: cursor.map(|c| c.sequence),
                origin: feed.is_none(),
                parent: feed.and_then(|f| node(&f.current)),
                joining: feed.and_then(|f| node(&f.joining)),
                path: self.upstream(key).iter().map(|n| n.to_string()).collect(),
                refused,
                local_subscribers: local,
                downstream_branches: downstream,
            }
        });
        (list.collect(), keys.len())
    }

    /// The `parent_lost`, `reset`, `orphaned` and `parent_restored` noted since this was last called: per kind, the first stream, its
    /// detail, and how many streams it stands for.
    pub fn take_timeline(&mut self) -> BTreeMap<&'static str, (String, String, u64)> {
        std::mem::take(&mut self.timeline)
    }

    /// Recent events, oldest first. `wall_ms` is the wall clock at `now`.
    pub fn events(&self, now: Instant, wall_ms: u64) -> Vec<RelayEvent> {
        let at = |then: &Instant| wall_ms.saturating_sub(now.saturating_duration_since(*then).as_millis() as u64);
        (self.events.iter())
            .map(|(then, kind, stream, detail)| RelayEvent {
                time_ms: at(then),
                kind,
                stream: stream.clone(),
                detail: detail.clone(),
            })
            .collect()
    }

    pub fn stats(&self) -> RelayStats {
        let mut by_ns = self.hub.namespace_stats();
        #[expect(
            clippy::disallowed_methods,
            clippy::iter_over_hash_type,
            reason = "aggregated into a BTreeMap, the same in any order"
        )]
        for key in self.originated.iter() {
            let entry = by_ns.entry(key.namespace().to_owned()).or_insert_with(|| NamespaceStats {
                namespace: key.namespace().to_owned(),
                ..NamespaceStats::default()
            });
            entry.originated += 1;
        }
        let (mut parents, mut orphaned) = (BTreeMap::<&str, ParentStats>::new(), 0);
        for key in &self.feed_keys {
            let Some(feed) = self.feeds.get(key) else { continue };
            let is_orphaned = feed.current.is_none();
            orphaned += is_orphaned as usize;
            let ns_entry = by_ns.entry(key.namespace().to_owned()).or_insert_with(|| NamespaceStats {
                namespace: key.namespace().to_owned(),
                ..NamespaceStats::default()
            });
            ns_entry.feeds += 1;
            ns_entry.orphaned += is_orphaned as usize;
            for (link, joining) in [(&feed.current, false), (&feed.joining, true)] {
                let Some(link) = link else { continue };
                let entry = parents
                    .entry(&link.peer.node)
                    .or_insert_with(|| ParentStats { node: link.peer.node.to_string(), ..ParentStats::default() });
                *(if joining { &mut entry.joining } else { &mut entry.keys }) += 1;
            }
        }
        // In node and lane order, as the maps hold them.
        let downstream = self
            .channels()
            .map(|(d, lane, c)| {
                #[expect(clippy::disallowed_methods, reason = "a sum, the same in any order")]
                let queued_bytes = c.branches.keys().filter_map(|id| self.hub.queue_usage(*id)).map(|u| u.bytes).sum();
                DownstreamStats {
                    node: d.peer.node.to_string(),
                    lane,
                    branches: c.branches.len(),
                    // Not only the ready branches: one held at half its bound in flight is the child's backlog.
                    queued_bytes,
                    pushed_bytes: c.pushed_bytes,
                    pushed_records: c.pushed_records,
                    channel: c.channel,
                    window_bytes: c.window,
                    inflight_bytes: c.inflight,
                    inflight_pushes: c.unacked.len(),
                    round_trip_us: c.rtt.map(|rtt| rtt.as_micros() as u64),
                    delivery_rate: c.rates.front().map_or(0, |(_, rate)| *rate),
                    resent: c.resent,
                    unsent: c.unsent,
                }
            })
            .collect();
        RelayStats {
            hub: self.hub.stats(),
            originated: self.originated.len(),
            feeds: self.feeds.len(),
            orphaned,
            retained_bytes: lock(&self.store).total_bytes() + self.hub.state_bytes(),
            parents: parents.into_values().collect(),
            downstream,
            disk: self.disk.as_ref().map(DiskStore::stats),
            namespaces: by_ns.into_values().collect(),
            ..self.stats.clone()
        }
    }
}

#[cfg(test)]
pub(crate) mod tests;
