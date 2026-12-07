//! The fanout hub: a synchronous, single-owner state machine. It owns no threads, clock or
//! sockets; the host authenticates peers, publishes, drives recovery and drains events.
//!
//! One mutable owner makes "capture the cut and start retaining live batches after it"
//! atomic, which is what makes the replay-to-live join gap-free.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use axon::IdHash;

use crate::disk::DiskError;
use crate::recovery::{
    CompactLimits, Cursor, MemoryState, Payload, ReadBounds, RecoveryError, RecoverySource, SequencedBatch, Snapshot,
    StreamKey, compacted, key_prefix, keyed_key_slice,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Access {
    Publish,
    Subscribe,
    /// A start before the live edge. A relay that denies a child it refuses the child's start behind its position as
    /// `HistoryUnavailable`, so the child takes the stream live.
    Replay,
    Snapshot,
}

/// Exact-key permission checks. Asked when a session acts and again for every subscription
/// in [`StreamHub::update_authorizer`], which is the revocation boundary.
pub trait Authorizer {
    fn authorize(&self, peer: &PeerId, key: &StreamKey, access: Access) -> bool;

    /// Authorizes `peer` with its verified transport principal (for example a SPIFFE URI or DNS SAN),
    /// when authenticated over TLS. Defaults to [`authorize`](Self::authorize).
    fn authorize_principal(&self, peer: &PeerId, principal: Option<&str>, key: &StreamKey, access: Access) -> bool {
        let _ = principal;
        self.authorize(peer, key, access)
    }
}

/// The access as a rule table takes it: `axon_cluster::Allow::stream`.
impl From<Access> for u8 {
    fn from(access: Access) -> u8 {
        access as u8
    }
}

/// A trusted-process policy. It is not authentication.
#[derive(Clone, Copy, Debug, Default)]
pub struct AllowAll;

impl Authorizer for AllowAll {
    fn authorize(&self, _: &PeerId, _: &StreamKey, _: Access) -> bool {
        true
    }
}

impl<T: Authorizer + ?Sized> Authorizer for Arc<T> {
    fn authorize(&self, peer: &PeerId, key: &StreamKey, access: Access) -> bool {
        (**self).authorize(peer, key, access)
    }

    fn authorize_principal(&self, peer: &PeerId, principal: Option<&str>, key: &StreamKey, access: Access) -> bool {
        (**self).authorize_principal(peer, principal, key, access)
    }
}

/// A node's boot. One node has at most one live session with a hub; a different incarnation replaces it.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PeerId {
    pub node: Arc<str>,
    pub incarnation: u128,
}

impl PeerId {
    pub fn new(node: &str, incarnation: u128) -> Self {
        Self { node: node.into(), incarnation }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct HubLimits {
    pub max_sessions: usize,
    pub max_streams: usize,
    pub max_subscriptions: usize,
    pub max_interests_per_session: usize,
    pub max_interest_keys: usize,
    pub max_key_bytes: usize,
    pub max_batch_records: usize,
    pub max_batch_bytes: usize,
    /// Summed over branches: a payload queued on N branches is charged N times.
    pub max_queued_bytes: usize,
    pub max_queued_records: usize,
}

impl Default for HubLimits {
    fn default() -> Self {
        Self {
            max_sessions: 1024,
            max_streams: 4096,
            max_subscriptions: 16_384,
            max_interests_per_session: 4096,
            max_interest_keys: 16_384,
            max_key_bytes: 4096,
            max_batch_records: 4096,
            max_batch_bytes: 1 << 20,
            max_queued_bytes: 256 << 20,
            max_queued_records: 1_000_000,
        }
    }
}

/// One namespace's limits. Subscriptions, ring bytes and parked keys hold on each node, exactly; the rates and open
/// streams hold across the cluster, through the cluster's quotas at each stream's origin. `None` is no limit, except
/// for `parked_keys`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct NamespaceLimits {
    /// Subscriptions to the namespace on this node, until their end is read. A downstream node's branch is not one:
    /// its subscribers are held on their own node.
    pub subscriptions: Option<usize>,
    /// Record bytes of the rings, and the compacted states, of the namespace's streams this node originates. A publish
    /// that would not fit once its own ring gives up its oldest records is refused. A relayed stream's ring is held by
    /// `CoreConfig::rings`.
    pub ring_bytes: Option<usize>,
    pub records_per_sec: Option<u64>,
    pub bytes_per_sec: Option<u64>,
    pub open_streams: Option<u64>,
    /// Keys of an on-demand namespace (`CoreConfig::on_demand`) that wait on this node for their open at once; a want
    /// for one more is refused `LimitExceeded`. Each holds one of the hub's `max_streams`, which every namespace
    /// shares, until nothing wants it. `None` is 1024.
    pub parked_keys: Option<usize>,
}

/// The names of [`NamespaceLimit`], in its order.
pub const NAMESPACE_LIMITS: [&str; 5] = ["subscriptions", "ring_bytes", "records", "bytes", "open_streams"];

/// The limit of [`NamespaceLimits`] a refusal names.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum NamespaceLimit {
    Subscriptions,
    RingBytes,
    Records,
    Bytes,
    OpenStreams,
}

/// Per subscription. Control events are never counted; the terminal event has its own slot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BranchLimits {
    pub max_bytes: usize,
    pub max_records: usize,
    pub max_events: usize,
}

impl BranchLimits {
    /// `CoreConfig::branch`'s default: a stream may have half of it in flight to a child, so 32 MiB carries about
    /// 70 MB/s at a 219 ms round trip.
    pub const BRANCH: Self = Self { max_bytes: 32 << 20, max_records: 65_536, max_events: 4096 };
}

impl Default for BranchLimits {
    /// A subscription's: holds what a parent with the default `CoreConfig` has in flight of one stream, applied back to
    /// back. A new push takes a stream's items while under half its branch is in flight ([`BranchLimits::BRANCH`]),
    /// and one push holds at most 1 MiB, `hub.max_batch_records` (4096) records and `max_push_items` (1024) batches, so
    /// at most 17 MiB, 36864 records and 3072 events. A node hands each push to its subscribers at once, so a smaller
    /// queue would reset a reader that reads once a round trip whenever a far parent's window opens.
    fn default() -> Self {
        Self { max_bytes: Self::BRANCH.max_bytes / 2 + (1 << 20), ..Self::BRANCH }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeliveryPolicy {
    /// Every record matters; a lagging branch is stopped or reset.
    ReplayRequired,
    /// Each batch is one record that replaces the state, so a lagging branch may skip to the latest.
    ReplaceableState,
    /// Every record is [`keyed`](crate::keyed), and the origin keeps the latest record of each key, within the
    /// limits: a `SnapshotThenLive` subscriber gets them, then every record after them. Relays pass records on as
    /// they are.
    Compacted(CompactLimits),
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SlowConsumerPolicy {
    Detach,
    #[default]
    Reset,
    /// Only on a `ReplaceableState` stream.
    CoalesceLatest,
    /// Only on a `Compacted` stream: folds queued keyed batches in place keeping the latest
    /// record per key as a `StreamEvent::Snapshot` when branch limits are hit, falling back to
    /// `ResetRequired(SlowConsumer)` only if distinct keys alone exceed the branch limits.
    CoalesceByKey,
}

impl SlowConsumerPolicy {
    #[inline]
    pub(crate) fn compatible_with(self, policy: DeliveryPolicy) -> bool {
        match self {
            Self::Detach | Self::Reset => true,
            Self::CoalesceLatest => policy == DeliveryPolicy::ReplaceableState,
            Self::CoalesceByKey => matches!(policy, DeliveryPolicy::Compacted(_)),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum StartPosition {
    #[default]
    Live,
    /// Resume strictly after an applied position. Ends `End(StreamClosed)` at a close of the key.
    After(Cursor),
    /// Strictly after the cursor, then the key is followed as a `Live` subscription follows it: at a close it waits with
    /// its position and goes on at the next open of its generation, here or on another node. A new generation ends it
    /// `ResetRequired(GenerationChanged)`. Upstream it is asked as `After`.
    FollowAfter(Cursor),
    /// From record 1 of the current generation.
    First,
    /// The state of a [`Compacted`](DeliveryPolicy::Compacted) stream, then every record after it, on any node. A
    /// stream without compaction has no state: an empty snapshot at record 0, then its whole history. Ends
    /// `End(Revoked)` where `Access::Snapshot` is denied on the way, and `End(SlowConsumer)` on a relay whose
    /// subscriber, branches or pushes cannot hold the state.
    SnapshotThenLive,
}

impl StartPosition {
    /// The start a parent is asked for: what a `FollowAfter` follows is local, so it asks `After`.
    pub(crate) fn upstream(self) -> Self {
        match self {
            Self::FollowAfter(after) => Self::After(after),
            start => start,
        }
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct SubscribeOptions {
    pub start: StartPosition,
    pub slow_consumer: SlowConsumerPolicy,
    pub limits: BranchLimits,
}

/// How [`FollowMode::FollowForever`] recovers after a `ResetRequired` event.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum OnReset {
    /// Re-subscribe at the live edge (`StartPosition::Live`).
    #[default]
    Latest,
    /// Re-subscribe from record 1 of the current generation (`StartPosition::First`).
    First,
    /// Re-subscribe with a fresh compacted snapshot followed by live records (`StartPosition::SnapshotThenLive`).
    SnapshotThenLive,
    /// Re-subscribe from record 1 on [`ResetReason::GenerationChanged`], and at the live edge on other resets.
    FirstOnGenerationElseLatest,
}

impl OnReset {
    /// Maps this reset recovery strategy and `reason` to the next [`StartPosition`].
    pub(crate) fn start_for(self, reason: ResetReason) -> StartPosition {
        match self {
            Self::Latest => StartPosition::Live,
            Self::First => StartPosition::First,
            Self::SnapshotThenLive => StartPosition::SnapshotThenLive,
            Self::FirstOnGenerationElseLatest => match reason {
                ResetReason::GenerationChanged => StartPosition::First,
                _ => StartPosition::Live,
            },
        }
    }
}

/// Automatic re-subscription continuity policy for [`StreamNode::follow`](crate::StreamNode::follow).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum FollowMode {
    /// Deliver events for a single subscription lifecycle and halt on the first `End` or `ResetRequired`.
    #[default]
    Once,
    /// Automatically re-subscribe from the last applied cursor on transient ends (`StreamClosed`, `UpstreamLost`),
    /// halting on `ResetRequired`, `Revoked`, `SessionReplaced`, `SessionExpired`, `SlowConsumer`, or `Unsubscribed`.
    FollowGeneration,
    /// Like [`FollowGeneration`](Self::FollowGeneration), and also automatically re-subscribes after `ResetRequired`
    /// using `on_reset` (emitting `ResetRequired` first so callers can clear local state), while still halting cleanly
    /// on `Revoked`, `SessionReplaced`, `SessionExpired`, or `Unsubscribed`.
    FollowForever { on_reset: OnReset },
}

/// Detailed policy governing resilient re-subscription, reset recovery, retry backoff, and
/// interruption reporting for [`Follower`](crate::Follower) and [`MuxHandle::follow`](crate::MuxHandle::follow).
#[derive(Clone, Debug)]
pub struct FollowPolicy {
    pub mode: FollowMode,
    pub on_generation_changed: OnReset,
    pub on_other_reset: OnReset,
    pub retry_backoff: axon::Backoff,
    pub report_interruptions: bool,
}

impl Default for FollowPolicy {
    fn default() -> Self {
        Self::from(FollowMode::default())
    }
}

impl From<FollowMode> for FollowPolicy {
    fn from(mode: FollowMode) -> Self {
        let on_reset = match mode {
            FollowMode::FollowForever { on_reset } => on_reset,
            FollowMode::Once | FollowMode::FollowGeneration => OnReset::Latest,
        };
        Self {
            mode,
            on_generation_changed: on_reset,
            on_other_reset: on_reset,
            retry_backoff: axon::Backoff::default(),
            report_interruptions: false,
        }
    }
}

impl FollowPolicy {
    /// Creates a policy from `mode` with default retry backoff and interruption reporting off.
    pub fn new(mode: FollowMode) -> Self {
        Self::from(mode)
    }

    /// Overrides the recovery strategy used on [`ResetReason::GenerationChanged`].
    pub fn with_on_generation_changed(mut self, on_reset: OnReset) -> Self {
        self.on_generation_changed = on_reset;
        self
    }

    /// Overrides the recovery strategy used on reset reasons other than `GenerationChanged`.
    pub fn with_on_other_reset(mut self, on_reset: OnReset) -> Self {
        self.on_other_reset = on_reset;
        self
    }

    /// Overrides the bounded retry backoff used for transient subscribe errors.
    pub fn with_retry_backoff(mut self, retry_backoff: axon::Backoff) -> Self {
        self.retry_backoff = retry_backoff;
        self
    }

    /// Enables or disables emitting [`StreamEvent::UpstreamInterrupted`] on transient upstream ends.
    pub fn with_report_interruptions(mut self, report: bool) -> Self {
        self.report_interruptions = report;
        self
    }

    #[cfg(feature = "cluster")]
    pub(crate) fn next_start_for_reset(&self, reason: ResetReason) -> StartPosition {
        match reason {
            ResetReason::GenerationChanged => self.on_generation_changed.start_for(reason),
            other => self.on_other_reset.start_for(other),
        }
    }
}

pub const RESET_REASONS: [&str; 6] =
    ["generation_changed", "slow_consumer", "history_unavailable", "gap", "invalid_recovery", "global_capacity"];
pub const END_REASONS: [&str; 7] = [
    "unsubscribed",
    "session_replaced",
    "session_expired",
    "revoked",
    "slow_consumer",
    "stream_closed",
    "upstream_lost",
];

/// Continuity is broken: the consumer must start over. Indexes [`RESET_REASONS`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum ResetReason {
    GenerationChanged,
    SlowConsumer,
    HistoryUnavailable,
    Gap,
    InvalidRecovery,
    GlobalCapacity,
}

/// Indexes [`END_REASONS`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum EndReason {
    Unsubscribed,
    SessionReplaced,
    SessionExpired,
    Revoked,
    SlowConsumer,
    StreamClosed,
    UpstreamLost,
}

/// Order per subscription: `Ready`, then `Snapshot` if asked for, replayed batches,
/// `CaughtUp`, live batches. `CaughtUp` says the prefix was emitted, not applied or durable.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StreamEvent {
    /// `None` for a live start on a relay stream whose position is not known yet; a second `Ready`
    /// follows once it is. A cursor or `First` start on such a stream sees nothing until then.
    Ready {
        start: Option<Cursor>,
    },
    Snapshot(Snapshot),
    Batch(SequencedBatch),
    CaughtUp {
        through: Cursor,
    },
    /// Replaces the consumer's state; nothing may be inferred about the skipped records.
    Replacement {
        batch: SequencedBatch,
    },
    ResetRequired(ResetReason),
    End(EndReason),
    /// To a `Live` follower of a pulled key: no parent reaches the origin any more. Every parent says it lacks the
    /// key or has lost its own upstream, or none has fed the key for its `upstream_timeout`. Told once per loss, and to a
    /// follower that subscribes before a parent feeds the key again. Not an end: the follower keeps its position, the
    /// same generation goes on if its origin comes back, and a new origin is a new `Ready`.
    OriginLost,
    /// Emitted by a resilient follower when [`FollowPolicy::report_interruptions`] is enabled and
    /// an upstream stream ended transiently before automatic re-subscription.
    UpstreamInterrupted(EndReason),
}

impl StreamEvent {
    pub fn is_terminal(&self) -> bool {
        matches!(self, Self::ResetRequired(_) | Self::End(_))
    }

    fn charge(&self) -> Option<(usize, usize)> {
        match self {
            Self::Batch(b) | Self::Replacement { batch: b } => Some((b.bytes(), b.len())),
            Self::Snapshot(s) => Some((s.bytes(), 0)),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StreamError {
    Forbidden,
    StaleSession,
    UnknownStream,
    UnknownSubscription,
    AlreadyExists,
    LimitExceeded,
    InvalidOptions,
    StaleRevision,
    RevisionConflict,
    /// A change to a node's wanted set was built on a revision its parent does not hold.
    OutOfSync,
    NotRecovering,
    /// A publish would leave a compacted stream past its `CompactLimits`. Nothing of it was applied; removing keys
    /// makes room.
    StateFull,
    /// The origin keeps the stream on disk, and the disk refused it; nothing of the publish was admitted.
    Disk(DiskError),
    Recovery(RecoveryError),
    /// The namespace is at one of its [`NamespaceLimits`]; a cluster-wide one says when to try again.
    QuotaExceeded {
        namespace: Arc<str>,
        limit: NamespaceLimit,
        retry_after: Option<Duration>,
    },
}

impl From<RecoveryError> for StreamError {
    fn from(e: RecoveryError) -> Self {
        Self::Recovery(e)
    }
}

impl StreamError {
    /// Its name on a publish's span.
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Forbidden => "forbidden",
            Self::StaleSession => "stale_session",
            Self::UnknownStream => "unknown_stream",
            Self::UnknownSubscription => "unknown_subscription",
            Self::AlreadyExists => "already_exists",
            Self::LimitExceeded => "limit_exceeded",
            Self::InvalidOptions => "invalid_options",
            Self::StaleRevision => "stale_revision",
            Self::RevisionConflict => "revision_conflict",
            Self::OutOfSync => "out_of_sync",
            Self::NotRecovering => "not_recovering",
            Self::StateFull => "state_full",
            Self::Disk(_) => "disk",
            Self::Recovery(_) => "recovery",
            Self::QuotaExceeded { .. } => "quota_exceeded",
        }
    }
}

impl std::fmt::Display for StreamError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}

impl std::error::Error for StreamError {}

/// A definite rejection: nothing was admitted and the caller gets its records back.
#[derive(Debug)]
pub struct PublishError<T> {
    pub error: StreamError,
    pub returned: T,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecoveryProgress {
    Advanced(Cursor),
    CaughtUp(Cursor),
    /// Backpressure: poll, then drive again.
    Blocked,
    Live,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InterestAck {
    pub revision: u64,
    pub changed: bool,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct QueueUsage {
    pub bytes: usize,
    pub records: usize,
    pub events: usize,
}

pub(crate) struct BranchProbe<'a> {
    pub key: &'a StreamKey,
    pub ended: bool,
    pub inflight: QueueUsage,
    pub reads_history: bool,
    pub pollable: bool,
    pub next_size: Option<(usize, usize)>,
}

impl QueueUsage {
    /// What an event takes of its branch: its bytes, its records and one event; nothing for a control event.
    fn of(event: &StreamEvent) -> Self {
        event.charge().map_or_else(Self::default, |(bytes, records)| Self { bytes, records, events: 1 })
    }

    pub(crate) fn add(&mut self, other: Self) {
        (self.bytes, self.records, self.events) =
            (self.bytes + other.bytes, self.records + other.records, self.events + other.events);
    }

    /// A charge is given back once; never below zero in a release build if one is not.
    fn sub(&mut self, other: Self) {
        debug_assert!(
            self.bytes >= other.bytes && self.records >= other.records && self.events >= other.events,
            "{other:?} given back from {self:?}"
        );
        self.bytes = self.bytes.saturating_sub(other.bytes);
        self.records = self.records.saturating_sub(other.records);
        self.events = self.events.saturating_sub(other.events);
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub struct HubStats {
    pub streams: usize,
    pub sessions: usize,
    pub subscriptions: usize,
    pub recovering: usize,
    pub demand_keys: usize,
    pub queued_bytes: usize,
    pub queued_records: usize,
    pub published_batches: u64,
    pub published_records: u64,
    pub published_bytes: u64,
    /// Records dropped because their positions were already published.
    pub duplicate_records: u64,
    pub publish_rejected: u64,
    /// Counted at `poll`, where queue capacity is released.
    pub delivered_records: u64,
    pub delivered_bytes: u64,
    pub replayed_records: u64,
    pub recovery_blocked: u64,
    pub coalesced: u64,
    /// By [`RESET_REASONS`].
    pub resets: [u64; 6],
    /// By [`END_REASONS`].
    pub ends: [u64; 7],
    /// Refusals at a namespace's limit, by [`NAMESPACE_LIMITS`]; a refused publish is in `publish_rejected` too.
    pub quota_refused: [u64; 5],
}

impl HubStats {
    /// Counts a subscription's terminal event under its reason.
    fn count(&mut self, terminal: &StreamEvent) {
        match terminal {
            StreamEvent::ResetRequired(reason) => self.resets[*reason as usize] += 1,
            StreamEvent::End(reason) => self.ends[*reason as usize] += 1,
            _ => {}
        }
    }
}

struct Session {
    incarnation: u128,
    revision: u64,
    interests: BTreeSet<StreamKey>,
}

/// Per-namespace stream gauges and cumulative counters, aggregated without per-`StreamKey` cardinality.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub struct NamespaceStats {
    pub namespace: String,
    pub streams: usize,
    pub subscriptions: usize,
    pub recovering: usize,
    pub queued_bytes: usize,
    pub queued_records: usize,
    pub originated: usize,
    pub feeds: usize,
    pub orphaned: usize,
    pub published_batches: u64,
    pub published_records: u64,
    pub published_bytes: u64,
    pub delivered_records: u64,
    pub delivered_bytes: u64,
    pub replayed_records: u64,
    pub coalesced: u64,
    /// By [`RESET_REASONS`].
    pub resets: [u64; 6],
    /// By [`END_REASONS`].
    pub ends: [u64; 7],
    /// By [`NAMESPACE_LIMITS`].
    pub quota_refused: [u64; 5],
}

/// Maximum individually tracked namespaces in the dense hot-path table before folding into `"_other"`.
const MAX_TRACKED_NAMESPACES: usize = 254;
const OTHER_NAMESPACE: &str = "_other";

#[derive(Clone, Debug, Default)]
struct NamespaceCounters {
    namespace: String,
    published_batches: u64,
    published_records: u64,
    published_bytes: u64,
    delivered_records: u64,
    delivered_bytes: u64,
    replayed_records: u64,
    coalesced: u64,
    resets: [u64; 6],
    ends: [u64; 7],
    quota_refused: [u64; 5],
}

impl NamespaceCounters {
    fn count(&mut self, terminal: &StreamEvent) {
        match terminal {
            StreamEvent::ResetRequired(reason) => self.resets[*reason as usize] += 1,
            StreamEvent::End(reason) => self.ends[*reason as usize] += 1,
            _ => {}
        }
    }
}

struct Stream {
    /// `None` until a relay stream sees its first batch and adopts the origin's position.
    cursor: Option<Cursor>,
    policy: DeliveryPolicy,
    /// Dense slot indices into `StreamHub::subs`.
    subscribers: Vec<u32>,
    /// Fed by a parent, so a cursor past its position is one it has not received yet.
    relay: bool,
    /// Dense index into `StreamHub::ns_stats` for zero-lookup hot-path namespace accounting.
    ns_idx: u8,
    /// A compacted stream's, at its origin.
    state: Option<MemoryState>,
}

impl Stream {
    /// Whether this stream can serve `SnapshotThenLive` locally without asking an upstream parent.
    fn has_local_snapshot(&self) -> bool {
        !self.relay || (self.cursor.is_some() && self.state.is_some())
    }

    /// `None` before a relay stream has a position.
    fn snapshot(&mut self) -> Option<Snapshot> {
        let cursor = self.cursor?;
        Some(match &mut self.state {
            Some(state) => state.snapshot(cursor),
            None => Snapshot::new(Cursor { sequence: 0, ..cursor }, Vec::new()),
        })
    }

    /// Updates a relay stream's optional cached compacted state as batches arrive.
    /// Never rejects a valid relayed batch: if limits are exceeded or a record is not keyed,
    /// the local cache is cleared and future snapshots fall back to upstream.
    fn apply_relay_batch(&mut self, batch: &SequencedBatch) {
        if !self.relay {
            return;
        }
        let DeliveryPolicy::Compacted(limits) = self.policy else { return };
        if let Some(state) = &mut self.state {
            if !state.apply_no_rollback(batch.records()) {
                self.state = None;
            }
        } else if batch.first() == 1 {
            let mut state = MemoryState::new(limits);
            if state.apply_no_rollback(batch.records()) {
                self.state = Some(state);
            }
        }
    }
}

#[derive(Clone, Copy)]
enum Terminal {
    Reset(ResetReason),
    End(EndReason),
}

impl Terminal {
    fn from_event(event: StreamEvent) -> Self {
        match event {
            StreamEvent::ResetRequired(reason) => Self::Reset(reason),
            StreamEvent::End(reason) => Self::End(reason),
            _ => unreachable!("only terminal events end a subscription"),
        }
    }

    fn into_event(self) -> StreamEvent {
        match self {
            Self::Reset(reason) => StreamEvent::ResetRequired(reason),
            Self::End(reason) => StreamEvent::End(reason),
        }
    }
}

struct Recovering {
    next_after: u64,
    cut: Cursor,
    source: Arc<dyn RecoverySource>,
    with_state: bool,
    /// The source answered `Pending`: it is not asked again until `history_ready`.
    waiting: bool,
}

enum Phase {
    Recovering(Box<Recovering>),
    Live,
    /// A `First` start on a relay stream that had no position yet.
    WaitingAny,
    /// A cursor start on a relay stream ahead of its position: nothing is queued until the stream reaches it.
    WaitingAt(Cursor),
    /// A `SnapshotThenLive` start on a relay stream: nothing is queued until its parent sends a snapshot.
    Snapshot(Option<Arc<dyn RecoverySource>>),
    Done,
}

const FLAG_LIVE: u8 = 1 << 0;
const FLAG_DONE: u8 = 1 << 1;
const FLAG_RECOVERING: u8 = 1 << 2;
const FLAG_UNPLACED: u8 = 1 << 3;
const FLAG_HAS_REST: u8 = 1 << 4;
const FLAG_HAS_HELD: u8 = 1 << 5;
const FLAG_HAS_INFLIGHT: u8 = 1 << 6;
const FLAG_HAS_AT: u8 = 1 << 7;

const FAST_DELIVER_MASK: u8 = FLAG_LIVE | FLAG_UNPLACED | FLAG_HAS_INFLIGHT | FLAG_HAS_REST | FLAG_HAS_AT;
const FAST_DELIVER_WANT: u8 = FLAG_LIVE | FLAG_HAS_AT;
const FAST_POLL_MASK: u8 = FLAG_HAS_REST | FLAG_HAS_HELD | FLAG_RECOVERING;

/// Cache-hot subscription fields touched on every `deliver` and `poll`.
struct SubHot {
    front: Option<StreamEvent>,
    at_gen: u64,
    at_seq: u64,
    usage: QueueUsage,
    limits: BranchLimits,
    /// Live batches at the back of the queue, held until recovery reaches the cut.
    tail: u32,
    terminal: Option<Terminal>,
    flags: u8,
    /// Dense index into `StreamHub::ns_stats` (fits in existing tail padding).
    ns_idx: u8,
}

impl SubHot {
    #[inline]
    fn at(&self) -> Option<Cursor> {
        if self.flags & FLAG_HAS_AT != 0 {
            Some(Cursor { generation: self.at_gen, sequence: self.at_seq })
        } else {
            None
        }
    }

    #[inline]
    fn set_at(&mut self, at: Option<Cursor>) {
        match at {
            Some(c) => {
                self.at_gen = c.generation;
                self.at_seq = c.sequence;
                self.flags |= FLAG_HAS_AT;
            }
            None => {
                self.flags &= !FLAG_HAS_AT;
            }
        }
    }

    #[inline]
    fn set_flag(&mut self, bit: u8, on: bool) {
        if on {
            self.flags |= bit;
        } else {
            self.flags &= !bit;
        }
    }

    #[inline]
    fn is_done(&self) -> bool {
        self.flags & FLAG_DONE != 0
    }
}

/// Cold subscription metadata kept in a parallel slab so hot fan-out loops stay dense in L2 cache.
struct SubCold {
    id: u64,
    peer: PeerId,
    key: StreamKey,
    policy: SlowConsumerPolicy,
    rest: VecDeque<StreamEvent>,
    /// Polled with [`StreamHub::poll_charged`] and not yet given back: a downstream branch's records in pushes the
    /// child has not applied. Counted against the branch's limits with `usage`, not against the hub's total.
    inflight: QueueUsage,
    phase: Phase,
    /// Survives restarts and closes of the key: a `Ready` marks each one instead of a terminal event.
    follow: bool,
    /// A [`FollowAfter`](StartPosition::FollowAfter) follower: held to the generation of its position.
    one_generation: bool,
    /// A branch waiting for the snapshot its relay asked its own parent for.
    awaits_state: bool,
    /// The state for a branch, queued once it has stopped replaying and has room for it, so it never holds back what
    /// it follows.
    held: Option<Box<Snapshot>>,
}

struct SubMut<'a> {
    hot: &'a mut SubHot,
    cold: &'a mut SubCold,
}

/// Dense split hot/cold slab of live subscriptions with a bounded direct-index window for fast `id -> slot` lookup.
struct Subs {
    hot: Vec<Option<SubHot>>,
    cold: Vec<Option<SubCold>>,
    free: Vec<u32>,
    free_rest: Vec<VecDeque<StreamEvent>>,
    len: usize,
    base: u64,
    direct: Vec<u32>,
    direct_live: usize,
    overflow: HashMap<u64, u32, IdHash>,
}

impl Subs {
    const DIRECT_CAP: usize = 65_536;

    fn new() -> Self {
        Self {
            hot: Vec::new(),
            cold: Vec::new(),
            free: Vec::new(),
            free_rest: Vec::new(),
            len: 0,
            base: 1,
            direct: Vec::new(),
            direct_live: 0,
            overflow: HashMap::default(),
        }
    }

    #[inline]
    fn take_rest(&mut self) -> VecDeque<StreamEvent> {
        self.free_rest.pop().unwrap_or_default()
    }

    #[inline]
    fn recycle_rest(&mut self, mut rest: VecDeque<StreamEvent>) {
        rest.clear();
        if rest.capacity() > 0 && rest.capacity() <= 64 && self.free_rest.len() < 64 {
            self.free_rest.push(rest);
        }
    }

    #[inline]
    fn len(&self) -> usize {
        self.len
    }

    #[inline]
    fn slot_of(&self, id: u64) -> Option<u32> {
        let off = id.wrapping_sub(self.base);
        if off < self.direct.len() as u64 {
            let slot = self.direct[off as usize];
            (slot != u32::MAX).then_some(slot)
        } else if !self.overflow.is_empty() {
            self.overflow.get(&id).copied()
        } else {
            None
        }
    }

    #[inline]
    fn hot(&self, slot: u32) -> Option<&SubHot> {
        self.hot.get(slot as usize)?.as_ref()
    }

    #[inline]
    fn hot_mut(&mut self, slot: u32) -> Option<&mut SubHot> {
        self.hot.get_mut(slot as usize)?.as_mut()
    }

    #[inline]
    fn slot(&self, slot: u32) -> Option<(&SubHot, &SubCold)> {
        let h = self.hot.get(slot as usize)?.as_ref()?;
        let c = self.cold.get(slot as usize)?.as_ref()?;
        Some((h, c))
    }

    #[inline]
    fn slot_mut(&mut self, slot: u32) -> Option<SubMut<'_>> {
        let h = self.hot.get_mut(slot as usize)?.as_mut()?;
        let c = self.cold.get_mut(slot as usize)?.as_mut()?;
        Some(SubMut { hot: h, cold: c })
    }

    #[inline]
    fn get(&self, id: u64) -> Option<(&SubHot, &SubCold)> {
        let slot = self.slot_of(id)?;
        let h = self.hot[slot as usize].as_ref()?;
        let c = self.cold[slot as usize].as_ref()?;
        Some((h, c))
    }

    #[inline]
    fn get_mut(&mut self, id: u64) -> Option<SubMut<'_>> {
        let slot = self.slot_of(id)?;
        let h = self.hot[slot as usize].as_mut()?;
        let c = self.cold[slot as usize].as_mut()?;
        Some(SubMut { hot: h, cold: c })
    }

    #[inline]
    fn contains_key(&self, id: u64) -> bool {
        self.slot_of(id).is_some()
    }

    fn insert(&mut self, id: u64, hot: SubHot, cold: SubCold) -> u32 {
        let slot = match self.free.pop() {
            Some(idx) => {
                self.hot[idx as usize] = Some(hot);
                self.cold[idx as usize] = Some(cold);
                idx
            }
            None => {
                let idx = self.hot.len() as u32;
                self.hot.push(Some(hot));
                self.cold.push(Some(cold));
                idx
            }
        };
        self.len += 1;
        if self.direct_live == 0 && self.overflow.is_empty() {
            self.direct.clear();
            self.base = id;
        }
        if id >= self.base {
            let off = (id - self.base) as usize;
            if off == self.direct.len() && off < Self::DIRECT_CAP {
                self.direct.push(slot);
                self.direct_live += 1;
                return slot;
            }
            if off < self.direct.len() {
                self.direct[off] = slot;
                self.direct_live += 1;
                return slot;
            }
        }
        self.overflow.insert(id, slot);
        slot
    }

    fn remove(&mut self, id: u64) -> Option<(SubHot, SubCold)> {
        let slot = if id >= self.base && ((id - self.base) as usize) < self.direct.len() {
            let off = (id - self.base) as usize;
            let slot = std::mem::replace(&mut self.direct[off], u32::MAX);
            if slot == u32::MAX {
                return None;
            }
            self.direct_live -= 1;
            slot
        } else {
            self.overflow.remove(&id)?
        };
        self.len -= 1;
        self.free.push(slot);
        if self.len == 0 {
            self.direct.clear();
        }
        let h = self.hot[slot as usize].take()?;
        let mut c = self.cold[slot as usize].take()?;
        let rest = std::mem::take(&mut c.rest);
        self.recycle_rest(rest);
        Some((h, c))
    }

    fn iter(&self) -> impl Iterator<Item = (&SubHot, &SubCold)> {
        self.hot.iter().zip(&self.cold).filter_map(|(h, c)| Some((h.as_ref()?, c.as_ref()?)))
    }
}

#[inline]
fn queue_len(hot: &SubHot, cold: &SubCold) -> usize {
    usize::from(hot.front.is_some()) + cold.rest.len()
}

#[inline]
fn sub_pollable(hot: &SubHot, cold: &SubCold) -> bool {
    if hot.tail == 0 {
        hot.front.is_some() || hot.terminal.is_some()
    } else {
        queue_len(hot, cold) > hot.tail as usize || hot.terminal.is_some()
    }
}

/// Single-entry per-`deliver` memo for `CoalesceByKey`, sharing the folded `Snapshot` across
/// subscribers that hold the exact same sequence of queued data `Arc<[Payload]>` buffers.
struct CoalesceMemo {
    sig: [Option<Arc<[Payload]>>; 8],
    sig_len: usize,
    snapshot: Snapshot,
}

#[inline]
fn event_records_arc(ev: &StreamEvent) -> Option<&Arc<[Payload]>> {
    match ev {
        StreamEvent::Batch(b) | StreamEvent::Replacement { batch: b } => Some(b.records_arc()),
        StreamEvent::Snapshot(s) => Some(s.records_arc()),
        _ => None,
    }
}

impl CoalesceMemo {
    #[inline]
    fn matches(&self, old_front: Option<&StreamEvent>, rest: &VecDeque<StreamEvent>) -> bool {
        let mut idx = 0usize;
        for ev in old_front.into_iter().chain(rest.iter()) {
            if let Some(arc) = event_records_arc(ev) {
                if idx >= self.sig_len {
                    return false;
                }
                let Some(expected) = &self.sig[idx] else { return false };
                if !Arc::ptr_eq(arc, expected) {
                    return false;
                }
                idx += 1;
            }
        }
        idx == self.sig_len
    }

    fn capture(old_front: Option<&StreamEvent>, rest: &VecDeque<StreamEvent>, snapshot: Snapshot) -> Option<Self> {
        let mut sig: [Option<Arc<[Payload]>>; 8] = [const { None }; 8];
        let mut sig_len = 0usize;
        for ev in old_front.into_iter().chain(rest.iter()) {
            if let Some(arc) = event_records_arc(ev) {
                if sig_len >= sig.len() {
                    return None;
                }
                sig[sig_len] = Some(arc.clone());
                sig_len += 1;
            }
        }
        Some(Self { sig, sig_len, snapshot })
    }
}

impl SubMut<'_> {
    #[inline]
    fn set_phase(&mut self, phase: Phase) {
        self.hot.flags &= !(FLAG_LIVE | FLAG_DONE | FLAG_RECOVERING);
        match &phase {
            Phase::Live => self.hot.flags |= FLAG_LIVE,
            Phase::Done => self.hot.flags |= FLAG_DONE,
            Phase::Recovering(_) => self.hot.flags |= FLAG_RECOVERING,
            _ => {}
        }
        self.cold.phase = phase;
    }

    #[inline]
    fn queue_len(&self) -> usize {
        queue_len(self.hot, self.cold)
    }

    #[inline]
    fn queue_back(&self) -> Option<&StreamEvent> {
        self.cold.rest.back().or(self.hot.front.as_ref())
    }

    #[inline]
    fn queue_push_back(&mut self, event: StreamEvent) {
        if self.hot.front.is_none() {
            self.hot.front = Some(event);
        } else {
            self.cold.rest.push_back(event);
            self.hot.flags |= FLAG_HAS_REST;
        }
    }

    #[inline]
    fn queue_pop_back(&mut self) -> Option<StreamEvent> {
        if let Some(event) = self.cold.rest.pop_back() {
            if self.cold.rest.is_empty() {
                self.hot.flags &= !FLAG_HAS_REST;
            }
            Some(event)
        } else {
            self.hot.front.take()
        }
    }

    fn queue_insert(&mut self, at: usize, event: StreamEvent) {
        if at == self.queue_len() {
            self.queue_push_back(event);
        } else if at == 0 {
            if let Some(old) = self.hot.front.replace(event) {
                self.cold.rest.push_front(old);
                self.hot.flags |= FLAG_HAS_REST;
            }
        } else {
            self.cold.rest.insert(at - 1, event);
            self.hot.flags |= FLAG_HAS_REST;
        }
    }

    /// What the branch holds: queued, and in flight to its child.
    #[inline]
    fn held(&self) -> QueueUsage {
        let mut held = self.hot.usage;
        held.add(self.cold.inflight);
        held
    }

    fn fits(&self, bytes: usize, records: usize, total: &QueueUsage, hub: &HubLimits) -> (bool, bool) {
        let held = self.held();
        let branch = held.events < self.hot.limits.max_events
            && held.bytes + bytes <= self.hot.limits.max_bytes
            && held.records + records <= self.hot.limits.max_records;
        let global = total.bytes + bytes <= hub.max_queued_bytes && total.records + records <= hub.max_queued_records;
        (branch, global)
    }

    /// The only place queue capacity is taken.
    fn enqueue(&mut self, at: usize, event: StreamEvent, total: &mut QueueUsage) {
        let charge = QueueUsage::of(&event);
        self.hot.usage.add(charge);
        (total.bytes, total.records) = (total.bytes + charge.bytes, total.records + charge.records);
        self.queue_insert(at, event);
    }

    /// A control event after everything queued, held with the live tail while a replay runs.
    fn push(&mut self, event: StreamEvent) {
        self.queue_push_back(event);
        if matches!(self.cold.phase, Phase::Recovering(_)) {
            self.hot.tail += 1;
        }
    }

    /// Whether the stream's new position `to` is news to this subscription: not when it is behind the subscription's
    /// own in its generation, and a reset when it is past it, where it would skip records, or in another generation
    /// than one held to its own.
    fn moves_to(&self, to: Cursor) -> Result<bool, StreamEvent> {
        match self.hot.at() {
            Some(at) if self.cold.one_generation && at.generation != to.generation => {
                Err(StreamEvent::ResetRequired(ResetReason::GenerationChanged))
            }
            Some(at) if at.generation == to.generation && to.sequence > at.sequence => {
                Err(StreamEvent::ResetRequired(ResetReason::HistoryUnavailable))
            }
            Some(at) if at.generation == to.generation => Ok(to.sequence == at.sequence),
            _ => Ok(true),
        }
    }

    /// A positioned `Ready`, unless the subscription is past it.
    fn announce(&mut self, to: Cursor) -> Result<(), StreamEvent> {
        if self.moves_to(to)? {
            self.hot.set_at(Some(to));
            self.hot.flags &= !FLAG_UNPLACED;
            self.push(StreamEvent::Ready { start: Some(to) });
        }
        Ok(())
    }

    /// A follower's new position, or `None` while the stream has none. An unpolled one it replaces carried nothing the
    /// new one does not.
    fn ready(&mut self, start: Option<Cursor>) -> Result<(), StreamEvent> {
        if let Some(to) = start
            && !self.moves_to(to)?
        {
            return Ok(());
        }
        // Not a position for none: the generation it announced would go unannounced.
        let replaced = |s: &Option<Cursor>| start.is_some() || s.is_none();
        if self.hot.tail == 0 && matches!(self.queue_back(), Some(StreamEvent::Ready { start: s }) if replaced(s)) {
            self.queue_pop_back();
        }
        if start.is_some() {
            self.hot.set_at(start);
        }
        self.hot.set_flag(FLAG_UNPLACED, start.is_none());
        self.push(StreamEvent::Ready { start });
        Ok(())
    }

    /// The only place queue capacity is given back.
    fn release(&mut self, event: &StreamEvent, total: &mut QueueUsage) {
        if let Some((bytes, records)) = event.charge() {
            self.hot.usage.bytes -= bytes;
            self.hot.usage.records -= records;
            self.hot.usage.events -= 1;
            total.bytes -= bytes;
            total.records -= records;
        }
    }

    /// At a close or a reset the source of its replay goes: a follower still replaying goes on from the last position
    /// it was given, and the live batches held behind the replay are given back. One held to its generation waits for
    /// its stream to come back to that position, and is told `CaughtUp` there; a `Live` one is told it at once, and
    /// goes on as any `Live` follower at it.
    fn stop_replay(&mut self, total: &mut QueueUsage) {
        let Phase::Recovering(rec) = &self.cold.phase else { return };
        let (next_after, cut) = (rec.next_after, rec.cut);
        for _ in 0..self.hot.tail {
            let event = self.queue_pop_back().expect("the tail is queued");
            self.release(&event, total);
        }
        let given = Cursor { generation: cut.generation, sequence: next_after };
        let phase = if self.cold.one_generation {
            Phase::WaitingAt(given)
        } else {
            self.queue_push_back(StreamEvent::CaughtUp { through: given });
            Phase::Live
        };
        self.hot.tail = 0;
        self.hot.set_at(Some(given));
        self.set_phase(phase);
    }

    /// Behind the position its stream opened at, which `source` holds from its own on: it is told its own position,
    /// as at an open there, then replays the rest to `cut` and goes on live.
    fn catch_up(&mut self, at: Cursor, cut: Cursor, source: Arc<dyn RecoverySource>) {
        let _ = self.ready(Some(at));
        self.hot.set_at(Some(cut));
        self.set_phase(Phase::Recovering(Box::new(Recovering {
            next_after: at.sequence,
            cut,
            source,
            with_state: false,
            waiting: false,
        })));
    }

    /// Goes live once the stream is at or past a waiting start.
    fn reach(&mut self, at: u64) {
        if let Phase::WaitingAt(after) = self.cold.phase
            && at >= after.sequence
        {
            self.hot.set_at(Some(after));
            self.hot.flags &= !FLAG_UNPLACED;
            self.queue_push_back(StreamEvent::Ready { start: Some(after) });
            self.queue_push_back(StreamEvent::CaughtUp { through: after });
            self.set_phase(Phase::Live);
        }
    }

    #[inline]
    fn pollable(&self) -> bool {
        sub_pollable(self.hot, self.cold)
    }

    /// Its first events: `Ready`, the state if it has one, then a replay to `cut` or `CaughtUp` at once.
    fn begin(
        &mut self,
        start: Option<Cursor>,
        snapshot: Option<Snapshot>,
        replay: Option<(u64, Cursor, Arc<dyn RecoverySource>)>,
        total: &mut QueueUsage,
    ) {
        self.queue_push_back(StreamEvent::Ready { start });
        let with_state = snapshot.is_some();
        self.hot.set_at(replay.as_ref().map_or(start, |(_, cut, _)| Some(*cut)));
        if let Some(snapshot) = snapshot {
            self.enqueue(1, StreamEvent::Snapshot(snapshot), total);
        }
        let phase = match replay {
            Some((next_after, cut, source)) => {
                Phase::Recovering(Box::new(Recovering { next_after, cut, source, with_state, waiting: false }))
            }
            None => {
                self.queue_push_back(StreamEvent::CaughtUp { through: start.unwrap_or_default() });
                Phase::Live
            }
        };
        self.set_phase(phase);
    }

    /// `true` when the state still waits with nothing to poll ahead of it and nothing in flight: only the hub's
    /// global room is short, and no poll or discharge of this branch would come to try again.
    fn release_held(&mut self, total: &mut QueueUsage, hub: &HubLimits) -> bool {
        let Some(s) = self.cold.held.as_ref().filter(|_| !matches!(self.cold.phase, Phase::Recovering(_))) else {
            return false;
        };
        if self.fits(s.bytes(), 0, total, hub) == (true, true) {
            let at = self.queue_len();
            let snapshot = self.cold.held.take().expect("looked at above");
            self.hot.flags &= !FLAG_HAS_HELD;
            self.enqueue(at, StreamEvent::Snapshot(*snapshot), total);
            return false;
        }
        !self.pollable() && self.cold.inflight == QueueUsage::default()
    }

    /// Admits a live batch or says how the branch ends.
    fn offer(
        &mut self,
        batch: &SequencedBatch,
        total: &mut QueueUsage,
        hub: &HubLimits,
        coalesced: &mut u64,
        memo: &mut Option<CoalesceMemo>,
    ) -> Result<(), StreamEvent> {
        if matches!(self.cold.phase, Phase::Snapshot(_)) {
            return Ok(());
        }
        if let Phase::WaitingAt(after) = self.cold.phase {
            self.reach(batch.last());
            return match batch.clone().after(after.sequence) {
                Some(rest) => self.offer(&rest, total, hub, coalesced, memo),
                None => Ok(()),
            };
        }
        // Held to its own position: what it was given is dropped, a skip past it is a reset, and a new generation is
        // announced.
        let from = Cursor { generation: batch.generation(), sequence: batch.first() - 1 };
        let trimmed;
        let batch = match self.hot.at() {
            Some(at) if !self.moves_to(from)? => {
                let Some(rest) = batch.clone().after(at.sequence) else { return Ok(()) };
                trimmed = rest;
                &trimmed
            }
            Some(at) if at.generation != from.generation => {
                self.hot.flags &= !FLAG_UNPLACED;
                self.push(StreamEvent::Ready { start: Some(from) });
                batch
            }
            _ => batch,
        };
        if self.hot.flags & FLAG_UNPLACED != 0 {
            self.hot.flags &= !FLAG_UNPLACED;
            self.push(StreamEvent::Ready { start: Some(Cursor { sequence: batch.first() - 1, ..from }) });
        }
        self.hot.set_at(Some(batch.cursor()));
        let (bytes, records) = (batch.bytes(), batch.len());
        let (branch, global) = self.fits(bytes, records, total, hub);
        if branch && global {
            self.hot.usage.bytes += bytes;
            self.hot.usage.records += records;
            self.hot.usage.events += 1;
            total.bytes += bytes;
            total.records += records;
            self.queue_push_back(StreamEvent::Batch(batch.clone()));
            if matches!(self.cold.phase, Phase::Recovering(_)) {
                self.hot.tail += 1;
            }
            return Ok(());
        }
        match self.cold.policy {
            SlowConsumerPolicy::Detach => Err(StreamEvent::End(EndReason::SlowConsumer)),
            SlowConsumerPolicy::Reset => Err(StreamEvent::ResetRequired(ResetReason::SlowConsumer)),
            SlowConsumerPolicy::CoalesceLatest => {
                let old_front = self.hot.front.take();
                let old_rest = std::mem::take(&mut self.cold.rest);
                self.hot.flags &= !FLAG_HAS_REST;
                for event in old_front.into_iter().chain(old_rest) {
                    if event.charge().is_some() {
                        self.release(&event, total);
                    } else {
                        self.queue_push_back(event);
                    }
                }
                self.hot.tail = 0;
                self.set_phase(Phase::Live);
                if !self.fits(bytes, records, total, hub).1 {
                    return Err(StreamEvent::ResetRequired(ResetReason::GlobalCapacity));
                }
                *coalesced += 1;
                self.hot.usage.bytes += bytes;
                self.hot.usage.records += records;
                self.hot.usage.events += 1;
                total.bytes += bytes;
                total.records += records;
                self.queue_push_back(StreamEvent::Replacement { batch: batch.clone() });
                Ok(())
            }
            SlowConsumerPolicy::CoalesceByKey => {
                let mut old_front = self.hot.front.take();
                let mut control: Vec<StreamEvent> = Vec::new();
                let mut fast_ok = false;
                if let Some(ev) = &old_front
                    && let Some((b, r)) = ev.charge()
                {
                    self.hot.usage.bytes -= b;
                    self.hot.usage.records -= r;
                    self.hot.usage.events -= 1;
                    total.bytes -= b;
                    total.records -= r;
                    fast_ok = matches!(ev, StreamEvent::Snapshot(_));
                }
                for ev in &self.cold.rest {
                    if let Some((b, r)) = ev.charge() {
                        self.hot.usage.bytes -= b;
                        self.hot.usage.records -= r;
                        self.hot.usage.events -= 1;
                        total.bytes -= b;
                        total.records -= r;
                        if matches!(ev, StreamEvent::Snapshot(_)) {
                            fast_ok = false;
                        }
                    }
                }
                let snapshot = if let Some(m) = memo.as_ref()
                    && m.matches(old_front.as_ref(), &self.cold.rest)
                {
                    m.snapshot.clone()
                } else {
                    // Fastest path: update a uniquely-owned front Snapshot in place when all incoming keys exist in it.
                    let mut reused_snap: Option<Snapshot> = None;
                    if fast_ok
                        && let Some(StreamEvent::Snapshot(snap)) = old_front.as_mut()
                        && let Some(new_bytes) = coalesce_update_in_place(snap, &self.cold.rest, batch.records())
                    {
                        snap.set_meta(batch.cursor(), new_bytes);
                        if let Some(StreamEvent::Snapshot(snap)) = old_front.take() {
                            reused_snap = Some(snap);
                        }
                    }
                    match reused_snap {
                        Some(snap) => snap,
                        None => {
                            let built = if fast_ok && let Some(StreamEvent::Snapshot(s)) = old_front.as_ref() {
                                coalesce_merge_sorted(
                                    s.records(),
                                    s.is_sorted_unique(),
                                    &self.cold.rest,
                                    batch.records(),
                                )
                            } else {
                                None
                            };
                            let (records_arc, snap_bytes) = built.unwrap_or_else(|| {
                                coalesce_fold_all(old_front.as_ref(), &self.cold.rest, batch.records())
                            });
                            let snap = Snapshot::from_arc_parts_sorted(batch.cursor(), records_arc, snap_bytes);
                            if let Some(captured) =
                                CoalesceMemo::capture(old_front.as_ref(), &self.cold.rest, snap.clone())
                            {
                                *memo = Some(captured);
                            }
                            snap
                        }
                    }
                };
                // Preserve any control events while reusing `self.cold.rest`'s allocation.
                if let Some(ev) = old_front
                    && ev.charge().is_none()
                {
                    control.push(ev);
                }
                for ev in self.cold.rest.drain(..) {
                    if ev.charge().is_none() {
                        control.push(ev);
                    }
                }
                self.hot.flags &= !FLAG_HAS_REST;
                for ev in control {
                    self.queue_push_back(ev);
                }
                self.hot.tail = 0;
                self.set_phase(Phase::Live);
                let snap_bytes = snapshot.bytes();
                match self.fits(snap_bytes, 0, total, hub) {
                    (true, true) => {
                        *coalesced += 1;
                        self.hot.usage.bytes += snap_bytes;
                        self.hot.usage.events += 1;
                        total.bytes += snap_bytes;
                        self.queue_push_back(StreamEvent::Snapshot(snapshot));
                        Ok(())
                    }
                    (false, _) => Err(StreamEvent::ResetRequired(ResetReason::SlowConsumer)),
                    (true, false) => Err(StreamEvent::ResetRequired(ResetReason::GlobalCapacity)),
                }
            }
        }
    }

    fn end(&mut self, terminal: StreamEvent, total: &mut QueueUsage) {
        total.bytes -= self.hot.usage.bytes;
        total.records -= self.hot.usage.records;
        self.hot.usage = QueueUsage::default();
        self.hot.front = None;
        self.cold.rest.clear();
        self.hot.flags &= !FLAG_HAS_REST;
        self.hot.tail = 0;
        self.hot.terminal = Some(Terminal::from_event(terminal));
        self.set_phase(Phase::Done);
    }
}

/// Updates a uniquely-owned sorted `Snapshot` in place when every incoming keyed record updates a key
/// already present in the snapshot. Returns the updated snapshot byte size on success, or `None` if a new
/// key was introduced or the snapshot is shared/unsorted.
fn coalesce_update_in_place(snap: &mut Snapshot, rest: &VecDeque<StreamEvent>, incoming: &[Payload]) -> Option<usize> {
    if !snap.is_sorted_unique() {
        return None;
    }
    let prev_bytes = snap.bytes();
    let slice = Arc::get_mut(snap.records_arc_mut())?;
    if slice.is_empty() {
        return None;
    }
    let mut new_cap = incoming.len();
    for ev in rest {
        match ev {
            StreamEvent::Batch(b) | StreamEvent::Replacement { batch: b } => new_cap += b.records().len(),
            _ => {}
        }
    }
    if new_cap == 0 {
        return Some(prev_bytes);
    }
    // Verify keys exist and record `(target_index, &Payload)` before mutating `slice`, so any miss leaves `snap` untouched.
    let dummy = incoming.first().or_else(|| {
        rest.iter().find_map(|ev| match ev {
            StreamEvent::Batch(b) | StreamEvent::Replacement { batch: b } => b.records().first(),
            _ => None,
        })
    })?;
    let mut updates_stack = [(0usize, dummy); 64];
    let mut updates_heap: Vec<(usize, &Payload)> = Vec::new();
    let use_stack = new_cap <= updates_stack.len();
    if !use_stack {
        updates_heap.reserve(new_cap);
    }
    let mut updates_len = 0usize;
    // Safe: `snap.is_sorted_unique()` guarantees every record in `slice` was validated by `keyed_key_slice` and sorted.
    let find_pos = |slice: &[Payload], key: &[u8]| -> Option<usize> {
        slice
            .binary_search_by(|r| {
                let l = u16::from_be_bytes([r[0], r[1]]) as usize;
                r[2..2 + l].cmp(key)
            })
            .ok()
    };
    for ev in rest {
        match ev {
            StreamEvent::Batch(b) | StreamEvent::Replacement { batch: b } => {
                for rec in b.records() {
                    if let Some(key) = keyed_key_slice(rec) {
                        let pos = find_pos(slice, key)?;
                        if use_stack {
                            updates_stack[updates_len] = (pos, rec);
                            updates_len += 1;
                        } else {
                            updates_heap.push((pos, rec));
                        }
                    }
                }
            }
            _ => {}
        }
    }
    for rec in incoming {
        if let Some(key) = keyed_key_slice(rec) {
            let pos = find_pos(slice, key)?;
            if use_stack {
                updates_stack[updates_len] = (pos, rec);
                updates_len += 1;
            } else {
                updates_heap.push((pos, rec));
            }
        }
    }
    let updates: &[(usize, &Payload)] = if use_stack { &updates_stack[..updates_len] } else { &updates_heap };
    let mut bytes = prev_bytes;
    for &(pos, rec) in updates {
        let old_len = slice[pos].len();
        let new_len = rec.len();
        bytes = bytes + new_len - old_len;
        slice[pos] = rec.clone();
    }
    Some(bytes)
}

#[inline]
fn dedup_sorted_entries<'a>(entries: &mut [(u64, &'a [u8], u32, &'a Payload)]) -> usize {
    if entries.is_empty() {
        return 0;
    }
    entries.sort_unstable_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(b.1)).then_with(|| a.2.cmp(&b.2)));
    let mut write = 0usize;
    for read in 1..entries.len() {
        if entries[write].0 == entries[read].0 && entries[write].1 == entries[read].1 {
            // Later order wins for duplicate keys.
            entries[write] = entries[read];
        } else {
            write += 1;
            entries[write] = entries[read];
        }
    }
    write + 1
}

/// Fast path for `CoalesceByKey` when the front event is already a sorted unique-key `Snapshot`:
/// sorts only the new batch records and performs a linear merge without `BTreeMap` or `Bytes::slice`.
fn coalesce_merge_sorted<'a>(
    base_recs: &'a [Payload],
    base_sorted: bool,
    rest: &'a VecDeque<StreamEvent>,
    incoming: &'a [Payload],
) -> Option<(Arc<[Payload]>, usize)> {
    let mut new_cap = incoming.len();
    for ev in rest {
        match ev {
            StreamEvent::Batch(b) | StreamEvent::Replacement { batch: b } => new_cap += b.records().len(),
            _ => {}
        }
    }
    let dummy = incoming.first().or_else(|| base_recs.first())?;
    let mut new_stack = [(0u64, &[][..], 0u32, dummy); 64];
    let mut new_heap: Vec<(u64, &'a [u8], u32, &'a Payload)> = Vec::new();
    let use_stack = new_cap <= new_stack.len();
    if !use_stack {
        new_heap.reserve(new_cap);
    }
    let mut new_len = 0usize;
    let mut order = 0u32;
    let mut push_rec = |rec: &'a Payload| {
        if let Some(key) = keyed_key_slice(rec) {
            let item = (key_prefix(key), key, order, rec);
            order += 1;
            if use_stack {
                new_stack[new_len] = item;
                new_len += 1;
            } else {
                new_heap.push(item);
            }
        }
    };
    for ev in rest {
        match ev {
            StreamEvent::Batch(b) | StreamEvent::Replacement { batch: b } => {
                for rec in b.records() {
                    push_rec(rec);
                }
            }
            _ => {}
        }
    }
    for rec in incoming {
        push_rec(rec);
    }
    let new_slice: &[(u64, &[u8], u32, &Payload)] = if use_stack {
        let n = dedup_sorted_entries(&mut new_stack[..new_len]);
        &new_stack[..n]
    } else {
        let n = dedup_sorted_entries(&mut new_heap);
        &new_heap[..n]
    };

    let max_out = base_recs.len() + new_slice.len();
    let mut out_stack = [dummy; 256];
    let mut out_heap: Vec<&Payload> = Vec::new();
    let use_out_stack = max_out <= out_stack.len();
    if !use_out_stack {
        out_heap.reserve(max_out);
    }
    let mut out_len = 0usize;
    let mut snap_bytes = 0usize;
    let mut prev_base_key: Option<&[u8]> = None;
    let (mut bi, mut ni) = (0usize, 0usize);

    while bi < base_recs.len() && ni < new_slice.len() {
        let b_rec = &base_recs[bi];
        let b_key = if base_sorted {
            let l = u16::from_be_bytes([b_rec[0], b_rec[1]]) as usize;
            &b_rec[2..2 + l]
        } else {
            let k = keyed_key_slice(b_rec)?;
            if let Some(prev) = prev_base_key
                && k <= prev
            {
                return None;
            }
            k
        };
        let n_key = new_slice[ni].1;
        let chosen = match b_key.cmp(n_key) {
            std::cmp::Ordering::Less => {
                if !base_sorted {
                    prev_base_key = Some(b_key);
                }
                bi += 1;
                b_rec
            }
            std::cmp::Ordering::Equal => {
                if !base_sorted {
                    prev_base_key = Some(b_key);
                }
                bi += 1;
                let r = new_slice[ni].3;
                ni += 1;
                r
            }
            std::cmp::Ordering::Greater => {
                let r = new_slice[ni].3;
                ni += 1;
                r
            }
        };
        snap_bytes += 4 + chosen.len();
        if use_out_stack {
            out_stack[out_len] = chosen;
            out_len += 1;
        } else {
            out_heap.push(chosen);
        }
    }
    while bi < base_recs.len() {
        let b_rec = &base_recs[bi];
        if !base_sorted {
            let b_key = keyed_key_slice(b_rec)?;
            if let Some(prev) = prev_base_key
                && b_key <= prev
            {
                return None;
            }
            prev_base_key = Some(b_key);
        }
        bi += 1;
        snap_bytes += 4 + b_rec.len();
        if use_out_stack {
            out_stack[out_len] = b_rec;
            out_len += 1;
        } else {
            out_heap.push(b_rec);
        }
    }
    while ni < new_slice.len() {
        let r = new_slice[ni].3;
        ni += 1;
        snap_bytes += 4 + r.len();
        if use_out_stack {
            out_stack[out_len] = r;
            out_len += 1;
        } else {
            out_heap.push(r);
        }
    }
    let out_slice: &[&Payload] = if use_out_stack { &out_stack[..out_len] } else { &out_heap };
    let records_arc = Arc::from_iter(out_slice.iter().map(|r| (*r).clone()));
    Some((records_arc, snap_bytes))
}

/// General `CoalesceByKey` fold over arbitrary queued events and the incoming batch without `BTreeMap` or `Bytes::slice`.
fn coalesce_fold_all<'a>(
    old_front: Option<&'a StreamEvent>,
    rest: &'a VecDeque<StreamEvent>,
    incoming: &'a [Payload],
) -> (Arc<[Payload]>, usize) {
    let mut cap = incoming.len();
    for ev in old_front.into_iter().chain(rest.iter()) {
        match ev {
            StreamEvent::Batch(b) | StreamEvent::Replacement { batch: b } => cap += b.records().len(),
            StreamEvent::Snapshot(s) => cap += s.records().len(),
            _ => {}
        }
    }
    let mut entries: Vec<(u64, &'a [u8], u32, &'a Payload)> = Vec::with_capacity(cap);
    let mut order = 0u32;
    let mut push_slice = |recs: &'a [Payload]| {
        for rec in recs {
            if let Some(key) = keyed_key_slice(rec) {
                entries.push((key_prefix(key), key, order, rec));
                order += 1;
            }
        }
    };
    for ev in old_front.into_iter().chain(rest.iter()) {
        match ev {
            StreamEvent::Batch(b) | StreamEvent::Replacement { batch: b } => push_slice(b.records()),
            StreamEvent::Snapshot(s) => push_slice(s.records()),
            _ => {}
        }
    }
    push_slice(incoming);
    let n = dedup_sorted_entries(&mut entries);
    let mut snap_bytes = 0usize;
    for &(_, _, _, r) in &entries[..n] {
        snap_bytes += 4 + r.len();
    }
    let records_arc = Arc::from_iter(entries[..n].iter().map(|&(_, _, _, r)| r.clone()));
    (records_arc, snap_bytes)
}

/// Local subscriptions plus session interests per key. The keys of the `watched` namespaces whose demand starts or ends
/// are noted in `crossed` until taken.
#[derive(Default)]
struct Demand {
    counts: HashMap<StreamKey, usize, IdHash>,
    watched: BTreeSet<String>,
    crossed: BTreeSet<StreamKey>,
}

impl Demand {
    #[inline]
    fn add(&mut self, key: &StreamKey) {
        match self.counts.get_mut(key) {
            Some(count) => *count += 1,
            None => {
                self.counts.insert(key.clone(), 1);
                if !self.watched.is_empty() {
                    self.cross(key);
                }
            }
        }
    }

    #[inline]
    fn release(&mut self, key: &StreamKey) {
        if let Some(count) = self.counts.get_mut(key) {
            *count -= 1;
            if *count == 0 {
                self.counts.remove(key);
                if !self.watched.is_empty() {
                    self.cross(key);
                }
            }
        }
    }

    fn cross(&mut self, key: &StreamKey) {
        if self.watched.contains(key.namespace()) {
            self.crossed.insert(key.clone());
        }
    }
}

/// What a publish is checked for once it is allowed, before it takes positions: its stream, cursor, and byte count.
fn publishable<'s>(
    limits: &HubLimits,
    streams: &'s mut HashMap<StreamKey, Stream, IdHash>,
    key: &StreamKey,
    records: &[Payload],
) -> Result<(&'s mut Stream, Cursor, usize), StreamError> {
    let bytes = records.iter().try_fold(0usize, |sum, r| sum.checked_add(r.len()));
    let Some(bytes) = bytes.filter(|&b| records.len() <= limits.max_batch_records && b <= limits.max_batch_bytes)
    else {
        return Err(StreamError::LimitExceeded);
    };
    let stream = streams.get_mut(key).ok_or(StreamError::UnknownStream)?;
    let cursor = stream.cursor.ok_or(StreamError::InvalidOptions)?;
    if records.is_empty() || (stream.policy == DeliveryPolicy::ReplaceableState && records.len() != 1) {
        return Err(RecoveryError::InvalidBatch.into());
    }
    cursor.sequence.checked_add(records.len() as u64).ok_or(RecoveryError::PositionOverflow)?;
    Ok((stream, cursor, bytes))
}

/// Moves the stream's cursor to the batch and offers it to each subscriber.
#[expect(clippy::too_many_arguments, reason = "the hub's fields apart from the stream, which the caller has looked up")]
fn deliver(
    stream: &mut Stream,
    subs: &mut Subs,
    total: &mut QueueUsage,
    limits: &HubLimits,
    stats: &mut HubStats,
    ns_stats: &mut [NamespaceCounters],
    demand: &mut Demand,
    key: &StreamKey,
    batch: &SequencedBatch,
) {
    let next = batch.cursor();
    let from = Cursor { generation: batch.generation(), sequence: batch.first() - 1 };
    let (bytes, records) = (batch.bytes(), batch.len());
    stream.cursor = Some(next);
    stats.published_batches += 1;
    stats.published_records += records as u64;
    stats.published_bytes += bytes as u64;
    let ns = ns_stats.get_mut(stream.ns_idx as usize);
    let mut coalesced = 0u64;
    if let Some(ns) = ns {
        ns.published_batches += 1;
        ns.published_records += records as u64;
        ns.published_bytes += bytes as u64;
    }
    let sub_count = stream.subscribers.len();
    let all_global_fit = sub_count > 0
        && bytes.checked_mul(sub_count).is_some_and(|b| total.bytes.saturating_add(b) <= limits.max_queued_bytes)
        && records.checked_mul(sub_count).is_some_and(|r| total.records.saturating_add(r) <= limits.max_queued_records);
    let mut rem_bytes = limits.max_queued_bytes.saturating_sub(total.bytes);
    let mut rem_records = limits.max_queued_records.saturating_sub(total.records);
    let mut fast_delivered = 0usize;
    let mut any_ended = false;
    let mut coalesce_memo: Option<CoalesceMemo> = None;
    const FAST_QUEUED_MASK: u8 = FLAG_LIVE | FLAG_UNPLACED | FLAG_HAS_INFLIGHT | FLAG_HAS_AT;
    for &slot in &stream.subscribers {
        let hot = subs.hot_mut(slot).expect("subscribers are live subscriptions");
        if (hot.flags & FAST_DELIVER_MASK) == FAST_DELIVER_WANT
            && hot.front.is_none()
            && hot.at_gen == from.generation
            && hot.at_seq == from.sequence
            && bytes <= hot.limits.max_bytes
            && records <= hot.limits.max_records
            && (all_global_fit || (bytes <= rem_bytes && records <= rem_records))
        {
            debug_assert_eq!(hot.usage, QueueUsage::default());
            hot.at_gen = next.generation;
            hot.at_seq = next.sequence;
            hot.usage.bytes = bytes;
            hot.usage.records = records;
            hot.usage.events = 1;
            hot.front = Some(StreamEvent::Batch(batch.clone()));
            fast_delivered += 1;
            if !all_global_fit {
                rem_bytes -= bytes;
                rem_records -= records;
            }
            continue;
        }
        if (hot.flags & FAST_QUEUED_MASK) == FAST_DELIVER_WANT
            && hot.front.is_some()
            && hot.at_gen == from.generation
            && hot.at_seq == from.sequence
            && hot.usage.events < hot.limits.max_events
            && hot.usage.bytes + bytes <= hot.limits.max_bytes
            && hot.usage.records + records <= hot.limits.max_records
            && (all_global_fit || (bytes <= rem_bytes && records <= rem_records))
        {
            let sub = subs.slot_mut(slot).expect("subscribers are live subscriptions");
            sub.hot.at_gen = next.generation;
            sub.hot.at_seq = next.sequence;
            sub.hot.usage.bytes += bytes;
            sub.hot.usage.records += records;
            sub.hot.usage.events += 1;
            sub.cold.rest.push_back(StreamEvent::Batch(batch.clone()));
            sub.hot.flags |= FLAG_HAS_REST;
            fast_delivered += 1;
            if !all_global_fit {
                rem_bytes -= bytes;
                rem_records -= records;
            }
            continue;
        }
        if fast_delivered > 0 {
            total.bytes += fast_delivered * bytes;
            total.records += fast_delivered * records;
            fast_delivered = 0;
        }
        let mut sub = subs.slot_mut(slot).expect("subscribers are live subscriptions");
        let before = stats.coalesced;
        let res = sub.offer(batch, total, limits, &mut stats.coalesced, &mut coalesce_memo);
        coalesced += stats.coalesced - before;
        if let Err(terminal) = res {
            stats.count(&terminal);
            if let Some(ns) = ns_stats.get_mut(sub.hot.ns_idx as usize) {
                ns.count(&terminal);
            }
            sub.end(terminal, total);
            demand.release(key);
            any_ended = true;
        }
        if !all_global_fit {
            rem_bytes = limits.max_queued_bytes.saturating_sub(total.bytes);
            rem_records = limits.max_queued_records.saturating_sub(total.records);
        }
    }
    if coalesced > 0
        && let Some(ns) = ns_stats.get_mut(stream.ns_idx as usize)
    {
        ns.coalesced += coalesced;
    }
    if fast_delivered > 0 {
        total.bytes += fast_delivered * bytes;
        total.records += fast_delivered * records;
    }
    if any_ended {
        stream.subscribers.retain(|&slot| subs.hot(slot).is_some_and(|h| !h.is_done()));
    }
}

pub struct StreamHub<A = AllowAll> {
    authorizer: A,
    /// Verified transport principals keyed by node id, used when asking `authorizer.authorize_principal`.
    peer_principals: BTreeMap<Arc<str>, Arc<str>>,
    limits: HubLimits,
    // Ordered: iterated while it changes demand, so a run stays reproducible.
    sessions: BTreeMap<Arc<str>, Session>,
    /// Fast pointer-identity cache for up to two active sessions (e.g., local publisher and primary subscriber).
    cached_sessions: [Option<(Arc<str>, u128)>; 2],
    streams: HashMap<StreamKey, Stream, IdHash>,
    subs: Subs,
    demand: Demand,
    /// Followers of a closed key, waiting for it to be opened again.
    parked: BTreeMap<StreamKey, Vec<u64>>,
    /// Per limited namespace: its most subscriptions, and those `counted`'s session holds.
    namespace_subs: BTreeMap<String, (usize, usize)>,
    counted: Arc<str>,
    next_subscription: u64,
    total: QueueUsage,
    stats: HubStats,
    /// Namespace -> dense slot index in `ns_stats`.
    ns_index: BTreeMap<String, u8>,
    /// Cumulative counters per namespace (index `MAX_TRACKED_NAMESPACES` holds `"_other"` overflow).
    ns_stats: Vec<NamespaceCounters>,
}

impl<A: Authorizer> StreamHub<A> {
    pub fn new(authorizer: A, limits: HubLimits) -> Result<Self, StreamError> {
        let l = &limits;
        let all = [
            l.max_sessions,
            l.max_streams,
            l.max_subscriptions,
            l.max_interests_per_session,
            l.max_interest_keys,
            l.max_key_bytes,
            l.max_batch_records,
            l.max_batch_bytes,
            l.max_queued_bytes,
            l.max_queued_records,
        ];
        if all.contains(&0) {
            return Err(StreamError::InvalidOptions);
        }
        Ok(Self {
            authorizer,
            peer_principals: BTreeMap::new(),
            limits,
            sessions: BTreeMap::new(),
            cached_sessions: [None, None],
            streams: HashMap::default(),
            subs: Subs::new(),
            demand: Demand::default(),
            parked: BTreeMap::new(),
            namespace_subs: BTreeMap::new(),
            counted: "".into(),
            next_subscription: 1,
            total: QueueUsage::default(),
            stats: HubStats::default(),
            ns_index: BTreeMap::new(),
            ns_stats: Vec::new(),
        })
    }

    fn namespace_slot(&mut self, namespace: &str) -> u8 {
        if let Some(&idx) = self.ns_index.get(namespace) {
            return idx;
        }
        if self.ns_stats.len() < MAX_TRACKED_NAMESPACES {
            let idx = self.ns_stats.len() as u8;
            self.ns_stats.push(NamespaceCounters { namespace: namespace.to_owned(), ..NamespaceCounters::default() });
            self.ns_index.insert(namespace.to_owned(), idx);
            idx
        } else {
            if self.ns_stats.len() == MAX_TRACKED_NAMESPACES {
                self.ns_stats
                    .push(NamespaceCounters { namespace: OTHER_NAMESPACE.to_owned(), ..NamespaceCounters::default() });
            }
            MAX_TRACKED_NAMESPACES as u8
        }
    }

    /// Holds the subscriptions of `local`'s session to each namespace's `subscriptions`.
    pub(crate) fn with_namespaces(mut self, local: &PeerId, limits: &BTreeMap<String, NamespaceLimits>) -> Self {
        self.namespace_subs = limits.iter().filter_map(|(ns, l)| Some((ns.clone(), (l.subscriptions?, 0)))).collect();
        self.counted = local.node.clone();
        self
    }

    /// Notes the keys of `namespaces` whose demand starts or ends, for [`take_crossed`](Self::take_crossed).
    pub(crate) fn watching<'n>(mut self, namespaces: impl IntoIterator<Item = &'n String>) -> Self {
        self.demand.watched.extend(namespaces.into_iter().cloned());
        self
    }

    /// Whether any watched namespace has keys whose demand crossed zero since the last `take_crossed`.
    #[inline]
    pub(crate) fn has_crossed(&self) -> bool {
        !self.demand.crossed.is_empty()
    }

    /// The keys of the watched namespaces whose demand started or ended since the last call.
    pub(crate) fn take_crossed(&mut self) -> BTreeSet<StreamKey> {
        std::mem::take(&mut self.demand.crossed)
    }

    /// Counts a refusal at the namespace's `limit`, and returns it.
    pub(crate) fn refuse(
        &mut self,
        key: &StreamKey,
        limit: NamespaceLimit,
        retry_after: Option<Duration>,
    ) -> StreamError {
        self.stats.quota_refused[limit as usize] += 1;
        let idx = self.namespace_slot(key.namespace());
        if let Some(ns) = self.ns_stats.get_mut(idx as usize) {
            ns.quota_refused[limit as usize] += 1;
        }
        StreamError::QuotaExceeded { namespace: key.namespace().into(), limit, retry_after }
    }

    fn session(&self, peer: &PeerId) -> Result<&Session, StreamError> {
        self.sessions.get(&peer.node).filter(|s| s.incarnation == peer.incarnation).ok_or(StreamError::StaleSession)
    }

    #[inline]
    fn has_session(&self, peer: &PeerId) -> bool {
        for slot in &self.cached_sessions {
            if let Some((node, incarnation)) = slot
                && *incarnation == peer.incarnation
                && Arc::ptr_eq(node, &peer.node)
            {
                return true;
            }
        }
        self.sessions.get(&peer.node).is_some_and(|s| s.incarnation == peer.incarnation)
    }

    /// Records or clears the verified transport principal for `node`.
    pub fn set_peer_principal(&mut self, node: Arc<str>, principal: Option<Arc<str>>) {
        match principal {
            Some(p) => {
                self.peer_principals.insert(node, p);
            }
            None => {
                self.peer_principals.remove(&node);
            }
        }
    }

    /// Checks whether `peer` (without requiring an active session) is permitted `access` to `key`.
    #[inline]
    pub(crate) fn check_peer(&self, peer: &PeerId, key: &StreamKey, access: Access) -> bool {
        let principal =
            if self.peer_principals.is_empty() { None } else { self.peer_principals.get(&peer.node).map(Arc::as_ref) };
        self.authorizer.authorize_principal(peer, principal, key, access)
    }

    #[inline]
    pub(crate) fn allowed(&self, peer: &PeerId, key: &StreamKey, access: Access) -> Result<(), StreamError> {
        if !self.has_session(peer) {
            return Err(StreamError::StaleSession);
        }
        if self.check_peer(peer, key, access) { Ok(()) } else { Err(StreamError::Forbidden) }
    }

    fn terminate(&mut self, id: u64, terminal: StreamEvent) {
        let Some(slot) = self.subs.slot_of(id) else { return };
        let Some(mut sub) = self.subs.slot_mut(slot).filter(|s| s.hot.terminal.is_none() && !s.hot.is_done()) else {
            return;
        };
        let ns_idx = sub.hot.ns_idx;
        self.stats.count(&terminal);
        if let Some(ns) = self.ns_stats.get_mut(ns_idx as usize) {
            ns.count(&terminal);
        }
        sub.end(terminal, &mut self.total);
        let key = &sub.cold.key;
        self.demand.release(key);
        if let Some(stream) = self.streams.get_mut(key) {
            stream.subscribers.retain(|s| *s != slot);
        } else if let Some(parked) = self.parked.get_mut(key) {
            parked.retain(|s| *s != id);
            if parked.is_empty() {
                self.parked.remove(key);
            }
        }
    }

    /// Ends the key's subscriptions. Followers instead see the key's new position, or wait
    /// parked for it to be opened again when `terminal` is an `End`.
    fn terminate_key(&mut self, key: &StreamKey, terminal: StreamEvent) {
        let Some(stream) = self.streams.get_mut(key) else { return };
        let (slots, start) = (std::mem::take(&mut stream.subscribers), stream.cursor);
        for slot in slots {
            let Some(mut sub) = self.subs.slot_mut(slot) else { continue };
            let id = sub.cold.id;
            if !sub.cold.follow {
                self.terminate(id, terminal.clone());
                continue;
            }
            sub.stop_replay(&mut self.total);
            if matches!(terminal, StreamEvent::End(_)) {
                self.parked.entry(key.clone()).or_default().push(id);
            } else if let Err(reset) = sub.ready(start) {
                self.terminate(id, reset);
            } else {
                let ns_idx = sub.hot.ns_idx;
                self.stats.count(&terminal);
                if let Some(ns) = self.ns_stats.get_mut(ns_idx as usize) {
                    ns.count(&terminal);
                }
                self.streams.get_mut(key).expect("looked up above").subscribers.push(slot);
            }
        }
    }

    fn ids_where(&self, pick: impl Fn(&SubHot, &SubCold) -> bool) -> Vec<u64> {
        self.subs.iter().filter(|(h, c)| pick(h, c)).map(|(_, c)| c.id).collect()
    }

    fn terminate_where(&mut self, terminal: StreamEvent, pick: impl Fn(&SubHot, &SubCold) -> bool) {
        for id in self.ids_where(pick) {
            self.terminate(id, terminal.clone());
        }
    }

    fn close_session(&mut self, peer: &str, reason: EndReason) {
        let Some(session) = self.sessions.remove(peer) else { return };
        for slot in &mut self.cached_sessions {
            if slot.as_ref().is_some_and(|(node, _)| &**node == peer) {
                *slot = None;
            }
        }
        self.terminate_where(StreamEvent::End(reason), |_, c| *c.peer.node == *peer);
        for key in &session.interests {
            self.demand.release(key);
        }
    }

    /// Call only after authenticating the peer.
    pub fn open_session(&mut self, peer: &PeerId) -> Result<(), StreamError> {
        if peer.node.is_empty() || peer.node.len() > self.limits.max_key_bytes {
            return Err(StreamError::InvalidOptions);
        }
        match self.sessions.get(&peer.node) {
            Some(s) if s.incarnation == peer.incarnation => return Ok(()),
            Some(_) => self.close_session(&peer.node, EndReason::SessionReplaced),
            None => {}
        }
        if self.sessions.len() >= self.limits.max_sessions {
            return Err(StreamError::LimitExceeded);
        }
        let session = Session { incarnation: peer.incarnation, revision: 0, interests: BTreeSet::new() };
        self.sessions.insert(peer.node.clone(), session);
        for slot in &mut self.cached_sessions {
            if slot.is_none() {
                *slot = Some((peer.node.clone(), peer.incarnation));
                break;
            }
        }
        Ok(())
    }

    pub fn expire_session(&mut self, peer: &PeerId) -> Result<(), StreamError> {
        self.session(peer)?;
        self.close_session(&peer.node, EndReason::SessionExpired);
        Ok(())
    }

    /// The revocation boundary: changes the policy, then ends every subscription and drops
    /// every interest it no longer permits. Events already polled cannot be recalled.
    pub fn update_authorizer(&mut self, change: impl FnOnce(&mut A)) {
        change(&mut self.authorizer);
        let revoked = self.ids_where(|_, s| {
            let ok = |access| {
                let principal = self.peer_principals.get(&s.peer.node).map(Arc::as_ref);
                self.authorizer.authorize_principal(&s.peer, principal, &s.key, access)
            };
            let recovering = match &s.phase {
                Phase::Recovering(rec) => ok(Access::Replay) && (!rec.with_state || ok(Access::Snapshot)),
                Phase::WaitingAny | Phase::WaitingAt(_) => ok(Access::Replay),
                Phase::Snapshot(_) => ok(Access::Replay) && ok(Access::Snapshot),
                _ => true,
            };
            !(ok(Access::Subscribe) && recovering)
        });
        for id in revoked {
            self.terminate(id, StreamEvent::End(EndReason::Revoked));
        }
        let Self { sessions, demand, authorizer, peer_principals, .. } = self;
        for (node, session) in sessions.iter_mut() {
            let peer = PeerId { node: node.clone(), incarnation: session.incarnation };
            let principal = peer_principals.get(&peer.node).map(Arc::as_ref);
            session.interests.retain(|key| {
                let keep = authorizer.authorize_principal(&peer, principal, key, Access::Subscribe);
                if !keep {
                    demand.release(key);
                }
                keep
            });
        }
    }

    pub fn open_stream(
        &mut self,
        publisher: &PeerId,
        key: &StreamKey,
        generation: u64,
        policy: DeliveryPolicy,
    ) -> Result<(), StreamError> {
        self.insert_stream(publisher, key, Some(Cursor { generation, sequence: 0 }), policy, None, None)
    }

    /// Atomically opens a [`Compacted`](DeliveryPolicy::Compacted) stream with initial keyed
    /// records already installed in its state before any subscriber or parked follower observes it.
    pub fn open_stream_seeded(
        &mut self,
        publisher: &PeerId,
        key: &StreamKey,
        generation: u64,
        policy: DeliveryPolicy,
        seed: &[Payload],
    ) -> Result<(), StreamError> {
        self.open_stream_seeded_admitted(publisher, key, generation, policy, seed, |_| Ok(())).map(drop)
    }

    pub(crate) fn open_stream_seeded_admitted(
        &mut self,
        publisher: &PeerId,
        key: &StreamKey,
        generation: u64,
        policy: DeliveryPolicy,
        seed: &[Payload],
        admit: impl FnOnce(usize) -> Result<(), StreamError>,
    ) -> Result<usize, StreamError> {
        let Some(limits) = compacted(policy) else {
            return Err(StreamError::InvalidOptions);
        };
        let empty = |l: CompactLimits| l.max_keys == 0 || l.max_bytes == 0;
        if empty(limits) {
            return Err(StreamError::InvalidOptions);
        }
        let mut state = MemoryState::new(limits);
        let mut admit = Some(admit);
        state.apply(seed, &mut |bytes| admit.take().expect("asked once")(bytes))?;
        let bytes = state.bytes();
        self.insert_stream(publisher, key, Some(Cursor { generation, sequence: 0 }), policy, None, Some(state))?;
        Ok(bytes)
    }

    /// An origin stream that goes on after `cursor`, from history kept elsewhere, with `latest` as a compacted stream's
    /// state. A follower waiting for the key behind `cursor` replays the rest from `source`.
    pub(crate) fn resume_stream(
        &mut self,
        publisher: &PeerId,
        key: &StreamKey,
        cursor: Cursor,
        policy: DeliveryPolicy,
        latest: &[Payload],
        source: Arc<dyn RecoverySource>,
    ) -> Result<(), StreamError> {
        self.insert_stream(publisher, key, Some(cursor), policy, Some(source), None)?;
        if let Some(state) = self.streams.get_mut(key).and_then(|s| s.state.as_mut()) {
            // Rebuilt under the same limits, so it fits.
            let _ = state.apply(latest, &mut |_| Ok(()));
        }
        Ok(())
    }

    /// A stream fed by [`accept_batch`](Self::accept_batch) that takes its generation and
    /// position from the first batch it sees.
    pub fn open_relay_stream(
        &mut self,
        publisher: &PeerId,
        key: &StreamKey,
        policy: DeliveryPolicy,
    ) -> Result<(), StreamError> {
        self.insert_stream(publisher, key, None, policy, None, None)
    }

    /// The replay of a follower behind its key's open at `cut`, in its generation, that may replay: from `at`, when the
    /// source holds the records between. A standby opens after the records its log holds, past what reached it as a
    /// relay.
    fn behind(
        &self,
        sub: &SubCold,
        at: Option<Cursor>,
        cut: Option<Cursor>,
        source: Option<&Arc<dyn RecoverySource>>,
    ) -> Option<(Cursor, Cursor, Arc<dyn RecoverySource>)> {
        let (at, cut, source) = (at?, cut?, source?);
        let held = at.generation == cut.generation
            && at.sequence < cut.sequence
            && self.check_peer(&sub.peer, &sub.key, Access::Replay)
            && source
                .available_range(&sub.key)
                .is_ok_and(|r| r.generation == cut.generation && r.covers(at.sequence, cut.sequence));
        held.then(|| (at, cut, source.clone()))
    }

    fn insert_stream(
        &mut self,
        publisher: &PeerId,
        key: &StreamKey,
        cursor: Option<Cursor>,
        policy: DeliveryPolicy,
        source: Option<Arc<dyn RecoverySource>>,
        seeded: Option<MemoryState>,
    ) -> Result<(), StreamError> {
        self.allowed(publisher, key, Access::Publish)?;
        let empty = |l: CompactLimits| l.max_keys == 0 || l.max_bytes == 0;
        if !key.valid(self.limits.max_key_bytes) || matches!(policy, DeliveryPolicy::Compacted(l) if empty(l)) {
            return Err(StreamError::InvalidOptions);
        }
        if self.streams.contains_key(key) {
            return Err(StreamError::AlreadyExists);
        }
        if self.streams.len() >= self.limits.max_streams {
            return Err(StreamError::LimitExceeded);
        }
        let parked = self.parked.remove(key).unwrap_or_default();
        let mut subscribers = Vec::with_capacity(parked.len());
        for id in parked {
            let Some(slot) = self.subs.slot_of(id) else { continue };
            let replay = self.subs.slot(slot).and_then(|(h, c)| self.behind(c, h.at(), cursor, source.as_ref()));
            let Some(mut sub) = self.subs.slot_mut(slot) else { continue };
            if !sub.cold.policy.compatible_with(policy) {
                self.terminate(id, StreamEvent::End(EndReason::Unsubscribed));
            } else if let Some((at, cut, source)) = replay {
                sub.catch_up(at, cut, source);
                subscribers.push(slot);
            } else if let Err(reset) = sub.ready(cursor) {
                self.terminate(id, reset);
            } else {
                subscribers.push(slot);
            }
        }
        let ns_idx = self.namespace_slot(key.namespace());
        let state = seeded.or_else(|| cursor.and(compacted(policy).map(MemoryState::new)));
        self.streams
            .insert(key.clone(), Stream { cursor, policy, subscribers, relay: cursor.is_none(), ns_idx, state });
        Ok(())
    }

    /// Starts a new sequence domain; every subscriber is reset.
    pub fn restart_stream(&mut self, publisher: &PeerId, key: &StreamKey, generation: u64) -> Result<(), StreamError> {
        self.allowed(publisher, key, Access::Publish)?;
        let stream = self.streams.get_mut(key).ok_or(StreamError::UnknownStream)?;
        if stream.cursor.is_some_and(|c| c.generation >= generation) {
            return Err(RecoveryError::GenerationMismatch.into());
        }
        stream.cursor = Some(Cursor { generation, sequence: 0 });
        stream.state = compacted(stream.policy).map(MemoryState::new);
        self.terminate_key(key, StreamEvent::ResetRequired(ResetReason::GenerationChanged));
        Ok(())
    }

    /// Starts a new sequence domain on a [`Compacted`](DeliveryPolicy::Compacted) stream with
    /// initial keyed records atomically installed before resetting subscribers.
    pub fn restart_stream_seeded(
        &mut self,
        publisher: &PeerId,
        key: &StreamKey,
        generation: u64,
        seed: &[Payload],
    ) -> Result<(), StreamError> {
        self.restart_stream_seeded_admitted(publisher, key, generation, seed, |_| Ok(())).map(drop)
    }

    pub(crate) fn restart_stream_seeded_admitted(
        &mut self,
        publisher: &PeerId,
        key: &StreamKey,
        generation: u64,
        seed: &[Payload],
        admit: impl FnOnce(usize) -> Result<(), StreamError>,
    ) -> Result<usize, StreamError> {
        self.allowed(publisher, key, Access::Publish)?;
        let stream = self.streams.get(key).ok_or(StreamError::UnknownStream)?;
        let Some(limits) = compacted(stream.policy) else {
            return Err(StreamError::InvalidOptions);
        };
        if stream.cursor.is_some_and(|c| c.generation >= generation) {
            return Err(RecoveryError::GenerationMismatch.into());
        }
        let mut state = MemoryState::new(limits);
        let mut admit = Some(admit);
        state.apply(seed, &mut |bytes| admit.take().expect("asked once")(bytes))?;
        let bytes = state.bytes();
        let stream = self.streams.get_mut(key).expect("checked above");
        stream.cursor = Some(Cursor { generation, sequence: 0 });
        stream.state = Some(state);
        self.terminate_key(key, StreamEvent::ResetRequired(ResetReason::GenerationChanged));
        Ok(bytes)
    }

    /// Gives a relay stream that has no position yet the one its parent reported.
    pub fn adopt_relay_stream(
        &mut self,
        publisher: &PeerId,
        key: &StreamKey,
        cursor: Cursor,
    ) -> Result<bool, StreamError> {
        self.allowed(publisher, key, Access::Publish)?;
        let stream = self.streams.get_mut(key).ok_or(StreamError::UnknownStream)?;
        if stream.cursor.is_some() {
            return Ok(false);
        }
        stream.cursor = Some(cursor);
        self.position(key, cursor, true);
        Ok(true)
    }

    /// Makes a relay stream that never had a position this publisher's own stream at `cursor`, with `latest` as a
    /// compacted stream's state: an open of a key its subscribers waited for. Each goes on as from a subscribe just
    /// after the open: a follower or a start behind `cursor` in its generation replays the rest from `source`, a start
    /// at or past it waits to reach it, one waiting for the state gets it, and every other is told the position.
    pub(crate) fn adopt_origin(
        &mut self,
        publisher: &PeerId,
        key: &StreamKey,
        cursor: Cursor,
        policy: DeliveryPolicy,
        latest: &[Payload],
        source: Option<Arc<dyn RecoverySource>>,
    ) -> Result<(), StreamError> {
        self.allowed(publisher, key, Access::Publish)?;
        let stream =
            self.streams.get_mut(key).filter(|s| s.relay && s.cursor.is_none()).ok_or(StreamError::AlreadyExists)?;
        let mut state = compacted(policy).map(MemoryState::new);
        if let Some(state) = &mut state {
            // Rebuilt under the same limits, so it fits.
            let _ = state.apply(latest, &mut |_| Ok(()));
        }
        (stream.cursor, stream.policy, stream.relay, stream.state) = (Some(cursor), policy, false, state);
        for slot in stream.subscribers.clone() {
            let Some((h, c)) = self.subs.slot(slot) else { continue };
            let id = c.id;
            // A start waiting for a position replays from its own, as a subscribe after the open would.
            let (from, waiting) = match c.phase {
                Phase::Live => (h.at(), false),
                Phase::WaitingAny => (Some(Cursor { sequence: 0, ..cursor }), true),
                Phase::WaitingAt(after) => (Some(after), true),
                _ => (None, false),
            };
            let replay = self.behind(c, from, Some(cursor), source.as_ref());
            let mut sub = self.subs.slot_mut(slot).expect("looked up above");
            // One waiting for the state replays what follows it from the open's history, not the one it came in with.
            if let (Phase::Snapshot(held), Some(source)) = (&mut sub.cold.phase, &source) {
                *held = Some(source.clone());
            }
            if !sub.cold.policy.compatible_with(policy) {
                self.terminate(id, StreamEvent::End(EndReason::Unsubscribed));
            } else if let Some((at, cut, source)) = replay {
                if waiting {
                    sub.begin(Some(at), None, Some((at.sequence, cut, source)), &mut self.total);
                } else {
                    sub.catch_up(at, cut, source);
                }
            }
        }
        self.position(key, cursor, true);
        let snapshot = self.streams.get_mut(key).and_then(Stream::snapshot).expect("positioned above");
        self.accept_snapshot(publisher, key, snapshot)
    }

    /// A relay stream took its first position: each start waiting on it goes live or is reset, and, when `announced`,
    /// each other subscription is told it, or reset where it would move past records it never had.
    fn position(&mut self, key: &StreamKey, at: Cursor, announced: bool) {
        let Some(stream) = self.streams.get_mut(key) else { return };
        // Taken out while the reset are ended, so each end finds no list to search.
        let mut slots = std::mem::take(&mut stream.subscribers);
        let mut reset = Vec::new();
        slots.retain(|&slot| {
            let Some(mut sub) = self.subs.slot_mut(slot) else { return true };
            let terminal = match sub.cold.phase {
                Phase::WaitingAny | Phase::WaitingAt(_) => {
                    let after = match sub.cold.phase {
                        Phase::WaitingAt(after) => after,
                        _ => Cursor { sequence: 0, ..at },
                    };
                    if after.generation != at.generation {
                        StreamEvent::ResetRequired(ResetReason::GenerationChanged)
                    } else if after.sequence < at.sequence {
                        StreamEvent::ResetRequired(ResetReason::HistoryUnavailable)
                    } else {
                        sub.set_phase(Phase::WaitingAt(after));
                        sub.reach(at.sequence);
                        return true;
                    }
                }
                // Waits for the state, or was told its position as its replay began.
                Phase::Snapshot(_) | Phase::Recovering(_) => return true,
                _ if !announced => return true,
                _ => match sub.announce(at) {
                    Ok(()) => return true,
                    Err(terminal) => terminal,
                },
            };
            reset.push((sub.cold.id, terminal));
            false
        });
        for (id, terminal) in reset {
            self.terminate(id, terminal);
        }
        self.streams.get_mut(key).expect("looked up above").subscribers = slots;
    }

    /// Tells a follower [`StreamEvent::OriginLost`]; it keeps its position.
    pub(crate) fn origin_lost(&mut self, id: u64) {
        if let Some(mut sub) = self.subs.get_mut(id).filter(|s| s.cold.follow) {
            sub.push(StreamEvent::OriginLost);
        }
    }

    /// Resets every subscriber and forgets a relay stream's position, so the next batch is adopted. A
    /// follower keeps its own: the next position goes on from it, or resets it where it would move past records.
    pub fn reset_relay_stream(
        &mut self,
        publisher: &PeerId,
        key: &StreamKey,
        reason: ResetReason,
    ) -> Result<(), StreamError> {
        self.allowed(publisher, key, Access::Publish)?;
        let stream = self.streams.get_mut(key).ok_or(StreamError::UnknownStream)?;
        stream.cursor = None;
        stream.state = None;
        self.terminate_key(key, StreamEvent::ResetRequired(reason));
        Ok(())
    }

    pub fn close_stream(&mut self, publisher: &PeerId, key: &StreamKey, reason: EndReason) -> Result<(), StreamError> {
        self.allowed(publisher, key, Access::Publish)?;
        if !self.streams.contains_key(key) {
            return Err(StreamError::UnknownStream);
        }
        self.terminate_key(key, StreamEvent::End(reason));
        self.streams.remove(key);
        Ok(())
    }

    /// `None` for a relay stream that has not seen a batch yet.
    pub fn cursor(&self, key: &StreamKey) -> Result<Option<Cursor>, StreamError> {
        self.streams.get(key).map(|s| s.cursor).ok_or(StreamError::UnknownStream)
    }

    pub fn has_stream(&self, key: &StreamKey) -> bool {
        self.streams.contains_key(key)
    }

    /// Whether `key` is present and can serve `SnapshotThenLive` locally (origin or warm cached relay).
    pub fn has_local_snapshot(&self, key: &StreamKey) -> bool {
        self.streams.get(key).is_some_and(Stream::has_local_snapshot)
    }

    /// Current queued bytes, records, and events for subscription `id`, or `None` if unknown.
    pub fn subscription_usage(&self, id: u64) -> Option<QueueUsage> {
        let (hot, _) = self.subs.get(id)?;
        Some(hot.usage)
    }

    /// Whether subscription `id` currently has an event ready to poll.
    pub(crate) fn is_pollable(&self, id: u64) -> bool {
        self.subs.get(id).is_some_and(|(h, c)| sub_pollable(h, c))
    }

    /// Assigns the next positions. Admission is neither delivery nor durability.
    pub fn publish(
        &mut self,
        publisher: &PeerId,
        key: &StreamKey,
        records: Vec<Payload>,
    ) -> Result<SequencedBatch, PublishError<Vec<Payload>>> {
        self.publish_unadmitted(publisher, key, records, None).map(|(batch, _)| batch)
    }

    /// Fast path for [`publish_admitted`](Self::publish_admitted) when no external admission check can reject
    /// the batch, returning both the batch and the new compacted state byte size (if any).
    pub(crate) fn publish_unadmitted(
        &mut self,
        publisher: &PeerId,
        key: &StreamKey,
        records: Vec<Payload>,
        trace: Option<axon::TraceContext>,
    ) -> Result<(SequencedBatch, Option<usize>), PublishError<Vec<Payload>>> {
        let allowed = self.allowed(publisher, key, Access::Publish);
        let Self { streams, subs, total, limits, stats, ns_stats, demand, .. } = self;
        let checked = match allowed {
            Ok(()) => publishable(limits, streams, key, &records),
            Err(error) => Err(error),
        };
        let admitted = checked.and_then(|(stream, cursor, bytes)| {
            let state_bytes = match &mut stream.state {
                Some(state) => {
                    state.apply_unadmitted(&records)?;
                    Some(state.bytes())
                }
                None => None,
            };
            Ok((stream, cursor, bytes, state_bytes))
        });
        let (stream, cursor, bytes, state_bytes) = match admitted {
            Ok(admitted) => admitted,
            Err(error) => {
                self.count_rejected(&error);
                return Err(PublishError { error, returned: records });
            }
        };
        let batch =
            SequencedBatch::from_arc_parts(cursor.generation, cursor.sequence + 1, records.into(), bytes, trace)
                .expect("validated above");
        deliver(stream, subs, total, limits, stats, ns_stats, demand, key, &batch);
        self.check();
        Ok((batch, state_bytes))
    }

    /// [`publish`](Self::publish), with the trace the batch carries to its subscribers, once the batch has passed
    /// every check and then `admit`, which is given the bytes a compacted stream's state would hold after it (`None`
    /// without one).
    pub(crate) fn publish_admitted(
        &mut self,
        publisher: &PeerId,
        key: &StreamKey,
        records: Vec<Payload>,
        trace: Option<axon::TraceContext>,
        admit: impl FnOnce(&[Payload], Option<usize>) -> Result<(), StreamError>,
    ) -> Result<SequencedBatch, PublishError<Vec<Payload>>> {
        let allowed = self.allowed(publisher, key, Access::Publish);
        let Self { streams, subs, total, limits, stats, ns_stats, demand, .. } = self;
        // The stream is looked up once for all of it: a second lookup on every publish cost 6 % of it.
        let checked = match allowed {
            Ok(()) => publishable(limits, streams, key, &records),
            Err(error) => Err(error),
        };
        // A compacted state takes the batch only once `admit` has, which the rate is taken in, last.
        let admitted = checked.and_then(|(stream, cursor, bytes)| {
            match &mut stream.state {
                Some(state) => {
                    let mut admit = Some(admit);
                    state.apply(&records, &mut |bytes| admit.take().expect("asked once")(&records, Some(bytes)))?;
                }
                None => admit(&records, None)?,
            }
            Ok((stream, cursor, bytes))
        });
        let (stream, cursor, bytes) = match admitted {
            Ok(admitted) => admitted,
            Err(error) => {
                self.count_rejected(&error);
                return Err(PublishError { error, returned: records });
            }
        };
        let batch =
            SequencedBatch::from_arc_parts(cursor.generation, cursor.sequence + 1, records.into(), bytes, trace)
                .expect("validated above");
        deliver(stream, subs, total, limits, stats, ns_stats, demand, key, &batch);
        self.check();
        Ok(batch)
    }

    /// What a publish is checked for before it takes positions. A failure counts as a rejected publish.
    pub(crate) fn check_publish(
        &mut self,
        publisher: &PeerId,
        key: &StreamKey,
        records: &[Payload],
    ) -> Result<(), StreamError> {
        let checked = self
            .allowed(publisher, key, Access::Publish)
            .and_then(|()| publishable(&self.limits, &mut self.streams, key, records).map(drop));
        self.stats.publish_rejected += u64::from(checked.is_err());
        checked
    }

    /// Counts a publish refused after [`check_publish`](Self::check_publish) passed it.
    pub(crate) fn count_rejected(&mut self, error: &StreamError) {
        self.stats.publish_rejected += 1;
        if let StreamError::QuotaExceeded { namespace, limit, .. } = error {
            self.stats.quota_refused[*limit as usize] += 1;
            let idx = self.namespace_slot(namespace);
            if let Some(ns) = self.ns_stats.get_mut(idx as usize) {
                ns.quota_refused[*limit as usize] += 1;
            }
        }
    }

    /// Hands on a batch that took its positions before, as [`DiskStore`](crate::disk::DiskStore) admits them: the one right
    /// after the stream's cursor. `false`, and nothing done, for any other.
    pub(crate) fn commit_admitted(&mut self, key: &StreamKey, batch: &SequencedBatch) -> bool {
        let Self { streams, subs, total, limits, stats, ns_stats, demand, .. } = self;
        let Some(stream) = streams.get_mut(key) else { return false };
        if stream.cursor != Some(Cursor { generation: batch.generation(), sequence: batch.first() - 1 }) {
            return false;
        }
        if let Some(state) = &mut stream.state {
            // Admitted by the same state under the same limits, so it fits.
            let _ = state.apply_no_rollback(batch.records());
        }
        deliver(stream, subs, total, limits, stats, ns_stats, demand, key, batch);
        self.check();
        true
    }

    /// The relay entry point: admits records that already carry origin positions. Overlap with
    /// published positions is dropped by position, not content; a gap fails without mutation.
    /// Returns what was new, if anything.
    pub fn accept_batch(
        &mut self,
        publisher: &PeerId,
        key: &StreamKey,
        batch: SequencedBatch,
    ) -> Result<Option<SequencedBatch>, PublishError<SequencedBatch>> {
        self.accept_relay_batch(publisher, key, batch).map(|(fresh, _)| fresh)
    }

    /// As [`accept_batch`](Self::accept_batch), also reporting whether the relay stream took its first cursor from this
    /// batch so callers can adopt the stream's ring without a second hub lookup.
    pub(crate) fn accept_relay_batch(
        &mut self,
        publisher: &PeerId,
        key: &StreamKey,
        batch: SequencedBatch,
    ) -> Result<(Option<SequencedBatch>, bool), PublishError<SequencedBatch>> {
        let allowed = self.allowed(publisher, key, Access::Publish);
        let Self { streams, subs, total, limits, stats, ns_stats, demand, .. } = self;
        let checked = (|| -> Result<(&mut Stream, u64, bool), StreamError> {
            allowed?;
            if batch.len() > limits.max_batch_records || batch.bytes() > limits.max_batch_bytes {
                return Err(StreamError::LimitExceeded);
            }
            let stream = streams.get_mut(key).ok_or(StreamError::UnknownStream)?;
            if stream.policy == DeliveryPolicy::ReplaceableState && batch.len() != 1 {
                return Err(RecoveryError::InvalidBatch.into());
            }
            let Some(cursor) = stream.cursor else { return Ok((stream, batch.first() - 1, false)) };
            if batch.generation() != cursor.generation {
                return Err(RecoveryError::GenerationMismatch.into());
            }
            if batch.first() > cursor.sequence + 1 {
                return Err(RecoveryError::Gap { expected: cursor.sequence + 1, actual: batch.first() }.into());
            }
            Ok((stream, cursor.sequence, true))
        })();
        let (stream, published, had_cursor) = match checked {
            Ok(ok) => ok,
            Err(error) => {
                stats.publish_rejected += 1;
                return Err(PublishError { error, returned: batch });
            }
        };
        let offered = batch.len();
        if had_cursor {
            let fresh = batch.after(published);
            stats.duplicate_records += (offered - fresh.as_ref().map_or(0, SequencedBatch::len)) as u64;
            if let Some(batch) = &fresh {
                stream.apply_relay_batch(batch);
                deliver(stream, subs, total, limits, stats, ns_stats, demand, key, batch);
                self.check();
            }
            return Ok((fresh, false));
        }
        self.position(key, Cursor { generation: batch.generation(), sequence: published }, false);
        let fresh = batch.after(published);
        self.stats.duplicate_records += (offered - fresh.as_ref().map_or(0, SequencedBatch::len)) as u64;
        if let Some(batch) = &fresh {
            let Self { streams, subs, total, limits, stats, ns_stats, demand, .. } = self;
            let stream = streams.get_mut(key).expect("checked above");
            stream.apply_relay_batch(batch);
            deliver(stream, subs, total, limits, stats, ns_stats, demand, key, batch);
            self.check();
        }
        Ok((fresh, true))
    }

    /// The cut is the stream cursor now; live batches after it are retained from this call on.
    pub fn subscribe(
        &mut self,
        peer: &PeerId,
        key: &StreamKey,
        options: SubscribeOptions,
        source: Option<Arc<dyn RecoverySource>>,
    ) -> Result<u64, StreamError> {
        self.admit(peer, key, options, source, false)
    }

    /// A `Live` subscription that follows the key: a restart or a close of the stream is a new
    /// `Ready { start }` (`None` while the position is unknown), never a terminal event. Between a
    /// close and the next open it holds the key's demand and receives nothing. It keeps its own
    /// position: within a generation it is never given a record twice, and a position past it is
    /// `ResetRequired(HistoryUnavailable)`.
    pub fn follow(&mut self, peer: &PeerId, key: &StreamKey, options: SubscribeOptions) -> Result<u64, StreamError> {
        if options.start != StartPosition::Live {
            return Err(StreamError::InvalidOptions);
        }
        self.admit(peer, key, options, None, true)
    }

    fn admit(
        &mut self,
        peer: &PeerId,
        key: &StreamKey,
        options: SubscribeOptions,
        source: Option<Arc<dyn RecoverySource>>,
        follow: bool,
    ) -> Result<u64, StreamError> {
        if !self.has_session(peer) {
            return Err(StreamError::StaleSession);
        }
        if !self.check_peer(peer, key, Access::Subscribe) {
            return Err(StreamError::Forbidden);
        }
        // Admitted as `After`, then followed from the position it reaches.
        let (asked, one_generation) =
            (options.start.upstream(), matches!(options.start, StartPosition::FollowAfter(_)));
        if asked != StartPosition::Live && !self.check_peer(peer, key, Access::Replay) {
            return Err(StreamError::Forbidden);
        }
        if asked == StartPosition::SnapshotThenLive && !self.check_peer(peer, key, Access::Snapshot) {
            return Err(StreamError::Forbidden);
        }
        let l = options.limits;
        if l.max_bytes == 0 || l.max_records == 0 || l.max_events == 0 {
            return Err(StreamError::InvalidOptions);
        }
        if self.subs.len() >= self.limits.max_subscriptions
            || (self.demand.counts.len() >= self.limits.max_interest_keys && !self.demand.counts.contains_key(key))
        {
            return Err(StreamError::LimitExceeded);
        }
        let counted = !self.namespace_subs.is_empty() && peer.node == self.counted;
        if counted && self.namespace_subs.get(key.namespace()).is_some_and(|(max, held)| held >= max) {
            return Err(self.refuse(key, NamespaceLimit::Subscriptions, None));
        }
        let Self { streams, subs, demand, total, limits, next_subscription, namespace_subs, .. } = self;
        let stream = streams.get_mut(key).ok_or(StreamError::UnknownStream)?;
        if !options.slow_consumer.compatible_with(stream.policy) {
            return Err(StreamError::InvalidOptions);
        }
        let cut = stream.cursor;
        let ns_idx = stream.ns_idx;
        // A relay without a warm local compacted cache waits for the snapshot its parent sends.
        let pending =
            (asked == StartPosition::SnapshotThenLive && !stream.has_local_snapshot()).then(|| source.clone());
        let waiting = match (asked, cut) {
            (StartPosition::After(_) | StartPosition::First, None) => true,
            (StartPosition::After(after), Some(cut)) => {
                stream.relay && after.generation == cut.generation && after.sequence > cut.sequence
            }
            _ => false,
        };
        let mut snapshot = None;
        let from = match asked {
            StartPosition::Live => None,
            _ if waiting || pending.is_some() => None,
            StartPosition::After(cursor) | StartPosition::FollowAfter(cursor) => {
                let cut = cut.ok_or(RecoveryError::HistoryUnavailable)?;
                if cursor.generation != cut.generation {
                    return Err(RecoveryError::GenerationMismatch.into());
                }
                Some(cursor.sequence)
            }
            StartPosition::First => Some(0),
            StartPosition::SnapshotThenLive => {
                let s = stream.snapshot().ok_or(RecoveryError::HistoryUnavailable)?;
                if s.bytes() > l.max_bytes || total.bytes + s.bytes() > limits.max_queued_bytes {
                    return Err(StreamError::LimitExceeded);
                }
                let through = s.through().sequence;
                snapshot = Some(s);
                Some(through)
            }
        };
        let start = cut.map(|c| Cursor { sequence: from.unwrap_or(c.sequence), ..c });
        let recovering = match (from, cut) {
            (Some(from), Some(cut)) if from != cut.sequence => {
                let source = source.ok_or(StreamError::InvalidOptions)?;
                if from > cut.sequence || !source.available_range(key)?.covers(from, cut.sequence) {
                    return Err(RecoveryError::HistoryUnavailable.into());
                }
                Some((from, cut, source))
            }
            _ => None,
        };
        let id = *next_subscription;
        *next_subscription = id.checked_add(1).ok_or(StreamError::LimitExceeded)?;
        let mut hot = SubHot {
            front: None,
            at_gen: 0,
            at_seq: 0,
            usage: QueueUsage::default(),
            limits: l,
            tail: 0,
            terminal: None,
            flags: FLAG_LIVE,
            ns_idx,
        };
        let mut cold = SubCold {
            id,
            peer: peer.clone(),
            key: key.clone(),
            policy: options.slow_consumer,
            rest: subs.take_rest(),
            inflight: QueueUsage::default(),
            phase: Phase::Live,
            follow: follow || one_generation,
            one_generation,
            awaits_state: false,
            held: None,
        };
        // Nothing can fail from here on, so nothing charged below can leak.
        {
            let mut sub = SubMut { hot: &mut hot, cold: &mut cold };
            if let Some(source) = pending {
                sub.set_phase(Phase::Snapshot(source));
            } else if waiting {
                match asked {
                    StartPosition::After(after) => {
                        sub.set_phase(Phase::WaitingAt(after));
                        // Its own position until the stream reaches it, so a new generation before then ends it.
                        sub.hot.set_at(one_generation.then_some(after));
                    }
                    _ => {
                        sub.set_phase(Phase::WaitingAny);
                    }
                }
            } else {
                sub.begin(start, snapshot, recovering, total);
            }
        }
        demand.add(key);
        let slot = subs.insert(id, hot, cold);
        stream.subscribers.push(slot);
        if counted && let Some((_, held)) = namespace_subs.get_mut(key.namespace()) {
            *held += 1;
        }
        self.check();
        Ok(id)
    }

    /// The relay entry point for state: a snapshot its parent sent after every record it covers, so at or behind this
    /// stream's position. Each subscriber waiting for one starts from it and replays the rest from its source, and
    /// each branch that asked for one gets it next.
    pub fn accept_snapshot(
        &mut self,
        publisher: &PeerId,
        key: &StreamKey,
        snapshot: Snapshot,
    ) -> Result<(), StreamError> {
        self.accept_snapshot_with_ring(publisher, key, snapshot, None)
    }

    pub(crate) fn accept_snapshot_with_ring(
        &mut self,
        publisher: &PeerId,
        key: &StreamKey,
        snapshot: Snapshot,
        ring: Option<&dyn RecoverySource>,
    ) -> Result<(), StreamError> {
        self.allowed(publisher, key, Access::Publish)?;
        let stream = self.streams.get_mut(key).ok_or(StreamError::UnknownStream)?;
        let (cut, through) = (stream.cursor.ok_or(RecoveryError::InvalidSnapshot)?, snapshot.through());
        if through.generation != cut.generation {
            return Err(RecoveryError::GenerationMismatch.into());
        }
        if through.sequence > cut.sequence {
            return Err(RecoveryError::InvalidSnapshot.into());
        }
        if stream.relay
            && let DeliveryPolicy::Compacted(limits) = stream.policy
        {
            let mut cached = MemoryState::new(limits);
            let mut ok = cached.apply(snapshot.records(), &mut |_| Ok(())).is_ok();
            let mut pos = through.sequence;
            if ok && pos < cut.sequence {
                if let Some(ring) = ring {
                    while ok && pos < cut.sequence {
                        let after = Cursor { generation: cut.generation, sequence: pos };
                        let bounds = ReadBounds { max_records: usize::MAX, max_bytes: usize::MAX };
                        match ring.read_after(key, after, cut.sequence, bounds) {
                            Ok(batches) if !batches.is_empty() => {
                                for batch in batches {
                                    if batch.first() != pos + 1
                                        || cached.apply(batch.records(), &mut |_| Ok(())).is_err()
                                    {
                                        ok = false;
                                        break;
                                    }
                                    pos = batch.last();
                                }
                            }
                            _ => {
                                ok = false;
                                break;
                            }
                        }
                    }
                } else {
                    ok = false;
                }
            }
            if ok && pos == cut.sequence {
                stream.state = Some(cached);
            }
        }
        let subscribers = stream.subscribers.clone();
        for slot in subscribers {
            let Some(mut sub) = self.subs.slot_mut(slot) else { continue };
            let id = sub.cold.id;
            let Phase::Snapshot(source) = &sub.cold.phase else {
                if sub.cold.awaits_state {
                    self.send_snapshot(id, &snapshot);
                }
                continue;
            };
            let replay = if through == cut {
                Some(None)
            } else {
                let covers = |s: &Arc<dyn RecoverySource>| {
                    s.available_range(key).is_ok_and(|r| r.covers(through.sequence, cut.sequence))
                };
                source.clone().filter(covers).map(Some)
            };
            let Some(replay) = replay else {
                self.terminate(id, StreamEvent::ResetRequired(ResetReason::HistoryUnavailable));
                continue;
            };
            // Nothing else is queued yet: a subscriber without room for it never has any.
            let terminal = match sub.fits(snapshot.bytes(), 0, &self.total, &self.limits) {
                (true, true) => None,
                (false, _) => Some(StreamEvent::End(EndReason::SlowConsumer)),
                (true, false) => Some(StreamEvent::ResetRequired(ResetReason::GlobalCapacity)),
            };
            if let Some(terminal) = terminal {
                self.terminate(id, terminal);
                continue;
            }
            let replay = replay.map(|source| (through.sequence, cut, source));
            sub.begin(Some(through), Some(snapshot.clone()), replay, &mut self.total);
        }
        self.check();
        Ok(())
    }

    /// A branch asks for the state. An origin or warm cached relay sends it now, after every record it covers;
    /// an uncached relay answers `true`: the branch gets the next one [`accept_snapshot`](Self::accept_snapshot) takes.
    pub(crate) fn want_snapshot(&mut self, id: u64) -> bool {
        let Some(sub) = self.subs.get_mut(id) else { return false };
        let Some(stream) = self.streams.get_mut(&sub.cold.key) else { return false };
        if !stream.has_local_snapshot() {
            sub.cold.awaits_state = true;
            return true;
        }
        if let Some(snapshot) = stream.snapshot() {
            self.send_snapshot(id, &snapshot);
            self.check();
        }
        false
    }

    /// Behind every record the branch holds or replays: the child continues it from its own ring.
    fn send_snapshot(&mut self, id: u64, snapshot: &Snapshot) {
        let Some(mut sub) = self.subs.get_mut(id) else { return };
        sub.cold.awaits_state = false;
        if snapshot.bytes() > sub.hot.limits.max_bytes || snapshot.bytes() > self.limits.max_queued_bytes {
            return self.terminate(id, StreamEvent::End(EndReason::SlowConsumer));
        }
        sub.cold.held = Some(Box::new(snapshot.clone()));
        sub.hot.flags |= FLAG_HAS_HELD;
        if sub.release_held(&mut self.total, &self.limits) {
            self.terminate(id, StreamEvent::ResetRequired(ResetReason::GlobalCapacity));
        }
    }

    /// Ends every subscription on this node waiting for the key's state, branches included: the state cannot reach it.
    pub(crate) fn end_state_waits(&mut self, key: &StreamKey, reason: EndReason) {
        let waits =
            |_: &SubHot, s: &SubCold| s.key == *key && (s.awaits_state || matches!(s.phase, Phase::Snapshot(_)));
        self.terminate_where(StreamEvent::End(reason), waits);
    }

    /// One bounded read from the subscription's source. Loop it, polling in between.
    pub fn drive_recovery(&mut self, id: u64, bounds: ReadBounds) -> Result<RecoveryProgress, StreamError> {
        let limits = self.limits;
        let mut sub = self.subs.get_mut(id).ok_or(StreamError::UnknownSubscription)?;
        let (next_after, cut, source) = match &sub.cold.phase {
            Phase::Recovering(rec) if rec.waiting => return Err(RecoveryError::Pending.into()),
            Phase::Recovering(rec) => (rec.next_after, rec.cut, rec.source.clone()),
            Phase::Live => return Ok(RecoveryProgress::Live),
            Phase::WaitingAny | Phase::WaitingAt(_) | Phase::Snapshot(_) | Phase::Done => {
                return Err(StreamError::NotRecovering);
            }
        };
        let (room, held) = (|used: usize, max: usize| max.saturating_sub(used), sub.held());
        let own = (room(held.records, sub.hot.limits.max_records), room(held.bytes, sub.hot.limits.max_bytes));
        let branch = ReadBounds {
            max_records: own.0.min(bounds.max_records).min(limits.max_batch_records),
            max_bytes: own.1.min(bounds.max_bytes).min(limits.max_batch_bytes),
        };
        // Only the live tail is left, held until this replay ends: no poll and no child's answer frees the branch.
        let stuck = sub.queue_len() <= sub.hot.tail as usize && sub.cold.inflight == QueueUsage::default();
        if branch.max_records == 0 || branch.max_bytes == 0 || held.events >= sub.hot.limits.max_events {
            self.stats.recovery_blocked += 1;
            // Its own limits, not the node's pool: the reset of a subscriber too slow for them.
            if stuck && (own.0 == 0 || own.1 == 0 || held.events >= sub.hot.limits.max_events) {
                self.terminate(id, StreamEvent::ResetRequired(ResetReason::SlowConsumer));
            }
            return Ok(RecoveryProgress::Blocked);
        }
        let bounds = ReadBounds {
            max_records: branch.max_records.min(room(self.total.records, limits.max_queued_records)),
            max_bytes: branch.max_bytes.min(room(self.total.bytes, limits.max_queued_bytes)),
        };
        if bounds.max_records == 0 || bounds.max_bytes == 0 {
            self.stats.recovery_blocked += 1;
            // Waiting would deadlock when retained live batches hold every credit and this
            // branch has nothing to poll that would free one.
            if sub.queue_len() <= sub.hot.tail as usize {
                self.terminate(id, StreamEvent::ResetRequired(ResetReason::GlobalCapacity));
            }
            return Ok(RecoveryProgress::Blocked);
        }
        let after = Cursor { generation: cut.generation, sequence: next_after };
        let mut pages = match source.read_after(&sub.cold.key, after, cut.sequence, bounds) {
            Ok(pages) => pages,
            Err(RecoveryError::LimitExceeded) => {
                // A branch bounded only by its own size never holds the next record when it is empty, or stuck.
                if (held.events == 0 && bounds.max_bytes == sub.hot.limits.max_bytes)
                    || (stuck && bounds.max_bytes == own.1)
                {
                    self.terminate(id, StreamEvent::ResetRequired(ResetReason::SlowConsumer));
                }
                return Err(RecoveryError::LimitExceeded.into());
            }
            Err(RecoveryError::Pending) => {
                if let Phase::Recovering(rec) = &mut sub.cold.phase {
                    rec.waiting = true;
                }
                return Err(RecoveryError::Pending.into());
            }
            Err(error) => {
                let reason = match error {
                    RecoveryError::HistoryUnavailable => ResetReason::HistoryUnavailable,
                    RecoveryError::GenerationMismatch => ResetReason::GenerationChanged,
                    _ => ResetReason::InvalidRecovery,
                };
                self.terminate(id, StreamEvent::ResetRequired(reason));
                return Err(error.into());
            }
        };
        // Fast path for the common single-page source: reuse its `SequencedBatch` directly without re-copying records.
        let batch_result: Result<(SequencedBatch, u64), ResetReason> = if pages.len() == 1 {
            let page = pages.pop().expect("len checked");
            match page.after(next_after) {
                None => Err(ResetReason::HistoryUnavailable),
                Some(page) if page.generation() != cut.generation || page.last() > cut.sequence => {
                    Err(ResetReason::InvalidRecovery)
                }
                Some(page) if page.first() != next_after + 1 => Err(ResetReason::Gap),
                Some(page) if page.len() > bounds.max_records || page.bytes() > bounds.max_bytes => {
                    Err(ResetReason::InvalidRecovery)
                }
                Some(page) => {
                    let reached = page.last();
                    Ok((page, reached))
                }
            }
        } else {
            let (mut records, mut reached, mut fault) = (Vec::new(), next_after, None);
            for page in pages {
                let Some(page) = page.after(reached) else { continue };
                if page.generation() != cut.generation || page.last() > cut.sequence {
                    fault = Some(ResetReason::InvalidRecovery);
                } else if page.first() != reached + 1 {
                    fault = Some(ResetReason::Gap);
                }
                if fault.is_some() {
                    break;
                }
                reached = page.last();
                records.extend_from_slice(page.records());
            }
            let bytes: usize = records.iter().map(Payload::len).sum();
            if fault.is_none() && (records.len() > bounds.max_records || bytes > bounds.max_bytes) {
                fault = Some(ResetReason::InvalidRecovery);
            }
            if fault.is_none() && records.is_empty() {
                fault = Some(ResetReason::HistoryUnavailable);
            }
            match fault {
                Some(reason) => Err(reason),
                None => Ok((
                    SequencedBatch::new(cut.generation, next_after + 1, records).expect("non-empty and within the cut"),
                    reached,
                )),
            }
        };
        let (batch, reached) = match batch_result {
            Ok(pair) => pair,
            Err(reason) => {
                self.terminate(id, StreamEvent::ResetRequired(reason));
                return Ok(RecoveryProgress::Blocked);
            }
        };
        self.stats.replayed_records += batch.len() as u64;
        if let Some(ns) = self.ns_stats.get_mut(sub.hot.ns_idx as usize) {
            ns.replayed_records += batch.len() as u64;
        }
        let at = sub.queue_len() - sub.hot.tail as usize;
        sub.enqueue(at, StreamEvent::Batch(batch), &mut self.total);
        let progress = if reached == cut.sequence {
            sub.queue_insert(at + 1, StreamEvent::CaughtUp { through: cut });
            sub.hot.tail = 0;
            sub.set_phase(Phase::Live);
            // CaughtUp is queued ahead of it, so it is never stuck here.
            sub.release_held(&mut self.total, &limits);
            RecoveryProgress::CaughtUp(cut)
        } else {
            if let Phase::Recovering(rec) = &mut sub.cold.phase {
                rec.next_after = reached;
            }
            RecoveryProgress::Advanced(Cursor { generation: cut.generation, sequence: reached })
        };
        self.check();
        Ok(progress)
    }

    /// Hands the next event to the host and releases its queue capacity. Polling the terminal
    /// event removes the subscription; after that, and for unknown ids, this is `None`.
    #[inline]
    pub fn poll(&mut self, id: u64) -> Option<StreamEvent> {
        self.take(id, false).map(|(event, _, _)| event)
    }

    /// Single-lookup fast path for multiplexed local polling when the subscription is live and not recovering.
    /// Returns `Ok((event, has_more, open))` on the fast path, or `Err(())` when recovery or cleanup is required.
    #[inline]
    pub(crate) fn poll_mux_fast(&mut self, id: u64) -> Result<(Option<StreamEvent>, bool, bool), ()> {
        let Some(slot) = self.subs.slot_of(id) else { return Ok((None, false, false)) };
        let Some(hot) = self.subs.hot_mut(slot) else { return Ok((None, false, false)) };
        if (hot.flags & (FLAG_RECOVERING | FLAG_DONE)) != 0 {
            return Err(());
        }
        if hot.front.is_none() && hot.terminal.is_none() {
            return Ok((None, false, true));
        }
        if (hot.flags & FAST_POLL_MASK) == 0
            && hot.tail == 0
            && let Some(event) = hot.front.take()
        {
            debug_assert_eq!(hot.usage, QueueUsage::of(&event));
            if hot.usage.events != 0 {
                let bytes = hot.usage.bytes;
                let records = hot.usage.records;
                let ns_idx = hot.ns_idx;
                hot.usage = QueueUsage::default();
                self.total.bytes -= bytes;
                self.total.records -= records;
                self.stats.delivered_bytes += bytes as u64;
                self.stats.delivered_records += records as u64;
                if let Some(ns) = self.ns_stats.get_mut(ns_idx as usize) {
                    ns.delivered_bytes += bytes as u64;
                    ns.delivered_records += records as u64;
                }
            }
            let more = hot.terminal.is_some();
            return Ok((Some(event), more, true));
        }
        let res = self.take_slot(slot, id, false);
        let open = self.subs.contains_key(id);
        Ok(match res {
            Some((event, _, more)) => (Some(event), more, open),
            None => (None, false, open),
        })
    }

    /// Single-lookup fast path draining all queued events for a live, non-recovering subscription directly
    /// into `dst`. Returns `Ok(true)` if handled (subscription remains open), `Ok(false)` if unknown,
    /// or `Err(())` when recovery, held snapshots, or terminal cleanup require the general poll loop.
    #[inline]
    pub(crate) fn drain_live_into(&mut self, id: u64, dst: &mut VecDeque<StreamEvent>) -> Result<bool, ()> {
        let Some(slot) = self.subs.slot_of(id) else { return Ok(false) };
        let Some(hot) = self.subs.hot_mut(slot) else { return Ok(false) };
        if (hot.flags & (FLAG_RECOVERING | FLAG_DONE | FLAG_HAS_HELD)) != 0 || hot.tail != 0 || hot.terminal.is_some() {
            return Err(());
        }
        let Some(front) = hot.front.take() else {
            return Ok(true);
        };
        let has_rest = (hot.flags & FLAG_HAS_REST) != 0;
        let usage = std::mem::take(&mut hot.usage);
        let ns_idx = hot.ns_idx;
        if usage.events != 0 {
            self.total.bytes -= usage.bytes;
            self.total.records -= usage.records;
            self.stats.delivered_bytes += usage.bytes as u64;
            self.stats.delivered_records += usage.records as u64;
            if let Some(ns) = self.ns_stats.get_mut(ns_idx as usize) {
                ns.delivered_bytes += usage.bytes as u64;
                ns.delivered_records += usage.records as u64;
            }
        }
        dst.push_back(front);
        if has_rest {
            hot.flags &= !FLAG_HAS_REST;
            if let Some(sub) = self.subs.slot_mut(slot) {
                dst.extend(sub.cold.rest.drain(..));
            }
        }
        Ok(true)
    }

    /// Single-lookup fast path for local polling when the subscription is neither recovering nor ended.
    /// Returns `Err(())` when the caller must run recovery or handle termination cleanup.
    #[inline]
    pub(crate) fn poll_if_live(&mut self, id: u64) -> Result<Option<StreamEvent>, ()> {
        let Some(slot) = self.subs.slot_of(id) else { return Ok(None) };
        let Some(hot) = self.subs.hot_mut(slot) else { return Ok(None) };
        if (hot.flags & (FLAG_RECOVERING | FLAG_DONE)) != 0 {
            return Err(());
        }
        if hot.front.is_none() && hot.terminal.is_none() {
            return Ok(None);
        }
        if (hot.flags & FAST_POLL_MASK) == 0
            && hot.tail == 0
            && let Some(event) = hot.front.take()
        {
            debug_assert_eq!(hot.usage, QueueUsage::of(&event));
            if hot.usage.events != 0 {
                let bytes = hot.usage.bytes;
                let records = hot.usage.records;
                let ns_idx = hot.ns_idx;
                hot.usage = QueueUsage::default();
                self.total.bytes -= bytes;
                self.total.records -= records;
                self.stats.delivered_bytes += bytes as u64;
                self.stats.delivered_records += records as u64;
                if let Some(ns) = self.ns_stats.get_mut(ns_idx as usize) {
                    ns.delivered_bytes += bytes as u64;
                    ns.delivered_records += records as u64;
                }
            }
            return Ok(Some(event));
        }
        Ok(self.take_slot(slot, id, false).map(|(event, _, _)| event))
    }

    /// As [`poll`](Self::poll), but the event's charge stays on the branch, as in flight, until
    /// [`discharge`](Self::discharge) gives it back: the branch's limits count what its child has not applied. The
    /// hub's total does not.
    #[inline]
    pub fn poll_charged(&mut self, id: u64) -> Option<(StreamEvent, QueueUsage)> {
        self.take(id, true).map(|(event, charge, _)| (event, charge))
    }

    /// As [`poll_charged`](Self::poll_charged), also reporting whether the branch still has an event or history left.
    #[inline]
    pub(crate) fn poll_charged_more(&mut self, id: u64) -> Option<(StreamEvent, QueueUsage, bool)> {
        self.take(id, true)
    }

    /// Gives back a charge [`poll_charged`](Self::poll_charged) left in flight, and says whether the subscription has
    /// more to give: an event to poll (a state held for room may have been queued) or history to read. Nothing for a
    /// subscription gone: its charge went with it.
    pub fn discharge(&mut self, id: u64, charge: QueueUsage) -> bool {
        let Some(mut sub) = self.subs.get_mut(id) else { return false };
        sub.cold.inflight.sub(charge);
        sub.hot.set_flag(FLAG_HAS_INFLIGHT, sub.cold.inflight != QueueUsage::default());
        if (sub.hot.flags & FLAG_HAS_HELD) != 0 && sub.release_held(&mut self.total, &self.limits) {
            self.terminate(id, StreamEvent::ResetRequired(ResetReason::GlobalCapacity));
            self.check();
            return self.pollable(id) || self.reads_history(id);
        }
        let more = sub.pollable()
            || ((sub.hot.flags & FLAG_RECOVERING) != 0
                && matches!(&sub.cold.phase, Phase::Recovering(rec) if !rec.waiting));
        self.check();
        more
    }

    /// Single-lookup branch snapshot used by push packing.
    #[inline]
    pub(crate) fn probe_branch(&self, id: u64) -> Option<BranchProbe<'_>> {
        let (hot, cold) = self.subs.get(id)?;
        let has_queue = if hot.tail == 0 { hot.front.is_some() } else { queue_len(hot, cold) > hot.tail as usize };
        let next_size = if has_queue {
            Some(hot.front.as_ref()?.charge().unwrap_or_default())
        } else {
            hot.terminal.as_ref().map(|_| (0, 0))
        };
        let reads_history =
            (hot.flags & FLAG_RECOVERING) != 0 && matches!(&cold.phase, Phase::Recovering(rec) if !rec.waiting);
        Some(BranchProbe {
            key: &cold.key,
            ended: hot.is_done(),
            inflight: cold.inflight,
            reads_history,
            pollable: has_queue || hot.terminal.is_some(),
            next_size,
        })
    }

    /// What the subscription has in flight, by [`poll_charged`](Self::poll_charged).
    #[inline]
    pub fn inflight(&self, id: u64) -> Option<QueueUsage> {
        self.subs.get(id).map(|(_, c)| c.inflight)
    }

    #[inline(never)]
    fn take(&mut self, id: u64, charged: bool) -> Option<(StreamEvent, QueueUsage, bool)> {
        let slot = self.subs.slot_of(id)?;
        let hot = self.subs.hot_mut(slot)?;
        if hot.front.is_none() && hot.terminal.is_none() {
            return None;
        }
        if !charged
            && (hot.flags & FAST_POLL_MASK) == 0
            && hot.tail == 0
            && let Some(event) = hot.front.take()
        {
            debug_assert_eq!(hot.usage, QueueUsage::of(&event));
            if hot.usage.events != 0 {
                let bytes = hot.usage.bytes;
                let records = hot.usage.records;
                let ns_idx = hot.ns_idx;
                hot.usage = QueueUsage::default();
                self.total.bytes -= bytes;
                self.total.records -= records;
                self.stats.delivered_bytes += bytes as u64;
                self.stats.delivered_records += records as u64;
                if let Some(ns) = self.ns_stats.get_mut(ns_idx as usize) {
                    ns.delivered_bytes += bytes as u64;
                    ns.delivered_records += records as u64;
                }
            }
            let more = hot.terminal.is_some();
            return Some((event, QueueUsage::default(), more));
        }
        self.take_slot(slot, id, charged)
    }

    #[inline]
    fn take_slot(&mut self, slot: u32, id: u64, charged: bool) -> Option<(StreamEvent, QueueUsage, bool)> {
        let mut sub = self.subs.slot_mut(slot)?;
        if sub.queue_len() > sub.hot.tail as usize {
            let event = sub.hot.front.take()?;
            if (sub.hot.flags & FLAG_HAS_REST) != 0
                && let Some(next_front) = sub.cold.rest.pop_front()
            {
                sub.hot.front = Some(next_front);
                if sub.cold.rest.is_empty() {
                    sub.hot.flags &= !FLAG_HAS_REST;
                }
            }
            let mut charge = QueueUsage::default();
            if let Some((bytes, records)) = event.charge() {
                let ns_idx = sub.hot.ns_idx;
                sub.hot.usage.bytes -= bytes;
                sub.hot.usage.records -= records;
                sub.hot.usage.events -= 1;
                self.total.bytes -= bytes;
                self.total.records -= records;
                self.stats.delivered_bytes += bytes as u64;
                self.stats.delivered_records += records as u64;
                if let Some(ns) = self.ns_stats.get_mut(ns_idx as usize) {
                    ns.delivered_bytes += bytes as u64;
                    ns.delivered_records += records as u64;
                }
                if charged {
                    charge = QueueUsage { bytes, records, events: 1 };
                    sub.cold.inflight.add(charge);
                    sub.hot.flags |= FLAG_HAS_INFLIGHT;
                }
            }
            if (sub.hot.flags & FLAG_HAS_HELD) != 0 && sub.release_held(&mut self.total, &self.limits) {
                self.terminate(id, StreamEvent::ResetRequired(ResetReason::GlobalCapacity));
                let more = self.pollable(id) || self.reads_history(id);
                return Some((event, charge, more));
            }
            let more = sub.pollable()
                || ((sub.hot.flags & FLAG_RECOVERING) != 0
                    && matches!(&sub.cold.phase, Phase::Recovering(rec) if !rec.waiting));
            return Some((event, charge, more));
        }
        let terminal = sub.hot.terminal.take()?;
        self.remove(id);
        Some((terminal.into_event(), QueueUsage::default(), false))
    }

    /// `(bytes, records)` of the event `poll` would return; zeros for a control event.
    #[inline]
    pub fn next_size(&self, id: u64) -> Option<(usize, usize)> {
        let slot = self.subs.slot_of(id)?;
        let hot = self.subs.hot(slot)?;
        if hot.tail == 0 {
            if let Some(front) = &hot.front {
                return Some(front.charge().unwrap_or_default());
            }
            return hot.terminal.as_ref().map(|_| (0, 0));
        }
        let (_, cold) = self.subs.slot(slot)?;
        if queue_len(hot, cold) > hot.tail as usize {
            return Some(hot.front.as_ref()?.charge().unwrap_or_default());
        }
        hot.terminal.as_ref().map(|_| (0, 0))
    }

    /// The subscription's stream, and whether only its terminal event is left to poll.
    #[inline]
    pub fn subscription(&self, id: u64) -> Option<(&StreamKey, bool)> {
        self.subs.get(id).map(|(h, c)| (&c.key, h.is_done()))
    }

    /// Whether `poll` would return an event.
    #[inline]
    pub fn pollable(&self, id: u64) -> bool {
        let Some(slot) = self.subs.slot_of(id) else { return false };
        let Some(hot) = self.subs.hot(slot) else { return false };
        if hot.tail == 0 {
            hot.front.is_some() || hot.terminal.is_some()
        } else {
            self.subs.slot(slot).is_some_and(|(h, c)| sub_pollable(h, c))
        }
    }

    /// Where each subscription to the key needs its stream to go on from, by id: the start one waits for, and the
    /// position of a follower that has one.
    pub(crate) fn waiting(&self, key: &StreamKey) -> Vec<(u64, StartPosition)> {
        let slots = self.streams.get(key).map_or(&[][..], |s| &s.subscribers);
        let start = |&slot| {
            let (hot, cold) = self.subs.slot(slot)?;
            match cold.phase {
                Phase::WaitingAny => Some((cold.id, StartPosition::First)),
                Phase::WaitingAt(after) => Some((cold.id, StartPosition::After(after))),
                Phase::Live if cold.follow => Some((cold.id, StartPosition::After(hot.at()?))),
                _ => None,
            }
        };
        slots.iter().filter_map(start).collect()
    }

    /// The newest generation the key's stream, or a follower of it, parked ones too, holds a position in.
    pub(crate) fn newest_generation(&self, key: &StreamKey) -> Option<u64> {
        let stream = self.streams.get(key);
        let live_followers = stream
            .map_or(&[][..], |s| &s.subscribers)
            .iter()
            .filter_map(|&slot| self.subs.slot(slot).filter(|(_, c)| c.follow).and_then(|(h, _)| h.at()));
        let parked_followers = self
            .parked
            .get(key)
            .into_iter()
            .flatten()
            .filter_map(|&id| self.subs.get(id).filter(|(_, c)| c.follow).and_then(|(h, _)| h.at()));
        stream
            .and_then(|s| s.cursor)
            .into_iter()
            .chain(live_followers)
            .chain(parked_followers)
            .map(|c| c.generation)
            .max()
    }

    #[inline]
    pub fn is_recovering(&self, id: u64) -> bool {
        self.subs.slot_of(id).and_then(|s| self.subs.hot(s)).is_some_and(|h| (h.flags & FLAG_RECOVERING) != 0)
    }

    /// Whether the subscription recovers with history to read now: [`drive_recovery`](Self::drive_recovery) asks its
    /// source. One whose source answered `Pending` waits for [`history_ready`](Self::history_ready).
    #[inline]
    pub fn reads_history(&self, id: u64) -> bool {
        let Some(slot) = self.subs.slot_of(id) else { return false };
        let Some(hot) = self.subs.hot(slot) else { return false };
        if (hot.flags & FLAG_RECOVERING) == 0 {
            return false;
        }
        self.subs.slot(slot).is_some_and(|(_, c)| matches!(&c.phase, Phase::Recovering(rec) if !rec.waiting))
    }

    /// A source's read for `key` is in: each of its subscriptions that waits on a `Pending` is driven again. Returns
    /// them.
    pub fn history_ready(&mut self, key: &StreamKey) -> Vec<u64> {
        let Some(stream) = self.streams.get(key) else { return Vec::new() };
        let mut woken = Vec::new();
        for &slot in &stream.subscribers {
            if let Some(sub) = self.subs.slot_mut(slot)
                && let Phase::Recovering(rec) = &mut sub.cold.phase
                && std::mem::take(&mut rec.waiting)
            {
                woken.push(sub.cold.id);
            }
        }
        woken
    }

    /// Ends the subscription, leaving `End(Unsubscribed)` to poll.
    pub fn unsubscribe(&mut self, id: u64) {
        self.end(id, EndReason::Unsubscribed);
    }

    pub fn end(&mut self, id: u64, reason: EndReason) {
        self.terminate(id, StreamEvent::End(reason));
    }

    pub(crate) fn reset(&mut self, id: u64, reason: ResetReason) {
        self.terminate(id, StreamEvent::ResetRequired(reason));
    }

    #[inline]
    pub fn contains(&self, id: u64) -> bool {
        self.subs.contains_key(id)
    }

    /// Ends the subscription and frees its slot without the host reading the final event.
    pub fn forget(&mut self, id: u64) {
        let Some(slot) = self.subs.slot_of(id) else { return };
        let fast = self.subs.hot(slot).is_some_and(|hot| {
            hot.terminal.is_none() && (hot.flags & (FLAG_RECOVERING | FLAG_HAS_INFLIGHT | FLAG_DONE)) == 0
        });
        if !fast {
            self.unsubscribe(id);
            self.remove(id);
            return;
        }
        if let Some((hot, cold)) = self.subs.remove(id) {
            let terminal = StreamEvent::End(EndReason::Unsubscribed);
            self.stats.count(&terminal);
            if let Some(ns) = self.ns_stats.get_mut(hot.ns_idx as usize) {
                ns.count(&terminal);
            }
            self.total.bytes -= hot.usage.bytes;
            self.total.records -= hot.usage.records;
            let key = &cold.key;
            self.demand.release(key);
            if let Some(stream) = self.streams.get_mut(key) {
                if let Some(pos) = stream.subscribers.iter().position(|&s| s == slot) {
                    stream.subscribers.remove(pos);
                }
            } else if let Some(parked) = self.parked.get_mut(key) {
                parked.retain(|s| *s != id);
                if parked.is_empty() {
                    self.parked.remove(key);
                }
            }
            if !self.namespace_subs.is_empty()
                && cold.peer.node == self.counted
                && let Some((_, held)) = self.namespace_subs.get_mut(cold.key.namespace())
            {
                *held -= 1;
            }
            self.check();
        }
    }

    fn remove(&mut self, id: u64) {
        if let Some((_, cold)) = self.subs.remove(id)
            && cold.peer.node == self.counted
            && let Some((_, held)) = self.namespace_subs.get_mut(cold.key.namespace())
        {
            *held -= 1;
        }
    }

    /// Replaces the session's whole desired set. A retry of the same revision is idempotent;
    /// the same revision with other contents is a conflict.
    pub fn replace_interests(
        &mut self,
        peer: &PeerId,
        revision: u64,
        keys: BTreeSet<StreamKey>,
    ) -> Result<InterestAck, StreamError> {
        let session = self.session(peer)?;
        if revision < session.revision {
            return Err(StreamError::StaleRevision);
        }
        if revision == session.revision && revision != 0 {
            return if session.interests == keys {
                Ok(InterestAck { revision, changed: false })
            } else {
                Err(StreamError::RevisionConflict)
            };
        }
        if keys.len() > self.limits.max_interests_per_session {
            return Err(StreamError::LimitExceeded);
        }
        for key in &keys {
            if !key.valid(self.limits.max_key_bytes) {
                return Err(StreamError::InvalidOptions);
            }
            if !self.check_peer(peer, key, Access::Subscribe) {
                return Err(StreamError::Forbidden);
            }
        }
        let counts = &self.demand.counts;
        let freed = session.interests.iter().filter(|k| !keys.contains(*k) && counts.get(*k) == Some(&1)).count();
        let added = keys.iter().filter(|k| !counts.contains_key(*k)).count();
        if counts.len() - freed + added > self.limits.max_interest_keys {
            return Err(StreamError::LimitExceeded);
        }
        let Self { sessions, demand, .. } = self;
        let session = sessions.get_mut(&peer.node).expect("checked above");
        let changed = session.interests != keys;
        for key in keys.difference(&session.interests) {
            demand.add(key);
        }
        for key in session.interests.difference(&keys) {
            demand.release(key);
        }
        (session.revision, session.interests) = (revision, keys);
        Ok(InterestAck { revision, changed })
    }

    /// Local subscriptions plus session interests for the key.
    #[inline]
    pub fn demand_count(&self, key: &StreamKey) -> usize {
        self.demand.counts.get(key).copied().unwrap_or(0)
    }

    #[expect(clippy::disallowed_methods, reason = "callers either count or collect into an ordered set")]
    pub fn demanded(&self) -> impl Iterator<Item = &StreamKey> {
        self.demand.counts.keys()
    }

    #[inline]
    pub fn queue_usage(&self, id: u64) -> Option<QueueUsage> {
        self.subs.slot_of(id).and_then(|s| self.subs.hot(s)).map(|h| h.usage)
    }

    /// `(bytes, records)` queued across all branches.
    pub fn total_queued(&self) -> (usize, usize) {
        (self.total.bytes, self.total.records)
    }

    /// Bytes of latest records held in compacted streams' state.
    pub(crate) fn state_bytes(&self) -> usize {
        #[expect(clippy::disallowed_methods, reason = "a sum, the same in any order")]
        self.streams.values().filter_map(|s| s.state.as_ref()).map(|s| s.bytes()).sum()
    }

    /// Resets and ends so far: it grows each time a subscription has one to deliver.
    pub(crate) fn terminals(&self) -> u64 {
        self.stats.resets.iter().chain(&self.stats.ends).sum()
    }

    pub fn stats(&self) -> HubStats {
        let recovering =
            self.subs.hot.iter().filter_map(Option::as_ref).filter(|h| (h.flags & FLAG_RECOVERING) != 0).count();
        HubStats {
            streams: self.streams.len(),
            sessions: self.sessions.len(),
            subscriptions: self.subs.len(),
            recovering,
            demand_keys: self.demand.counts.len(),
            queued_bytes: self.total.bytes,
            queued_records: self.total.records,
            ..self.stats.clone()
        }
    }

    /// Per-namespace live gauges and cumulative counters in deterministic namespace order.
    pub fn namespace_stats(&self) -> BTreeMap<String, NamespaceStats> {
        let mut by_ns: BTreeMap<String, NamespaceStats> = BTreeMap::new();
        for c in &self.ns_stats {
            let entry = by_ns
                .entry(c.namespace.clone())
                .or_insert_with(|| NamespaceStats { namespace: c.namespace.clone(), ..NamespaceStats::default() });
            entry.published_batches += c.published_batches;
            entry.published_records += c.published_records;
            entry.published_bytes += c.published_bytes;
            entry.delivered_records += c.delivered_records;
            entry.delivered_bytes += c.delivered_bytes;
            entry.replayed_records += c.replayed_records;
            entry.coalesced += c.coalesced;
            for (dst, src) in entry.resets.iter_mut().zip(c.resets) {
                *dst += src;
            }
            for (dst, src) in entry.ends.iter_mut().zip(c.ends) {
                *dst += src;
            }
            for (dst, src) in entry.quota_refused.iter_mut().zip(c.quota_refused) {
                *dst += src;
            }
        }
        #[expect(
            clippy::disallowed_methods,
            clippy::iter_over_hash_type,
            reason = "aggregated into a BTreeMap, the same in any order"
        )]
        for (key, stream) in self.streams.iter() {
            let ns_name = self.ns_stats.get(stream.ns_idx as usize).map_or(key.namespace(), |c| c.namespace.as_str());
            let entry = by_ns
                .entry(ns_name.to_owned())
                .or_insert_with(|| NamespaceStats { namespace: ns_name.to_owned(), ..NamespaceStats::default() });
            entry.streams += 1;
        }
        for (hot, cold) in self.subs.iter() {
            let ns_name = self.ns_stats.get(hot.ns_idx as usize).map_or(cold.key.namespace(), |c| c.namespace.as_str());
            let entry = by_ns
                .entry(ns_name.to_owned())
                .or_insert_with(|| NamespaceStats { namespace: ns_name.to_owned(), ..NamespaceStats::default() });
            entry.subscriptions += 1;
            if (hot.flags & FLAG_RECOVERING) != 0 {
                entry.recovering += 1;
            }
            entry.queued_bytes += hot.usage.bytes;
            entry.queued_records += hot.usage.records;
        }
        by_ns
    }

    fn check(&self) {
        debug_assert_eq!(
            (self.total.bytes, self.total.records),
            self.subs.iter().fold((0, 0), |(b, r), (h, _)| (b + h.usage.bytes, r + h.usage.records)),
            "global queue accounting drifted from the branches"
        );
        #[cfg(debug_assertions)]
        for (h, c) in self.subs.iter() {
            debug_assert_eq!((h.flags & FLAG_LIVE) != 0, matches!(c.phase, Phase::Live));
            debug_assert_eq!((h.flags & FLAG_DONE) != 0, matches!(c.phase, Phase::Done));
            debug_assert_eq!((h.flags & FLAG_RECOVERING) != 0, matches!(c.phase, Phase::Recovering(_)));
            debug_assert_eq!((h.flags & FLAG_HAS_REST) != 0, !c.rest.is_empty());
            debug_assert_eq!((h.flags & FLAG_HAS_HELD) != 0, c.held.is_some());
            debug_assert_eq!((h.flags & FLAG_HAS_INFLIGHT) != 0, c.inflight != QueueUsage::default());
        }
    }
}
