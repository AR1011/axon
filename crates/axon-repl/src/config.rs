use std::collections::BTreeSet;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

/// Boxed `Send` future returned by async trait methods.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// State machine applied in strict committed sequence order on every replica.
pub trait ReplicatedApp: Send + 'static {
    /// Applies a committed payload at `(epoch, seq)`. Called sequentially in strictly increasing `seq` order.
    ///
    /// After a restart the order starts again above the log floor, so a state persisted past the floor, or a snapshot
    /// that [`bootstrap_snapshot`](Self::bootstrap_snapshot) took past it, gets the entries up to there again: skip a
    /// `seq` the state already holds.
    fn apply_committed(&mut self, epoch: u64, seq: u64, payload: &[u8]);

    /// Optional snapshot bootstrap hook invoked when a lagging replica needs entries the primary has compacted: it
    /// replaces the state with one fetched from `primary`. Returns the highest log `seq` the new state covers, at or
    /// above the primary's log floor; the entries after it are then applied as usual. On an error, or `Ok(0)` as by
    /// default, the replica takes no snapshot and leaves its state as it was, and the primary tries again later.
    fn bootstrap_snapshot(&mut self, _primary: &str) -> BoxFuture<'static, Result<u64, String>> {
        Box::pin(async { Ok(0) })
    }
}

/// A voting member of a replication group.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Voter {
    pub node_id: u32,
    pub incarnation: u64,
    pub node_name: String,
}

impl Voter {
    /// Creates a voter entry with the given numeric `node_id`, boot `incarnation`, and cluster `node_name`.
    pub fn new(node_id: u32, incarnation: u64, node_name: impl Into<String>) -> Self {
        Self { node_id, incarnation, node_name: node_name.into() }
    }
}

impl fmt::Display for Voter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "node {} ({}, inc={})", self.node_id, self.node_name, self.incarnation)
    }
}

/// Consensus-committed voter membership configuration stored in the group's lease value slot.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct VoterConfig {
    pub version: u64,
    pub voters: Vec<Voter>,
}

impl VoterConfig {
    /// Builds a canonically sorted, deduplicated voter configuration for `version`.
    pub fn normalized(version: u64, mut voters: Vec<Voter>) -> Self {
        voters.sort_by_key(|v| v.node_id);
        voters.dedup_by_key(|v| v.node_id);
        Self { version, voters }
    }

    /// Strict majority quorum size (`voters.len() / 2 + 1`).
    #[inline]
    pub fn majority(&self) -> usize {
        self.voters.len() / 2 + 1
    }

    /// Number of voting members.
    #[inline]
    pub fn len(&self) -> usize {
        self.voters.len()
    }

    /// Returns `true` when no voters are configured.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.voters.is_empty()
    }

    /// Iterates over voters in canonical `node_id` order.
    #[inline]
    pub fn iter(&self) -> std::slice::Iter<'_, Voter> {
        self.voters.iter()
    }

    /// Returns `true` if `node_id` is a voting member.
    #[inline]
    pub fn contains(&self, node_id: u32) -> bool {
        self.voters.iter().any(|v| v.node_id == node_id)
    }

    /// Looks up a voter by numeric `node_id`.
    #[inline]
    pub fn voter(&self, node_id: u32) -> Option<&Voter> {
        self.voters.iter().find(|v| v.node_id == node_id)
    }

    /// Looks up a voter by cluster `node_name`.
    #[inline]
    pub fn voter_by_name(&self, name: &str) -> Option<&Voter> {
        self.voters.iter().find(|v| v.node_name == name)
    }
}

impl fmt::Display for VoterConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "v{} [", self.version)?;
        for (i, v) in self.voters.iter().enumerate() {
            if i > 0 {
                f.write_str(", ")?;
            }
            write!(f, "{}:{}", v.node_id, v.node_name)?;
        }
        f.write_str("]")
    }
}

/// The smallest [`ReplConfig::wal_segment_bytes`]: a segment holds a header and the largest frame, whose key part alone
/// may be 64 KiB, so this leaves room for entries of about 62 KiB.
pub const MIN_WAL_SEGMENT_BYTES: u64 = 128 << 10;

/// Configuration for a [`crate::ReplGroup`] replica.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplConfig {
    pub group: String,
    pub node_id: u32,
    pub incarnation: u64,
    pub initial_voters: Option<Vec<Voter>>,
    pub max_in_flight: usize,
    pub heartbeat: Duration,
    pub election_silence: Duration,
    pub grace: Duration,
    pub max_batch_bytes: usize,
    /// Length of one WAL segment file.
    pub wal_segment_bytes: u64,
    /// Live WAL bytes past which a proposal is refused with [`ReplError::Storage`], and a follower takes no entries:
    /// [`crate::ReplGroup::compact_log`] frees them.
    pub wal_max_bytes: u64,
}

impl ReplConfig {
    /// Creates a configuration with production defaults:
    /// `max_in_flight = 8`, `heartbeat = 150 ms`, `election_silence = 600 ms`,
    /// `grace = 2 s`, `max_batch_bytes = 256 KiB`, `wal_segment_bytes = 16 MiB`, `wal_max_bytes = 1 GiB`.
    pub fn new(group: impl Into<String>, node_id: u32, incarnation: u64) -> Self {
        Self {
            group: group.into(),
            node_id,
            incarnation,
            initial_voters: None,
            max_in_flight: 8,
            heartbeat: Duration::from_millis(150),
            election_silence: Duration::from_millis(600),
            grace: Duration::from_secs(2),
            max_batch_bytes: 256 << 10,
            wal_segment_bytes: 16 << 20,
            wal_max_bytes: 1 << 30,
        }
    }

    /// Sets the initial voter seed list used to bootstrap a brand-new group.
    pub fn with_initial_voters(mut self, voters: Vec<Voter>) -> Self {
        self.initial_voters = Some(voters);
        self
    }

    /// Appends a single voter to the initial voter list.
    pub fn with_voter(mut self, voter: Voter) -> Self {
        self.initial_voters.get_or_insert_with(Vec::new).push(voter);
        self
    }

    /// Sets the maximum number of pipelined append requests in flight per peer.
    pub fn with_max_in_flight(mut self, max_in_flight: usize) -> Self {
        self.max_in_flight = max_in_flight;
        self
    }

    /// Sets the primary heartbeat interval.
    pub fn with_heartbeat(mut self, heartbeat: Duration) -> Self {
        self.heartbeat = heartbeat;
        self
    }

    /// Sets the follower silence threshold before starting a pre-vote election.
    pub fn with_election_silence(mut self, election_silence: Duration) -> Self {
        self.election_silence = election_silence;
        self
    }

    /// Sets the liveness and switchover transfer grace window.
    pub fn with_grace(mut self, grace: Duration) -> Self {
        self.grace = grace;
        self
    }

    /// Sets the maximum wire payload bytes per follower append batch.
    pub fn with_max_batch_bytes(mut self, max_batch_bytes: usize) -> Self {
        self.max_batch_bytes = max_batch_bytes;
        self
    }

    /// Sets the length of one WAL segment file, at least [`MIN_WAL_SEGMENT_BYTES`]. The largest entry it takes is
    /// 2 MiB, or less in a segment under about 2.1 MiB.
    pub fn with_wal_segment_bytes(mut self, wal_segment_bytes: u64) -> Self {
        self.wal_segment_bytes = wal_segment_bytes;
        self
    }

    /// Sets the live WAL bytes past which a proposal is refused, at least one segment.
    pub fn with_wal_max_bytes(mut self, wal_max_bytes: u64) -> Self {
        self.wal_max_bytes = wal_max_bytes;
        self
    }

    pub(crate) fn validate(&self) -> Result<(), ReplError> {
        if self.group.is_empty() || self.group.len() > 128 {
            return Err(ReplError::Config("group name must be 1..=128 bytes".into()));
        }
        if !self.group.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b':' | b'/')) {
            return Err(ReplError::Config("group name contains unsupported characters".into()));
        }
        if self.max_in_flight == 0 {
            return Err(ReplError::Config("max_in_flight must be at least 1".into()));
        }
        if self.heartbeat.is_zero() {
            return Err(ReplError::Config("heartbeat must be non-zero".into()));
        }
        if self.election_silence < self.heartbeat {
            return Err(ReplError::Config("election_silence must be >= heartbeat".into()));
        }
        if self.grace.is_zero() {
            return Err(ReplError::Config("grace must be non-zero".into()));
        }
        if self.max_batch_bytes < 1024 {
            return Err(ReplError::Config("max_batch_bytes must be at least 1024".into()));
        }
        if self.wal_segment_bytes < MIN_WAL_SEGMENT_BYTES {
            return Err(ReplError::Config(format!("wal_segment_bytes must be at least {MIN_WAL_SEGMENT_BYTES}")));
        }
        if self.wal_max_bytes < self.wal_segment_bytes {
            return Err(ReplError::Config("wal_max_bytes must be at least wal_segment_bytes".into()));
        }
        if let Some(voters) = &self.initial_voters {
            if voters.is_empty() {
                return Err(ReplError::Config("initial_voters cannot be empty".into()));
            }
            let mut seen = BTreeSet::new();
            for v in voters {
                if v.node_name.is_empty() {
                    return Err(ReplError::Config("voter node_name cannot be empty".into()));
                }
                if !seen.insert(v.node_id) {
                    return Err(ReplError::Config(format!("duplicate voter node_id {}", v.node_id)));
                }
            }
        }
        Ok(())
    }

    pub(crate) fn log_name(&self) -> String {
        let sanitized: String = self
            .group
            .bytes()
            .map(|b| if b.is_ascii_alphanumeric() || b == b'-' || b == b'_' { b as char } else { '_' })
            .collect();
        format!("repl-{sanitized}")
    }
}

/// Observed replication role of a local replica.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReplRole {
    Follower { primary: Option<u32>, epoch: u64 },
    Candidate { epoch: u64 },
    Primary { epoch: u64 },
}

impl ReplRole {
    /// Current consensus epoch observed in this role.
    #[inline]
    pub fn epoch(self) -> u64 {
        match self {
            Self::Follower { epoch, .. } | Self::Candidate { epoch } | Self::Primary { epoch } => epoch,
        }
    }

    /// Returns `true` when this replica is the active primary.
    #[inline]
    pub fn is_primary(self) -> bool {
        matches!(self, Self::Primary { .. })
    }

    /// Returns `true` when this replica is a follower.
    #[inline]
    pub fn is_follower(self) -> bool {
        matches!(self, Self::Follower { .. })
    }

    /// Returns `true` when this replica is running an election as a candidate.
    #[inline]
    pub fn is_candidate(self) -> bool {
        matches!(self, Self::Candidate { .. })
    }

    /// Returns the known primary `node_id` hint when following, or `None` otherwise.
    #[inline]
    pub fn primary_hint(self) -> Option<u32> {
        match self {
            Self::Follower { primary, .. } => primary,
            _ => None,
        }
    }
}

impl fmt::Display for ReplRole {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            Self::Primary { epoch } => write!(f, "Primary(epoch={epoch})"),
            Self::Candidate { epoch } => write!(f, "Candidate(epoch={epoch})"),
            Self::Follower { primary: Some(id), epoch } => write!(f, "Follower(epoch={epoch}, primary={id})"),
            Self::Follower { primary: None, epoch } => write!(f, "Follower(epoch={epoch})"),
        }
    }
}

/// Receipt returned once a proposed payload is durably committed by a quorum and applied locally.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CommitReceipt {
    pub epoch: u64,
    pub seq: u64,
}

impl fmt::Display for CommitReceipt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "epoch={} seq={}", self.epoch, self.seq)
    }
}

/// Errors returned by [`crate::ReplGroup`] operations.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReplError {
    NotPrimary {
        hint: Option<u32>,
    },
    Fenced,
    EpochMismatch {
        expected: u64,
        actual: u64,
    },
    QuorumUnavailable,
    /// The log cannot be compacted through `seq`: entries are applied, committed and durable only through `applied`.
    NotApplied {
        seq: u64,
        applied: u64,
    },
    Config(String),
    Storage(String),
    Cluster(String),
    Closed,
}

impl ReplError {
    /// Returns `true` for transient leadership or quorum errors that callers can retry after routing to the current primary.
    #[inline]
    pub fn is_retryable(&self) -> bool {
        matches!(self, Self::NotPrimary { .. } | Self::Fenced | Self::QuorumUnavailable)
    }

    /// Returns the hinted primary `node_id` when the error is [`ReplError::NotPrimary`].
    #[inline]
    pub fn primary_hint(&self) -> Option<u32> {
        match self {
            Self::NotPrimary { hint } => *hint,
            _ => None,
        }
    }
}

impl fmt::Display for ReplError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotPrimary { hint: Some(id) } => write!(f, "not primary (hint: node {id})"),
            Self::NotPrimary { hint: None } => f.write_str("not primary"),
            Self::Fenced => f.write_str("replica fenced or lease lost"),
            Self::EpochMismatch { expected, actual } => {
                write!(f, "epoch mismatch: expected {expected}, got {actual}")
            }
            Self::QuorumUnavailable => f.write_str("quorum unavailable"),
            Self::NotApplied { seq, applied } => {
                write!(f, "cannot compact through seq {seq}: applied through {applied}")
            }
            Self::Config(msg) => write!(f, "config error: {msg}"),
            Self::Storage(msg) => write!(f, "storage error: {msg}"),
            Self::Cluster(msg) => write!(f, "cluster error: {msg}"),
            Self::Closed => f.write_str("replication group closed"),
        }
    }
}

impl std::error::Error for ReplError {}
