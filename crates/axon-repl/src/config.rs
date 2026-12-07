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
    fn apply_committed(&mut self, epoch: u64, seq: u64, payload: &[u8]);

    /// Optional snapshot bootstrap hook invoked when a lagging replica needs state before the primary's log floor.
    /// Returns the highest log `seq` covered by the installed snapshot.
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
    pub fn new(node_id: u32, incarnation: u64, node_name: impl Into<String>) -> Self {
        Self { node_id, incarnation, node_name: node_name.into() }
    }
}

/// Consensus-committed voter membership configuration stored in the group's lease value slot.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct VoterConfig {
    pub version: u64,
    pub voters: Vec<Voter>,
}

impl VoterConfig {
    pub fn normalized(version: u64, mut voters: Vec<Voter>) -> Self {
        voters.sort_by_key(|v| v.node_id);
        voters.dedup_by_key(|v| v.node_id);
        Self { version, voters }
    }

    pub fn majority(&self) -> usize {
        self.voters.len() / 2 + 1
    }

    pub fn contains(&self, node_id: u32) -> bool {
        self.voters.iter().any(|v| v.node_id == node_id)
    }

    pub fn voter(&self, node_id: u32) -> Option<&Voter> {
        self.voters.iter().find(|v| v.node_id == node_id)
    }

    pub fn voter_by_name(&self, name: &str) -> Option<&Voter> {
        self.voters.iter().find(|v| v.node_name == name)
    }
}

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
}

impl ReplConfig {
    /// Creates a configuration with production defaults:
    /// `max_in_flight = 8`, `heartbeat = 150 ms`, `election_silence = 600 ms`,
    /// `grace = 2 s`, `max_batch_bytes = 256 KiB`.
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
        }
    }

    pub fn with_initial_voters(mut self, voters: Vec<Voter>) -> Self {
        self.initial_voters = Some(voters);
        self
    }

    pub fn with_max_in_flight(mut self, max_in_flight: usize) -> Self {
        self.max_in_flight = max_in_flight;
        self
    }

    pub fn with_heartbeat(mut self, heartbeat: Duration) -> Self {
        self.heartbeat = heartbeat;
        self
    }

    pub fn with_election_silence(mut self, election_silence: Duration) -> Self {
        self.election_silence = election_silence;
        self
    }

    pub fn with_grace(mut self, grace: Duration) -> Self {
        self.grace = grace;
        self
    }

    pub fn with_max_batch_bytes(mut self, max_batch_bytes: usize) -> Self {
        self.max_batch_bytes = max_batch_bytes;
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
    pub fn epoch(self) -> u64 {
        match self {
            Self::Follower { epoch, .. } | Self::Candidate { epoch } | Self::Primary { epoch } => epoch,
        }
    }

    pub fn is_primary(self) -> bool {
        matches!(self, Self::Primary { .. })
    }
}

/// Receipt returned once a proposed payload is durably committed by a quorum and applied locally.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CommitReceipt {
    pub epoch: u64,
    pub seq: u64,
}

/// Errors returned by [`crate::ReplGroup`] operations.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReplError {
    NotPrimary { hint: Option<u32> },
    Fenced,
    EpochMismatch { expected: u64, actual: u64 },
    QuorumUnavailable,
    Config(String),
    Storage(String),
    Cluster(String),
    Closed,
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
            Self::Config(msg) => write!(f, "config error: {msg}"),
            Self::Storage(msg) => write!(f, "storage error: {msg}"),
            Self::Cluster(msg) => write!(f, "cluster error: {msg}"),
            Self::Closed => f.write_str("replication group closed"),
        }
    }
}

impl std::error::Error for ReplError {}
