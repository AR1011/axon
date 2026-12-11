//! Optional lease-fenced, pipelined quorum replication crate for Axon.
//!
//! Builds directly atop [`axon::files::Log`], [`axon_cluster::Cluster`], and [`axon_cluster::LeaseClient`]
//! to provide a reusable replicated log and state machine ([`ReplGroup`]) supporting 1-node, 3-node (2-of-3),
//! and 5-node (3-of-5) voter sets, pipelined sliding-window follower replication, safe failover, 1-RTT planned
//! switchover, and single-member voter replacement.

mod config;
mod core;
mod election;
mod node;
mod rpc;
mod storage;
mod wire;

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use axon::files::{Files, LogReader};
use axon_cluster::{Cluster, LeaseClient};
use bytes::Bytes;
use tokio::sync::{mpsc, oneshot, watch};

pub use config::{
    BoxFuture, CommitReceipt, MIN_WAL_SEGMENT_BYTES, ReplConfig, ReplError, ReplRole, ReplicatedApp, Voter, VoterConfig,
};
pub use rpc::{PrimaryProtocol, PrimaryStatus, primary_endpoint_name};

use node::{NodeCmd, start_node};

/// Handle to a running replica in a lease-fenced quorum replication group.
pub struct ReplGroup {
    group: String,
    node_id: u32,
    cluster: Cluster,
    endpoint_id: u64,
    cmd_tx: mpsc::Sender<NodeCmd>,
    role_rx: watch::Receiver<ReplRole>,
    commit_rx: watch::Receiver<u64>,
    commit_atomic: Arc<AtomicU64>,
    log_floor_rx: watch::Receiver<u64>,
    log_floor_atomic: Arc<AtomicU64>,
    reader: LogReader,
    task: Option<tokio::task::JoinHandle<()>>,
    watch_task: Option<tokio::task::JoinHandle<()>>,
    writer_task: Option<tokio::task::JoinHandle<()>>,
    left: bool,
}

impl fmt::Debug for ReplGroup {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReplGroup")
            .field("group", &self.group)
            .field("node_id", &self.node_id)
            .field("role", &self.current_role())
            .field("commit_index", &self.current_commit_index())
            .field("left", &self.left)
            .finish()
    }
}

impl ReplGroup {
    /// Starts a replica for `cfg.group`, recovering local WAL state and joining the replication group.
    pub async fn start<A: ReplicatedApp>(
        cluster: &Cluster,
        leases: &LeaseClient,
        files: Arc<dyn Files>,
        cfg: ReplConfig,
        app: A,
    ) -> Result<Self, ReplError> {
        let group = cfg.group.clone();
        let node_id = cfg.node_id;
        let started = start_node(cluster, leases, files, cfg, app).await?;
        Ok(Self {
            group,
            node_id,
            cluster: cluster.clone(),
            endpoint_id: started.endpoint_id,
            cmd_tx: started.cmd_tx,
            role_rx: started.role_rx,
            commit_rx: started.commit_rx,
            commit_atomic: started.commit_atomic,
            log_floor_rx: started.log_floor_rx,
            log_floor_atomic: started.log_floor_atomic,
            reader: started.reader,
            task: Some(started.task),
            watch_task: Some(started.watch_task),
            writer_task: Some(started.writer_task),
            left: false,
        })
    }

    /// Name of the replication group.
    #[inline]
    pub fn group(&self) -> &str {
        &self.group
    }

    /// Local voter node id.
    #[inline]
    pub fn node_id(&self) -> u32 {
        self.node_id
    }

    /// Returns the replica's current [`ReplRole`] without cloning a watch receiver.
    #[inline]
    pub fn current_role(&self) -> ReplRole {
        *self.role_rx.borrow()
    }

    /// Returns the highest durably committed and applied log sequence number via a lock-free atomic load.
    #[inline]
    pub fn current_commit_index(&self) -> u64 {
        self.commit_atomic.load(Ordering::Acquire)
    }

    /// Returns the durable log floor via a lock-free atomic load: the WAL holds the entries after it, and a restart
    /// applies those again.
    #[inline]
    pub fn current_log_floor(&self) -> u64 {
        self.log_floor_atomic.load(Ordering::Acquire)
    }

    /// Returns `true` when this replica currently holds primary leadership.
    #[inline]
    pub fn is_primary(&self) -> bool {
        self.current_role().is_primary()
    }

    /// Returns the current consensus epoch observed by this replica.
    #[inline]
    pub fn current_epoch(&self) -> u64 {
        self.current_role().epoch()
    }

    /// Proposes `payload` under the caller's expected primary `epoch`, resolving once durably
    /// committed by a voter quorum and applied locally via [`ReplicatedApp::apply_committed`].
    pub async fn propose(&self, epoch: u64, payload: Bytes) -> Result<CommitReceipt, ReplError> {
        let (reply, rx) = oneshot::channel();
        self.cmd_tx.send(NodeCmd::Propose { epoch, payload, reply }).await.map_err(|_| ReplError::Closed)?;
        rx.await.map_err(|_| ReplError::Closed)?
    }

    /// Convenience helper that copies `payload` into [`Bytes`] and proposes it under `epoch`.
    pub async fn propose_slice(&self, epoch: u64, payload: &[u8]) -> Result<CommitReceipt, ReplError> {
        self.propose(epoch, Bytes::copy_from_slice(payload)).await
    }

    /// Proposes a contiguous batch of `payloads` under `epoch` in a single coordinator and WAL
    /// round-trip, returning their [`CommitReceipt`]s in submission order once committed and applied.
    pub async fn propose_batch(
        &self,
        epoch: u64,
        payloads: impl IntoIterator<Item = Bytes>,
    ) -> Result<Vec<CommitReceipt>, ReplError> {
        let payloads: Vec<Bytes> = payloads.into_iter().collect();
        if payloads.is_empty() {
            return Ok(Vec::new());
        }
        let (reply, rx) = oneshot::channel();
        self.cmd_tx.send(NodeCmd::ProposeBatch { epoch, payloads, reply }).await.map_err(|_| ReplError::Closed)?;
        rx.await.map_err(|_| ReplError::Closed)?
    }

    /// Watch receiver reporting the replica's current [`ReplRole`].
    pub fn role(&self) -> watch::Receiver<ReplRole> {
        self.role_rx.clone()
    }

    /// Watch receiver reporting the highest durably committed and applied log sequence number.
    pub fn commit_index(&self) -> watch::Receiver<u64> {
        self.commit_rx.clone()
    }

    /// Watch receiver reporting the durable log floor.
    pub fn log_floor(&self) -> watch::Receiver<u64> {
        self.log_floor_rx.clone()
    }

    /// Compacts this replica's log through `through_seq`, once the application has durably persisted its state through
    /// there: the entries up to it leave the WAL, and a restart applies only those after it. Works on a primary and a
    /// follower alike, each for its own log.
    ///
    /// Returns the durable floor, at least `through_seq`; at or below the floor it changes nothing.
    /// [`ReplError::NotApplied`] past the entries applied here. A follower that needs compacted entries is sent an
    /// `InstallSnapshot`, which [`ReplicatedApp::bootstrap_snapshot`] serves.
    pub async fn compact_log(&self, through_seq: u64) -> Result<u64, ReplError> {
        let (reply, rx) = oneshot::channel();
        self.cmd_tx.send(NodeCmd::CompactLog { through_seq, reply }).await.map_err(|_| ReplError::Closed)?;
        rx.await.map_err(|_| ReplError::Closed)?
    }

    /// Concurrent durable [`LogReader`] backed by this replica's WAL.
    pub fn log_reader(&self) -> LogReader {
        self.reader.clone()
    }

    /// Returns the current consensus-committed voter list observed by this replica.
    pub async fn voters(&self) -> Result<Vec<Voter>, ReplError> {
        let (reply, rx) = oneshot::channel();
        self.cmd_tx.send(NodeCmd::Voters { reply }).await.map_err(|_| ReplError::Closed)?;
        rx.await.map_err(|_| ReplError::Closed)
    }

    /// Performs a planned 1-RTT switchover to `target` (or the most caught-up reachable voter when `None`),
    /// returning the new primary's `node_id`.
    pub async fn switchover(&self, target: Option<u32>) -> Result<u32, ReplError> {
        let (reply, rx) = oneshot::channel();
        self.cmd_tx.send(NodeCmd::Switchover { target, reply }).await.map_err(|_| ReplError::Closed)?;
        rx.await.map_err(|_| ReplError::Closed)?
    }

    /// Catches up `new` as a non-voting learner and then atomically swaps `old` for `new` via
    /// lease compare-and-set.
    pub async fn replace_voter(&self, old: u32, new: Voter) -> Result<(), ReplError> {
        let (reply, rx) = oneshot::channel();
        self.cmd_tx.send(NodeCmd::ReplaceVoter { old, new, reply }).await.map_err(|_| ReplError::Closed)?;
        rx.await.map_err(|_| ReplError::Closed)?
    }

    /// Cleanly hands off leadership (if primary and another voter is reachable) and shuts down this replica,
    /// returning the successor primary's `node_id` if known.
    pub async fn leave(mut self) -> Result<Option<u32>, ReplError> {
        self.left = true;
        let (reply, rx) = oneshot::channel();
        let res = if self.cmd_tx.send(NodeCmd::Leave { reply }).await.is_ok() {
            rx.await.unwrap_or(Ok(None))
        } else {
            Ok(None)
        };
        self.cluster.unserve(self.endpoint_id);
        if let Some(t) = self.watch_task.take() {
            t.abort();
        }
        if let Some(t) = self.task.take() {
            let _ = t.await;
        }
        if let Some(t) = self.writer_task.take() {
            let _ = t.await;
        }
        res
    }
}

impl Drop for ReplGroup {
    fn drop(&mut self) {
        if !self.left {
            self.cluster.unserve(self.endpoint_id);
            if let Some(t) = self.watch_task.take() {
                t.abort();
            }
            if let Some(t) = self.task.take() {
                t.abort();
            }
            if let Some(t) = self.writer_task.take() {
                t.abort();
            }
        }
    }
}
