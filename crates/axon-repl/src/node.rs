mod handlers;

use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::Poll;
use std::time::Duration;

use axon::files::{Files, LogReader};
use axon_cluster::{
    Cluster, ClusterError, LeaseCasOutcome, LeaseClient, LeaseGuard, LeaseSnapshot, OwnershipError, Rejection,
    RemoteRef, Reply,
};
use axon_net::Lane;
use bytes::Bytes;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::Instant;

use crate::config::{CommitReceipt, ReplConfig, ReplError, ReplRole, ReplicatedApp, Voter, VoterConfig};
use crate::core::Core;
use crate::election::Stage1Outcome;
use crate::rpc::{PeerWireProtocol, PrimaryPublication, lease_key, peer_endpoint_name};
use crate::storage::{WalEntries, WalHandle, WalNotify, WalSyncFuture, open_wal};
use crate::wire::{
    ENTRY_BODY_HEADER, EntryKind, LogEntry, PeerRequest, PeerResponse, REPL_PROTOCOL, REPL_SCHEMA, decode_request,
    decode_voter_config,
};

const CMD_CHANNEL_CAP: usize = 4096;
const EVENT_CHANNEL_CAP: usize = 2048;
const MAX_PROPOSE_BATCH: usize = 1024;
/// The proposals of one WAL write stop at this many bytes where `max_batch_bytes` is less: a write is cut into
/// messages of `max_batch_bytes` for the peers afterwards, so small messages need not make small writes.
const MIN_WAL_BATCH_BYTES: usize = 512 << 10;
const MAX_EVENT_DRAIN: usize = 512;
const MAX_ENTRIES_PER_BATCH: usize = 1024;
const COLD_WAL_ENTRIES_PER_BATCH: usize = 128;
const ENTRY_RING_MAX_BYTES: usize = 8 << 20;
const ENTRY_RING_MAX_LEN: usize = 16_384;
/// Requests held while the lease is read again, to judge a claim this replica cannot yet: the rest go unanswered.
const MAX_PARKED: usize = 16;

pub(crate) enum NodeCmd {
    Propose { epoch: u64, payload: Bytes, reply: oneshot::Sender<Result<CommitReceipt, ReplError>> },
    ProposeBatch { epoch: u64, payloads: Vec<Bytes>, reply: oneshot::Sender<Result<Vec<CommitReceipt>, ReplError>> },
    Switchover { target: Option<u32>, reply: oneshot::Sender<Result<u32, ReplError>> },
    ReplaceVoter { old: u32, new: Voter, reply: oneshot::Sender<Result<(), ReplError>> },
    Leave { reply: oneshot::Sender<Result<Option<u32>, ReplError>> },
    Voters { reply: oneshot::Sender<Vec<Voter>> },
    CompactLog { through_seq: u64, reply: oneshot::Sender<Result<u64, ReplError>> },
}

/// Raises a published value to `v`, the atomic before the watch, so a woken watcher reads it; returns the new value.
fn raise(atomic: &AtomicU64, tx: &watch::Sender<u64>, v: u64) -> u64 {
    let v = atomic.fetch_max(v, Ordering::AcqRel).max(v);
    tx.send_if_modified(|cur| {
        let raised = *cur < v;
        if raised {
            *cur = v;
        }
        raised
    });
    v
}

/// Who waits for a log floor to be durable.
pub(crate) enum FloorReply {
    Caller(oneshot::Sender<Result<u64, ReplError>>),
    /// A primary's `InstallSnapshot`, answered with the floor.
    Peer(Option<Reply>),
}

/// What the coordinator hears: `Rpc` carries the node id its session authenticated, and `LeaseRead` a quorum read of
/// the lease that [`Coordinator::park`] asked for.
pub(crate) enum InternalEvent {
    Rpc { from: String, req: PeerRequest, reply: Option<Reply> },
    LeaseChanged(LeaseSnapshot),
    LeaseRead(Result<LeaseSnapshot, OwnershipError>),
    ElectionStage1 { attempt: u64, outcome: Stage1Outcome },
    VotesCollected { epoch: u64, won: bool },
    PrimaryWalDurable { epoch: u64, up_to_seq: u64 },
    FollowerWalDurable { epoch: u64, match_seq: u64, leader_commit: u64 },
    TransferSent { result: Result<(), String> },
    VoterCasDone { epoch: u64, next_voters: VoterConfig, old_id: u32, result: Result<LeaseCasOutcome, OwnershipError> },
    FloorDurable { floor: u64, result: Result<(), ReplError>, reply: FloorReply },
}

enum ProposalReply {
    Single(oneshot::Sender<Result<CommitReceipt, ReplError>>),
    Batch { start_seq: u64, count: usize, reply: oneshot::Sender<Result<Vec<CommitReceipt>, ReplError>> },
}

impl ProposalReply {
    fn send_err(self, err: ReplError) {
        match self {
            Self::Single(tx) => {
                let _ = tx.send(Err(err));
            }
            Self::Batch { reply, .. } => {
                let _ = reply.send(Err(err));
            }
        }
    }
}

struct PendingProposal {
    epoch: u64,
    reply: ProposalReply,
}

enum SwitchoverStage {
    CatchingUp,
    Transferring,
}

struct PendingSwitchover {
    from_epoch: u64,
    target: Voter,
    target_seq: u64,
    stage: SwitchoverStage,
    deadline: Instant,
    reply: oneshot::Sender<Result<u32, ReplError>>,
}

enum ReplaceStage {
    CatchingUp,
    CommittingCas,
}

struct PendingReplace {
    old_id: u32,
    new_voter: Voter,
    catchup_target: u64,
    stage: ReplaceStage,
    deadline: Instant,
    reply: oneshot::Sender<Result<(), ReplError>>,
}

type PeerRpcOutcome = (Option<RemoteRef<PeerWireProtocol>>, Result<PeerResponse, ClusterError>);

struct PendingPeerRpc {
    peer_id: u32,
    peer_name: Arc<str>,
    req_id: u64,
    fut: Pin<Box<dyn Future<Output = PeerRpcOutcome> + Send>>,
}

/// Bounded O(1)-indexed contiguous cache of recent log entries avoiding BTreeMap node allocations
/// and redundant WAL reads during steady-state replication and catch-up.
struct EntryRing {
    base_seq: u64,
    entries: VecDeque<LogEntry>,
    total_bytes: usize,
}

impl EntryRing {
    fn new() -> Self {
        Self { base_seq: 1, entries: VecDeque::new(), total_bytes: 0 }
    }

    fn clear(&mut self) {
        self.entries.clear();
        self.total_bytes = 0;
        self.base_seq = 1;
    }

    #[inline]
    fn end_seq(&self) -> u64 {
        if self.entries.is_empty() { 0 } else { self.base_seq + self.entries.len() as u64 - 1 }
    }

    fn push(&mut self, entry: LogEntry) {
        let seq = entry.seq;
        let len = entry.payload.len();
        if self.entries.is_empty() {
            self.base_seq = seq;
            self.total_bytes = len;
            self.entries.push_back(entry);
            return;
        }
        let next = self.base_seq + self.entries.len() as u64;
        if seq == next {
            self.total_bytes += len;
            self.entries.push_back(entry);
        } else if seq >= self.base_seq && seq < next {
            let idx = (seq - self.base_seq) as usize;
            self.total_bytes = self.total_bytes.saturating_sub(self.entries[idx].payload.len()) + len;
            self.entries[idx] = entry;
        } else {
            self.entries.clear();
            self.base_seq = seq;
            self.total_bytes = len;
            self.entries.push_back(entry);
        }
    }

    #[inline]
    fn get(&self, seq: u64) -> Option<&LogEntry> {
        if self.entries.is_empty() || seq < self.base_seq {
            return None;
        }
        self.entries.get((seq - self.base_seq) as usize)
    }

    #[inline]
    fn has_range(&self, start_seq: u64, end_seq: u64) -> bool {
        !self.entries.is_empty() && start_seq >= self.base_seq && end_seq <= self.end_seq()
    }

    fn range_iter(&self, start_seq: u64, end_seq: u64) -> std::collections::vec_deque::Iter<'_, LogEntry> {
        let start_idx = (start_seq - self.base_seq) as usize;
        let count = (end_seq - start_seq + 1) as usize;
        self.entries.range(start_idx..start_idx + count)
    }

    /// Computes how many contiguous entries from `start_seq..=max_seq` are cached in the ring
    /// and fit within `max_batch_bytes` on the wire (including the 49-byte append header).
    fn batch_count_and_bytes(
        &self,
        start_seq: u64,
        max_seq: u64,
        max_entries: usize,
        max_batch_bytes: usize,
    ) -> Option<(usize, usize)> {
        if self.entries.is_empty() || start_seq < self.base_seq || start_seq > self.end_seq() || start_seq > max_seq {
            return None;
        }
        let start_idx = (start_seq - self.base_seq) as usize;
        let available = (self.end_seq().min(max_seq) - start_seq + 1) as usize;
        let limit = available.min(max_entries.max(1));
        let budget = max_batch_bytes.saturating_sub(49);
        let mut count = 0usize;
        let mut wire_bytes = 0usize;
        for entry in self.entries.range(start_idx..start_idx + limit) {
            let entry_wire = 21 + entry.payload.len();
            if count > 0 && wire_bytes + entry_wire > budget {
                break;
            }
            wire_bytes += entry_wire;
            count += 1;
        }
        (count > 0).then_some((count, wire_bytes))
    }

    fn truncate_after(&mut self, keep_seq: u64) {
        if self.entries.is_empty() {
            return;
        }
        if keep_seq < self.base_seq {
            self.clear();
            return;
        }
        let keep_len = (keep_seq - self.base_seq + 1) as usize;
        while self.entries.len() > keep_len {
            if let Some(e) = self.entries.pop_back() {
                self.total_bytes = self.total_bytes.saturating_sub(e.payload.len());
            }
        }
    }

    fn trim_up_to(&mut self, drop_through_seq: u64) {
        while let Some(front) = self.entries.front() {
            if front.seq > drop_through_seq {
                break;
            }
            let e = self.entries.pop_front().expect("checked");
            self.total_bytes = self.total_bytes.saturating_sub(e.payload.len());
            self.base_seq += 1;
        }
    }

    fn enforce_budget(&mut self, applied_index: u64) {
        while (self.entries.len() > ENTRY_RING_MAX_LEN || self.total_bytes > ENTRY_RING_MAX_BYTES)
            && let Some(front) = self.entries.front()
        {
            if front.seq > applied_index && self.total_bytes <= ENTRY_RING_MAX_BYTES * 2 {
                break;
            }
            let e = self.entries.pop_front().expect("checked");
            self.total_bytes = self.total_bytes.saturating_sub(e.payload.len());
            self.base_seq += 1;
        }
    }
}

pub(crate) struct StartedNode {
    pub cmd_tx: mpsc::Sender<NodeCmd>,
    pub role_rx: watch::Receiver<ReplRole>,
    pub commit_rx: watch::Receiver<u64>,
    pub commit_atomic: Arc<AtomicU64>,
    pub log_floor_rx: watch::Receiver<u64>,
    pub log_floor_atomic: Arc<AtomicU64>,
    pub reader: LogReader,
    pub endpoint_id: u64,
    pub task: tokio::task::JoinHandle<()>,
    pub watch_task: tokio::task::JoinHandle<()>,
    pub writer_task: tokio::task::JoinHandle<()>,
}

pub(crate) async fn start_node<A: ReplicatedApp>(
    cluster: &Cluster,
    leases: &LeaseClient,
    files: Arc<dyn Files>,
    cfg: ReplConfig,
    app: A,
) -> Result<StartedNode, ReplError> {
    cfg.validate()?;

    let (cmd_tx, cmd_rx) = mpsc::channel(CMD_CHANNEL_CAP);
    let (evt_tx, evt_rx) = mpsc::channel(EVENT_CHANNEL_CAP);
    let current_epoch_atomic = Arc::new(AtomicU64::new(0));

    let recovered = open_wal(files, &cfg, evt_tx.clone(), current_epoch_atomic.clone()).await?;
    let reader = recovered.handle.reader();

    let mut initial_vc = match &cfg.initial_voters {
        Some(list) => VoterConfig::normalized(0, list.clone()),
        None => VoterConfig::default(),
    };

    let lkey = lease_key(&cfg.group);
    let lease = leases.get(&lkey).await.ok();
    if let Some(vc) = lease.as_ref().and_then(|snap| snap.value.clone()).and_then(decode_voter_config) {
        initial_vc = vc;
    }

    let mut core = Core::new(
        cfg.node_id,
        cfg.incarnation,
        cfg.max_in_flight,
        recovered.hard_state,
        initial_vc,
        recovered.entry_epochs,
    );
    // An epoch stored before epochs were bounded by the lease gives way to the lease held now.
    if let Some(snap) = &lease
        && let Some(hard) = core.lease_read(snap.holder.as_deref(), snap.epoch)
    {
        let _ = recovered.handle.enqueue_notify(Some(hard), None, WalEntries::Empty, WalNotify::None);
    }
    current_epoch_atomic.store(core.current_epoch(), Ordering::Release);

    let (role_tx, role_rx) = watch::channel(core.role());
    let (commit_tx, commit_rx) = watch::channel(core.commit_index());
    let (log_floor_tx, log_floor_rx) = watch::channel(core.log_floor());
    let log_floor_atomic = Arc::new(AtomicU64::new(core.log_floor()));

    let rpc_tx = evt_tx.clone();
    let endpoint_name = peer_endpoint_name(&cfg.group);
    let peer_endpoint: Arc<str> = Arc::from(endpoint_name.as_str());
    let endpoint_id = cluster
        .endpoint(&endpoint_name, REPL_PROTOCOL, REPL_SCHEMA)
        .protocol_name("axon-repl")
        .serve(move |peer, body, reply| {
            let Some(req) = decode_request(body) else {
                return Err(Rejection::InvalidMessage);
            };
            let from = peer.node_id.clone();
            rpc_tx.try_send(InternalEvent::Rpc { from, req, reply }).map_err(|_| Rejection::Full)
        })
        .map_err(|e| ReplError::Cluster(format!("serve {endpoint_name}: {e}")))?;

    let mut lease_watch = leases.watch(&lkey);
    let watch_tx = evt_tx.clone();
    let watch_task = tokio::spawn(async move {
        loop {
            match lease_watch.changed().await {
                Ok(snap) => {
                    if watch_tx.send(InternalEvent::LeaseChanged(snap)).await.is_err() {
                        break;
                    }
                }
                Err(_) => {
                    if watch_tx.is_closed() {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
        }
    });

    let max_batch_bytes = cfg.max_batch_bytes.min(cluster.max_frame(Lane::Live).saturating_sub(256).max(1024));
    let rpc_timeout = cfg.election_silence.max(Duration::from_millis(400));
    let commit_atomic = Arc::new(AtomicU64::new(core.commit_index()));
    let coordinator = Coordinator {
        cfg,
        cluster: cluster.clone(),
        leases: leases.clone(),
        wal: recovered.handle,
        core,
        app,
        role_tx,
        commit_tx,
        commit_atomic: commit_atomic.clone(),
        log_floor_tx,
        log_floor_atomic: log_floor_atomic.clone(),
        current_epoch_atomic,
        evt_tx,
        peer_endpoint,
        max_batch_bytes,
        rpc_timeout,
        peer_names: Vec::new(),
        peer_refs: Vec::new(),
        in_flight_rpcs: Vec::new(),
        lease_guard: None,
        primary_pub: None,
        liveness: Arc::new(AtomicU64::new(1)),
        entry_ring: EntryRing::new(),
        parked: Vec::new(),
        lease_read_out: false,
        pending_proposals: VecDeque::new(),
        pending_switchover: None,
        pending_replace: None,
        pending_leave: None,
        active_election: 0,
        election_in_flight: false,
        election_directed: false,
        election_attempts: 0,
        last_primary_contact: Instant::now(),
        election_deadline: Instant::now(),
        stopping: false,
    };

    let task = tokio::spawn(coordinator.run(cmd_rx, evt_rx));

    Ok(StartedNode {
        cmd_tx,
        role_rx,
        commit_rx,
        commit_atomic,
        log_floor_rx,
        log_floor_atomic,
        reader,
        endpoint_id,
        task,
        watch_task,
        writer_task: recovered.writer_task,
    })
}

type ReadyPeerRpc = (u32, Arc<str>, u64, Option<RemoteRef<PeerWireProtocol>>, Result<PeerResponse, ClusterError>);

async fn wait_ready_peer_rpcs(rpcs: &mut Vec<PendingPeerRpc>, ready: &mut Vec<ReadyPeerRpc>) {
    std::future::poll_fn(|cx| {
        let mut i = 0;
        while i < rpcs.len() {
            if let Poll::Ready((resolved, res)) = rpcs[i].fut.as_mut().poll(cx) {
                let done = rpcs.swap_remove(i);
                ready.push((done.peer_id, done.peer_name, done.req_id, resolved, res));
            } else {
                i += 1;
            }
        }
        if ready.is_empty() { Poll::Pending } else { Poll::Ready(()) }
    })
    .await
}

struct Coordinator<A: ReplicatedApp> {
    cfg: ReplConfig,
    cluster: Cluster,
    leases: LeaseClient,
    wal: WalHandle,
    core: Core,
    app: A,
    role_tx: watch::Sender<ReplRole>,
    commit_tx: watch::Sender<u64>,
    commit_atomic: Arc<AtomicU64>,
    log_floor_tx: watch::Sender<u64>,
    /// The log floor durable in the WAL; the core's may be ahead while its write is out.
    log_floor_atomic: Arc<AtomicU64>,
    current_epoch_atomic: Arc<AtomicU64>,
    evt_tx: mpsc::Sender<InternalEvent>,
    peer_endpoint: Arc<str>,
    max_batch_bytes: usize,
    rpc_timeout: Duration,
    peer_names: Vec<(u32, Arc<str>)>,
    peer_refs: Vec<(u32, Arc<str>, RemoteRef<PeerWireProtocol>)>,
    in_flight_rpcs: Vec<PendingPeerRpc>,
    lease_guard: Option<Arc<LeaseGuard>>,
    primary_pub: Option<PrimaryPublication>,
    liveness: Arc<AtomicU64>,
    entry_ring: EntryRing,
    /// Requests waiting for a quorum read of the lease, and whether one is out.
    parked: Vec<(String, PeerRequest, Option<Reply>)>,
    lease_read_out: bool,
    pending_proposals: VecDeque<(u64, PendingProposal)>,
    pending_switchover: Option<PendingSwitchover>,
    pending_replace: Option<PendingReplace>,
    pending_leave: Option<oneshot::Sender<Result<Option<u32>, ReplError>>>,
    active_election: u64,
    election_in_flight: bool,
    election_directed: bool,
    election_attempts: u64,
    last_primary_contact: Instant,
    election_deadline: Instant,
    stopping: bool,
}

impl<A: ReplicatedApp> Coordinator<A> {
    #[inline]
    fn sync_epoch_atomic(&self) {
        self.current_epoch_atomic.store(self.core.current_epoch(), Ordering::Release);
    }

    fn cached_peer_name(&mut self, peer_id: u32, raw_name: &str) -> Arc<str> {
        if let Some((_, cached)) = self.peer_names.iter().find(|(id, name)| *id == peer_id && name.as_ref() == raw_name)
        {
            return cached.clone();
        }
        let arc: Arc<str> = Arc::from(raw_name);
        if let Some(entry) = self.peer_names.iter_mut().find(|(id, _)| *id == peer_id) {
            entry.1 = arc.clone();
        } else {
            self.peer_names.push((peer_id, arc.clone()));
        }
        arc
    }

    fn stagger_delay(&self, base: Duration) -> Duration {
        let mut h = u64::from(self.cfg.node_id).wrapping_mul(0x9e37_79b9_7f4a_7c15)
            ^ self.cfg.incarnation.wrapping_mul(0xbf58_476d_1ce4_e5b9)
            ^ self.core.current_epoch().wrapping_mul(0x94d0_49bb_1331_11eb)
            ^ self.election_attempts.wrapping_mul(0x517c_c1b7_2722_0a95);
        h ^= h >> 30;
        let span_ms = (base.as_millis() as u64 / 2).clamp(25, 300);
        base + Duration::from_millis(h % span_ms)
    }

    fn reset_election_deadline(&mut self) {
        self.election_deadline = Instant::now() + self.stagger_delay(self.cfg.election_silence);
    }

    fn publish_role(&self) {
        let _ = self.role_tx.send_if_modified(|cur| {
            let next = self.core.role();
            if *cur != next {
                *cur = next;
                true
            } else {
                false
            }
        });
    }

    fn clear_primary_resources(&mut self, fail_err: ReplError) {
        self.in_flight_rpcs.clear();
        if let Some(pub_ref) = self.primary_pub.take() {
            pub_ref.unpublish();
        }
        if let Some(guard) = self.lease_guard.take() {
            tokio::spawn(async move {
                if let Ok(owned) = Arc::try_unwrap(guard) {
                    let _ = owned.release().await;
                }
            });
        }
        while let Some((_, p)) = self.pending_proposals.pop_front() {
            p.reply.send_err(fail_err.clone());
        }
        if let Some(rep) = self.pending_replace.take() {
            let _ = rep.reply.send(Err(fail_err));
        }
        self.entry_ring.trim_up_to(self.core.applied_index());
    }

    fn trim_entry_ring(&mut self) {
        let applied = self.core.applied_index();
        if self.core.role().is_primary() {
            let safe_drop = applied.min(self.core.min_peer_match_seq());
            self.entry_ring.trim_up_to(safe_drop);
            self.entry_ring.enforce_budget(applied);
        } else {
            self.entry_ring.trim_up_to(applied);
        }
    }

    async fn apply_newly_committed(&mut self) {
        let commit = self.core.commit_index();
        let applied = self.core.applied_index();
        if commit <= applied {
            return;
        }
        let mut next_seq = applied + 1;
        if self.entry_ring.has_range(next_seq, commit) {
            for entry in self.entry_ring.range_iter(next_seq, commit) {
                if entry.kind == EntryKind::Data {
                    self.app.apply_committed(entry.epoch, entry.seq, &entry.payload);
                }
            }
            self.core.set_applied_index(commit);
            next_seq = commit + 1;
        }
        while next_seq <= commit {
            if let Some(entry) = self.entry_ring.get(next_seq) {
                if entry.kind == EntryKind::Data {
                    self.app.apply_committed(entry.epoch, entry.seq, &entry.payload);
                }
                self.core.set_applied_index(next_seq);
                next_seq += 1;
            } else {
                match self.wal.read_entries(next_seq, commit, 4 << 20).await {
                    Ok(entries) if !entries.is_empty() => {
                        for entry in entries {
                            if entry.seq < next_seq || entry.seq > commit {
                                continue;
                            }
                            if entry.kind == EntryKind::Data {
                                self.app.apply_committed(entry.epoch, entry.seq, &entry.payload);
                            }
                            self.core.set_applied_index(entry.seq);
                            next_seq = entry.seq + 1;
                        }
                    }
                    _ => break,
                }
            }
        }
        let final_applied = self.publish_applied();

        while let Some(&(seq, _)) = self.pending_proposals.front() {
            if seq > final_applied {
                break;
            }
            let (_, prop) = self.pending_proposals.pop_front().expect("checked");
            if self.core.epoch_at(seq) == Some(prop.epoch) {
                match prop.reply {
                    ProposalReply::Single(tx) => {
                        let _ = tx.send(Ok(CommitReceipt { epoch: prop.epoch, seq }));
                    }
                    ProposalReply::Batch { start_seq, count, reply } => {
                        let mut receipts = Vec::with_capacity(count);
                        for s in start_seq..start_seq + count as u64 {
                            receipts.push(CommitReceipt { epoch: prop.epoch, seq: s });
                        }
                        let _ = reply.send(Ok(receipts));
                    }
                }
            } else {
                prop.reply.send_err(ReplError::Fenced);
            }
        }

        self.trim_entry_ring();
    }

    /// Publishes the applied index as the commit index, and returns it.
    fn publish_applied(&self) -> u64 {
        raise(&self.commit_atomic, &self.commit_tx, self.core.applied_index())
    }

    /// Compacts the log through `through_seq`, answering once the new floor is durable.
    async fn compact_log(&mut self, through_seq: u64, reply: oneshot::Sender<Result<u64, ReplError>>) {
        self.apply_newly_committed().await;
        let durable = self.log_floor_atomic.load(Ordering::Acquire);
        if through_seq <= durable {
            let _ = reply.send(Ok(durable));
            return;
        }
        let mut permits = match self.wal.reserve(1) {
            Ok(permits) => permits,
            Err(err) => {
                let _ = reply.send(Err(err));
                return;
            }
        };
        let hard = match self.core.compact_to(through_seq) {
            Ok(Some(hard)) => hard,
            // At or below a floor whose write failed or is still out: write it again.
            Ok(None) => self.core.hard_state(),
            Err(err) => {
                let _ = reply.send(Err(err));
                return;
            }
        };
        let sync = permits.floor(hard);
        self.entry_ring.trim_up_to(hard.snapshot_seq);
        self.await_floor(sync, hard.snapshot_seq, FloorReply::Caller(reply));
    }

    /// Hands the floor's write to a task that reports it as [`InternalEvent::FloorDurable`]: the coordinator does not
    /// wait on the WAL writer, which may be waiting on the coordinator's event queue.
    fn await_floor(&self, sync: WalSyncFuture, floor: u64, reply: FloorReply) {
        let evt_tx = self.evt_tx.clone();
        tokio::spawn(async move {
            let result = sync.wait_durable().await.map(drop);
            let _ = evt_tx.send(InternalEvent::FloorDurable { floor, result, reply }).await;
        });
    }

    async fn run(mut self, mut cmd_rx: mpsc::Receiver<NodeCmd>, mut evt_rx: mpsc::Receiver<InternalEvent>) {
        let initial_delay = if self.core.voters().voters.len() <= 1 {
            Duration::from_millis(20)
        } else {
            Duration::from_millis(40 + u64::from(self.cfg.node_id % 7) * 45)
        };
        self.election_deadline = Instant::now() + initial_delay;
        let mut election_sleep_at = self.election_deadline;
        let election_sleep = tokio::time::sleep_until(election_sleep_at);
        tokio::pin!(election_sleep);

        let mut heartbeat_interval = tokio::time::interval(self.cfg.heartbeat);
        heartbeat_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        let mut ready_rpcs: Vec<ReadyPeerRpc> = Vec::with_capacity(32);

        enum LoopAction {
            LeaseLost,
            PeerRpcsReady,
            Evt(Option<InternalEvent>),
            Cmd(Option<NodeCmd>),
            Tick,
            Election,
        }

        while !self.stopping {
            let waiting_election = matches!(self.core.role(), ReplRole::Follower { .. })
                && !self.election_in_flight
                && self.core.is_voter(self.cfg.node_id);

            if waiting_election && self.election_deadline != election_sleep_at {
                election_sleep.as_mut().reset(self.election_deadline);
                election_sleep_at = self.election_deadline;
            }

            let action = {
                let lease_guard = self.lease_guard.as_ref();
                let has_rpcs = !self.in_flight_rpcs.is_empty();
                tokio::select! {
                    biased;

                    () = async {
                        match lease_guard {
                            Some(g) => g.lost().await,
                            None => std::future::pending().await,
                        }
                    }, if lease_guard.is_some() => LoopAction::LeaseLost,

                    () = wait_ready_peer_rpcs(&mut self.in_flight_rpcs, &mut ready_rpcs), if has_rpcs => {
                        LoopAction::PeerRpcsReady
                    }

                    maybe_evt = evt_rx.recv() => LoopAction::Evt(maybe_evt),

                    maybe_cmd = cmd_rx.recv() => LoopAction::Cmd(maybe_cmd),

                    _ = heartbeat_interval.tick() => LoopAction::Tick,

                    () = &mut election_sleep, if waiting_election => LoopAction::Election,
                }
            };

            match action {
                LoopAction::LeaseLost => self.handle_lease_lost(),
                LoopAction::PeerRpcsReady => {
                    self.handle_ready_peer_rpcs(&mut ready_rpcs).await;
                }
                LoopAction::Evt(Some(first)) => {
                    self.handle_event_batch(first, &mut evt_rx).await;
                }
                LoopAction::Evt(None) => break,
                LoopAction::Cmd(Some(first)) => {
                    self.handle_cmd_batch(first, &mut cmd_rx).await;
                }
                LoopAction::Cmd(None) => {
                    self.shutdown_cleanup();
                    break;
                }
                LoopAction::Tick => self.handle_tick().await,
                LoopAction::Election => self.start_election(false),
            }
        }
    }

    fn shutdown_cleanup(&mut self) {
        self.stopping = true;
        self.clear_primary_resources(ReplError::Closed);
        if let Some(sw) = self.pending_switchover.take() {
            let _ = sw.reply.send(Err(ReplError::Closed));
        }
        if let Some(lv) = self.pending_leave.take() {
            let _ = lv.send(Ok(None));
        }
    }

    fn handle_lease_lost(&mut self) {
        if self.lease_guard.is_none() {
            return;
        }
        self.clear_primary_resources(ReplError::Fenced);
        let _ = self.core.step_down(None, None);
        self.sync_epoch_atomic();
        self.publish_role();
        self.reset_election_deadline();
    }

    async fn handle_tick(&mut self) {
        if !self.wal.is_failing() {
            self.liveness.fetch_add(1, Ordering::Relaxed);
        }

        if self.core.role().is_primary() {
            if self.lease_guard.as_ref().is_none_or(|g| !g.is_valid()) {
                self.handle_lease_lost();
                return;
            }
            self.drive_all_peers(true);
        }

        let now = Instant::now();
        if let Some(sw) = &self.pending_switchover
            && now >= sw.deadline
        {
            if let Some(sw) = self.pending_switchover.take() {
                let _ = sw.reply.send(Err(ReplError::QuorumUnavailable));
            }
            if let Some(lv) = self.pending_leave.take() {
                self.shutdown_cleanup();
                let _ = lv.send(Ok(None));
                return;
            }
        }
        if let Some(rep) = &self.pending_replace
            && now >= rep.deadline
            && let Some(rep) = self.pending_replace.take()
        {
            self.core.remove_learner(rep.new_voter.node_id);
            let _ = rep.reply.send(Err(ReplError::QuorumUnavailable));
        }
        self.maybe_progress_switchover();
        self.maybe_progress_replace();
    }

    fn check_propose_ready(&mut self) -> Result<(), ReplError> {
        if let Some(sw) = &self.pending_switchover {
            return Err(ReplError::NotPrimary { hint: Some(sw.target.node_id) });
        }
        if self.core.role().is_primary() && self.lease_guard.as_ref().is_none_or(|g| !g.is_valid()) {
            self.handle_lease_lost();
            return Err(ReplError::Fenced);
        }
        Ok(())
    }

    /// Refuses a payload larger than a WAL record takes, which the log would refuse and leave a gap.
    fn check_payload(&self, len: usize) -> Result<(), ReplError> {
        let max = self.wal.max_payload();
        if len > max {
            return Err(ReplError::Storage(format!("payload of {len} bytes over the WAL's largest, {max}")));
        }
        Ok(())
    }

    fn flush_propose_wal(
        &mut self,
        batch_epoch: u64,
        batch_start_seq: u64,
        batch_last_seq: u64,
        batch_wire_bytes: usize,
        pending_count: &mut usize,
    ) {
        if batch_last_seq < batch_start_seq || batch_start_seq == 0 {
            return;
        }
        let added = *pending_count;
        *pending_count = 0;
        let entry_count = (batch_last_seq - batch_start_seq + 1) as usize;
        // Refused here, not by the log: no peer has the entries yet, so they can still go.
        let enqueued = if self.wal.has_room(entry_count, batch_wire_bytes) {
            let mut entries = Vec::with_capacity(entry_count);
            for entry in self.entry_ring.range_iter(batch_start_seq, batch_last_seq) {
                entries.push(entry.clone());
            }
            self.wal.enqueue_notify(
                None,
                None,
                WalEntries::Entries(entries),
                WalNotify::Primary { epoch: batch_epoch, seq: batch_last_seq },
            )
        } else {
            Err(ReplError::Storage(format!("WAL over wal_max_bytes ({}): compact the log", self.cfg.wal_max_bytes)))
        };
        match enqueued {
            Ok(()) => {
                // Replicate to followers in parallel with local WAL durability.
                self.drive_all_peers(false);
            }
            Err(err) => {
                self.core.rollback_unpersisted(batch_start_seq - 1);
                self.entry_ring.truncate_after(batch_start_seq - 1);
                for _ in 0..added {
                    if let Some((_, p)) = self.pending_proposals.pop_back() {
                        p.reply.send_err(err.clone());
                    }
                }
            }
        }
    }

    async fn handle_cmd_batch(&mut self, first: NodeCmd, cmd_rx: &mut mpsc::Receiver<NodeCmd>) {
        let mut batch_epoch: u64 = 0;
        let mut batch_start_seq: u64 = 0;
        let mut batch_last_seq: u64 = 0;
        let mut batch_wire_bytes: usize = 0;
        let mut batch_entries: usize = 0;
        let mut pending_added: usize = 0;

        let mut next_cmd = Some(first);
        let mut drained = 0usize;
        let wal_batch_bytes = self.max_batch_bytes.max(MIN_WAL_BATCH_BYTES);

        while let Some(cmd) = next_cmd {
            match cmd {
                NodeCmd::Propose { epoch, payload, reply } => {
                    if batch_entries > 0 && epoch != batch_epoch {
                        self.flush_propose_wal(
                            batch_epoch,
                            batch_start_seq,
                            batch_last_seq,
                            batch_wire_bytes,
                            &mut pending_added,
                        );
                        batch_entries = 0;
                        batch_start_seq = 0;
                        batch_last_seq = 0;
                        batch_wire_bytes = 0;
                    }
                    if let Err(err) = self.check_propose_ready().and_then(|()| self.check_payload(payload.len())) {
                        let _ = reply.send(Err(err));
                    } else {
                        match self.core.propose_local(epoch, payload) {
                            Ok(entry) => {
                                let seq = entry.seq;
                                let rec_len = ENTRY_BODY_HEADER + entry.payload.len();
                                // Store solely in EntryRing (no Bytes::clone promotion).
                                self.entry_ring.push(entry);
                                if batch_entries == 0 {
                                    batch_epoch = epoch;
                                    batch_start_seq = seq;
                                }
                                batch_last_seq = seq;
                                batch_wire_bytes += rec_len;
                                batch_entries += 1;
                                self.pending_proposals
                                    .push_back((seq, PendingProposal { epoch, reply: ProposalReply::Single(reply) }));
                                pending_added += 1;
                            }
                            Err(err) => {
                                let _ = reply.send(Err(err));
                            }
                        }
                    }
                }
                NodeCmd::ProposeBatch { epoch, payloads, reply } => {
                    if payloads.is_empty() {
                        let _ = reply.send(Ok(Vec::new()));
                    } else {
                        if batch_entries > 0 && epoch != batch_epoch {
                            self.flush_propose_wal(
                                batch_epoch,
                                batch_start_seq,
                                batch_last_seq,
                                batch_wire_bytes,
                                &mut pending_added,
                            );
                            batch_entries = 0;
                            batch_start_seq = 0;
                            batch_last_seq = 0;
                            batch_wire_bytes = 0;
                        }
                        let ready = self
                            .check_propose_ready()
                            .and_then(|()| payloads.iter().try_for_each(|payload| self.check_payload(payload.len())));
                        if let Err(err) = ready {
                            let _ = reply.send(Err(err));
                        } else {
                            let count = payloads.len();
                            let mut start_seq = 0u64;
                            let mut end_seq = 0u64;
                            let mut failed: Option<ReplError> = None;
                            for (i, payload) in payloads.into_iter().enumerate() {
                                match self.core.propose_local(epoch, payload) {
                                    Ok(entry) => {
                                        if i == 0 {
                                            start_seq = entry.seq;
                                        }
                                        end_seq = entry.seq;
                                        let rec_len = ENTRY_BODY_HEADER + entry.payload.len();
                                        self.entry_ring.push(entry);
                                        if batch_entries == 0 {
                                            batch_epoch = epoch;
                                            batch_start_seq = start_seq;
                                        }
                                        batch_last_seq = end_seq;
                                        batch_wire_bytes += rec_len;
                                        batch_entries += 1;
                                    }
                                    Err(err) => {
                                        failed = Some(err);
                                        break;
                                    }
                                }
                            }
                            if let Some(err) = failed {
                                let _ = reply.send(Err(err));
                            } else {
                                self.pending_proposals.push_back((
                                    end_seq,
                                    PendingProposal { epoch, reply: ProposalReply::Batch { start_seq, count, reply } },
                                ));
                                pending_added += 1;
                            }
                        }
                    }
                }
                other => {
                    if batch_entries > 0 {
                        self.flush_propose_wal(
                            batch_epoch,
                            batch_start_seq,
                            batch_last_seq,
                            batch_wire_bytes,
                            &mut pending_added,
                        );
                        batch_entries = 0;
                        batch_start_seq = 0;
                        batch_last_seq = 0;
                        batch_wire_bytes = 0;
                    }
                    self.handle_non_propose_cmd(other).await;
                    if self.stopping {
                        return;
                    }
                    break;
                }
            }

            drained += 1;
            if drained >= MAX_PROPOSE_BATCH || batch_entries >= MAX_PROPOSE_BATCH || batch_wire_bytes >= wal_batch_bytes
            {
                break;
            }
            next_cmd = cmd_rx.try_recv().ok();
        }

        if batch_entries > 0 {
            self.flush_propose_wal(batch_epoch, batch_start_seq, batch_last_seq, batch_wire_bytes, &mut pending_added);
        }
    }

    async fn handle_non_propose_cmd(&mut self, cmd: NodeCmd) {
        match cmd {
            NodeCmd::Switchover { target, reply } => self.begin_switchover(target, reply),
            NodeCmd::ReplaceVoter { old, new, reply } => self.begin_replace_voter(old, new, reply),
            NodeCmd::Leave { reply } => {
                if self.core.role().is_primary() {
                    match self.core.pick_switchover_target(None) {
                        Ok(target) => {
                            let (sw_tx, _sw_rx) = oneshot::channel();
                            self.begin_switchover(Some(target.node_id), sw_tx);
                            if self.pending_switchover.is_some() {
                                self.pending_leave = Some(reply);
                            } else {
                                self.shutdown_cleanup();
                                let _ = reply.send(Ok(None));
                            }
                        }
                        Err(_) => {
                            self.shutdown_cleanup();
                            let _ = reply.send(Ok(None));
                        }
                    }
                } else {
                    let hint = self.core.role().primary_hint();
                    self.shutdown_cleanup();
                    let _ = reply.send(Ok(hint));
                }
            }
            NodeCmd::Voters { reply } => {
                let _ = reply.send(self.core.voters().voters.clone());
            }
            NodeCmd::CompactLog { through_seq, reply } => self.compact_log(through_seq, reply).await,
            NodeCmd::Propose { .. } | NodeCmd::ProposeBatch { .. } => unreachable!(),
        }
    }
}
