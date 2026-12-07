mod handlers;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use axon::files::{Files, LogReader};
use axon_cluster::{
    Cluster, ClusterError, LeaseCasOutcome, LeaseClient, LeaseGuard, LeaseSnapshot, OwnershipError, Rejection, Reply,
};
use bytes::Bytes;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::Instant;

use crate::config::{CommitReceipt, ReplConfig, ReplError, ReplRole, ReplicatedApp, Voter, VoterConfig};
use crate::core::Core;
use crate::election::Stage1Outcome;
use crate::rpc::{PrimaryPublication, lease_key, peer_endpoint_name};
use crate::storage::{WalHandle, open_wal};
use crate::wire::{
    EntryKind, LogEntry, PeerRequest, PeerResponse, REPL_PROTOCOL, REPL_SCHEMA, decode_request, decode_voter_config,
};

const CMD_CHANNEL_CAP: usize = 256;
const EVENT_CHANNEL_CAP: usize = 512;
const MAX_ENTRIES_PER_BATCH: usize = 64;

pub(crate) enum NodeCmd {
    Propose { epoch: u64, payload: Bytes, reply: oneshot::Sender<Result<CommitReceipt, ReplError>> },
    Switchover { target: Option<u32>, reply: oneshot::Sender<Result<u32, ReplError>> },
    ReplaceVoter { old: u32, new: Voter, reply: oneshot::Sender<Result<(), ReplError>> },
    Leave { reply: oneshot::Sender<Result<Option<u32>, ReplError>> },
    Voters { reply: oneshot::Sender<Vec<Voter>> },
}

enum InternalEvent {
    Rpc { req: PeerRequest, reply: Option<Reply> },
    LeaseChanged(LeaseSnapshot),
    ElectionStage1 { attempt: u64, outcome: Stage1Outcome },
    VotesCollected { epoch: u64, won: bool, max_epoch: u64 },
    PrimaryWalDurable { epoch: u64, up_to_seq: u64 },
    FollowerWalDurable { epoch: u64, match_seq: u64, leader_commit: u64, reply: Option<Reply> },
    PeerAppendDone { peer_id: u32, req_id: u64, result: Result<PeerResponse, ClusterError> },
    TransferSent { result: Result<(), String> },
    VoterCasDone { epoch: u64, next_voters: VoterConfig, old_id: u32, result: Result<LeaseCasOutcome, OwnershipError> },
}

struct PendingProposal {
    epoch: u64,
    reply: oneshot::Sender<Result<CommitReceipt, ReplError>>,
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

pub(crate) struct StartedNode {
    pub cmd_tx: mpsc::Sender<NodeCmd>,
    pub role_rx: watch::Receiver<ReplRole>,
    pub commit_rx: watch::Receiver<u64>,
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

    let recovered = open_wal(files, &cfg).await?;
    let reader = recovered.handle.reader();

    let mut initial_vc = match &cfg.initial_voters {
        Some(list) => VoterConfig::normalized(0, list.clone()),
        None => VoterConfig::default(),
    };

    let lkey = lease_key(&cfg.group);
    if let Ok(snap) = leases.get(&lkey).await
        && let Some(bytes) = snap.value
        && let Some(vc) = decode_voter_config(bytes)
    {
        initial_vc = vc;
    }

    let core = Core::new(
        cfg.node_id,
        cfg.incarnation,
        cfg.max_in_flight,
        recovered.hard_state,
        initial_vc,
        recovered.entry_epochs,
    );

    let (cmd_tx, cmd_rx) = mpsc::channel(CMD_CHANNEL_CAP);
    let (evt_tx, evt_rx) = mpsc::channel(EVENT_CHANNEL_CAP);
    let (role_tx, role_rx) = watch::channel(core.role());
    let (commit_tx, commit_rx) = watch::channel(core.commit_index());

    let rpc_tx = evt_tx.clone();
    let endpoint_name = peer_endpoint_name(&cfg.group);
    let endpoint_id = cluster
        .endpoint(&endpoint_name, REPL_PROTOCOL, REPL_SCHEMA)
        .protocol_name("axon-repl")
        .serve(move |_peer, body, reply| {
            let Some(req) = decode_request(body) else {
                return Err(Rejection::InvalidMessage);
            };
            rpc_tx.try_send(InternalEvent::Rpc { req, reply }).map_err(|_| Rejection::Full)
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
        commit_atomic,
        evt_tx,
        lease_guard: None,
        primary_pub: None,
        liveness: Arc::new(AtomicU64::new(1)),
        entry_cache: BTreeMap::new(),
        pending_proposals: BTreeMap::new(),
        pending_switchover: None,
        pending_replace: None,
        pending_leave: None,
        active_election: 0,
        election_in_flight: false,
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
        reader,
        endpoint_id,
        task,
        watch_task,
        writer_task: recovered.writer_task,
    })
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
    evt_tx: mpsc::Sender<InternalEvent>,
    lease_guard: Option<Arc<LeaseGuard>>,
    primary_pub: Option<PrimaryPublication>,
    liveness: Arc<AtomicU64>,
    entry_cache: BTreeMap<u64, LogEntry>,
    pending_proposals: BTreeMap<u64, PendingProposal>,
    pending_switchover: Option<PendingSwitchover>,
    pending_replace: Option<PendingReplace>,
    pending_leave: Option<oneshot::Sender<Result<Option<u32>, ReplError>>>,
    active_election: u64,
    election_in_flight: bool,
    election_attempts: u64,
    last_primary_contact: Instant,
    election_deadline: Instant,
    stopping: bool,
}

impl<A: ReplicatedApp> Coordinator<A> {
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
        let pending = std::mem::take(&mut self.pending_proposals);
        for (_, p) in pending {
            let _ = p.reply.send(Err(fail_err.clone()));
        }
        if let Some(rep) = self.pending_replace.take() {
            let _ = rep.reply.send(Err(fail_err));
        }
    }

    async fn apply_newly_committed(&mut self) {
        let commit = self.core.commit_index();
        let applied = self.core.applied_index();
        if commit <= applied {
            return;
        }
        let mut next_seq = applied + 1;
        while next_seq <= commit {
            if let Some(entry) = self.entry_cache.remove(&next_seq) {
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
        let final_applied = self.core.applied_index();
        self.commit_atomic.store(final_applied, Ordering::Release);
        let _ = self.commit_tx.send_if_modified(|cur| {
            if *cur < final_applied {
                *cur = final_applied;
                true
            } else {
                false
            }
        });

        let ready_keys: Vec<u64> = self.pending_proposals.range(..=final_applied).map(|(&k, _)| k).collect();
        for seq in ready_keys {
            if let Some(prop) = self.pending_proposals.remove(&seq) {
                if self.core.epoch_at(seq) == Some(prop.epoch) {
                    let _ = prop.reply.send(Ok(CommitReceipt { epoch: prop.epoch, seq }));
                } else {
                    let _ = prop.reply.send(Err(ReplError::Fenced));
                }
            }
        }
    }

    async fn run(mut self, mut cmd_rx: mpsc::Receiver<NodeCmd>, mut evt_rx: mpsc::Receiver<InternalEvent>) {
        let initial_delay = if self.core.voters().voters.len() <= 1 {
            Duration::from_millis(20)
        } else {
            Duration::from_millis(40 + u64::from(self.cfg.node_id % 7) * 45)
        };
        self.election_deadline = Instant::now() + initial_delay;

        let mut heartbeat_interval = tokio::time::interval(self.cfg.heartbeat);
        heartbeat_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        enum LoopAction {
            LeaseLost,
            Cmd(Option<NodeCmd>),
            Evt(Option<InternalEvent>),
            Tick,
            Election,
        }

        while !self.stopping {
            let waiting_election = matches!(self.core.role(), ReplRole::Follower { .. })
                && !self.election_in_flight
                && self.core.is_voter(self.cfg.node_id);

            let action = {
                let lease_guard = self.lease_guard.as_ref();
                let election_sleep = tokio::time::sleep_until(self.election_deadline);
                tokio::select! {
                    biased;

                    () = async {
                        match lease_guard {
                            Some(g) => g.lost().await,
                            None => std::future::pending().await,
                        }
                    }, if lease_guard.is_some() => LoopAction::LeaseLost,

                    maybe_cmd = cmd_rx.recv() => LoopAction::Cmd(maybe_cmd),

                    maybe_evt = evt_rx.recv() => LoopAction::Evt(maybe_evt),

                    _ = heartbeat_interval.tick() => LoopAction::Tick,

                    () = election_sleep, if waiting_election => LoopAction::Election,
                }
            };

            match action {
                LoopAction::LeaseLost => self.handle_lease_lost(),
                LoopAction::Cmd(Some(cmd)) => self.handle_cmd(cmd).await,
                LoopAction::Cmd(None) => {
                    self.shutdown_cleanup();
                    break;
                }
                LoopAction::Evt(Some(evt)) => self.handle_event(evt).await,
                LoopAction::Evt(None) => break,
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

    async fn handle_cmd(&mut self, cmd: NodeCmd) {
        match cmd {
            NodeCmd::Propose { epoch, payload, reply } => {
                if self.pending_switchover.is_some() {
                    let hint = self.pending_switchover.as_ref().map(|s| s.target.node_id);
                    let _ = reply.send(Err(ReplError::NotPrimary { hint }));
                    return;
                }
                if self.core.role().is_primary() && self.lease_guard.as_ref().is_none_or(|g| !g.is_valid()) {
                    self.handle_lease_lost();
                    let _ = reply.send(Err(ReplError::Fenced));
                    return;
                }
                match self.core.propose_local(epoch, payload) {
                    Ok(entry) => {
                        let seq = entry.seq;
                        self.entry_cache.insert(seq, entry.clone());
                        match self.wal.enqueue(None, None, vec![entry]) {
                            Ok(rx) => {
                                self.pending_proposals.insert(seq, PendingProposal { epoch, reply });
                                let evt_tx = self.evt_tx.clone();
                                tokio::spawn(async move {
                                    if rx.wait_durable().await.is_ok() {
                                        let _ = evt_tx
                                            .send(InternalEvent::PrimaryWalDurable { epoch, up_to_seq: seq })
                                            .await;
                                    }
                                });
                            }
                            Err(err) => {
                                let _ = reply.send(Err(err));
                            }
                        }
                    }
                    Err(err) => {
                        let _ = reply.send(Err(err));
                    }
                }
            }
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
                    let hint = match self.core.role() {
                        ReplRole::Follower { primary, .. } => primary,
                        _ => None,
                    };
                    self.shutdown_cleanup();
                    let _ = reply.send(Ok(hint));
                }
            }
            NodeCmd::Voters { reply } => {
                let _ = reply.send(self.core.voters().voters.clone());
            }
        }
    }
}
