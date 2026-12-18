use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use axon_cluster::{ClusterError, LeaseCasOutcome, LeaseSnapshot, OwnershipError, Reply};
use bytes::Bytes;
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;

use crate::config::{ReplError, ReplRole, ReplicatedApp, Voter, VoterConfig};
use crate::core::{AppendHandleResult, AppendRespOutcome, Claim, Follow, Heard, InstalledSnapshot, SendPlan};
use crate::election::{Stage1Outcome, Stage1Params, Stage2Params, run_stage1, run_stage2};
use crate::rpc::{PrimaryPublication, lease_key, send_peer_request_cached, send_raw_peer_request};
use crate::storage::{WalEntries, WalNotify};
use crate::wire::{
    AppendReq, AppendResp, ENTRY_BODY_HEADER, InstallSnapshotReq, InstallSnapshotResp, PeerRequest, PeerResponse,
    SwitchoverReq, SwitchoverResp, decode_voter_config, encode_append_raw, encode_request, encode_response,
    encode_voter_config,
};

use super::{
    COLD_WAL_ENTRIES_PER_BATCH, Coordinator, FloorReply, InternalEvent, MAX_ENTRIES_PER_BATCH, MAX_EVENT_DRAIN,
    MAX_PARKED, PendingPeerRpc, PendingReplace, PendingSwitchover, ReadyPeerRpc, ReplaceStage, SwitchoverStage,
};

type SharedAppendCache = Option<(u64, u64, u64, u64, u64, u64, Bytes)>;

impl<A: ReplicatedApp> Coordinator<A> {
    pub(super) fn begin_switchover(&mut self, target: Option<u32>, reply: oneshot::Sender<Result<u32, ReplError>>) {
        if self.pending_switchover.is_some() {
            let _ = reply.send(Err(ReplError::Fenced));
            return;
        }
        let ReplRole::Primary { epoch } = self.core.role() else {
            let _ = reply.send(Err(ReplError::NotPrimary { hint: self.core.role().primary_hint() }));
            return;
        };
        let target = match self.core.pick_switchover_target(target) {
            Ok(v) => v,
            Err(err) => {
                let _ = reply.send(Err(err));
                return;
            }
        };
        let target_seq = self.core.last_seq();
        let deadline = Instant::now() + self.cfg.grace.max(Duration::from_secs(3)) * 2;
        let target_id = target.node_id;
        self.pending_switchover = Some(PendingSwitchover {
            from_epoch: epoch,
            target,
            target_seq,
            stage: SwitchoverStage::CatchingUp,
            deadline,
            reply,
        });
        self.maybe_progress_switchover();
        if self.pending_switchover.as_ref().is_some_and(|sw| matches!(sw.stage, SwitchoverStage::CatchingUp)) {
            self.drive_peer(target_id, true);
        }
    }

    pub(super) fn maybe_progress_switchover(&mut self) {
        let Some(sw) = &mut self.pending_switchover else { return };
        if !matches!(sw.stage, SwitchoverStage::CatchingUp) || !self.core.role().is_primary() {
            return;
        }
        if self.core.local_durable_seq() < sw.target_seq || self.core.peer_match_seq(sw.target.node_id) < sw.target_seq
        {
            return;
        }

        sw.stage = SwitchoverStage::Transferring;
        let from_epoch = sw.from_epoch;
        let target = sw.target.clone();
        let last_seq = sw.target_seq;
        let grace = self.cfg.grace;
        let cluster = self.cluster.clone();
        let endpoint = self.peer_endpoint.clone();
        let self_id = self.cfg.node_id;
        let evt_tx = self.evt_tx.clone();

        self.in_flight_rpcs.clear();
        if let Some(pub_ref) = self.primary_pub.take() {
            pub_ref.unpublish();
        }
        while let Some((_, p)) = self.pending_proposals.pop_front() {
            p.reply.send_err(ReplError::NotPrimary { hint: Some(target.node_id) });
        }
        let _ = self.core.step_down(None, Some(target.node_id));
        self.sync_epoch_atomic();
        self.publish_role();
        self.reset_election_deadline();
        self.entry_ring.trim_up_to(self.core.applied_index());

        let guard = self.lease_guard.take();
        tokio::spawn(async move {
            let res = match guard {
                Some(arc_g) => match Arc::try_unwrap(arc_g) {
                    Ok(owned) => owned.transfer_to(&target.node_name, None, grace).await.map_err(|e| format!("{e:?}")),
                    Err(_) => Err("lease guard busy".into()),
                },
                None => Err("missing lease guard".into()),
            };
            if res.is_ok() {
                let req = PeerRequest::Switchover(SwitchoverReq {
                    from_epoch,
                    from_primary_id: self_id,
                    target_id: target.node_id,
                    last_seq,
                });
                let body = encode_request(&req);
                let _ = send_raw_peer_request(&cluster, &target.node_name, &endpoint, body, grace).await;
            }
            let _ = evt_tx.send(InternalEvent::TransferSent { result: res }).await;
        });
    }

    fn complete_switchover(&mut self, new_primary: u32, new_epoch: u64) {
        let should_complete = self
            .pending_switchover
            .as_ref()
            .is_some_and(|sw| matches!(sw.stage, SwitchoverStage::Transferring) && new_epoch > sw.from_epoch);
        if should_complete && let Some(sw) = self.pending_switchover.take() {
            let _ = sw.reply.send(Ok(new_primary));
            if let Some(lv) = self.pending_leave.take() {
                self.shutdown_cleanup();
                let _ = lv.send(Ok(Some(new_primary)));
            }
        }
    }

    pub(super) fn begin_replace_voter(&mut self, old: u32, new: Voter, reply: oneshot::Sender<Result<(), ReplError>>) {
        if self.pending_replace.is_some() || self.pending_switchover.is_some() {
            let _ = reply.send(Err(ReplError::Fenced));
            return;
        }
        if !self.core.role().is_primary() {
            let _ = reply.send(Err(ReplError::NotPrimary { hint: self.core.role().primary_hint() }));
            return;
        }
        if !self.core.is_voter(old) {
            let _ = reply.send(Err(ReplError::Config(format!("old voter {old} is not a member"))));
            return;
        }
        if new.node_name.is_empty() {
            let _ = reply.send(Err(ReplError::Config("new voter node_name cannot be empty".into())));
            return;
        }
        if new.node_id != old && self.core.is_voter(new.node_id) {
            let _ = reply.send(Err(ReplError::Config(format!("voter {} already exists", new.node_id))));
            return;
        }

        let catchup_target = self.core.last_seq();
        let new_id = new.node_id;
        self.core.add_learner(new.clone());
        let deadline = Instant::now() + self.cfg.grace.max(Duration::from_secs(3)) * 3;
        self.pending_replace = Some(PendingReplace {
            old_id: old,
            new_voter: new,
            catchup_target,
            stage: ReplaceStage::CatchingUp,
            deadline,
            reply,
        });
        self.maybe_progress_replace();
        if self.pending_replace.as_ref().is_some_and(|r| matches!(r.stage, ReplaceStage::CatchingUp)) {
            self.drive_peer(new_id, true);
        }
    }

    pub(super) fn maybe_progress_replace(&mut self) {
        let Some(rep) = &mut self.pending_replace else { return };
        if !matches!(rep.stage, ReplaceStage::CatchingUp) {
            return;
        }
        let ReplRole::Primary { epoch } = self.core.role() else { return };
        if self.core.peer_match_seq(rep.new_voter.node_id) < rep.catchup_target {
            return;
        }
        let Some(guard) = self.lease_guard.clone() else { return };

        rep.stage = ReplaceStage::CommittingCas;
        let current_vc = self.core.voters().clone();
        let expected = (current_vc.version > 0).then(|| encode_voter_config(&current_vc));
        let mut next_list: Vec<Voter> = current_vc.voters.iter().filter(|v| v.node_id != rep.old_id).cloned().collect();
        next_list.push(rep.new_voter.clone());
        let next_voters = VoterConfig::normalized(current_vc.version + 1, next_list);
        let next_bytes = encode_voter_config(&next_voters);
        let old_id = rep.old_id;
        let evt_tx = self.evt_tx.clone();

        tokio::spawn(async move {
            let res = guard.compare_and_set_value(expected, Some(next_bytes)).await;
            let _ = evt_tx.send(InternalEvent::VoterCasDone { epoch, next_voters, old_id, result: res }).await;
        });
    }

    pub(super) fn start_election(&mut self, directed: bool) {
        if self.core.role().is_primary() || !self.core.is_voter(self.cfg.node_id) {
            return;
        }
        if self.election_in_flight && (!directed || self.election_directed) {
            return;
        }
        self.election_in_flight = true;
        self.election_directed = directed;
        self.election_attempts += 1;
        self.active_election += 1;
        let attempt = self.active_election;
        let evt_tx = self.evt_tx.clone();

        let params = Stage1Params {
            cluster: self.cluster.clone(),
            leases: self.leases.clone(),
            group: self.cfg.group.clone(),
            node_id: self.cfg.node_id,
            incarnation: self.cfg.incarnation,
            voters: self.core.voters().clone(),
            epoch_hint: self.core.current_epoch().saturating_add(1),
            last_log_epoch: self.core.last_epoch(),
            last_log_seq: self.core.last_seq(),
            rpc_timeout: self.cfg.election_silence.max(Duration::from_millis(300)),
            grace: self.cfg.grace,
            liveness: self.liveness.clone(),
            directed,
        };
        tokio::spawn(async move {
            let outcome = run_stage1(params).await;
            let _ = evt_tx.send(InternalEvent::ElectionStage1 { attempt, outcome }).await;
        });
    }

    pub(super) async fn handle_event_batch(
        &mut self,
        first: InternalEvent,
        evt_rx: &mut mpsc::Receiver<InternalEvent>,
    ) {
        let mut need_apply = false;
        let mut need_drive_all = false;
        let mut need_progress_ops = false;

        let mut next_evt = Some(first);
        let mut drained = 0usize;

        while let Some(evt) = next_evt {
            match evt {
                InternalEvent::PrimaryWalDurable { epoch, up_to_seq } => {
                    if self.core.role() == (ReplRole::Primary { epoch }) {
                        if self.core.on_primary_durable(up_to_seq).is_some() {
                            need_apply = true;
                        }
                        need_drive_all = true;
                        need_progress_ops = true;
                    }
                }
                InternalEvent::FollowerWalDurable { epoch, match_seq, leader_commit } => {
                    if self.core.current_epoch() == epoch
                        && self.core.on_follower_durable(match_seq, leader_commit).is_some()
                    {
                        need_apply = true;
                    }
                }
                InternalEvent::Rpc { from, req, reply } => {
                    self.handle_rpc(from, req, reply, false, &mut need_apply).await;
                }
                InternalEvent::LeaseChanged(snap) => self.handle_lease_changed(snap),
                InternalEvent::LeaseRead(read) => {
                    self.lease_read_out = false;
                    if let Ok(snap) = read {
                        self.note_lease(&snap, true);
                    }
                    for (from, req, reply) in std::mem::take(&mut self.parked) {
                        self.handle_rpc(from, req, reply, true, &mut need_apply).await;
                    }
                }
                InternalEvent::ElectionStage1 { attempt, outcome } => self.handle_election_stage1(attempt, outcome),
                InternalEvent::VotesCollected { epoch, won } => {
                    if need_apply {
                        self.apply_newly_committed().await;
                        need_apply = false;
                    }
                    self.handle_votes_collected(epoch, won).await;
                }
                InternalEvent::TransferSent { result } => {
                    if result.is_err()
                        && let Some(sw) = self.pending_switchover.take()
                    {
                        let _ = sw.reply.send(Err(ReplError::QuorumUnavailable));
                        if let Some(lv) = self.pending_leave.take() {
                            self.shutdown_cleanup();
                            let _ = lv.send(Ok(None));
                        }
                    }
                }
                InternalEvent::VoterCasDone { epoch, next_voters, old_id, result } => {
                    if need_apply {
                        self.apply_newly_committed().await;
                        need_apply = false;
                    }
                    self.handle_voter_cas_done(epoch, next_voters, old_id, result).await;
                }
                InternalEvent::FloorDurable { floor, result, reply } => self.handle_floor_durable(floor, result, reply),
            }

            if self.stopping {
                return;
            }
            drained += 1;
            if drained >= MAX_EVENT_DRAIN {
                break;
            }
            next_evt = evt_rx.try_recv().ok();
        }

        if need_apply {
            self.apply_newly_committed().await;
        }
        if need_drive_all && self.core.role().is_primary() {
            self.drive_all_peers(false);
        }
        if need_progress_ops {
            self.maybe_progress_switchover();
            self.maybe_progress_replace();
        }
    }

    /// Takes the voters and the lease from what the lease service shows. A quorum `read` may also show that this
    /// replica's epoch was never granted.
    fn note_lease(&mut self, snap: &LeaseSnapshot, read: bool) {
        if let Some(vc) = snap.value.clone().and_then(decode_voter_config) {
            let _ = self.core.apply_voter_config(vc);
        }
        if !read {
            self.core.note_lease(snap.holder.as_deref(), snap.epoch);
        } else if let Some(hard) = self.core.lease_read(snap.holder.as_deref(), snap.epoch) {
            self.sync_epoch_atomic();
            let _ = self.wal.enqueue_notify(Some(hard), None, WalEntries::Empty, WalNotify::None);
            self.publish_role();
        }
    }

    /// Holds a request whose claim this replica cannot judge yet and reads the lease again, once for all of them; a
    /// request past [`MAX_PARKED`], or one judged after a `read` already, is dropped unanswered.
    fn park(&mut self, read: bool, from: String, req: PeerRequest, reply: Option<Reply>) {
        if read || self.parked.len() >= MAX_PARKED {
            return;
        }
        self.parked.push((from, req, reply));
        if self.lease_read_out {
            return;
        }
        self.lease_read_out = true;
        let (leases, key, evt_tx) = (self.leases.clone(), lease_key(&self.cfg.group), self.evt_tx.clone());
        tokio::spawn(async move {
            let read = leases.get(&key).await;
            let _ = evt_tx.send(InternalEvent::LeaseRead(read)).await;
        });
    }

    fn handle_lease_changed(&mut self, snap: LeaseSnapshot) {
        self.note_lease(&snap, false);
        if let Some(holder_name) = snap.holder {
            if let Some(v) = self.core.voters().voter_by_name(&holder_name) {
                self.core.note_primary_hint(Some(v.node_id));
                self.publish_role();
            }
        } else if matches!(self.core.role(), ReplRole::Follower { .. })
            && !self.election_in_flight
            && self.core.is_voter(self.cfg.node_id)
            && self.pending_switchover.is_none()
        {
            self.start_election(false);
        }
    }

    fn handle_election_stage1(&mut self, attempt: u64, outcome: Stage1Outcome) {
        if attempt != self.active_election {
            if let Stage1Outcome::LeaseAcquired { guard, .. } = outcome {
                tokio::spawn(async move {
                    let _ = guard.release().await;
                });
            }
            return;
        }
        match outcome {
            Stage1Outcome::LeaseAcquired { guard, voters } => {
                let epoch = guard.epoch();
                let _ = self.core.apply_voter_config(voters.clone());
                match self.core.begin_candidate(epoch) {
                    Ok(hard) => {
                        self.sync_epoch_atomic();
                        self.publish_role();
                        self.lease_guard = Some(Arc::new(guard));
                        let wal_sync = self.wal.enqueue_sync(Some(hard), None, WalEntries::Empty);
                        let evt_tx = self.evt_tx.clone();
                        let params = Stage2Params {
                            cluster: self.cluster.clone(),
                            group: self.cfg.group.clone(),
                            epoch,
                            node_id: self.cfg.node_id,
                            incarnation: self.cfg.incarnation,
                            voters,
                            last_log_epoch: self.core.last_epoch(),
                            last_log_seq: self.core.last_seq(),
                            rpc_timeout: self.cfg.election_silence.max(Duration::from_millis(400)),
                            wal_sync,
                        };
                        tokio::spawn(async move {
                            let won = run_stage2(params).await;
                            let _ = evt_tx.send(InternalEvent::VotesCollected { epoch, won }).await;
                        });
                    }
                    Err(_) => {
                        self.election_in_flight = false;
                        self.election_directed = false;
                        tokio::spawn(async move {
                            let _ = guard.release().await;
                        });
                        self.reset_election_deadline();
                    }
                }
            }
            Stage1Outcome::Held { holder } => {
                self.election_in_flight = false;
                self.election_directed = false;
                if let Some(name) = holder
                    && let Some(v) = self.core.voters().voter_by_name(&name)
                {
                    self.core.note_primary_hint(Some(v.node_id));
                    self.publish_role();
                }
                self.reset_election_deadline();
            }
            Stage1Outcome::NotVoter(vc) => {
                self.election_in_flight = false;
                self.election_directed = false;
                let _ = self.core.apply_voter_config(vc);
                self.publish_role();
                self.reset_election_deadline();
            }
            Stage1Outcome::Failed => {
                self.election_in_flight = false;
                self.election_directed = false;
                self.reset_election_deadline();
            }
        }
    }

    async fn handle_votes_collected(&mut self, epoch: u64, won: bool) {
        self.election_in_flight = false;
        self.election_directed = false;
        let valid_lease = self.lease_guard.as_ref().is_some_and(|g| g.is_valid() && g.epoch() == epoch);
        if !won || !valid_lease || self.core.role() != (ReplRole::Candidate { epoch }) {
            self.clear_primary_resources(ReplError::Fenced);
            let _ = self.core.step_down(None, None);
            self.publish_role();
            self.reset_election_deadline();
            return;
        }

        match self.core.become_primary(epoch) {
            Ok(barrier) => {
                let barrier_seq = barrier.seq;
                self.entry_ring.push(barrier.clone());
                self.primary_pub = PrimaryPublication::publish(
                    &self.cluster,
                    &self.cfg.group,
                    self.cfg.node_id,
                    epoch,
                    self.commit_atomic.clone(),
                )
                .ok()
                .flatten();
                self.publish_role();
                self.election_attempts = 0;

                // Persist EpochStart barrier and replicate it to followers in parallel.
                let _ = self.wal.enqueue_notify(
                    None,
                    None,
                    WalEntries::Entries(vec![barrier]),
                    WalNotify::Primary { epoch, seq: barrier_seq },
                );
                self.drive_all_peers(false);
            }
            Err(_) => {
                self.clear_primary_resources(ReplError::Fenced);
                let _ = self.core.step_down(None, None);
                self.sync_epoch_atomic();
                self.publish_role();
                self.reset_election_deadline();
            }
        }
    }

    /// Handles a request that came from the member `from`, its session's authenticated node. A claim this replica
    /// cannot judge waits for a read of the lease, unless `read` says it had one; refused then, it goes unanswered.
    async fn handle_rpc(
        &mut self,
        from: String,
        req: PeerRequest,
        reply: Option<Reply>,
        read: bool,
        need_apply: &mut bool,
    ) {
        if *need_apply && matches!(req, PeerRequest::InstallSnapshot(_)) {
            self.apply_newly_committed().await;
            *need_apply = false;
        }
        match req {
            PeerRequest::PreVote(pv) => {
                let allow_disrupt =
                    !self.core.role().is_primary() && self.last_primary_contact.elapsed() >= self.cfg.election_silence;
                let resp = PeerResponse::PreVote(self.core.handle_pre_vote(&from, &pv, allow_disrupt));
                if let Some(r) = reply {
                    let _ = r.send(encode_response(&resp));
                }
            }
            PeerRequest::Vote(v) => {
                let Some(res) = self.core.handle_vote(&from, &v) else {
                    self.park(read, from, PeerRequest::Vote(v), reply);
                    return;
                };
                self.sync_epoch_atomic();
                if res.stepped_down {
                    self.clear_primary_resources(ReplError::Fenced);
                }
                self.publish_role();
                if res.resp.granted {
                    self.reset_election_deadline();
                }
                let resp_bytes = encode_response(&PeerResponse::Vote(res.resp));
                if let Some(hard) = res.write_meta {
                    let _ = self.wal.enqueue_notify(
                        Some(hard),
                        None,
                        WalEntries::Empty,
                        WalNotify::ReplyBytes { reply, bytes: resp_bytes },
                    );
                } else if let Some(r) = reply {
                    let _ = r.send(resp_bytes);
                }
            }
            PeerRequest::Append(mut append_req) => {
                // Entries the WAL has no room for are not taken, nor answered: the log would refuse them and leave a
                // gap. The primary sends them again on a heartbeat, and the other voters go on.
                let body_bytes = append_req.entries.iter().map(|e| ENTRY_BODY_HEADER + e.payload.len()).sum::<usize>();
                let reply = if append_req.entries.is_empty() || self.wal.has_room(append_req.entries.len(), body_bytes)
                {
                    reply
                } else {
                    append_req.entries.clear();
                    None
                };
                let primary_id = append_req.primary_id;
                let req_epoch = append_req.epoch;
                match self.core.handle_append(&from, &mut append_req) {
                    AppendHandleResult::Unverified => {
                        self.park(read, from, PeerRequest::Append(append_req), reply);
                    }
                    AppendHandleResult::Reject { resp, stepped_down, write_meta } => {
                        self.sync_epoch_atomic();
                        if stepped_down {
                            self.clear_primary_resources(ReplError::Fenced);
                        }
                        if req_epoch >= self.core.current_epoch() {
                            self.last_primary_contact = Instant::now();
                            self.reset_election_deadline();
                            self.complete_switchover(primary_id, req_epoch);
                        }
                        self.publish_role();
                        let resp_bytes = encode_response(&PeerResponse::Append(resp));
                        if let Some(hard) = write_meta {
                            let _ = self.wal.enqueue_notify(
                                Some(hard),
                                None,
                                WalEntries::Empty,
                                WalNotify::ReplyBytes { reply, bytes: resp_bytes },
                            );
                        } else if let Some(r) = reply {
                            let _ = r.send(resp_bytes);
                        }
                    }
                    AppendHandleResult::Accept {
                        epoch,
                        stepped_down,
                        write_meta,
                        truncate_after,
                        append,
                        match_seq,
                        leader_commit,
                    } => {
                        self.sync_epoch_atomic();
                        if stepped_down {
                            self.clear_primary_resources(ReplError::Fenced);
                        }
                        self.last_primary_contact = Instant::now();
                        self.reset_election_deadline();
                        self.publish_role();
                        self.complete_switchover(primary_id, epoch);

                        if let Some(keep) = truncate_after {
                            self.entry_ring.truncate_after(keep);
                        }
                        for entry in &append {
                            self.entry_ring.push(entry.clone());
                        }

                        if write_meta.is_none()
                            && truncate_after.is_none()
                            && append.is_empty()
                            && self.core.local_durable_seq() >= match_seq
                        {
                            if self.core.on_follower_durable(match_seq, leader_commit).is_some() {
                                *need_apply = true;
                            }
                            if let Some(r) = reply {
                                let resp = PeerResponse::Append(AppendResp {
                                    follower_id: self.cfg.node_id,
                                    epoch,
                                    success: true,
                                    match_seq,
                                    conflict_seq: 0,
                                    conflict_epoch: 0,
                                    need_snapshot: false,
                                });
                                let _ = r.send(encode_response(&resp));
                            }
                        } else {
                            let wal_entries =
                                if append.is_empty() { WalEntries::Empty } else { WalEntries::Entries(append) };
                            let _ = self.wal.enqueue_notify(
                                write_meta,
                                truncate_after,
                                wal_entries,
                                WalNotify::Follower {
                                    follower_id: self.cfg.node_id,
                                    epoch,
                                    match_seq,
                                    leader_commit,
                                    reply,
                                },
                            );
                        }
                    }
                }
            }
            PeerRequest::Switchover(sw) => {
                // A primary that replaced itself out of the voters hands over too, as the lease's last holder.
                let accepted = self.core.claim(&from, sw.from_primary_id, sw.from_epoch, false) == Claim::Backed
                    && sw.target_id == self.cfg.node_id
                    && self.core.is_voter(self.cfg.node_id)
                    && !self.core.role().is_primary();
                if let Some(r) = reply {
                    let resp =
                        PeerResponse::Switchover(SwitchoverResp { accepted, current_epoch: self.core.current_epoch() });
                    let _ = r.send(encode_response(&resp));
                }
                if accepted {
                    self.start_election(true);
                }
            }
            PeerRequest::InstallSnapshot(snap) => {
                // The application fetches the state from the sender itself, and the floor is of its epoch or older.
                if snap.primary_name != from || snap.snapshot_epoch > snap.epoch {
                    return;
                }
                match self.core.follow(&from, snap.primary_id, snap.epoch) {
                    Follow::Stale => {
                        self.reply_install(reply, None);
                        return;
                    }
                    Follow::Unverified => {
                        self.park(read, from, PeerRequest::InstallSnapshot(snap), reply);
                        return;
                    }
                    Follow::Now { stepped_down, write_meta } => {
                        if stepped_down {
                            self.clear_primary_resources(ReplError::Fenced);
                        }
                        if let Some(hard) = write_meta {
                            let _ = self.wal.enqueue_notify(Some(hard), None, WalEntries::Empty, WalNotify::None);
                        }
                        self.sync_epoch_atomic();
                        self.publish_role();
                    }
                }
                self.install_snapshot(&snap, reply).await;
                // A bootstrap may take longer than the election silence.
                self.last_primary_contact = Instant::now();
                self.reset_election_deadline();
            }
        }
    }

    fn reply_install(&self, reply: Option<Reply>, installed_seq: Option<u64>) {
        if let Some(r) = reply {
            let resp = PeerResponse::InstallSnapshot(InstallSnapshotResp {
                follower_id: self.cfg.node_id,
                epoch: self.core.current_epoch(),
                installed_seq: installed_seq.unwrap_or(0),
                ok: installed_seq.is_some(),
            });
            let _ = r.send(encode_response(&resp));
        }
    }

    /// Takes the primary's log floor, bootstrapping the application only when the log lacks the entry at it. Answers
    /// with the new floor once it is durable, or `ok: false` with nothing changed but what the application did.
    async fn install_snapshot(&mut self, snap: &InstallSnapshotReq, reply: Option<Reply>) {
        let durable_floor = self.log_floor_atomic.load(Ordering::Acquire);
        if snap.snapshot_seq <= durable_floor {
            self.reply_install(reply, Some(durable_floor));
            return;
        }
        if snap.snapshot_seq <= self.core.local_durable_seq()
            && self.core.epoch_at(snap.snapshot_seq) == Some(snap.snapshot_epoch)
        {
            // The log holds the entry at the floor, so it is the primary's up to there.
            self.reply_install(reply, Some(snap.snapshot_seq));
            return;
        }
        let Ok(mut permits) = self.wal.reserve(2) else {
            self.reply_install(reply, None);
            return;
        };
        let installed = if self.core.log_floor() >= snap.snapshot_seq {
            // Installed before, and its write failed or is still out: write it again.
            Some(InstalledSnapshot { hard: self.core.hard_state(), truncate: false })
        } else {
            match self.app.bootstrap_snapshot(&snap.primary_name).await {
                Ok(applied) => self.core.install_snapshot(snap.snapshot_seq, snap.snapshot_epoch, applied),
                Err(_) => None,
            }
        };
        let Some(installed) = installed else {
            self.reply_install(reply, None);
            return;
        };
        let floor = installed.hard.snapshot_seq;
        if installed.truncate {
            permits.truncate_after(floor);
            self.entry_ring.truncate_after(floor);
        }
        let sync = permits.floor(installed.hard);
        self.entry_ring.trim_up_to(self.core.applied_index());
        self.publish_applied();
        self.await_floor(sync, floor, FloorReply::Peer(reply));
    }

    fn handle_floor_durable(&mut self, floor: u64, result: Result<(), ReplError>, reply: FloorReply) {
        let result = result.map(|()| super::raise(&self.log_floor_atomic, &self.log_floor_tx, floor));
        match reply {
            FloorReply::Caller(tx) => {
                let _ = tx.send(result);
            }
            FloorReply::Peer(reply) => self.reply_install(reply, result.ok()),
        }
    }

    pub(super) fn drive_all_peers(&mut self, force_heartbeat: bool) {
        let mut peer_ids = [0u32; 16];
        let peers = self.core.peers_slice();
        let mut shared_append: SharedAppendCache = None;
        if peers.len() <= peer_ids.len() {
            let n = peers.len();
            for (i, p) in peers.iter().enumerate() {
                peer_ids[i] = p.voter.node_id;
            }
            for &peer_id in &peer_ids[..n] {
                self.drive_peer_with_cache(peer_id, force_heartbeat, &mut shared_append);
            }
        } else {
            for peer_id in self.core.peer_ids() {
                self.drive_peer_with_cache(peer_id, force_heartbeat, &mut shared_append);
            }
        }
    }

    fn drive_peer(&mut self, peer_id: u32, force_heartbeat: bool) {
        let mut shared_append: SharedAppendCache = None;
        self.drive_peer_with_cache(peer_id, force_heartbeat, &mut shared_append);
    }

    fn drive_peer_with_cache(&mut self, peer_id: u32, force_heartbeat: bool, shared_append: &mut SharedAppendCache) {
        let mut forced = force_heartbeat;
        loop {
            let (next_seq, last_seq) = {
                let Some(peer) = self.core.peer(peer_id) else { break };
                (peer.next_seq, self.core.last_seq())
            };
            let ring_plan = if next_seq <= last_seq {
                self.entry_ring.batch_count_and_bytes(next_seq, last_seq, MAX_ENTRIES_PER_BATCH, self.max_batch_bytes)
            } else {
                None
            };

            let plan = if let Some((cnt, _)) = ring_plan {
                self.core.plan_peer_send_pipelined(peer_id, forced, cnt, self.entry_ring.end_seq())
            } else {
                self.core.plan_peer_send(peer_id, forced, COLD_WAL_ENTRIES_PER_BATCH)
            };
            let Some(plan) = plan else { break };
            forced = false;

            let peer_name_raw = match self.core.peer(peer_id) {
                Some(p) => p.voter.node_name.as_str(),
                None => break,
            };
            let peer_name_owned;
            let peer_name: Arc<str> = if let Some((_, cached)) =
                self.peer_names.iter().find(|(id, name)| *id == peer_id && name.as_ref() == peer_name_raw)
            {
                cached.clone()
            } else {
                peer_name_owned = peer_name_raw.to_owned();
                self.cached_peer_name(peer_id, &peer_name_owned)
            };

            let cluster = self.cluster.clone();
            let endpoint = self.peer_endpoint.clone();
            let rpc_timeout = self.rpc_timeout;

            match plan {
                SendPlan::Append { req_id, epoch, prev_seq, prev_epoch, start_seq, end_seq, leader_commit } => {
                    if let Some((cnt, entry_wire_bytes)) = ring_plan
                        && (end_seq - start_seq + 1) as usize == cnt
                        && self.entry_ring.has_range(start_seq, end_seq)
                    {
                        let key = (epoch, prev_seq, prev_epoch, start_seq, end_seq, leader_commit);
                        let body = match shared_append {
                            Some((e, ps, pe, ss, es, lc, cached)) if (*e, *ps, *pe, *ss, *es, *lc) == key => {
                                cached.clone()
                            }
                            _ => {
                                let encoded = encode_append_raw(
                                    epoch,
                                    self.cfg.node_id,
                                    self.cfg.incarnation,
                                    prev_seq,
                                    prev_epoch,
                                    leader_commit,
                                    cnt,
                                    entry_wire_bytes,
                                    self.entry_ring.range_iter(start_seq, end_seq),
                                );
                                *shared_append = Some((
                                    epoch,
                                    prev_seq,
                                    prev_epoch,
                                    start_seq,
                                    end_seq,
                                    leader_commit,
                                    encoded.clone(),
                                ));
                                encoded
                            }
                        };
                        let cached_ref = self
                            .peer_refs
                            .iter()
                            .find(|(id, name, _)| *id == peer_id && *name == peer_name)
                            .map(|(_, _, r)| r.clone());
                        let peer_name_tag = peer_name.clone();
                        self.in_flight_rpcs.push(PendingPeerRpc {
                            peer_id,
                            peer_name: peer_name_tag,
                            req_id,
                            fut: Box::pin(async move {
                                send_peer_request_cached(&cluster, &peer_name, &endpoint, cached_ref, body, rpc_timeout)
                                    .await
                            }),
                        });
                    } else {
                        let wal = self.wal.clone();
                        let primary_id = self.cfg.node_id;
                        let primary_incarnation = self.cfg.incarnation;
                        let max_batch_bytes = self.max_batch_bytes;
                        let peer_name_tag = peer_name.clone();
                        self.in_flight_rpcs.push(PendingPeerRpc {
                            peer_id,
                            peer_name: peer_name_tag,
                            req_id,
                            fut: Box::pin(async move {
                                let res = async {
                                    let entries = wal
                                        .read_entries(start_seq, end_seq, max_batch_bytes)
                                        .await
                                        .map_err(|_| ClusterError::Closed)?;
                                    // Compacted since it was planned: fail it, and the next plan sends a snapshot.
                                    if entries.first().is_none_or(|e| e.seq != start_seq) {
                                        return Err(ClusterError::Closed);
                                    }
                                    let req = PeerRequest::Append(AppendReq {
                                        epoch,
                                        primary_id,
                                        primary_incarnation,
                                        prev_seq,
                                        prev_epoch,
                                        leader_commit,
                                        entries,
                                    });
                                    let body = encode_request(&req);
                                    send_raw_peer_request(&cluster, &peer_name, &endpoint, body, rpc_timeout).await
                                }
                                .await;
                                (None, res)
                            }),
                        });
                    }
                }
                SendPlan::Heartbeat { req_id, epoch, prev_seq, prev_epoch, leader_commit } => {
                    let body = encode_append_raw(
                        epoch,
                        self.cfg.node_id,
                        self.cfg.incarnation,
                        prev_seq,
                        prev_epoch,
                        leader_commit,
                        0,
                        0,
                        std::iter::empty(),
                    );
                    let cached_ref = self
                        .peer_refs
                        .iter()
                        .find(|(id, name, _)| *id == peer_id && *name == peer_name)
                        .map(|(_, _, r)| r.clone());
                    let peer_name_tag = peer_name.clone();
                    self.in_flight_rpcs.push(PendingPeerRpc {
                        peer_id,
                        peer_name: peer_name_tag,
                        req_id,
                        fut: Box::pin(async move {
                            send_peer_request_cached(&cluster, &peer_name, &endpoint, cached_ref, body, rpc_timeout)
                                .await
                        }),
                    });
                }
                SendPlan::NeedSnapshot { req_id, epoch, snapshot_seq, snapshot_epoch } => {
                    let req = PeerRequest::InstallSnapshot(InstallSnapshotReq {
                        epoch,
                        primary_id: self.cfg.node_id,
                        primary_name: self.cluster.identity().node_id.clone(),
                        snapshot_seq,
                        snapshot_epoch,
                    });
                    let body = encode_request(&req);
                    // The follower answers once its application has fetched the snapshot.
                    let timeout = rpc_timeout.max(self.cfg.grace);
                    let peer_name_tag = peer_name.clone();
                    self.in_flight_rpcs.push(PendingPeerRpc {
                        peer_id,
                        peer_name: peer_name_tag,
                        req_id,
                        fut: Box::pin(async move {
                            (None, send_raw_peer_request(&cluster, &peer_name, &endpoint, body, timeout).await)
                        }),
                    });
                    break;
                }
            }
        }
    }

    pub(super) async fn handle_ready_peer_rpcs(&mut self, ready: &mut Vec<ReadyPeerRpc>) {
        let mut need_apply = false;
        let mut need_drive_all = false;
        let mut drive_peers = [0u32; 16];
        let mut drive_count = 0usize;

        for (peer_id, peer_name, req_id, resolved_ref, result) in ready.drain(..) {
            if let Some(remote) = resolved_ref {
                if let Some(slot) = self.peer_refs.iter_mut().find(|(id, _, _)| *id == peer_id) {
                    *slot = (peer_id, peer_name, remote);
                } else {
                    self.peer_refs.push((peer_id, peer_name, remote));
                }
            } else if result.is_err() {
                self.peer_refs.retain(|(id, name, _)| !(*id == peer_id && *name == peer_name));
            }
            match result {
                Ok(PeerResponse::Append(resp)) => match self.core.on_append_resp(peer_id, req_id, &resp) {
                    AppendRespOutcome::StepDown { new_epoch: _, hard } => {
                        self.sync_epoch_atomic();
                        self.clear_primary_resources(ReplError::Fenced);
                        let _ = self.wal.enqueue_notify(Some(hard), None, WalEntries::Empty, WalNotify::None);
                        self.publish_role();
                        self.reset_election_deadline();
                    }
                    AppendRespOutcome::Acked { match_seq: _, committed } => {
                        if committed.is_some() {
                            need_apply = true;
                            need_drive_all = true;
                        } else if !need_drive_all && !drive_peers[..drive_count].contains(&peer_id) {
                            if drive_count < drive_peers.len() {
                                drive_peers[drive_count] = peer_id;
                                drive_count += 1;
                            } else {
                                need_drive_all = true;
                            }
                        }
                    }
                    AppendRespOutcome::Backtracked { .. } => {
                        if !need_drive_all && !drive_peers[..drive_count].contains(&peer_id) {
                            if drive_count < drive_peers.len() {
                                drive_peers[drive_count] = peer_id;
                                drive_count += 1;
                            } else {
                                need_drive_all = true;
                            }
                        }
                    }
                    AppendRespOutcome::Ignored => {}
                },
                Ok(PeerResponse::InstallSnapshot(resp)) => {
                    let heard = self.core.hear_epoch(resp.epoch);
                    if let Heard::Newer(hard) = heard {
                        self.clear_primary_resources(ReplError::Fenced);
                        self.sync_epoch_atomic();
                        let _ = self.wal.enqueue_notify(Some(hard), None, WalEntries::Empty, WalNotify::None);
                        self.publish_role();
                        self.reset_election_deadline();
                    } else {
                        let installed = (resp.ok && heard == Heard::Current).then_some(resp.installed_seq);
                        if self.core.on_snapshot_resp(peer_id, req_id, installed).is_some() {
                            need_apply = true;
                        }
                        // After a failure the next snapshot waits for a heartbeat tick.
                        if resp.ok && !need_drive_all && !drive_peers[..drive_count].contains(&peer_id) {
                            if drive_count < drive_peers.len() {
                                drive_peers[drive_count] = peer_id;
                                drive_count += 1;
                            } else {
                                need_drive_all = true;
                            }
                        }
                    }
                }
                _ => {
                    self.core.on_peer_rpc_error(peer_id, req_id);
                }
            }
        }

        if need_apply {
            self.apply_newly_committed().await;
        } else if self.core.role().is_primary() {
            self.trim_entry_ring();
        }
        if self.core.role().is_primary() {
            if need_drive_all {
                self.drive_all_peers(false);
            } else if drive_count > 0 {
                let mut shared_append: SharedAppendCache = None;
                for &pid in &drive_peers[..drive_count] {
                    self.drive_peer_with_cache(pid, false, &mut shared_append);
                }
            }
            self.maybe_progress_switchover();
            self.maybe_progress_replace();
        }
    }

    async fn handle_voter_cas_done(
        &mut self,
        epoch: u64,
        next_voters: VoterConfig,
        old_id: u32,
        result: Result<LeaseCasOutcome, OwnershipError>,
    ) {
        let Some(rep) = self.pending_replace.take() else { return };
        if self.core.role() != (ReplRole::Primary { epoch }) {
            let _ = rep.reply.send(Err(ReplError::Fenced));
            return;
        }
        match result {
            Ok(LeaseCasOutcome::Updated { .. }) => {
                if self.core.apply_voter_config(next_voters).is_some() {
                    self.apply_newly_committed().await;
                }
                let _ = rep.reply.send(Ok(()));
                if old_id == self.cfg.node_id {
                    let (tx, _rx) = oneshot::channel();
                    self.begin_switchover(None, tx);
                } else {
                    self.drive_all_peers(true);
                }
            }
            Ok(LeaseCasOutcome::Mismatch(snap)) => {
                if let Some(bytes) = snap.value
                    && let Some(vc) = decode_voter_config(bytes)
                {
                    let _ = self.core.apply_voter_config(vc);
                }
                self.core.remove_learner(rep.new_voter.node_id);
                let _ = rep.reply.send(Err(ReplError::Fenced));
            }
            Err(OwnershipError::Lost) => {
                self.core.remove_learner(rep.new_voter.node_id);
                let _ = rep.reply.send(Err(ReplError::Fenced));
                self.handle_lease_lost();
            }
            Err(err) => {
                self.core.remove_learner(rep.new_voter.node_id);
                let _ = rep.reply.send(Err(ReplError::Cluster(format!("voter CAS failed: {err:?}"))));
            }
        }
    }
}
