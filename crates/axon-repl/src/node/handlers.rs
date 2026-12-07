use std::sync::Arc;
use std::time::Duration;

use axon_cluster::{ClusterError, LeaseCasOutcome, LeaseSnapshot, OwnershipError, Reply};
use axon_net::Lane;
use tokio::sync::oneshot;
use tokio::time::Instant;

use crate::config::{ReplError, ReplRole, ReplicatedApp, Voter, VoterConfig};
use crate::core::{AppendHandleResult, AppendRespOutcome, SendPlan};
use crate::election::{Stage1Outcome, Stage1Params, Stage2Params, run_stage1, run_stage2};
use crate::rpc::{PrimaryPublication, send_peer_request};
use crate::wire::{
    AppendReq, AppendResp, InstallSnapshotReq, InstallSnapshotResp, PeerRequest, PeerResponse, SwitchoverReq,
    SwitchoverResp, decode_voter_config, encode_response, encode_voter_config,
};

use super::{
    Coordinator, InternalEvent, MAX_ENTRIES_PER_BATCH, PendingReplace, PendingSwitchover, ReplaceStage, SwitchoverStage,
};

impl<A: ReplicatedApp> Coordinator<A> {
    pub(super) fn begin_switchover(&mut self, target: Option<u32>, reply: oneshot::Sender<Result<u32, ReplError>>) {
        if self.pending_switchover.is_some() {
            let _ = reply.send(Err(ReplError::Fenced));
            return;
        }
        let ReplRole::Primary { epoch } = self.core.role() else {
            let hint = match self.core.role() {
                ReplRole::Follower { primary, .. } => primary,
                _ => None,
            };
            let _ = reply.send(Err(ReplError::NotPrimary { hint }));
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
        self.drive_peer(target_id, true);
        self.maybe_progress_switchover();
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
        let group = self.cfg.group.clone();
        let self_id = self.cfg.node_id;
        let evt_tx = self.evt_tx.clone();

        if let Some(pub_ref) = self.primary_pub.take() {
            pub_ref.unpublish();
        }
        let pending = std::mem::take(&mut self.pending_proposals);
        for (_, p) in pending {
            let _ = p.reply.send(Err(ReplError::NotPrimary { hint: Some(target.node_id) }));
        }
        let _ = self.core.step_down(None, Some(target.node_id));
        self.publish_role();
        self.reset_election_deadline();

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
                let _ = send_peer_request(&cluster, &target.node_name, &group, &req, grace).await;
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
            let hint = match self.core.role() {
                ReplRole::Follower { primary, .. } => primary,
                _ => None,
            };
            let _ = reply.send(Err(ReplError::NotPrimary { hint }));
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
        self.drive_peer(new_id, true);
        self.maybe_progress_replace();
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
        if self.election_in_flight || self.core.role().is_primary() || !self.core.is_voter(self.cfg.node_id) {
            return;
        }
        self.election_in_flight = true;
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
            epoch_hint: self.core.current_epoch() + 1,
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

    pub(super) async fn handle_event(&mut self, evt: InternalEvent) {
        match evt {
            InternalEvent::Rpc { req, reply } => self.handle_rpc(req, reply).await,
            InternalEvent::LeaseChanged(snap) => self.handle_lease_changed(snap),
            InternalEvent::ElectionStage1 { attempt, outcome } => self.handle_election_stage1(attempt, outcome),
            InternalEvent::VotesCollected { epoch, won, max_epoch } => {
                self.handle_votes_collected(epoch, won, max_epoch).await;
            }
            InternalEvent::PrimaryWalDurable { epoch, up_to_seq } => {
                if self.core.role() == (ReplRole::Primary { epoch }) {
                    if self.core.on_primary_durable(up_to_seq).is_some() {
                        self.apply_newly_committed().await;
                    }
                    self.drive_all_peers(false);
                    self.maybe_progress_switchover();
                    self.maybe_progress_replace();
                }
            }
            InternalEvent::FollowerWalDurable { epoch, match_seq, leader_commit, reply } => {
                if self.core.current_epoch() == epoch {
                    if self.core.on_follower_durable(match_seq, leader_commit).is_some() {
                        self.apply_newly_committed().await;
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
                } else if let Some(r) = reply {
                    let resp = PeerResponse::Append(AppendResp {
                        follower_id: self.cfg.node_id,
                        epoch: self.core.current_epoch(),
                        success: false,
                        match_seq: 0,
                        conflict_seq: 0,
                        conflict_epoch: 0,
                        need_snapshot: false,
                    });
                    let _ = r.send(encode_response(&resp));
                }
            }
            InternalEvent::PeerAppendDone { peer_id, req_id, result } => {
                self.handle_peer_append_done(peer_id, req_id, result).await;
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
                self.handle_voter_cas_done(epoch, next_voters, old_id, result).await;
            }
        }
    }

    fn handle_lease_changed(&mut self, snap: LeaseSnapshot) {
        if let Some(bytes) = snap.value
            && let Some(vc) = decode_voter_config(bytes)
        {
            let _ = self.core.apply_voter_config(vc);
        }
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
                        self.publish_role();
                        self.lease_guard = Some(Arc::new(guard));
                        let wal_sync = self.wal.enqueue(Some(hard), None, Vec::new());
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
                            let (won, max_epoch) = run_stage2(params).await;
                            let _ = evt_tx.send(InternalEvent::VotesCollected { epoch, won, max_epoch }).await;
                        });
                    }
                    Err(_) => {
                        self.election_in_flight = false;
                        tokio::spawn(async move {
                            let _ = guard.release().await;
                        });
                        self.reset_election_deadline();
                    }
                }
            }
            Stage1Outcome::Held { holder } => {
                self.election_in_flight = false;
                if let Some(name) = holder
                    && let Some(v) = self.core.voters().voter_by_name(&name)
                {
                    self.core.note_primary_hint(Some(v.node_id));
                    self.publish_role();
                }
                self.reset_election_deadline();
            }
            Stage1Outcome::HigherEpoch(e) => {
                self.election_in_flight = false;
                if let Some(hard) = self.core.observe_epoch(e) {
                    let _ = self.wal.enqueue(Some(hard), None, Vec::new());
                }
                self.publish_role();
                self.reset_election_deadline();
            }
            Stage1Outcome::NotVoter(vc) => {
                self.election_in_flight = false;
                let _ = self.core.apply_voter_config(vc);
                self.publish_role();
                self.reset_election_deadline();
            }
            Stage1Outcome::Failed => {
                self.election_in_flight = false;
                self.reset_election_deadline();
            }
        }
    }

    async fn handle_votes_collected(&mut self, epoch: u64, won: bool, max_epoch: u64) {
        self.election_in_flight = false;
        let valid_lease = self.lease_guard.as_ref().is_some_and(|g| g.is_valid() && g.epoch() == epoch);
        if !won || !valid_lease || self.core.role() != (ReplRole::Candidate { epoch }) {
            self.clear_primary_resources(ReplError::Fenced);
            let higher = (max_epoch > self.core.current_epoch()).then_some(max_epoch);
            if let Some(hard) = self.core.step_down(higher, None) {
                let _ = self.wal.enqueue(Some(hard), None, Vec::new());
            }
            self.publish_role();
            self.reset_election_deadline();
            return;
        }

        match self.core.become_primary(epoch) {
            Ok(barrier) => {
                let barrier_seq = barrier.seq;
                self.entry_cache.insert(barrier_seq, barrier.clone());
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

                if let Ok(rx) = self.wal.enqueue(None, None, vec![barrier]) {
                    let evt_tx = self.evt_tx.clone();
                    tokio::spawn(async move {
                        if rx.wait_durable().await.is_ok() {
                            let _ =
                                evt_tx.send(InternalEvent::PrimaryWalDurable { epoch, up_to_seq: barrier_seq }).await;
                        }
                    });
                }
                self.drive_all_peers(true);
            }
            Err(_) => {
                self.clear_primary_resources(ReplError::Fenced);
                let _ = self.core.step_down(None, None);
                self.publish_role();
                self.reset_election_deadline();
            }
        }
    }

    async fn handle_rpc(&mut self, req: PeerRequest, reply: Option<Reply>) {
        match req {
            PeerRequest::PreVote(pv) => {
                let allow_disrupt =
                    !self.core.role().is_primary() && self.last_primary_contact.elapsed() >= self.cfg.election_silence;
                let resp = PeerResponse::PreVote(self.core.handle_pre_vote(&pv, allow_disrupt));
                if let Some(r) = reply {
                    let _ = r.send(encode_response(&resp));
                }
            }
            PeerRequest::Vote(v) => {
                let res = self.core.handle_vote(&v);
                if res.stepped_down {
                    self.clear_primary_resources(ReplError::Fenced);
                }
                self.publish_role();
                if res.resp.granted {
                    self.reset_election_deadline();
                }
                let resp_bytes = encode_response(&PeerResponse::Vote(res.resp));
                if let Some(hard) = res.write_meta {
                    if let Ok(rx) = self.wal.enqueue(Some(hard), None, Vec::new()) {
                        tokio::spawn(async move {
                            if rx.wait_durable().await.is_ok()
                                && let Some(r) = reply
                            {
                                let _ = r.send(resp_bytes);
                            }
                        });
                    }
                } else if let Some(r) = reply {
                    let _ = r.send(resp_bytes);
                }
            }
            PeerRequest::Append(append_req) => {
                let primary_id = append_req.primary_id;
                let req_epoch = append_req.epoch;
                match self.core.handle_append(&append_req) {
                    AppendHandleResult::Reject { resp, stepped_down, write_meta } => {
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
                            if let Ok(rx) = self.wal.enqueue(Some(hard), None, Vec::new()) {
                                tokio::spawn(async move {
                                    if rx.wait_durable().await.is_ok()
                                        && let Some(r) = reply
                                    {
                                        let _ = r.send(resp_bytes);
                                    }
                                });
                            }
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
                        if stepped_down {
                            self.clear_primary_resources(ReplError::Fenced);
                        }
                        self.last_primary_contact = Instant::now();
                        self.reset_election_deadline();
                        self.publish_role();
                        self.complete_switchover(primary_id, epoch);

                        if let Some(keep) = truncate_after {
                            self.entry_cache.retain(|&s, _| s <= keep);
                        }
                        for entry in &append {
                            self.entry_cache.insert(entry.seq, entry.clone());
                        }

                        if write_meta.is_none()
                            && truncate_after.is_none()
                            && append.is_empty()
                            && self.core.local_durable_seq() >= match_seq
                        {
                            if self.core.on_follower_durable(match_seq, leader_commit).is_some() {
                                self.apply_newly_committed().await;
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
                        } else if let Ok(rx) = self.wal.enqueue(write_meta, truncate_after, append) {
                            let evt_tx = self.evt_tx.clone();
                            tokio::spawn(async move {
                                if rx.wait_durable().await.is_ok() {
                                    let _ = evt_tx
                                        .send(InternalEvent::FollowerWalDurable {
                                            epoch,
                                            match_seq,
                                            leader_commit,
                                            reply,
                                        })
                                        .await;
                                }
                            });
                        }
                    }
                }
            }
            PeerRequest::Switchover(sw) => {
                let accepted = sw.target_id == self.cfg.node_id
                    && self.core.is_voter(self.cfg.node_id)
                    && !self.core.role().is_primary()
                    && sw.from_epoch >= self.core.current_epoch();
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
                if snap.epoch < self.core.current_epoch() {
                    if let Some(r) = reply {
                        let resp = PeerResponse::InstallSnapshot(InstallSnapshotResp {
                            follower_id: self.cfg.node_id,
                            epoch: self.core.current_epoch(),
                            installed_seq: 0,
                            ok: false,
                        });
                        let _ = r.send(encode_response(&resp));
                    }
                    return;
                }
                if snap.epoch > self.core.current_epoch() {
                    self.clear_primary_resources(ReplError::Fenced);
                    let _ = self.core.step_down(Some(snap.epoch), Some(snap.primary_id));
                    self.publish_role();
                }
                self.last_primary_contact = Instant::now();
                self.reset_election_deadline();
                let res = self.app.bootstrap_snapshot(&snap.primary_name).await;
                let (ok, installed_seq) = match res {
                    Ok(seq) if seq > 0 => {
                        if let Some(hard) = self.core.install_snapshot(seq, snap.snapshot_epoch)
                            && let Ok(sync) = self.wal.enqueue(Some(hard), None, Vec::new())
                        {
                            let _ = sync.wait_durable().await;
                        }
                        self.entry_cache.retain(|&s, _| s > seq);
                        let _ = self.commit_tx.send_if_modified(|cur| {
                            if *cur < seq {
                                *cur = seq;
                                true
                            } else {
                                false
                            }
                        });
                        (true, seq)
                    }
                    _ => (false, 0),
                };
                if let Some(r) = reply {
                    let resp = PeerResponse::InstallSnapshot(InstallSnapshotResp {
                        follower_id: self.cfg.node_id,
                        epoch: self.core.current_epoch(),
                        installed_seq,
                        ok,
                    });
                    let _ = r.send(encode_response(&resp));
                }
            }
        }
    }

    pub(super) fn drive_all_peers(&mut self, force_heartbeat: bool) {
        for peer_id in self.core.peer_ids() {
            self.drive_peer(peer_id, force_heartbeat);
        }
    }

    fn drive_peer(&mut self, peer_id: u32, force_heartbeat: bool) {
        let mut forced = force_heartbeat;
        while let Some(plan) = self.core.plan_peer_send(peer_id, forced, MAX_ENTRIES_PER_BATCH) {
            forced = false;
            let Some(peer) = self.core.peer(peer_id) else { break };
            let peer_name = peer.voter.node_name.clone();
            let cluster = self.cluster.clone();
            let group = self.cfg.group.clone();
            let primary_id = self.cfg.node_id;
            let primary_incarnation = self.cfg.incarnation;
            let max_batch_bytes =
                self.cfg.max_batch_bytes.min(cluster.max_frame(Lane::Live).saturating_sub(256).max(1024));
            let rpc_timeout = self.cfg.election_silence.max(Duration::from_millis(400));
            let wal = self.wal.clone();
            let evt_tx = self.evt_tx.clone();

            match plan {
                SendPlan::Append { req_id, epoch, prev_seq, prev_epoch, start_seq, end_seq, leader_commit } => {
                    tokio::spawn(async move {
                        let entries = match wal.read_entries(start_seq, end_seq, max_batch_bytes).await {
                            Ok(entries) => entries,
                            Err(_) => {
                                let _ = evt_tx
                                    .send(InternalEvent::PeerAppendDone {
                                        peer_id,
                                        req_id,
                                        result: Err(ClusterError::Closed),
                                    })
                                    .await;
                                return;
                            }
                        };
                        let req = PeerRequest::Append(AppendReq {
                            epoch,
                            primary_id,
                            primary_incarnation,
                            prev_seq,
                            prev_epoch,
                            leader_commit,
                            entries,
                        });
                        let result = send_peer_request(&cluster, &peer_name, &group, &req, rpc_timeout).await;
                        let _ = evt_tx.send(InternalEvent::PeerAppendDone { peer_id, req_id, result }).await;
                    });
                }
                SendPlan::Heartbeat { req_id, epoch, prev_seq, prev_epoch, leader_commit } => {
                    tokio::spawn(async move {
                        let req = PeerRequest::Append(AppendReq {
                            epoch,
                            primary_id,
                            primary_incarnation,
                            prev_seq,
                            prev_epoch,
                            leader_commit,
                            entries: Vec::new(),
                        });
                        let result = send_peer_request(&cluster, &peer_name, &group, &req, rpc_timeout).await;
                        let _ = evt_tx.send(InternalEvent::PeerAppendDone { peer_id, req_id, result }).await;
                    });
                }
                SendPlan::NeedSnapshot { epoch, snapshot_seq, snapshot_epoch } => {
                    let primary_name = self.cluster.identity().node_id.clone();
                    tokio::spawn(async move {
                        let req = PeerRequest::InstallSnapshot(InstallSnapshotReq {
                            epoch,
                            primary_id,
                            primary_name,
                            snapshot_seq,
                            snapshot_epoch,
                        });
                        let result = send_peer_request(&cluster, &peer_name, &group, &req, rpc_timeout).await;
                        let _ = evt_tx.send(InternalEvent::PeerAppendDone { peer_id, req_id: 0, result }).await;
                    });
                    break;
                }
            }
        }
    }

    async fn handle_peer_append_done(&mut self, peer_id: u32, req_id: u64, result: Result<PeerResponse, ClusterError>) {
        match result {
            Ok(PeerResponse::Append(resp)) => match self.core.on_append_resp(peer_id, req_id, &resp) {
                AppendRespOutcome::StepDown { new_epoch: _, hard } => {
                    self.clear_primary_resources(ReplError::Fenced);
                    let _ = self.wal.enqueue(Some(hard), None, Vec::new());
                    self.publish_role();
                    self.reset_election_deadline();
                }
                AppendRespOutcome::Acked { match_seq: _, committed } => {
                    if committed.is_some() {
                        self.apply_newly_committed().await;
                        self.drive_all_peers(false);
                    } else {
                        self.drive_peer(peer_id, false);
                    }
                    self.maybe_progress_switchover();
                    self.maybe_progress_replace();
                }
                AppendRespOutcome::Backtracked { .. } => {
                    self.drive_peer(peer_id, false);
                }
                AppendRespOutcome::Ignored => {}
            },
            Ok(PeerResponse::InstallSnapshot(resp)) => {
                if resp.epoch > self.core.current_epoch() {
                    self.clear_primary_resources(ReplError::Fenced);
                    if let Some(hard) = self.core.observe_epoch(resp.epoch) {
                        let _ = self.wal.enqueue(Some(hard), None, Vec::new());
                    }
                    self.publish_role();
                    self.reset_election_deadline();
                } else if resp.ok && resp.installed_seq > 0 {
                    if self.core.on_snapshot_installed(peer_id, resp.installed_seq).is_some() {
                        self.apply_newly_committed().await;
                    }
                    self.drive_peer(peer_id, false);
                }
            }
            _ => {
                self.core.on_peer_rpc_error(peer_id, req_id);
            }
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
