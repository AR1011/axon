//! I/O-free pure replication state machine.
//!
//! Tracks hard state, log index, quorum commit advancement with the `EpochStart` barrier,
//! sliding-window pipelined replication per peer, log-prefix matching and rollback, and voter
//! membership transitions without any clock or runtime dependency.

use std::collections::BTreeMap;

use bytes::Bytes;

use crate::config::{ReplError, ReplRole, Voter, VoterConfig};
use crate::wire::{AppendReq, AppendResp, EntryKind, HardState, LogEntry, PreVoteReq, PreVoteResp, VoteReq, VoteResp};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InFlightSlice {
    pub start_seq: u64,
    pub end_seq: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PeerProgress {
    pub voter: Voter,
    pub is_voter: bool,
    pub next_seq: u64,
    pub match_seq: u64,
    pub last_sent_commit: u64,
    pub probing: bool,
    pub in_flight: BTreeMap<u64, InFlightSlice>,
}

impl PeerProgress {
    fn new(voter: Voter, is_voter: bool, next_seq: u64) -> Self {
        Self {
            voter,
            is_voter,
            next_seq: next_seq.max(1),
            match_seq: 0,
            last_sent_commit: 0,
            probing: true,
            in_flight: BTreeMap::new(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SendPlan {
    Append { req_id: u64, epoch: u64, prev_seq: u64, prev_epoch: u64, start_seq: u64, end_seq: u64, leader_commit: u64 },
    Heartbeat { req_id: u64, epoch: u64, prev_seq: u64, prev_epoch: u64, leader_commit: u64 },
    NeedSnapshot { epoch: u64, snapshot_seq: u64, snapshot_epoch: u64 },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AppendRespOutcome {
    Ignored,
    StepDown { new_epoch: u64, hard: HardState },
    Acked { match_seq: u64, committed: Option<u64> },
    Backtracked { next_seq: u64 },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AppendHandleResult {
    Reject {
        resp: AppendResp,
        stepped_down: bool,
        write_meta: Option<HardState>,
    },
    Accept {
        epoch: u64,
        stepped_down: bool,
        write_meta: Option<HardState>,
        truncate_after: Option<u64>,
        append: Vec<LogEntry>,
        match_seq: u64,
        leader_commit: u64,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VoteHandleResult {
    pub resp: VoteResp,
    pub stepped_down: bool,
    pub write_meta: Option<HardState>,
}

/// Pure deterministic state machine for one replica of a replication group.
#[derive(Clone, Debug)]
pub struct Core {
    node_id: u32,
    max_in_flight: usize,
    hard: HardState,
    role: ReplRole,
    voters: VoterConfig,
    /// Epoch of each log entry starting at `hard.snapshot_seq + 1`.
    entry_epochs: Vec<u64>,
    local_durable_seq: u64,
    commit_index: u64,
    applied_index: u64,
    peers: BTreeMap<u32, PeerProgress>,
    next_req_id: u64,
}

impl Core {
    pub fn new(
        node_id: u32,
        incarnation: u64,
        max_in_flight: usize,
        mut hard: HardState,
        voters: VoterConfig,
        entry_epochs: Vec<u64>,
    ) -> Self {
        hard.incarnation = incarnation;
        let base_seq = hard.snapshot_seq;
        let last_seq = base_seq + entry_epochs.len() as u64;
        let epoch = hard.current_epoch;
        Self {
            node_id,
            max_in_flight: max_in_flight.max(1),
            hard,
            role: ReplRole::Follower { primary: None, epoch },
            voters,
            entry_epochs,
            local_durable_seq: last_seq,
            commit_index: base_seq,
            applied_index: base_seq,
            peers: BTreeMap::new(),
            next_req_id: 1,
        }
    }

    #[cfg(test)]
    pub fn hard_state(&self) -> HardState {
        self.hard
    }

    pub fn current_epoch(&self) -> u64 {
        self.hard.current_epoch
    }

    pub fn role(&self) -> ReplRole {
        self.role
    }

    pub fn voters(&self) -> &VoterConfig {
        &self.voters
    }

    pub fn is_voter(&self, node_id: u32) -> bool {
        self.voters.contains(node_id)
    }

    pub fn last_seq(&self) -> u64 {
        self.hard.snapshot_seq + self.entry_epochs.len() as u64
    }

    pub fn last_epoch(&self) -> u64 {
        self.entry_epochs.last().copied().unwrap_or(self.hard.snapshot_epoch)
    }

    pub fn local_durable_seq(&self) -> u64 {
        self.local_durable_seq
    }

    pub fn commit_index(&self) -> u64 {
        self.commit_index
    }

    pub fn applied_index(&self) -> u64 {
        self.applied_index
    }

    pub fn set_applied_index(&mut self, applied: u64) {
        if applied > self.applied_index {
            self.applied_index = applied.min(self.commit_index);
        }
    }

    pub fn epoch_at(&self, seq: u64) -> Option<u64> {
        if seq == 0 {
            return Some(0);
        }
        if seq == self.hard.snapshot_seq {
            return Some(self.hard.snapshot_epoch);
        }
        if seq < self.hard.snapshot_seq {
            return None;
        }
        let idx = (seq - self.hard.snapshot_seq - 1) as usize;
        self.entry_epochs.get(idx).copied()
    }

    /// Standard log completeness comparison: higher last epoch wins, tie-broken by higher last seq.
    pub fn log_up_to_date(&self, cand_epoch: u64, cand_seq: u64) -> bool {
        (cand_epoch, cand_seq) >= (self.last_epoch(), self.last_seq())
    }

    pub fn peer_ids(&self) -> Vec<u32> {
        self.peers.keys().copied().collect()
    }

    pub fn peer(&self, peer_id: u32) -> Option<&PeerProgress> {
        self.peers.get(&peer_id)
    }

    /// Installs a snapshot boundary after `bootstrap_snapshot` completes.
    pub fn install_snapshot(&mut self, snapshot_seq: u64, snapshot_epoch: u64) -> Option<HardState> {
        if snapshot_seq <= self.hard.snapshot_seq {
            return None;
        }
        if snapshot_seq >= self.last_seq() {
            self.entry_epochs.clear();
        } else {
            let drop_count = (snapshot_seq - self.hard.snapshot_seq) as usize;
            self.entry_epochs.drain(..drop_count);
        }
        self.hard.snapshot_seq = snapshot_seq;
        self.hard.snapshot_epoch = snapshot_epoch;
        self.local_durable_seq = self.local_durable_seq.max(snapshot_seq);
        self.commit_index = self.commit_index.max(snapshot_seq);
        self.applied_index = self.applied_index.max(snapshot_seq);
        Some(self.hard)
    }

    /// Adopts a newer consensus-committed [`VoterConfig`].
    pub fn apply_voter_config(&mut self, cfg: VoterConfig) -> Option<u64> {
        if !self.voters.voters.is_empty() && cfg.version <= self.voters.version {
            return None;
        }
        self.voters = cfg;
        if self.role.is_primary() {
            let next_default = self.last_seq() + 1;
            let mut updated = BTreeMap::new();
            for voter in &self.voters.voters {
                if voter.node_id == self.node_id {
                    continue;
                }
                if let Some(mut existing) = self.peers.remove(&voter.node_id) {
                    existing.voter = voter.clone();
                    existing.is_voter = true;
                    updated.insert(voter.node_id, existing);
                } else {
                    updated.insert(voter.node_id, PeerProgress::new(voter.clone(), true, next_default));
                }
            }
            for (id, peer) in std::mem::take(&mut self.peers) {
                if !peer.is_voter {
                    updated.entry(id).or_insert(peer);
                }
            }
            self.peers = updated;
            return self.advance_commit();
        }
        None
    }

    pub fn add_learner(&mut self, voter: Voter) {
        if !self.role.is_primary() || voter.node_id == self.node_id {
            return;
        }
        if let Some(existing) = self.peers.get_mut(&voter.node_id) {
            existing.voter = voter;
            return;
        }
        let next = self.hard.snapshot_seq + 1;
        self.peers.insert(voter.node_id, PeerProgress::new(voter, false, next));
    }

    pub fn remove_learner(&mut self, node_id: u32) {
        if let Some(p) = self.peers.get(&node_id)
            && !p.is_voter
        {
            self.peers.remove(&node_id);
        }
    }

    pub fn step_down(&mut self, new_epoch: Option<u64>, primary_hint: Option<u32>) -> Option<HardState> {
        let mut meta_changed = false;
        if let Some(epoch) = new_epoch
            && epoch > self.hard.current_epoch
        {
            self.hard.current_epoch = epoch;
            self.hard.voted_for = None;
            meta_changed = true;
        }
        let epoch = self.hard.current_epoch;
        self.role = ReplRole::Follower { primary: primary_hint, epoch };
        self.peers.clear();
        meta_changed.then_some(self.hard)
    }

    pub fn note_primary_hint(&mut self, primary_id: Option<u32>) {
        if let ReplRole::Follower { primary, .. } = &mut self.role {
            *primary = primary_id;
        }
    }

    pub fn observe_epoch(&mut self, epoch: u64) -> Option<HardState> {
        if epoch > self.hard.current_epoch {
            return self.step_down(Some(epoch), None);
        }
        None
    }

    /// Transitions into `Candidate { epoch }` after acquiring a lease at `epoch`.
    pub fn begin_candidate(&mut self, epoch: u64) -> Result<HardState, ReplError> {
        if epoch <= self.hard.current_epoch {
            return Err(ReplError::Fenced);
        }
        if !self.voters.contains(self.node_id) {
            return Err(ReplError::NotPrimary { hint: None });
        }
        self.hard.current_epoch = epoch;
        self.hard.voted_for = Some(self.node_id);
        self.role = ReplRole::Candidate { epoch };
        self.peers.clear();
        Ok(self.hard)
    }

    /// Transitions from `Candidate { epoch }` into `Primary { epoch }` and appends the `EpochStart` barrier.
    pub fn become_primary(&mut self, epoch: u64) -> Result<LogEntry, ReplError> {
        if self.role != (ReplRole::Candidate { epoch }) {
            return Err(ReplError::Fenced);
        }
        if !self.voters.contains(self.node_id) {
            return Err(ReplError::NotPrimary { hint: None });
        }
        self.role = ReplRole::Primary { epoch };
        let barrier_seq = self.last_seq() + 1;
        self.entry_epochs.push(epoch);
        let next_default = barrier_seq;
        self.peers.clear();
        for voter in &self.voters.voters {
            if voter.node_id != self.node_id {
                self.peers.insert(voter.node_id, PeerProgress::new(voter.clone(), true, next_default));
            }
        }
        Ok(LogEntry { seq: barrier_seq, epoch, kind: EntryKind::EpochStart, payload: Bytes::new() })
    }

    /// Appends a user payload to the primary's in-memory log; caller must persist to WAL.
    pub fn propose_local(&mut self, epoch: u64, payload: Bytes) -> Result<LogEntry, ReplError> {
        match self.role {
            ReplRole::Primary { epoch: cur } if cur == epoch => {
                let seq = self.last_seq() + 1;
                self.entry_epochs.push(epoch);
                Ok(LogEntry { seq, epoch, kind: EntryKind::Data, payload })
            }
            ReplRole::Primary { epoch: cur } => Err(ReplError::EpochMismatch { expected: cur, actual: epoch }),
            ReplRole::Follower { primary, .. } => Err(ReplError::NotPrimary { hint: primary }),
            ReplRole::Candidate { .. } => Err(ReplError::NotPrimary { hint: None }),
        }
    }

    /// Records local WAL durability on the primary and advances `commit_index` if a quorum now holds a current-epoch entry.
    pub fn on_primary_durable(&mut self, durable_seq: u64) -> Option<u64> {
        self.local_durable_seq = self.local_durable_seq.max(durable_seq).min(self.last_seq());
        self.advance_commit()
    }

    /// Advances `commit_index` when a majority of voters durably hold an entry from the current primary epoch.
    ///
    /// Enforces the Figure 8 / `EpochStart` barrier rule: entries from earlier epochs are never committed
    /// directly by replication count alone; they commit indirectly once a current-epoch entry commits.
    pub fn advance_commit(&mut self) -> Option<u64> {
        let ReplRole::Primary { epoch } = self.role else { return None };
        if self.voters.voters.is_empty() {
            return None;
        }
        let mut matches: Vec<u64> = self
            .voters
            .voters
            .iter()
            .map(|v| {
                if v.node_id == self.node_id {
                    self.local_durable_seq
                } else {
                    self.peers.get(&v.node_id).map_or(0, |p| p.match_seq)
                }
            })
            .collect();
        matches.sort_unstable();
        let quorum_idx = (matches.len().saturating_sub(1)) / 2;
        let candidate = matches[quorum_idx];
        if candidate > self.commit_index && self.epoch_at(candidate) == Some(epoch) {
            self.commit_index = candidate;
            return Some(candidate);
        }
        None
    }

    /// Plans the next pipelined append batch or heartbeat to `peer_id`.
    pub fn plan_peer_send(
        &mut self,
        peer_id: u32,
        force_heartbeat: bool,
        max_entries_per_batch: usize,
    ) -> Option<SendPlan> {
        let ReplRole::Primary { epoch } = self.role else { return None };
        let max_in_flight = self.max_in_flight;
        let durable = self.local_durable_seq;
        let base_seq = self.hard.snapshot_seq;
        let base_epoch = self.hard.snapshot_epoch;
        let commit_index = self.commit_index;

        let peer = self.peers.get(&peer_id)?;
        let limit = if peer.probing { 1 } else { max_in_flight };
        if peer.in_flight.len() >= limit {
            return None;
        }
        let next_seq = peer.next_seq;
        let last_sent_commit = peer.last_sent_commit;

        if next_seq <= durable {
            if next_seq <= base_seq {
                return Some(SendPlan::NeedSnapshot { epoch, snapshot_seq: base_seq, snapshot_epoch: base_epoch });
            }
            let batch_len = max_entries_per_batch.max(1) as u64;
            let end_seq = (next_seq + batch_len - 1).min(durable);
            let prev_seq = next_seq - 1;
            let prev_epoch = self.epoch_at(prev_seq).unwrap_or(0);
            let req_id = self.next_req_id;
            self.next_req_id += 1;
            let peer = self.peers.get_mut(&peer_id)?;
            peer.in_flight.insert(req_id, InFlightSlice { start_seq: next_seq, end_seq });
            peer.next_seq = end_seq + 1;
            peer.last_sent_commit = commit_index;
            return Some(SendPlan::Append {
                req_id,
                epoch,
                prev_seq,
                prev_epoch,
                start_seq: next_seq,
                end_seq,
                leader_commit: commit_index,
            });
        }

        if force_heartbeat || (last_sent_commit < commit_index && peer.in_flight.is_empty()) {
            let prev_seq = next_seq.saturating_sub(1).min(durable);
            let prev_epoch = self.epoch_at(prev_seq).unwrap_or(0);
            let req_id = self.next_req_id;
            self.next_req_id += 1;
            let peer = self.peers.get_mut(&peer_id)?;
            peer.in_flight.insert(req_id, InFlightSlice { start_seq: prev_seq, end_seq: prev_seq });
            peer.last_sent_commit = commit_index;
            return Some(SendPlan::Heartbeat { req_id, epoch, prev_seq, prev_epoch, leader_commit: commit_index });
        }

        None
    }

    pub fn on_append_resp(&mut self, peer_id: u32, req_id: u64, resp: &AppendResp) -> AppendRespOutcome {
        if resp.epoch > self.hard.current_epoch {
            let new_epoch = resp.epoch;
            let hard = self.step_down(Some(new_epoch), None).unwrap_or(self.hard);
            return AppendRespOutcome::StepDown { new_epoch, hard };
        }
        let ReplRole::Primary { epoch } = self.role else {
            return AppendRespOutcome::Ignored;
        };
        if resp.epoch < epoch {
            return AppendRespOutcome::Ignored;
        }
        let Some(peer) = self.peers.get_mut(&peer_id) else {
            return AppendRespOutcome::Ignored;
        };
        if peer.in_flight.remove(&req_id).is_none() {
            return AppendRespOutcome::Ignored;
        }

        if resp.success {
            peer.probing = false;
            peer.match_seq = peer.match_seq.max(resp.match_seq);
            peer.next_seq = peer.next_seq.max(peer.match_seq + 1);
            let match_seq = peer.match_seq;
            let committed = self.advance_commit();
            return AppendRespOutcome::Acked { match_seq, committed };
        }

        // Prefix mismatch: cancel pipelined slices and backtrack rapidly.
        let new_next = self.compute_backtrack(resp.conflict_seq, resp.conflict_epoch);
        let peer = self.peers.get_mut(&peer_id).expect("peer present");
        peer.in_flight.clear();
        peer.probing = true;
        peer.next_seq = new_next;
        if resp.conflict_seq > 0 {
            peer.match_seq = peer.match_seq.min(new_next.saturating_sub(1));
        }
        AppendRespOutcome::Backtracked { next_seq: new_next }
    }

    pub fn on_snapshot_installed(&mut self, peer_id: u32, installed_seq: u64) -> Option<u64> {
        let peer = self.peers.get_mut(&peer_id)?;
        peer.in_flight.clear();
        peer.probing = false;
        peer.match_seq = peer.match_seq.max(installed_seq);
        peer.next_seq = peer.next_seq.max(installed_seq + 1);
        self.advance_commit()
    }

    pub fn on_peer_rpc_error(&mut self, peer_id: u32, req_id: u64) {
        let Some(peer) = self.peers.get_mut(&peer_id) else { return };
        if peer.in_flight.remove(&req_id).is_some() {
            peer.in_flight.clear();
            peer.probing = true;
            peer.next_seq = peer.match_seq + 1;
        }
    }

    fn compute_backtrack(&self, conflict_seq: u64, conflict_epoch: u64) -> u64 {
        if conflict_seq == 0 {
            return self.hard.snapshot_seq + 1;
        }
        if conflict_epoch == 0 {
            return conflict_seq.min(self.local_durable_seq + 1).max(1);
        }
        // Scan backwards for the last local entry matching `conflict_epoch`.
        for offset in (0..self.entry_epochs.len()).rev() {
            if self.entry_epochs[offset] == conflict_epoch {
                let seq = self.hard.snapshot_seq + 1 + offset as u64;
                return (seq + 1).min(conflict_seq).max(1);
            }
        }
        conflict_seq.max(1)
    }

    fn first_seq_of_epoch(&self, epoch: u64, up_to: u64) -> u64 {
        let mut s = up_to;
        while s > self.hard.snapshot_seq + 1 && self.epoch_at(s - 1) == Some(epoch) {
            s -= 1;
        }
        s.max(1)
    }

    /// Evaluates a pre-vote request without mutating durable hard state.
    pub fn handle_pre_vote(&self, req: &PreVoteReq, allow_disrupt: bool) -> PreVoteResp {
        let granted = allow_disrupt
            && req.epoch_hint >= self.hard.current_epoch
            && self.log_up_to_date(req.last_log_epoch, req.last_log_seq);
        PreVoteResp { voter_id: self.node_id, current_epoch: self.hard.current_epoch, granted }
    }

    /// Evaluates a formal fenced vote request; caller MUST persist `write_meta` durably before replying.
    pub fn handle_vote(&mut self, req: &VoteReq) -> VoteHandleResult {
        if req.epoch < self.hard.current_epoch {
            return VoteHandleResult {
                resp: VoteResp { voter_id: self.node_id, epoch: self.hard.current_epoch, granted: false },
                stepped_down: false,
                write_meta: None,
            };
        }

        let mut meta_changed = false;
        let mut stepped_down = false;
        if req.epoch > self.hard.current_epoch {
            stepped_down = !matches!(self.role, ReplRole::Follower { .. });
            self.hard.current_epoch = req.epoch;
            self.hard.voted_for = None;
            self.role = ReplRole::Follower { primary: None, epoch: req.epoch };
            self.peers.clear();
            meta_changed = true;
        }

        let can_vote = self.hard.voted_for.is_none() || self.hard.voted_for == Some(req.candidate_id);
        let granted = can_vote && self.log_up_to_date(req.last_log_epoch, req.last_log_seq);
        if granted && self.hard.voted_for != Some(req.candidate_id) {
            self.hard.voted_for = Some(req.candidate_id);
            meta_changed = true;
        }

        VoteHandleResult {
            resp: VoteResp { voter_id: self.node_id, epoch: self.hard.current_epoch, granted },
            stepped_down,
            write_meta: meta_changed.then_some(self.hard),
        }
    }

    /// Evaluates an incoming `AppendReq` from a primary.
    ///
    /// Caller MUST execute the returned WAL operations and await durability before sending
    /// `AppendResp { success: true }` or calling [`Self::on_follower_durable`].
    pub fn handle_append(&mut self, req: &AppendReq) -> AppendHandleResult {
        if req.epoch < self.hard.current_epoch {
            return AppendHandleResult::Reject {
                resp: AppendResp {
                    follower_id: self.node_id,
                    epoch: self.hard.current_epoch,
                    success: false,
                    match_seq: 0,
                    conflict_seq: 0,
                    conflict_epoch: 0,
                    need_snapshot: false,
                },
                stepped_down: false,
                write_meta: None,
            };
        }

        let mut meta_changed = false;
        let mut stepped_down = false;
        if req.epoch > self.hard.current_epoch {
            stepped_down = !matches!(self.role, ReplRole::Follower { .. });
            self.hard.current_epoch = req.epoch;
            self.hard.voted_for = None;
            meta_changed = true;
        } else if !matches!(self.role, ReplRole::Follower { .. }) {
            stepped_down = true;
        }
        self.role = ReplRole::Follower { primary: Some(req.primary_id), epoch: req.epoch };
        self.peers.clear();

        // Prefix check at (prev_seq, prev_epoch).
        if req.prev_seq > self.last_seq() {
            return AppendHandleResult::Reject {
                resp: AppendResp {
                    follower_id: self.node_id,
                    epoch: self.hard.current_epoch,
                    success: false,
                    match_seq: 0,
                    conflict_seq: self.last_seq() + 1,
                    conflict_epoch: 0,
                    need_snapshot: false,
                },
                stepped_down,
                write_meta: meta_changed.then_some(self.hard),
            };
        }

        if req.prev_seq >= self.hard.snapshot_seq && req.prev_seq > 0 {
            let local_prev_epoch = self.epoch_at(req.prev_seq);
            if local_prev_epoch != Some(req.prev_epoch) {
                let conflict_epoch = local_prev_epoch.unwrap_or(0);
                let conflict_seq = self.first_seq_of_epoch(conflict_epoch, req.prev_seq);
                return AppendHandleResult::Reject {
                    resp: AppendResp {
                        follower_id: self.node_id,
                        epoch: self.hard.current_epoch,
                        success: false,
                        match_seq: 0,
                        conflict_seq,
                        conflict_epoch,
                        need_snapshot: false,
                    },
                    stepped_down,
                    write_meta: meta_changed.then_some(self.hard),
                };
            }
        }

        let mut truncate_after: Option<u64> = None;
        let mut to_append = Vec::new();
        let mut expected_seq = req.prev_seq;

        for entry in &req.entries {
            expected_seq += 1;
            if entry.seq != expected_seq {
                return AppendHandleResult::Reject {
                    resp: AppendResp {
                        follower_id: self.node_id,
                        epoch: self.hard.current_epoch,
                        success: false,
                        match_seq: 0,
                        conflict_seq: self.last_seq() + 1,
                        conflict_epoch: 0,
                        need_snapshot: false,
                    },
                    stepped_down,
                    write_meta: meta_changed.then_some(self.hard),
                };
            }
            if entry.seq <= self.hard.snapshot_seq {
                continue;
            }
            if let Some(existing_epoch) = self.epoch_at(entry.seq) {
                if existing_epoch == entry.epoch {
                    continue;
                }
                debug_assert!(
                    entry.seq > self.commit_index,
                    "log conflict at committed seq {} (commit_index {})",
                    entry.seq,
                    self.commit_index
                );
                let keep = entry.seq - 1;
                let keep_len = (keep - self.hard.snapshot_seq) as usize;
                self.entry_epochs.truncate(keep_len);
                self.local_durable_seq = self.local_durable_seq.min(keep);
                truncate_after = Some(keep);
                self.entry_epochs.push(entry.epoch);
                to_append.push(entry.clone());
            } else {
                self.entry_epochs.push(entry.epoch);
                to_append.push(entry.clone());
            }
        }

        let match_seq = req.prev_seq + req.entries.len() as u64;
        AppendHandleResult::Accept {
            epoch: req.epoch,
            stepped_down,
            write_meta: meta_changed.then_some(self.hard),
            truncate_after,
            append: to_append,
            match_seq,
            leader_commit: req.leader_commit,
        }
    }

    /// Marks follower WAL entries durable up to `durable_seq` and advances follower `commit_index`.
    pub fn on_follower_durable(&mut self, durable_seq: u64, leader_commit: u64) -> Option<u64> {
        self.local_durable_seq = self.local_durable_seq.max(durable_seq).min(self.last_seq());
        let new_commit = leader_commit.min(self.local_durable_seq);
        if new_commit > self.commit_index {
            self.commit_index = new_commit;
            return Some(new_commit);
        }
        None
    }

    /// Selects the switchover target voter (explicitly requested or most caught-up reachable peer).
    pub fn pick_switchover_target(&self, requested: Option<u32>) -> Result<Voter, ReplError> {
        if !self.role.is_primary() {
            let hint = match self.role {
                ReplRole::Follower { primary, .. } => primary,
                _ => None,
            };
            return Err(ReplError::NotPrimary { hint });
        }
        if let Some(target_id) = requested {
            if target_id == self.node_id {
                return Err(ReplError::Config("cannot switchover to self".into()));
            }
            return self
                .voters
                .voter(target_id)
                .cloned()
                .ok_or_else(|| ReplError::Config(format!("target {target_id} is not a voter")));
        }
        self.voters
            .voters
            .iter()
            .filter(|v| v.node_id != self.node_id)
            .max_by(|a, b| {
                let ma = self.peers.get(&a.node_id).map_or(0, |p| p.match_seq);
                let mb = self.peers.get(&b.node_id).map_or(0, |p| p.match_seq);
                ma.cmp(&mb).then_with(|| b.node_id.cmp(&a.node_id))
            })
            .cloned()
            .ok_or(ReplError::QuorumUnavailable)
    }

    pub fn peer_match_seq(&self, peer_id: u32) -> u64 {
        if peer_id == self.node_id {
            return self.local_durable_seq;
        }
        self.peers.get(&peer_id).map_or(0, |p| p.match_seq)
    }
}

#[cfg(test)]
mod tests;
