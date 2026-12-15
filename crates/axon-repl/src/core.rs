//! I/O-free pure replication state machine.
//!
//! Tracks hard state, log index, quorum commit advancement with the `EpochStart` barrier,
//! sliding-window pipelined replication per peer, log-prefix matching and rollback, and voter
//! membership transitions without any clock or runtime dependency.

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
    pub in_flight: Vec<(u64, InFlightSlice)>,
    pub snapshot: SnapshotSend,
}

/// Where a peer's `InstallSnapshot` stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SnapshotSend {
    Idle,
    /// The request id in flight: nothing else goes to the peer until it is answered.
    InFlight(u64),
    /// The last one failed: the next goes on a heartbeat tick, not on every new entry.
    Failed,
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
            in_flight: Vec::new(),
            snapshot: SnapshotSend::Idle,
        }
    }

    #[inline]
    fn remove_in_flight(&mut self, req_id: u64) -> bool {
        if let Some(pos) = self.in_flight.iter().position(|(id, _)| *id == req_id) {
            self.in_flight.swap_remove(pos);
            true
        } else {
            false
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SendPlan {
    Append { req_id: u64, epoch: u64, prev_seq: u64, prev_epoch: u64, start_seq: u64, end_seq: u64, leader_commit: u64 },
    Heartbeat { req_id: u64, epoch: u64, prev_seq: u64, prev_epoch: u64, leader_commit: u64 },
    NeedSnapshot { req_id: u64, epoch: u64, snapshot_seq: u64, snapshot_epoch: u64 },
}

/// What [`Core::install_snapshot`] changed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InstalledSnapshot {
    /// To write, with the WAL floor moved to its `snapshot_seq`.
    pub hard: HardState,
    /// The entries above the floor did not continue the snapshot and went: truncate them in the WAL first.
    pub truncate: bool,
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
    /// The sender's claim does not hold with what this replica knows: nothing changed, and nothing is answered.
    Unverified,
}

/// A message's claim to lead, or to stand for election, at an epoch, judged by [`Core::claim`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Claim {
    /// Below this replica's epoch: refused, with the epoch in the answer.
    Stale,
    /// The lease service has shown the epoch, and no other member holding it.
    Backed,
    /// Not shown by the voters or the lease as this replica last read them.
    Unverified,
}

/// What [`Core::hear_epoch`] made of an answer's epoch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Heard {
    Current,
    /// This replica stepped down to it: the hard state to write.
    Newer(HardState),
    Unbacked,
}

/// What [`Core::follow`] did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Follow {
    Stale,
    Unverified,
    Now { stepped_down: bool, write_meta: Option<HardState> },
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
    peers: Vec<PeerProgress>,
    next_req_id: u64,
    /// The highest epoch of the group's lease this replica has read from the lease service or been granted.
    lease_epoch: u64,
    /// The member last seen holding the lease at `lease_epoch`, if a read named one: a quorum read may not.
    lease_holder: Option<String>,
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
            peers: Vec::new(),
            next_req_id: 1,
            lease_epoch: 0,
            lease_holder: None,
        }
    }

    /// Notes the group's lease as the lease service shows it: held by `holder` at `epoch`, or by none. What this
    /// replica knows of it only grows, so a late or stale report changes nothing.
    pub fn note_lease(&mut self, holder: Option<&str>, epoch: u64) {
        if epoch > self.lease_epoch {
            self.lease_epoch = epoch;
            self.lease_holder = holder.map(str::to_owned);
        } else if epoch == self.lease_epoch
            && let Some(holder) = holder
            && self.lease_holder.as_deref() != Some(holder)
        {
            self.lease_holder = Some(holder.to_owned());
        }
    }

    /// Whether the member `from` is the voter `id`.
    #[inline]
    pub fn voter_named(&self, from: &str, id: u32) -> bool {
        self.voters.voter_by_name(from).is_some_and(|v| v.node_id == id)
    }

    /// Whether `epoch` is at most one the lease service has shown this replica.
    #[inline]
    pub fn lease_backs(&self, epoch: u64) -> bool {
        epoch <= self.lease_epoch
    }

    /// Raises this replica's epoch to `epoch`, which must be one the lease service has shown: the one place an epoch
    /// from a peer is taken. A higher one, from a member or a reply, is no news of a lease and is not remembered.
    fn raise_epoch(&mut self, epoch: u64) -> bool {
        if epoch <= self.hard.current_epoch || !self.lease_backs(epoch) {
            return false;
        }
        self.hard.current_epoch = epoch;
        self.hard.voted_for = None;
        true
    }

    /// Whether this replica's epoch is above every one the lease service has shown it: one stored before epochs were
    /// bounded by the lease, or not yet confirmed by a read since this start.
    #[inline]
    fn ungranted(&self) -> bool {
        self.hard.current_epoch > self.lease_epoch
    }

    /// Takes a quorum read of the lease, held by `holder` at `epoch`, or by none. Lease epochs only grow, so a held
    /// lease's epoch is the newest granted: an epoch here above it and above the log's last was never granted, and
    /// gives way to the higher of the two, with the vote cast in it. Returns the hard state to write.
    pub fn lease_read(&mut self, holder: Option<&str>, epoch: u64) -> Option<HardState> {
        let ungranted = self.ungranted();
        self.note_lease(holder, epoch);
        let floor = epoch.max(self.last_epoch());
        if holder.is_none() || !ungranted || self.hard.current_epoch <= floor {
            return None;
        }
        self.hard.current_epoch = floor;
        self.hard.voted_for = None;
        let _ = self.step_down(None, None);
        Some(self.hard)
    }

    /// Judges the claim `(id, epoch)` of a message that came from `from`, the authenticated node of its session,
    /// never from its body. `from` must be the voter `id`, or, unless `voter`, the lease's holder while `id` names no
    /// voter (a primary that replaced itself). At this replica's epoch or above, `epoch` must be one the lease service
    /// has shown, and not the newest one while it shows another member holding it.
    pub fn claim(&self, from: &str, id: u32, epoch: u64, voter: bool) -> Claim {
        let holder = self.lease_holder.as_deref() == Some(from);
        let named = match self.voters.voter_by_name(from) {
            Some(v) => v.node_id == id,
            None => !voter && holder && !self.voters.contains(id),
        };
        if !named {
            return Claim::Unverified;
        }
        if epoch < self.hard.current_epoch {
            // Below an epoch no read backs, the lease is read first: that epoch may never have been granted.
            return if self.ungranted() { Claim::Unverified } else { Claim::Stale };
        }
        let held_by_another = epoch == self.lease_epoch && self.lease_holder.is_some() && !holder;
        if self.lease_backs(epoch) && !held_by_another { Claim::Backed } else { Claim::Unverified }
    }

    /// Follows the primary `primary_id`, the member `from`, at `epoch` once its claim is backed; the epoch raised
    /// is to be written before an answer.
    pub fn follow(&mut self, from: &str, primary_id: u32, epoch: u64) -> Follow {
        match self.claim(from, primary_id, epoch, false) {
            Claim::Stale => return Follow::Stale,
            Claim::Unverified => return Follow::Unverified,
            Claim::Backed => {}
        }
        let stepped_down = !matches!(self.role, ReplRole::Follower { .. });
        Follow::Now { stepped_down, write_meta: self.step_down(Some(epoch), Some(primary_id)) }
    }

    #[inline]
    pub fn hard_state(&self) -> HardState {
        self.hard
    }

    /// The last compacted entry: the log holds the entries after it.
    #[inline]
    pub fn log_floor(&self) -> u64 {
        self.hard.snapshot_seq
    }

    #[inline]
    pub fn current_epoch(&self) -> u64 {
        self.hard.current_epoch
    }

    #[inline]
    pub fn role(&self) -> ReplRole {
        self.role
    }

    #[inline]
    pub fn voters(&self) -> &VoterConfig {
        &self.voters
    }

    #[inline]
    pub fn is_voter(&self, node_id: u32) -> bool {
        self.voters.contains(node_id)
    }

    #[inline]
    pub fn last_seq(&self) -> u64 {
        self.hard.snapshot_seq + self.entry_epochs.len() as u64
    }

    #[inline]
    pub fn last_epoch(&self) -> u64 {
        self.entry_epochs.last().copied().unwrap_or(self.hard.snapshot_epoch)
    }

    #[inline]
    pub fn local_durable_seq(&self) -> u64 {
        self.local_durable_seq
    }

    #[inline]
    pub fn commit_index(&self) -> u64 {
        self.commit_index
    }

    #[inline]
    pub fn applied_index(&self) -> u64 {
        self.applied_index
    }

    #[inline]
    pub fn set_applied_index(&mut self, applied: u64) {
        if applied > self.applied_index {
            self.applied_index = applied.min(self.commit_index);
        }
    }

    #[inline]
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
        self.entry_epochs.get((seq - self.hard.snapshot_seq - 1) as usize).copied()
    }

    /// Standard log completeness comparison: higher last epoch wins, tie-broken by higher last seq.
    #[inline]
    pub fn log_up_to_date(&self, cand_epoch: u64, cand_seq: u64) -> bool {
        (cand_epoch, cand_seq) >= (self.last_epoch(), self.last_seq())
    }

    pub fn peer_ids(&self) -> Vec<u32> {
        self.peers.iter().map(|p| p.voter.node_id).collect()
    }

    #[inline]
    pub(crate) fn peers_slice(&self) -> &[PeerProgress] {
        &self.peers
    }

    #[inline]
    pub(crate) fn min_peer_match_seq(&self) -> u64 {
        self.peers.iter().map(|p| p.match_seq).min().unwrap_or(self.local_durable_seq)
    }

    #[inline]
    fn peer_pos(&self, peer_id: u32) -> Option<usize> {
        self.peers.iter().position(|p| p.voter.node_id == peer_id)
    }

    #[inline]
    pub fn peer(&self, peer_id: u32) -> Option<&PeerProgress> {
        self.peers.iter().find(|p| p.voter.node_id == peer_id)
    }

    #[inline]
    fn peer_mut(&mut self, peer_id: u32) -> Option<&mut PeerProgress> {
        self.peers.iter_mut().find(|p| p.voter.node_id == peer_id)
    }

    /// Drops the entries through `through_seq`, which the application has persisted, and makes it the log floor.
    ///
    /// `Ok(None)` at or below the floor. Refused past the entries applied, committed and durable here: the floor is
    /// where a restart begins, so an entry below it must never be needed again.
    pub fn compact_to(&mut self, through_seq: u64) -> Result<Option<HardState>, ReplError> {
        let base = self.hard.snapshot_seq;
        if through_seq <= base {
            return Ok(None);
        }
        let applied = self.applied_index.min(self.commit_index).min(self.local_durable_seq);
        if through_seq > applied {
            return Err(ReplError::NotApplied { seq: through_seq, applied });
        }
        let snapshot_epoch = self.epoch_at(through_seq).ok_or(ReplError::NotApplied { seq: through_seq, applied })?;
        self.move_floor(through_seq, snapshot_epoch);
        Ok(Some(self.hard))
    }

    /// Makes `seq` the floor, dropping the entries through it.
    fn move_floor(&mut self, seq: u64, epoch: u64) {
        let dropped = (seq - self.hard.snapshot_seq) as usize;
        self.entry_epochs.drain(..dropped.min(self.entry_epochs.len()));
        self.hard.snapshot_seq = seq;
        self.hard.snapshot_epoch = epoch;
    }

    /// Takes the primary's log floor `(snapshot_seq, snapshot_epoch)` as this replica's, once
    /// `bootstrap_snapshot` has brought the application to `applied_seq`, at or above it.
    ///
    /// The entries above the floor stay when the entry at the floor is the primary's; otherwise they go. The
    /// application may be ahead of the floor: the entries up to `applied_seq` still come from the primary, with their
    /// epochs, and are not applied again.
    pub fn install_snapshot(
        &mut self,
        snapshot_seq: u64,
        snapshot_epoch: u64,
        applied_seq: u64,
    ) -> Option<InstalledSnapshot> {
        if snapshot_seq <= self.hard.snapshot_seq || applied_seq < snapshot_seq {
            return None;
        }
        let keep = self.epoch_at(snapshot_seq) == Some(snapshot_epoch);
        let truncate = !keep && self.last_seq() > snapshot_seq;
        if !keep {
            self.entry_epochs.clear();
        }
        self.move_floor(snapshot_seq, snapshot_epoch);
        self.local_durable_seq = self.local_durable_seq.min(self.last_seq()).max(snapshot_seq);
        self.commit_index = self.commit_index.max(snapshot_seq);
        self.applied_index = self.applied_index.max(applied_seq);
        Some(InstalledSnapshot { hard: self.hard, truncate })
    }

    /// Adopts a newer consensus-committed [`VoterConfig`].
    pub fn apply_voter_config(&mut self, cfg: VoterConfig) -> Option<u64> {
        if !self.voters.voters.is_empty() && cfg.version <= self.voters.version {
            return None;
        }
        self.voters = cfg;
        if self.role.is_primary() {
            let next_default = self.last_seq() + 1;
            let mut old_peers = std::mem::take(&mut self.peers);
            let mut updated = Vec::with_capacity(self.voters.voters.len());
            for voter in &self.voters.voters {
                if voter.node_id == self.node_id {
                    continue;
                }
                if let Some(pos) = old_peers.iter().position(|p| p.voter.node_id == voter.node_id) {
                    let mut existing = old_peers.swap_remove(pos);
                    existing.voter = voter.clone();
                    existing.is_voter = true;
                    updated.push(existing);
                } else {
                    updated.push(PeerProgress::new(voter.clone(), true, next_default));
                }
            }
            for peer in old_peers {
                if !peer.is_voter && !updated.iter().any(|p| p.voter.node_id == peer.voter.node_id) {
                    updated.push(peer);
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
        if let Some(existing) = self.peer_mut(voter.node_id) {
            existing.voter = voter;
            return;
        }
        let next = self.hard.snapshot_seq + 1;
        self.peers.push(PeerProgress::new(voter, false, next));
    }

    pub fn remove_learner(&mut self, node_id: u32) {
        if let Some(pos) = self.peers.iter().position(|p| p.voter.node_id == node_id && !p.is_voter) {
            self.peers.swap_remove(pos);
        }
    }

    pub fn step_down(&mut self, new_epoch: Option<u64>, primary_hint: Option<u32>) -> Option<HardState> {
        let meta_changed = new_epoch.is_some_and(|epoch| self.raise_epoch(epoch));
        self.role = ReplRole::Follower { primary: primary_hint, epoch: self.hard.current_epoch };
        self.peers.clear();
        meta_changed.then_some(self.hard)
    }

    pub fn note_primary_hint(&mut self, primary_id: Option<u32>) {
        if let ReplRole::Follower { primary, .. } = &mut self.role {
            *primary = primary_id;
        }
    }

    /// Takes the epoch of a peer's answer. A higher one the lease service has shown ends this replica's term; one it
    /// never showed is no news of a newer primary, and the caller takes the answer as a failed call: the lease guard
    /// tells whether this replica still leads.
    pub fn hear_epoch(&mut self, epoch: u64) -> Heard {
        if epoch <= self.hard.current_epoch {
            Heard::Current
        } else if self.lease_backs(epoch) {
            Heard::Newer(self.step_down(Some(epoch), None).unwrap_or(self.hard))
        } else {
            Heard::Unbacked
        }
    }

    /// Transitions into `Candidate { epoch }` after acquiring a lease at `epoch`.
    pub fn begin_candidate(&mut self, epoch: u64) -> Result<HardState, ReplError> {
        // `epoch` was just granted, so it is the lease's newest: one here at or above it was never granted.
        if epoch <= self.hard.current_epoch && !(self.ungranted() && self.last_epoch() < epoch) {
            return Err(ReplError::Fenced);
        }
        let Some(me) = self.voters.voter(self.node_id) else {
            return Err(ReplError::NotPrimary { hint: None });
        };
        let me = me.node_name.clone();
        self.note_lease(Some(&me), epoch);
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
        self.peers.clear();
        let peer_count = self.voters.voters.len().saturating_sub(1);
        if self.peers.capacity() < peer_count {
            self.peers.reserve(peer_count - self.peers.capacity());
        }
        for voter in &self.voters.voters {
            if voter.node_id != self.node_id {
                self.peers.push(PeerProgress::new(voter.clone(), true, barrier_seq));
            }
        }
        Ok(LogEntry { seq: barrier_seq, epoch, kind: EntryKind::EpochStart, payload: Bytes::new() })
    }

    /// Appends a user payload to the primary's in-memory log; caller must persist to WAL.
    #[inline]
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

    /// Rolls back uncommitted, unpersisted entries beyond `keep_seq` (never rolling back past `local_durable_seq`).
    pub(crate) fn rollback_unpersisted(&mut self, keep_seq: u64) {
        let floor = keep_seq.max(self.local_durable_seq).max(self.hard.snapshot_seq);
        let keep_len = (floor - self.hard.snapshot_seq) as usize;
        if keep_len < self.entry_epochs.len() {
            self.entry_epochs.truncate(keep_len);
        }
    }

    /// Records local WAL durability on the primary and advances `commit_index` if a quorum now holds a current-epoch entry.
    #[inline]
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
        let n = self.voters.voters.len();
        if n == 0 {
            return None;
        }
        let voter_match = |id: u32| {
            if id == self.node_id { self.local_durable_seq } else { self.peer(id).map_or(0, |p| p.match_seq) }
        };
        let candidate = if n == 1 {
            voter_match(self.voters.voters[0].node_id)
        } else if n <= 16 {
            let mut buf = [0u64; 16];
            for (i, v) in self.voters.voters.iter().enumerate() {
                buf[i] = voter_match(v.node_id);
            }
            if n == 3 {
                let (a, b, c) = (buf[0], buf[1], buf[2]);
                a.max(b).min(b.max(c)).min(a.max(c))
            } else {
                let slice = &mut buf[..n];
                slice.sort_unstable();
                slice[(n - 1) / 2]
            }
        } else {
            let mut matches: Vec<u64> = self.voters.voters.iter().map(|v| voter_match(v.node_id)).collect();
            matches.sort_unstable();
            matches[(matches.len() - 1) / 2]
        };
        let candidate = candidate.min(self.local_durable_seq);
        if candidate > self.commit_index && self.epoch_at(candidate) == Some(epoch) {
            self.commit_index = candidate;
            return Some(candidate);
        }
        None
    }

    /// Plans the next pipelined append batch or heartbeat to `peer_id` up to `local_durable_seq`.
    pub fn plan_peer_send(
        &mut self,
        peer_id: u32,
        force_heartbeat: bool,
        max_entries_per_batch: usize,
    ) -> Option<SendPlan> {
        self.plan_peer_send_limit(peer_id, force_heartbeat, max_entries_per_batch, self.local_durable_seq)
    }

    /// Plans the next pipelined append batch up to `max_send_seq` (allowing parallel local WAL + peer replication).
    pub(crate) fn plan_peer_send_pipelined(
        &mut self,
        peer_id: u32,
        force_heartbeat: bool,
        max_entries_per_batch: usize,
        max_send_seq: u64,
    ) -> Option<SendPlan> {
        let cap = max_send_seq.min(self.last_seq());
        self.plan_peer_send_limit(peer_id, force_heartbeat, max_entries_per_batch, cap)
    }

    fn plan_peer_send_limit(
        &mut self,
        peer_id: u32,
        force_heartbeat: bool,
        max_entries_per_batch: usize,
        send_cap: u64,
    ) -> Option<SendPlan> {
        let ReplRole::Primary { epoch } = self.role else { return None };
        let max_in_flight = self.max_in_flight;
        let base_seq = self.hard.snapshot_seq;
        let base_epoch = self.hard.snapshot_epoch;
        let commit_index = self.commit_index;

        let pos = self.peer_pos(peer_id)?;
        let peer = &self.peers[pos];
        let limit = if peer.probing { 1 } else { max_in_flight };
        if peer.in_flight.len() >= limit || matches!(peer.snapshot, SnapshotSend::InFlight(_)) {
            return None;
        }
        let next_seq = peer.next_seq;
        let last_sent_commit = peer.last_sent_commit;
        let in_flight_empty = peer.in_flight.is_empty();

        if next_seq <= send_cap {
            if next_seq <= base_seq {
                if self.peers[pos].snapshot == SnapshotSend::Failed && !force_heartbeat {
                    return None;
                }
                let req_id = self.next_req_id;
                self.next_req_id += 1;
                self.peers[pos].snapshot = SnapshotSend::InFlight(req_id);
                return Some(SendPlan::NeedSnapshot {
                    req_id,
                    epoch,
                    snapshot_seq: base_seq,
                    snapshot_epoch: base_epoch,
                });
            }
            let batch_len = max_entries_per_batch.max(1) as u64;
            let end_seq = (next_seq + batch_len - 1).min(send_cap);
            let prev_seq = next_seq - 1;
            let prev_epoch = self.epoch_at(prev_seq).unwrap_or(0);
            let req_id = self.next_req_id;
            self.next_req_id += 1;
            let peer = &mut self.peers[pos];
            peer.in_flight.push((req_id, InFlightSlice { start_seq: next_seq, end_seq }));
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

        if force_heartbeat || (last_sent_commit < commit_index && in_flight_empty) {
            let prev_seq = next_seq.saturating_sub(1).min(send_cap);
            let prev_epoch = self.epoch_at(prev_seq).unwrap_or(0);
            let req_id = self.next_req_id;
            self.next_req_id += 1;
            let peer = &mut self.peers[pos];
            peer.in_flight.push((req_id, InFlightSlice { start_seq: prev_seq, end_seq: prev_seq }));
            peer.last_sent_commit = commit_index;
            return Some(SendPlan::Heartbeat { req_id, epoch, prev_seq, prev_epoch, leader_commit: commit_index });
        }

        None
    }

    pub fn on_append_resp(&mut self, peer_id: u32, req_id: u64, resp: &AppendResp) -> AppendRespOutcome {
        match self.hear_epoch(resp.epoch) {
            Heard::Current => {}
            Heard::Newer(hard) => return AppendRespOutcome::StepDown { new_epoch: resp.epoch, hard },
            Heard::Unbacked => {
                self.on_peer_rpc_error(peer_id, req_id);
                return AppendRespOutcome::Ignored;
            }
        }
        let ReplRole::Primary { epoch } = self.role else {
            return AppendRespOutcome::Ignored;
        };
        if resp.epoch < epoch {
            return AppendRespOutcome::Ignored;
        }
        let Some(pos) = self.peer_pos(peer_id) else {
            return AppendRespOutcome::Ignored;
        };
        if !self.peers[pos].remove_in_flight(req_id) {
            return AppendRespOutcome::Ignored;
        }

        if resp.success {
            let peer = &mut self.peers[pos];
            peer.probing = false;
            peer.match_seq = peer.match_seq.max(resp.match_seq);
            peer.next_seq = peer.next_seq.max(peer.match_seq + 1);
            let match_seq = peer.match_seq;
            let committed = self.advance_commit();
            return AppendRespOutcome::Acked { match_seq, committed };
        }

        // Prefix mismatch: cancel pipelined slices and backtrack rapidly.
        let new_next = self.compute_backtrack(resp.conflict_seq, resp.conflict_epoch);
        let peer = &mut self.peers[pos];
        peer.in_flight.clear();
        peer.probing = true;
        peer.next_seq = new_next;
        if resp.conflict_seq > 0 {
            peer.match_seq = peer.match_seq.min(new_next.saturating_sub(1));
        }
        AppendRespOutcome::Backtracked { next_seq: new_next }
    }

    /// The answer to the `InstallSnapshot` `req_id`: the follower's new log floor, or `None` when it took none. After
    /// a failure the next one waits for a heartbeat tick.
    pub fn on_snapshot_resp(&mut self, peer_id: u32, req_id: u64, installed_seq: Option<u64>) -> Option<u64> {
        let peer = self.peer_mut(peer_id)?;
        if peer.snapshot != SnapshotSend::InFlight(req_id) {
            return None;
        }
        let Some(installed_seq) = installed_seq.filter(|&seq| seq > 0) else {
            peer.snapshot = SnapshotSend::Failed;
            return None;
        };
        peer.snapshot = SnapshotSend::Idle;
        peer.in_flight.clear();
        peer.probing = false;
        peer.match_seq = peer.match_seq.max(installed_seq);
        peer.next_seq = peer.next_seq.max(installed_seq + 1);
        self.advance_commit()
    }

    pub fn on_peer_rpc_error(&mut self, peer_id: u32, req_id: u64) {
        let Some(peer) = self.peer_mut(peer_id) else { return };
        if peer.snapshot == SnapshotSend::InFlight(req_id) {
            peer.snapshot = SnapshotSend::Failed;
        } else if peer.remove_in_flight(req_id) {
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
        let pos = self.entry_epochs.partition_point(|&e| e <= conflict_epoch);
        let last_of_epoch = if pos > 0 && self.entry_epochs[pos - 1] == conflict_epoch {
            Some(self.hard.snapshot_seq + pos as u64)
        } else {
            // The epoch ends at or below the floor: from there on only a snapshot.
            (conflict_epoch == self.hard.snapshot_epoch).then_some(self.hard.snapshot_seq)
        };
        match last_of_epoch {
            Some(seq) => (seq + 1).min(conflict_seq).max(1),
            None => conflict_seq.max(1),
        }
    }

    fn first_seq_of_epoch(&self, epoch: u64, up_to: u64) -> u64 {
        if up_to <= self.hard.snapshot_seq + 1 {
            return up_to.max(1);
        }
        let end_idx = ((up_to - self.hard.snapshot_seq) as usize).min(self.entry_epochs.len());
        let start_idx = self.entry_epochs[..end_idx].partition_point(|&e| e < epoch);
        (self.hard.snapshot_seq + 1 + start_idx as u64).min(up_to).max(1)
    }

    /// Evaluates a pre-vote request without mutating durable hard state. Epochs are not compared: the candidate's
    /// comes from the lease it must win next, and a voter's own may be one stored before epochs were bounded.
    pub fn handle_pre_vote(&self, from: &str, req: &PreVoteReq, allow_disrupt: bool) -> PreVoteResp {
        let granted = allow_disrupt
            && self.voter_named(from, req.candidate_id)
            && self.log_up_to_date(req.last_log_epoch, req.last_log_seq);
        PreVoteResp { voter_id: self.node_id, current_epoch: self.hard.current_epoch, granted }
    }

    /// Evaluates a formal fenced vote request from the member `from`; caller MUST persist `write_meta` durably before
    /// replying. `None` when the candidate's [claim](Self::claim) does not hold: nothing changed.
    pub fn handle_vote(&mut self, from: &str, req: &VoteReq) -> Option<VoteHandleResult> {
        match self.claim(from, req.candidate_id, req.epoch, true) {
            Claim::Unverified => return None,
            Claim::Stale => {
                return Some(VoteHandleResult {
                    resp: VoteResp { voter_id: self.node_id, epoch: self.hard.current_epoch, granted: false },
                    stepped_down: false,
                    write_meta: None,
                });
            }
            Claim::Backed => {}
        }

        let leading = !matches!(self.role, ReplRole::Follower { .. });
        let mut meta_changed = req.epoch > self.hard.current_epoch && self.step_down(Some(req.epoch), None).is_some();
        let stepped_down = meta_changed && leading;

        let can_vote = self.hard.voted_for.is_none() || self.hard.voted_for == Some(req.candidate_id);
        let granted = can_vote && self.log_up_to_date(req.last_log_epoch, req.last_log_seq);
        if granted && self.hard.voted_for != Some(req.candidate_id) {
            self.hard.voted_for = Some(req.candidate_id);
            meta_changed = true;
        }

        Some(VoteHandleResult {
            resp: VoteResp { voter_id: self.node_id, epoch: self.hard.current_epoch, granted },
            stepped_down,
            write_meta: meta_changed.then_some(self.hard),
        })
    }

    #[inline]
    fn reject_append(
        &self,
        conflict_seq: u64,
        conflict_epoch: u64,
        stepped_down: bool,
        write_meta: Option<HardState>,
    ) -> AppendHandleResult {
        AppendHandleResult::Reject {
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
            write_meta,
        }
    }

    fn validate_append_prefix(
        &mut self,
        from: &str,
        epoch: u64,
        primary_id: u32,
        prev_seq: u64,
        prev_epoch: u64,
    ) -> Result<(bool, Option<HardState>), AppendHandleResult> {
        let (stepped_down, write_meta) = match self.follow(from, primary_id, epoch) {
            Follow::Stale => return Err(self.reject_append(0, 0, false, None)),
            Follow::Unverified => return Err(AppendHandleResult::Unverified),
            Follow::Now { stepped_down, write_meta } => (stepped_down, write_meta),
        };

        if prev_seq > self.last_seq() {
            return Err(self.reject_append(self.last_seq() + 1, 0, stepped_down, write_meta));
        }

        if prev_seq >= self.hard.snapshot_seq && prev_seq > 0 {
            let local_prev_epoch = self.epoch_at(prev_seq);
            if local_prev_epoch != Some(prev_epoch) {
                let conflict_epoch = local_prev_epoch.unwrap_or(0);
                let conflict_seq = self.first_seq_of_epoch(conflict_epoch, prev_seq);
                return Err(self.reject_append(conflict_seq, conflict_epoch, stepped_down, write_meta));
            }
        }

        Ok((stepped_down, write_meta))
    }

    /// Reconciles incoming `entries` against `self.entry_epochs`, returning `(truncate_after, first_append_idx)`
    /// or `Err(())` if entry sequence numbers are non-contiguous.
    fn merge_entry_epochs(&mut self, prev_seq: u64, entries: &[LogEntry]) -> Result<(Option<u64>, Option<usize>), ()> {
        if prev_seq == self.last_seq() && prev_seq >= self.hard.snapshot_seq {
            let orig_len = self.entry_epochs.len();
            self.entry_epochs.reserve(entries.len());
            let mut expected = prev_seq;
            for entry in entries {
                let Some(next) = expected.checked_add(1) else {
                    self.entry_epochs.truncate(orig_len);
                    return Err(());
                };
                expected = next;
                if entry.seq != expected {
                    self.entry_epochs.truncate(orig_len);
                    return Err(());
                }
                self.entry_epochs.push(entry.epoch);
            }
            return Ok((None, (!entries.is_empty()).then_some(0)));
        }

        // Validate full contiguity before mutating entry_epochs or local_durable_seq.
        let mut expected_seq = prev_seq;
        for entry in entries {
            let Some(next) = expected_seq.checked_add(1) else { return Err(()) };
            expected_seq = next;
            if entry.seq != expected_seq {
                return Err(());
            }
        }

        let mut truncate_after: Option<u64> = None;
        let mut first_append_idx: Option<usize> = None;

        for (idx, entry) in entries.iter().enumerate() {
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
                self.entry_epochs.truncate((keep - self.hard.snapshot_seq) as usize);
                self.local_durable_seq = self.local_durable_seq.min(keep);
                truncate_after = Some(keep);
                first_append_idx.get_or_insert(idx);
                self.entry_epochs.push(entry.epoch);
            } else {
                first_append_idx.get_or_insert(idx);
                self.entry_epochs.push(entry.epoch);
            }
        }
        Ok((truncate_after, first_append_idx))
    }

    /// Evaluates an incoming `AppendReq` that came from the member `from`, taking its entries without cloning when it
    /// is accepted; refused [`Unverified`](AppendHandleResult::Unverified), `req` is left as it came.
    ///
    /// Caller MUST execute the returned WAL operations and await durability before sending
    /// `AppendResp { success: true }` or calling [`Self::on_follower_durable`].
    pub fn handle_append(&mut self, from: &str, req: &mut AppendReq) -> AppendHandleResult {
        let (stepped_down, write_meta) =
            match self.validate_append_prefix(from, req.epoch, req.primary_id, req.prev_seq, req.prev_epoch) {
                Ok(v) => v,
                Err(reject) => return reject,
            };
        // A primary writes entries of its epoch or older: one above it is no entry it wrote.
        let merged = if req.entries.iter().any(|e| e.epoch > req.epoch) {
            Err(())
        } else {
            self.merge_entry_epochs(req.prev_seq, &req.entries)
        };
        let (truncate_after, first_idx) = match merged {
            Ok(v) => v,
            Err(()) => return self.reject_append(self.last_seq() + 1, 0, stepped_down, write_meta),
        };
        // Below the floor the log is committed, so it is the primary's: an older batch does not lower the match.
        let match_seq = (req.prev_seq + req.entries.len() as u64).max(self.hard.snapshot_seq);
        let append = match first_idx {
            Some(0) => std::mem::take(&mut req.entries),
            Some(start) => req.entries.split_off(start),
            None => Vec::new(),
        };
        AppendHandleResult::Accept {
            epoch: req.epoch,
            stepped_down,
            write_meta,
            truncate_after,
            append,
            match_seq,
            leader_commit: req.leader_commit,
        }
    }

    /// Marks follower WAL entries durable up to `durable_seq` and advances follower `commit_index`.
    #[inline]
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
            return Err(ReplError::NotPrimary { hint: self.role.primary_hint() });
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
                let ma = self.peer(a.node_id).map_or(0, |p| p.match_seq);
                let mb = self.peer(b.node_id).map_or(0, |p| p.match_seq);
                ma.cmp(&mb).then_with(|| b.node_id.cmp(&a.node_id))
            })
            .cloned()
            .ok_or(ReplError::QuorumUnavailable)
    }

    #[inline]
    pub fn peer_match_seq(&self, peer_id: u32) -> u64 {
        if peer_id == self.node_id {
            return self.local_durable_seq;
        }
        self.peer(peer_id).map_or(0, |p| p.match_seq)
    }
}

#[cfg(test)]
mod tests;
