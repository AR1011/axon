use bytes::{Buf, BufMut, Bytes, BytesMut};

use crate::config::{Voter, VoterConfig};

pub const REPL_PROTOCOL: u64 = 0x4158_4f4e_5245_504c;
pub const REPL_SCHEMA: u16 = 1;

const META_VERSION: u8 = 1;
const VOTER_CONFIG_VERSION: u8 = 1;

const TAG_PRE_VOTE: u8 = 1;
const TAG_VOTE: u8 = 2;
const TAG_APPEND: u8 = 3;
const TAG_SWITCHOVER: u8 = 4;
const TAG_INSTALL_SNAPSHOT: u8 = 5;

/// Kind of replicated WAL entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum EntryKind {
    /// User payload passed to [`crate::ReplicatedApp::apply_committed`].
    Data = 0,
    /// Internal epoch barrier written when a primary takes leadership; never delivered to the app.
    EpochStart = 1,
}

impl EntryKind {
    fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Data),
            1 => Some(Self::EpochStart),
            _ => None,
        }
    }
}

/// One replicated log entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogEntry {
    pub seq: u64,
    pub epoch: u64,
    pub kind: EntryKind,
    pub payload: Bytes,
}

/// Durable local consensus hard-state stored atomically in a WAL metadata slot.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct HardState {
    pub current_epoch: u64,
    pub voted_for: Option<u32>,
    pub incarnation: u64,
    pub snapshot_seq: u64,
    pub snapshot_epoch: u64,
}

pub fn encode_entry_body(epoch: u64, kind: EntryKind, payload: &[u8]) -> Bytes {
    let mut out = BytesMut::with_capacity(9 + payload.len());
    out.put_u64_le(epoch);
    out.put_u8(kind as u8);
    out.put_slice(payload);
    out.freeze()
}

pub fn decode_entry_body(seq: u64, body: Bytes) -> Option<LogEntry> {
    if body.len() < 9 {
        return None;
    }
    let epoch = u64::from_le_bytes(body[0..8].try_into().ok()?);
    let kind = EntryKind::from_u8(body[8])?;
    let payload = body.slice(9..);
    Some(LogEntry { seq, epoch, kind, payload })
}

pub fn encode_hard_state(hs: HardState) -> Bytes {
    let mut out = BytesMut::with_capacity(38);
    out.put_u8(META_VERSION);
    out.put_u64_le(hs.current_epoch);
    match hs.voted_for {
        Some(v) => {
            out.put_u8(1);
            out.put_u32_le(v);
        }
        None => {
            out.put_u8(0);
            out.put_u32_le(0);
        }
    }
    out.put_u64_le(hs.incarnation);
    out.put_u64_le(hs.snapshot_seq);
    out.put_u64_le(hs.snapshot_epoch);
    out.freeze()
}

pub fn decode_hard_state(mut buf: Bytes) -> Option<HardState> {
    if buf.len() < 38 || buf.get_u8() != META_VERSION {
        return None;
    }
    let current_epoch = buf.get_u64_le();
    let has_vote = buf.get_u8();
    let vote_id = buf.get_u32_le();
    let voted_for = match has_vote {
        0 => None,
        1 => Some(vote_id),
        _ => return None,
    };
    let incarnation = buf.get_u64_le();
    let snapshot_seq = buf.get_u64_le();
    let snapshot_epoch = buf.get_u64_le();
    Some(HardState { current_epoch, voted_for, incarnation, snapshot_seq, snapshot_epoch })
}

pub fn encode_voter(v: &Voter, out: &mut BytesMut) {
    out.put_u32_le(v.node_id);
    out.put_u64_le(v.incarnation);
    let name = v.node_name.as_bytes();
    out.put_u16_le(name.len() as u16);
    out.put_slice(name);
}

pub fn decode_voter(buf: &mut Bytes) -> Option<Voter> {
    if buf.remaining() < 14 {
        return None;
    }
    let node_id = buf.get_u32_le();
    let incarnation = buf.get_u64_le();
    let name_len = buf.get_u16_le() as usize;
    if buf.remaining() < name_len {
        return None;
    }
    let name_bytes = buf.split_to(name_len);
    let node_name = String::from_utf8(name_bytes.to_vec()).ok()?;
    Some(Voter { node_id, incarnation, node_name })
}

pub fn encode_voter_config(cfg: &VoterConfig) -> Bytes {
    let mut sorted = cfg.voters.clone();
    sorted.sort_by_key(|v| v.node_id);
    let mut out = BytesMut::with_capacity(11 + sorted.len() * 24);
    out.put_u8(VOTER_CONFIG_VERSION);
    out.put_u64_le(cfg.version);
    out.put_u16_le(sorted.len() as u16);
    for v in &sorted {
        encode_voter(v, &mut out);
    }
    out.freeze()
}

pub fn decode_voter_config(mut buf: Bytes) -> Option<VoterConfig> {
    if buf.remaining() < 11 || buf.get_u8() != VOTER_CONFIG_VERSION {
        return None;
    }
    let version = buf.get_u64_le();
    let count = buf.get_u16_le() as usize;
    let mut voters = Vec::with_capacity(count);
    for _ in 0..count {
        voters.push(decode_voter(&mut buf)?);
    }
    if buf.has_remaining() {
        return None;
    }
    Some(VoterConfig::normalized(version, voters))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PreVoteReq {
    pub candidate_id: u32,
    pub candidate_incarnation: u64,
    pub epoch_hint: u64,
    pub last_log_epoch: u64,
    pub last_log_seq: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PreVoteResp {
    pub voter_id: u32,
    pub current_epoch: u64,
    pub granted: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VoteReq {
    pub epoch: u64,
    pub candidate_id: u32,
    pub candidate_incarnation: u64,
    pub last_log_epoch: u64,
    pub last_log_seq: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VoteResp {
    pub voter_id: u32,
    pub epoch: u64,
    pub granted: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AppendReq {
    pub epoch: u64,
    pub primary_id: u32,
    pub primary_incarnation: u64,
    pub prev_seq: u64,
    pub prev_epoch: u64,
    pub leader_commit: u64,
    pub entries: Vec<LogEntry>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AppendResp {
    pub follower_id: u32,
    pub epoch: u64,
    pub success: bool,
    pub match_seq: u64,
    pub conflict_seq: u64,
    pub conflict_epoch: u64,
    pub need_snapshot: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SwitchoverReq {
    pub from_epoch: u64,
    pub from_primary_id: u32,
    pub target_id: u32,
    pub last_seq: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SwitchoverResp {
    pub accepted: bool,
    pub current_epoch: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InstallSnapshotReq {
    pub epoch: u64,
    pub primary_id: u32,
    pub primary_name: String,
    pub snapshot_seq: u64,
    pub snapshot_epoch: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InstallSnapshotResp {
    pub follower_id: u32,
    pub epoch: u64,
    pub installed_seq: u64,
    pub ok: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PeerRequest {
    PreVote(PreVoteReq),
    Vote(VoteReq),
    Append(AppendReq),
    Switchover(SwitchoverReq),
    InstallSnapshot(InstallSnapshotReq),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PeerResponse {
    PreVote(PreVoteResp),
    Vote(VoteResp),
    Append(AppendResp),
    Switchover(SwitchoverResp),
    InstallSnapshot(InstallSnapshotResp),
}

pub fn encode_request(req: &PeerRequest) -> Bytes {
    let mut out = BytesMut::with_capacity(64);
    match req {
        PeerRequest::PreVote(r) => {
            out.put_u8(TAG_PRE_VOTE);
            out.put_u32_le(r.candidate_id);
            out.put_u64_le(r.candidate_incarnation);
            out.put_u64_le(r.epoch_hint);
            out.put_u64_le(r.last_log_epoch);
            out.put_u64_le(r.last_log_seq);
        }
        PeerRequest::Vote(r) => {
            out.put_u8(TAG_VOTE);
            out.put_u64_le(r.epoch);
            out.put_u32_le(r.candidate_id);
            out.put_u64_le(r.candidate_incarnation);
            out.put_u64_le(r.last_log_epoch);
            out.put_u64_le(r.last_log_seq);
        }
        PeerRequest::Append(r) => {
            let payload_bytes: usize = r.entries.iter().map(|e| 21 + e.payload.len()).sum();
            out.reserve(49 + payload_bytes);
            out.put_u8(TAG_APPEND);
            out.put_u64_le(r.epoch);
            out.put_u32_le(r.primary_id);
            out.put_u64_le(r.primary_incarnation);
            out.put_u64_le(r.prev_seq);
            out.put_u64_le(r.prev_epoch);
            out.put_u64_le(r.leader_commit);
            out.put_u32_le(r.entries.len() as u32);
            for e in &r.entries {
                out.put_u64_le(e.seq);
                out.put_u64_le(e.epoch);
                out.put_u8(e.kind as u8);
                out.put_u32_le(e.payload.len() as u32);
                out.put_slice(&e.payload);
            }
        }
        PeerRequest::Switchover(r) => {
            out.put_u8(TAG_SWITCHOVER);
            out.put_u64_le(r.from_epoch);
            out.put_u32_le(r.from_primary_id);
            out.put_u32_le(r.target_id);
            out.put_u64_le(r.last_seq);
        }
        PeerRequest::InstallSnapshot(r) => {
            out.put_u8(TAG_INSTALL_SNAPSHOT);
            out.put_u64_le(r.epoch);
            out.put_u32_le(r.primary_id);
            let name = r.primary_name.as_bytes();
            out.put_u16_le(name.len() as u16);
            out.put_slice(name);
            out.put_u64_le(r.snapshot_seq);
            out.put_u64_le(r.snapshot_epoch);
        }
    }
    out.freeze()
}

pub fn decode_request(mut buf: Bytes) -> Option<PeerRequest> {
    if !buf.has_remaining() {
        return None;
    }
    let tag = buf.get_u8();
    match tag {
        TAG_PRE_VOTE => {
            if buf.remaining() != 36 {
                return None;
            }
            Some(PeerRequest::PreVote(PreVoteReq {
                candidate_id: buf.get_u32_le(),
                candidate_incarnation: buf.get_u64_le(),
                epoch_hint: buf.get_u64_le(),
                last_log_epoch: buf.get_u64_le(),
                last_log_seq: buf.get_u64_le(),
            }))
        }
        TAG_VOTE => {
            if buf.remaining() != 36 {
                return None;
            }
            Some(PeerRequest::Vote(VoteReq {
                epoch: buf.get_u64_le(),
                candidate_id: buf.get_u32_le(),
                candidate_incarnation: buf.get_u64_le(),
                last_log_epoch: buf.get_u64_le(),
                last_log_seq: buf.get_u64_le(),
            }))
        }
        TAG_APPEND => {
            if buf.remaining() < 48 {
                return None;
            }
            let epoch = buf.get_u64_le();
            let primary_id = buf.get_u32_le();
            let primary_incarnation = buf.get_u64_le();
            let prev_seq = buf.get_u64_le();
            let prev_epoch = buf.get_u64_le();
            let leader_commit = buf.get_u64_le();
            let count = buf.get_u32_le() as usize;
            let mut entries = Vec::with_capacity(count.min(1024));
            for _ in 0..count {
                if buf.remaining() < 21 {
                    return None;
                }
                let seq = buf.get_u64_le();
                let entry_epoch = buf.get_u64_le();
                let kind = EntryKind::from_u8(buf.get_u8())?;
                let len = buf.get_u32_le() as usize;
                if buf.remaining() < len {
                    return None;
                }
                let payload = buf.split_to(len);
                entries.push(LogEntry { seq, epoch: entry_epoch, kind, payload });
            }
            if buf.has_remaining() {
                return None;
            }
            Some(PeerRequest::Append(AppendReq {
                epoch,
                primary_id,
                primary_incarnation,
                prev_seq,
                prev_epoch,
                leader_commit,
                entries,
            }))
        }
        TAG_SWITCHOVER => {
            if buf.remaining() != 24 {
                return None;
            }
            Some(PeerRequest::Switchover(SwitchoverReq {
                from_epoch: buf.get_u64_le(),
                from_primary_id: buf.get_u32_le(),
                target_id: buf.get_u32_le(),
                last_seq: buf.get_u64_le(),
            }))
        }
        TAG_INSTALL_SNAPSHOT => {
            if buf.remaining() < 30 {
                return None;
            }
            let epoch = buf.get_u64_le();
            let primary_id = buf.get_u32_le();
            let name_len = buf.get_u16_le() as usize;
            if buf.remaining() != name_len + 16 {
                return None;
            }
            let name_bytes = buf.split_to(name_len);
            let primary_name = String::from_utf8(name_bytes.to_vec()).ok()?;
            let snapshot_seq = buf.get_u64_le();
            let snapshot_epoch = buf.get_u64_le();
            Some(PeerRequest::InstallSnapshot(InstallSnapshotReq {
                epoch,
                primary_id,
                primary_name,
                snapshot_seq,
                snapshot_epoch,
            }))
        }
        _ => None,
    }
}

pub fn encode_response(resp: &PeerResponse) -> Bytes {
    let mut out = BytesMut::with_capacity(40);
    match resp {
        PeerResponse::PreVote(r) => {
            out.put_u8(TAG_PRE_VOTE);
            out.put_u32_le(r.voter_id);
            out.put_u64_le(r.current_epoch);
            out.put_u8(u8::from(r.granted));
        }
        PeerResponse::Vote(r) => {
            out.put_u8(TAG_VOTE);
            out.put_u32_le(r.voter_id);
            out.put_u64_le(r.epoch);
            out.put_u8(u8::from(r.granted));
        }
        PeerResponse::Append(r) => {
            out.put_u8(TAG_APPEND);
            out.put_u32_le(r.follower_id);
            out.put_u64_le(r.epoch);
            out.put_u8(u8::from(r.success));
            out.put_u64_le(r.match_seq);
            out.put_u64_le(r.conflict_seq);
            out.put_u64_le(r.conflict_epoch);
            out.put_u8(u8::from(r.need_snapshot));
        }
        PeerResponse::Switchover(r) => {
            out.put_u8(TAG_SWITCHOVER);
            out.put_u8(u8::from(r.accepted));
            out.put_u64_le(r.current_epoch);
        }
        PeerResponse::InstallSnapshot(r) => {
            out.put_u8(TAG_INSTALL_SNAPSHOT);
            out.put_u32_le(r.follower_id);
            out.put_u64_le(r.epoch);
            out.put_u64_le(r.installed_seq);
            out.put_u8(u8::from(r.ok));
        }
    }
    out.freeze()
}

pub fn decode_response(mut buf: Bytes) -> Option<PeerResponse> {
    if !buf.has_remaining() {
        return None;
    }
    let tag = buf.get_u8();
    match tag {
        TAG_PRE_VOTE => {
            if buf.remaining() != 13 {
                return None;
            }
            let voter_id = buf.get_u32_le();
            let current_epoch = buf.get_u64_le();
            let granted = buf.get_u8() != 0;
            Some(PeerResponse::PreVote(PreVoteResp { voter_id, current_epoch, granted }))
        }
        TAG_VOTE => {
            if buf.remaining() != 13 {
                return None;
            }
            let voter_id = buf.get_u32_le();
            let epoch = buf.get_u64_le();
            let granted = buf.get_u8() != 0;
            Some(PeerResponse::Vote(VoteResp { voter_id, epoch, granted }))
        }
        TAG_APPEND => {
            if buf.remaining() != 38 {
                return None;
            }
            let follower_id = buf.get_u32_le();
            let epoch = buf.get_u64_le();
            let success = buf.get_u8() != 0;
            let match_seq = buf.get_u64_le();
            let conflict_seq = buf.get_u64_le();
            let conflict_epoch = buf.get_u64_le();
            let need_snapshot = buf.get_u8() != 0;
            Some(PeerResponse::Append(AppendResp {
                follower_id,
                epoch,
                success,
                match_seq,
                conflict_seq,
                conflict_epoch,
                need_snapshot,
            }))
        }
        TAG_SWITCHOVER => {
            if buf.remaining() != 9 {
                return None;
            }
            let accepted = buf.get_u8() != 0;
            let current_epoch = buf.get_u64_le();
            Some(PeerResponse::Switchover(SwitchoverResp { accepted, current_epoch }))
        }
        TAG_INSTALL_SNAPSHOT => {
            if buf.remaining() != 21 {
                return None;
            }
            let follower_id = buf.get_u32_le();
            let epoch = buf.get_u64_le();
            let installed_seq = buf.get_u64_le();
            let ok = buf.get_u8() != 0;
            Some(PeerResponse::InstallSnapshot(InstallSnapshotResp { follower_id, epoch, installed_seq, ok }))
        }
        _ => None,
    }
}
