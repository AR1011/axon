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

#[inline]
fn read_u16_le(s: &[u8], off: usize) -> u16 {
    u16::from_le_bytes([s[off], s[off + 1]])
}

#[inline]
fn read_u32_le(s: &[u8], off: usize) -> u32 {
    u32::from_le_bytes([s[off], s[off + 1], s[off + 2], s[off + 3]])
}

#[inline]
fn read_u64_le(s: &[u8], off: usize) -> u64 {
    u64::from_le_bytes([s[off], s[off + 1], s[off + 2], s[off + 3], s[off + 4], s[off + 5], s[off + 6], s[off + 7]])
}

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
    #[inline]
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

/// An entry body's bytes besides its payload: the epoch and the kind.
pub(crate) const ENTRY_BODY_HEADER: usize = 9;

/// Encodes one entry body into a reusable `BytesMut` scratch buffer and splits off a frozen `Bytes`.
#[inline]
pub(crate) fn encode_entry_body_into(buf: &mut BytesMut, epoch: u64, kind: EntryKind, payload: &[u8]) -> Bytes {
    buf.reserve(ENTRY_BODY_HEADER + payload.len());
    buf.put_u64_le(epoch);
    buf.put_u8(kind as u8);
    buf.put_slice(payload);
    buf.split().freeze()
}

pub fn decode_entry_body(seq: u64, body: Bytes) -> Option<LogEntry> {
    if body.len() < 9 {
        return None;
    }
    let epoch = read_u64_le(&body, 0);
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

pub fn decode_hard_state(buf: Bytes) -> Option<HardState> {
    if buf.len() < 38 || buf[0] != META_VERSION {
        return None;
    }
    let current_epoch = read_u64_le(&buf, 1);
    let has_vote = buf[9];
    let vote_id = read_u32_le(&buf, 10);
    let voted_for = match has_vote {
        0 => None,
        1 => Some(vote_id),
        _ => return None,
    };
    let incarnation = read_u64_le(&buf, 14);
    let snapshot_seq = read_u64_le(&buf, 22);
    let snapshot_epoch = read_u64_le(&buf, 30);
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
    let node_id = read_u32_le(buf, 0);
    let incarnation = read_u64_le(buf, 4);
    let name_len = read_u16_le(buf, 12) as usize;
    if name_len > buf.remaining() - 14 {
        return None;
    }
    buf.advance(14);
    let name_bytes = buf.split_to(name_len);
    let node_name = String::from_utf8(name_bytes.to_vec()).ok()?;
    Some(Voter { node_id, incarnation, node_name })
}

pub fn encode_voter_config(cfg: &VoterConfig) -> Bytes {
    let already_sorted = cfg.voters.windows(2).all(|w| w[0].node_id <= w[1].node_id);
    let total_bytes: usize = 11 + cfg.voters.iter().map(|v| 14 + v.node_name.len()).sum::<usize>();
    let mut out = BytesMut::with_capacity(total_bytes);
    out.put_u8(VOTER_CONFIG_VERSION);
    out.put_u64_le(cfg.version);
    out.put_u16_le(cfg.voters.len() as u16);
    if already_sorted {
        for v in &cfg.voters {
            encode_voter(v, &mut out);
        }
    } else {
        let mut sorted: Vec<&Voter> = cfg.voters.iter().collect();
        sorted.sort_by_key(|v| v.node_id);
        for v in sorted {
            encode_voter(v, &mut out);
        }
    }
    out.freeze()
}

pub fn decode_voter_config(mut buf: Bytes) -> Option<VoterConfig> {
    if buf.remaining() < 11 || buf[0] != VOTER_CONFIG_VERSION {
        return None;
    }
    let version = read_u64_le(&buf, 1);
    let count = read_u16_le(&buf, 9) as usize;
    buf.advance(11);
    if count > buf.remaining() / 14 {
        return None;
    }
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

/// Encodes an `Append` request directly from borrowed entries without building an intermediate `Vec<LogEntry>`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn encode_append_raw<'a>(
    epoch: u64,
    primary_id: u32,
    primary_incarnation: u64,
    prev_seq: u64,
    prev_epoch: u64,
    leader_commit: u64,
    count: usize,
    entry_wire_bytes: usize,
    entries: impl Iterator<Item = &'a LogEntry>,
) -> Bytes {
    let mut out = BytesMut::with_capacity(49 + entry_wire_bytes);
    out.put_u8(TAG_APPEND);
    out.put_u64_le(epoch);
    out.put_u32_le(primary_id);
    out.put_u64_le(primary_incarnation);
    out.put_u64_le(prev_seq);
    out.put_u64_le(prev_epoch);
    out.put_u64_le(leader_commit);
    out.put_u32_le(count as u32);
    for e in entries {
        out.put_u64_le(e.seq);
        out.put_u64_le(e.epoch);
        out.put_u8(e.kind as u8);
        out.put_u32_le(e.payload.len() as u32);
        out.put_slice(&e.payload);
    }
    out.freeze()
}

pub fn encode_request(req: &PeerRequest) -> Bytes {
    match req {
        PeerRequest::PreVote(r) => {
            let mut out = BytesMut::with_capacity(37);
            out.put_u8(TAG_PRE_VOTE);
            out.put_u32_le(r.candidate_id);
            out.put_u64_le(r.candidate_incarnation);
            out.put_u64_le(r.epoch_hint);
            out.put_u64_le(r.last_log_epoch);
            out.put_u64_le(r.last_log_seq);
            out.freeze()
        }
        PeerRequest::Vote(r) => {
            let mut out = BytesMut::with_capacity(37);
            out.put_u8(TAG_VOTE);
            out.put_u64_le(r.epoch);
            out.put_u32_le(r.candidate_id);
            out.put_u64_le(r.candidate_incarnation);
            out.put_u64_le(r.last_log_epoch);
            out.put_u64_le(r.last_log_seq);
            out.freeze()
        }
        PeerRequest::Append(r) => {
            let entry_wire_bytes: usize = r.entries.iter().map(|e| 21 + e.payload.len()).sum();
            encode_append_raw(
                r.epoch,
                r.primary_id,
                r.primary_incarnation,
                r.prev_seq,
                r.prev_epoch,
                r.leader_commit,
                r.entries.len(),
                entry_wire_bytes,
                r.entries.iter(),
            )
        }
        PeerRequest::Switchover(r) => {
            let mut out = BytesMut::with_capacity(25);
            out.put_u8(TAG_SWITCHOVER);
            out.put_u64_le(r.from_epoch);
            out.put_u32_le(r.from_primary_id);
            out.put_u32_le(r.target_id);
            out.put_u64_le(r.last_seq);
            out.freeze()
        }
        PeerRequest::InstallSnapshot(r) => {
            let name = r.primary_name.as_bytes();
            let mut out = BytesMut::with_capacity(31 + name.len());
            out.put_u8(TAG_INSTALL_SNAPSHOT);
            out.put_u64_le(r.epoch);
            out.put_u32_le(r.primary_id);
            out.put_u16_le(name.len() as u16);
            out.put_slice(name);
            out.put_u64_le(r.snapshot_seq);
            out.put_u64_le(r.snapshot_epoch);
            out.freeze()
        }
    }
}

pub fn decode_request(mut buf: Bytes) -> Option<PeerRequest> {
    if buf.is_empty() {
        return None;
    }
    let tag = buf[0];
    buf.advance(1);
    match tag {
        TAG_PRE_VOTE => {
            if buf.len() != 36 {
                return None;
            }
            Some(PeerRequest::PreVote(PreVoteReq {
                candidate_id: read_u32_le(&buf, 0),
                candidate_incarnation: read_u64_le(&buf, 4),
                epoch_hint: read_u64_le(&buf, 12),
                last_log_epoch: read_u64_le(&buf, 20),
                last_log_seq: read_u64_le(&buf, 28),
            }))
        }
        TAG_VOTE => {
            if buf.len() != 36 {
                return None;
            }
            Some(PeerRequest::Vote(VoteReq {
                epoch: read_u64_le(&buf, 0),
                candidate_id: read_u32_le(&buf, 8),
                candidate_incarnation: read_u64_le(&buf, 12),
                last_log_epoch: read_u64_le(&buf, 20),
                last_log_seq: read_u64_le(&buf, 28),
            }))
        }
        TAG_APPEND => {
            if buf.len() < 48 {
                return None;
            }
            let epoch = read_u64_le(&buf, 0);
            let primary_id = read_u32_le(&buf, 8);
            let primary_incarnation = read_u64_le(&buf, 12);
            let prev_seq = read_u64_le(&buf, 20);
            let prev_epoch = read_u64_le(&buf, 28);
            let leader_commit = read_u64_le(&buf, 36);
            let count = read_u32_le(&buf, 44) as usize;
            buf.advance(48);
            if count > buf.len() / 21 {
                return None;
            }
            let mut entries = Vec::with_capacity(count);
            for _ in 0..count {
                if buf.len() < 21 {
                    return None;
                }
                let seq = read_u64_le(&buf, 0);
                let entry_epoch = read_u64_le(&buf, 8);
                let kind = EntryKind::from_u8(buf[16])?;
                let len = read_u32_le(&buf, 17) as usize;
                if len > buf.len() - 21 {
                    return None;
                }
                buf.advance(21);
                let payload = buf.split_to(len);
                entries.push(LogEntry { seq, epoch: entry_epoch, kind, payload });
            }
            if !buf.is_empty() {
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
            if buf.len() != 24 {
                return None;
            }
            Some(PeerRequest::Switchover(SwitchoverReq {
                from_epoch: read_u64_le(&buf, 0),
                from_primary_id: read_u32_le(&buf, 8),
                target_id: read_u32_le(&buf, 12),
                last_seq: read_u64_le(&buf, 16),
            }))
        }
        TAG_INSTALL_SNAPSHOT => {
            if buf.len() < 30 {
                return None;
            }
            let epoch = read_u64_le(&buf, 0);
            let primary_id = read_u32_le(&buf, 8);
            let name_len = read_u16_le(&buf, 12) as usize;
            if buf.len() - 30 != name_len {
                return None;
            }
            buf.advance(14);
            let name_bytes = buf.split_to(name_len);
            let primary_name = String::from_utf8(name_bytes.to_vec()).ok()?;
            let snapshot_seq = read_u64_le(&buf, 0);
            let snapshot_epoch = read_u64_le(&buf, 8);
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
    match resp {
        PeerResponse::PreVote(r) => {
            let mut out = BytesMut::with_capacity(14);
            out.put_u8(TAG_PRE_VOTE);
            out.put_u32_le(r.voter_id);
            out.put_u64_le(r.current_epoch);
            out.put_u8(u8::from(r.granted));
            out.freeze()
        }
        PeerResponse::Vote(r) => {
            let mut out = BytesMut::with_capacity(14);
            out.put_u8(TAG_VOTE);
            out.put_u32_le(r.voter_id);
            out.put_u64_le(r.epoch);
            out.put_u8(u8::from(r.granted));
            out.freeze()
        }
        PeerResponse::Append(r) => {
            let mut out = BytesMut::with_capacity(39);
            out.put_u8(TAG_APPEND);
            out.put_u32_le(r.follower_id);
            out.put_u64_le(r.epoch);
            out.put_u8(u8::from(r.success));
            out.put_u64_le(r.match_seq);
            out.put_u64_le(r.conflict_seq);
            out.put_u64_le(r.conflict_epoch);
            out.put_u8(u8::from(r.need_snapshot));
            out.freeze()
        }
        PeerResponse::Switchover(r) => {
            let mut out = BytesMut::with_capacity(10);
            out.put_u8(TAG_SWITCHOVER);
            out.put_u8(u8::from(r.accepted));
            out.put_u64_le(r.current_epoch);
            out.freeze()
        }
        PeerResponse::InstallSnapshot(r) => {
            let mut out = BytesMut::with_capacity(22);
            out.put_u8(TAG_INSTALL_SNAPSHOT);
            out.put_u32_le(r.follower_id);
            out.put_u64_le(r.epoch);
            out.put_u64_le(r.installed_seq);
            out.put_u8(u8::from(r.ok));
            out.freeze()
        }
    }
}

pub fn decode_response(buf: Bytes) -> Option<PeerResponse> {
    if buf.is_empty() {
        return None;
    }
    match buf[0] {
        TAG_PRE_VOTE => {
            if buf.len() != 14 {
                return None;
            }
            Some(PeerResponse::PreVote(PreVoteResp {
                voter_id: read_u32_le(&buf, 1),
                current_epoch: read_u64_le(&buf, 5),
                granted: buf[13] != 0,
            }))
        }
        TAG_VOTE => {
            if buf.len() != 14 {
                return None;
            }
            Some(PeerResponse::Vote(VoteResp {
                voter_id: read_u32_le(&buf, 1),
                epoch: read_u64_le(&buf, 5),
                granted: buf[13] != 0,
            }))
        }
        TAG_APPEND => {
            if buf.len() != 39 {
                return None;
            }
            Some(PeerResponse::Append(AppendResp {
                follower_id: read_u32_le(&buf, 1),
                epoch: read_u64_le(&buf, 5),
                success: buf[13] != 0,
                match_seq: read_u64_le(&buf, 14),
                conflict_seq: read_u64_le(&buf, 22),
                conflict_epoch: read_u64_le(&buf, 30),
                need_snapshot: buf[38] != 0,
            }))
        }
        TAG_SWITCHOVER => {
            if buf.len() != 10 {
                return None;
            }
            Some(PeerResponse::Switchover(SwitchoverResp {
                accepted: buf[1] != 0,
                current_epoch: read_u64_le(&buf, 2),
            }))
        }
        TAG_INSTALL_SNAPSHOT => {
            if buf.len() != 22 {
                return None;
            }
            Some(PeerResponse::InstallSnapshot(InstallSnapshotResp {
                follower_id: read_u32_le(&buf, 1),
                epoch: read_u64_le(&buf, 5),
                installed_seq: read_u64_le(&buf, 13),
                ok: buf[21] != 0,
            }))
        }
        _ => None,
    }
}
