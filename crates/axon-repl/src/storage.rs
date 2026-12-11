use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use axon::files::{Address, Entry, Files, Log, LogConfig, LogReader, Lsn};
use axon_cluster::Reply;
use bytes::{Bytes, BytesMut};
use tokio::sync::{mpsc, oneshot};

use crate::config::{ReplConfig, ReplError};
use crate::node::InternalEvent;
use crate::wire::{
    AppendResp, ENTRY_BODY_HEADER, HardState, LogEntry, PeerResponse, decode_entry_body, decode_hard_state,
    encode_entry_body_into, encode_hard_state, encode_response,
};

const META_SLOT: &[u8] = b"repl:meta";
const WAL_CHANNEL_CAP: usize = 1024;
const WAL_BATCH_DRAIN: usize = 256;
const RETRY_BACKOFF: Duration = Duration::from_millis(10);
/// A record frame's bytes besides its key and body (`axon::files` `FRAME`).
const RECORD_FRAME: u64 = 35;
/// Bytes charged to every queued write for its frames other than records: a meta, a truncate and a floor frame.
const WRITE_FRAMES: u64 = 1 << 10;

pub(crate) enum WalEntries {
    Empty,
    Entries(Vec<LogEntry>),
    /// Contiguous pre-encoded WAL record bodies packed in a single buffer, avoiding per-entry payload clones.
    PreEncoded {
        start_seq: u64,
        lens: Vec<u32>,
        data: Bytes,
    },
}

pub(crate) enum WalNotify {
    None,
    Primary { epoch: u64, seq: u64 },
    Follower { follower_id: u32, epoch: u64, match_seq: u64, leader_commit: u64, reply: Option<Reply> },
    ReplyBytes { reply: Option<Reply>, bytes: Bytes },
    Sync(oneshot::Sender<Result<Lsn, ReplError>>),
}

struct WalWriteReq {
    meta: Option<HardState>,
    truncate_after: Option<u64>,
    /// Moves the key's floor here, past its last record if need be: after `meta`, so a crash between leaves the
    /// records below the floor the meta names, which recovery does not read.
    floor: Option<u64>,
    entries: WalEntries,
    notify: WalNotify,
    /// Bytes added to `WalShared::queued` for this write, taken off once the writer has applied it.
    charge: u64,
}

/// State the WAL writer shares with its handles.
struct WalShared {
    failing: AtomicBool,
    /// `wal_max_bytes`: the log refuses a record past it, and leaves a gap no later record can pass.
    max_bytes: u64,
    /// The largest payload a record takes.
    max_payload: usize,
    /// Live bytes as the writer last left them.
    live: AtomicU64,
    /// Bytes charged to the writes queued since: with `live`, at least the live bytes once they are applied.
    queued: AtomicU64,
}

/// Handle to the group's single-writer WAL backed by [`axon::files::Log`] and [`LogReader`].
#[derive(Clone)]
pub struct WalHandle {
    tx: mpsc::Sender<WalWriteReq>,
    reader: LogReader,
    group_key: Bytes,
    shared: Arc<WalShared>,
}

/// Places reserved in the write queue by [`WalHandle::reserve`], taken in order.
pub(crate) struct WalPermits<'a> {
    permits: mpsc::PermitIterator<'a, WalWriteReq>,
    shared: &'a WalShared,
}

impl WalPermits<'_> {
    fn send(&mut self, req: WalWriteReq) {
        self.shared.queued.fetch_add(req.charge, Ordering::AcqRel);
        self.permits.next().expect("a place reserved for each write").send(req);
    }

    /// Drops the records above `after`.
    pub(crate) fn truncate_after(&mut self, after: u64) {
        self.send(WalWriteReq {
            meta: None,
            truncate_after: Some(after),
            floor: None,
            entries: WalEntries::Empty,
            notify: WalNotify::None,
            charge: WRITE_FRAMES,
        });
    }

    /// Writes `hard`, then moves the floor to its `snapshot_seq`, durable once the future resolves.
    pub(crate) fn floor(&mut self, hard: HardState) -> WalSyncFuture {
        let (tx, rx) = oneshot::channel();
        self.send(WalWriteReq {
            meta: Some(hard),
            truncate_after: None,
            floor: Some(hard.snapshot_seq),
            entries: WalEntries::Empty,
            notify: WalNotify::Sync(tx),
            charge: WRITE_FRAMES,
        });
        WalSyncFuture { rx }
    }
}

fn queue_error<T>(err: mpsc::error::TrySendError<T>) -> ReplError {
    match err {
        mpsc::error::TrySendError::Full(_) => ReplError::Storage("WAL write queue full".into()),
        mpsc::error::TrySendError::Closed(_) => ReplError::Closed,
    }
}

/// Recovered durable state loaded when opening the WAL on startup.
pub struct RecoveredWal {
    pub handle: WalHandle,
    pub hard_state: HardState,
    pub entry_epochs: Vec<u64>,
    pub writer_task: tokio::task::JoinHandle<()>,
}

/// Pending WAL durability future resolved directly by the WAL writer once the write reaches disk.
pub struct WalSyncFuture {
    rx: oneshot::Receiver<Result<Lsn, ReplError>>,
}

impl WalSyncFuture {
    pub async fn wait_durable(self) -> Result<Lsn, ReplError> {
        self.rx.await.map_err(|_| ReplError::Closed)?
    }
}

impl WalHandle {
    pub fn reader(&self) -> LogReader {
        self.reader.clone()
    }

    pub fn is_failing(&self) -> bool {
        self.shared.failing.load(Ordering::Relaxed)
    }

    /// The largest payload an entry may carry.
    pub(crate) fn max_payload(&self) -> usize {
        self.shared.max_payload
    }

    /// Bytes `records` records with `body_bytes` of bodies in all take in the log.
    fn record_bytes(&self, records: usize, body_bytes: usize) -> u64 {
        records as u64 * (RECORD_FRAME + self.group_key.len() as u64) + body_bytes as u64
    }

    /// Whether `records` records with `body_bytes` of bodies in all fit under `wal_max_bytes` after the writes queued.
    /// The log refuses one that does not by leaving a gap, so entries are held to this before a replica takes them.
    pub(crate) fn has_room(&self, records: usize, body_bytes: usize) -> bool {
        let queued = self.shared.queued.load(Ordering::Acquire);
        let live = self.shared.live.load(Ordering::Acquire);
        queued + live + WRITE_FRAMES + self.record_bytes(records, body_bytes) <= self.shared.max_bytes
    }

    /// Enqueues a write with a direct durability notification (zero per-write task spawn or oneshot).
    pub(crate) fn enqueue_notify(
        &self,
        meta: Option<HardState>,
        truncate_after: Option<u64>,
        entries: WalEntries,
        notify: WalNotify,
    ) -> Result<(), ReplError> {
        let charge = WRITE_FRAMES
            + match &entries {
                WalEntries::Empty => 0,
                WalEntries::Entries(entries) => {
                    self.record_bytes(entries.len(), entries.iter().map(|e| ENTRY_BODY_HEADER + e.payload.len()).sum())
                }
                WalEntries::PreEncoded { lens, data, .. } => self.record_bytes(lens.len(), data.len()),
            };
        self.shared.queued.fetch_add(charge, Ordering::AcqRel);
        self.tx.try_send(WalWriteReq { meta, truncate_after, floor: None, entries, notify, charge }).map_err(|err| {
            self.shared.queued.fetch_sub(charge, Ordering::AcqRel);
            queue_error(err)
        })
    }

    /// Reserves `n` places in the write queue, so a caller changes its state only once its writes are sure to go.
    pub(crate) fn reserve(&self, n: usize) -> Result<WalPermits<'_>, ReplError> {
        let shared = &*self.shared;
        self.tx.try_reserve_many(n).map(|permits| WalPermits { permits, shared }).map_err(queue_error)
    }

    /// Enqueues a write and returns a [`WalSyncFuture`] that resolves once durably persisted.
    pub(crate) fn enqueue_sync(
        &self,
        meta: Option<HardState>,
        truncate_after: Option<u64>,
        entries: WalEntries,
    ) -> Result<WalSyncFuture, ReplError> {
        let (tx, rx) = oneshot::channel();
        self.enqueue_notify(meta, truncate_after, entries, WalNotify::Sync(tx))?;
        Ok(WalSyncFuture { rx })
    }

    /// Reads durable entries in `[start_seq, end_seq]` directly from [`LogReader`].
    pub async fn read_entries(
        &self,
        start_seq: u64,
        end_seq: u64,
        max_bytes: usize,
    ) -> Result<Vec<LogEntry>, ReplError> {
        if end_seq < start_seq {
            return Ok(Vec::new());
        }
        let raw = self
            .reader
            .read_range(
                &self.group_key,
                Address { epoch: 0, seq: start_seq },
                Address { epoch: 0, seq: end_seq },
                max_bytes,
            )
            .await
            .map_err(|e| ReplError::Storage(format!("WAL read failed: {e}")))?;
        let mut out = Vec::with_capacity(raw.len());
        for entry in raw {
            if let Entry::Record { at, body } = entry {
                let decoded = decode_entry_body(at.seq, body)
                    .ok_or_else(|| ReplError::Storage(format!("corrupt WAL entry at seq {}", at.seq)))?;
                out.push(decoded);
            }
        }
        Ok(out)
    }
}

pub(crate) async fn open_wal(
    files: Arc<dyn Files>,
    cfg: &ReplConfig,
    evt_tx: mpsc::Sender<InternalEvent>,
    current_epoch: Arc<AtomicU64>,
) -> Result<RecoveredWal, ReplError> {
    let log_cfg = log_config(cfg);
    let max_payload = log_cfg.max_record - ENTRY_BODY_HEADER;
    let mut log = Log::open(files, log_cfg).await.map_err(|e| ReplError::Storage(format!("open WAL: {e}")))?;

    let group_key = Bytes::from(format!("repl:{}", cfg.group));
    let reader = log.reader();

    let hard_state = match log.meta(META_SLOT) {
        Some(bytes) => {
            decode_hard_state(bytes).ok_or_else(|| ReplError::Storage("corrupt WAL repl:meta slot".into()))?
        }
        None => HardState {
            current_epoch: 0,
            voted_for: None,
            incarnation: cfg.incarnation,
            snapshot_seq: 0,
            snapshot_epoch: 0,
        },
    };
    current_epoch.store(hard_state.current_epoch, Ordering::Release);

    // A crash after the meta and before its floor, when a snapshot took the floor past the last record: move it again,
    // or the next record would be refused as a gap.
    let floor = log.key(&group_key).and_then(|k| k.trimmed).map_or(0, |at| at.seq);
    if floor < hard_state.snapshot_seq {
        log.skip_to(&group_key, Address { epoch: 0, seq: hard_state.snapshot_seq })
            .map_err(|e| ReplError::Storage(format!("restore WAL floor: {e}")))?;
    }

    let mut entry_epochs = Vec::new();
    let mut cursor = Address { epoch: 0, seq: hard_state.snapshot_seq + 1 };
    let durable_lsn = reader.durable();
    loop {
        let page = reader
            .read_page(&group_key, cursor, durable_lsn, 1 << 20)
            .await
            .map_err(|e| ReplError::Storage(format!("recover WAL entries: {e}")))?;
        for entry in page.entries {
            if let Entry::Record { at, body } = entry {
                let expected = hard_state.snapshot_seq + 1 + entry_epochs.len() as u64;
                if at.seq != expected {
                    return Err(ReplError::Storage(format!(
                        "non-contiguous WAL recovery: expected seq {expected}, found {}",
                        at.seq
                    )));
                }
                let decoded = decode_entry_body(at.seq, body)
                    .ok_or_else(|| ReplError::Storage(format!("corrupt WAL record at seq {}", at.seq)))?;
                entry_epochs.push(decoded.epoch);
            }
        }
        match page.next {
            Some(next) => cursor = next,
            None => break,
        }
    }

    let (tx, rx) = mpsc::channel(WAL_CHANNEL_CAP);
    let shared = Arc::new(WalShared {
        failing: AtomicBool::new(false),
        max_bytes: cfg.wal_max_bytes,
        max_payload,
        live: AtomicU64::new(log.stats().live_bytes),
        queued: AtomicU64::new(0),
    });
    let writer_task = tokio::spawn(run_wal_writer(log, group_key.clone(), rx, evt_tx, current_epoch, shared.clone()));

    Ok(RecoveredWal { handle: WalHandle { tx, reader, group_key, shared }, hard_state, entry_epochs, writer_task })
}

/// The WAL's [`LogConfig`]: `LogConfig::check` wants a segment to hold a 64-byte header and the largest frame, 35 bytes
/// and a key of up to 65 535 bytes and the largest record, so small segments take smaller records.
fn log_config(cfg: &ReplConfig) -> LogConfig {
    const SEGMENT_HEADER: u64 = 64;
    const LARGEST_KEY_FRAME: u64 = RECORD_FRAME + 65_535;
    let max_record = (2 << 20).min(cfg.wal_segment_bytes.saturating_sub(SEGMENT_HEADER + LARGEST_KEY_FRAME));
    let largest_frame = (LARGEST_KEY_FRAME + max_record) as usize;
    let max_record = max_record as usize;
    LogConfig {
        name: cfg.log_name(),
        segment_bytes: cfg.wal_segment_bytes,
        fill_ahead: (64 << 10).min(cfg.wal_segment_bytes / 4),
        max_record,
        max_write_bytes: (4 << 20).max(largest_frame),
        max_unwritten_bytes: (16 << 20).max(largest_frame),
        max_bytes: cfg.wal_max_bytes,
        max_keys: 64,
        ..LogConfig::default()
    }
}

fn now_ms() -> u64 {
    axon::trace::unix_micros() / 1_000
}

#[inline]
async fn send_event(evt_tx: &mpsc::Sender<InternalEvent>, ev: InternalEvent) {
    match evt_tx.try_send(ev) {
        Ok(()) => {}
        Err(mpsc::error::TrySendError::Full(ev)) => {
            let _ = evt_tx.send(ev).await;
        }
        Err(mpsc::error::TrySendError::Closed(_)) => {}
    }
}

/// Applies one write. Once the log refuses one that changes the records, it fails every later one too: the records
/// then differ from what the core holds, and a gap is left that no later record passes, so nothing after it may be
/// reported durable, and the replica stops until it is opened again. A refused meta alone fails only its own notice.
fn apply_req(
    log: &mut Log,
    group_key: &[u8],
    wal_buf: &mut BytesMut,
    pending: &mut VecDeque<(Lsn, WalNotify)>,
    shared: &WalShared,
    refused: &mut Option<String>,
    mut req: WalWriteReq,
) {
    let records = req.truncate_after.is_some() || req.floor.is_some() || !matches!(req.entries, WalEntries::Empty);
    let result = match refused {
        Some(err) => Err(err.clone()),
        None => push_req(log, group_key, wal_buf, &mut req),
    };
    shared.live.store(log.stats().live_bytes, Ordering::Release);
    shared.queued.fetch_sub(req.charge, Ordering::AcqRel);
    match result {
        Ok(mut target) => {
            if !matches!(req.notify, WalNotify::None) {
                if let Some(&(back_lsn, _)) = pending.back() {
                    target = target.max(back_lsn);
                }
                pending.push_back((target, req.notify));
            }
        }
        Err(err) => {
            if records && refused.is_none() {
                *refused = Some(err.clone());
                shared.failing.store(true, Ordering::Relaxed);
            }
            if let WalNotify::Sync(tx) = req.notify {
                let _ = tx.send(Err(ReplError::Storage(err)));
            }
        }
    }
}

/// Pushes a write's frames, and returns the LSN that makes them durable.
fn push_req(log: &mut Log, group_key: &[u8], wal_buf: &mut BytesMut, req: &mut WalWriteReq) -> Result<Lsn, String> {
    let mut target = log.durable();
    if let Some(hs) = req.meta {
        target = target.max(log.put_meta(META_SLOT, encode_hard_state(hs)).map_err(|e| format!("put_meta: {e}"))?);
    }
    if let Some(after) = req.truncate_after {
        let lsn = log
            .truncate_after(group_key, Address { epoch: 0, seq: after })
            .map_err(|e| format!("truncate_after {after}: {e}"))?;
        target = target.max(lsn);
    }
    if let Some(floor) = req.floor {
        let lsn = log
            .skip_to(group_key, Address { epoch: 0, seq: floor })
            .map_err(|e| format!("move floor to {floor}: {e}"))?;
        target = target.max(lsn);
    }
    match std::mem::replace(&mut req.entries, WalEntries::Empty) {
        WalEntries::Empty => {}
        WalEntries::Entries(entries) => {
            for entry in entries {
                let body = encode_entry_body_into(wal_buf, entry.epoch, entry.kind, &entry.payload);
                let lsn = log
                    .append_at(group_key, Address { epoch: 0, seq: entry.seq }, body)
                    .map_err(|e| format!("append_at {}: {e}", entry.seq))?;
                target = target.max(lsn);
            }
        }
        WalEntries::PreEncoded { start_seq, lens, mut data } => {
            let count = lens.len();
            for (i, len) in lens.into_iter().enumerate() {
                let seq = start_seq + i as u64;
                let body = if i + 1 == count { std::mem::take(&mut data) } else { data.split_to(len as usize) };
                let lsn = log
                    .append_at(group_key, Address { epoch: 0, seq }, body)
                    .map_err(|e| format!("append_at {seq}: {e}"))?;
                target = target.max(lsn);
            }
        }
    }
    Ok(target)
}

async fn flush_durable(
    durable: Lsn,
    pending: &mut VecDeque<(Lsn, WalNotify)>,
    reply_buf: &mut Vec<(Reply, Bytes)>,
    evt_tx: &mpsc::Sender<InternalEvent>,
    current_epoch: &AtomicU64,
) {
    let mut coalesced_primary: Option<(u64, u64)> = None;
    let mut coalesced_follower: Option<(u64, u64, u64)> = None;

    while let Some(&(lsn, _)) = pending.front() {
        if lsn > durable {
            break;
        }
        let (_, notify) = pending.pop_front().expect("checked");
        match notify {
            WalNotify::None => {}
            WalNotify::Primary { epoch, seq } => {
                if let Some((fe, fm, fl)) = coalesced_follower.take() {
                    send_event(
                        evt_tx,
                        InternalEvent::FollowerWalDurable { epoch: fe, match_seq: fm, leader_commit: fl },
                    )
                    .await;
                    for (r, bytes) in reply_buf.drain(..) {
                        let _ = r.send(bytes);
                    }
                }
                match coalesced_primary {
                    Some((cur_ep, cur_seq)) if cur_ep == epoch => {
                        coalesced_primary = Some((cur_ep, cur_seq.max(seq)));
                    }
                    Some((cur_ep, cur_seq)) => {
                        send_event(evt_tx, InternalEvent::PrimaryWalDurable { epoch: cur_ep, up_to_seq: cur_seq })
                            .await;
                        coalesced_primary = Some((epoch, seq));
                    }
                    None => coalesced_primary = Some((epoch, seq)),
                }
            }
            WalNotify::Follower { follower_id, epoch, match_seq, leader_commit, reply } => {
                let cur = current_epoch.load(Ordering::Acquire);
                if cur == epoch {
                    if let Some((cur_ep, cur_seq)) = coalesced_primary.take() {
                        send_event(evt_tx, InternalEvent::PrimaryWalDurable { epoch: cur_ep, up_to_seq: cur_seq })
                            .await;
                    }
                    match coalesced_follower {
                        Some((fe, fm, fl)) if fe == epoch => {
                            coalesced_follower = Some((fe, fm.max(match_seq), fl.max(leader_commit)));
                        }
                        Some((fe, fm, fl)) => {
                            send_event(
                                evt_tx,
                                InternalEvent::FollowerWalDurable { epoch: fe, match_seq: fm, leader_commit: fl },
                            )
                            .await;
                            for (r, bytes) in reply_buf.drain(..) {
                                let _ = r.send(bytes);
                            }
                            coalesced_follower = Some((epoch, match_seq, leader_commit));
                        }
                        None => coalesced_follower = Some((epoch, match_seq, leader_commit)),
                    }
                    if let Some(r) = reply {
                        let resp = PeerResponse::Append(AppendResp {
                            follower_id,
                            epoch,
                            success: true,
                            match_seq,
                            conflict_seq: 0,
                            conflict_epoch: 0,
                            need_snapshot: false,
                        });
                        reply_buf.push((r, encode_response(&resp)));
                    }
                } else if let Some(r) = reply {
                    let resp = PeerResponse::Append(AppendResp {
                        follower_id,
                        epoch: cur,
                        success: false,
                        match_seq: 0,
                        conflict_seq: 0,
                        conflict_epoch: 0,
                        need_snapshot: false,
                    });
                    let _ = r.send(encode_response(&resp));
                }
            }
            WalNotify::ReplyBytes { reply, bytes } => {
                if let Some(r) = reply {
                    let _ = r.send(bytes);
                }
            }
            WalNotify::Sync(tx) => {
                let _ = tx.send(Ok(durable));
            }
        }
    }
    if let Some((cur_ep, cur_seq)) = coalesced_primary {
        send_event(evt_tx, InternalEvent::PrimaryWalDurable { epoch: cur_ep, up_to_seq: cur_seq }).await;
    }
    if let Some((fe, fm, fl)) = coalesced_follower {
        send_event(evt_tx, InternalEvent::FollowerWalDurable { epoch: fe, match_seq: fm, leader_commit: fl }).await;
    }
    for (r, bytes) in reply_buf.drain(..) {
        let _ = r.send(bytes);
    }
}

async fn run_wal_writer(
    mut log: Log,
    group_key: Bytes,
    mut rx: mpsc::Receiver<WalWriteReq>,
    evt_tx: mpsc::Sender<InternalEvent>,
    current_epoch: Arc<AtomicU64>,
    shared: Arc<WalShared>,
) {
    let mut active_write: Option<axon::files::FileFuture<()>> = None;
    let mut retry_sleep: Option<std::pin::Pin<Box<tokio::time::Sleep>>> = None;
    let mut pending: VecDeque<(Lsn, WalNotify)> = VecDeque::with_capacity(64);
    let mut wal_buf = BytesMut::with_capacity(64 << 10);
    let mut reply_buf: Vec<(Reply, Bytes)> = Vec::with_capacity(16);
    let mut closed = false;
    let mut refused: Option<String> = None;

    loop {
        if active_write.is_none() && retry_sleep.is_none() {
            active_write = log.take_write(now_ms());
        }
        if closed && active_write.is_none() && retry_sleep.is_none() {
            break;
        }

        tokio::select! {
            biased;

            res = async { active_write.as_mut().expect("checked").await }, if active_write.is_some() => {
                active_write = None;
                let ok = res.is_ok();
                let _ = log.written(res);
                if ok {
                    shared.failing.store(refused.is_some(), Ordering::Relaxed);
                    let durable = log.durable();
                    if !pending.is_empty() {
                        flush_durable(durable, &mut pending, &mut reply_buf, &evt_tx, &current_epoch).await;
                    }
                    let mut count = 0usize;
                    while count < WAL_BATCH_DRAIN && let Ok(req) = rx.try_recv() {
                        apply_req(&mut log, &group_key, &mut wal_buf, &mut pending, &shared, &mut refused, req);
                        count += 1;
                    }
                    if !pending.is_empty() && pending.front().is_some_and(|&(lsn, _)| lsn <= log.durable()) {
                        flush_durable(log.durable(), &mut pending, &mut reply_buf, &evt_tx, &current_epoch).await;
                    }
                } else {
                    shared.failing.store(true, Ordering::Relaxed);
                    if closed {
                        break;
                    }
                    retry_sleep = Some(Box::pin(tokio::time::sleep(RETRY_BACKOFF)));
                }
            }

            () = async { retry_sleep.as_mut().expect("checked").await }, if retry_sleep.is_some() => {
                retry_sleep = None;
            }

            maybe_req = rx.recv(), if !closed => {
                match maybe_req {
                    Some(first) => {
                        apply_req(&mut log, &group_key, &mut wal_buf, &mut pending, &shared, &mut refused, first);
                        let mut count = 1usize;
                        while count < WAL_BATCH_DRAIN && let Ok(more) = rx.try_recv() {
                            apply_req(&mut log, &group_key, &mut wal_buf, &mut pending, &shared, &mut refused, more);
                            count += 1;
                        }
                        if !pending.is_empty() && pending.front().is_some_and(|&(lsn, _)| lsn <= log.durable()) {
                            flush_durable(log.durable(), &mut pending, &mut reply_buf, &evt_tx, &current_epoch).await;
                        }
                    }
                    None => {
                        closed = true;
                        if log.failing().is_some() {
                            break;
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use axon::files::MemoryFiles;
    use axon_testkit::{RecordingFiles, crashes_with_writes};

    use super::*;
    use crate::wire::EntryKind;

    async fn open(files: Arc<dyn Files>) -> RecoveredWal {
        let (evt_tx, _) = mpsc::channel(1);
        open_wal(files, &ReplConfig::new("g", 1, 1), evt_tx, Arc::new(AtomicU64::new(0))).await.expect("opened")
    }

    async fn append(wal: &WalHandle, epoch: u64, seqs: std::ops::RangeInclusive<u64>) -> Result<Lsn, ReplError> {
        let entries = seqs.map(|seq| LogEntry { seq, epoch, kind: EntryKind::Data, payload: Bytes::new() }).collect();
        wal.enqueue_sync(None, None, WalEntries::Entries(entries))?.wait_durable().await
    }

    fn hard(snapshot_seq: u64, snapshot_epoch: u64) -> HardState {
        HardState { current_epoch: 5, voted_for: None, incarnation: 1, snapshot_seq, snapshot_epoch }
    }

    /// Once the log refuses a record, nothing after it is reported durable, though it would fit: the core holds the
    /// refused record, and a later write confirmed past it would claim it.
    #[tokio::test]
    async fn after_a_refused_record_no_later_write_is_durable() {
        let wal = open(Arc::new(MemoryFiles::new())).await;
        append(&wal.handle, 1, 1..=2).await.expect("appended");
        assert!(append(&wal.handle, 1, 5..=5).await.is_err(), "a gap is refused");
        assert!(append(&wal.handle, 1, 3..=3).await.is_err(), "the next record fails too");
        assert!(wal.handle.enqueue_sync(None, None, WalEntries::Empty).expect("queued").wait_durable().await.is_err());
        assert!(wal.handle.is_failing());
    }

    /// A follower's snapshot moves the floor past its last entry, or drops a suffix that does not continue it. At every
    /// crash point the WAL opens to the old floor and its entries or the new floor and none of the dropped ones, and
    /// takes the next entry.
    #[tokio::test]
    async fn a_snapshot_floor_recovers_at_every_crash_point() {
        // (entries of epoch 1, the new floor, whether the suffix above it goes)
        for (last, floor, truncate) in [(3, 10, false), (6, 4, true)] {
            let files = RecordingFiles::default();
            let wal = open(Arc::new(files.clone())).await;
            append(&wal.handle, 1, 1..=last).await.expect("appended");
            let before = files.inner.fork();
            files.take();
            let sync = {
                let mut permits = wal.handle.reserve(2).expect("reserved");
                if truncate {
                    permits.truncate_after(floor);
                }
                permits.floor(hard(floor, 5))
            };
            sync.wait_durable().await.expect("floor durable");
            append(&wal.handle, 5, floor + 1..=floor + 1).await.expect("appended after the floor");
            let ops = files.take();
            let states = crashes_with_writes(&before, &ops, 64);
            assert!(states.len() > 4, "{} crash points", states.len());
            for (point, crashed) in states {
                let wal = open(Arc::new(crashed)).await;
                let (got_floor, epochs) = (wal.hard_state.snapshot_seq, wal.entry_epochs.clone());
                if got_floor == 0 {
                    let kept = epochs.len() as u64;
                    assert!(epochs.iter().all(|&e| e == 1), "crash point {point}: {epochs:?}");
                    assert!(kept == last || (truncate && kept == floor), "crash point {point}: {kept} entries");
                } else {
                    assert_eq!(got_floor, floor, "crash point {point}");
                    assert_eq!(wal.hard_state.snapshot_epoch, 5);
                    assert!(epochs.is_empty() || epochs == [5], "crash point {point}: {epochs:?}");
                }
                let next = got_floor + epochs.len() as u64 + 1;
                append(&wal.handle, 5, next..=next)
                    .await
                    .unwrap_or_else(|e| panic!("crash point {point}: entry {next} refused: {e}"));
            }
        }
    }
}
