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
    AppendResp, HardState, LogEntry, PeerResponse, decode_entry_body, decode_hard_state, encode_entry_body_into,
    encode_hard_state, encode_response,
};

const META_SLOT: &[u8] = b"repl:meta";
const WAL_CHANNEL_CAP: usize = 1024;
const WAL_BATCH_DRAIN: usize = 256;
const RETRY_BACKOFF: Duration = Duration::from_millis(10);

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
    entries: WalEntries,
    notify: WalNotify,
}

/// Handle to the group's single-writer WAL backed by [`axon::files::Log`] and [`LogReader`].
#[derive(Clone)]
pub struct WalHandle {
    tx: mpsc::Sender<WalWriteReq>,
    reader: LogReader,
    group_key: Bytes,
    failing: Arc<AtomicBool>,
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
        self.failing.load(Ordering::Relaxed)
    }

    /// Enqueues a write with a direct durability notification (zero per-write task spawn or oneshot).
    pub(crate) fn enqueue_notify(
        &self,
        meta: Option<HardState>,
        truncate_after: Option<u64>,
        entries: WalEntries,
        notify: WalNotify,
    ) -> Result<(), ReplError> {
        self.tx.try_send(WalWriteReq { meta, truncate_after, entries, notify }).map_err(|err| match err {
            mpsc::error::TrySendError::Full(_) => ReplError::Storage("WAL write queue full".into()),
            mpsc::error::TrySendError::Closed(_) => ReplError::Closed,
        })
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
    let log_cfg = LogConfig {
        name: cfg.log_name(),
        segment_bytes: 16 << 20,
        fill_ahead: 64 << 10,
        max_record: 2 << 20,
        max_write_bytes: 4 << 20,
        max_unwritten_bytes: 16 << 20,
        max_bytes: 1 << 30,
        max_keys: 64,
        ..LogConfig::default()
    };

    let log = Log::open(files, log_cfg).await.map_err(|e| ReplError::Storage(format!("open WAL: {e}")))?;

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
    let failing = Arc::new(AtomicBool::new(false));
    let writer_task = tokio::spawn(run_wal_writer(log, group_key.clone(), rx, evt_tx, current_epoch, failing.clone()));

    Ok(RecoveredWal { handle: WalHandle { tx, reader, group_key, failing }, hard_state, entry_epochs, writer_task })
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

fn apply_req(
    log: &mut Log,
    group_key: &[u8],
    wal_buf: &mut BytesMut,
    pending: &mut VecDeque<(Lsn, WalNotify)>,
    req: WalWriteReq,
) {
    let mut target = log.durable();
    if let Some(hs) = req.meta {
        match log.put_meta(META_SLOT, encode_hard_state(hs)) {
            Ok(lsn) => target = target.max(lsn),
            Err(e) => {
                if let WalNotify::Sync(tx) = req.notify {
                    let _ = tx.send(Err(ReplError::Storage(format!("put_meta: {e}"))));
                }
                return;
            }
        }
    }
    if let Some(after) = req.truncate_after {
        match log.truncate_after(group_key, Address { epoch: 0, seq: after }) {
            Ok(lsn) => target = target.max(lsn),
            Err(e) => {
                if let WalNotify::Sync(tx) = req.notify {
                    let _ = tx.send(Err(ReplError::Storage(format!("truncate_after {after}: {e}"))));
                }
                return;
            }
        }
    }
    match req.entries {
        WalEntries::Empty => {}
        WalEntries::Entries(entries) => {
            for entry in entries {
                let body = encode_entry_body_into(wal_buf, entry.epoch, entry.kind, &entry.payload);
                match log.append_at(group_key, Address { epoch: 0, seq: entry.seq }, body) {
                    Ok(lsn) => target = target.max(lsn),
                    Err(e) => {
                        if let WalNotify::Sync(tx) = req.notify {
                            let _ = tx.send(Err(ReplError::Storage(format!("append_at {}: {e}", entry.seq))));
                        }
                        return;
                    }
                }
            }
        }
        WalEntries::PreEncoded { start_seq, lens, mut data } => {
            let count = lens.len();
            for (i, len) in lens.into_iter().enumerate() {
                let seq = start_seq + i as u64;
                let body = if i + 1 == count { std::mem::take(&mut data) } else { data.split_to(len as usize) };
                match log.append_at(group_key, Address { epoch: 0, seq }, body) {
                    Ok(lsn) => target = target.max(lsn),
                    Err(e) => {
                        if let WalNotify::Sync(tx) = req.notify {
                            let _ = tx.send(Err(ReplError::Storage(format!("append_at {seq}: {e}"))));
                        }
                        return;
                    }
                }
            }
        }
    }
    if !matches!(req.notify, WalNotify::None) {
        if let Some(&(back_lsn, _)) = pending.back() {
            target = target.max(back_lsn);
        }
        pending.push_back((target, req.notify));
    }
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
    failing: Arc<AtomicBool>,
) {
    let mut active_write: Option<axon::files::FileFuture<()>> = None;
    let mut retry_sleep: Option<std::pin::Pin<Box<tokio::time::Sleep>>> = None;
    let mut pending: VecDeque<(Lsn, WalNotify)> = VecDeque::with_capacity(64);
    let mut wal_buf = BytesMut::with_capacity(64 << 10);
    let mut reply_buf: Vec<(Reply, Bytes)> = Vec::with_capacity(16);
    let mut closed = false;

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
                    failing.store(false, Ordering::Relaxed);
                    let durable = log.durable();
                    if !pending.is_empty() {
                        flush_durable(durable, &mut pending, &mut reply_buf, &evt_tx, &current_epoch).await;
                    }
                    let mut count = 0usize;
                    while count < WAL_BATCH_DRAIN && let Ok(req) = rx.try_recv() {
                        apply_req(&mut log, &group_key, &mut wal_buf, &mut pending, req);
                        count += 1;
                    }
                    if !pending.is_empty() && pending.front().is_some_and(|&(lsn, _)| lsn <= log.durable()) {
                        flush_durable(log.durable(), &mut pending, &mut reply_buf, &evt_tx, &current_epoch).await;
                    }
                } else {
                    failing.store(true, Ordering::Relaxed);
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
                        apply_req(&mut log, &group_key, &mut wal_buf, &mut pending, first);
                        let mut count = 1usize;
                        while count < WAL_BATCH_DRAIN && let Ok(more) = rx.try_recv() {
                            apply_req(&mut log, &group_key, &mut wal_buf, &mut pending, more);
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
