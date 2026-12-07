use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use axon::files::{Address, DurableWatch, Entry, Files, Log, LogConfig, LogReader, Lsn};
use bytes::Bytes;
use tokio::sync::{mpsc, oneshot};

use crate::config::{ReplConfig, ReplError};
use crate::wire::{HardState, LogEntry, decode_entry_body, decode_hard_state, encode_entry_body, encode_hard_state};

const META_SLOT: &[u8] = b"repl:meta";
const WAL_CHANNEL_CAP: usize = 256;
const RETRY_BACKOFF: Duration = Duration::from_millis(10);

struct WalWriteReq {
    meta: Option<HardState>,
    truncate_after: Option<u64>,
    entries: Vec<LogEntry>,
    queued: oneshot::Sender<Result<Lsn, ReplError>>,
}

/// Handle to the group's single-writer WAL backed by [`axon::files::Log`], [`LogReader`], and [`DurableWatch`].
#[derive(Clone)]
pub struct WalHandle {
    tx: mpsc::Sender<WalWriteReq>,
    reader: LogReader,
    durable: DurableWatch,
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

/// Pending WAL durability future driven by [`DurableWatch`] without blocking threads or condvars.
pub struct WalSyncFuture {
    queued: oneshot::Receiver<Result<Lsn, ReplError>>,
    durable: DurableWatch,
}

impl WalSyncFuture {
    pub async fn wait_durable(mut self) -> Result<Lsn, ReplError> {
        let target = self.queued.await.map_err(|_| ReplError::Closed)??;
        let reached = self.durable.wait(target).await;
        if reached < target {
            return Err(ReplError::Closed);
        }
        Ok(reached)
    }
}

impl WalHandle {
    pub fn reader(&self) -> LogReader {
        self.reader.clone()
    }

    pub fn is_failing(&self) -> bool {
        self.failing.load(Ordering::Relaxed)
    }

    /// Enqueues a write into the WAL and returns a [`WalSyncFuture`] backed by [`DurableWatch`].
    pub fn enqueue(
        &self,
        meta: Option<HardState>,
        truncate_after: Option<u64>,
        entries: Vec<LogEntry>,
    ) -> Result<WalSyncFuture, ReplError> {
        let (queued_tx, queued) = oneshot::channel();
        if meta.is_none() && truncate_after.is_none() && entries.is_empty() {
            let _ = queued_tx.send(Ok(self.durable.current()));
            return Ok(WalSyncFuture { queued, durable: self.durable.clone() });
        }
        self.tx.try_send(WalWriteReq { meta, truncate_after, entries, queued: queued_tx }).map_err(
            |err| match err {
                mpsc::error::TrySendError::Full(_) => ReplError::Storage("WAL write queue full".into()),
                mpsc::error::TrySendError::Closed(_) => ReplError::Closed,
            },
        )?;
        Ok(WalSyncFuture { queued, durable: self.durable.clone() })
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

pub async fn open_wal(files: Arc<dyn Files>, cfg: &ReplConfig) -> Result<RecoveredWal, ReplError> {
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
    let durable = log.durable_watch();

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
    let writer_task = tokio::spawn(run_wal_writer(log, group_key.clone(), rx, failing.clone()));

    Ok(RecoveredWal {
        handle: WalHandle { tx, reader, durable, group_key, failing },
        hard_state,
        entry_epochs,
        writer_task,
    })
}

fn now_ms() -> u64 {
    axon::trace::unix_micros() / 1_000
}

fn apply_req(log: &mut Log, group_key: &[u8], req: WalWriteReq) {
    let mut target = log.durable();
    if let Some(hs) = req.meta {
        match log.put_meta(META_SLOT, encode_hard_state(hs)) {
            Ok(lsn) => target = target.max(lsn),
            Err(e) => {
                let _ = req.queued.send(Err(ReplError::Storage(format!("put_meta: {e}"))));
                return;
            }
        }
    }
    if let Some(after) = req.truncate_after {
        match log.truncate_after(group_key, Address { epoch: 0, seq: after }) {
            Ok(lsn) => target = target.max(lsn),
            Err(e) => {
                let _ = req.queued.send(Err(ReplError::Storage(format!("truncate_after {after}: {e}"))));
                return;
            }
        }
    }
    for entry in req.entries {
        let body = encode_entry_body(entry.epoch, entry.kind, &entry.payload);
        match log.append_at(group_key, Address { epoch: 0, seq: entry.seq }, body) {
            Ok(lsn) => target = target.max(lsn),
            Err(e) => {
                let _ = req.queued.send(Err(ReplError::Storage(format!("append_at {}: {e}", entry.seq))));
                return;
            }
        }
    }
    let _ = req.queued.send(Ok(target));
}

async fn run_wal_writer(mut log: Log, group_key: Bytes, mut rx: mpsc::Receiver<WalWriteReq>, failing: Arc<AtomicBool>) {
    let mut active_write: Option<axon::files::FileFuture<()>> = None;
    let mut retry_sleep: Option<std::pin::Pin<Box<tokio::time::Sleep>>> = None;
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
                    while let Ok(req) = rx.try_recv() {
                        apply_req(&mut log, &group_key, req);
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
                        apply_req(&mut log, &group_key, first);
                        let mut count = 1usize;
                        while count < 64 && let Ok(more) = rx.try_recv() {
                            apply_req(&mut log, &group_key, more);
                            count += 1;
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
