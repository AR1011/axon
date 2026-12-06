//! Deterministic fault-injecting [`Files`] wrapper ([`FaultyFiles`]) for testing disk write failures,
//! sync errors, async write stalls, and storage-full conditions.

use std::collections::{BTreeMap, VecDeque};
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

use axon::files::{FileFuture, FileOp, Files, MemoryFiles};
use tokio::sync::watch;

#[derive(Default)]
struct FaultQueues {
    fail_writes: VecDeque<io::ErrorKind>,
    fail_syncs: VecDeque<io::ErrorKind>,
    capacity: Option<u64>,
}

struct FaultState {
    queues: std::sync::Mutex<FaultQueues>,
    stalled_flag: AtomicBool,
    stalled: watch::Sender<bool>,
    stalled_count: AtomicUsize,
    writes: AtomicU64,
}

/// Wraps any `Arc<dyn Files>` with deterministic fault injection:
/// - [`fail_next_write`](Self::fail_next_write): fails the next `apply` before mutating the inner store.
/// - [`fail_next_sync`](Self::fail_next_sync): applies the ops to the inner store and then returns a sync error,
///   exercising post-write error recovery and idempotent retry.
/// - [`stall_writes`](Self::stall_writes): holds `apply` futures at an async gate until unstalled.
/// - [`set_capacity`](Self::set_capacity): refuses `apply` with [`io::ErrorKind::StorageFull`] when the resulting
///   total directory size would exceed the configured byte cap.
#[derive(Clone)]
pub struct FaultyFiles {
    inner: Arc<dyn Files>,
    state: Arc<FaultState>,
}

impl FaultyFiles {
    /// Wraps `inner` with fault injection initially disabled.
    pub fn new(inner: Arc<dyn Files>) -> Self {
        let (stalled, _) = watch::channel(false);
        Self {
            inner,
            state: Arc::new(FaultState {
                queues: std::sync::Mutex::new(FaultQueues::default()),
                stalled_flag: AtomicBool::new(false),
                stalled,
                stalled_count: AtomicUsize::new(0),
                writes: AtomicU64::new(0),
            }),
        }
    }

    /// Convenience constructor wrapping a fresh [`MemoryFiles`], returning both handles.
    pub fn memory() -> (Self, MemoryFiles) {
        let mem = MemoryFiles::new();
        (Self::new(Arc::new(mem.clone())), mem)
    }

    /// Queues a pre-write failure of `kind` for the next `apply` call (FIFO if called multiple times).
    pub fn fail_next_write(&self, kind: io::ErrorKind) {
        crate::world::lock(&self.state.queues).fail_writes.push_back(kind);
    }

    /// Queues a post-write sync failure of `kind` for the next `apply` call (FIFO if called multiple times).
    pub fn fail_next_sync(&self, kind: io::ErrorKind) {
        crate::world::lock(&self.state.queues).fail_syncs.push_back(kind);
    }

    /// Engages or releases the async write stall gate. While `true`, every `apply` future waits until set to `false`.
    pub fn stall_writes(&self, stalled: bool) {
        self.state.stalled_flag.store(stalled, Ordering::Release);
        self.state.stalled.send_replace(stalled);
    }

    /// Number of `apply` futures currently blocked on the stall gate.
    pub fn stalled_writes(&self) -> usize {
        self.state.stalled_count.load(Ordering::Acquire)
    }

    /// Sets an optional byte capacity across all files in the directory. Writes that would push total bytes
    /// above `max_bytes` fail with [`io::ErrorKind::StorageFull`] without mutating the inner store.
    pub fn set_capacity(&self, max_bytes: Option<u64>) {
        crate::world::lock(&self.state.queues).capacity = max_bytes;
    }

    /// Total number of `apply` calls observed.
    pub fn writes(&self) -> u64 {
        self.state.writes.load(Ordering::Relaxed)
    }
}

struct StallGuard(Arc<FaultState>);

impl Drop for StallGuard {
    fn drop(&mut self) {
        self.0.stalled_count.fetch_sub(1, Ordering::AcqRel);
    }
}

fn projected_bytes(existing: Vec<(String, u64)>, ops: &[FileOp]) -> u64 {
    if let [op] = ops {
        let base: u64 = existing.iter().map(|(_, len)| *len).fold(0u64, u64::saturating_add);
        return match op {
            FileOp::Append(_, bytes) => base.saturating_add(bytes.len() as u64),
            FileOp::Write(..) => base,
            FileOp::Truncate(name, len) => {
                if let Some((_, cur)) = existing.iter().find(|(n, _)| n == name) {
                    base.saturating_sub(cur.saturating_sub(*len))
                } else {
                    base
                }
            }
            FileOp::Remove(name) => {
                if let Some((_, cur)) = existing.iter().find(|(n, _)| n == name) {
                    base.saturating_sub(*cur)
                } else {
                    base
                }
            }
            FileOp::Replace(name, bytes) => {
                let prev = existing.iter().find(|(n, _)| n == name).map_or(0, |(_, cur)| *cur);
                base.saturating_sub(prev).saturating_add(bytes.len() as u64)
            }
        };
    }
    let mut sizes: BTreeMap<String, u64> = existing.into_iter().collect();
    for op in ops {
        match op {
            FileOp::Append(name, bytes) => {
                let entry = sizes.entry(name.clone()).or_insert(0);
                *entry = entry.saturating_add(bytes.len() as u64);
            }
            FileOp::Truncate(name, len) => {
                if let Some(size) = sizes.get_mut(name) {
                    *size = (*size).min(*len);
                }
            }
            FileOp::Remove(name) => {
                sizes.remove(name);
            }
            FileOp::Replace(name, bytes) => {
                sizes.insert(name.clone(), bytes.len() as u64);
            }
            FileOp::Write(..) => {}
        }
    }
    sizes.values().copied().fold(0u64, u64::saturating_add)
}

impl Files for FaultyFiles {
    fn list(&self) -> FileFuture<Vec<(String, u64)>> {
        self.inner.list()
    }

    fn read(&self, name: &str) -> FileFuture<Vec<u8>> {
        self.inner.read(name)
    }

    fn read_range(&self, name: &str, offset: u64, len: usize) -> FileFuture<Vec<u8>> {
        self.inner.read_range(name, offset, len)
    }

    fn read_ranges(&self, ranges: Vec<(String, u64, usize)>) -> FileFuture<Vec<Vec<u8>>> {
        self.inner.read_ranges(ranges)
    }

    fn apply(&self, ops: Vec<FileOp>) -> FileFuture<()> {
        let inner = self.inner.clone();
        let state = self.state.clone();
        Box::pin(async move {
            state.writes.fetch_add(1, Ordering::Relaxed);
            if state.stalled_flag.load(Ordering::Acquire) {
                let mut rx = state.stalled.subscribe();
                state.stalled_count.fetch_add(1, Ordering::AcqRel);
                let _guard = StallGuard(state.clone());
                while *rx.borrow_and_update() {
                    if rx.changed().await.is_err() {
                        break;
                    }
                }
            }
            let (write_err, cap) = {
                let mut q = crate::world::lock(&state.queues);
                if let Some(kind) = q.fail_writes.pop_front() { (Some(kind), None) } else { (None, q.capacity) }
            };
            if let Some(kind) = write_err {
                return Err(io::Error::new(kind, "injected write failure"));
            }
            if let Some(limit) = cap {
                let current = inner.list().await?;
                if projected_bytes(current, &ops) > limit {
                    return Err(io::Error::new(io::ErrorKind::StorageFull, "injected capacity limit exceeded"));
                }
            }
            let sync_err = crate::world::lock(&state.queues).fail_syncs.pop_front();
            inner.apply(ops).await?;
            if let Some(kind) = sync_err {
                return Err(io::Error::new(kind, "injected sync failure"));
            }
            Ok(())
        })
    }
}
