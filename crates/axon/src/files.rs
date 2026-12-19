//! A directory of files, as the stores that keep state across a restart use it: a stream origin's history
//! (`axon_stream::DiskConfig`), a Paxos acceptor's leases (`axon_cluster::PaxosConfig::store`) and a [`Log`] of keyed
//! records. [`OsFiles`] is the file system, [`MemoryFiles`] keeps them in memory, and a test's own may drop what was not
//! synced.

use std::collections::BTreeMap;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::Arc;

use bytes::{Bytes, BytesMut};
#[cfg(feature = "system")]
use parking_lot::Mutex;
use parking_lot::RwLock;

mod log;
#[cfg(feature = "system")]
pub use log::DurableWatch;
pub use log::{Address, Appended, Entry, KeyInfo, Log, LogConfig, LogError, LogPage, LogReader, LogStats, Lsn};

/// What a [`Files`] call returns: it starts nothing until it is polled.
pub type FileFuture<T> = Pin<Box<dyn Future<Output = io::Result<T>> + Send>>;

/// A directory of files, as a store uses it. Each method returns a future that starts nothing until it is polled and
/// borrows nothing, so an actor's handler may call them and await them in one `cx.submit_future` job: a store reads
/// and writes in one step. A read sees every write whose future completed before the read was called.
pub trait Files: Send + Sync {
    /// Each file's name and length.
    fn list(&self) -> FileFuture<Vec<(String, u64)>>;

    /// The file's bytes, synced first: a process that crashed mid-write may have left some in the page cache only,
    /// and what is read is served as durable.
    fn read(&self, name: &str) -> FileFuture<Vec<u8>>;

    /// Up to `len` of the file's bytes from `offset` on, fewer past its end, synced first as `read` is. This default
    /// reads the whole file; `OsFiles` reads only the range.
    fn read_range(&self, name: &str, offset: u64, len: usize) -> FileFuture<Vec<u8>> {
        let read = self.read(name);
        Box::pin(async move {
            let mut data = read.await?;
            let start = offset.min(data.len() as u64) as usize;
            data.truncate(start.saturating_add(len));
            data.drain(..start);
            Ok(data)
        })
    }

    /// Reads several `(name, offset, len)` ranges in order, synced first as `read_range` is. `OsFiles` executes the
    /// whole batch in one blocking call to amortize thread handoff overhead.
    #[doc(hidden)]
    fn read_ranges(&self, ranges: Vec<(String, u64, usize)>) -> FileFuture<Vec<Vec<u8>>> {
        let futs: Vec<FileFuture<Vec<u8>>> =
            ranges.into_iter().map(|(name, offset, len)| self.read_range(&name, offset, len)).collect();
        Box::pin(async move {
            let mut out = Vec::with_capacity(futs.len());
            for fut in futs {
                out.push(fut.await?);
            }
            Ok(out)
        })
    }

    /// Fast synchronous batch read into one contiguous buffer for in-memory backends that never block.
    ///
    /// Returns `None` for async or blocking backends (such as `OsFiles`). When `Some(Ok(()))` is returned, each
    /// `(name, offset, len)` slice has been appended to `out` in order and its actual length written to `lens[i]`.
    #[doc(hidden)]
    fn read_ranges_sync(
        &self,
        _ranges: &[(&str, u64, usize)],
        _out: &mut BytesMut,
        _lens: &mut [usize],
    ) -> Option<io::Result<()>> {
        None
    }

    /// The ops in order, all durable once it returns `Ok`.
    ///
    /// What it appends or writes before a `Remove`, `Truncate` or `Replace` is synced before that op takes effect, so
    /// a crash never keeps the op and loses the appends before it: `[Append(new, ..), Remove(old)]` leaves one of the
    /// two whole. An apply with no such op after an append syncs once, at its end. Otherwise a crash inside an apply may
    /// leave any of its ops done or not, an append in part (a torn tail: frame what you append, with [`crc32`]), any
    /// part of a `Write`, and a `Replace` whole or not at all.
    ///
    /// On an error a truncation, removal or replacement may have happened, and the appends before the last that did
    /// stay, synced, as it does: they may be all that is left of what it removed. None of the appends after it stay. A
    /// `Write` may have landed in whole or in part. Applied again, the same ops end the same, but for appends that
    /// stayed, which are appended twice: frame what you append, and skip a frame read twice.
    fn apply(&self, ops: Vec<FileOp>) -> FileFuture<()>;
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FileOp {
    /// Creates the file if it is missing.
    Append(String, Bytes),
    /// Cuts the file to at most this length. A missing file is not an error, nor for `Remove`: a write tried again
    /// may find it gone.
    Truncate(String, u64),
    Remove(String),
    /// The file's whole content, created if it is missing: after any crash it holds the old content or the new, never
    /// part of either.
    Replace(String, Bytes),
    /// Writes over the file's bytes from the offset on: it never grows the file, and fails with `InvalidInput` past
    /// its end and `NotFound` for a missing file. Synced as an append is. A file zero-filled once and then written over
    /// syncs faster than one that grows, whose new length must be synced too.
    Write(String, u64, Bytes),
}

static CRC_TABLES: [[u32; 256]; 16] = {
    let mut tables = [[0u32; 256]; 16];
    let mut i = 0;
    while i < 256 {
        let mut c = i as u32;
        let mut k = 0;
        while k < 8 {
            c = if c & 1 == 1 { 0xedb8_8320 ^ (c >> 1) } else { c >> 1 };
            k += 1;
        }
        tables[0][i] = c;
        i += 1;
    }
    let mut t = 1;
    while t < 16 {
        let mut i = 0;
        while i < 256 {
            let prev = tables[t - 1][i];
            tables[t][i] = (prev >> 8) ^ tables[0][(prev & 0xff) as usize];
            i += 1;
        }
        t += 1;
    }
    tables
};

/// CRC-32 (IEEE), as zlib has it: what the stores' frames carry, so a torn or rotten tail is told from a record.
pub fn crc32(data: &[u8]) -> u32 {
    let mut c = !0u32;
    let (chunks, mut rest) = data.as_chunks::<16>();
    for chunk in chunks {
        let w0 = u32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]) ^ c;
        let w1 = u32::from_le_bytes([chunk[4], chunk[5], chunk[6], chunk[7]]);
        let w2 = u32::from_le_bytes([chunk[8], chunk[9], chunk[10], chunk[11]]);
        let w3 = u32::from_le_bytes([chunk[12], chunk[13], chunk[14], chunk[15]]);
        c = CRC_TABLES[15][(w0 & 0xff) as usize]
            ^ CRC_TABLES[14][((w0 >> 8) & 0xff) as usize]
            ^ CRC_TABLES[13][((w0 >> 16) & 0xff) as usize]
            ^ CRC_TABLES[12][(w0 >> 24) as usize]
            ^ CRC_TABLES[11][(w1 & 0xff) as usize]
            ^ CRC_TABLES[10][((w1 >> 8) & 0xff) as usize]
            ^ CRC_TABLES[9][((w1 >> 16) & 0xff) as usize]
            ^ CRC_TABLES[8][(w1 >> 24) as usize]
            ^ CRC_TABLES[7][(w2 & 0xff) as usize]
            ^ CRC_TABLES[6][((w2 >> 8) & 0xff) as usize]
            ^ CRC_TABLES[5][((w2 >> 16) & 0xff) as usize]
            ^ CRC_TABLES[4][(w2 >> 24) as usize]
            ^ CRC_TABLES[3][(w3 & 0xff) as usize]
            ^ CRC_TABLES[2][((w3 >> 8) & 0xff) as usize]
            ^ CRC_TABLES[1][((w3 >> 16) & 0xff) as usize]
            ^ CRC_TABLES[0][(w3 >> 24) as usize];
    }
    if let Some((head, tail)) = rest.split_at_checked(8) {
        let w0 = u32::from_le_bytes([head[0], head[1], head[2], head[3]]) ^ c;
        let w1 = u32::from_le_bytes([head[4], head[5], head[6], head[7]]);
        c = CRC_TABLES[7][(w0 & 0xff) as usize]
            ^ CRC_TABLES[6][((w0 >> 8) & 0xff) as usize]
            ^ CRC_TABLES[5][((w0 >> 16) & 0xff) as usize]
            ^ CRC_TABLES[4][(w0 >> 24) as usize]
            ^ CRC_TABLES[3][(w1 & 0xff) as usize]
            ^ CRC_TABLES[2][((w1 >> 8) & 0xff) as usize]
            ^ CRC_TABLES[1][((w1 >> 16) & 0xff) as usize]
            ^ CRC_TABLES[0][(w1 >> 24) as usize];
        rest = tail;
    }
    for &b in rest {
        c = CRC_TABLES[0][((c ^ u32::from(b)) & 0xff) as usize] ^ (c >> 8);
    }
    !c
}

/// The bytes a `Write` of `len` at `offset` covers in a file of `file_len`: `InvalidInput` past its end.
#[doc(hidden)]
pub fn written_range(file_len: u64, offset: u64, len: usize) -> io::Result<std::ops::Range<usize>> {
    match offset.checked_add(len as u64) {
        Some(end) if end <= file_len => Ok(offset as usize..end as usize),
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("a write of {len} bytes at {offset} is past the end, {file_len}"),
        )),
    }
}

/// In-memory file buffer with copy-on-write single-range overlay so forked snapshots avoid copying
/// untouched bytes on `Write`, `Append`, or `Truncate`.
#[derive(Clone)]
enum MemFile {
    Flat(Arc<Vec<u8>>),
    Patched { base: Arc<Vec<u8>>, offset: usize, patch: Bytes, len: usize },
}

impl MemFile {
    #[inline]
    fn len(&self) -> usize {
        match self {
            Self::Flat(data) => data.len(),
            Self::Patched { len, .. } => *len,
        }
    }

    fn read_slice_into_vec(&self, start: usize, end: usize) -> Vec<u8> {
        let count = end.saturating_sub(start);
        match self {
            Self::Flat(data) => data[start..end].to_vec(),
            Self::Patched { base, offset, patch, .. } => {
                let mut out = Vec::with_capacity(count);
                let patch_start = *offset;
                let patch_end = patch_start + patch.len();
                let p1 = end.min(patch_start);
                if start < p1 {
                    out.extend_from_slice(&base[start..p1]);
                }
                let q0 = start.max(patch_start);
                let q1 = end.min(patch_end);
                if q0 < q1 {
                    out.extend_from_slice(&patch[q0 - patch_start..q1 - patch_start]);
                }
                let r0 = start.max(patch_end);
                if r0 < end {
                    out.extend_from_slice(&base[r0..end]);
                }
                out
            }
        }
    }

    fn extend_range_into(&self, start: usize, end: usize, out: &mut BytesMut) {
        match self {
            Self::Flat(data) => out.extend_from_slice(&data[start..end]),
            Self::Patched { base, offset, patch, .. } => {
                let patch_start = *offset;
                let patch_end = patch_start + patch.len();
                let p1 = end.min(patch_start);
                if start < p1 {
                    out.extend_from_slice(&base[start..p1]);
                }
                let q0 = start.max(patch_start);
                let q1 = end.min(patch_end);
                if q0 < q1 {
                    out.extend_from_slice(&patch[q0 - patch_start..q1 - patch_start]);
                }
                let r0 = start.max(patch_end);
                if r0 < end {
                    out.extend_from_slice(&base[r0..end]);
                }
            }
        }
    }

    fn materialize(&mut self) -> &mut Vec<u8> {
        if let Self::Patched { .. } = self {
            let full = self.read_slice_into_vec(0, self.len());
            *self = Self::Flat(Arc::new(full));
        }
        match self {
            Self::Flat(data) => Arc::make_mut(data),
            Self::Patched { .. } => unreachable!("materialized above"),
        }
    }
}

/// Files in memory, shared by every clone and gone with the last: for tests, and for a store whose node never
/// restarts. Every write is durable at once.
#[derive(Clone, Default)]
pub struct MemoryFiles(Arc<RwLock<BTreeMap<String, MemFile>>>);

impl MemoryFiles {
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns an independent copy-on-write snapshot of the files currently stored.
    /// Mutations to the returned handle do not affect `self` and vice versa.
    pub fn fork(&self) -> Self {
        Self(Arc::new(RwLock::new(self.0.read().clone())))
    }

    /// Materializes any single-range overlays into flat buffers so subsequent forks can overlay cheaply.
    #[doc(hidden)]
    pub fn flatten(&self) {
        let mut files = self.0.write();
        for file in files.values_mut() {
            if let MemFile::Patched { .. } = file {
                let full = file.read_slice_into_vec(0, file.len());
                *file = MemFile::Flat(Arc::new(full));
            }
        }
    }
}

impl Files for MemoryFiles {
    fn list(&self) -> FileFuture<Vec<(String, u64)>> {
        Box::pin(std::future::ready(Ok(self
            .0
            .read()
            .iter()
            .map(|(name, data)| (name.clone(), data.len() as u64))
            .collect())))
    }

    fn read(&self, name: &str) -> FileFuture<Vec<u8>> {
        Box::pin(std::future::ready(
            self.0
                .read()
                .get(name)
                .map(|d| d.read_slice_into_vec(0, d.len()))
                .ok_or_else(|| io::ErrorKind::NotFound.into()),
        ))
    }

    fn read_range(&self, name: &str, offset: u64, len: usize) -> FileFuture<Vec<u8>> {
        let res = {
            let files = self.0.read();
            files
                .get(name)
                .map(|data| {
                    let file_len = data.len();
                    let start = offset.min(file_len as u64) as usize;
                    let end = start.saturating_add(len).min(file_len);
                    data.read_slice_into_vec(start, end)
                })
                .ok_or_else(|| io::ErrorKind::NotFound.into())
        };
        Box::pin(std::future::ready(res))
    }

    fn read_ranges(&self, ranges: Vec<(String, u64, usize)>) -> FileFuture<Vec<Vec<u8>>> {
        let res = (|| {
            let files = self.0.read();
            let mut out = Vec::with_capacity(ranges.len());
            let mut last: Option<(&str, &MemFile)> = None;
            for (name, offset, len) in &ranges {
                let data = if let Some((prev, data)) = last
                    && prev == name.as_str()
                {
                    data
                } else {
                    let data = files.get(name.as_str()).ok_or_else(|| io::Error::from(io::ErrorKind::NotFound))?;
                    last = Some((name.as_str(), data));
                    data
                };
                let file_len = data.len();
                let start = (*offset).min(file_len as u64) as usize;
                let end = start.saturating_add(*len).min(file_len);
                out.push(data.read_slice_into_vec(start, end));
            }
            Ok(out)
        })();
        Box::pin(std::future::ready(res))
    }

    fn read_ranges_sync(
        &self,
        ranges: &[(&str, u64, usize)],
        out: &mut BytesMut,
        lens: &mut [usize],
    ) -> Option<io::Result<()>> {
        debug_assert_eq!(ranges.len(), lens.len());
        let files = self.0.read();
        let total: usize = ranges.iter().map(|(_, _, l)| *l).sum();
        out.reserve(total);
        let mut last: Option<(&str, &MemFile)> = None;
        for (idx, &(name, offset, len)) in ranges.iter().enumerate() {
            let data = if let Some((prev, data)) = last
                && prev == name
            {
                data
            } else {
                let Some(entry) = files.get(name) else {
                    return Some(Err(io::ErrorKind::NotFound.into()));
                };
                last = Some((name, entry));
                entry
            };
            let file_len = data.len();
            let start = offset.min(file_len as u64) as usize;
            let end = start.saturating_add(len).min(file_len);
            data.extend_range_into(start, end, out);
            lens[idx] = end - start;
        }
        Some(Ok(()))
    }

    fn apply(&self, ops: Vec<FileOp>) -> FileFuture<()> {
        let mut files = self.0.write();
        let applied = ops.into_iter().try_for_each(|op| {
            match op {
                FileOp::Append(name, bytes) => {
                    if let Some(existing) = files.get_mut(&name) {
                        if !bytes.is_empty() {
                            if let MemFile::Flat(base) = existing
                                && Arc::strong_count(base) > 1
                            {
                                let offset = base.len();
                                let len = offset + bytes.len();
                                *existing = MemFile::Patched { base: Arc::clone(base), offset, patch: bytes, len };
                            } else {
                                existing.materialize().extend_from_slice(&bytes);
                            }
                        }
                    } else {
                        files.insert(name, MemFile::Flat(Arc::new(bytes.into())));
                    }
                }
                FileOp::Truncate(name, len) => {
                    if let Some(existing) = files.get_mut(&name)
                        && (existing.len() as u64) > len
                    {
                        let target = len as usize;
                        if let MemFile::Flat(base) = existing
                            && Arc::strong_count(base) > 1
                        {
                            *existing = MemFile::Patched {
                                base: Arc::clone(base),
                                offset: 0,
                                patch: Bytes::new(),
                                len: target,
                            };
                        } else {
                            existing.materialize().truncate(target);
                        }
                    }
                }
                FileOp::Remove(name) => drop(files.remove(&name)),
                FileOp::Replace(name, bytes) => drop(files.insert(name, MemFile::Flat(Arc::new(bytes.into())))),
                FileOp::Write(name, offset, bytes) => {
                    let existing = files.get_mut(&name).ok_or(io::ErrorKind::NotFound)?;
                    let range = written_range(existing.len() as u64, offset, bytes.len())?;
                    if !range.is_empty() {
                        if let MemFile::Flat(base) = existing
                            && Arc::strong_count(base) > 1
                        {
                            let len = base.len();
                            *existing =
                                MemFile::Patched { base: Arc::clone(base), offset: range.start, patch: bytes, len };
                        } else {
                            existing.materialize()[range].copy_from_slice(&bytes);
                        }
                    }
                }
            }
            Ok(())
        });
        Box::pin(std::future::ready(applied))
    }
}

/// The file system, in one directory, created when it is first listed or written. Its reads and writes block, so each
/// runs on tokio's blocking pool when polled inside a tokio runtime, and in place, inside the poll, where none is
/// entered: on a `JobExecutor::thread_pool` job's thread, which is there to block. A custom executor that polls jobs on
/// a reactor of another kind would block that reactor. The files a write appended to are synced together, up to 64 at
/// once on threads of the write's own: a sync waits for the device, which takes those of several files together.
///
/// The first list or write locks the directory (its file `.lock`) until this is dropped and every write it started has
/// landed: another `OsFiles` on the directory, in this process or another, fails meanwhile with `ResourceBusy`, and a
/// store starting on it with that error. A `Replace` writes `.replacing.<name>`, syncs it and renames it over the file;
/// `list` never shows one, and the first lock removes what a crash left of one. The same holds for `.spare.<n>`, the
/// zero-filled file kept ready on unix to become the next preallocated log segment.
#[cfg(feature = "system")]
pub struct OsFiles(Arc<Dir>);

#[cfg(feature = "system")]
struct Dir {
    path: std::path::PathBuf,
    lock: Mutex<Option<DirLock>>,
    cache: Mutex<FdCache>,
    sync_pool: SyncPool,
    #[cfg(unix)]
    spare: Arc<SparePool>,
}

#[cfg(all(feature = "system", unix))]
impl Drop for Dir {
    fn drop(&mut self) {
        self.spare.close();
    }
}

#[cfg(feature = "system")]
struct DirLock {
    _lock: std::fs::File,
    dir: Arc<std::fs::File>,
}

/// Bounded open-file cache and synced-file tracker for one [`OsFiles`] directory.
///
/// The FD count stays well under typical `RLIMIT_NOFILE` limits, while `synced` tracks names whose bytes are known
/// durable in this instance (invalidated before any mutation and on any error) so repeated reads skip redundant
/// `fdatasync` calls without weakening crash-recovery reads of files left by a prior process.
#[cfg(feature = "system")]
const MAX_CACHED_FDS: usize = 512;
#[cfg(feature = "system")]
const MAX_SYNCED_NAMES: usize = 16_384;

#[cfg(feature = "system")]
#[derive(Default)]
struct CachedFds {
    /// Opened `read(true).append(true)` for `FileOp::Append` (and usable by `read_at` on Unix).
    append: Option<Arc<std::fs::File>>,
    /// Opened `read(true).write(true)` for `FileOp::Write` (and usable by `read_at` on Unix).
    rw: Option<Arc<std::fs::File>>,
    /// Opened read-only for `read` / `read_range` when no write handle is cached.
    ro: Option<Arc<std::fs::File>>,
    /// Last known file length after a completed open/append by this `OsFiles` instance.
    known_len: Option<u64>,
    last_used: u64,
}

#[cfg(feature = "system")]
impl CachedFds {
    fn fd_count(&self) -> usize {
        usize::from(self.append.is_some()) + usize::from(self.rw.is_some()) + usize::from(self.ro.is_some())
    }
}

#[cfg(feature = "system")]
#[derive(Default)]
struct FdCache {
    entries: std::collections::HashMap<String, CachedFds>,
    lru: std::collections::VecDeque<(String, u64)>,
    tick: u64,
    open_fds: usize,
    synced: std::collections::HashSet<String>,
    /// Active `apply` calls currently mutating each file: while non-zero, reads never mark it synced.
    active_writers: std::collections::HashMap<String, u32>,
    /// Bumped before any mutation so a concurrent read's `sync_data` never records stale state.
    mutation_epoch: u64,
}

#[cfg(feature = "system")]
impl FdCache {
    fn compact_lru_if_needed(&mut self) {
        if self.lru.len() > MAX_CACHED_FDS * 4 {
            let entries = &self.entries;
            self.lru.retain(|(name, tick)| entries.get(name).is_some_and(|e| e.last_used == *tick));
        }
    }

    fn evict_if_needed(&mut self) {
        while self.open_fds >= MAX_CACHED_FDS {
            let Some((name, tick)) = self.lru.pop_front() else {
                self.clear_fds();
                return;
            };
            if self.entries.get(&name).is_some_and(|e| e.last_used == tick)
                && let Some(removed) = self.entries.remove(&name)
            {
                self.open_fds = self.open_fds.saturating_sub(removed.fd_count());
            }
        }
    }

    fn clear_fds(&mut self) {
        self.entries.clear();
        self.lru.clear();
        self.open_fds = 0;
    }

    #[cfg(unix)]
    fn get_readable(&self, name: &str) -> Option<Arc<std::fs::File>> {
        let entry = self.entries.get(name)?;
        entry.rw.as_ref().or(entry.append.as_ref()).or(entry.ro.as_ref()).map(Arc::clone)
    }

    #[cfg(unix)]
    fn get_append_with_len(&self, name: &str) -> Option<(Arc<std::fs::File>, Option<u64>)> {
        let entry = self.entries.get(name)?;
        let file = entry.append.as_ref().map(Arc::clone)?;
        let solo = self.active_writers.get(name).copied().unwrap_or(0) <= 1;
        Some((file, solo.then_some(entry.known_len).flatten()))
    }

    #[cfg(unix)]
    fn set_known_len(&mut self, name: &str, len: u64) {
        if self.active_writers.get(name).copied().unwrap_or(0) <= 1
            && let Some(entry) = self.entries.get_mut(name)
        {
            entry.known_len = Some(len);
        }
    }

    #[cfg(unix)]
    fn get_rw_with_len(&self, name: &str) -> Option<(Arc<std::fs::File>, Option<u64>)> {
        let entry = self.entries.get(name)?;
        let file = entry.rw.as_ref().map(Arc::clone)?;
        let solo = self.active_writers.get(name).copied().unwrap_or(0) <= 1;
        Some((file, solo.then_some(entry.known_len).flatten()))
    }

    #[cfg(unix)]
    fn insert_ro(&mut self, name: String, file: Arc<std::fs::File>) {
        if let Some(entry) = self.entries.get_mut(&name) {
            if entry.rw.is_some() || entry.append.is_some() || entry.ro.is_some() {
                return;
            }
            entry.ro = Some(file);
            self.open_fds += 1;
            return;
        }
        self.evict_if_needed();
        self.tick = self.tick.wrapping_add(1);
        let tick = self.tick;
        self.entries.insert(name.clone(), CachedFds { ro: Some(file), last_used: tick, ..CachedFds::default() });
        self.lru.push_back((name, tick));
        self.open_fds += 1;
        self.compact_lru_if_needed();
    }

    #[cfg(unix)]
    fn insert_append(&mut self, name: &str, file: Arc<std::fs::File>, known_len: Option<u64>) {
        if let Some(entry) = self.entries.get_mut(name) {
            let before = entry.fd_count();
            entry.append = Some(file);
            entry.ro = None;
            entry.known_len = known_len;
            let after = entry.fd_count();
            self.open_fds = self.open_fds + after - before;
            return;
        }
        self.evict_if_needed();
        self.tick = self.tick.wrapping_add(1);
        let tick = self.tick;
        let owned = name.to_owned();
        self.entries.insert(
            owned.clone(),
            CachedFds { append: Some(file), known_len, last_used: tick, ..CachedFds::default() },
        );
        self.lru.push_back((owned, tick));
        self.open_fds += 1;
        self.compact_lru_if_needed();
    }

    #[cfg(unix)]
    fn insert_rw(&mut self, name: &str, file: Arc<std::fs::File>, known_len: Option<u64>) {
        if let Some(entry) = self.entries.get_mut(name) {
            let before = entry.fd_count();
            entry.rw = Some(file);
            entry.ro = None;
            if known_len.is_some() {
                entry.known_len = known_len;
            }
            let after = entry.fd_count();
            self.open_fds = self.open_fds + after - before;
            return;
        }
        self.evict_if_needed();
        self.tick = self.tick.wrapping_add(1);
        let tick = self.tick;
        let owned = name.to_owned();
        self.entries
            .insert(owned.clone(), CachedFds { rw: Some(file), known_len, last_used: tick, ..CachedFds::default() });
        self.lru.push_back((owned, tick));
        self.open_fds += 1;
        self.compact_lru_if_needed();
    }

    fn begin_write(&mut self, name: &str) {
        self.mutation_epoch = self.mutation_epoch.wrapping_add(1);
        self.synced.remove(name);
        if let Some(count) = self.active_writers.get_mut(name) {
            *count += 1;
        } else {
            self.active_writers.insert(name.to_owned(), 1);
        }
    }

    fn end_write(&mut self, name: &str, synced: bool) {
        self.mutation_epoch = self.mutation_epoch.wrapping_add(1);
        let idle = match self.active_writers.get_mut(name) {
            Some(count) => {
                *count = count.saturating_sub(1);
                if *count == 0 {
                    self.active_writers.remove(name);
                    true
                } else {
                    false
                }
            }
            None => true,
        };
        if idle && synced {
            self.mark_synced_inner(name);
        } else {
            self.synced.remove(name);
        }
    }

    fn is_writing(&self, name: &str) -> bool {
        self.active_writers.contains_key(name)
    }

    fn invalidate(&mut self, name: &str) {
        self.mutation_epoch = self.mutation_epoch.wrapping_add(1);
        self.synced.remove(name);
        if let Some(removed) = self.entries.remove(name) {
            self.open_fds = self.open_fds.saturating_sub(removed.fd_count());
        }
    }

    fn mark_synced_inner(&mut self, name: &str) {
        if self.synced.contains(name) {
            return;
        }
        if self.synced.len() >= MAX_SYNCED_NAMES {
            self.synced.clear();
        }
        self.synced.insert(name.to_owned());
    }

    fn mark_synced_from_read(&mut self, name: &str, epoch: u64) {
        if self.mutation_epoch == epoch && !self.is_writing(name) {
            self.mark_synced_inner(name);
        }
    }
}

#[cfg(feature = "system")]
fn open_with_retry<T>(cache: &Mutex<FdCache>, mut open: impl FnMut() -> io::Result<T>) -> io::Result<T> {
    match open() {
        Err(e) if matches!(e.raw_os_error(), Some(23 | 24)) => {
            let had_fds = {
                let mut c = cache.lock();
                let had = c.open_fds > 0;
                c.clear_fds();
                had
            };
            if had_fds { open() } else { Err(e) }
        }
        other => other,
    }
}

#[cfg(all(feature = "system", unix))]
fn write_all_at(file: &std::fs::File, mut bytes: &[u8], mut offset: u64) -> io::Result<()> {
    use std::os::unix::fs::FileExt;
    while !bytes.is_empty() {
        match file.write_at(bytes, offset) {
            Ok(0) => return Err(io::Error::new(io::ErrorKind::WriteZero, "failed to write whole buffer")),
            Ok(n) => {
                bytes = &bytes[n..];
                offset += n as u64;
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

#[cfg(all(feature = "system", unix))]
fn read_range_at(file: &std::fs::File, offset: u64, len: usize) -> io::Result<Vec<u8>> {
    use std::os::unix::fs::FileExt;
    if len == 0 {
        return Ok(Vec::new());
    }
    let target = if len <= 64 << 10 {
        len
    } else {
        let left = file.metadata()?.len().saturating_sub(offset);
        left.min(len as u64) as usize
    };
    if target == 0 {
        return Ok(Vec::new());
    }
    let mut data = vec![0u8; target];
    let mut got = 0;
    while got < target {
        let Some(at) = offset.checked_add(got as u64) else { break };
        match file.read_at(&mut data[got..], at) {
            Ok(0) => break,
            Ok(n) => got += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    data.truncate(got);
    Ok(data)
}

#[cfg(feature = "system")]
const LOCK: &str = ".lock";
#[cfg(feature = "system")]
const REPLACING: &str = ".replacing.";
#[cfg(feature = "system")]
const SPARE: &str = ".spare.";

/// The least new file that is made of the spare, and the least zeros at its end. Above a log's default `fill_ahead`
/// of 256 KiB: a segment filled ahead a little at a time ends in too few zeros, and is written as it is.
#[cfg(all(feature = "system", unix))]
const SPARE_MIN_FILE_BYTES: usize = 1 << 20;
#[cfg(all(feature = "system", unix))]
const SPARE_MIN_ZEROS: usize = 512 << 10;

#[cfg(all(feature = "system", unix))]
fn non_zero_prefix_len(bytes: &[u8]) -> usize {
    const CHUNK: usize = 64;
    let mut end = bytes.len();
    while end >= CHUNK && bytes[end - CHUNK..end] == [0u8; CHUNK] {
        end -= CHUNK;
    }
    while end > 0 && bytes[end - 1] == 0 {
        end -= 1;
    }
    end
}

/// Where the build of a directory's next spare is.
#[cfg(all(feature = "system", unix))]
#[derive(Clone, Copy, PartialEq, Eq)]
enum SpareBuild {
    Idle,
    /// On its way to the blocking pool. It has not touched the directory, and will not once the pool is closed.
    Queued,
    Running,
}

#[cfg(all(feature = "system", unix))]
struct SpareState {
    ready: Option<(std::path::PathBuf, u64, std::fs::File)>,
    build: SpareBuild,
    seq: u64,
    closed: bool,
}

/// One zero-filled, synced spare file for an [`OsFiles`] directory, built off the write path.
///
/// A new file of 1 MiB or more that ends in 512 KiB or more of zeros is a preallocated log segment. The next one
/// takes the spare: only the bytes before the zeros are written and synced, and the spare is renamed into place.
#[cfg(all(feature = "system", unix))]
struct SparePool {
    dir_path: std::path::PathBuf,
    state: Mutex<SpareState>,
    wake: parking_lot::Condvar,
}

#[cfg(all(feature = "system", unix))]
impl SparePool {
    fn new(dir_path: std::path::PathBuf) -> Self {
        Self {
            dir_path,
            state: Mutex::new(SpareState { ready: None, build: SpareBuild::Idle, seq: 0, closed: false }),
            wake: parking_lot::Condvar::new(),
        }
    }

    fn take(&self, size: u64) -> Option<(std::path::PathBuf, std::fs::File)> {
        let mut st = self.state.lock();
        if st.ready.as_ref().is_some_and(|(_, s, _)| *s == size) {
            let (path, _, file) = st.ready.take().expect("checked");
            Some((path, file))
        } else {
            None
        }
    }

    /// Removes the spare and stops the build of the next. It waits for a build that has started, a chunk's write and
    /// sync at most: the directory's lock is freed after this, and nothing of this pool may touch the directory then.
    fn close(&self) {
        let mut st = self.state.lock();
        st.closed = true;
        self.wake.notify_all();
        while st.build == SpareBuild::Running {
            self.wake.wait(&mut st);
        }
        if let Some((path, _, file)) = st.ready.take() {
            drop(file);
            let _ = std::fs::remove_file(path);
        }
    }

    fn schedule_refill(self: &Arc<Self>, size: u64) {
        // The runtime this apply runs on: one kept from an earlier apply may be gone.
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let seq = {
            let mut st = self.state.lock();
            if st.closed || st.build != SpareBuild::Idle || st.ready.as_ref().is_some_and(|(_, s, _)| *s == size) {
                return;
            }
            if let Some((old_path, _, old_file)) = st.ready.take() {
                drop(old_file);
                let _ = std::fs::remove_file(old_path);
            }
            st.build = SpareBuild::Queued;
            st.seq += 1;
            st.seq
        };
        let job = SpareJob { pool: Arc::clone(self), seq };
        #[expect(
            clippy::disallowed_methods,
            reason = "pre-zeroing the next WAL segment file blocks; it runs on the blocking pool"
        )]
        runtime.spawn_blocking(move || job.pool.build_spare(size, job.seq));
    }

    fn build_spare(&self, size: u64, seq: u64) {
        {
            let mut st = self.state.lock();
            if st.closed {
                st.build = SpareBuild::Idle;
                return;
            }
            st.build = SpareBuild::Running;
        }
        let path = self.dir_path.join(format!("{SPARE}{seq}"));
        let built = self.fill(&path, size);
        let mut st = self.state.lock();
        st.build = SpareBuild::Idle;
        match built {
            Ok(file) if !st.closed => st.ready = Some((path, size, file)),
            // Gone before a `close` that waits is woken.
            _ => drop(std::fs::remove_file(&path)),
        }
        self.wake.notify_all();
    }

    /// A new file of `size` zeros, synced. In chunks with a pause between and a sync each, so the journal never takes
    /// a burst of megabytes that would hold up the commits beside it.
    fn fill(&self, path: &std::path::Path, size: u64) -> io::Result<std::fs::File> {
        use std::io::Write;
        const CHUNK: usize = 256 << 10;
        let mut file = std::fs::OpenOptions::new().create_new(true).read(true).write(true).open(path)?;
        let zeros = vec![0u8; CHUNK];
        let mut left = size;
        while left > 0 {
            let n = left.min(CHUNK as u64) as usize;
            file.write_all(&zeros[..n])?;
            file.sync_data()?;
            left -= n as u64;
            let mut st = self.state.lock();
            if left > 0 && !st.closed {
                self.wake.wait_for(&mut st, std::time::Duration::from_millis(2));
            }
            if st.closed {
                return Err(io::Error::new(io::ErrorKind::Interrupted, "the directory was closed"));
            }
        }
        Ok(file)
    }
}

/// A spare's build from when it is asked for. One that never ran, its runtime shut down first, or that unwound leaves
/// the pool free to build again, and a `close` with nothing to wait for.
#[cfg(all(feature = "system", unix))]
struct SpareJob {
    pool: Arc<SparePool>,
    seq: u64,
}

#[cfg(all(feature = "system", unix))]
impl Drop for SpareJob {
    fn drop(&mut self) {
        let mut st = self.pool.state.lock();
        // Only one build is under way at a time, so one of this number that is not idle is this one, unfinished.
        if st.seq == self.seq && st.build != SpareBuild::Idle {
            st.build = SpareBuild::Idle;
            self.pool.wake.notify_all();
        }
    }
}

#[cfg(feature = "system")]
impl OsFiles {
    pub fn new(dir: impl Into<std::path::PathBuf>) -> Self {
        Self(Arc::new(Dir::new(dir.into())))
    }

    #[cfg(test)]
    fn apply_now(dir: &std::path::Path, ops: &[FileOp]) -> io::Result<()> {
        std::fs::create_dir_all(dir)?;
        let temp = Dir::new(dir.to_path_buf());
        temp.apply_ops(ops, None)
    }
}

#[cfg(feature = "system")]
impl Dir {
    fn new(path: std::path::PathBuf) -> Self {
        Self {
            #[cfg(unix)]
            spare: Arc::new(SparePool::new(path.clone())),
            path,
            lock: Mutex::new(None),
            cache: Mutex::new(FdCache::default()),
            sync_pool: SyncPool::new(),
        }
    }

    fn lock(&self) -> io::Result<Arc<std::fs::File>> {
        let mut lock = self.lock.lock();
        if let Some(held) = lock.as_ref() {
            return Ok(Arc::clone(&held.dir));
        }
        std::fs::create_dir_all(&self.path)?;
        let file = std::fs::OpenOptions::new().create(true).truncate(false).write(true).open(self.path.join(LOCK))?;
        file.try_lock().map_err(|e| match e {
            std::fs::TryLockError::WouldBlock => io::Error::new(
                io::ErrorKind::ResourceBusy,
                format!("{} is in use by another store", self.path.display()),
            ),
            std::fs::TryLockError::Error(e) => e,
        })?;
        // No write of this `OsFiles` has begun: each takes the lock first.
        for entry in std::fs::read_dir(&self.path)? {
            let name = entry?.file_name();
            if name.to_str().is_some_and(|n| n.starts_with(REPLACING) || n.starts_with(SPARE)) {
                std::fs::remove_file(self.path.join(name))?;
            }
        }
        let dir = Arc::new(std::fs::File::open(&self.path)?);
        *lock = Some(DirLock { _lock: file, dir: Arc::clone(&dir) });
        Ok(dir)
    }

    /// Acquires the directory lock and lists files in a single `read_dir` pass when cold.
    fn lock_and_list(&self) -> io::Result<Vec<(String, u64)>> {
        let mut lock = self.lock.lock();
        if let Some(held) = lock.as_ref() {
            let dir_fd = Arc::clone(&held.dir);
            drop(lock);
            let mut files = Vec::new();
            for entry in std::fs::read_dir(&self.path)? {
                let entry = entry?;
                if let Ok(name) = entry.file_name().into_string()
                    && name != LOCK
                    && !name.starts_with(REPLACING)
                    && !name.starts_with(SPARE)
                {
                    files.push((name, entry.metadata()?.len()));
                }
            }
            dir_fd.sync_all()?;
            return Ok(files);
        }
        std::fs::create_dir_all(&self.path)?;
        let file = std::fs::OpenOptions::new().create(true).truncate(false).write(true).open(self.path.join(LOCK))?;
        file.try_lock().map_err(|e| match e {
            std::fs::TryLockError::WouldBlock => io::Error::new(
                io::ErrorKind::ResourceBusy,
                format!("{} is in use by another store", self.path.display()),
            ),
            std::fs::TryLockError::Error(e) => e,
        })?;
        let mut files = Vec::new();
        for entry in std::fs::read_dir(&self.path)? {
            let entry = entry?;
            let raw = entry.file_name();
            if raw.to_str().is_some_and(|n| n.starts_with(REPLACING) || n.starts_with(SPARE)) {
                std::fs::remove_file(self.path.join(raw))?;
            } else if let Ok(name) = raw.into_string()
                && name != LOCK
            {
                files.push((name, entry.metadata()?.len()));
            }
        }
        let dir = Arc::new(std::fs::File::open(&self.path)?);
        *lock = Some(DirLock { _lock: file, dir: Arc::clone(&dir) });
        drop(lock);
        // The names are read as durable too.
        dir.sync_all()?;
        Ok(files)
    }

    /// Writes `bytes` over `name` at `offset` and returns the handle, to sync. The length kept with a cached handle
    /// spares a write inside it the `fstat` that finds its range.
    fn write_over(&self, name: &str, offset: u64, bytes: &[u8], first_touch: bool) -> io::Result<Arc<std::fs::File>> {
        use std::fs::OpenOptions;
        #[cfg(unix)]
        let cached = {
            let mut cache = self.cache.lock();
            if first_touch {
                cache.begin_write(name);
            }
            cache.get_rw_with_len(name)
        };
        #[cfg(not(unix))]
        let cached: Option<(Arc<std::fs::File>, Option<u64>)> = {
            if first_touch {
                self.cache.lock().begin_write(name);
            }
            None
        };
        let (file, known_len) = match cached {
            Some(hit) => hit,
            None => {
                let path = self.path.join(name);
                let raw = open_with_retry(&self.cache, || OpenOptions::new().read(true).write(true).open(&path))?;
                let len = raw.metadata()?.len();
                let file = Arc::new(raw);
                #[cfg(unix)]
                self.cache.lock().insert_rw(name, Arc::clone(&file), Some(len));
                (file, Some(len))
            }
        };
        let fits_cached = known_len.is_some_and(|len| offset.checked_add(bytes.len() as u64).is_some_and(|e| e <= len));
        if !fits_cached {
            let len = file.metadata()?.len();
            written_range(len, offset, bytes.len())?;
            #[cfg(unix)]
            self.cache.lock().set_known_len(name, len);
        }
        #[cfg(unix)]
        write_all_at(&file, bytes, offset)?;
        #[cfg(not(unix))]
        {
            use std::io::{Seek, SeekFrom, Write};
            let mut f = &*file;
            f.seek(SeekFrom::Start(offset))?;
            f.write_all(bytes)?;
        }
        Ok(file)
    }

    /// An apply of one `FileOp::Write`, as a log's commit into a filled segment is: written and synced on this
    /// thread, with no [`Batch`] and no turn of the sync pool.
    #[cfg(unix)]
    fn apply_single_write(&self, name: &str, offset: u64, bytes: &[u8]) -> io::Result<()> {
        let result = self.write_over(name, offset, bytes, true).and_then(|file| self.sync_pool.sync_one(&file));
        let mut cache = self.cache.lock();
        if result.is_err() {
            cache.invalidate(name);
        }
        cache.end_write(name, result.is_ok());
        result
    }

    fn apply_ops(&self, ops: &[FileOp], dir_fd: Option<&std::fs::File>) -> io::Result<()> {
        #[cfg(unix)]
        if let [FileOp::Write(name, offset, bytes)] = ops {
            return self.apply_single_write(name, *offset, bytes);
        }
        let mut write = Batch {
            dir: self,
            dir_fd,
            appended: Vec::new(),
            appended_idx: std::collections::HashMap::new(),
            written: Vec::new(),
            touched: BTreeMap::new(),
            created: false,
            removed: false,
        };
        let result = ops.iter().try_for_each(|op| write.op(op)).and_then(|()| write.sync(true));
        let mut cache = self.cache.lock();
        if result.is_err() {
            for appended in &write.appended {
                let _ = appended.file.set_len(appended.before);
            }
            for &name in write.touched.keys() {
                cache.invalidate(name);
            }
        } else {
            #[cfg(unix)]
            for appended in &write.appended {
                cache.set_known_len(appended.name, appended.after);
            }
        }
        for (name, kept) in write.touched {
            cache.end_write(name, result.is_ok() && kept);
        }
        result
    }

    #[cfg(unix)]
    fn open_synced_for_read(&self, name: &str) -> io::Result<Arc<std::fs::File>> {
        let (epoch, is_synced, cached) = {
            let cache = self.cache.lock();
            (cache.mutation_epoch, cache.synced.contains(name) && !cache.is_writing(name), cache.get_readable(name))
        };
        let (file, was_cached) = match cached {
            Some(file) => (file, true),
            None => {
                let path = self.path.join(name);
                let raw = open_with_retry(&self.cache, || std::fs::File::open(&path))?;
                (Arc::new(raw), false)
            }
        };
        if !is_synced {
            file.sync_data()?;
            let mut cache = self.cache.lock();
            cache.mark_synced_from_read(name, epoch);
            if !was_cached && cache.mutation_epoch == epoch {
                cache.insert_ro(name.to_owned(), Arc::clone(&file));
            }
        } else if !was_cached {
            let mut cache = self.cache.lock();
            if cache.mutation_epoch == epoch {
                cache.insert_ro(name.to_owned(), Arc::clone(&file));
            }
        }
        Ok(file)
    }

    fn read_range_now(&self, name: &str, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        #[cfg(unix)]
        {
            let file = self.open_synced_for_read(name)?;
            read_range_at(&file, offset, len)
        }
        #[cfg(not(unix))]
        {
            use std::io::{Read, Seek, SeekFrom};
            let (epoch, is_synced) = {
                let cache = self.cache.lock();
                (cache.mutation_epoch, cache.synced.contains(name) && !cache.is_writing(name))
            };
            let mut file = std::fs::File::open(self.path.join(name))?;
            if !is_synced {
                file.sync_data()?;
                self.cache.lock().mark_synced_from_read(name, epoch);
            }
            if offset > 0 {
                file.seek(SeekFrom::Start(offset))?;
            }
            let left = file.metadata()?.len().saturating_sub(offset);
            let mut data = Vec::with_capacity(left.min(len as u64) as usize);
            file.take(len as u64).read_to_end(&mut data)?;
            Ok(data)
        }
    }
}

/// One `apply` under way.
#[cfg(feature = "system")]
struct Batch<'a> {
    dir: &'a Dir,
    dir_fd: Option<&'a std::fs::File>,
    /// Each file appended to since the last op that removed, cut or replaced a file, cut back to its length before on
    /// an error. What was appended before that op stays: synced before it, it may be all that is left of what it
    /// removed.
    appended: Vec<AppendedFile<'a>>,
    appended_idx: std::collections::HashMap<&'a str, usize>,
    /// Each file written over since the last sync. What a `Write` wrote over cannot be cut back.
    written: Vec<(&'a str, Arc<std::fs::File>)>,
    /// Each file mutated in this `apply`, and whether a successful completion leaves it present and synced.
    touched: BTreeMap<&'a str, bool>,
    /// Names made, and removed, since the directory was last synced.
    created: bool,
    removed: bool,
}

#[cfg(feature = "system")]
struct AppendedFile<'a> {
    file: Arc<std::fs::File>,
    name: &'a str,
    before: u64,
    after: u64,
    unsynced: bool,
}

#[cfg(feature = "system")]
impl<'a> Batch<'a> {
    fn touch(&mut self, name: &'a str, kept: bool) {
        if self.touched.insert(name, kept).is_none() {
            self.dir.cache.lock().begin_write(name);
        }
    }

    fn clear_appended(&mut self) {
        #[cfg(unix)]
        if !self.appended.is_empty() {
            let mut cache = self.dir.cache.lock();
            for a in &self.appended {
                cache.set_known_len(a.name, a.after);
            }
        }
        self.appended.clear();
        self.appended_idx.clear();
    }

    fn retain_appended_not(&mut self, name: &str) {
        self.appended.retain(|a| a.name != name);
        self.appended_idx.clear();
        for (i, a) in self.appended.iter().enumerate() {
            self.appended_idx.insert(a.name, i);
        }
    }

    /// Makes the new file `name` of the directory's spare, when `bytes` are a preallocated segment and a spare of
    /// their length is ready: the bytes before the zeros are written and synced, and the spare renamed. The next spare
    /// is asked for either way. `false` leaves the file to be made the plain way, as after a spare that could not be
    /// used: it is only a shortcut.
    #[cfg(unix)]
    fn take_spare(&mut self, name: &'a str, path: &std::path::Path, bytes: &[u8]) -> bool {
        use std::io::Seek;
        if bytes.len() < SPARE_MIN_FILE_BYTES || non_zero_prefix_len(&bytes[bytes.len() - SPARE_MIN_ZEROS..]) != 0 {
            return false;
        }
        let len = bytes.len() as u64;
        let spare = self.dir.spare.take(len);
        self.dir.spare.schedule_refill(len);
        let Some((spare_path, file)) = spare else { return false };
        let prefix = non_zero_prefix_len(bytes);
        // Not opened to append: left at its end, where a later append of this apply through the handle lands.
        let made = write_all_at(&file, &bytes[..prefix], 0)
            .and_then(|()| (&file).seek(io::SeekFrom::End(0)).map(drop))
            .and_then(|()| self.dir.sync_pool.sync_one(&file))
            .and_then(|()| std::fs::rename(&spare_path, path));
        if made.is_err() {
            drop(file);
            let _ = std::fs::remove_file(&spare_path);
            return false;
        }
        self.created = true;
        let file = Arc::new(file);
        self.dir.cache.lock().insert_rw(name, Arc::clone(&file), Some(len));
        // An append like any other: cut back to nothing with the rest if the apply fails.
        self.appended_idx.insert(name, self.appended.len());
        self.appended.push(AppendedFile { file, name, before: 0, after: len, unsynced: false });
        true
    }

    fn op(&mut self, op: &'a FileOp) -> io::Result<()> {
        use std::fs::{self, OpenOptions};
        use std::io::Write;
        match op {
            FileOp::Append(name, bytes) => {
                let at = match self.appended_idx.get(name.as_str()).copied() {
                    Some(at) => {
                        self.touched.insert(name, true);
                        at
                    }
                    None => {
                        let first_touch = self.touched.insert(name, true).is_none();
                        #[cfg(unix)]
                        let cached = {
                            let mut cache = self.dir.cache.lock();
                            if first_touch {
                                cache.begin_write(name);
                            }
                            cache.get_append_with_len(name)
                        };
                        #[cfg(not(unix))]
                        let cached: Option<(Arc<std::fs::File>, Option<u64>)> = {
                            if first_touch {
                                self.dir.cache.lock().begin_write(name);
                            }
                            None
                        };
                        let (file, before) = match cached {
                            Some((file, Some(known))) => (file, known),
                            Some((file, None)) => {
                                let before = file.metadata()?.len();
                                (file, before)
                            }
                            None => {
                                let path = self.dir.path.join(name);
                                let (raw, before) = if self.created {
                                    // Directory sync is already pending for this batch, so open+create in one syscall.
                                    let f = open_with_retry(&self.dir.cache, || {
                                        OpenOptions::new().create(true).read(true).append(true).open(&path)
                                    })?;
                                    let len = f.metadata()?.len();
                                    (f, len)
                                } else {
                                    let opened = open_with_retry(&self.dir.cache, || {
                                        OpenOptions::new().read(true).append(true).open(&path)
                                    });
                                    match opened {
                                        Ok(file) => {
                                            let len = file.metadata()?.len();
                                            (file, len)
                                        }
                                        Err(e) if e.kind() == io::ErrorKind::NotFound => {
                                            #[cfg(unix)]
                                            if self.take_spare(name, &path, bytes) {
                                                return Ok(());
                                            }
                                            self.created = true;
                                            match open_with_retry(&self.dir.cache, || {
                                                OpenOptions::new().create_new(true).read(true).append(true).open(&path)
                                            }) {
                                                Ok(f) => (f, 0),
                                                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                                                    let f = open_with_retry(&self.dir.cache, || {
                                                        OpenOptions::new().read(true).append(true).open(&path)
                                                    })?;
                                                    let len = f.metadata()?.len();
                                                    (f, len)
                                                }
                                                Err(e) => return Err(e),
                                            }
                                        }
                                        Err(e) => return Err(e),
                                    }
                                };
                                let file = Arc::new(raw);
                                #[cfg(unix)]
                                self.dir.cache.lock().insert_append(name, Arc::clone(&file), Some(before));
                                (file, before)
                            }
                        };
                        let at = self.appended.len();
                        self.appended.push(AppendedFile { file, name, before, after: before, unsynced: false });
                        self.appended_idx.insert(name, at);
                        at
                    }
                };
                let appended = &mut self.appended[at];
                (&*appended.file).write_all(bytes)?;
                appended.after = appended.after.saturating_add(bytes.len() as u64);
                appended.unsynced = true;
            }
            FileOp::Truncate(name, len) => {
                self.sync(false)?;
                self.touch(name, false);
                self.dir.cache.lock().invalidate(name);
                let path = self.dir.path.join(name);
                match open_with_retry(&self.dir.cache, || OpenOptions::new().write(true).open(&path)) {
                    Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                    file => {
                        let file = file?;
                        // Synced at once: a tail a boot cut that came back after a machine crash would be cut again,
                        // and every segment written since removed with it. Cut, it has landed, though its sync fails.
                        if file.metadata()?.len() > *len {
                            file.set_len(*len)?;
                            self.clear_appended();
                            #[cfg(test)]
                            if tests::fails(tests::SyncPoint::Truncated) {
                                return Err(io::Error::other("the truncated file's sync failed"));
                            }
                            file.sync_data()?;
                            self.touched.insert(name, true);
                        }
                    }
                }
            }
            FileOp::Remove(name) => {
                self.sync_but(name)?;
                self.touch(name, false);
                self.dir.cache.lock().invalidate(name);
                // Gone already, perhaps by a try of this write whose directory sync failed: synced at the end too.
                self.removed = true;
                match fs::remove_file(self.dir.path.join(name)) {
                    Err(e) if e.kind() == io::ErrorKind::NotFound => self.retain_appended_not(name),
                    Err(e) => return Err(e),
                    Ok(()) => self.clear_appended(),
                }
            }
            FileOp::Replace(name, bytes) => {
                self.sync_but(name)?;
                self.touch(name, true);
                self.dir.cache.lock().invalidate(name);
                let temp = self.dir.path.join(format!("{REPLACING}{name}"));
                let mut file = open_with_retry(&self.dir.cache, || {
                    OpenOptions::new().create(true).write(true).truncate(true).open(&temp)
                })?;
                file.write_all(bytes)?;
                file.sync_data()?;
                fs::rename(&temp, self.dir.path.join(name))?;
                self.created = true;
                self.clear_appended();
            }
            FileOp::Write(name, offset, bytes) => {
                // Not the append handle: on Linux a positioned write to a file opened to append lands at its end.
                let first_touch = self.touched.insert(name, true).is_none();
                let file = self.dir.write_over(name, *offset, bytes, first_touch)?;
                if !self.written.iter().any(|(n, _)| *n == name) {
                    self.written.push((name, file));
                }
            }
        }
        Ok(())
    }

    /// `sync`, but for `name`, which the op about to run replaces: its appends stay to be cut back if the op fails, and
    /// what was written over it is not synced, as the World's `Disk` charges it.
    fn sync_but(&mut self, name: &str) -> io::Result<()> {
        if let Some(&at) = self.appended_idx.get(name) {
            self.appended[at].unsynced = false;
        }
        self.written.retain(|(written, _)| *written != name);
        self.sync(false)
    }

    /// What was appended or written and the names made, before an op that may remove the only other copy; at the end
    /// also the names removed. Nothing when none of it changed since the last sync.
    fn sync(&mut self, end: bool) -> io::Result<()> {
        let mut unsynced_files = Vec::with_capacity(self.appended.len() + self.written.len());
        for a in &self.appended {
            if a.unsynced {
                unsynced_files.push(Arc::clone(&a.file));
            }
        }
        // A sync of a file takes what was written through any of its handles: one written over and appended to once.
        for (name, file) in &self.written {
            let already = self.appended_idx.get(name).is_some_and(|&i| self.appended[i].unsynced);
            if !already {
                unsynced_files.push(Arc::clone(file));
            }
        }
        self.dir.sync_pool.sync_each(unsynced_files)?;
        self.appended.iter_mut().for_each(|a| a.unsynced = false);
        self.written.clear();
        if self.created || end && self.removed {
            #[cfg(test)]
            if end && tests::fails(tests::SyncPoint::Dir) {
                return Err(io::Error::other("the directory's sync failed"));
            }
            match self.dir_fd {
                Some(fd) => fd.sync_all()?,
                None => std::fs::File::open(&self.dir.path)?.sync_all()?,
            }
            (self.created, self.removed) = (false, false);
        }
        Ok(())
    }
}

/// At most this many files of one apply are synced at once.
#[cfg(feature = "system")]
const SYNCS_AT_ONCE: usize = 64;

/// Reusable bounded worker pool that overlaps `fdatasync` calls across files within an `apply`.
#[cfg(feature = "system")]
struct SyncPool {
    shared: Arc<SyncPoolShared>,
    workers: Mutex<Vec<std::thread::JoinHandle<()>>>,
}

#[cfg(feature = "system")]
struct SyncPoolShared {
    state: Mutex<SyncPoolState>,
    cv: parking_lot::Condvar,
}

#[cfg(feature = "system")]
struct SyncPoolState {
    jobs: std::collections::VecDeque<Arc<SyncJob>>,
    shutdown: bool,
}

#[cfg(feature = "system")]
struct SyncJob {
    files: Vec<Arc<std::fs::File>>,
    next: std::sync::atomic::AtomicUsize,
    error: Mutex<Option<io::Error>>,
    state: Mutex<SyncJobState>,
    done: parking_lot::Condvar,
    #[cfg(test)]
    delay: std::time::Duration,
    #[cfg(test)]
    fail: Option<usize>,
}

#[cfg(feature = "system")]
struct SyncJobState {
    active_workers: usize,
    caller_done: bool,
}

#[cfg(feature = "system")]
impl SyncJob {
    fn work(&self) {
        use std::sync::atomic::Ordering;
        loop {
            let i = self.next.fetch_add(1, Ordering::Relaxed);
            let Some(file) = self.files.get(i) else { return };
            #[cfg(test)]
            std::thread::sleep(self.delay);
            // A test's delay stands in for the sync, so a timing test measures overlap, not the shared disk.
            #[cfg(test)]
            let synced = if self.fail == Some(i) {
                Err(io::Error::other("a file's sync failed"))
            } else if self.delay.is_zero() {
                file.sync_data()
            } else {
                Ok(())
            };
            #[cfg(not(test))]
            let synced = file.sync_data();
            if let Err(e) = synced {
                // The apply fails and cuts every append back: the files left need no sync.
                self.next.fetch_max(self.files.len(), Ordering::Relaxed);
                let mut err = self.error.lock();
                if err.is_none() {
                    *err = Some(e);
                }
                return;
            }
        }
    }
}

#[cfg(feature = "system")]
impl SyncPool {
    fn new() -> Self {
        Self {
            shared: Arc::new(SyncPoolShared {
                state: Mutex::new(SyncPoolState { jobs: std::collections::VecDeque::new(), shutdown: false }),
                cv: parking_lot::Condvar::new(),
            }),
            workers: Mutex::new(Vec::new()),
        }
    }

    /// Syncs one file on the caller's thread: the spare a new segment is made from.
    #[cfg(unix)]
    fn sync_one(&self, file: &std::fs::File) -> io::Result<()> {
        #[cfg(test)]
        {
            let (delay, fail) = (tests::SYNC_DELAY.get(), tests::FAIL_FILE.take());
            std::thread::sleep(delay);
            if fail == Some(0) {
                Err(io::Error::other("a file's sync failed"))
            } else if delay.is_zero() {
                file.sync_data()
            } else {
                Ok(())
            }
        }
        #[cfg(not(test))]
        file.sync_data()
    }

    /// Syncs each file, up to `SYNCS_AT_ONCE` at a time: a sync waits for the device, and the device takes syncs of
    /// different files together.
    fn sync_each(&self, files: Vec<Arc<std::fs::File>>) -> io::Result<()> {
        if files.is_empty() {
            return Ok(());
        }
        #[cfg(test)]
        let (delay, fail) = (tests::SYNC_DELAY.get(), tests::FAIL_FILE.take());
        if files.len() == 1 {
            #[cfg(test)]
            {
                std::thread::sleep(delay);
                return if fail == Some(0) {
                    Err(io::Error::other("a file's sync failed"))
                } else if delay.is_zero() {
                    files[0].sync_data()
                } else {
                    Ok(())
                };
            }
            #[cfg(not(test))]
            return files[0].sync_data();
        }
        let helpers_wanted = files.len().min(SYNCS_AT_ONCE) - 1;
        {
            let mut workers = self.workers.lock();
            while workers.len() < helpers_wanted {
                let shared = Arc::clone(&self.shared);
                // Threads of their own, not the blocking pool's: `OsFiles` also runs where no tokio runtime is entered.
                // One the OS refuses leaves its share to the others.
                #[expect(clippy::disallowed_methods, reason = "fdatasync blocks; OsFiles never runs in a simulation")]
                let Ok(handle) = std::thread::Builder::new().spawn(move || sync_worker(shared)) else {
                    break;
                };
                workers.push(handle);
            }
        }
        let job = Arc::new(SyncJob {
            files,
            next: std::sync::atomic::AtomicUsize::new(0),
            error: Mutex::new(None),
            state: Mutex::new(SyncJobState { active_workers: 0, caller_done: false }),
            done: parking_lot::Condvar::new(),
            #[cfg(test)]
            delay,
            #[cfg(test)]
            fail,
        });
        {
            let mut st = self.shared.state.lock();
            st.jobs.push_back(Arc::clone(&job));
            self.shared.cv.notify_all();
        }
        job.work();
        {
            let mut st = self.shared.state.lock();
            st.jobs.retain(|j| !Arc::ptr_eq(j, &job));
        }
        {
            let mut jst = job.state.lock();
            jst.caller_done = true;
            while jst.active_workers > 0 {
                job.done.wait(&mut jst);
            }
        }
        let err = job.error.lock().take();
        match err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }
}

#[cfg(feature = "system")]
impl Drop for SyncPool {
    fn drop(&mut self) {
        {
            let mut st = self.shared.state.lock();
            st.shutdown = true;
            self.shared.cv.notify_all();
        }
        for handle in self.workers.get_mut().drain(..) {
            let _ = handle.join();
        }
    }
}

#[cfg(feature = "system")]
fn sync_worker(shared: Arc<SyncPoolShared>) {
    use std::sync::atomic::Ordering;
    loop {
        let job = {
            let mut st = shared.state.lock();
            loop {
                let found = st.jobs.iter().find_map(|j| {
                    if j.next.load(Ordering::Relaxed) >= j.files.len() {
                        return None;
                    }
                    let mut jst = j.state.lock();
                    if jst.caller_done {
                        return None;
                    }
                    jst.active_workers += 1;
                    Some(Arc::clone(j))
                });
                if let Some(job) = found {
                    break job;
                }
                if st.shutdown {
                    return;
                }
                shared.cv.wait(&mut st);
            }
        };
        job.work();
        let mut jst = job.state.lock();
        jst.active_workers -= 1;
        if jst.active_workers == 0 && jst.caller_done {
            job.done.notify_one();
        }
    }
}

#[cfg(feature = "system")]
impl OsFiles {
    /// `f` on the directory once polled: on the blocking pool inside a tokio runtime, in place outside one.
    fn run<T: Send + 'static>(&self, f: impl FnOnce(&Dir) -> io::Result<T> + Send + 'static) -> FileFuture<T> {
        let dir = self.0.clone();
        Box::pin(async move {
            let Ok(runtime) = tokio::runtime::Handle::try_current() else { return f(&dir) };
            #[expect(
                clippy::disallowed_methods,
                reason = "file reads, writes and fsync block; they run on the blocking pool"
            )]
            let job = runtime.spawn_blocking(move || f(&dir));
            job.await.unwrap_or_else(|e| Err(io::Error::other(e)))
        })
    }
}

#[cfg(feature = "system")]
impl Files for OsFiles {
    fn list(&self) -> FileFuture<Vec<(String, u64)>> {
        self.run(Dir::lock_and_list)
    }

    fn read(&self, name: &str) -> FileFuture<Vec<u8>> {
        self.read_range(name, 0, usize::MAX)
    }

    fn read_range(&self, name: &str, offset: u64, len: usize) -> FileFuture<Vec<u8>> {
        let name = name.to_owned();
        self.run(move |dir| dir.read_range_now(&name, offset, len))
    }

    fn read_ranges(&self, ranges: Vec<(String, u64, usize)>) -> FileFuture<Vec<Vec<u8>>> {
        if ranges.is_empty() {
            return Box::pin(std::future::ready(Ok(Vec::new())));
        }
        self.run(move |dir| {
            let mut out = Vec::with_capacity(ranges.len());
            #[cfg(unix)]
            {
                let mut last: Option<(String, Arc<std::fs::File>)> = None;
                for (name, offset, len) in ranges {
                    let file = if let Some((prev, file)) = &last
                        && *prev == name
                    {
                        Arc::clone(file)
                    } else {
                        let file = dir.open_synced_for_read(&name)?;
                        last = Some((name, Arc::clone(&file)));
                        file
                    };
                    out.push(read_range_at(&file, offset, len)?);
                }
            }
            #[cfg(not(unix))]
            {
                for (name, offset, len) in ranges {
                    out.push(dir.read_range_now(&name, offset, len)?);
                }
            }
            Ok(out)
        })
    }

    fn apply(&self, ops: Vec<FileOp>) -> FileFuture<()> {
        self.run(move |dir| {
            let dir_fd = dir.lock()?;
            dir.apply_ops(&ops, Some(&dir_fd))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A sync that `FAIL_SYNC` fails.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub(super) enum SyncPoint {
        /// The directory's, at the end of an `apply_now`.
        Dir,
        /// A truncated file's.
        Truncated,
    }

    thread_local! {
        /// The next such sync of an `apply_now` on this thread fails.
        pub(super) static FAIL_SYNC: std::cell::Cell<Option<SyncPoint>> = const { std::cell::Cell::new(None) };
        /// The sync of this file of the next files synced together, by index, fails.
        pub(super) static FAIL_FILE: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
        /// How long each file's sync takes on top of its own, for a disk slower than the test's.
        pub(super) static SYNC_DELAY: std::cell::Cell<std::time::Duration> =
            const { std::cell::Cell::new(std::time::Duration::ZERO) };
    }

    /// Whether `sync` is the one to fail, once.
    pub(super) fn fails(sync: SyncPoint) -> bool {
        FAIL_SYNC.get() == Some(sync) && FAIL_SYNC.take().is_some()
    }

    #[test]
    fn crc32_is_zlibs() {
        assert_eq!(crc32(b"123456789"), 0xcbf4_3926);
        assert_eq!(crc32(b""), 0);
        let buf: Vec<u8> = (0..300u32).map(|i| ((i.wrapping_mul(73) ^ (i >> 2)) & 0xff) as u8).collect();
        for offset in 0..16 {
            for len in 0..=257 {
                let slice = &buf[offset..offset + len];
                let expected =
                    !slice.iter().fold(!0u32, |c, &b| CRC_TABLES[0][((c ^ u32::from(b)) & 0xff) as usize] ^ (c >> 8));
                assert_eq!(crc32(slice), expected, "offset={offset} len={len}");
            }
        }
    }

    #[cfg(feature = "system")]
    fn temp_dir(test: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("axon-files-{test}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    /// Polls once where no tokio runtime is entered, as a `JobExecutor::thread_pool` job's thread does: `OsFiles`
    /// works in place there, so its future is ready at once.
    #[cfg(feature = "system")]
    fn in_place<T>(future: FileFuture<T>) -> io::Result<T> {
        let mut future = future;
        match future.as_mut().poll(&mut std::task::Context::from_waker(std::task::Waker::noop())) {
            std::task::Poll::Ready(out) => out,
            std::task::Poll::Pending => panic!("OsFiles waited where no tokio runtime runs"),
        }
    }

    /// An actor's handler runs where no tokio runtime does: it calls them there and hands the futures to
    /// `cx.submit_future`, which polls them on one. Nothing is read, written or locked before.
    #[cfg(feature = "system")]
    #[test]
    fn os_files_start_nothing_until_polled() {
        let dir = temp_dir("unpolled");
        let files = OsFiles::new(&dir);
        let (listed, read) = (files.list(), files.read("a"));
        let write = files.apply(vec![FileOp::Append("a".into(), Bytes::from_static(b"x"))]);
        assert!(!dir.exists(), "the calls made the directory");
        let runtime = tokio::runtime::Builder::new_current_thread().build().expect("a runtime");
        let ((listed, read), written) = runtime.block_on(async { ((listed.await, read.await), write.await) });
        assert_eq!((listed.expect("listed"), read.map_err(|e| e.kind())), (vec![], Err(io::ErrorKind::NotFound)));
        written.expect("written");
        assert_eq!(runtime.block_on(files.read("a")).expect("a"), b"x");
        drop(files);
        std::fs::remove_dir_all(&dir).expect("cleaned up");
    }

    #[cfg(feature = "system")]
    #[test]
    fn os_files_work_in_place_where_no_tokio_runtime_runs() {
        let dir = temp_dir("in-place");
        let files = OsFiles::new(&dir);
        in_place(files.apply(vec![FileOp::Append("a".into(), Bytes::from_static(b"xyz"))])).expect("written");
        assert_eq!(in_place(files.list()).expect("listed"), [("a".to_owned(), 3)]);
        assert_eq!(in_place(files.read_range("a", 1, 1)).expect("read"), b"y");
        drop(files);
        std::fs::remove_dir_all(&dir).expect("cleaned up");
    }

    /// What a crash left of a `Replace` is never listed, and goes with the first lock; the file it was to replace keeps
    /// its old content.
    #[cfg(feature = "system")]
    #[test]
    fn os_files_drop_what_a_crash_left_of_a_replace() {
        let dir = temp_dir("replacing");
        OsFiles::apply_now(&dir, &[FileOp::Replace("f".into(), Bytes::from_static(b"old"))]).expect("written");
        std::fs::write(dir.join(format!("{REPLACING}f")), b"ne").expect("a torn replacement");
        let files = OsFiles::new(&dir);
        assert_eq!(in_place(files.list()).expect("listed"), [("f".to_owned(), 3)]);
        assert!(!dir.join(format!("{REPLACING}f")).exists(), "removed");
        assert_eq!(in_place(files.read_range("f", 1, 5)).expect("f"), b"ld");
        drop(files);
        std::fs::remove_dir_all(&dir).expect("cleaned up");
    }

    /// A write that fails partway leaves none of its appends after the last op that changed a file, and taken again it
    /// goes through: what it truncated and removed before the failure is not an error the second time.
    #[cfg(feature = "system")]
    #[test]
    fn os_files_cut_a_failed_write_back_and_take_it_again() {
        let dir = temp_dir("failed");
        let apply = |ops: &[FileOp]| OsFiles::apply_now(&dir, ops);
        apply(&[FileOp::Append("a".into(), Bytes::from_static(b"12345")), FileOp::Append("b".into(), Bytes::new())])
            .expect("a first write");
        // A directory where a file is to be appended to stands for a disk that fails mid-write.
        std::fs::create_dir(dir.join("c")).expect("a directory");
        let ops = [
            FileOp::Truncate("a".into(), 3),
            FileOp::Truncate("b".into(), 0),
            FileOp::Remove("b".into()),
            FileOp::Append("a".into(), Bytes::from_static(b"xy")),
            FileOp::Append("c".into(), Bytes::from_static(b"z")),
        ];
        assert!(apply(&ops).is_err());
        assert_eq!(std::fs::read(dir.join("a")).expect("a"), b"123");
        std::fs::remove_dir(dir.join("c")).expect("the directory");
        apply(&ops).expect("the write again");
        let files = OsFiles::new(&dir);
        let mut listed = in_place(files.list()).expect("listed");
        listed.sort();
        assert_eq!(listed, [("a".to_owned(), 5), ("c".to_owned(), 1)]);
        assert_eq!(in_place(files.read("a")).expect("a"), b"123xy");
        assert!(in_place(OsFiles::new(&dir).list()).is_err_and(|e| e.kind() == io::ErrorKind::ResourceBusy), "locked");
        drop(files);
        std::fs::remove_dir_all(&dir).expect("cleaned up");
    }

    /// A `Write` lands over bytes inside the file, those an apply appended before it too, and is refused past the end
    /// or on a missing file, as `MemoryFiles` and the World's `Disk` do (`axon-testkit/tests/files.rs`).
    #[cfg(feature = "system")]
    #[test]
    fn os_files_write_over_bytes_inside_the_file_only() {
        let dir = temp_dir("write");
        let apply = |ops: &[FileOp]| OsFiles::apply_now(&dir, ops).map_err(|e| e.kind());
        let write = |offset, data: &'static [u8]| FileOp::Write("a".into(), offset, Bytes::from_static(data));
        apply(&[FileOp::Append("a".into(), Bytes::from_static(b"0000"))]).expect("zeros");
        let ops = [write(1, b"xy"), FileOp::Append("a".into(), Bytes::from_static(b"12")), write(4, b"ab")];
        apply(&ops).expect("written");
        assert_eq!(std::fs::read(dir.join("a")).expect("a"), b"0xy0ab");
        assert_eq!(apply(&[write(5, b"zz")]), Err(io::ErrorKind::InvalidInput));
        assert_eq!(apply(&[FileOp::Write("b".into(), 0, Bytes::new())]), Err(io::ErrorKind::NotFound));
        assert_eq!(std::fs::read(dir.join("a")).expect("a"), b"0xy0ab");
        std::fs::remove_dir_all(&dir).expect("cleaned up");
    }

    /// The files one apply appended to are synced together, not one after another: each sync waits for the device, and
    /// 256 busy streams would wait for 256 syncs in a row.
    #[cfg(feature = "system")]
    #[test]
    fn os_files_sync_the_files_of_an_apply_together() {
        let dir = temp_dir("together");
        let delay = std::time::Duration::from_millis(20);
        let ops: Vec<FileOp> = (0..16).map(|i| FileOp::Append(format!("f{i}"), Bytes::from_static(b"x"))).collect();
        SYNC_DELAY.set(delay);
        #[expect(clippy::disallowed_methods, reason = "the test times real syncs")]
        let started = std::time::Instant::now();
        OsFiles::apply_now(&dir, &ops).expect("written");
        #[expect(clippy::disallowed_methods, reason = "the test times real syncs")]
        let took = started.elapsed();
        SYNC_DELAY.set(std::time::Duration::ZERO);
        assert!(took < delay * 8, "16 syncs of {delay:?} took {took:?}");
        std::fs::remove_dir_all(&dir).expect("cleaned up");
    }

    /// One file's sync that fails, of several synced together, fails the apply, and every file it appended to is cut
    /// back: none of its appends stays, whichever sync failed.
    #[cfg(feature = "system")]
    #[test]
    fn os_files_cut_back_every_append_when_one_of_the_syncs_together_fails() {
        let dir = temp_dir("together-failed");
        let apply = |ops: &[FileOp]| OsFiles::apply_now(&dir, ops);
        let names: Vec<String> = (0..8).map(|i| format!("f{i}")).collect();
        let ops = |data: &'static [u8]| -> Vec<FileOp> {
            names.iter().map(|n| FileOp::Append(n.clone(), Bytes::from_static(data))).collect()
        };
        apply(&ops(b"1")).expect("a first write");
        for failing in [0, 5, 7] {
            FAIL_FILE.set(Some(failing));
            assert!(apply(&ops(b"23")).is_err(), "the sync of file {failing} failed");
            assert_eq!(FAIL_FILE.get(), None);
            for name in &names {
                assert_eq!(std::fs::read(dir.join(name)).expect("there"), b"1", "{name} after {failing} failed");
            }
        }
        apply(&ops(b"2")).expect("the write again");
        assert!(names.iter().all(|name| std::fs::read(dir.join(name)).expect("there") == b"12"));
        std::fs::remove_dir_all(&dir).expect("cleaned up");
    }

    /// A `Replace` that fails leaves none of the appends before it to the same file (as a `Remove` that fails).
    #[cfg(feature = "system")]
    #[test]
    fn os_files_cut_back_the_appends_to_a_file_whose_replacement_failed() {
        let dir = temp_dir("failed-replace");
        let apply = |ops: &[FileOp]| OsFiles::apply_now(&dir, ops);
        apply(&[FileOp::Append("a".into(), Bytes::from_static(b"1"))]).expect("a first write");
        // A directory where the replacement is to be written fails it.
        std::fs::create_dir(dir.join(format!("{REPLACING}a"))).expect("a directory");
        let ops = [FileOp::Append("a".into(), Bytes::from_static(b"23")), FileOp::Replace("a".into(), Bytes::new())];
        assert!(apply(&ops).is_err());
        assert_eq!(std::fs::read(dir.join("a")).expect("a"), b"1");
        std::fs::remove_dir_all(&dir).expect("cleaned up");
    }

    /// A write that fails after a `Remove`, `Truncate` or `Replace` changed a file, at that op's own sync, at the
    /// directory's sync at its end or at an op after it, keeps what it appended before that op: cut back, it would
    /// leave neither the old file whole nor the new one.
    #[cfg(feature = "system")]
    #[test]
    fn os_files_keep_the_appends_an_op_that_landed_replaced() {
        let dir = temp_dir("landed");
        let apply = |ops: &[FileOp]| OsFiles::apply_now(&dir, ops);
        let new = || FileOp::Append("new".into(), Bytes::from_static(b"12"));
        let landed = [
            (FileOp::Remove("old".into()), Some(SyncPoint::Dir)),
            (FileOp::Truncate("old".into(), 0), Some(SyncPoint::Truncated)),
            (FileOp::Truncate("old".into(), 0), None),
            (FileOp::Replace("old".into(), Bytes::new()), None),
        ];
        for (op, fails) in landed {
            let _ = std::fs::remove_file(dir.join("new"));
            apply(&[FileOp::Replace("old".into(), Bytes::from_static(b"1"))]).expect("a first write");
            let failing = match fails {
                Some(sync) => {
                    FAIL_SYNC.set(Some(sync));
                    vec![new(), op]
                }
                None => {
                    // A directory where a file is to be appended to stands for a disk that fails mid-write.
                    std::fs::create_dir_all(dir.join("c")).expect("a directory");
                    vec![new(), op, FileOp::Append("c".into(), Bytes::from_static(b"z"))]
                }
            };
            assert!(apply(&failing).is_err(), "{failing:?}");
            assert_eq!(FAIL_SYNC.get(), None, "{failing:?}");
            assert_eq!(std::fs::read(dir.join("new")).ok().as_deref(), Some(&b"12"[..]), "{failing:?}");
            assert_ne!(std::fs::read(dir.join("old")).ok().as_deref(), Some(&b"1"[..]), "{failing:?}");
        }
        std::fs::remove_dir_all(&dir).expect("cleaned up");
    }

    #[cfg(feature = "system")]
    #[test]
    fn os_files_read_ranges_and_cache_invalidation() {
        let dir = temp_dir("read-ranges");
        let files = OsFiles::new(&dir);
        in_place(files.apply(vec![
            FileOp::Append("a".into(), Bytes::from_static(b"0123456789")),
            FileOp::Append("b".into(), Bytes::from_static(b"abcdefghij")),
        ]))
        .expect("written");
        let got = in_place(files.read_ranges(vec![("a".into(), 2, 4), ("a".into(), 7, 10), ("b".into(), 1, 3)]))
            .expect("read_ranges");
        assert_eq!(got, vec![b"2345".to_vec(), b"789".to_vec(), b"bcd".to_vec()]);
        in_place(files.apply(vec![
            FileOp::Write("a".into(), 2, Bytes::from_static(b"XY")),
            FileOp::Truncate("b".into(), 4),
            FileOp::Replace("a".into(), Bytes::from_static(b"replaced")),
        ]))
        .expect("mutated");
        let after = in_place(files.read_ranges(vec![("a".into(), 0, 16), ("b".into(), 0, 16)])).expect("after");
        assert_eq!(after, vec![b"replaced".to_vec(), b"abcd".to_vec()]);
        drop(files);
        std::fs::remove_dir_all(&dir).expect("cleaned up");
    }

    #[test]
    fn memory_files_fork_overlays_write_append_truncate_independently() {
        let now = |mut fut: FileFuture<Vec<u8>>| match fut
            .as_mut()
            .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
        {
            std::task::Poll::Ready(out) => out.expect("memory read"),
            std::task::Poll::Pending => panic!("memory files waited"),
        };
        let apply = |mf: &MemoryFiles, ops: Vec<FileOp>| match mf
            .apply(ops)
            .as_mut()
            .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
        {
            std::task::Poll::Ready(out) => out.expect("memory apply"),
            std::task::Poll::Pending => panic!("memory files waited"),
        };

        let base = MemoryFiles::new();
        apply(&base, vec![FileOp::Replace("seg".into(), Bytes::from_static(b"0123456789"))]);

        let written = base.fork();
        apply(&written, vec![FileOp::Write("seg".into(), 2, Bytes::from_static(b"ABCD"))]);
        assert_eq!(now(written.read("seg")), b"01ABCD6789");
        assert_eq!(now(written.read_range("seg", 1, 6)), b"1ABCD6");
        assert_eq!(now(written.read_range("seg", 3, 2)), b"BC");
        // Second write materializes cleanly and keeps base untouched.
        apply(&written, vec![FileOp::Write("seg".into(), 8, Bytes::from_static(b"XY"))]);
        assert_eq!(now(written.read("seg")), b"01ABCD67XY");

        let appended = base.fork();
        apply(&appended, vec![FileOp::Append("seg".into(), Bytes::from_static(b"++"))]);
        assert_eq!(now(appended.read("seg")), b"0123456789++");
        assert_eq!(now(appended.read_range("seg", 8, 10)), b"89++");

        let truncated = base.fork();
        apply(&truncated, vec![FileOp::Truncate("seg".into(), 4)]);
        assert_eq!(now(truncated.read("seg")), b"0123");
        assert_eq!(now(truncated.read_range("seg", 2, 10)), b"23");

        // Original base remains completely untouched.
        assert_eq!(now(base.read("seg")), b"0123456789");
    }

    /// Catches a broken single-write fast path or stale `FdCache` length tracking that corrupts
    /// offsets or loses bytes when overwriting within a preallocated file or extending past it.
    #[tokio::test]
    async fn single_write_fast_path_persists_exact_bytes_and_updates_cached_len() {
        let dir = std::env::temp_dir().join(format!("axon-files-single-write-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let files = OsFiles::new(dir.clone());

        files.apply(vec![FileOp::Append("seg".into(), Bytes::from(vec![0u8; 64]))]).await.unwrap();
        files.apply(vec![FileOp::Write("seg".into(), 8, Bytes::from_static(b"hello-world"))]).await.unwrap();
        files.apply(vec![FileOp::Write("seg".into(), 53, Bytes::from_static(b"tail-in-seg"))]).await.unwrap();
        // Writing past EOF must be refused even on the cached-length fast path.
        assert!(files.apply(vec![FileOp::Write("seg".into(), 60, Bytes::from_static(b"past-end"))]).await.is_err());

        assert_eq!(files.read_range("seg", 8, 11).await.unwrap(), Bytes::from_static(b"hello-world"));
        assert_eq!(files.read_range("seg", 53, 11).await.unwrap(), Bytes::from_static(b"tail-in-seg"));
        assert_eq!(files.read("seg").await.unwrap().len(), 64);
        drop(files);

        // Reopen fresh handle to verify persistence across process/handle restart.
        let reopened = OsFiles::new(dir.clone());
        assert_eq!(reopened.read_range("seg", 8, 11).await.unwrap(), Bytes::from_static(b"hello-world"));
        assert_eq!(reopened.read_range("seg", 53, 11).await.unwrap(), Bytes::from_static(b"tail-in-seg"));
        drop(reopened);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The inode of the spare of `size` bytes, once its builder has it ready.
    #[cfg(all(feature = "system", unix))]
    async fn ready_spare(files: &OsFiles, size: u64) -> u64 {
        use std::os::unix::fs::MetadataExt;
        for _ in 0..2000 {
            if let Some((_, len, file)) = files.0.spare.state.lock().ready.as_ref() {
                assert_eq!(*len, size);
                return file.metadata().expect("the spare").ino();
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        panic!("no spare of {size} bytes within 10 s");
    }

    #[cfg(all(feature = "system", unix))]
    fn spares(dir: &std::path::Path) -> Vec<String> {
        let names = std::fs::read_dir(dir).expect("the directory").map(|e| e.expect("an entry").file_name());
        names.map(|n| n.to_string_lossy().into_owned()).filter(|n| n.starts_with(SPARE)).collect()
    }

    /// A preallocated segment that follows another is the spare file itself, renamed: a pool that never engages
    /// fails here, and so does one that leaves a `.spare.*` file in a listing or behind a drop.
    #[cfg(all(feature = "system", unix))]
    #[tokio::test]
    async fn spare_pool_promotes_preallocated_segment_and_cleans_up_on_drop() {
        use std::os::unix::fs::MetadataExt;
        let dir = temp_dir("spare-pool");
        let files = OsFiles::new(dir.clone());

        let seg_size = 2 << 20;
        let mut first_buf = vec![0u8; seg_size];
        first_buf[..8].copy_from_slice(b"SEG-ONE!");
        files.apply(vec![FileOp::Append("log.000001".into(), Bytes::from(first_buf))]).await.unwrap();
        let spare = ready_spare(&files, seg_size as u64).await;

        let mut second_buf = vec![0u8; seg_size];
        second_buf[..8].copy_from_slice(b"SEG-TWO!");
        files.apply(vec![FileOp::Append("log.000002".into(), Bytes::from(second_buf.clone()))]).await.unwrap();
        assert_eq!(std::fs::metadata(dir.join("log.000002")).unwrap().ino(), spare, "the segment is the spare");
        assert!(std::fs::read(dir.join("log.000002")).unwrap() == second_buf);

        // Public listing must never expose internal `.spare.*` files.
        let mut listed = files.list().await.unwrap();
        listed.sort();
        assert_eq!(
            listed,
            vec![("log.000001".to_string(), seg_size as u64), ("log.000002".to_string(), seg_size as u64)]
        );
        assert_eq!(files.read_range("log.000001", 0, 8).await.unwrap(), Bytes::from_static(b"SEG-ONE!"));
        assert_eq!(files.read_range("log.000002", 0, 8).await.unwrap(), Bytes::from_static(b"SEG-TWO!"));

        drop(files);
        assert_eq!(spares(&dir), Vec::<String>::new(), "spare files left after the drop");

        // Reopen recovers both segments cleanly.
        let reopened = OsFiles::new(dir.clone());
        let mut listed2 = reopened.list().await.unwrap();
        listed2.sort();
        assert_eq!(
            listed2,
            vec![("log.000001".to_string(), seg_size as u64), ("log.000002".to_string(), seg_size as u64)]
        );
        assert_eq!(reopened.read_range("log.000002", 0, 8).await.unwrap(), Bytes::from_static(b"SEG-TWO!"));
        drop(reopened);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A directory with a spare ready, and a segment of the spare's size.
    #[cfg(all(feature = "system", unix))]
    fn with_spare(test: &str) -> (std::path::PathBuf, Dir, Vec<u8>) {
        let dir = temp_dir(test);
        std::fs::create_dir_all(&dir).expect("a directory");
        let store = Dir::new(dir.clone());
        let mut seg = vec![0u8; 2 << 20];
        seg[..4].copy_from_slice(b"head");
        store.spare.build_spare(seg.len() as u64, 1);
        assert_eq!(spares(&dir).len(), 1);
        (dir, store, seg)
    }

    /// A segment made from the spare is an append like any other: an apply that fails after it cuts it back with
    /// the rest. Left whole, a caller's retry appends the segment a second time.
    #[cfg(all(feature = "system", unix))]
    #[test]
    fn os_files_cut_back_a_segment_made_from_the_spare_when_the_apply_fails() {
        let (dir, store, mut seg) = with_spare("spare-cut");
        let ops = [
            FileOp::Append("seg".into(), Bytes::from(seg.clone())),
            FileOp::Append("seg".into(), Bytes::from_static(b"tail")),
        ];
        FAIL_SYNC.set(Some(SyncPoint::Dir));
        assert!(store.apply_ops(&ops, None).is_err());
        assert_eq!(FAIL_SYNC.get(), None);
        assert_eq!(spares(&dir), Vec::<String>::new(), "the spare was taken");
        assert_eq!(std::fs::metadata(dir.join("seg")).expect("seg").len(), 0);
        store.apply_ops(&ops, None).expect("a retry");
        seg.extend_from_slice(b"tail");
        assert!(std::fs::read(dir.join("seg")).expect("seg") == seg);
        std::fs::remove_dir_all(&dir).expect("cleaned up");
    }

    /// The spare is a shortcut: when it cannot be made the segment, the segment is written the plain way rather
    /// than the apply failed.
    #[cfg(all(feature = "system", unix))]
    #[test]
    fn os_files_write_a_segment_the_plain_way_when_its_spare_cannot_be_used() {
        let (dir, store, seg) = with_spare("spare-unused");
        // The spare's own sync, the first of this apply.
        FAIL_FILE.set(Some(0));
        store.apply_ops(&[FileOp::Append("seg".into(), Bytes::from(seg.clone()))], None).expect("the plain way");
        assert_eq!(FAIL_FILE.get(), None);
        assert_eq!(spares(&dir), Vec::<String>::new(), "the spare is gone");
        assert!(std::fs::read(dir.join("seg")).expect("seg") == seg);
        std::fs::remove_dir_all(&dir).expect("cleaned up");
    }

    /// The drop frees the directory's lock, so it waits for a spare that is being built: one written or removed
    /// later lands in a directory that another store may hold by then, or that is being removed.
    #[cfg(all(feature = "system", unix))]
    #[test]
    #[expect(clippy::disallowed_methods, reason = "the builder blocks on the disk, as on the blocking pool")]
    fn os_files_drop_waits_for_the_spare_being_built() {
        let dir = temp_dir("spare-drop");
        std::fs::create_dir_all(&dir).expect("a directory");
        let store = Dir::new(dir.clone());
        let pool = Arc::clone(&store.spare);
        // Hundreds of chunks, each synced: far from done when the drop comes.
        let builder = std::thread::spawn(move || pool.build_spare(256 << 20, 1));
        for _ in 0..10_000 {
            if !spares(&dir).is_empty() {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        assert_eq!(spares(&dir).len(), 1, "the build never started");
        drop(store);
        assert_eq!(spares(&dir), Vec::<String>::new(), "a spare was still being built after the drop");
        builder.join().expect("the builder");
        std::fs::remove_dir_all(&dir).expect("cleaned up");
    }

    /// Spares are built on the runtime the apply runs on. A pool that keeps the first runtime it saw builds none once
    /// that runtime is gone, and every later segment is zero-filled in the caller's write.
    #[cfg(all(feature = "system", unix))]
    #[test]
    fn a_spare_is_built_again_after_the_runtime_that_built_the_first_is_gone() {
        let dir = temp_dir("spare-runtime");
        let files = OsFiles::new(dir.clone());
        let size = 2 << 20;
        for name in ["a", "b"] {
            let runtime = tokio::runtime::Builder::new_current_thread().enable_time().build().expect("a runtime");
            runtime.block_on(async {
                files.apply(vec![FileOp::Append(name.into(), Bytes::from(vec![0u8; size]))]).await.expect("a segment");
                ready_spare(&files, size as u64).await;
            });
        }
        drop(files);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
