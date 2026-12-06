//! Background TLS certificate file reloader ([`TlsReloader`]) registered as an [`axon::SystemExtension`].

use std::fmt;
use std::io::Read;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axon::{ActorSystem, ExtensionFuture, SystemExtension};
use axon_net::{Tls, TlsFiles};
use parking_lot::Mutex;
use tokio::sync::Notify;
use tokio::time::MissedTickBehavior;

use crate::{Cluster, ClusterError, SeedDiscovery, SeedServer};

/// Point-in-time counters and error status for a running [`TlsReloader`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub struct TlsReloaderStats {
    pub reloads: u64,
    pub failures: u64,
    pub last_error: Option<String>,
}

/// Guard window for same-tick filesystem timestamp granularity (racy-mtime check).
const RACY_SUBSEC_WINDOW: Duration = Duration::from_millis(20);
const RACY_WHOLE_SEC_WINDOW: Duration = Duration::from_secs(2);

#[derive(Clone, Copy, PartialEq, Eq)]
struct FileStat {
    mtime: Option<SystemTime>,
    len: u64,
    #[cfg(unix)]
    ino: u64,
    #[cfg(unix)]
    ctime: i64,
    #[cfg(unix)]
    ctime_nsec: i64,
}

impl FileStat {
    fn of(path: &Path) -> Result<Self, String> {
        let meta = std::fs::metadata(path).map_err(|e| format!("{}: {e}", path.display()))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            Ok(Self {
                mtime: meta.modified().ok(),
                len: meta.len(),
                ino: meta.ino(),
                ctime: meta.ctime(),
                ctime_nsec: meta.ctime_nsec(),
            })
        }
        #[cfg(not(unix))]
        {
            Ok(Self { mtime: meta.modified().ok(), len: meta.len() })
        }
    }

    fn safe_after(&self) -> Option<SystemTime> {
        let mtime = self.mtime?;
        let subsec = mtime.duration_since(UNIX_EPOCH).map_or(0, |d| d.subsec_nanos());
        let window = if subsec == 0 { RACY_WHOLE_SEC_WINDOW } else { RACY_SUBSEC_WINDOW };
        mtime.checked_add(window)
    }
}

#[derive(Clone)]
struct FileFingerprint {
    stats: [FileStat; 3],
    past_racy: bool,
    digests: [(usize, u32); 3],
    bytes: [Vec<u8>; 3],
}

fn wall_clock_now() -> SystemTime {
    UNIX_EPOCH + Duration::from_micros(axon::trace::unix_micros())
}

fn combined_safe_after(stats: &[FileStat; 3]) -> Option<SystemTime> {
    let mut latest = stats[0].safe_after()?;
    for s in &stats[1..] {
        let t = s.safe_after()?;
        if t > latest {
            latest = t;
        }
    }
    Some(latest)
}

fn stat_all(files: &TlsFiles) -> Result<[FileStat; 3], String> {
    Ok([FileStat::of(&files.cert_chain)?, FileStat::of(&files.private_key)?, FileStat::of(&files.ca_bundle)?])
}

fn read_into_scratch(files: &TlsFiles, scratch: &mut [Vec<u8>; 3]) -> Result<[(usize, u32); 3], String> {
    let paths = [&files.cert_chain, &files.private_key, &files.ca_bundle];
    let mut digests = [(0usize, 0u32); 3];
    for (i, path) in paths.iter().enumerate() {
        scratch[i].clear();
        let mut f = std::fs::File::open(path).map_err(|e| format!("{}: {e}", path.display()))?;
        f.read_to_end(&mut scratch[i]).map_err(|e| format!("{}: {e}", path.display()))?;
        digests[i] = (scratch[i].len(), axon::files::crc32(&scratch[i]));
    }
    Ok(digests)
}

struct ReloaderState {
    last: Option<FileFingerprint>,
    scratch: [Vec<u8>; 3],
}

struct ReloaderInner {
    cluster: Cluster,
    seed: Option<SeedDiscovery>,
    seed_servers: Mutex<Vec<SeedServer>>,
    files: TlsFiles,
    state: Mutex<ReloaderState>,
    reloads: AtomicU64,
    failures: AtomicU64,
    last_error: Mutex<Option<String>>,
    stopped: AtomicBool,
    stop_notify: Notify,
    task: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl ReloaderInner {
    fn reload_once(&self) -> Result<bool, ClusterError> {
        let stats = match stat_all(&self.files) {
            Ok(s) => s,
            Err(err) => {
                self.record_failure(err);
                return Err(ClusterError::Config("failed to read TLS PEM files"));
            }
        };
        let mut st = self.state.lock();
        let ReloaderState { last, scratch } = &mut *st;
        if let Some(prev) = last.as_ref()
            && prev.stats == stats
            && prev.past_racy
        {
            return Ok(false);
        }
        let digests = match read_into_scratch(&self.files, scratch) {
            Ok(d) => d,
            Err(err) => {
                drop(st);
                self.record_failure(err);
                return Err(ClusterError::Config("failed to read TLS PEM files"));
            }
        };
        if let Some(prev) = last.as_mut()
            && prev.digests == digests
            && prev.bytes == *scratch
        {
            prev.stats = stats;
            prev.past_racy = combined_safe_after(&stats).is_some_and(|t| wall_clock_now() >= t);
            return Ok(false);
        }
        let tls = match Tls::from_pem_bytes(
            &scratch[0],
            &scratch[1],
            &scratch[2],
            self.files.trust_domain.as_deref(),
            self.files.crypto_provider.clone(),
        ) {
            Ok(tls) => tls,
            Err(err) => {
                drop(st);
                self.record_failure(err.to_string());
                return Err(err.into());
            }
        };
        // `cluster.set_tls` validates via `Tls::check` before swapping both server and client configs atomically.
        if let Err(err) = self.cluster.set_tls(tls.clone()) {
            drop(st);
            self.record_failure(err.to_string());
            return Err(err);
        }
        if let Some(seed) = &self.seed
            && let Err(err) = seed.set_tls(tls.clone())
        {
            drop(st);
            self.record_failure(err.to_string());
            return Err(err.into());
        }
        for server in self.seed_servers.lock().iter() {
            if let Err(err) = server.set_tls(tls.clone()) {
                drop(st);
                self.record_failure(err.to_string());
                return Err(err.into());
            }
        }
        let mut next_bytes = last.take().map_or_else(|| [Vec::new(), Vec::new(), Vec::new()], |prev| prev.bytes);
        std::mem::swap(scratch, &mut next_bytes);
        let past_racy = combined_safe_after(&stats).is_some_and(|t| wall_clock_now() >= t);
        *last = Some(FileFingerprint { stats, past_racy, digests, bytes: next_bytes });
        drop(st);
        *self.last_error.lock() = None;
        self.reloads.fetch_add(1, Ordering::Relaxed);
        Ok(true)
    }

    fn record_failure(&self, detail: String) {
        self.failures.fetch_add(1, Ordering::Relaxed);
        *self.last_error.lock() = Some(detail.clone());
        self.cluster.events().record("tls_reload_failed", "", &detail);
    }

    fn stop(&self) {
        self.stopped.store(true, Ordering::Release);
        self.stop_notify.notify_waiters();
        if let Some(task) = self.task.lock().take() {
            task.abort();
        }
    }
}

/// Handle to a running [`TlsReloader`] attached to an [`ActorSystem`].
#[derive(Clone)]
pub struct TlsReloaderHandle {
    inner: Arc<ReloaderInner>,
}

impl fmt::Debug for TlsReloaderHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TlsReloaderHandle")
            .field("reloads", &self.inner.reloads.load(Ordering::Relaxed))
            .field("failures", &self.inner.failures.load(Ordering::Relaxed))
            .field("stopped", &self.inner.stopped.load(Ordering::Acquire))
            .finish()
    }
}

impl TlsReloaderHandle {
    /// Current reload counters and last failure detail (if any).
    pub fn stats(&self) -> TlsReloaderStats {
        TlsReloaderStats {
            reloads: self.inner.reloads.load(Ordering::Relaxed),
            failures: self.inner.failures.load(Ordering::Relaxed),
            last_error: self.inner.last_error.lock().clone(),
        }
    }

    /// Triggers an immediate poll and reload check. Returns `Ok(true)` if new certificates were installed,
    /// `Ok(false)` if unchanged, or `Err` if reading, parsing, or validation failed (leaving active certs intact).
    pub async fn reload_now(&self) -> Result<bool, ClusterError> {
        self.inner.reload_once()
    }

    /// Registers an additional local [`SeedServer`] to receive rotated TLS configs atomically on reload.
    pub fn add_seed_server(&self, seed_server: SeedServer) {
        self.inner.seed_servers.lock().push(seed_server);
    }

    /// Stops the background reloader loop immediately.
    pub fn stop(&self) {
        self.inner.stop();
    }
}

struct ReloaderExtension(Arc<ReloaderInner>);

impl SystemExtension for ReloaderExtension {
    fn name(&self) -> &str {
        "tls_reloader"
    }

    fn shutdown(&self, _budget: Duration) -> ExtensionFuture {
        let inner = self.0.clone();
        Box::pin(async move {
            inner.stop();
            Ok(())
        })
    }

    fn close(&self) {
        self.0.stop();
    }
}

/// Watches PEM certificate files on disk and atomically rotates TLS on [`Cluster`] (and optional
/// [`SeedDiscovery`] / [`SeedServer`]) after validating with [`Tls::check`].
pub struct TlsReloader;

impl TlsReloader {
    /// Starts the reloader polling every `interval` and registers it as a [`SystemExtension`] on `system`
    /// so `system.shutdown()` stops it cleanly.
    ///
    /// Captures the current files' fingerprint on attachment so unchanged certificates are not redundantly reloaded.
    /// Invalid or mismatched certificate updates increment failure metrics without disrupting existing sessions.
    pub fn attach(
        system: &ActorSystem,
        cluster: &Cluster,
        seed: Option<SeedDiscovery>,
        files: TlsFiles,
        interval: Duration,
    ) -> Result<TlsReloaderHandle, ClusterError> {
        if interval.is_zero() {
            return Err(ClusterError::Config("tls reload interval must be non-zero"));
        }
        let mut scratch = [Vec::new(), Vec::new(), Vec::new()];
        let initial = stat_all(&files).ok().and_then(|stats| {
            let digests = read_into_scratch(&files, &mut scratch).ok()?;
            let bytes = std::mem::take(&mut scratch);
            let past_racy = combined_safe_after(&stats).is_some_and(|t| wall_clock_now() >= t);
            Some(FileFingerprint { stats, past_racy, digests, bytes })
        });
        let inner = Arc::new(ReloaderInner {
            cluster: cluster.clone(),
            seed,
            seed_servers: Mutex::new(Vec::new()),
            files,
            state: Mutex::new(ReloaderState { last: initial, scratch }),
            reloads: AtomicU64::new(0),
            failures: AtomicU64::new(0),
            last_error: Mutex::new(None),
            stopped: AtomicBool::new(false),
            stop_notify: Notify::new(),
            task: Mutex::new(None),
        });
        let bg = inner.clone();
        let handle = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
            // Skip immediate first tick because initial fingerprint was captured on attach.
            ticker.tick().await;
            while !bg.stopped.load(Ordering::Acquire) {
                let stop = bg.stop_notify.notified();
                tokio::pin!(stop);
                stop.as_mut().enable();
                if bg.stopped.load(Ordering::Acquire) {
                    return;
                }
                tokio::select! {
                    _ = ticker.tick() => {
                        let _ = bg.reload_once();
                    }
                    () = stop => return,
                }
            }
        });
        *inner.task.lock() = Some(handle);
        if let Err(err) = system.attach_extension(Arc::new(ReloaderExtension(inner.clone()))) {
            inner.stop();
            return Err(err.into());
        }
        Ok(TlsReloaderHandle { inner })
    }
}
