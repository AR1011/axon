//! Background TLS certificate file reloader ([`TlsReloader`]) registered as an [`axon::SystemExtension`].

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, SystemTime};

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

#[derive(Clone, PartialEq, Eq)]
struct FileFingerprint {
    mtimes: [Option<SystemTime>; 3],
    digests: [(usize, u32); 3],
    bytes: [Vec<u8>; 3],
}

impl FileFingerprint {
    fn read(files: &TlsFiles) -> Result<Self, String> {
        let paths = [&files.cert_chain, &files.private_key, &files.ca_bundle];
        let mut mtimes = [None, None, None];
        let mut digests = [(0usize, 0u32); 3];
        let mut bytes: [Vec<u8>; 3] = [Vec::new(), Vec::new(), Vec::new()];
        for (i, path) in paths.iter().enumerate() {
            mtimes[i] = std::fs::metadata(path).ok().and_then(|m| m.modified().ok());
            let data = std::fs::read(path).map_err(|e| format!("{}: {e}", path.display()))?;
            digests[i] = (data.len(), axon::files::crc32(&data));
            bytes[i] = data;
        }
        Ok(Self { mtimes, digests, bytes })
    }

    fn content_eq(&self, other: &Self) -> bool {
        self.digests == other.digests && self.bytes == other.bytes
    }
}

struct ReloaderInner {
    cluster: Cluster,
    seed: Option<SeedDiscovery>,
    seed_servers: Mutex<Vec<SeedServer>>,
    files: TlsFiles,
    last: Mutex<Option<FileFingerprint>>,
    reloads: AtomicU64,
    failures: AtomicU64,
    last_error: Mutex<Option<String>>,
    stopped: AtomicBool,
    stop_notify: Notify,
    task: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl ReloaderInner {
    fn reload_once(&self) -> Result<bool, ClusterError> {
        let fp = match FileFingerprint::read(&self.files) {
            Ok(fp) => fp,
            Err(err) => {
                self.record_failure(err);
                return Err(ClusterError::Config("failed to read TLS PEM files"));
            }
        };
        if let Some(prev) = self.last.lock().as_ref()
            && prev.mtimes == fp.mtimes
            && prev.content_eq(&fp)
        {
            return Ok(false);
        }
        if let Some(prev) = self.last.lock().as_ref()
            && prev.content_eq(&fp)
        {
            *self.last.lock() = Some(fp);
            return Ok(false);
        }
        let tls = match Tls::from_pem_bytes(
            &fp.bytes[0],
            &fp.bytes[1],
            &fp.bytes[2],
            self.files.trust_domain.as_deref(),
            self.files.crypto_provider.clone(),
        ) {
            Ok(tls) => tls,
            Err(err) => {
                self.record_failure(err.to_string());
                return Err(err.into());
            }
        };
        // `cluster.set_tls` validates via `Tls::check` before swapping both server and client configs atomically.
        if let Err(err) = self.cluster.set_tls(tls.clone()) {
            self.record_failure(err.to_string());
            return Err(err);
        }
        if let Some(seed) = &self.seed
            && let Err(err) = seed.set_tls(tls.clone())
        {
            self.record_failure(err.to_string());
            return Err(err.into());
        }
        for server in self.seed_servers.lock().iter() {
            if let Err(err) = server.set_tls(tls.clone()) {
                self.record_failure(err.to_string());
                return Err(err.into());
            }
        }
        *self.last.lock() = Some(fp);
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
        let initial = FileFingerprint::read(&files).ok();
        let inner = Arc::new(ReloaderInner {
            cluster: cluster.clone(),
            seed,
            seed_servers: Mutex::new(Vec::new()),
            files,
            last: Mutex::new(initial),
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
