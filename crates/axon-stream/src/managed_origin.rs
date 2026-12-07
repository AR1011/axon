//! Ergonomic origin publisher helper over [`StreamNode`] with clock-safe monotonic generations.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use crate::hub::{DeliveryPolicy, PublishError, StreamError};
use crate::node::StreamNode;
use crate::recovery::{Cursor, Payload, RecoveryError, StreamKey};

struct ManagedInner {
    node: StreamNode,
    key: StreamKey,
    policy: DeliveryPolicy,
    generation: AtomicU64,
    open: AtomicBool,
    lifecycle: tokio::sync::Mutex<()>,
}

/// Origin stream publisher over [`StreamNode`] that tracks a clock-safe monotonic generation
/// (`max(unix_ms, prev + 1)`) and transparently opens or restarts the stream in a higher
/// generation whenever publishing is refused due to closure or generation mismatch, so followers
/// never silently stall.
#[derive(Clone)]
pub struct ManagedOrigin(Arc<ManagedInner>);

impl fmt::Debug for ManagedOrigin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ManagedOrigin")
            .field("key", &self.0.key)
            .field("policy", &self.0.policy)
            .field("generation", &self.generation())
            .field("open", &self.is_open())
            .finish()
    }
}

impl ManagedOrigin {
    /// Creates a managed origin for `key` on `node` with `policy`. The stream is opened lazily on
    /// the first [`ensure_open`](Self::ensure_open) or [`publish`](Self::publish) call.
    pub fn new(node: StreamNode, key: StreamKey, policy: DeliveryPolicy) -> Self {
        Self::with_generation(node, key, policy, 0)
    }

    /// Creates a managed origin seeded with a previously used `last_generation`, ensuring the next
    /// opened generation is strictly greater than `last_generation`.
    pub fn with_generation(node: StreamNode, key: StreamKey, policy: DeliveryPolicy, last_generation: u64) -> Self {
        Self(Arc::new(ManagedInner {
            node,
            key,
            policy,
            generation: AtomicU64::new(last_generation),
            open: AtomicBool::new(false),
            lifecycle: tokio::sync::Mutex::new(()),
        }))
    }

    pub fn key(&self) -> &StreamKey {
        &self.0.key
    }

    pub fn policy(&self) -> DeliveryPolicy {
        self.0.policy
    }

    /// Returns `true` if this handle believes the stream is currently open.
    pub fn is_open(&self) -> bool {
        self.0.open.load(Ordering::Acquire)
    }

    /// Returns the most recently opened generation, or `0` if none has been opened yet.
    pub fn generation(&self) -> u64 {
        self.0.generation.load(Ordering::Acquire)
    }

    /// Computes and advances the next clock-safe monotonic generation:
    /// `max(unix_ms, max(prev, floor) + 1)`.
    fn bump_generation(&self, floor: u64) -> u64 {
        let unix_ms = axon::trace::unix_micros() / 1000;
        let mut prev = self.0.generation.load(Ordering::Acquire);
        loop {
            let next = prev.max(floor).saturating_add(1).max(unix_ms).max(1);
            match self.0.generation.compare_exchange_weak(prev, next, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => return next,
                Err(actual) => prev = actual,
            }
        }
    }

    /// Ensures the stream is open on this node, opening it in a fresh monotonic generation if needed.
    pub async fn ensure_open(&self) -> Result<u64, StreamError> {
        if self.0.open.load(Ordering::Acquire) && self.0.node.cursor(&self.0.key).is_some() {
            return Ok(self.generation());
        }
        let _guard = self.0.lifecycle.lock().await;
        if self.0.open.load(Ordering::Acquire) && self.0.node.cursor(&self.0.key).is_some() {
            return Ok(self.generation());
        }
        self.open_fresh_locked().await
    }

    /// Opens a stream expected to be closed/absent without wasting a `restart_stream` call first.
    async fn open_fresh_locked(&self) -> Result<u64, StreamError> {
        let generation = self.bump_generation(0);
        match self.0.node.open_stream(&self.0.key, generation, self.0.policy).await {
            Ok(()) => {
                self.0.open.store(true, Ordering::Release);
                Ok(generation)
            }
            Err(StreamError::AlreadyExists) => {
                if let Some(cur) = self.0.node.cursor(&self.0.key) {
                    self.0.generation.fetch_max(cur.generation, Ordering::AcqRel);
                }
                self.0.open.store(true, Ordering::Release);
                Ok(self.generation())
            }
            Err(StreamError::Recovery(RecoveryError::GenerationMismatch)) => {
                let current_floor = self.0.node.cursor(&self.0.key).map_or(generation, |c| c.generation);
                let higher = self.bump_generation(current_floor);
                self.0.node.open_stream(&self.0.key, higher, self.0.policy).await?;
                self.0.open.store(true, Ordering::Release);
                Ok(higher)
            }
            Err(err) => Err(err),
        }
    }

    /// Opens or restarts the stream in a strictly higher monotonic generation.
    pub async fn restart(&self) -> Result<u64, StreamError> {
        let _guard = self.0.lifecycle.lock().await;
        self.reopen_locked().await
    }

    async fn reopen_locked(&self) -> Result<u64, StreamError> {
        let generation = self.bump_generation(0);
        match self.0.node.restart_stream(&self.0.key, generation) {
            Ok(()) => {
                self.0.open.store(true, Ordering::Release);
                Ok(generation)
            }
            Err(StreamError::UnknownStream) => {
                self.0.node.open_stream(&self.0.key, generation, self.0.policy).await?;
                self.0.open.store(true, Ordering::Release);
                Ok(generation)
            }
            Err(StreamError::Recovery(RecoveryError::GenerationMismatch)) => {
                let current_floor = self.0.node.cursor(&self.0.key).map_or(generation, |c| c.generation);
                let higher = self.bump_generation(current_floor);
                match self.0.node.restart_stream(&self.0.key, higher) {
                    Ok(()) => {
                        self.0.open.store(true, Ordering::Release);
                        Ok(higher)
                    }
                    Err(StreamError::UnknownStream) => {
                        self.0.node.open_stream(&self.0.key, higher, self.0.policy).await?;
                        self.0.open.store(true, Ordering::Release);
                        Ok(higher)
                    }
                    Err(err) => Err(err),
                }
            }
            Err(err) => Err(err),
        }
    }

    /// Publishes `records` to the managed stream. If the stream is not yet open or publish is
    /// refused with `UnknownStream` or `GenerationMismatch`, transparently opens or restarts in a
    /// strictly higher monotonic generation and retries once before returning any error with the
    /// caller's records preserved.
    pub async fn publish(&self, records: Vec<Payload>) -> Result<Cursor, PublishError<Vec<Payload>>> {
        if !self.0.open.load(Ordering::Acquire)
            && let Err(error) = self.ensure_open().await
        {
            return Err(PublishError { error, returned: records });
        }
        match self.0.node.publish(&self.0.key, records) {
            Ok(cursor) => Ok(cursor),
            Err(PublishError { error: StreamError::UnknownStream, returned }) => {
                let _guard = self.0.lifecycle.lock().await;
                self.0.open.store(false, Ordering::Release);
                if let Err(reopen_err) = self.open_fresh_locked().await {
                    return Err(PublishError { error: reopen_err, returned });
                }
                self.0.node.publish(&self.0.key, returned)
            }
            Err(PublishError { error: StreamError::Recovery(RecoveryError::GenerationMismatch), returned }) => {
                let _guard = self.0.lifecycle.lock().await;
                self.0.open.store(false, Ordering::Release);
                if let Err(reopen_err) = self.reopen_locked().await {
                    return Err(PublishError { error: reopen_err, returned });
                }
                self.0.node.publish(&self.0.key, returned)
            }
            Err(err) => Err(err),
        }
    }

    /// Publishes a single record with the same automatic open/recovery guarantees as
    /// [`publish`](Self::publish), preserving `record` on error.
    pub async fn publish_one(&self, record: Payload) -> Result<Cursor, PublishError<Payload>> {
        self.publish(vec![record])
            .await
            .map_err(|mut err| PublishError { error: err.error, returned: err.returned.pop().unwrap_or_default() })
    }

    /// Closes the stream on this node while retaining the monotonic generation floor for future opens.
    pub fn close(&self) -> Result<(), StreamError> {
        self.0.open.store(false, Ordering::Release);
        self.0.node.close_stream(&self.0.key)
    }
}
