//! Client-side rolling-upgrade fallback reference ([`FallbackRef`]), symmetric companion to server-side `also`.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use tokio::time::Instant;

use crate::wire::WireProtocol;
use crate::{CallError, ClusterError, NamedRef, Placement, Rejection, WeakCluster};

/// Client-side rolling-upgrade reference for a published name, created by
/// [`Cluster::named_with_fallback`](crate::Cluster::named_with_fallback).
///
/// Calls `New` first; on `SchemaMismatch`, converts the request/reply to call `Old`, caches the downgraded state
/// lock-free via an atomic timestamp, and probes `New` at most once per `probe_every` until the target upgrades.
pub struct FallbackRef<New, Old>(Arc<FallbackInner<New, Old>>);

struct FallbackInner<New, Old> {
    cluster: WeakCluster,
    name: String,
    probe_every: Duration,
    probe_us: u64,
    epoch: Instant,
    /// `0` = not downgraded (try `New`); `> 0` = downgraded until `epoch + micros`.
    downgraded_until_us: AtomicU64,
    new_ref: NamedRef<New>,
    old_ref: NamedRef<Old>,
}

impl<New, Old> Clone for FallbackRef<New, Old> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<New, Old> std::fmt::Debug for FallbackRef<New, Old> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "FallbackRef({}, downgraded={})", self.0.name, self.is_downgraded())
    }
}

#[inline]
fn is_schema_mismatch(err: &ClusterError) -> bool {
    matches!(
        err,
        ClusterError::SchemaMismatch { .. } | ClusterError::Call(CallError::Rejected(Rejection::SchemaMismatch))
    )
}

impl<New, Old> FallbackRef<New, Old> {
    /// The published endpoint name this reference targets.
    pub fn name(&self) -> &str {
        &self.0.name
    }

    /// How often `New` is probed while cached in downgraded (`Old`) mode.
    pub fn probe_every(&self) -> Duration {
        self.0.probe_every
    }

    /// Whether this reference is currently cached in downgraded (`Old`) mode.
    pub fn is_downgraded(&self) -> bool {
        self.0.downgraded_until_us.load(Ordering::Acquire) != 0
    }

    #[inline]
    fn now_us(&self) -> u64 {
        Instant::now().saturating_duration_since(self.0.epoch).as_micros().clamp(1, u64::MAX as u128) as u64
    }

    #[inline]
    fn probe_us(&self) -> u64 {
        self.0.probe_us
    }

    /// Returns `true` if the caller should attempt `New` (either not downgraded, or this caller won the single-probe
    /// CAS slot after `probe_every` elapsed).
    fn should_try_new(&self) -> bool {
        let until = self.0.downgraded_until_us.load(Ordering::Acquire);
        if until == 0 {
            return true;
        }
        let now = self.now_us();
        if now < until {
            return false;
        }
        let next = now.saturating_add(self.probe_us());
        self.0.downgraded_until_us.compare_exchange(until, next, Ordering::AcqRel, Ordering::Acquire).is_ok()
    }

    fn mark_upgraded(&self) {
        self.0.downgraded_until_us.store(0, Ordering::Release);
    }

    fn mark_downgraded(&self) {
        let next = self.now_us().saturating_add(self.probe_us());
        self.0.downgraded_until_us.store(next, Ordering::Release);
    }
}

impl<New: WireProtocol, Old: WireProtocol> FallbackRef<New, Old> {
    pub(crate) fn new(cluster: WeakCluster, name: &str, among: &Placement, probe_every: Duration) -> Self {
        let new_ref = NamedRef::new(cluster.clone(), name, among);
        let old_ref = NamedRef::new(cluster.clone(), name, among);
        let probe_us = probe_every.as_micros().clamp(1, u64::MAX as u128) as u64;
        Self(Arc::new(FallbackInner {
            cluster,
            name: name.to_owned(),
            probe_every,
            probe_us,
            epoch: Instant::now(),
            downgraded_until_us: AtomicU64::new(0),
            new_ref,
            old_ref,
        }))
    }

    /// Narrows lookups to nodes carrying every `required` label of `placement`. No I/O here.
    pub fn among(self, placement: &Placement) -> Self {
        Self::new(self.0.cluster.clone(), &self.0.name, placement, self.0.probe_every)
    }

    /// Invalidates cached target routes for both `New` and `Old`.
    pub fn invalidate(&self, failed_node: Option<&str>) {
        self.0.new_ref.invalidate(failed_node);
        self.0.old_ref.invalidate(failed_node);
    }

    /// Calls `New::request`, falling back to `Old::request` via `downgrade`/`upgrade` on `SchemaMismatch`.
    pub async fn request_with<FReq, FRep>(
        &self,
        message: New::Message,
        downgrade: FReq,
        upgrade: FRep,
    ) -> Result<New::Reply, ClusterError>
    where
        New::Message: Clone,
        FReq: FnOnce(New::Message) -> Result<Old::Message, CallError>,
        FRep: FnOnce(Old::Reply) -> Result<New::Reply, CallError>,
    {
        if self.should_try_new() {
            match self.0.new_ref.request(message.clone()).await {
                Ok(reply) => {
                    self.mark_upgraded();
                    return Ok(reply);
                }
                Err(e) if is_schema_mismatch(&e) => {
                    self.mark_downgraded();
                }
                Err(e) => return Err(e),
            }
        }
        let old_msg = downgrade(message).map_err(ClusterError::Call)?;
        let old_reply = self.0.old_ref.request(old_msg).await?;
        upgrade(old_reply).map_err(ClusterError::Call)
    }

    /// Calls `New::request_within`, falling back to `Old::request_within` within the remaining shared budget.
    pub async fn request_within_with<FReq, FRep>(
        &self,
        message: New::Message,
        within: Duration,
        downgrade: FReq,
        upgrade: FRep,
    ) -> Result<New::Reply, ClusterError>
    where
        New::Message: Clone,
        FReq: FnOnce(New::Message) -> Result<Old::Message, CallError>,
        FRep: FnOnce(Old::Reply) -> Result<New::Reply, CallError>,
    {
        let deadline = Instant::now() + within;
        if self.should_try_new() {
            match self.0.new_ref.request_within(message.clone(), within).await {
                Ok(reply) => {
                    self.mark_upgraded();
                    return Ok(reply);
                }
                Err(e) if is_schema_mismatch(&e) => {
                    self.mark_downgraded();
                }
                Err(e) => return Err(e),
            }
        }
        let left = deadline.saturating_duration_since(Instant::now());
        let old_msg = downgrade(message).map_err(ClusterError::Call)?;
        let old_reply = self.0.old_ref.request_within(old_msg, left).await?;
        upgrade(old_reply).map_err(ClusterError::Call)
    }

    /// Calls `New::tell`, falling back to `Old::tell` on `SchemaMismatch`.
    pub async fn tell_with<FReq>(&self, message: New::Message, downgrade: FReq) -> Result<(), ClusterError>
    where
        New::Message: Clone,
        FReq: FnOnce(New::Message) -> Result<Old::Message, CallError>,
    {
        if self.should_try_new() {
            match self.0.new_ref.tell(message.clone()).await {
                Ok(()) => {
                    self.mark_upgraded();
                    return Ok(());
                }
                Err(e) if is_schema_mismatch(&e) => {
                    self.mark_downgraded();
                }
                Err(e) => return Err(e),
            }
        }
        let old_msg = downgrade(message).map_err(ClusterError::Call)?;
        self.0.old_ref.tell(old_msg).await
    }

    /// Calls `New::send`, falling back to `Old::send` on `SchemaMismatch`.
    pub async fn send_with<FReq>(&self, message: New::Message, downgrade: FReq) -> Result<(), ClusterError>
    where
        New::Message: Clone,
        FReq: FnOnce(New::Message) -> Result<Old::Message, CallError>,
    {
        if self.should_try_new() {
            match self.0.new_ref.send(message.clone()).await {
                Ok(()) => {
                    self.mark_upgraded();
                    return Ok(());
                }
                Err(e) if is_schema_mismatch(&e) => {
                    self.mark_downgraded();
                }
                Err(e) => return Err(e),
            }
        }
        let old_msg = downgrade(message).map_err(ClusterError::Call)?;
        self.0.old_ref.send(old_msg).await
    }

    /// Calls `New::request`, falling back to `Old::request` via `TryFrom` conversions on `SchemaMismatch`.
    pub async fn request(&self, message: New::Message) -> Result<New::Reply, ClusterError>
    where
        New::Message: Clone,
        Old::Message: TryFrom<New::Message>,
        <Old::Message as TryFrom<New::Message>>::Error: std::fmt::Display,
        New::Reply: TryFrom<Old::Reply>,
        <New::Reply as TryFrom<Old::Reply>>::Error: std::fmt::Display,
    {
        self.request_with(
            message,
            |m| Old::Message::try_from(m).map_err(|e| CallError::Codec(e.to_string())),
            |r| New::Reply::try_from(r).map_err(|e| CallError::Codec(e.to_string())),
        )
        .await
    }

    /// Calls `New::request_within`, falling back to `Old::request_within` via `TryFrom` conversions.
    pub async fn request_within(&self, message: New::Message, within: Duration) -> Result<New::Reply, ClusterError>
    where
        New::Message: Clone,
        Old::Message: TryFrom<New::Message>,
        <Old::Message as TryFrom<New::Message>>::Error: std::fmt::Display,
        New::Reply: TryFrom<Old::Reply>,
        <New::Reply as TryFrom<Old::Reply>>::Error: std::fmt::Display,
    {
        self.request_within_with(
            message,
            within,
            |m| Old::Message::try_from(m).map_err(|e| CallError::Codec(e.to_string())),
            |r| New::Reply::try_from(r).map_err(|e| CallError::Codec(e.to_string())),
        )
        .await
    }

    /// Retries until `deadline`, falling back to `Old` on `SchemaMismatch` without retrying across schema errors.
    pub async fn request_until(&self, message: New::Message, deadline: Instant) -> Result<New::Reply, ClusterError>
    where
        New::Message: Clone,
        Old::Message: Clone + TryFrom<New::Message>,
        <Old::Message as TryFrom<New::Message>>::Error: std::fmt::Display,
        New::Reply: TryFrom<Old::Reply>,
        <New::Reply as TryFrom<Old::Reply>>::Error: std::fmt::Display,
    {
        if self.should_try_new() {
            let attempt = self
                .0
                .new_ref
                .request_until_with(message.clone(), deadline, |e| {
                    if is_schema_mismatch(e) { crate::RetryAction::Stop } else { crate::RetryAction::from_error(e) }
                })
                .await;
            match attempt {
                Ok(reply) => {
                    self.mark_upgraded();
                    return Ok(reply);
                }
                Err(e) if is_schema_mismatch(&e) => {
                    self.mark_downgraded();
                }
                Err(e) => return Err(e),
            }
        }
        let old_msg =
            Old::Message::try_from(message).map_err(|e| ClusterError::Call(CallError::Codec(e.to_string())))?;
        let old_reply = self.0.old_ref.request_until(old_msg, deadline).await?;
        New::Reply::try_from(old_reply).map_err(|e| ClusterError::Call(CallError::Codec(e.to_string())))
    }

    /// Calls `New::tell`, falling back to `Old::tell` via `TryFrom`.
    pub async fn tell(&self, message: New::Message) -> Result<(), ClusterError>
    where
        New::Message: Clone,
        Old::Message: TryFrom<New::Message>,
        <Old::Message as TryFrom<New::Message>>::Error: std::fmt::Display,
    {
        self.tell_with(message, |m| Old::Message::try_from(m).map_err(|e| CallError::Codec(e.to_string()))).await
    }

    /// Calls `New::send`, falling back to `Old::send` via `TryFrom`.
    pub async fn send(&self, message: New::Message) -> Result<(), ClusterError>
    where
        New::Message: Clone,
        Old::Message: TryFrom<New::Message>,
        <Old::Message as TryFrom<New::Message>>::Error: std::fmt::Display,
    {
        self.send_with(message, |m| Old::Message::try_from(m).map_err(|e| CallError::Codec(e.to_string()))).await
    }
}
