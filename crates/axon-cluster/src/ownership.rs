use std::collections::HashMap;
use std::hash::{BuildHasher, Hasher};
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use bytes::Bytes;
use parking_lot::Mutex;
use tokio::sync::Notify;
use tokio::time::Instant;

use crate::discovery::{BoxFuture, Caught, ProviderInfo, caught, caught_some};
use crate::{Cluster, ClusterError, OwnershipError};

#[derive(Clone, Copy, Default)]
struct MemFxBuildHasher;

struct MemFxHasher(u64);

impl BuildHasher for MemFxBuildHasher {
    type Hasher = MemFxHasher;

    #[inline]
    fn build_hasher(&self) -> Self::Hasher {
        MemFxHasher(0)
    }
}

impl Hasher for MemFxHasher {
    #[inline]
    fn finish(&self) -> u64 {
        self.0
    }

    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        const K: u64 = 0x517c_c1b7_2722_0a95;
        let mut h = self.0;
        let (chunks, rem) = bytes.as_chunks::<8>();
        for &chunk in chunks {
            h = (h.rotate_left(5) ^ u64::from_ne_bytes(chunk)).wrapping_mul(K);
        }
        for &b in rem {
            h = (h.rotate_left(5) ^ u64::from(b)).wrapping_mul(K);
        }
        self.0 = h;
    }
}

/// Maximum size in bytes of an opaque metadata payload stored on a lease.
pub const MAX_LEASE_VALUE_BYTES: usize = 4096;

/// Consensus-replicated state of a lease key returned by a read-only quorum query.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LeaseSnapshot {
    /// Node id (without incarnation) holding a live lease, if any.
    pub holder: Option<String>,
    /// Highest lease epoch observed for the key (the active lease's epoch when held).
    pub epoch: u64,
    /// Latest committed opaque metadata payload associated with the key, if any.
    pub value: Option<Bytes>,
    /// Lease epoch under which `value` was committed (`0` if never written).
    pub value_epoch: u64,
    /// Per-epoch write sequence number of `value` (`0` if never written).
    pub value_seq: u64,
}

/// Outcome of an epoch-fenced compare-and-set on a lease's metadata payload.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LeaseCasOutcome {
    /// The metadata payload was committed on a quorum at `(epoch, seq)`.
    Updated { epoch: u64, seq: u64 },
    /// The current committed payload did not match `expected`; contains the observed state.
    Mismatch(LeaseSnapshot),
}

/// Options controlling standalone lease acquisition and background renewal behavior.
#[derive(Clone, Debug, Default)]
pub struct LeaseOptions {
    /// Optional liveness counter `(counter, stale_after)`: if the counter's value stops advancing
    /// for `stale_after`, the cluster's renewal loop stops renewing this lease and fires its loss signal.
    pub liveness: Option<(Arc<AtomicU64>, Duration)>,
}

impl LeaseOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_liveness(mut self, counter: Arc<AtomicU64>, stale_after: Duration) -> Self {
        self.liveness = Some((counter, stale_after));
        self
    }
}

/// Taken off what a holder believes, and added to a restarted grantor's wait.
const MARGIN: Duration = Duration::from_millis(200);

/// How long a holder of a lease of `lease` believes after it sent the request that was granted, on clocks that drift
/// apart by up to `drift`. Paxos leases and quota grants both hold by it.
pub(crate) fn lease_hold(lease: Duration, drift: f64) -> Duration {
    lease.mul_f64(1.0 - drift).saturating_sub(MARGIN)
}

/// How long a restarted grantor refuses everything, on a clock that may run fast.
pub(crate) fn lease_wait(lease: Duration, drift: f64) -> Duration {
    lease.mul_f64(1.0 + drift) + MARGIN
}

/// Whose keys [`OwnershipAuthority::held_by`] lists.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Holder<'a> {
    /// The keys a process of this node holds, or held when it stopped renewing without releasing them, until another
    /// node takes them: what an eager kind restarts after the node is gone.
    Node(&'a str),
    /// Every key whose holder stopped renewing without releasing it, whichever node it was, until another node takes
    /// it: what a node restarts of a holder none of its peers saw go.
    Lapsed,
}

/// A lease service with fencing epochs, for keys that must never have two live owners. An
/// instance acts for one node. Exclusivity is only as strong as the effect sinks that check
/// the epoch.
pub trait OwnershipAuthority: Send + Sync + 'static {
    /// Takes the lease on `key`. The epoch grows with every grant of that key. A key this node holds
    /// may be answered with the epoch it holds, without extending it. Dropped before it answers, it leaves
    /// nothing held for the next call to be answered from: a grant that arrives after is given up.
    fn acquire(&self, key: &str) -> BoxFuture<'_, Result<u64, OwnershipError>>;

    /// Extends every lease this node holds from the moment it is called, and names the keys it could
    /// not extend: one whose extension was already under way counts as not extended. A key answered
    /// [`Lost`](OwnershipError::Lost) is no longer held by this node, and is named by every renewal
    /// until it is released or taken again; any other answer leaves it held as long as its last
    /// extension lasts. An error is the answer for every key.
    fn renew(&self) -> BoxFuture<'_, Result<Vec<(String, OwnershipError)>, OwnershipError>>;

    fn release(&self, key: &str, epoch: u64) -> BoxFuture<'_, Result<(), OwnershipError>>;

    /// Gives up whatever the authority holds for this node, after every lease was released: a clean leave.
    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(std::future::ready(()))
    }

    fn describe(&self) -> ProviderInfo {
        ProviderInfo::of::<Self>()
    }

    /// The keys named `kind/key`, for each of `kinds`, that `holder` holds ([`Holder`]). `None` when the authority
    /// cannot tell, and then [`KindBuilder::eager`](crate::KindBuilder::eager) is refused.
    fn held_by(
        &self,
        holder: Holder<'_>,
        kinds: &[String],
    ) -> Option<BoxFuture<'_, Result<Vec<String>, OwnershipError>>> {
        let _ = (holder, kinds);
        None
    }

    /// How long a holder may act after it sent a renew that succeeded, if the authority bounds it.
    /// The cluster refuses a `lease_grace` beyond it, and takes 7/8 of it when none is set. A session quiet for longer
    /// is not trusted: the transport idle timeout is shortened to it.
    fn hold(&self) -> Option<Duration> {
        None
    }

    /// Whether a grant could reach this node now, as far as the authority knows without asking: `PaxosLeases` answers
    /// whether more than half its acceptors are neither unreachable in this node's view nor failing on their last
    /// request. A node that cannot grant refuses a key's start at once with `SpawnRefusal::Isolated`, so its callers
    /// try the key's next node, and is not handed a key moved to it. Cheap: asked on every keyed start.
    fn can_grant(&self) -> bool {
        true
    }

    /// Whether the authority still refuses every grant after its start, as a restarted Paxos acceptor does. A node
    /// whose authority warms is not ready ([`Cluster::warming`]). Cheap: a readiness probe asks it on every request.
    fn warming(&self) -> bool {
        false
    }

    /// Awaited once as the cluster starts, before it announces itself, for an authority that serves
    /// and calls over the cluster or reads what it stored. An error fails the start. Keep
    /// [`Cluster::downgrade`], not the cluster, which holds this authority.
    fn attach<'a>(&'a self, cluster: &'a Cluster) -> BoxFuture<'a, Result<(), ClusterError>> {
        let _ = cluster;
        Box::pin(async { Ok(()) })
    }

    /// Read-only quorum query returning the current lease ownership and committed metadata payload
    /// for `key`, without mutating any acceptor promise.
    fn inspect(&self, key: &str) -> BoxFuture<'_, Result<LeaseSnapshot, OwnershipError>> {
        let _ = key;
        Box::pin(std::future::ready(Err(OwnershipError::Unavailable(
            "lease metadata is not supported by this authority".into(),
        ))))
    }

    /// Fenced write of an optional opaque metadata payload (at most [`MAX_LEASE_VALUE_BYTES`])
    /// bound to `key`. Requires this process to currently hold `key` at `epoch`; stale epochs or
    /// non-holders are rejected with [`OwnershipError::Lost`]. Returns the committed per-epoch
    /// sequence number on success.
    fn set_value(&self, key: &str, epoch: u64, value: Option<Bytes>) -> BoxFuture<'_, Result<u64, OwnershipError>> {
        let _ = (key, epoch, value);
        Box::pin(std::future::ready(Err(OwnershipError::Unavailable(
            "lease metadata is not supported by this authority".into(),
        ))))
    }

    /// Epoch-fenced compare-and-set of the opaque metadata payload bound to `key`. Requires this
    /// process to currently hold `key` at `epoch` and the current committed payload to equal
    /// `expected`. Rejects stale epochs or non-holders with [`OwnershipError::Lost`].
    fn compare_and_set_value(
        &self,
        key: &str,
        epoch: u64,
        expected: Option<Bytes>,
        value: Option<Bytes>,
    ) -> BoxFuture<'_, Result<LeaseCasOutcome, OwnershipError>> {
        let _ = (key, epoch, expected, value);
        Box::pin(std::future::ready(Err(OwnershipError::Unavailable(
            "lease metadata is not supported by this authority".into(),
        ))))
    }

    /// Atomically transfers `key` held at `epoch` to `target_node`, optionally updating the committed
    /// value when `value` is `Some(_)`, installing a short `preferred_next` reservation lasting `grace`,
    /// and releasing this node's lease in one quorum round.
    fn transfer_to(
        &self,
        key: &str,
        epoch: u64,
        target_node: &str,
        value: Option<Bytes>,
        grace: Duration,
    ) -> BoxFuture<'_, Result<(), OwnershipError>> {
        let _ = (key, epoch, target_node, value, grace);
        Box::pin(std::future::ready(Err(OwnershipError::Unavailable(
            "directed lease transfer is not supported by this authority".into(),
        ))))
    }

    /// Waits until `key` may have changed relative to `last` (or `max_wait` elapses), then returns
    /// a fresh [`LeaseSnapshot`]. Authorities with push/long-poll notifications wake immediately on
    /// change; others fall back to waiting up to `max_wait` before inspecting.
    fn wait_change(
        &self,
        key: &str,
        last: Option<&LeaseSnapshot>,
        max_wait: Duration,
    ) -> BoxFuture<'_, Result<LeaseSnapshot, OwnershipError>> {
        let key = key.to_owned();
        let wait = last.is_some();
        Box::pin(async move {
            if wait && !max_wait.is_zero() {
                tokio::time::sleep(max_wait).await;
            }
            self.inspect(&key).await
        })
    }
}

fn panicked() -> OwnershipError {
    OwnershipError::Unavailable("the authority panicked".into())
}

impl OwnershipAuthority for Caught<dyn OwnershipAuthority> {
    fn acquire(&self, key: &str) -> BoxFuture<'_, Result<u64, OwnershipError>> {
        caught(panicked, || self.0.acquire(key))
    }

    fn renew(&self) -> BoxFuture<'_, Result<Vec<(String, OwnershipError)>, OwnershipError>> {
        caught(panicked, || self.0.renew())
    }

    fn release(&self, key: &str, epoch: u64) -> BoxFuture<'_, Result<(), OwnershipError>> {
        caught(panicked, || self.0.release(key, epoch))
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        let closing: BoxFuture<'_, Result<(), OwnershipError>> = Box::pin(async {
            self.0.close().await;
            Ok(())
        });
        let closing = caught(panicked, || closing);
        Box::pin(async { drop(closing.await) })
    }

    fn describe(&self) -> ProviderInfo {
        self.0.describe()
    }

    fn held_by(
        &self,
        holder: Holder<'_>,
        kinds: &[String],
    ) -> Option<BoxFuture<'_, Result<Vec<String>, OwnershipError>>> {
        caught_some(panicked, || self.0.held_by(holder, kinds))
    }

    fn hold(&self) -> Option<Duration> {
        self.0.hold()
    }

    fn can_grant(&self) -> bool {
        self.0.can_grant()
    }

    fn warming(&self) -> bool {
        self.0.warming()
    }

    fn attach<'a>(&'a self, cluster: &'a Cluster) -> BoxFuture<'a, Result<(), ClusterError>> {
        self.0.attach(cluster)
    }

    fn inspect(&self, key: &str) -> BoxFuture<'_, Result<LeaseSnapshot, OwnershipError>> {
        caught(panicked, || self.0.inspect(key))
    }

    fn set_value(&self, key: &str, epoch: u64, value: Option<Bytes>) -> BoxFuture<'_, Result<u64, OwnershipError>> {
        caught(panicked, || self.0.set_value(key, epoch, value))
    }

    fn compare_and_set_value(
        &self,
        key: &str,
        epoch: u64,
        expected: Option<Bytes>,
        value: Option<Bytes>,
    ) -> BoxFuture<'_, Result<LeaseCasOutcome, OwnershipError>> {
        caught(panicked, || self.0.compare_and_set_value(key, epoch, expected, value))
    }

    fn transfer_to(
        &self,
        key: &str,
        epoch: u64,
        target_node: &str,
        value: Option<Bytes>,
        grace: Duration,
    ) -> BoxFuture<'_, Result<(), OwnershipError>> {
        caught(panicked, || self.0.transfer_to(key, epoch, target_node, value, grace))
    }

    fn wait_change(
        &self,
        key: &str,
        last: Option<&LeaseSnapshot>,
        max_wait: Duration,
    ) -> BoxFuture<'_, Result<LeaseSnapshot, OwnershipError>> {
        caught(panicked, || self.0.wait_change(key, last, max_wait))
    }
}

#[derive(Default)]
struct MemorySlot {
    epoch: u64,
    holder: u64,
    value_epoch: u64,
    value_seq: u64,
    value: Option<Bytes>,
    preferred_next: Option<(String, Instant)>,
}

#[derive(Default)]
struct Leases {
    owners: u64,
    /// Pre-formatted `"memory-{owner}"` labels indexed by `owner - 1`.
    owner_names: Vec<String>,
    /// Single combined O(1) slot map (never iterated in hash order for ordered output).
    slots: HashMap<String, MemorySlot, MemFxBuildHasher>,
    lapsed: Vec<u64>,
    watch_notify: Arc<Notify>,
}

/// In-process leases for tests and single-process clusters. Not a distributed quorum. Nothing expires by itself: a
/// holder that is gone keeps its keys until `expire` is called for its authority.
#[derive(Clone, Default)]
pub struct MemoryLeases(Arc<Mutex<Leases>>);

pub struct MemoryAuthority {
    leases: MemoryLeases,
    owner: u64,
    owner_name: String,
}

impl MemoryLeases {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn authority(&self) -> MemoryAuthority {
        let mut leases = self.0.lock();
        leases.owners += 1;
        let owner = leases.owners;
        let owner_name = format!("memory-{owner}");
        leases.owner_names.push(owner_name.clone());
        MemoryAuthority { leases: self.clone(), owner, owner_name }
    }

    /// Expires everything `authority` holds, as a lapsed session would.
    pub fn expire(&self, authority: &MemoryAuthority) {
        let mut leases = self.0.lock();
        #[expect(
            clippy::iter_over_hash_type,
            clippy::disallowed_methods,
            reason = "order-independent in-place field clear"
        )]
        for slot in leases.slots.values_mut() {
            if slot.holder == authority.owner {
                slot.holder = 0;
            }
        }
        leases.lapsed.push(authority.owner);
        leases.watch_notify.notify_waiters();
    }
}

impl OwnershipAuthority for MemoryAuthority {
    fn acquire(&self, key: &str) -> BoxFuture<'_, Result<u64, OwnershipError>> {
        let mut leases = self.leases.0.lock();
        let now = Instant::now();
        let mut granted = None;
        let mut held_by = None;
        let mut preferred_refusal = None;
        {
            let slot = leases.slots.entry(key.to_owned()).or_default();
            if let Some((target, until)) = &slot.preferred_next {
                if now >= *until {
                    slot.preferred_next = None;
                } else if slot.holder == 0 && target != &self.owner_name {
                    preferred_refusal = Some(target.clone());
                }
            }
            if preferred_refusal.is_none() {
                if slot.holder == 0 || slot.holder == self.owner {
                    slot.epoch += 1;
                    slot.holder = self.owner;
                    slot.preferred_next = None;
                    granted = Some(slot.epoch);
                } else {
                    held_by = Some(slot.holder);
                }
            }
        }
        let result = if let Some(target) = preferred_refusal {
            Err(OwnershipError::Held(Some(target)))
        } else if let Some(epoch) = granted {
            leases.watch_notify.notify_waiters();
            Ok(epoch)
        } else {
            let holder = leases.owner_names[(held_by.unwrap_or(1) - 1) as usize].clone();
            Err(OwnershipError::Held(Some(holder)))
        };
        Box::pin(std::future::ready(result))
    }

    fn renew(&self) -> BoxFuture<'_, Result<Vec<(String, OwnershipError)>, OwnershipError>> {
        let mut leases = self.leases.0.lock();
        let lapsed = leases.lapsed.iter().position(|o| *o == self.owner).map(|i| leases.lapsed.swap_remove(i));
        Box::pin(std::future::ready(lapsed.map_or(Ok(Vec::new()), |_| Err(OwnershipError::Lost))))
    }

    fn release(&self, key: &str, epoch: u64) -> BoxFuture<'_, Result<(), OwnershipError>> {
        let mut leases = self.leases.0.lock();
        if let Some(slot) = leases.slots.get_mut(key).filter(|s| s.epoch == epoch && s.holder == self.owner) {
            slot.holder = 0;
            leases.watch_notify.notify_waiters();
        }
        Box::pin(std::future::ready(Ok(())))
    }

    fn describe(&self) -> ProviderInfo {
        let leases = self.leases.0.lock();
        #[expect(clippy::disallowed_methods, reason = "pure count; order-independent")]
        let held = leases.slots.values().filter(|s| s.holder == self.owner).count();
        ProviderInfo::new("memory").stat("held", held).stat("keys", leases.slots.len()).stat("owners", leases.owners)
    }

    fn inspect(&self, key: &str) -> BoxFuture<'_, Result<LeaseSnapshot, OwnershipError>> {
        let leases = self.leases.0.lock();
        let snap = match leases.slots.get(key) {
            Some(slot) => LeaseSnapshot {
                holder: (slot.holder != 0).then(|| leases.owner_names[(slot.holder - 1) as usize].clone()),
                epoch: slot.epoch,
                value: slot.value.clone(),
                value_epoch: slot.value_epoch,
                value_seq: slot.value_seq,
            },
            None => LeaseSnapshot { holder: None, epoch: 0, value: None, value_epoch: 0, value_seq: 0 },
        };
        Box::pin(std::future::ready(Ok(snap)))
    }

    fn set_value(&self, key: &str, epoch: u64, value: Option<Bytes>) -> BoxFuture<'_, Result<u64, OwnershipError>> {
        if value.as_ref().is_some_and(|v| v.len() > MAX_LEASE_VALUE_BYTES) {
            return Box::pin(std::future::ready(Err(OwnershipError::Unavailable(format!(
                "lease value exceeds {MAX_LEASE_VALUE_BYTES} bytes"
            )))));
        }
        let mut leases = self.leases.0.lock();
        let Some(slot) = leases.slots.get_mut(key).filter(|s| s.epoch == epoch && s.holder == self.owner) else {
            return Box::pin(std::future::ready(Err(OwnershipError::Lost)));
        };
        let seq = if slot.value_epoch == epoch { slot.value_seq + 1 } else { 1 };
        slot.value_epoch = epoch;
        slot.value_seq = seq;
        slot.value = value;
        leases.watch_notify.notify_waiters();
        Box::pin(std::future::ready(Ok(seq)))
    }

    fn compare_and_set_value(
        &self,
        key: &str,
        epoch: u64,
        expected: Option<Bytes>,
        value: Option<Bytes>,
    ) -> BoxFuture<'_, Result<LeaseCasOutcome, OwnershipError>> {
        if value.as_ref().is_some_and(|v| v.len() > MAX_LEASE_VALUE_BYTES) {
            return Box::pin(std::future::ready(Err(OwnershipError::Unavailable(format!(
                "lease value exceeds {MAX_LEASE_VALUE_BYTES} bytes"
            )))));
        }
        let mut leases = self.leases.0.lock();
        let Some(slot) = leases.slots.get_mut(key).filter(|s| s.epoch == epoch && s.holder == self.owner) else {
            return Box::pin(std::future::ready(Err(OwnershipError::Lost)));
        };
        if slot.value != expected {
            return Box::pin(std::future::ready(Ok(LeaseCasOutcome::Mismatch(LeaseSnapshot {
                holder: Some(self.owner_name.clone()),
                epoch,
                value: slot.value.clone(),
                value_epoch: slot.value_epoch,
                value_seq: slot.value_seq,
            }))));
        }
        let seq = if slot.value_epoch == epoch { slot.value_seq + 1 } else { 1 };
        slot.value_epoch = epoch;
        slot.value_seq = seq;
        slot.value = value;
        leases.watch_notify.notify_waiters();
        Box::pin(std::future::ready(Ok(LeaseCasOutcome::Updated { epoch, seq })))
    }

    fn transfer_to(
        &self,
        key: &str,
        epoch: u64,
        target_node: &str,
        value: Option<Bytes>,
        grace: Duration,
    ) -> BoxFuture<'_, Result<(), OwnershipError>> {
        if target_node.is_empty() {
            return Box::pin(std::future::ready(Err(OwnershipError::Unavailable("empty transfer target".into()))));
        }
        if value.as_ref().is_some_and(|v| v.len() > MAX_LEASE_VALUE_BYTES) {
            return Box::pin(std::future::ready(Err(OwnershipError::Unavailable(format!(
                "lease value exceeds {MAX_LEASE_VALUE_BYTES} bytes"
            )))));
        }
        let mut leases = self.leases.0.lock();
        let Some(slot) = leases.slots.get_mut(key).filter(|s| s.epoch == epoch && s.holder == self.owner) else {
            return Box::pin(std::future::ready(Err(OwnershipError::Lost)));
        };
        if let Some(bytes) = value {
            let seq = if slot.value_epoch == epoch { slot.value_seq + 1 } else { 1 };
            slot.value_epoch = epoch;
            slot.value_seq = seq;
            slot.value = Some(bytes);
        }
        slot.preferred_next = (!grace.is_zero()).then(|| (target_node.to_owned(), Instant::now() + grace));
        slot.holder = 0;
        leases.watch_notify.notify_waiters();
        Box::pin(std::future::ready(Ok(())))
    }

    fn wait_change(
        &self,
        key: &str,
        last: Option<&LeaseSnapshot>,
        max_wait: Duration,
    ) -> BoxFuture<'_, Result<LeaseSnapshot, OwnershipError>> {
        let key = key.to_owned();
        let last = last.cloned();
        let notify = self.leases.0.lock().watch_notify.clone();
        Box::pin(async move {
            let mut notified = std::pin::pin!(notify.notified());
            notified.as_mut().enable();
            let current = self.inspect(&key).await?;
            if last.as_ref().is_none_or(|prev| prev != &current) {
                return Ok(current);
            }
            if !max_wait.is_zero() {
                let _ = tokio::time::timeout(max_wait, notified).await;
            }
            self.inspect(&key).await
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_holder_stops_before_and_a_restarted_grantor_waits_past_the_lease_on_any_clock() {
        let lease = Duration::from_secs(5);
        assert_eq!(lease_hold(lease, 0.01), Duration::from_millis(4750));
        assert_eq!(lease_wait(lease, 0.01), Duration::from_millis(5250));
    }
}
