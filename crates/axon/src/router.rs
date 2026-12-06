use std::hash::{Hash, Hasher};
use std::ops::BitXor;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Weak};

use parking_lot::{Mutex, RwLock};

use crate::lifecycle::{ExitWatcher, LifecycleHandle, Member, Watched};
use crate::reply::ReplyTo;
use crate::system::ActorHandle;
use crate::trace::mix;
use crate::types::{ActorIncarnation, Enqueued, Exit, Reject, RejectReason, RequestError};

const STRIPES: usize = 16;

static NEXT_STRIPE: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    static THREAD_STRIPE: usize = NEXT_STRIPE.fetch_add(1, Ordering::Relaxed) & (STRIPES - 1);
}

#[inline]
fn stripe_index() -> usize {
    THREAD_STRIPE.try_with(|&s| s).unwrap_or(0)
}

/// How `Router::tell`, `send` and `ask` choose a member.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Routing {
    RoundRobin,
    /// The fewest queued messages when the call is made; ties in turn.
    LeastLoaded,
}

struct RouterTable<M: Send + 'static> {
    hashes: Box<[u64]>,
    handles: Box<[ActorHandle<M>]>,
}

impl<M: Send + 'static> Default for RouterTable<M> {
    fn default() -> Self {
        Self { hashes: Box::new([]), handles: Box::new([]) }
    }
}

#[repr(align(128))]
struct Stripe<M: Send + 'static> {
    table: RwLock<Arc<RouterTable<M>>>,
    turn: AtomicUsize,
}

/// Local actors of one message type behind one address. A plain value: clones share the members. A member that ends
/// is dropped before its exit is visible.
pub struct Router<M: Send + 'static>(Arc<Members<M>>);

struct Members<M: Send + 'static> {
    routing: Routing,
    stripes: Box<[Stripe<M>; STRIPES]>,
    publish_lock: Mutex<()>,
    list: Watched<Routed<M>>,
}

struct Routed<M: Send + 'static> {
    /// What `member` weighs keys against.
    hash: u64,
    handle: ActorHandle<M>,
}

impl<M: Send + 'static> Member for Routed<M> {
    fn lifecycle(&self) -> &LifecycleHandle {
        &self.handle.lifecycle
    }

    fn id(&self) -> ActorIncarnation {
        self.handle.address.incarnation()
    }
}

impl<M: Send + 'static> Clone for Router<M> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<M: Send + 'static> std::fmt::Debug for Router<M> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Router({:?}, {} members)", self.0.routing, self.0.list.read().len())
    }
}

impl<M: Send + 'static> Members<M> {
    fn publish(&self) {
        let _guard = self.publish_lock.lock();
        let table = {
            let list = self.list.read();
            let mut hashes = Vec::with_capacity(list.len());
            let mut handles = Vec::with_capacity(list.len());
            for m in list.iter() {
                hashes.push(m.hash);
                handles.push(m.handle.clone());
            }
            Arc::new(RouterTable { hashes: hashes.into_boxed_slice(), handles: handles.into_boxed_slice() })
        };
        for stripe in self.stripes.iter() {
            // Dropped outside the lock: a handle may hold the last reference to a mailbox and its queued messages.
            let old = std::mem::replace(&mut *stripe.table.write(), table.clone());
            drop(old);
        }
    }

    #[inline]
    fn choose_index(&self, stripe_idx: usize, stripe: &Stripe<M>, table: &RouterTable<M>) -> Option<usize> {
        let handles = &table.handles;
        let n = handles.len();
        if n == 0 {
            return None;
        }
        let offset = if n > 8 { stripe_idx * 8 } else { 0 };
        let turn = || stripe.turn.fetch_add(1, Ordering::Relaxed);
        let admits = |i: usize| handles[i].address.0.admission_phase().is_ok();
        let at = match self.routing {
            Routing::RoundRobin => {
                let first = (offset + turn()) % n;
                if admits(first) {
                    Some(first)
                } else {
                    (1..n).map(|_| (offset + turn()) % n).find(|&i| admits(i)).or_else(|| (0..n).find(|&i| admits(i)))
                }
            }
            Routing::LeastLoaded => {
                let mut i = (offset + turn()) % n;
                let mut best: Option<(usize, usize)> = None;
                for _ in 0..n {
                    let mb = &handles[i].address.0;
                    if mb.admission_phase().is_ok() {
                        let q = mb.queued();
                        if q == 0 {
                            best = Some((i, 0));
                            break;
                        }
                        if best.is_none_or(|(_, bq)| q < bq) {
                            best = Some((i, q));
                        }
                    }
                    i += 1;
                    if i == n {
                        i = 0;
                    }
                }
                best.map(|(i, _)| i)
            }
        }
        .unwrap_or(0);
        Some(at)
    }
}

impl<M: Send + 'static> Router<M> {
    pub fn new(routing: Routing) -> Self {
        let empty = Arc::new(RouterTable::default());
        let stripes =
            Box::new(std::array::from_fn(|_| Stripe { table: RwLock::new(empty.clone()), turn: AtomicUsize::new(0) }));
        Self(Arc::new_cyclic(|me: &Weak<Members<M>>| Members {
            routing,
            stripes,
            publish_lock: Mutex::new(()),
            list: Watched::new(me.clone() as Weak<dyn ExitWatcher>, usize::MAX),
        }))
    }

    /// Adds a member; one that has ended already is dropped at once, and one already here is left as it is.
    pub fn add(&self, member: ActorHandle<M>) {
        self.0.list.add(Routed { hash: hash(&member.address.incarnation()), handle: member });
        self.0.publish();
    }

    pub fn members(&self) -> Vec<ActorHandle<M>> {
        self.0.list.read().iter().map(|m| m.handle.clone()).collect()
    }

    /// The member for `key`: rendezvous, so a member leaving moves only its keys and one joining takes only those it wins.
    pub fn member(&self, key: &(impl Hash + ?Sized)) -> Option<ActorHandle<M>> {
        let key = hash(key);
        let s = stripe_index();
        let guard = self.0.stripes[s].table.read();
        let hashes = &guard.hashes;
        let n = hashes.len();
        if n == 0 {
            return None;
        }
        let mut best_idx = 0usize;
        let mut best_score = 0u64;
        let mut i = 0usize;
        while i + 4 <= n {
            let s0 = mix(key ^ hashes[i]);
            let s1 = mix(key ^ hashes[i + 1]);
            let s2 = mix(key ^ hashes[i + 2]);
            let s3 = mix(key ^ hashes[i + 3]);
            if i == 0 || s0 >= best_score {
                best_score = s0;
                best_idx = i;
            }
            if s1 >= best_score {
                best_score = s1;
                best_idx = i + 1;
            }
            if s2 >= best_score {
                best_score = s2;
                best_idx = i + 2;
            }
            if s3 >= best_score {
                best_score = s3;
                best_idx = i + 3;
            }
            i += 4;
        }
        while i < n {
            let score = mix(key ^ hashes[i]);
            if i == 0 || score >= best_score {
                best_score = score;
                best_idx = i;
            }
            i += 1;
        }
        Some(guard.handles[best_idx].clone())
    }

    pub fn tell(&self, msg: impl Into<M>) -> Result<Enqueued, Reject<M>> {
        let s = stripe_index();
        let stripe = &self.0.stripes[s];
        let guard = stripe.table.read();
        match self.0.choose_index(s, stripe, &guard) {
            Some(at) => guard.handles[at].tell(msg),
            None => Err(Reject { reason: RejectReason::NotReady, message: msg.into() }),
        }
    }

    /// Waits for the chosen member's room, as its handle's `send` does.
    pub async fn send(&self, msg: impl Into<M>) -> Result<Enqueued, Reject<M>> {
        let member = {
            let s = stripe_index();
            let stripe = &self.0.stripes[s];
            let guard = stripe.table.read();
            self.0.choose_index(s, stripe, &guard).map(|at| guard.handles[at].clone())
        };
        match member {
            Some(member) => member.send(msg).await,
            None => Err(Reject { reason: RejectReason::NotReady, message: msg.into() }),
        }
    }

    pub async fn ask<R, T: Into<M>>(&self, build: impl FnOnce(ReplyTo<R>) -> T) -> Result<R, RequestError> {
        let member = {
            let s = stripe_index();
            let stripe = &self.0.stripes[s];
            let guard = stripe.table.read();
            self.0.choose_index(s, stripe, &guard).map(|at| guard.handles[at].clone())
        };
        match member {
            Some(member) => member.ask(build).await,
            None => Err(RequestError::NotAdmitted(RejectReason::NotReady)),
        }
    }
}

impl<M: Send + 'static> ExitWatcher for Members<M> {
    fn exited(&self, exit: &Exit) {
        self.list.exited(exit.incarnation);
        self.publish();
    }
}

struct FastHasher(u64);

impl Hasher for FastHasher {
    #[inline]
    fn finish(&self) -> u64 {
        mix(self.0)
    }

    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        let mut h = self.0;
        let (chunks, rem) = bytes.as_chunks::<8>();
        for chunk in chunks {
            let word = u64::from_le_bytes(*chunk);
            h = h.rotate_left(5).bitxor(word).wrapping_mul(0x517c_c1b7_2722_0a95);
        }
        for &b in rem {
            h = h.rotate_left(5).bitxor(u64::from(b)).wrapping_mul(0x517c_c1b7_2722_0a95);
        }
        self.0 = h;
    }

    #[inline]
    fn write_u64(&mut self, i: u64) {
        self.0 = self.0.rotate_left(5).bitxor(i).wrapping_mul(0x517c_c1b7_2722_0a95);
    }

    #[inline]
    fn write_u32(&mut self, i: u32) {
        self.write_u64(u64::from(i));
    }

    #[inline]
    fn write_usize(&mut self, i: usize) {
        self.write_u64(i as u64);
    }
}

#[inline]
fn hash(value: &(impl Hash + ?Sized)) -> u64 {
    let mut h = FastHasher(0);
    value.hash(&mut h);
    h.finish()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{Idle, threadless_system};

    #[tokio::test]
    async fn a_member_is_watched_once_however_often_added_and_the_last_router_dropped_unwatches_it() {
        let system = threadless_system();
        let member = system.spawn(Idle).start().unwrap();
        let watchers = || member.lifecycle.0.signal().watchers();
        let base = watchers();
        let router = Router::new(Routing::RoundRobin);
        for _ in 0..3 {
            router.add(member.clone());
        }
        assert_eq!((router.members().len(), watchers()), (1, base + 1));
        let clone = router.clone();
        drop(router);
        assert_eq!(watchers(), base + 1, "a clone still holds the members");
        drop(clone);
        assert_eq!(watchers(), base);
        system.shutdown().await.unwrap();
    }
}
