//! The two sides of Quotas (spec/quotas.md), with no I/O and no clock: every call is handed `now`, monotonic. A node's
//! [`Table`] admits against the grants it holds; a [`Replica`] adds up every node's usage of a key and hands out grants.

use std::borrow::Borrow;
use std::cmp::Reverse;
use std::collections::btree_map::Entry as BTreeEntry;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, HashMap, VecDeque};
use std::ops::Bound::{Included, Unbounded};
use std::sync::Arc;
use std::sync::atomic::{
    AtomicBool, AtomicI64, AtomicU16, AtomicU32, AtomicU64, AtomicUsize,
    Ordering::{Acquire, Relaxed, Release},
};
use std::time::Duration;

use axon::IdHash;
use parking_lot::{Mutex, MutexGuard, RwLock, RwLockWriteGuard};

/// Striped concurrency width for lock and counter sharding.
pub(crate) const STRIPES: usize = 16;

static NEXT_STRIPE: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    static THREAD_STRIPE: std::cell::Cell<u8> = const { std::cell::Cell::new(u8::MAX) };
}

#[inline]
pub(crate) fn thread_stripe() -> usize {
    THREAD_STRIPE.with(|c| {
        let s = c.get();
        if s < STRIPES as u8 {
            s as usize
        } else {
            let next = (NEXT_STRIPE.fetch_add(1, Relaxed) & (STRIPES - 1)) as u8;
            c.set(next);
            next as usize
        }
    })
}

#[repr(align(64))]
struct PaddedAtomicI64(AtomicI64);

/// One thread stripe's 64 shard reader slots packed into a contiguous 1 KiB, 64-byte-aligned block so a thread's
/// reads across all shards stay in L1 cache while never sharing a cache line with another stripe.
#[repr(align(64))]
struct StripeSlots([RwLock<Option<Arc<Shard>>>; SHARDS]);

struct ShardWriter {
    writer: Mutex<Arc<Shard>>,
    active_mask: AtomicU16,
    has_dirty: AtomicBool,
    next_due_ns: AtomicU64,
}

/// Safe striped reader-writer table of `SHARDS` shards: transposed `[stripe][shard]` layout gives every thread
/// contiguous L1-resident reader locks with zero cross-thread contention, while writers clear only lazily-activated
/// stripes (`active_mask`) to obtain exclusive `&mut Shard` via `Arc::get_mut`.
struct StripedShards {
    writers: Box<[ShardWriter; SHARDS]>,
    stripes: Box<[StripeSlots; STRIPES]>,
}

impl Default for StripedShards {
    fn default() -> Self {
        Self {
            writers: Box::new(std::array::from_fn(|_| ShardWriter {
                writer: Mutex::new(Arc::new(Shard::default())),
                active_mask: AtomicU16::new(0),
                has_dirty: AtomicBool::new(false),
                next_due_ns: AtomicU64::new(u64::MAX),
            })),
            stripes: Box::new(std::array::from_fn(|_| StripeSlots(std::array::from_fn(|_| RwLock::new(None))))),
        }
    }
}

impl StripedShards {
    #[inline]
    fn mark_dirty(&self, shard: usize) {
        let flag = &self.writers[shard].has_dirty;
        if !flag.load(Relaxed) {
            flag.store(true, Release);
        }
    }

    #[inline]
    fn is_clean(&self, shard: usize, now_ns: u64) -> bool {
        let sw = &self.writers[shard];
        !sw.has_dirty.load(Acquire) && now_ns < sw.next_due_ns.load(Relaxed)
    }

    #[inline]
    fn set_clean(&self, shard: usize, next_due_ns: u64) {
        let sw = &self.writers[shard];
        sw.next_due_ns.store(next_due_ns, Relaxed);
        sw.has_dirty.store(false, Release);
    }

    #[inline]
    fn read_with<R>(&self, shard: usize, f: impl FnOnce(&Shard) -> R) -> R {
        let stripe = thread_stripe();
        let guard = self.stripes[stripe].0[shard].read();
        if let Some(arc) = guard.as_ref() {
            return f(arc);
        }
        drop(guard);
        self.read_with_slow(shard, stripe, f)
    }

    #[cold]
    #[inline(never)]
    fn read_with_slow<R>(&self, shard: usize, stripe: usize, f: impl FnOnce(&Shard) -> R) -> R {
        let sw = &self.writers[shard];
        let w = sw.writer.lock();
        let mut slot = self.stripes[stripe].0[shard].write();
        if slot.is_none() {
            *slot = Some(Arc::clone(&w));
            let mask = sw.active_mask.load(Relaxed) | (1u16 << stripe);
            sw.active_mask.store(mask, Relaxed);
        }
        let guard = RwLockWriteGuard::downgrade(slot);
        drop(w);
        f(guard.as_ref().expect("populated above"))
    }

    #[inline]
    fn write(&self, shard: usize) -> StripedWriteGuard<'_> {
        let sw = &self.writers[shard];
        let writer = sw.writer.lock();
        let mut m = sw.active_mask.load(Relaxed);
        if m != 0 {
            while m != 0 {
                let i = m.trailing_zeros() as usize;
                m &= m - 1;
                *self.stripes[i].0[shard].write() = None;
            }
            sw.active_mask.store(0, Relaxed);
        }
        StripedWriteGuard { writer }
    }
}

struct StripedWriteGuard<'a> {
    writer: MutexGuard<'a, Arc<Shard>>,
}

impl std::ops::Deref for StripedWriteGuard<'_> {
    type Target = Shard;

    #[inline]
    fn deref(&self) -> &Shard {
        &self.writer
    }
}

impl std::ops::DerefMut for StripedWriteGuard<'_> {
    #[inline]
    fn deref_mut(&mut self) -> &mut Shard {
        Arc::get_mut(&mut self.writer).expect("StripedShards writer holds the sole Arc")
    }
}

/// An id's top six bits: `Table::lock` and `Table::sweep` hold a set of shards in a `u64`.
const SHARDS: usize = 64;
/// A rate's ring: the current bucket of window/8 and the eight before it, so it reads at most one bucket high.
pub(crate) const BUCKETS: usize = 9;
/// How often a node reports what changed.
pub(crate) const REPORT_EVERY: Duration = Duration::from_millis(100);
/// How often a node reports to each replica when nothing changed.
pub(crate) const HEARTBEAT: Duration = Duration::from_secs(1);
/// How long a node keeps an entry, with its grants, after its last request: the sweep, up to `SWEEP_EVERY` and a
/// report cycle later, drops it.
const KEEP: Duration = Duration::from_secs(60);
/// An entry in use is reported at least this often, so that a replica can tell the rows no node uses any more, and one
/// holding permits is, used or not, so that a replica can tell a row its node no longer reports there.
const REFRESH: Duration = Duration::from_secs(30);
/// A row without usage that nobody reported for this long has its grant lowered to zero, and goes once that is
/// acknowledged: a node keeps an entry at most `REFRESH + KEEP + SWEEP_EVERY` and a report cycle after its last
/// report of it.
const ROW_KEEP: Duration = Duration::from_secs(120);
/// A permit row of a node silent this long is dropped.
const SILENT: Duration = Duration::from_secs(15);
/// Reports a link remembers, to date the grants that answer them and to tell those lost.
const SENT_KEPT: usize = 64;
/// Bits per generation of the evicted set: two generations make 1 MiB.
const EVICTED_BITS: usize = 1 << 22;
/// Most items, grants or rows in one message.
pub(crate) const MAX_ITEMS: usize = 4096;
/// How long a page of a pull is waited for before it is asked again.
pub(crate) const PATIENCE: Duration = Duration::from_millis(500);
/// How often a replica walks its rows for the timeouts above: about 50 ns a row, so that walking them every report
/// cycle took a core at 3 M rows (benchmarks.md § Quotas).
const WALK_EVERY: Duration = Duration::from_secs(1);
/// How long a node takes to sweep all its entries, a share each report cycle by the clock, so that long cycles do not
/// stretch it: a sweep of every shard at once took 0.8 s at 10⁷ entries (benchmarks.md § Quotas).
const SWEEP_EVERY: Duration = Duration::from_millis(6400);
/// Entries the sweep looks at per hold of a shard's lock, so that a check waits for a few µs at most: a whole shard at
/// once, 156 k entries at 10⁷, cost one thread's checks 12 % (benchmarks.md § Quotas).
const SLICE: usize = 32;

/// A limit as the cores see it. `window` is zero for permits.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) struct Limit {
    pub name: &'static str,
    pub max: u64,
    pub window: Duration,
}

/// Why `take` or `acquire` refused. Nothing was taken either way.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Denied {
    /// The key is at its limit: answer 429 with `retry_after`.
    Limit { limit: &'static str, retry_after: Duration },
    /// The limit has room, but this node's grant is too small for the cost, which is reported as demand: `retry_after`
    /// is when this node expects the room, once its next report and a node that holds the room hand it over, or once
    /// its own usage leaves the window, if sooner.
    Share { limit: &'static str, retry_after: Duration },
}

impl std::fmt::Display for Denied {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Limit { limit, retry_after } => write!(f, "{limit} is at its limit; retry after {retry_after:?}"),
            Self::Share { limit, retry_after } => {
                write!(f, "this node's share of {limit} is used; retry after {retry_after:?}")
            }
        }
    }
}

impl std::error::Error for Denied {}

impl Denied {
    /// The name of the limit that refused.
    pub fn limit(&self) -> &'static str {
        let (Self::Limit { limit, .. } | Self::Share { limit, .. }) = *self;
        limit
    }

    /// When to try again: the `Retry-After` of a 429, either way.
    pub fn retry_after(&self) -> Duration {
        let (Self::Limit { retry_after, .. } | Self::Share { retry_after, .. }) = *self;
        retry_after
    }

    /// The refusal of a take refused on two limits: at its limit where either is, and waiting for both.
    fn worse(self, other: Self) -> Self {
        let retry_after = self.retry_after().max(other.retry_after());
        match (self, other) {
            (Self::Limit { limit, .. }, _) | (Self::Share { .. }, Self::Limit { limit, .. }) => {
                Self::Limit { limit, retry_after }
            }
            (Self::Share { limit, .. }, Self::Share { .. }) => Self::Share { limit, retry_after },
        }
    }
}

/// The id of a limit's key, the same on every node with the same seed. A name names one limit: a rate and permits of one
/// name would share the entry.
#[inline]
pub(crate) fn entry_id(seed: u64, limit: &Limit, key: &[u8]) -> u64 {
    const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
    const FNV_PRIME: u64 = 0x0100_0000_01b3;
    let mut h = FNV_OFFSET ^ seed;
    for &b in limit.name.as_bytes() {
        h = (h ^ b as u64).wrapping_mul(FNV_PRIME);
    }
    h = h.wrapping_mul(FNV_PRIME);
    for &b in key {
        h = (h ^ b as u64).wrapping_mul(FNV_PRIME);
    }
    axon::trace::mix(h)
}

#[inline]
fn fnv_prefix(seed: u64, id: u64) -> u64 {
    const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
    const FNV_PRIME: u64 = 0x0100_0000_01b3;
    let mut h = FNV_OFFSET ^ seed;
    for b in id.to_le_bytes() {
        h = (h ^ b as u64).wrapping_mul(FNV_PRIME);
    }
    h
}

#[inline]
fn fnv_score(prefix: u64, node: &str) -> u64 {
    const FNV_PRIME: u64 = 0x0100_0000_01b3;
    let mut h = prefix;
    for &b in node.as_bytes() {
        h = (h ^ b as u64).wrapping_mul(FNV_PRIME);
    }
    axon::trace::mix(h)
}

#[inline]
fn beats(s: u64, name: &str, my_score: u64, my_name: &str) -> bool {
    s > my_score || (s == my_score && name < my_name)
}

#[inline]
fn serves_region(prefix: u64, nodes: &[Arc<str>], node: &str, quota: usize) -> bool {
    if quota >= nodes.len() {
        return true;
    }
    let my_score = fnv_score(prefix, node);
    let mut ahead = 0usize;
    for other in nodes {
        let other_str: &str = other;
        if other_str == node {
            continue;
        }
        let s = fnv_score(prefix, other_str);
        if beats(s, other_str, my_score, node) {
            ahead += 1;
            if ahead >= quota {
                return false;
            }
        }
    }
    true
}

/// A view's quota nodes as replicas are chosen from them (§2.2): each region's `per_region` best scored, the regions
/// with the most first.
#[derive(Clone, Debug, Hash, PartialEq, Eq)]
pub(crate) struct Candidates {
    seed: u64,
    per_region: usize,
    regions: Vec<Vec<Arc<str>>>,
    per_key: usize,
    quotas: [usize; Self::REGIONS],
}

impl Candidates {
    /// Candidates per region unless configured: a node talks to at most this many per region.
    pub(crate) const PER_REGION: usize = 8;
    /// Regions a key has a replica in, at most.
    const REGIONS: usize = 5;
    /// Replicas a key has, at least, where there are as many candidates.
    const AT_LEAST: usize = 3;

    fn build(seed: u64, per_region: usize, regions: Vec<Vec<Arc<str>>>) -> Self {
        let total: usize = regions.iter().map(Vec::len).sum();
        let per_key = regions.len().clamp(Self::AT_LEAST, Self::REGIONS).min(total);
        let mut quotas = [0usize; Self::REGIONS];
        let active = &regions[..regions.len().min(Self::REGIONS)];
        let mut left = per_key;
        for round in 0..per_region {
            if left == 0 {
                break;
            }
            for (r, nodes) in active.iter().enumerate() {
                if round < nodes.len() {
                    quotas[r] += 1;
                    left -= 1;
                    if left == 0 {
                        break;
                    }
                }
            }
        }
        Self { seed, per_region, regions, per_key, quotas }
    }

    /// From `(node, region)` pairs. `seed` and `per_region` must be the same on every node.
    pub(crate) fn new<'a>(seed: u64, per_region: usize, members: impl IntoIterator<Item = (&'a str, &'a str)>) -> Self {
        let mut by: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
        for (node, region) in members {
            by.entry(region).or_default().push(node);
        }
        let mut regions: Vec<Vec<&str>> = by.into_values().collect();
        // By candidates, not members: a node leaving a region of more than eight must not reorder the regions.
        regions.sort_by_key(|nodes| std::cmp::Reverse(nodes.len().min(per_region)));
        let regions = regions
            .into_iter()
            .map(|mut nodes| {
                nodes.sort_by_key(|node| (std::cmp::Reverse(crate::placement::hash(seed, node.bytes())), *node));
                nodes.into_iter().take(per_region).map(Arc::from).collect()
            })
            .collect();
        Self::build(seed, per_region, regions)
    }

    /// The regions replicas are chosen from, as a puller sends them (§2.6).
    pub(crate) fn regions(&self) -> &[Vec<Arc<str>>] {
        &self.regions[..self.regions.len().min(Self::REGIONS)]
    }

    /// Another node's candidates from the regions it sent: `seed` and `per_region` are the same on every node.
    pub(crate) fn of(&self, mut regions: Vec<Vec<Arc<str>>>) -> Self {
        regions.truncate(Self::REGIONS);
        regions.iter_mut().for_each(|nodes| nodes.truncate(self.per_region));
        Self::build(self.seed, self.per_region, regions)
    }

    /// Every candidate: the nodes a new replica pulls from.
    pub(crate) fn all(&self) -> impl Iterator<Item = &Arc<str>> {
        self.regions.iter().flatten()
    }

    /// How many replicas a key has.
    #[inline]
    pub(crate) fn per_key(&self) -> usize {
        self.per_key
    }

    /// Writes `id`'s replicas into `out` without heap allocation, returning the count written (at most `REGIONS`).
    pub(crate) fn replicas_into<'a>(&'a self, id: u64, out: &mut [Option<&'a Arc<str>>; Self::REGIONS]) -> usize {
        let want = self.per_key;
        if want == 0 {
            return 0;
        }
        let regions = self.regions();
        let prefix = fnv_prefix(self.seed, id);
        // Fast path: at most 1 replica per region (true whenever there are >= 3 regions or <= 1 per region).
        if self.quotas.iter().all(|&q| q <= 1) {
            let mut len = 0usize;
            for (r, nodes) in regions.iter().enumerate() {
                if self.quotas[r] == 0 {
                    continue;
                }
                let mut iter = nodes.iter();
                let Some(first) = iter.next() else { continue };
                let mut best = first;
                let mut best_score = fnv_score(prefix, first);
                for node in iter {
                    let s = fnv_score(prefix, node);
                    if beats(s, node, best_score, best) {
                        best = node;
                        best_score = s;
                    }
                }
                out[len] = Some(best);
                len += 1;
            }
            return len;
        }
        // General path: 1 or 2 regions contributing up to AT_LEAST (3) replicas each.
        type TopSlot<'b> = [Option<(&'b Arc<str>, u64)>; Candidates::AT_LEAST];
        let mut top: [TopSlot<'a>; Self::REGIONS] = [[None; Self::AT_LEAST]; Self::REGIONS];
        for (r, nodes) in regions.iter().enumerate() {
            let q = self.quotas[r];
            if q == 0 {
                continue;
            }
            let slot = &mut top[r];
            for node in nodes {
                let s = fnv_score(prefix, node);
                let mut cur = Some((node, s));
                for entry in slot.iter_mut().take(q) {
                    let Some((cn, cs)) = cur else { break };
                    match entry {
                        Some((en, es)) => {
                            if beats(cs, cn, *es, en) {
                                cur = Some((*en, *es));
                                *entry = Some((cn, cs));
                            }
                        }
                        None => {
                            *entry = Some((cn, cs));
                            cur = None;
                        }
                    }
                }
            }
        }
        let mut len = 0usize;
        for round in 0..Self::AT_LEAST {
            for slot in top.iter().take(regions.len()) {
                if let Some((node, _)) = slot[round] {
                    out[len] = Some(node);
                    len += 1;
                    if len == want {
                        return len;
                    }
                }
            }
        }
        len
    }

    /// `id`'s replicas: the rendezvous winner among each region's candidates, in the largest regions; with fewer than
    /// three regions, the largest give their second or third.
    #[cfg(test)]
    pub(crate) fn replicas(&self, id: u64) -> Vec<&Arc<str>> {
        let mut buf = [None; Self::REGIONS];
        let n = self.replicas_into(id, &mut buf);
        buf[..n].iter().map(|r| r.expect("filled")).collect()
    }

    /// Whether `node` is one of `id`'s replicas.
    #[inline]
    pub(crate) fn serves(&self, id: u64, node: &str) -> bool {
        let regions = self.regions();
        let mut prefix = None;
        for (r_idx, nodes) in regions.iter().enumerate() {
            let q = self.quotas[r_idx];
            if q == 0 || !nodes.iter().any(|n| &**n == node) {
                continue;
            }
            if q >= nodes.len() {
                return true;
            }
            let p = *prefix.get_or_insert_with(|| fnv_prefix(self.seed, id));
            if serves_region(p, nodes, node, q) {
                return true;
            }
        }
        false
    }

    /// Pre-resolves which regions contain `node`, for repeated `serves` checks in `serve_pull`.
    fn region_mask(&self, node: &str) -> u8 {
        let mut mask = 0u8;
        for (r_idx, nodes) in self.regions().iter().enumerate() {
            if self.quotas[r_idx] > 0 && nodes.iter().any(|n| &**n == node) {
                mask |= 1 << r_idx;
            }
        }
        mask
    }

    #[inline]
    fn serves_masked(&self, id: u64, node: &str, mut mask: u8) -> bool {
        if mask == 0 {
            return false;
        }
        let regions = self.regions();
        let mut prefix = None;
        while mask != 0 {
            let r_idx = mask.trailing_zeros() as usize;
            mask &= mask - 1;
            let q = self.quotas[r_idx];
            let nodes = &regions[r_idx];
            if q >= nodes.len() {
                return true;
            }
            let p = *prefix.get_or_insert_with(|| fnv_prefix(self.seed, id));
            if serves_region(p, nodes, node, q) {
                return true;
            }
        }
        false
    }

    /// Whether `me` replicates keys here that it did not in `old`: it was no candidate there, or a candidate of its
    /// region left, whose keys go to the others. A candidate that joins only takes keys. Where a region gives other
    /// than one replica per key, any change.
    pub(crate) fn gains(&self, old: &Self, me: &str) -> bool {
        let region = |c: &Self| c.regions.iter().position(|nodes| nodes.iter().any(|n| **n == *me));
        let (Some(now), Some(before)) = (region(self), region(old)) else { return region(self).is_some() };
        let one_each = |c: &Self| c.per_key() == c.regions.len();
        if !one_each(self) || !one_each(old) || self.regions.len() != old.regions.len() {
            return self.regions != old.regions;
        }
        old.regions[before].iter().any(|n| !self.regions[now].contains(n))
    }
}

/// The quota nodes a view shows: each one's incarnation, and the candidates replicas are chosen from, reachable or
/// not; and those it shows unreachable, which a pull does not wait for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Members {
    incarnations: BTreeMap<Arc<str>, u128>,
    pub candidates: Candidates,
    unreachable: BTreeSet<Arc<str>>,
}

impl Members {
    /// From `(node, incarnation, region)`. `seed` and `per_region` must be the same on every node.
    pub(crate) fn new<'a>(
        seed: u64,
        per_region: usize,
        members: impl IntoIterator<Item = (&'a str, u128, &'a str)>,
    ) -> Self {
        let members: Vec<_> = members.into_iter().collect();
        let candidates = Candidates::new(seed, per_region, members.iter().map(|(node, _, region)| (*node, *region)));
        let incarnations = members.into_iter().map(|(node, inc, _)| (Arc::from(node), inc)).collect();
        Self { incarnations, candidates, unreachable: BTreeSet::new() }
    }

    pub(crate) fn unreachable<'a>(mut self, nodes: impl IntoIterator<Item = &'a str>) -> Self {
        self.unreachable = nodes.into_iter().map(Arc::from).collect();
        self
    }

    /// The other candidates a pull asks: one the view shows unreachable may never answer, as a dead node static
    /// discovery keeps listing, and holds what its rows hold only for nodes that reached it.
    pub(crate) fn to_pull<'a>(&'a self, me: &'a str) -> impl Iterator<Item = &'a Arc<str>> {
        self.candidates.all().filter(move |c| &***c != me && !self.unreachable.contains(*c))
    }

    pub(crate) fn incarnation(&self, node: &str) -> Option<u128> {
        self.incarnations.get(node).copied()
    }
}

const HEARTBEAT_NS: u64 = HEARTBEAT.as_nanos() as u64;
const REFRESH_NS: u64 = REFRESH.as_nanos() as u64;
const KEEP_NS: u64 = KEEP.as_nanos() as u64;

#[inline]
fn to_ns(d: Duration) -> u64 {
    let s = d.as_secs();
    if s <= 18_446_744_072 {
        s * 1_000_000_000 + d.subsec_nanos() as u64
    } else {
        u64::try_from(d.as_nanos()).unwrap_or(u64::MAX)
    }
}

#[inline]
fn bucket_ns(now_ns: u64, width_ns: u64) -> u64 {
    now_ns / width_ns
}

/// How long ago the current bucket began.
#[inline]
fn phase_ns(now_ns: u64, width_ns: u64) -> Duration {
    Duration::from_nanos(now_ns % width_ns)
}

#[derive(Debug)]
enum Ring {
    Permits,
    Rate32([AtomicU32; BUCKETS]),
    Rate64(Box<([u64; BUCKETS], u64)>),
}

impl Clone for Ring {
    fn clone(&self) -> Self {
        match self {
            Self::Permits => Self::Permits,
            Self::Rate32(ring) => Self::Rate32(std::array::from_fn(|i| AtomicU32::new(ring[i].load(Relaxed)))),
            Self::Rate64(wide) => Self::Rate64(wide.clone()),
        }
    }
}

impl std::hash::Hash for Ring {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        match self {
            Self::Permits => 0u8.hash(state),
            Self::Rate32(ring) => {
                1u8.hash(state);
                for b in ring {
                    b.load(Relaxed).hash(state);
                }
            }
            Self::Rate64(wide) => {
                2u8.hash(state);
                wide.hash(state);
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Hash)]
struct Grant {
    value: u64,
    used: u64,
    epoch: u32,
    link: u16,
}

#[derive(Clone, Debug, Hash)]
enum GrantList {
    Empty,
    One { value: u64, used: u64, epoch: u32, link: u16 },
    Many(Box<[Grant]>),
}

impl GrantList {
    #[inline]
    fn min_value(&self) -> u64 {
        match self {
            Self::Empty => 0,
            Self::One { value, .. } => *value,
            Self::Many(gs) => gs.iter().map(|g| g.value).min().unwrap_or(0),
        }
    }

    #[inline]
    fn set(&mut self, link: usize, epoch: u32, value: u64, used: u64) {
        let link = u16::try_from(link).expect("fewer than 65536 replica links");
        match self {
            Self::Empty => *self = Self::One { value, used, epoch, link },
            Self::One { link: l, epoch: e, value: v, used: u } => {
                if *l == link {
                    (*e, *v, *u) = (epoch, value, used);
                } else {
                    let prev = Grant { value: *v, used: *u, epoch: *e, link: *l };
                    let next = Grant { value, used, epoch, link };
                    *self = Self::Many(Box::new([prev, next]));
                }
            }
            Self::Many(gs) => {
                if let Some(g) = gs.iter_mut().find(|g| g.link == link) {
                    *g = Grant { value, used, epoch, link };
                } else {
                    let mut v = Vec::with_capacity(gs.len() + 1);
                    v.extend_from_slice(gs);
                    v.push(Grant { value, used, epoch, link });
                    *self = Self::Many(v.into_boxed_slice());
                }
            }
        }
    }

    #[inline]
    fn count_matching(&self, mut pred: impl FnMut(usize, u32) -> bool) -> usize {
        match self {
            Self::Empty => 0,
            Self::One { link, epoch, .. } => usize::from(pred(*link as usize, *epoch)),
            Self::Many(gs) => gs.iter().filter(|g| pred(g.link as usize, g.epoch)).count(),
        }
    }

    fn retain(&mut self, mut keep: impl FnMut(usize) -> bool) -> bool {
        match self {
            Self::Empty => false,
            Self::One { link, .. } => {
                if keep(*link as usize) {
                    false
                } else {
                    *self = Self::Empty;
                    true
                }
            }
            Self::Many(gs) => {
                let had = gs.len();
                let mut kept = Vec::with_capacity(had);
                for g in gs.iter() {
                    if keep(g.link as usize) {
                        kept.push(*g);
                    }
                }
                if kept.len() == had {
                    return false;
                }
                *self = match kept.as_slice() {
                    [] => Self::Empty,
                    [g] => Self::One { value: g.value, used: g.used, epoch: g.epoch, link: g.link },
                    _ => Self::Many(kept.into_boxed_slice()),
                };
                true
            }
        }
    }
}

/// What an entry admits against.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Bound {
    /// The smallest fresh grant of the replicas that are not young, and the most usage one of them counts in all.
    Grant { value: u64, used: u64 },
    /// No fresh grant: `ceil(max / quota nodes)`.
    Fallback(u64),
    /// Evicted before, and not admitted on a grant since.
    Refused,
}

/// A node's usage of one limit's key, and the grants it holds for it.
/// Hot atomically-updated fields live in the first 64 bytes; read-mostly metadata follows so concurrent readers share
/// those cache lines cleanly.
#[derive(Debug)]
pub(crate) struct Entry {
    ring: Ring,
    /// For `Permits`: held permits; for `Rate32`: sum of the 8 non-current buckets; for `Rate64`: total saturating sum.
    usage_sum: AtomicU64,
    last_use: AtomicU64,
    dirty: AtomicBool,
    /// The last report carried demand.
    asked: bool,
    /// Evicted before: refused until a majority of its replicas granted, so that eviction cannot hand out the
    /// fallback again and again.
    evicted: bool,
    /// New here, and in the heartbeat `counted` began with: it admits up to the fallback's `a` where its grants are
    /// smaller, while a node that holds the room hands it back (§2.5). Not after an eviction.
    new: AtomicBool,
    /// Newest bucket index for `Ring::Rate32`.
    newest: u32,
    grants: GrantList,
    limit: &'static str,
    max: u64,
    /// A bucket of a rate's ring in ns, zero for permits.
    width_ns: u64,
    /// The usage last reported, and when (ns).
    reported_usage: u64,
    reported_at: u64,
    /// When this heartbeat's count ends (`counted + HEARTBEAT_NS`, in ns).
    counted_until: AtomicU64,
    /// Cost refused in this heartbeat and the one before, and once refused, the most used at once in each: replicas cap
    /// a grant at usage and demand, and one report cycle often sees no refusal of a steady demand.
    demand: Option<Box<[(u64, u64); 2]>>,
}

impl Clone for Entry {
    fn clone(&self) -> Self {
        Self {
            ring: self.ring.clone(),
            usage_sum: AtomicU64::new(self.usage_sum.load(Relaxed)),
            last_use: AtomicU64::new(self.last_use.load(Relaxed)),
            dirty: AtomicBool::new(self.dirty.load(Relaxed)),
            asked: self.asked,
            evicted: self.evicted,
            new: AtomicBool::new(self.new.load(Relaxed)),
            newest: self.newest,
            grants: self.grants.clone(),
            limit: self.limit,
            max: self.max,
            width_ns: self.width_ns,
            reported_usage: self.reported_usage,
            reported_at: self.reported_at,
            counted_until: AtomicU64::new(self.counted_until.load(Relaxed)),
            demand: self.demand.clone(),
        }
    }
}

impl std::hash::Hash for Entry {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.limit.hash(state);
        self.max.hash(state);
        self.width_ns.hash(state);
        self.usage_sum.load(Relaxed).hash(state);
        self.reported_usage.hash(state);
        self.reported_at.hash(state);
        self.counted_until.load(Relaxed).hash(state);
        self.last_use.load(Relaxed).hash(state);
        self.demand.hash(state);
        self.grants.hash(state);
        self.ring.hash(state);
        self.newest.hash(state);
        self.dirty.load(Relaxed).hash(state);
        self.asked.hash(state);
        self.evicted.hash(state);
        self.new.load(Relaxed).hash(state);
    }
}

impl Entry {
    pub(crate) fn new(limit: &Limit, now: Duration, evicted: bool) -> Self {
        let now_ns = to_ns(now);
        let width_ns = to_ns(limit.window / 8);
        let (ring, newest) = if width_ns == 0 {
            (Ring::Permits, 0)
        } else {
            let b = bucket_ns(now_ns, width_ns);
            match u32::try_from(b) {
                Ok(b32) => (Ring::Rate32([const { AtomicU32::new(0) }; BUCKETS]), b32),
                Err(_) => (Ring::Rate64(Box::new(([0; BUCKETS], b))), 0),
            }
        };
        Self {
            ring,
            usage_sum: AtomicU64::new(0),
            last_use: AtomicU64::new(now_ns),
            dirty: AtomicBool::new(true),
            asked: false,
            evicted,
            new: AtomicBool::new(!evicted),
            newest,
            grants: GrantList::Empty,
            limit: limit.name,
            max: limit.max,
            width_ns,
            reported_usage: 0,
            reported_at: now_ns,
            counted_until: AtomicU64::new(now_ns.saturating_add(HEARTBEAT_NS)),
            demand: None,
        }
    }

    #[cfg(test)]
    #[inline]
    pub(crate) fn usage(&mut self, now: Duration) -> u64 {
        self.usage_ns(to_ns(now))
    }

    #[inline]
    fn usage_ns(&mut self, now_ns: u64) -> u64 {
        match &mut self.ring {
            Ring::Permits => *self.usage_sum.get_mut(),
            Ring::Rate32(ring) => {
                let end_ns = (self.newest as u64 + 1).checked_mul(self.width_ns).unwrap_or(0);
                if now_ns < end_ns {
                    let idx = (self.newest as usize) % BUCKETS;
                    return (*self.usage_sum.get_mut()).saturating_add(*ring[idx].get_mut() as u64);
                }
                let b = bucket_ns(now_ns, self.width_ns);
                let cur = self.newest as u64;
                if b > cur {
                    let adv = b - cur;
                    if adv >= BUCKETS as u64 {
                        for slot in ring.iter_mut() {
                            *slot.get_mut() = 0;
                        }
                        *self.usage_sum.get_mut() = 0;
                    } else {
                        for n in cur + 1..=b {
                            *ring[(n % BUCKETS as u64) as usize].get_mut() = 0;
                        }
                        // The new current bucket `b % BUCKETS` was just zeroed, so sum(ring) == base_sum.
                        *self.usage_sum.get_mut() =
                            ring.iter_mut().fold(0u64, |s, units| s.saturating_add(*units.get_mut() as u64));
                    }
                    if let Ok(b32) = u32::try_from(b) {
                        self.newest = b32;
                    } else {
                        let wide = std::array::from_fn(|i| *ring[i].get_mut() as u64);
                        self.ring = Ring::Rate64(Box::new((wide, b)));
                        self.newest = 0;
                    }
                    return *self.usage_sum.get_mut();
                }
                let idx = (self.newest as usize) % BUCKETS;
                (*self.usage_sum.get_mut()).saturating_add(*ring[idx].get_mut() as u64)
            }
            Ring::Rate64(wide) => {
                let (ring, newest) = &mut **wide;
                let end_ns = newest.checked_add(1).and_then(|v| v.checked_mul(self.width_ns)).unwrap_or(0);
                if now_ns < end_ns {
                    return *self.usage_sum.get_mut();
                }
                let b = bucket_ns(now_ns, self.width_ns);
                if b > *newest {
                    let adv = b - *newest;
                    if adv >= BUCKETS as u64 {
                        *ring = [0; BUCKETS];
                        *self.usage_sum.get_mut() = 0;
                    } else {
                        for n in *newest + 1..=b {
                            ring[(n % BUCKETS as u64) as usize] = 0;
                        }
                        *self.usage_sum.get_mut() = ring.iter().fold(0u64, |s, &units| s.saturating_add(units));
                    }
                    *newest = b;
                }
                *self.usage_sum.get_mut()
            }
        }
    }

    /// Optimistic lock-free reservation under a shard read lock for an existing entry admitted on a fresh grant.
    /// Returns `Some((is_permit, new_usage))` on success, or `None` to fall back to the exclusive write path.
    #[inline]
    fn try_reserve_read(
        &self,
        cost: u64,
        links: &[Fresh],
        now_ns: u64,
        nodes: usize,
        quorum: usize,
    ) -> Option<(bool, u64)> {
        if self.evicted || self.demand.is_some() || cost > self.max {
            return None;
        }
        let Bound::Grant { value, .. } = self.bound_ns(links, now_ns, nodes, quorum) else {
            return None;
        };
        match &self.ring {
            Ring::Permits => {
                if cost > u64::MAX / 4096 || value > u64::MAX / 2 || cost > value {
                    return None;
                }
                let limit = value - cost;
                let prev = self.usage_sum.fetch_add(cost, Relaxed);
                if prev > limit {
                    self.usage_sum.fetch_sub(cost, Relaxed);
                    return None;
                }
                Some((true, prev + cost))
            }
            Ring::Rate32(ring) => {
                let end_ns = (self.newest as u64 + 1).checked_mul(self.width_ns).unwrap_or(0);
                if now_ns >= end_ns {
                    return None;
                }
                let base = self.usage_sum.load(Relaxed);
                if base > value {
                    return None;
                }
                let cap = (value - base).min((u32::MAX / 2) as u64) as u32;
                let cost32 = u32::try_from(cost).ok()?;
                if cost32 > u32::MAX / 4096 || cost32 > cap {
                    return None;
                }
                let limit = cap - cost32;
                let bucket = &ring[(self.newest as usize) % BUCKETS];
                let prev = bucket.fetch_add(cost32, Relaxed);
                if prev > limit {
                    bucket.fetch_sub(cost32, Relaxed);
                    return None;
                }
                Some((false, base + (prev + cost32) as u64))
            }
            Ring::Rate64(_) => None,
        }
    }

    #[inline]
    fn rollback_read(&self, cost: u64) {
        match &self.ring {
            Ring::Permits => {
                self.usage_sum.fetch_sub(cost, Relaxed);
            }
            Ring::Rate32(ring) => {
                ring[(self.newest as usize) % BUCKETS].fetch_sub(cost as u32, Relaxed);
            }
            Ring::Rate64(_) => {}
        }
    }

    #[inline]
    fn finish_read(&self, after: u64, now_ns: u64) -> bool {
        if now_ns >= self.counted_until.load(Relaxed) {
            self.counted_until.store(now_ns.saturating_add(HEARTBEAT_NS), Relaxed);
            if self.new.load(Relaxed) {
                self.new.store(false, Relaxed);
            }
        }
        self.touched_read(after, now_ns)
    }

    #[inline]
    fn touched_read(&self, u: u64, now_ns: u64) -> bool {
        if self.last_use.load(Relaxed) < now_ns {
            self.last_use.store(now_ns, Relaxed);
        }
        if !self.dirty.load(Relaxed)
            && (u.abs_diff(self.reported_usage) >= (self.grants.min_value() / 8).max(1)
                || now_ns >= self.reported_at.saturating_add(REFRESH_NS))
        {
            self.dirty.store(true, Relaxed);
            return true;
        }
        false
    }

    /// The smallest fresh grant once `quorum`, a majority of the key's replicas, gave one: any two nodes then share a
    /// replica, whose grants to both count in its budget. A replica that never heard of this node gives none.
    #[inline]
    pub(crate) fn bound(&self, links: &[Fresh], now: Duration, nodes: usize, quorum: usize) -> Bound {
        self.bound_ns(links, to_ns(now), nodes, quorum)
    }

    #[inline]
    fn bound_ns(&self, links: &[Fresh], now_ns: u64, nodes: usize, quorum: usize) -> Bound {
        let need = quorum.max(1);
        match &self.grants {
            GrantList::One { value, used, epoch, link } => {
                if need == 1
                    && let Some(l) = links.get(*link as usize)
                    && l.epoch == *epoch
                    && now_ns < l.until_ns
                {
                    return Bound::Grant { value: *value, used: *used };
                }
            }
            GrantList::Many(gs) => {
                let mut n = 0usize;
                let mut value = u64::MAX;
                let mut used = 0u64;
                for g in gs.iter() {
                    if let Some(l) = links.get(g.link as usize)
                        && l.epoch == g.epoch
                        && now_ns < l.until_ns
                    {
                        n += 1;
                        value = value.min(g.value);
                        used = used.max(g.used);
                    }
                }
                if n >= need {
                    return Bound::Grant { value, used };
                }
            }
            GrantList::Empty => {}
        }
        if self.evicted { Bound::Refused } else { Bound::Fallback(self.max.div_ceil(nodes.max(1) as u64)) }
    }

    /// Whether `cost` more fits `bound`, and whether on the fallback. A refusal is reported as demand.
    #[cfg(test)]
    #[inline]
    pub(crate) fn check(&mut self, cost: u64, bound: Bound, now: Duration) -> Result<bool, Denied> {
        let now_ns = to_ns(now);
        let u = self.usage_ns(now_ns);
        self.check_with_usage(u, cost, bound, now_ns)
    }

    #[inline]
    fn check_with_usage(&mut self, u: u64, cost: u64, bound: Bound, now_ns: u64) -> Result<bool, Denied> {
        if let Bound::Grant { .. } = bound {
            self.evicted = false;
        }
        let (at_limit, value) = match bound {
            Bound::Grant { value, .. } | Bound::Fallback(value)
                if u.saturating_add(cost) <= value && cost <= self.max =>
            {
                return Ok(matches!(bound, Bound::Fallback(_)));
            }
            // Its own usage may be newer than what the replicas counted.
            Bound::Grant { value, used } => (used.max(u).saturating_add(cost) > self.max, value),
            Bound::Fallback(value) => (false, value),
            Bound::Refused => (false, 0),
        };
        self.asking(now_ns);
        if cost > 0 {
            let d = self.demand.get_or_insert_with(|| Box::new([(0, 0); 2]));
            d[0].0 = d[0].0.saturating_add(cost);
        }
        *self.dirty.get_mut() = true;
        *self.last_use.get_mut() = now_ns;
        let limit = self.limit;
        Err(if at_limit || cost > self.max {
            let retry_after = if self.width_ns == 0 {
                HEARTBEAT
            } else {
                Duration::from_nanos(self.width_ns) - phase_ns(now_ns, self.width_ns)
            };
            Denied::Limit { limit, retry_after }
        } else {
            Denied::Share { limit, retry_after: self.drained(u.saturating_add(cost).saturating_sub(value), now_ns) }
        })
    }

    /// `check`, and where it refuses for a share a key new here, the fallback's `a = ceil(max / nodes)` over its
    /// grant: still reported as demand, so that the replicas grant what it admits. `check` refusing has rolled the
    /// heartbeat, so `new` reads as of `now`.
    #[inline]
    pub(crate) fn admit(&mut self, cost: u64, bound: Bound, nodes: usize, now: Duration) -> Result<bool, Denied> {
        let now_ns = to_ns(now);
        let u = self.usage_ns(now_ns);
        self.admit_with_usage(u, cost, bound, nodes, now_ns)
    }

    #[inline]
    fn admit_with_usage(&mut self, u: u64, cost: u64, bound: Bound, nodes: usize, now_ns: u64) -> Result<bool, Denied> {
        match self.check_with_usage(u, cost, bound, now_ns) {
            Err(Denied::Share { .. })
                if *self.new.get_mut() && u.saturating_add(cost) <= self.max.div_ceil(nodes.max(1) as u64) =>
            {
                Ok(true)
            }
            checked => checked,
        }
    }

    /// How long until `units` of a rate's usage leave the window, at most a heartbeat; a heartbeat for permits.
    fn drained(&self, units: u64, now_ns: u64) -> Duration {
        let mut left = 0u64;
        let width = Duration::from_nanos(self.width_ns);
        match &self.ring {
            Ring::Permits => HEARTBEAT,
            Ring::Rate32(ring) => {
                let newest = self.newest as u64;
                for j in 0..BUCKETS as u64 {
                    left = left.saturating_add(ring[((newest + 1 + j) % BUCKETS as u64) as usize].load(Relaxed) as u64);
                    if left >= units {
                        return (width - phase_ns(now_ns, self.width_ns) + width * j as u32).min(HEARTBEAT);
                    }
                }
                HEARTBEAT
            }
            Ring::Rate64(wide) => {
                let (ring, newest) = &**wide;
                for j in 0..BUCKETS as u64 {
                    left = left.saturating_add(ring[((*newest + 1 + j) % BUCKETS as u64) as usize]);
                    if left >= units {
                        return (width - phase_ns(now_ns, self.width_ns) + width * j as u32).min(HEARTBEAT);
                    }
                }
                HEARTBEAT
            }
        }
    }

    /// Returns the permits it added, none for a rate. Once refused, it asks for the most it uses at once while in use:
    /// a row that stops asking is lowered to its usage, which reads 0 for a permit dropped at once.
    #[inline]
    pub(crate) fn add(&mut self, cost: u64, now: Duration) -> u64 {
        let now_ns = to_ns(now);
        let before = self.usage_ns(now_ns);
        self.add_with_usage(before, cost, now_ns)
    }

    #[inline]
    fn add_with_usage(&mut self, before: u64, cost: u64, now_ns: u64) -> u64 {
        let added = match &mut self.ring {
            Ring::Permits => {
                let held = self.usage_sum.get_mut();
                let was = *held;
                *held = was.saturating_add(cost);
                *held - was
            }
            Ring::Rate32(ring) => {
                let idx = (self.newest as usize) % BUCKETS;
                let cur_bucket = ring[idx].get_mut();
                if let Some(new_v) =
                    u32::try_from(cost).ok().and_then(|c| cur_bucket.checked_add(c)).filter(|&v| v <= u32::MAX / 2)
                {
                    *cur_bucket = new_v;
                } else {
                    let mut wide = std::array::from_fn(|i| *ring[i].get_mut() as u64);
                    wide[idx] = wide[idx].saturating_add(cost);
                    let newest = self.newest as u64;
                    *self.usage_sum.get_mut() = wide.iter().fold(0u64, |s, &u| s.saturating_add(u));
                    self.ring = Ring::Rate64(Box::new((wide, newest)));
                    self.newest = 0;
                }
                0
            }
            Ring::Rate64(wide) => {
                let (ring, newest) = &mut **wide;
                let units = &mut ring[(*newest % BUCKETS as u64) as usize];
                *units = units.saturating_add(cost);
                let sum = self.usage_sum.get_mut();
                *sum = sum.saturating_add(cost);
                0
            }
        };
        let after = before.saturating_add(cost);
        if self.asking(now_ns)
            && let Some(d) = &mut self.demand
        {
            d[0].1 = d[0].1.max(after);
        }
        self.touched_with_usage(after, now_ns);
        added
    }

    /// Returns the permits it gave back.
    #[cfg(test)]
    #[inline]
    pub(crate) fn release(&mut self, n: u64, now: Duration) -> u64 {
        self.release_ns(n, to_ns(now))
    }

    #[inline]
    fn release_ns(&mut self, n: u64, now_ns: u64) -> u64 {
        let (released, after) = match self.ring {
            Ring::Permits => {
                let held = self.usage_sum.get_mut();
                let r = n.min(*held);
                *held -= r;
                (r, *held)
            }
            Ring::Rate32(_) | Ring::Rate64(_) => (0, self.usage_ns(now_ns)),
        };
        self.touched_with_usage(after, now_ns);
        released
    }

    /// Whether it was refused, or used since, in this heartbeat or the one before.
    #[inline]
    fn asking(&mut self, now_ns: u64) -> bool {
        let until = *self.counted_until.get_mut();
        if now_ns >= until {
            if let Some(d) = &mut self.demand {
                if now_ns >= until.saturating_add(HEARTBEAT_NS) || d[0] == (0, 0) {
                    self.demand = None;
                } else {
                    **d = [(0, 0), d[0]];
                }
            }
            *self.counted_until.get_mut() = now_ns.saturating_add(HEARTBEAT_NS);
            *self.new.get_mut() = false;
        }
        self.demand.is_some()
    }

    /// Marks the entry for the next report once its usage moved by an eighth of its grant, or it was not reported for
    /// long.
    #[inline]
    fn touched_with_usage(&mut self, u: u64, now_ns: u64) {
        *self.last_use.get_mut() = now_ns;
        let dirty = self.dirty.get_mut();
        if !*dirty
            && (u.abs_diff(self.reported_usage) >= (self.grants.min_value() / 8).max(1)
                || now_ns >= self.reported_at.saturating_add(REFRESH_NS))
        {
            *dirty = true;
        }
    }

    /// Next time (ns) this entry will need reporting even if `dirty` stays false (demand heartbeat or permit refresh),
    /// or `u64::MAX` if none.
    #[inline]
    fn next_report_ns(&mut self) -> u64 {
        let mut due = u64::MAX;
        if self.asked {
            due = due.min(self.reported_at.saturating_add(HEARTBEAT_NS));
        }
        if matches!(self.ring, Ring::Permits) && *self.usage_sum.get_mut() > 0 {
            due = due.min(self.reported_at.saturating_add(REFRESH_NS));
        }
        due
    }

    /// What the next report says of it, if anything changed. Replicas divide by the demand last reported, so an entry
    /// that reported demand is reported again a heartbeat later, until it reports none.
    pub(crate) fn report(&mut self, id: u64, now: Duration) -> Option<Item> {
        let now_ns = to_ns(now);
        let held = matches!(self.ring, Ring::Permits) && *self.usage_sum.get_mut() > 0;
        let due = |every| now_ns >= self.reported_at.saturating_add(every);
        if !*self.dirty.get_mut() && !(self.asked && due(HEARTBEAT_NS)) && !(held && due(REFRESH_NS)) {
            return None;
        }
        let u = self.usage_ns(now_ns);
        let usage = match &mut self.ring {
            Ring::Permits => Reported::Permits(*self.usage_sum.get_mut()),
            Ring::Rate32(ring) => {
                let newest = self.newest as u64;
                Reported::Rate {
                    width: Duration::from_nanos(self.width_ns),
                    phase: phase_ns(now_ns, self.width_ns),
                    buckets: std::array::from_fn(|j| {
                        *ring[((newest + 1 + j as u64) % BUCKETS as u64) as usize].get_mut() as u64
                    }),
                }
            }
            Ring::Rate64(wide) => {
                let (ring, newest) = &**wide;
                Reported::Rate {
                    width: Duration::from_nanos(self.width_ns),
                    phase: phase_ns(now_ns, self.width_ns),
                    buckets: std::array::from_fn(|j| ring[((*newest + 1 + j as u64) % BUCKETS as u64) as usize]),
                }
            }
        };
        self.asking(now_ns);
        let [(r0, p0), (r1, p1)] = self.demand.as_deref().copied().unwrap_or([(0, 0); 2]);
        // What it needs beyond its usage, which the replicas' cap adds back.
        let demand = r0.saturating_add(r1).saturating_add(p0.max(p1).saturating_sub(u));
        let item = Item { id, max: self.max, usage, demand };
        *self.dirty.get_mut() = false;
        (self.asked, self.reported_usage, self.reported_at) = (demand > 0, u, now_ns);
        Some(item)
    }

    pub(crate) fn set_grant(&mut self, link: usize, epoch: u32, value: u64, used: u64) {
        self.grants.set(link, epoch, value, used);
    }
}

/// A node's side of its exchange with one replica node.
#[derive(Clone, Debug, Default, Hash)]
pub(crate) struct Link {
    replica: Arc<str>,
    /// The replica's incarnation as the view shows it: only its grants are taken in.
    incarnation: u128,
    /// Bumped when the replica restarts, or a message comes after the grants lapsed: grants filed under an earlier
    /// epoch count no more.
    epoch: u32,
    seq: u64,
    /// The last reports: each one's seq, when it left, and whether its answer is still to come.
    sent: VecDeque<(u64, Duration, bool)>,
    /// The last grants taken in, the report they answered, and the last answer taken in, which the next report
    /// acknowledges: a push's reply acknowledges the push.
    applied: u64,
    answered: u64,
    took: u64,
    /// The replica may have rows this node did not report: a report's answer did not come within a heartbeat, or the
    /// replica has just pulled the rows of the others, which may have missed one.
    resync: bool,
    until: Duration,
    young: bool,
    /// From the last report answered to its answer.
    rtt: Duration,
}

/// What a check needs of a link: the grants filed under `epoch` count until `until`, which is zero while the replica
/// is young.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(crate) struct Fresh {
    epoch: u32,
    until_ns: u64,
}

pub(crate) fn fresh(links: &[Link]) -> Vec<Fresh> {
    links.iter().map(|l| Fresh { epoch: l.epoch, until_ns: if l.young { 0 } else { to_ns(l.until) } }).collect()
}

impl Link {
    /// The view shows the replica as `incarnation`. Another than before, whether its clock read later or not, starts
    /// over: what its predecessor granted no longer counts, and it has been told of no entry yet.
    pub(crate) fn retarget(&mut self, incarnation: u128) -> bool {
        let moved = incarnation != self.incarnation;
        if moved {
            let (replica, seq, mut sent) =
                (std::mem::take(&mut self.replica), self.seq, std::mem::take(&mut self.sent));
            sent.iter_mut().for_each(|s| s.2 = false);
            *self = Link { replica, incarnation, epoch: self.epoch + 1, seq, sent, resync: true, ..Link::default() };
        }
        moved
    }

    /// Numbers the next report and remembers when it left: its seq, and the last answer taken in, with the incarnation
    /// that gave it.
    pub(crate) fn send(&mut self, now: Duration) -> (u64, u128, u64) {
        self.seq += 1;
        if self.sent.len() == SENT_KEPT {
            let answered = self.answered;
            self.resync |= self.sent.pop_front().is_some_and(|s| s.2 && s.0 < answered);
        }
        self.sent.push_back((self.seq, now, true));
        (self.seq, self.incarnation, self.took)
    }

    /// A report whose answer did not come within a heartbeat, while a later one's did, is lost, as the driver gives up
    /// on it then: the replica may lack what it carried. One whose answer came after a later one's is not: the replica
    /// had it, and the grants of that answer go again until acknowledged (spec/quotas.md §6). Nor is one to a replica
    /// that answers nothing, until it answers again: everything reported again meanwhile would reach no one.
    fn lose(&mut self, now: Duration) {
        let answered = self.answered;
        for s in self.sent.iter_mut().filter(|s| s.2 && s.0 < answered && now >= s.1 + HEARTBEAT) {
            (s.2, self.resync) = (false, true);
        }
    }

    /// The epoch to file `grants` under, or `None` when they are old news or from another incarnation. An `answer`
    /// from this link's incarnation closes its report, taken in or not; one from another leaves it to be lost.
    /// Where the grants taken in before lapsed, they count no more: the replica may have freed them, and a message that
    /// leaves an entry out would otherwise make its old grant count again (spec/quotas.md §2.3). Their entries are
    /// reported again.
    pub(crate) fn accept(&mut self, grants: &Grants, answer: bool, now: Duration) -> Option<u32> {
        let ours = grants.incarnation == self.incarnation;
        if let Some(s) = self.sent.iter_mut().find(|s| answer && ours && s.0 == grants.answers) {
            s.2 = false;
        }
        let ok = ours && grants.gseq > self.applied;
        if ok && self.applied > 0 && now >= self.until {
            (self.epoch, self.resync) = (self.epoch + 1, true);
        }
        ok.then_some(self.epoch)
    }

    /// Once the entries took `grants` in: they hold until `hold` after the report they answer left, not after they
    /// arrived, since the replica frees them a lease after it last heard from this node. Grants a replica pushed
    /// answer the last report it had.
    pub(crate) fn commit(&mut self, grants: &Grants, answer: bool, hold: Duration, now: Duration) {
        self.resync |= self.young && !grants.young;
        let sent = self.sent.iter().find(|s| s.0 == grants.answers).map(|s| s.1);
        // A push answers a report it did not come back for, so only an answer times a round trip.
        if answer && grants.answers > self.answered {
            self.rtt = sent.map_or(self.rtt, |at| now.saturating_sub(at));
        }
        (self.applied, self.answered) = (grants.gseq, grants.answers);
        if answer {
            self.took = grants.gseq;
        }
        self.until = sent.map_or(Duration::ZERO, |at| at + hold);
        self.young = grants.young;
    }
}

/// Keys evicted lately, as bits in two generations: the older is cleared once the newer has taken its share. A lookup,
/// made for every new entry, takes no lock; an insert takes one. They meet on an id only under its shard's lock.
struct Evicted {
    bits: Box<[AtomicU64]>,
    /// The generation inserts go to, and how many it took.
    current: Mutex<(usize, usize)>,
}

impl Evicted {
    const WORDS: usize = EVICTED_BITS / 64;

    fn new() -> Self {
        Self { bits: (0..2 * Self::WORDS).map(|_| AtomicU64::new(0)).collect(), current: Mutex::new((0, 0)) }
    }

    fn at(id: u64) -> (usize, u64) {
        let bit = id as usize % EVICTED_BITS;
        (bit / 64, 1 << (bit % 64))
    }

    fn insert(&self, id: u64) {
        let (current, set) = &mut *self.current.lock();
        if *set == EVICTED_BITS / 16 {
            *current ^= 1;
            self.bits[*current * Self::WORDS..][..Self::WORDS].iter().for_each(|w| w.store(0, Relaxed));
            *set = 0;
        }
        let (word, mask) = Self::at(id);
        self.bits[*current * Self::WORDS + word].fetch_or(mask, Relaxed);
        *set += 1;
    }

    fn contains(&self, id: u64) -> bool {
        let (word, mask) = Self::at(id);
        (self.bits[word].load(Relaxed) | self.bits[Self::WORDS + word].load(Relaxed)) & mask != 0
    }
}

const SLAB_SHIFT: usize = 6;
const SLAB_CHUNK: usize = 1 << SLAB_SHIFT;
const SLAB_MASK: usize = SLAB_CHUNK - 1;

/// Dense chunked entry table: `index` maps `id -> slot` (16 B/entry hash table instead of 160 B/entry), while
/// `(id, Entry)` pairs live densely in 64-entry chunks with minimal capacity slack and serve directly as the sweep
/// order with no separate `order: Vec<u64>`.
#[derive(Default)]
struct Entries {
    index: HashMap<u64, u32, IdHash>,
    chunks: Vec<Vec<(u64, Entry)>>,
    len: usize,
    /// High-water power-of-two capacity so sweeps spread evenly over `SWEEP_EVERY`.
    peak_cap: usize,
}

impl Entries {
    #[inline]
    fn len(&self) -> usize {
        self.len
    }

    #[inline]
    fn peak_cap(&self) -> usize {
        self.peak_cap
    }

    #[inline]
    fn contains_key(&self, id: &u64) -> bool {
        self.index.contains_key(id)
    }

    #[inline]
    fn get(&self, id: &u64) -> Option<&Entry> {
        let &slot = self.index.get(id)?;
        let idx = slot as usize;
        Some(&self.chunks[idx >> SLAB_SHIFT][idx & SLAB_MASK].1)
    }

    #[inline]
    fn get_mut(&mut self, id: &u64) -> Option<&mut Entry> {
        let &slot = self.index.get(id)?;
        let idx = slot as usize;
        Some(&mut self.chunks[idx >> SLAB_SHIFT][idx & SLAB_MASK].1)
    }

    #[inline]
    fn get_or_insert_with(&mut self, id: u64, make: impl FnOnce() -> Entry) -> (&mut Entry, bool) {
        if let Some(&slot) = self.index.get(&id) {
            let idx = slot as usize;
            return (&mut self.chunks[idx >> SLAB_SHIFT][idx & SLAB_MASK].1, false);
        }
        let slot = self.len;
        let ci = slot >> SLAB_SHIFT;
        let oi = slot & SLAB_MASK;
        if ci == self.chunks.len() {
            self.chunks.push(Vec::with_capacity(SLAB_CHUNK));
        }
        self.chunks[ci].push((id, make()));
        self.index.insert(id, slot as u32);
        self.len += 1;
        if self.len > self.peak_cap {
            self.peak_cap = self.len.next_power_of_two().max(4);
        }
        (&mut self.chunks[ci][oi].1, true)
    }

    #[inline]
    fn slot_mut(&mut self, slot: usize) -> &mut (u64, Entry) {
        &mut self.chunks[slot >> SLAB_SHIFT][slot & SLAB_MASK]
    }

    #[inline]
    fn swap_slots(&mut self, a: usize, b: usize) {
        if a == b {
            return;
        }
        let (ca, oa) = (a >> SLAB_SHIFT, a & SLAB_MASK);
        let (cb, ob) = (b >> SLAB_SHIFT, b & SLAB_MASK);
        if ca == cb {
            self.chunks[ca].swap(oa, ob);
        } else {
            let (lo, hi, lo_o, hi_o) = if ca < cb { (ca, cb, oa, ob) } else { (cb, ca, ob, oa) };
            let (left, right) = self.chunks.split_at_mut(hi);
            std::mem::swap(&mut left[lo][lo_o], &mut right[0][hi_o]);
        }
        let id_a = self.chunks[ca][oa].0;
        let id_b = self.chunks[cb][ob].0;
        self.index.insert(id_a, a as u32);
        self.index.insert(id_b, b as u32);
    }

    #[inline]
    fn swap_remove_slot(&mut self, slot: usize) -> u64 {
        let last = self.len - 1;
        if slot != last {
            self.swap_slots(slot, last);
        }
        let lc = last >> SLAB_SHIFT;
        let (removed_id, _) = self.chunks[lc].pop().expect("non-empty last chunk");
        if self.chunks[lc].is_empty() && lc + 1 == self.chunks.len() {
            self.chunks.pop();
        }
        self.index.remove(&removed_id);
        self.len -= 1;
        removed_id
    }

    /// Removes `id` while keeping every unswept entry (`>= *swept`) at or above `*swept`.
    fn remove_for_evict(&mut self, id: u64, swept: &mut usize) {
        let Some(&slot) = self.index.get(&id) else { return };
        let slot = slot as usize;
        if slot < *swept {
            *swept -= 1;
            self.swap_slots(slot, *swept);
            self.swap_remove_slot(*swept);
        } else {
            self.swap_remove_slot(slot);
        }
    }

    #[inline]
    fn iter_mut(&mut self) -> impl Iterator<Item = &mut (u64, Entry)> {
        self.chunks.iter_mut().flat_map(|c| c.iter_mut())
    }

    #[inline]
    fn values_mut(&mut self) -> impl Iterator<Item = &mut Entry> {
        self.chunks.iter_mut().flat_map(|c| c.iter_mut().map(|(_, e)| e))
    }
}

/// A shard's entries, and a copy of each link's `Fresh`, so that a check reads the links under its shard's lock alone:
/// with one lock over the links read by every check, 24 threads made fewer checks than 4.
#[derive(Default)]
struct Shard {
    entries: Entries,
    links: Vec<Fresh>,
    /// How far into `entries` the sweep is.
    swept: usize,
}

type Guards<'a> = Vec<(usize, StripedWriteGuard<'a>)>;

/// A node's usage and grants, per limit and key. Aligned off the line of the `Arc` counts it lives under, which each
/// `Permit` writes twice while every call reads the shards through `Table`: sharing it cost a quarter to a third of
/// acquire-and-drop on 4 and 12 threads (benchmarks.md, build-1).
#[repr(align(128))]
pub(crate) struct Table {
    seed: u64,
    hold: Duration,
    per_shard: usize,
    /// Quota nodes in this node's view, for the fallback.
    nodes: AtomicUsize,
    /// Replicas per key: a grant counts once a majority of them gave one.
    key_replicas: AtomicUsize,
    shards: StripedShards,
    /// Permits currently held across all keys, striped per thread so concurrent acquire/drop never contend on one line.
    permits: Box<[PaddedAtomicI64; STRIPES]>,
    /// Written under this lock, which `publish` holds while it copies them into the shards.
    links: RwLock<Vec<Link>>,
    applying: Mutex<()>,
    evicted: Evicted,
    /// Units admitted with no fresh grant of a majority (§2.5).
    pub fallback: AtomicU64,
    pub denied_limit: AtomicU64,
    pub denied_share: AtomicU64,
    /// The shard the last report that ran out of room stopped in: the next starts there, so that none waits behind
    /// the others for long.
    cursor: AtomicUsize,
    /// When the next report cycle is due, and the slowest round trip of the last answers, in ns: what a refusal for a
    /// share waits for.
    next_round: AtomicU64,
    rtt: AtomicU64,
}

impl Table {
    /// `seed` must be the same on every node, as the ids travel. A grant holds `hold` after the report it answers left.
    pub(crate) fn new(seed: u64, hold: Duration, capacity: usize) -> Self {
        Self {
            seed,
            hold,
            per_shard: capacity.div_ceil(SHARDS).max(1),
            nodes: AtomicUsize::new(1),
            key_replicas: AtomicUsize::new(3),
            shards: StripedShards::default(),
            permits: Box::new(std::array::from_fn(|_| PaddedAtomicI64(AtomicI64::new(0)))),
            links: RwLock::default(),
            applying: Mutex::new(()),
            evicted: Evicted::new(),
            fallback: AtomicU64::new(0),
            denied_limit: AtomicU64::new(0),
            denied_share: AtomicU64::new(0),
            cursor: AtomicUsize::new(0),
            next_round: AtomicU64::new(0),
            rtt: AtomicU64::new(0),
        }
    }

    #[inline]
    fn add_permits(&self, delta: i64) {
        self.permits[thread_stripe()].0.fetch_add(delta, Relaxed);
    }

    /// A report cycle ran at `now`.
    pub(crate) fn reported(&self, now: Duration) {
        self.next_round.store(to_ns(now.saturating_add(REPORT_EVERY)), Relaxed);
    }

    /// When a refusal for a share expects the room: the next report carries its demand, the replica pushes a lower to
    /// a node that holds the room, which acknowledges it in its reply, and pushes the raise. A round trip each, about.
    fn handback(&self, now: Duration) -> Duration {
        let next = Duration::from_nanos(self.next_round.load(Relaxed));
        let until = if next > now { next - now } else { REPORT_EVERY };
        until + 3 * Duration::from_nanos(self.rtt.load(Relaxed))
    }

    pub(crate) fn set_nodes(&self, nodes: usize) {
        self.nodes.store(nodes, Relaxed);
    }

    pub(crate) fn set_key_replicas(&self, replicas: usize) {
        self.key_replicas.store(replicas, Relaxed);
    }

    pub(crate) fn id(&self, limit: &Limit, key: &[u8]) -> u64 {
        entry_id(self.seed, limit, key)
    }

    fn shard(id: u64) -> usize {
        (id >> 58) as usize
    }

    /// Locks the shards of `ids`, each once, in index order, so that two calls never wait on each other in a cycle.
    fn lock(&self, ids: &[(u64, &Limit, u64)]) -> Guards<'_> {
        let mut set = ids.iter().fold(0u64, |set, (id, _, _)| set | 1 << Self::shard(*id));
        let mut guards = Vec::with_capacity(set.count_ones() as usize);
        while set != 0 {
            let s = set.trailing_zeros() as usize;
            guards.push((s, self.shards.write(s)));
            set &= set - 1;
        }
        guards
    }

    #[inline]
    fn shard_entry<'a>(
        &self,
        shard: &'a mut Shard,
        id: u64,
        limit: &Limit,
        now: Duration,
    ) -> (&'a mut Entry, &'a [Fresh]) {
        if shard.entries.len() >= self.per_shard && !shard.entries.contains_key(&id) {
            self.evict(shard, now);
        }
        let Shard { entries, links, .. } = shard;
        let (entry, made) = entries.get_or_insert_with(id, || Entry::new(limit, now, self.evicted.contains(id)));
        if made {
            self.shards.mark_dirty(Self::shard(id));
        }
        entry.max = limit.max;
        (entry, links)
    }

    /// `id`'s entry, made if new, and its shard's copy of the links.
    fn entry<'a>(
        &self,
        guards: &'a mut Guards<'_>,
        id: u64,
        limit: &Limit,
        now: Duration,
    ) -> (&'a mut Entry, &'a [Fresh]) {
        let shard = &mut *guards.iter_mut().find(|(s, _)| *s == Self::shard(id)).expect("locked by the caller").1;
        self.shard_entry(shard, id, limit, now)
    }

    /// Drops the least recently used eighth of a full shard, but for entries in use: permits held, or units in the
    /// window, which a replica would otherwise forget with them.
    fn evict(&self, shard: &mut Shard, now: Duration) {
        let now_ns = to_ns(now);
        let Shard { entries, swept, .. } = shard;
        let mut idle: Vec<(u64, u64)> = entries
            .iter_mut()
            .filter_map(|(id, e)| (e.usage_ns(now_ns) == 0).then_some((*e.last_use.get_mut(), *id)))
            .collect();
        let n = (entries.len() / 8).max(1).min(idle.len());
        if n == 0 {
            return;
        }
        idle.select_nth_unstable(n - 1);
        for &(_, id) in &idle[..n] {
            entries.remove_for_evict(id, swept);
            self.evicted.insert(id);
        }
    }

    /// Each limit's id and cost, a limit named twice counted once with both costs.
    fn ids<'a, L: Borrow<Limit>>(&self, key: &[u8], costs: &'a [(L, u64)]) -> Vec<(u64, &'a Limit, u64)> {
        let mut ids: Vec<_> = costs.iter().map(|(l, cost)| (self.id(l.borrow(), key), l.borrow(), *cost)).collect();
        ids.sort_unstable_by_key(|(id, _, _)| *id);
        ids.dedup_by(|b, a| (a.0 == b.0).then(|| a.2 = a.2.saturating_add(b.2)).is_some());
        ids
    }

    fn quorum(&self) -> usize {
        self.key_replicas.load(Relaxed) / 2 + 1
    }

    /// `limit`'s key as `take` would find it now, and the bound it would check against: the simulation's oracle asks.
    #[cfg(test)]
    fn peek(&self, key: &[u8], limit: &Limit, now: Duration) -> (Entry, Bound) {
        let id = self.id(limit, key);
        self.shards.read_with(Self::shard(id), |shard| {
            let mut entry =
                shard.entries.get(&id).cloned().unwrap_or_else(|| Entry::new(limit, now, self.evicted.contains(id)));
            entry.max = limit.max;
            let bound = entry.bound(&shard.links, now, self.nodes.load(Relaxed), self.quorum());
            (entry, bound)
        })
    }

    #[cfg(test)]
    pub(crate) fn bound(&self, key: &[u8], limit: &Limit, now: Duration) -> Bound {
        self.peek(key, limit, now).1
    }

    /// Whether `take` would admit `cost` of `limit`'s key now on the fallback or the floor of a key new here, `None`
    /// where it would refuse it.
    #[cfg(test)]
    pub(crate) fn falls(&self, key: &[u8], limit: &Limit, cost: u64, now: Duration) -> Option<bool> {
        let (mut entry, bound) = self.peek(key, limit, now);
        entry.admit(cost, bound, self.nodes.load(Relaxed), now).ok()
    }

    /// Takes a single permit and returns its entry id, computing the hash once.
    #[inline]
    pub(crate) fn acquire_one(&self, key: &[u8], limit: &Limit, now: Duration) -> Result<u64, Denied> {
        let id = self.id(limit, key);
        self.take_one(id, limit, 1, now)?;
        Ok(id)
    }

    #[inline]
    fn take_one(&self, id: u64, limit: &Limit, cost: u64, now: Duration) -> Result<(), Denied> {
        let now_ns = to_ns(now);
        let s = Self::shard(id);
        let fast = self.shards.read_with(s, |shard| {
            // Read under the shard lock, as `Node::configure` updates them before publishing new links.
            let (nodes, quorum) = (self.nodes.load(Relaxed), self.quorum());
            if let Some(entry) = shard.entries.get(&id)
                && entry.max == limit.max
                && let Some((is_permit, after)) = entry.try_reserve_read(cost, &shard.links, now_ns, nodes, quorum)
            {
                if is_permit && cost != 0 {
                    self.add_permits(cost as i64);
                    if after == cost {
                        self.shards.mark_dirty(s);
                    }
                }
                if entry.finish_read(after, now_ns) {
                    self.shards.mark_dirty(s);
                }
                true
            } else {
                false
            }
        });
        if fast {
            return Ok(());
        }
        let outcome = {
            let mut shard = self.shards.write(s);
            let (nodes, quorum) = (self.nodes.load(Relaxed), self.quorum());
            let (entry, links) = self.shard_entry(&mut shard, id, limit, now);
            let bound = entry.bound_ns(links, now_ns, nodes, quorum);
            let u = entry.usage_ns(now_ns);
            match entry.admit_with_usage(u, cost, bound, nodes, now_ns) {
                Ok(fell) => {
                    let added = entry.add_with_usage(u, cost, now_ns);
                    let dirty_now = *entry.dirty.get_mut() || added != 0;
                    if added != 0 {
                        self.add_permits(added as i64);
                    }
                    if dirty_now {
                        self.shards.mark_dirty(s);
                    }
                    Ok(fell)
                }
                Err(d) => {
                    if *entry.dirty.get_mut() {
                        self.shards.mark_dirty(s);
                    }
                    Err(d)
                }
            }
        };
        match outcome {
            Ok(fell) => {
                if fell && cost > 0 {
                    self.fallback.fetch_add(cost, Relaxed);
                }
                Ok(())
            }
            Err(mut d) => {
                if let Denied::Share { retry_after, .. } = &mut d {
                    *retry_after = (*retry_after).min(self.handback(now));
                }
                match d {
                    Denied::Limit { .. } => self.denied_limit.fetch_add(1, Relaxed),
                    Denied::Share { .. } => self.denied_share.fetch_add(1, Relaxed),
                };
                Err(d)
            }
        }
    }

    #[inline]
    fn take_two(&self, key: &[u8], l0: &Limit, c0: u64, l1: &Limit, c1: u64, now: Duration) -> Result<(), Denied> {
        let (mut id0, mut l0, mut c0) = (self.id(l0, key), l0, c0);
        let (mut id1, mut l1, mut c1) = (self.id(l1, key), l1, c1);
        if id0 == id1 {
            return self.take_one(id0, l0, c0.saturating_add(c1), now);
        }
        if id0 > id1 {
            std::mem::swap(&mut id0, &mut id1);
            std::mem::swap(&mut l0, &mut l1);
            std::mem::swap(&mut c0, &mut c1);
        }
        let now_ns = to_ns(now);
        let (s0, s1) = (Self::shard(id0), Self::shard(id1));
        // Read-locked optimistic fast path for two existing entries on fresh grants.
        let fast = if s0 != s1 {
            self.shards.read_with(s0, |g0| {
                self.shards.read_with(s1, |g1| {
                    let (nodes, quorum) = (self.nodes.load(Relaxed), self.quorum());
                    if let (Some(e0), Some(e1)) = (g0.entries.get(&id0), g1.entries.get(&id1))
                        && e0.max == l0.max
                        && e1.max == l1.max
                        && let Some((p0, a0)) = e0.try_reserve_read(c0, &g0.links, now_ns, nodes, quorum)
                    {
                        if let Some((p1, a1)) = e1.try_reserve_read(c1, &g1.links, now_ns, nodes, quorum) {
                            let added = (if p0 { c0 } else { 0 }) + (if p1 { c1 } else { 0 });
                            if added != 0 {
                                self.add_permits(added as i64);
                            }
                            if e0.finish_read(a0, now_ns) || (p0 && c0 != 0 && a0 == c0) {
                                self.shards.mark_dirty(s0);
                            }
                            if e1.finish_read(a1, now_ns) || (p1 && c1 != 0 && a1 == c1) {
                                self.shards.mark_dirty(s1);
                            }
                            return true;
                        }
                        e0.rollback_read(c0);
                    }
                    false
                })
            })
        } else {
            self.shards.read_with(s0, |g| {
                let (nodes, quorum) = (self.nodes.load(Relaxed), self.quorum());
                if let (Some(e0), Some(e1)) = (g.entries.get(&id0), g.entries.get(&id1))
                    && e0.max == l0.max
                    && e1.max == l1.max
                    && let Some((p0, a0)) = e0.try_reserve_read(c0, &g.links, now_ns, nodes, quorum)
                {
                    if let Some((p1, a1)) = e1.try_reserve_read(c1, &g.links, now_ns, nodes, quorum) {
                        let added = (if p0 { c0 } else { 0 }) + (if p1 { c1 } else { 0 });
                        if added != 0 {
                            self.add_permits(added as i64);
                        }
                        let d0 = e0.finish_read(a0, now_ns) || (p0 && c0 != 0 && a0 == c0);
                        let d1 = e1.finish_read(a1, now_ns) || (p1 && c1 != 0 && a1 == c1);
                        if d0 || d1 {
                            self.shards.mark_dirty(s0);
                        }
                        return true;
                    }
                    e0.rollback_read(c0);
                }
                false
            })
        };
        if fast {
            return Ok(());
        }

        let outcome: Result<u64, (Denied, Option<Denied>)> = if s0 != s1 {
            let mut g0 = self.shards.write(s0);
            let mut g1 = self.shards.write(s1);
            let (nodes, quorum) = (self.nodes.load(Relaxed), self.quorum());
            let (e0, links0) = self.shard_entry(&mut g0, id0, l0, now);
            let (e1, links1) = self.shard_entry(&mut g1, id1, l1, now);
            let b0 = e0.bound_ns(links0, now_ns, nodes, quorum);
            let u0 = e0.usage_ns(now_ns);
            let r0 = e0.admit_with_usage(u0, c0, b0, nodes, now_ns);
            let b1 = e1.bound_ns(links1, now_ns, nodes, quorum);
            let u1 = e1.usage_ns(now_ns);
            let r1 = e1.admit_with_usage(u1, c1, b1, nodes, now_ns);
            let res = match (r0, r1) {
                (Ok(f0), Ok(f1)) => {
                    let a0 = e0.add_with_usage(u0, c0, now_ns);
                    let a1 = e1.add_with_usage(u1, c1, now_ns);
                    let added = a0 + a1;
                    if added != 0 {
                        self.add_permits(added as i64);
                    }
                    Ok(f0 as u64 * c0 + f1 as u64 * c1)
                }
                (Err(d0), Ok(_)) => Err((d0, None)),
                (Ok(_), Err(d1)) => Err((d1, None)),
                (Err(d0), Err(d1)) => Err((d0, Some(d1))),
            };
            self.shards.mark_dirty(s0);
            self.shards.mark_dirty(s1);
            res
        } else {
            let mut g = self.shards.write(s0);
            let (nodes, quorum) = (self.nodes.load(Relaxed), self.quorum());
            let (r0, u0) = {
                let (e0, links) = self.shard_entry(&mut g, id0, l0, now);
                let b0 = e0.bound_ns(links, now_ns, nodes, quorum);
                let u0 = e0.usage_ns(now_ns);
                (e0.admit_with_usage(u0, c0, b0, nodes, now_ns), u0)
            };
            let (r1, u1) = {
                let (e1, links) = self.shard_entry(&mut g, id1, l1, now);
                let b1 = e1.bound_ns(links, now_ns, nodes, quorum);
                let u1 = e1.usage_ns(now_ns);
                (e1.admit_with_usage(u1, c1, b1, nodes, now_ns), u1)
            };
            let res = match (r0, r1) {
                (Ok(f0), Ok(f1)) => {
                    let (e0, _) = self.shard_entry(&mut g, id0, l0, now);
                    let a0 = e0.add_with_usage(u0, c0, now_ns);
                    let (e1, _) = self.shard_entry(&mut g, id1, l1, now);
                    let a1 = e1.add_with_usage(u1, c1, now_ns);
                    let added = a0 + a1;
                    if added != 0 {
                        self.add_permits(added as i64);
                    }
                    Ok(f0 as u64 * c0 + f1 as u64 * c1)
                }
                (Err(d0), Ok(_)) => Err((d0, None)),
                (Ok(_), Err(d1)) => Err((d1, None)),
                (Err(d0), Err(d1)) => Err((d0, Some(d1))),
            };
            self.shards.mark_dirty(s0);
            res
        };
        match outcome {
            Ok(fallback) => {
                if fallback > 0 {
                    self.fallback.fetch_add(fallback, Relaxed);
                }
                Ok(())
            }
            Err((mut d0, d1)) => {
                if let Denied::Share { retry_after, .. } = &mut d0 {
                    *retry_after = (*retry_after).min(self.handback(now));
                }
                let d = match d1 {
                    Some(mut d1) => {
                        if let Denied::Share { retry_after, .. } = &mut d1 {
                            *retry_after = (*retry_after).min(self.handback(now));
                        }
                        d0.worse(d1)
                    }
                    None => d0,
                };
                match d {
                    Denied::Limit { .. } => self.denied_limit.fetch_add(1, Relaxed),
                    Denied::Share { .. } => self.denied_share.fetch_add(1, Relaxed),
                };
                Err(d)
            }
        }
    }

    /// Takes every cost or none, each against its own limit.
    #[inline]
    pub(crate) fn take<L: Borrow<Limit>>(&self, key: &[u8], costs: &[(L, u64)], now: Duration) -> Result<(), Denied> {
        match costs {
            [] => Ok(()),
            [(l, cost)] => self.take_one(self.id(l.borrow(), key), l.borrow(), *cost, now),
            [(l0, c0), (l1, c1)] => self.take_two(key, l0.borrow(), *c0, l1.borrow(), *c1, now),
            _ => self.take_many(key, costs, now),
        }
    }

    fn take_many<L: Borrow<Limit>>(&self, key: &[u8], costs: &[(L, u64)], now: Duration) -> Result<(), Denied> {
        let ids = self.ids(key, costs);
        let mut guards = self.lock(&ids);
        let (nodes, quorum) = (self.nodes.load(Relaxed), self.quorum());
        let (mut denied, mut fallback) = (None::<Denied>, 0);
        for &(id, limit, cost) in &ids {
            let (entry, links) = self.entry(&mut guards, id, limit, now);
            let bound = entry.bound(links, now, nodes, quorum);
            match entry.admit(cost, bound, nodes, now) {
                Ok(fell) => fallback += fell as u64 * cost,
                Err(mut d) => {
                    if let Denied::Share { retry_after, .. } = &mut d {
                        *retry_after = (*retry_after).min(self.handback(now));
                    }
                    denied = Some(denied.map_or(d, |was| was.worse(d)));
                }
            }
        }
        if let Some(denied) = denied {
            for &(s, _) in &guards {
                self.shards.mark_dirty(s);
            }
            match denied {
                Denied::Limit { .. } => self.denied_limit.fetch_add(1, Relaxed),
                Denied::Share { .. } => self.denied_share.fetch_add(1, Relaxed),
            };
            return Err(denied);
        }
        if fallback > 0 {
            self.fallback.fetch_add(fallback, Relaxed);
        }
        self.add(&mut guards, &ids, now);
        Ok(())
    }

    /// Adds costs known only afterwards. Never refuses.
    #[inline]
    pub(crate) fn charge<L: Borrow<Limit>>(&self, key: &[u8], costs: &[(L, u64)], now: Duration) {
        match costs {
            [] => {}
            [(l, cost)] => {
                let limit = l.borrow();
                let id = self.id(limit, key);
                let s = Self::shard(id);
                let mut shard = self.shards.write(s);
                let (entry, _) = self.shard_entry(&mut shard, id, limit, now);
                let added = entry.add(*cost, now);
                if added != 0 {
                    self.add_permits(added as i64);
                }
                self.shards.mark_dirty(s);
            }
            _ => {
                let ids = self.ids(key, costs);
                let mut guards = self.lock(&ids);
                self.add(&mut guards, &ids, now);
            }
        }
    }

    /// Ids hash the name alone, so a rate named like a permit limit adds to that entry's permits.
    #[inline]
    fn add(&self, guards: &mut Guards<'_>, ids: &[(u64, &Limit, u64)], now: Duration) {
        for &(id, limit, cost) in ids {
            let (entry, _) = self.entry(guards, id, limit, now);
            let added = entry.add(cost, now);
            if added != 0 {
                self.add_permits(added as i64);
            }
        }
        for &(s, _) in guards.iter() {
            self.shards.mark_dirty(s);
        }
    }

    /// Gives back one permit owned by a dropped `Permit`.
    #[inline]
    pub(crate) fn release_one_permit(&self, id: u64, now: Duration) {
        let now_ns = to_ns(now);
        let s = Self::shard(id);
        let done = self.shards.read_with(s, |shard| {
            if let Some(entry) = shard.entries.get(&id)
                && matches!(entry.ring, Ring::Permits)
            {
                let prev = entry.usage_sum.fetch_sub(1, Relaxed);
                debug_assert!(prev >= 1, "Permit::drop must match an acquired permit");
                self.add_permits(-1);
                if entry.touched_read(prev - 1, now_ns) {
                    self.shards.mark_dirty(s);
                }
                true
            } else {
                false
            }
        });
        if !done {
            self.release(id, 1, now);
        }
    }

    /// Gives back `n` permits of entry `id`.
    pub(crate) fn release(&self, id: u64, n: u64, now: Duration) {
        let now_ns = to_ns(now);
        let s = Self::shard(id);
        let done = self.shards.read_with(s, |shard| {
            if let Some(entry) = shard.entries.get(&id)
                && matches!(entry.ring, Ring::Permits)
            {
                let mut cur = entry.usage_sum.load(Relaxed);
                let released = loop {
                    let r = n.min(cur);
                    if r == 0 {
                        break 0;
                    }
                    match entry.usage_sum.compare_exchange_weak(cur, cur - r, Relaxed, Relaxed) {
                        Ok(_) => break r,
                        Err(actual) => cur = actual,
                    }
                };
                if released != 0 {
                    self.add_permits(-(released as i64));
                }
                if entry.touched_read(cur - released, now_ns) {
                    self.shards.mark_dirty(s);
                }
                true
            } else {
                false
            }
        });
        if done {
            return;
        }
        let mut shard = self.shards.write(s);
        if let Some(entry) = shard.entries.get_mut(&id) {
            let r = entry.release_ns(n, now_ns);
            if r != 0 {
                self.add_permits(-(r as i64));
            }
            if *entry.dirty.get_mut() {
                self.shards.mark_dirty(s);
            }
        }
    }

    /// Points each link at the incarnation of its replica `incarnation` gives, where it gives one.
    pub(crate) fn relink(&self, incarnation: impl Fn(&str) -> Option<u128>) {
        let mut links = self.links.write();
        let mut moved = false;
        for link in links.iter_mut() {
            if let Some(shown) = incarnation(&link.replica) {
                moved |= link.retarget(shown);
            }
        }
        if moved {
            self.publish(&links);
        }
    }

    /// Copies each link's `Fresh` into every shard. Called with the links locked to write, so that copies land in order.
    fn publish(&self, links: &[Link]) {
        let fresh = fresh(links);
        for s in 0..SHARDS {
            self.shards.write(s).links.clone_from(&fresh);
        }
    }

    /// Whether every shard's copy of the links reads as they do: a link it has no copy of yet counts no grant.
    #[cfg(test)]
    pub(crate) fn copies_agree(&self) -> bool {
        let fresh = fresh(&self.links.read());
        (0..SHARDS).all(|s| {
            self.shards.read_with(s, |sh| {
                let copies = &sh.links;
                copies.len() <= fresh.len()
                    && fresh.iter().enumerate().all(|(i, f)| copies.get(i).map_or(f.until_ns == 0, |c| c == f))
            })
        })
    }

    /// Every replica node this node reported to.
    pub(crate) fn replicas(&self) -> Vec<Arc<str>> {
        self.links.read().iter().map(|l| l.replica.clone()).collect()
    }

    /// The link to a replica node, made on first use, for the incarnation the view shows.
    pub(crate) fn link(&self, replica: &str, incarnation: u128) -> usize {
        let mut links = self.links.write();
        let i = links.iter().position(|l| *l.replica == *replica).unwrap_or_else(|| {
            links.push(Link { replica: replica.into(), ..Link::default() });
            links.len() - 1
        });
        // A new link needs no copy: a shard without one counts none of its grants, and grants come with `apply`.
        if links[i].retarget(incarnation) {
            self.publish(&links);
        }
        i
    }

    /// Numbers a report to a replica node: its seq, and the last grants taken in from there with the incarnation that
    /// gave them.
    pub(crate) fn send(&self, link: usize, now: Duration) -> (u64, u128, u64) {
        self.links.write()[link].send(now)
    }

    /// What changed since the last report, by id: at most `MAX_ITEMS`, the rest staying for the next. A link that
    /// wants a resync, or lost a report, has every entry reported again that it granted, or that lacks a replica's
    /// grant: the replica may have answered young, or lost the report that carried it.
    pub(crate) fn dirty(&self, now: Duration) -> Vec<Item> {
        let now_ns = to_ns(now);
        let mut items = Vec::new();
        let (stale, epochs): (Vec<bool>, Vec<u32>) = self
            .links
            .write()
            .iter_mut()
            .map(|l| {
                l.lose(now);
                (std::mem::take(&mut l.resync), l.epoch)
            })
            .unzip();
        if stale.contains(&true) {
            let replicas = self.key_replicas.load(Relaxed);
            let kept = |link: usize, epoch: u32| stale.get(link) == Some(&false) && epochs.get(link) == Some(&epoch);
            for s in 0..SHARDS {
                let mut shard = self.shards.write(s);
                let mut any = false;
                for e in shard.entries.values_mut() {
                    if e.grants.count_matching(kept) < replicas {
                        *e.dirty.get_mut() = true;
                        any = true;
                    }
                }
                if any {
                    self.shards.mark_dirty(s);
                }
            }
        }
        let start = self.cursor.load(Relaxed);
        for s in (start..SHARDS).chain(0..start) {
            if self.shards.is_clean(s, now_ns) {
                continue;
            }
            let mut shard = self.shards.write(s);
            let mut next_due = u64::MAX;
            let mut hit_cap = false;
            for (id, e) in shard.entries.iter_mut() {
                if let Some(item) = e.report(*id, now) {
                    items.push(item);
                    if items.len() == MAX_ITEMS {
                        hit_cap = true;
                        break;
                    }
                }
                let due = e.next_report_ns();
                if due < next_due {
                    next_due = due;
                }
            }
            if hit_cap {
                self.shards.mark_dirty(s);
                self.cursor.store(s, Relaxed);
                break;
            }
            self.shards.set_clean(s, next_due);
        }
        items.sort_unstable_by_key(|i| i.id);
        items
    }

    /// Takes in a replica node's answer, the grants for keys it `replicates` in this node's view. The entries take
    /// the grants before the link acknowledges them or dates them, so that no report acknowledges a lower an entry has
    /// not taken; a link retargeted meanwhile acknowledges nothing of its predecessor's.
    pub(crate) fn apply(&self, link: usize, grants: &Grants, replicates: impl Fn(u64) -> bool, now: Duration) {
        self.take_in(link, grants, true, replicates, now);
    }

    fn take_in(&self, link: usize, grants: &Grants, answer: bool, replicates: impl Fn(u64) -> bool, now: Duration) {
        let _one = self.applying.lock();
        let epoch = self.links.write().get_mut(link).and_then(|l| l.accept(grants, answer, now));
        let Some(epoch) = epoch else { return };
        // Grants are typically sorted by `id`, so consecutive entries fall in the same shard; batch writes per run.
        let mut cur: Option<(usize, StripedWriteGuard<'_>)> = None;
        for &(id, value, used) in grants.entries.iter().filter(|e| replicates(e.0)) {
            let s = Self::shard(id);
            let guard = match &mut cur {
                Some((cs, g)) if *cs == s => g,
                slot => {
                    *slot = None;
                    &mut slot.insert((s, self.shards.write(s))).1
                }
            };
            if let Some(entry) = guard.entries.get_mut(&id) {
                entry.set_grant(link, epoch, value, used);
            }
        }
        drop(cur);
        let mut links = self.links.write();
        if links[link].epoch == epoch {
            links[link].commit(grants, answer, self.hold, now);
            // A push most often answers a report whose answer came: the copies would not change.
            let fresh = fresh(&links[link..=link])[0];
            let unchanged = self.shards.read_with(0, |s| s.links.get(link) == Some(&fresh));
            if !unchanged {
                self.publish(&links);
            }
            let rtt = links.iter().map(|l| l.rtt).max().unwrap_or_default();
            self.rtt.store(to_ns(rtt), Relaxed);
        }
    }

    /// Takes in grants the replica node `replica` pushed, as `apply` does, where they answer one of the last two
    /// reports sent there, and returns what its reply acknowledges: the replica's incarnation this node's view shows
    /// and the push. A replica that missed the later reports, as one that does not hear this node, plans from a row
    /// that ages, and would push a lower that this node's usage does not call for. Acknowledged only where this node
    /// took the push in, it answers the last report, and none of its entries changed since: the replica then knows the
    /// usage the lowers leave, as from a report. Usage taken on the old grant and not reported yet would otherwise not
    /// count, and the room it holds went to another node.
    pub(crate) fn pushed(
        &self,
        replica: &str,
        grants: &Grants,
        replicates: impl Fn(u64) -> bool,
        now: Duration,
    ) -> Option<(u128, u64)> {
        let (link, seq) =
            self.links.read().iter().enumerate().find(|(_, l)| *l.replica == *replica).map(|(i, l)| (i, l.seq))?;
        if seq <= grants.answers + 1 {
            self.take_in(link, grants, false, replicates, now);
        }
        let (applied, incarnation) = self.links.read().get(link).map(|l| (l.applied, l.incarnation))?;
        let dirty = |id: u64| {
            self.shards.read_with(Self::shard(id), |s| s.entries.get(&id).is_some_and(|e| e.dirty.load(Relaxed)))
        };
        if seq != grants.answers || applied != grants.gseq || grants.entries.iter().any(|e| dirty(e.0)) {
            return None;
        }
        Some((incarnation, grants.gseq))
    }

    /// Once the view changed: drops the grants of links that no longer replicate their key, which would otherwise
    /// count towards its majority, and reports the entry to its replicas now, which may never have heard of it.
    pub(crate) fn forget(&self, replicates: impl Fn(u64, &str) -> bool) {
        let replicas = self.replicas();
        for s in 0..SHARDS {
            let mut shard = self.shards.write(s);
            let mut any = false;
            for (id, entry) in shard.entries.iter_mut() {
                if entry.grants.retain(|link| replicates(*id, &replicas[link])) {
                    *entry.dirty.get_mut() = true;
                    any = true;
                }
            }
            if any {
                self.shards.mark_dirty(s);
            }
        }
    }

    /// Takes each shard's sweep `into`'s share of `SWEEP_EVERY` of the way through its entries, dropping those unused
    /// for `KEEP` but for those in use: permits held, or units in the window. `SWEEP_EVERY` ends the sweep and the next
    /// starts from the front. The share is of the shard's high-water capacity, which only grows, so that a sweep spreads
    /// over the whole of `SWEEP_EVERY`: a share of `per_shard` did a shard far below it in the first part, in the report
    /// ticks there, and at 10⁷ keys the replicas held a third of the rows. The shards take turns a slice at a time, so
    /// that a check waiting on a shard goes before its next slice.
    pub(crate) fn sweep(&self, into: Duration, now: Duration) {
        let now_ns = to_ns(now);
        let end = into >= SWEEP_EVERY;
        let mut sweeping = u64::MAX;
        while sweeping != 0 {
            let mut turn = sweeping;
            while turn != 0 {
                let s = turn.trailing_zeros() as usize;
                turn &= turn - 1;
                let mut shard = self.shards.write(s);
                let Shard { entries, swept, .. } = &mut *shard;
                let due = if end {
                    usize::MAX
                } else {
                    (entries.peak_cap() as u128 * into.as_nanos() / SWEEP_EVERY.as_nanos()) as usize
                };
                let to = due.min(entries.len());
                for _ in 0..SLICE.min(to.saturating_sub(*swept)) {
                    let (_, e) = entries.slot_mut(*swept);
                    if now_ns >= (*e.last_use.get_mut()).saturating_add(KEEP_NS) && e.usage_ns(now_ns) == 0 {
                        entries.swap_remove_slot(*swept);
                    } else {
                        *swept += 1;
                    }
                }
                if *swept >= due.min(entries.len()) {
                    sweeping &= !(1 << s);
                    if end {
                        *swept = 0;
                    }
                }
            }
        }
    }

    pub(crate) fn len(&self) -> usize {
        (0..SHARDS).map(|s| self.shards.read_with(s, |sh| sh.entries.len())).sum()
    }

    /// Permits held, of every key.
    pub(crate) fn permits(&self) -> u64 {
        self.permits.iter().map(|s| s.0.load(Relaxed)).sum::<i64>().max(0) as u64
    }
}

/// A report's usage of an entry.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Reported {
    Permits(u64),
    /// The buckets oldest first, the newest begun `phase` ago.
    Rate {
        width: Duration,
        phase: Duration,
        buckets: [u64; BUCKETS],
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct Item {
    pub id: u64,
    pub max: u64,
    pub usage: Reported,
    pub demand: u64,
}

/// What a node tells a replica node: the entries that changed, and the last answer it took in from there, `acked`, from
/// the replica's incarnation `replica`. A restarted replica's numbering starts over, so an acknowledgement of its
/// predecessor's grants acknowledges none of its own.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct Report {
    pub incarnation: u128,
    pub seq: u64,
    pub replica: u128,
    pub acked: u64,
    pub items: Vec<Item>,
}

/// A replica's answer to a report, or a push: `(id, grant, usage it counts in all)` for grants the node has not
/// acknowledged, as `Replica::grants` picks them. The usage tells a refusal at the limit from one for want of a grant.
/// `young` says to take none of them into account yet.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct Grants {
    pub incarnation: u128,
    pub answers: u64,
    pub gseq: u64,
    pub young: bool,
    pub entries: Vec<(u64, u64, u64)>,
}

const ROW_KEEP_NS: u64 = ROW_KEEP.as_nanos() as u64;
const SILENT_NS: u64 = SILENT.as_nanos() as u64;
const REPORT_EVERY_NS: u64 = REPORT_EVERY.as_nanos() as u64;
const WALK_EVERY_NS: u64 = WALK_EVERY.as_nanos() as u64;
const ROW_PULLED_NONE: u64 = u64::MAX;

/// Interned peer handle inside a [`Replica`]. `DEPARTED_ID` (`0`) is reserved for departed processes `("", 0)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct PeerId(u32);

const DEPARTED_ID: PeerId = PeerId(0);

/// Compact 16-byte per-row usage stored inside a [`Replica`]: permits, empty rate, or a single <= `u32::MAX` rate drop
/// live inline with zero heap allocation; 2 or 3 drops use exact-size fixed boxes.
#[derive(Clone, Debug)]
enum RowUsed {
    Permits(u64),
    RateEmpty,
    RateOne32(u64, u32),
    RateTwo(Box<[(u64, u64); 2]>),
    RateThree(Box<[(u64, u64); 3]>),
    #[expect(clippy::box_collection, reason = "keeps RowUsed at 16 bytes for the rare 4+ drop case")]
    RateMore(Box<Vec<(u64, u64)>>),
}

const _: () = assert!(std::mem::size_of::<RowUsed>() == 16);

impl std::hash::Hash for RowUsed {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        match self {
            Self::Permits(h) => {
                0u8.hash(state);
                h.hash(state);
            }
            Self::RateEmpty => {
                1u8.hash(state);
                0usize.hash(state);
            }
            Self::RateOne32(at, u) => {
                1u8.hash(state);
                1usize.hash(state);
                (*at, *u as u64).hash(state);
            }
            Self::RateTwo(b) => {
                1u8.hash(state);
                b.as_slice().hash(state);
            }
            Self::RateThree(b) => {
                1u8.hash(state);
                b.as_slice().hash(state);
            }
            Self::RateMore(v) => {
                1u8.hash(state);
                v.as_slice().hash(state);
            }
        }
    }
}

impl RowUsed {
    #[inline]
    fn from_slice(drops: &[(u64, u64)]) -> Self {
        match drops {
            [] => Self::RateEmpty,
            [(at, u)] => match u32::try_from(*u) {
                Ok(u32_val) => Self::RateOne32(*at, u32_val),
                Err(_) => Self::RateMore(Box::new(vec![(*at, *u)])),
            },
            [a, b] => Self::RateTwo(Box::new([*a, *b])),
            [a, b, c] => Self::RateThree(Box::new([*a, *b, *c])),
            _ => Self::RateMore(Box::new(drops.to_vec())),
        }
    }

    #[inline]
    fn of(reported: &Reported, now_ns: u64) -> Self {
        match reported {
            Reported::Permits(held) => Self::Permits(*held),
            // The node's clock started the bucket `phase` before it sent; this one reads later, so it counts longer.
            Reported::Rate { width, phase, buckets } => {
                let width_ns = to_ns(*width);
                let phase_ns = to_ns(*phase);
                let mut tmp = [(0u64, 0u64); BUCKETS];
                let mut len = 0usize;
                for (j, &units) in buckets.iter().enumerate() {
                    if units > 0 {
                        let at_ns =
                            now_ns.saturating_add((width_ns.saturating_mul(j as u64 + 1)).saturating_sub(phase_ns));
                        tmp[len] = (at_ns, units);
                        len += 1;
                    }
                }
                Self::from_slice(&tmp[..len])
            }
        }
    }

    /// Rewrites `self` from `reported`, reusing any existing heap allocation when the drop count matches.
    #[inline]
    fn update_from(&mut self, reported: &Reported, now_ns: u64) {
        match reported {
            Reported::Permits(held) => *self = Self::Permits(*held),
            Reported::Rate { width, phase, buckets } => {
                let width_ns = to_ns(*width);
                let phase_ns = to_ns(*phase);
                let mut tmp = [(0u64, 0u64); BUCKETS];
                let mut len = 0usize;
                for (j, &units) in buckets.iter().enumerate() {
                    if units > 0 {
                        let at_ns =
                            now_ns.saturating_add((width_ns.saturating_mul(j as u64 + 1)).saturating_sub(phase_ns));
                        tmp[len] = (at_ns, units);
                        len += 1;
                    }
                }
                let drops = &tmp[..len];
                match (self, drops) {
                    (Self::RateTwo(b), [d0, d1]) => {
                        b[0] = *d0;
                        b[1] = *d1;
                    }
                    (Self::RateThree(b), [d0, d1, d2]) => {
                        b[0] = *d0;
                        b[1] = *d1;
                        b[2] = *d2;
                    }
                    (Self::RateMore(v), ds) if ds.len() >= 4 || (ds.len() == 1 && ds[0].1 > u32::MAX as u64) => {
                        v.clear();
                        v.extend_from_slice(ds);
                    }
                    (slot, ds) => *slot = Self::from_slice(ds),
                }
            }
        }
    }

    #[inline]
    fn rate_drop_bounds(&self) -> Option<(u64, u64)> {
        match self {
            Self::Permits(_) | Self::RateEmpty => None,
            Self::RateOne32(at, _) => Some((*at, *at)),
            Self::RateTwo(b) => Some((b[0].0.min(b[1].0), b[0].0.max(b[1].0))),
            Self::RateThree(b) => Some((b[0].0.min(b[1].0).min(b[2].0), b[0].0.max(b[1].0).max(b[2].0))),
            Self::RateMore(v) => {
                let mut iter = v.iter();
                let &(first, _) = iter.next()?;
                let (mut lo, mut hi) = (first, first);
                for &(at, _) in iter {
                    if at < lo {
                        lo = at;
                    }
                    if at > hi {
                        hi = at;
                    }
                }
                Some((lo, hi))
            }
        }
    }

    #[inline]
    fn at(&self, now_ns: u64) -> u64 {
        match self {
            Self::Permits(held) => *held,
            Self::RateEmpty => 0,
            Self::RateOne32(at, u) => {
                if *at > now_ns {
                    *u as u64
                } else {
                    0
                }
            }
            Self::RateTwo(b) => {
                let s0 = if b[0].0 > now_ns { b[0].1 } else { 0 };
                let s1 = if b[1].0 > now_ns { b[1].1 } else { 0 };
                s0.saturating_add(s1)
            }
            Self::RateThree(b) => {
                let s0 = if b[0].0 > now_ns { b[0].1 } else { 0 };
                let s1 = if b[1].0 > now_ns { b[1].1 } else { 0 };
                let s2 = if b[2].0 > now_ns { b[2].1 } else { 0 };
                s0.saturating_add(s1).saturating_add(s2)
            }
            Self::RateMore(drops) => {
                drops.iter().filter(|(at, _)| *at > now_ns).fold(0, |sum, (_, u)| sum.saturating_add(*u))
            }
        }
    }

    #[inline]
    fn retain_after(&mut self, now_ns: u64) {
        match self {
            Self::Permits(_) | Self::RateEmpty => {}
            Self::RateOne32(at, _) => {
                if *at <= now_ns {
                    *self = Self::RateEmpty;
                }
            }
            Self::RateTwo(b) => {
                let k0 = b[0].0 > now_ns;
                let k1 = b[1].0 > now_ns;
                match (k0, k1) {
                    (true, true) => {}
                    (false, false) => *self = Self::RateEmpty,
                    (true, false) => *self = Self::from_slice(&[b[0]]),
                    (false, true) => *self = Self::from_slice(&[b[1]]),
                }
            }
            Self::RateThree(b) => {
                let mut kept = [(0u64, 0u64); 3];
                let mut len = 0usize;
                for &d in b.iter() {
                    if d.0 > now_ns {
                        kept[len] = d;
                        len += 1;
                    }
                }
                if len < 3 {
                    *self = Self::from_slice(&kept[..len]);
                }
            }
            Self::RateMore(drops) => {
                let before = drops.len();
                drops.retain(|(at, _)| *at > now_ns);
                if drops.len() < before && drops.len() <= 3 {
                    let mut tmp = [(0u64, 0u64); 3];
                    let len = drops.len();
                    tmp[..len].copy_from_slice(&drops[..len]);
                    *self = Self::from_slice(&tmp[..len]);
                }
            }
        }
    }

    fn to_pulled(&self, now_ns: u64) -> Used {
        let mut one = [(0u64, 0u64); 1];
        match self.rate_slice(&mut one) {
            None => match self {
                Self::Permits(held) => Used::Permits(*held),
                _ => unreachable!(),
            },
            Some(drops) => Used::Rate(
                drops
                    .iter()
                    .filter(|(at, _)| *at > now_ns)
                    .map(|(at, u)| (Duration::from_nanos(*at - now_ns), *u))
                    .collect(),
            ),
        }
    }

    fn from_pulled(used: &Used, now_ns: u64) -> Self {
        match used {
            Used::Permits(held) => Self::Permits(*held),
            Used::Rate(drops) => {
                let mut stack = [(0u64, 0u64); BUCKETS];
                if drops.len() <= BUCKETS {
                    let mut len = 0usize;
                    for &(at, u) in drops {
                        let d_ns = to_ns(at);
                        if d_ns > 0 {
                            stack[len] = (now_ns.saturating_add(d_ns), u);
                            len += 1;
                        }
                    }
                    Self::from_slice(&stack[..len])
                } else {
                    let mut kept = Vec::with_capacity(drops.len());
                    for &(at, u) in drops {
                        let d_ns = to_ns(at);
                        if d_ns > 0 {
                            kept.push((now_ns.saturating_add(d_ns), u));
                        }
                    }
                    Self::from_slice(&kept)
                }
            }
        }
    }

    fn rate_slice<'a>(&'a self, one_buf: &'a mut [(u64, u64); 1]) -> Option<&'a [(u64, u64)]> {
        match self {
            Self::Permits(_) => None,
            Self::RateEmpty => Some(&[]),
            Self::RateOne32(at, u) => {
                one_buf[0] = (*at, *u as u64);
                Some(&one_buf[..])
            }
            Self::RateTwo(b) => Some(b.as_slice()),
            Self::RateThree(b) => Some(b.as_slice()),
            Self::RateMore(v) => Some(v.as_slice()),
        }
    }

    #[cfg(test)]
    fn rate_drops_len(&self) -> usize {
        match self {
            Self::Permits(_) => panic!("expected rate drops"),
            Self::RateEmpty => 0,
            Self::RateOne32(_, _) => 1,
            Self::RateTwo(_) => 2,
            Self::RateThree(_) => 3,
            Self::RateMore(v) => v.len(),
        }
    }
}

/// Usage as a replica hands it over the wire: permits held, or a rate's units with when they leave the window.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Used {
    Permits(u64),
    Rate(Vec<(Duration, u64)>),
}

/// A row as one replica hands it to another: rate drop times count from when the page was made, and the most the
/// node may hold on that replica's grants.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct Pulled {
    pub id: u64,
    pub max: u64,
    pub width: Duration,
    pub node: Arc<str>,
    pub incarnation: u128,
    pub used: Used,
    pub demand: u64,
    pub held: u64,
}

/// A process of a node: its id and incarnation.
pub(crate) type Peer = (Arc<str>, u128);

/// Grants a message carries besides those its report named: at most this many set since the last message to the node,
/// and, in an answer, at most this many more it has not acknowledged, so that the work a message makes is bounded
/// however far the node fell behind (spec/quotas.md §2.3).
pub(crate) const RESEND: usize = 256;
/// Grants messages to a node whose entries a replica keeps until the node acknowledges one: the oldest go first, and
/// their entries wait for the next time they are sent.
const UNACKED: usize = 16;

type PeerSlots = Vec<Option<(Peer, PeerState)>>;

#[inline]
fn cmp_peer_id(slots: &[Option<(Peer, PeerState)>], a: PeerId, b: PeerId) -> std::cmp::Ordering {
    if a == b {
        return std::cmp::Ordering::Equal;
    }
    if a == DEPARTED_ID {
        return std::cmp::Ordering::Less;
    }
    if b == DEPARTED_ID {
        return std::cmp::Ordering::Greater;
    }
    let pa = &slots[a.0 as usize].as_ref().expect("live peer").0;
    let pb = &slots[b.0 as usize].as_ref().expect("live peer").0;
    pa.cmp(pb)
}

/// A replica's side of its exchange with one process of a node.
#[derive(Clone, Debug)]
struct PeerState {
    seq: u64,
    heard: u64,
    row_count: usize,
    /// Entries whose grant the node has not acknowledged, and those of them set since the last message to it.
    /// `pending` is lazily sorted and deduplicated; `fresh` is a min-heap for O(log N) push and smallest-id pop.
    /// Membership is tracked on each `Row`'s `in_pending`/`in_fresh` flags and `pending_gen`.
    pending: Vec<u64>,
    pending_count: usize,
    pending_sorted: bool,
    pending_gen: u16,
    fresh: BinaryHeap<Reverse<u64>>,
    fresh_count: usize,
    /// Where the next answer's walk of `pending` starts.
    cursor: u64,
    /// The last grants messages to it, each with the entries it carried, until the node acknowledges it.
    sent: VecDeque<(u64, Vec<u64>)>,
    /// Its grants are to be pushed: a lower that frees room another node asks for, or a raise it asks for. When the
    /// last push left.
    push: bool,
    pushed: u64,
}

impl PeerState {
    fn new(now_ns: u64) -> Self {
        Self {
            seq: 0,
            heard: now_ns,
            row_count: 0,
            pending: Vec::new(),
            pending_count: 0,
            pending_sorted: true,
            pending_gen: 1,
            fresh: BinaryHeap::new(),
            fresh_count: 0,
            cursor: 0,
            sent: VecDeque::new(),
            push: false,
            pushed: 0,
        }
    }

    #[inline]
    fn push_pending(&mut self, id: u64) {
        if self.pending_sorted && self.pending.last().is_some_and(|&last| last >= id) {
            self.pending_sorted = false;
        }
        self.pending.push(id);
    }

    #[inline]
    fn clear_pending(&mut self, pid: PeerId, keys: &mut BTreeMap<u64, Key>) {
        if self.pending.capacity() > MAX_ITEMS {
            self.pending = Vec::new();
        } else {
            self.pending.clear();
        }
        self.pending_sorted = true;
        self.pending_gen = self.pending_gen.wrapping_add(1);
        if self.pending_gen == 0 {
            self.pending_gen = 1;
            for key in keys.values_mut() {
                if let Some(row) = key.row_mut(pid) {
                    row.pending_gen = 0;
                }
            }
        }
    }

    #[inline]
    fn clear_fresh(&mut self) {
        if self.fresh.capacity() > MAX_ITEMS {
            self.fresh = BinaryHeap::new();
        } else {
            self.fresh.clear();
        }
    }

    #[inline]
    fn mark_pending(&mut self, row: &mut Row, id: u64) -> bool {
        if !row.in_pending() {
            row.flags |= ROW_PENDING;
            self.pending_count += 1;
            if row.pending_gen != self.pending_gen {
                row.pending_gen = self.pending_gen;
                self.push_pending(id);
            }
            true
        } else {
            false
        }
    }

    /// `id`'s grant changed: the next message to the node carries it.
    #[inline]
    fn mark_fresh(&mut self, row: &mut Row, id: u64) {
        self.mark_pending(row, id);
        if !row.in_fresh() {
            row.flags |= ROW_FRESH;
            self.fresh_count += 1;
            self.fresh.push(Reverse(id));
        }
    }

    /// Ends the holds of the grants that message `acked`, which the node took in, carried; the last message sent being
    /// `last`. Only those: a message that left a grant out does not show that the node has it, and one taken in does
    /// not show that the node took in those before it. Returns the keys whose hold fell.
    fn settle(
        &mut self,
        pid: PeerId,
        keys: &mut BTreeMap<u64, Key>,
        old_held: &mut BTreeMap<(u64, PeerId), u64>,
        acked: u64,
        last: u64,
        gseq_base: u64,
    ) -> Vec<u64> {
        let mut fell = Vec::new();
        let Some(at) = self.sent.iter().position(|(gseq, _)| *gseq == acked) else { return fell };
        let (_, carried) = self.sent.remove(at).expect("found above");
        let acked_rel = acked.saturating_sub(gseq_base) as u32;
        let last_rel = last.saturating_sub(gseq_base) as u32;
        for id in carried {
            let Some(row) = keys.get_mut(&id).and_then(|k| k.row_mut(pid)) else {
                continue;
            };
            if !row.in_pending() || row.has_pulled() {
                continue;
            }
            let was = row.held(id, old_held);
            if row.changed <= acked_rel {
                row.held1 = row.grant;
                if row.has_old_held() {
                    row.flags &= !ROW_OLD_HELD;
                    old_held.remove(&(id, pid));
                }
                row.mark = last_rel;
                row.flags &= !ROW_PENDING;
                self.pending_count -= 1;
                if row.in_fresh() {
                    row.flags &= !ROW_FRESH;
                    self.fresh_count -= 1;
                }
            } else if acked_rel > row.mark {
                let prev = row.held1;
                row.held1 = row.grant;
                if prev > 0 {
                    row.flags |= ROW_OLD_HELD;
                    old_held.insert((id, pid), prev);
                } else if row.has_old_held() {
                    row.flags &= !ROW_OLD_HELD;
                    old_held.remove(&(id, pid));
                }
                row.mark = last_rel;
            }
            if row.held(id, old_held) < was {
                fell.push(id);
            }
        }
        if self.pending_count == 0 && !self.pending.is_empty() {
            self.clear_pending(pid, keys);
        }
        if self.fresh_count == 0 && !self.fresh.is_empty() {
            self.clear_fresh();
        }
        fell
    }

    /// Heard from within a lease: its grants still count.
    #[inline]
    fn live(&self, lease_ns: u64, now_ns: u64) -> bool {
        now_ns < self.heard.saturating_add(lease_ns)
    }
}

const ROW_PENDING: u8 = 1 << 0;
const ROW_FRESH: u8 = 1 << 1;
const ROW_PULLED: u8 = 1 << 2;
const ROW_OLD_HELD: u8 = 1 << 3;

/// Compact 64-byte (one cache line) per-peer quota row. The rarely non-zero older hold generation and pulled hold
/// timestamp live in side maps on [`Replica`] keyed by `(id, peer)` and are only consulted when their flag bits are
/// set.
#[derive(Clone, Debug)]
struct Row {
    used: RowUsed,
    demand: u64,
    /// The grant last sent.
    grant: u64,
    /// The newer generation of the most the node may hold; the older generation lives in `Replica::old_held` when
    /// `ROW_OLD_HELD` is set.
    held1: u64,
    reported: u64,
    /// The last grants message when the generations last moved (offset from `Replica::gseq_base`).
    mark: u32,
    /// The first grants message from which on every one to the node carries the grant as it is (offset from
    /// `Replica::gseq_base`).
    changed: u32,
    peer: PeerId,
    pending_gen: u16,
    flags: u8,
}

const _: () = assert!(std::mem::size_of::<Row>() == 64);

impl Row {
    #[inline]
    fn new(peer: PeerId, used: RowUsed, demand: u64, now_ns: u64) -> Self {
        Self { used, demand, grant: 0, held1: 0, reported: now_ns, mark: 0, changed: 0, peer, pending_gen: 0, flags: 0 }
    }

    #[inline]
    fn in_pending(&self) -> bool {
        (self.flags & ROW_PENDING) != 0
    }

    #[inline]
    fn in_fresh(&self) -> bool {
        (self.flags & ROW_FRESH) != 0
    }

    #[inline]
    fn has_pulled(&self) -> bool {
        (self.flags & ROW_PULLED) != 0
    }

    #[inline]
    fn has_old_held(&self) -> bool {
        (self.flags & ROW_OLD_HELD) != 0
    }

    #[inline]
    fn held(&self, id: u64, old_held: &BTreeMap<(u64, PeerId), u64>) -> u64 {
        if self.has_old_held() {
            self.held1.max(old_held.get(&(id, self.peer)).copied().unwrap_or(0))
        } else {
            self.held1
        }
    }
}

#[derive(Clone, Debug)]
struct KeyFixed<const N: usize> {
    max: u64,
    width_ns: u64,
    rows: [Row; N],
}

#[derive(Clone, Debug)]
struct KeyMany {
    max: u64,
    width_ns: u64,
    rows: Box<[Row]>,
}

/// Compact 16-byte handle stored in `Replica::keys`: 1–4 rows share one contiguous allocation with `max` and
/// `width_ns`, keeping the B-tree nodes compact and avoiding separate row-slice allocations.
#[derive(Clone, Debug, Default)]
enum Key {
    #[default]
    Empty,
    One(Box<KeyFixed<1>>),
    Two(Box<KeyFixed<2>>),
    Three(Box<KeyFixed<3>>),
    Four(Box<KeyFixed<4>>),
    Many(Box<KeyMany>),
}

const _: () = assert!(std::mem::size_of::<Key>() == 16);

impl Key {
    #[inline]
    fn one(max: u64, width_ns: u64, row: Row) -> Self {
        Self::One(Box::new(KeyFixed { max, width_ns, rows: [row] }))
    }

    #[inline]
    fn empty_with(max: u64, width_ns: u64) -> Self {
        Self::Many(Box::new(KeyMany { max, width_ns, rows: Box::default() }))
    }

    #[inline]
    fn from_vec(max: u64, width_ns: u64, mut v: Vec<Row>) -> Self {
        match v.len() {
            0 => Self::empty_with(max, width_ns),
            1 => {
                let a = v.pop().expect("len 1");
                Self::One(Box::new(KeyFixed { max, width_ns, rows: [a] }))
            }
            2 => {
                let b = v.pop().expect("2");
                let a = v.pop().expect("1");
                Self::Two(Box::new(KeyFixed { max, width_ns, rows: [a, b] }))
            }
            3 => {
                let c = v.pop().expect("3");
                let b = v.pop().expect("2");
                let a = v.pop().expect("1");
                Self::Three(Box::new(KeyFixed { max, width_ns, rows: [a, b, c] }))
            }
            4 => {
                let d = v.pop().expect("4");
                let c = v.pop().expect("3");
                let b = v.pop().expect("2");
                let a = v.pop().expect("1");
                Self::Four(Box::new(KeyFixed { max, width_ns, rows: [a, b, c, d] }))
            }
            _ => Self::Many(Box::new(KeyMany { max, width_ns, rows: v.into_boxed_slice() })),
        }
    }

    #[inline]
    fn max(&self) -> u64 {
        match self {
            Self::Empty => 0,
            Self::One(k) => k.max,
            Self::Two(k) => k.max,
            Self::Three(k) => k.max,
            Self::Four(k) => k.max,
            Self::Many(k) => k.max,
        }
    }

    #[inline]
    fn set_max(&mut self, max: u64) {
        match self {
            Self::Empty => {}
            Self::One(k) => k.max = max,
            Self::Two(k) => k.max = max,
            Self::Three(k) => k.max = max,
            Self::Four(k) => k.max = max,
            Self::Many(k) => k.max = max,
        }
    }

    #[inline]
    fn width_ns(&self) -> u64 {
        match self {
            Self::Empty => 0,
            Self::One(k) => k.width_ns,
            Self::Two(k) => k.width_ns,
            Self::Three(k) => k.width_ns,
            Self::Four(k) => k.width_ns,
            Self::Many(k) => k.width_ns,
        }
    }

    #[inline]
    fn rows(&self) -> &[Row] {
        match self {
            Self::Empty => &[],
            Self::One(k) => &k.rows,
            Self::Two(k) => &k.rows,
            Self::Three(k) => &k.rows,
            Self::Four(k) => &k.rows,
            Self::Many(k) => &k.rows,
        }
    }

    #[inline]
    fn rows_mut(&mut self) -> &mut [Row] {
        match self {
            Self::Empty => &mut [],
            Self::One(k) => &mut k.rows,
            Self::Two(k) => &mut k.rows,
            Self::Three(k) => &mut k.rows,
            Self::Four(k) => &mut k.rows,
            Self::Many(k) => &mut k.rows,
        }
    }

    #[inline]
    fn row(&self, pid: PeerId) -> Option<&Row> {
        self.rows().iter().find(|r| r.peer == pid)
    }

    #[inline]
    fn row_mut(&mut self, pid: PeerId) -> Option<&mut Row> {
        self.rows_mut().iter_mut().find(|r| r.peer == pid)
    }

    #[inline]
    fn rows_len(&self) -> usize {
        self.rows().len()
    }

    #[inline]
    fn is_empty(&self) -> bool {
        self.rows().is_empty()
    }

    /// `pid`'s row, made by `new` if it has none, and whether it was made. Preserves canonical `Peer` order.
    fn entry_row(
        &mut self,
        pid: PeerId,
        slots: &[Option<(Peer, PeerState)>],
        new: impl FnOnce() -> Row,
    ) -> (&mut Row, bool) {
        if let Some(pos) = self.rows().iter().position(|r| r.peer == pid) {
            return (&mut self.rows_mut()[pos], false);
        }
        match std::mem::take(self) {
            Self::Empty => unreachable!("Key::Empty is transient"),
            Self::One(old) => {
                let KeyFixed { max, width_ns, rows: [r0] } = *old;
                let (rows, idx) = if cmp_peer_id(slots, r0.peer, pid) == std::cmp::Ordering::Less {
                    ([r0, new()], 1)
                } else {
                    ([new(), r0], 0)
                };
                *self = Self::Two(Box::new(KeyFixed { max, width_ns, rows }));
                (&mut self.rows_mut()[idx], true)
            }
            Self::Two(old) => {
                let KeyFixed { max, width_ns, rows: [r0, r1] } = *old;
                let ins = if cmp_peer_id(slots, r0.peer, pid) != std::cmp::Ordering::Less {
                    0
                } else if cmp_peer_id(slots, r1.peer, pid) != std::cmp::Ordering::Less {
                    1
                } else {
                    2
                };
                let rows = match ins {
                    0 => [new(), r0, r1],
                    1 => [r0, new(), r1],
                    _ => [r0, r1, new()],
                };
                *self = Self::Three(Box::new(KeyFixed { max, width_ns, rows }));
                (&mut self.rows_mut()[ins], true)
            }
            Self::Three(old) => {
                let KeyFixed { max, width_ns, rows: [r0, r1, r2] } = *old;
                let ins = [r0.peer, r1.peer, r2.peer]
                    .partition_point(|&p| cmp_peer_id(slots, p, pid) == std::cmp::Ordering::Less);
                let rows = match ins {
                    0 => [new(), r0, r1, r2],
                    1 => [r0, new(), r1, r2],
                    2 => [r0, r1, new(), r2],
                    _ => [r0, r1, r2, new()],
                };
                *self = Self::Four(Box::new(KeyFixed { max, width_ns, rows }));
                (&mut self.rows_mut()[ins], true)
            }
            Self::Four(old) => {
                let KeyFixed { max, width_ns, rows } = *old;
                let ins = rows.partition_point(|r| cmp_peer_id(slots, r.peer, pid) == std::cmp::Ordering::Less);
                let mut v = Vec::with_capacity(5);
                let mut iter = rows.into_iter();
                v.extend(iter.by_ref().take(ins));
                v.push(new());
                v.extend(iter);
                *self = Self::Many(Box::new(KeyMany { max, width_ns, rows: v.into_boxed_slice() }));
                (&mut self.rows_mut()[ins], true)
            }
            Self::Many(old) => {
                let KeyMany { max, width_ns, rows } = *old;
                if rows.is_empty() {
                    *self = Self::one(max, width_ns, new());
                    return (&mut self.rows_mut()[0], true);
                }
                let ins = rows.partition_point(|r| cmp_peer_id(slots, r.peer, pid) == std::cmp::Ordering::Less);
                let mut v = Vec::with_capacity(rows.len() + 1);
                let mut iter = rows.into_vec().into_iter();
                v.extend(iter.by_ref().take(ins));
                v.push(new());
                v.extend(iter);
                *self = Self::Many(Box::new(KeyMany { max, width_ns, rows: v.into_boxed_slice() }));
                (&mut self.rows_mut()[ins], true)
            }
        }
    }

    /// Inserts or returns the `DEPARTED_ID` row (always at index 0, without needing `slots`).
    fn entry_departed(&mut self, new: impl FnOnce() -> Row) -> (&mut Row, bool) {
        if self.rows().first().is_some_and(|r| r.peer == DEPARTED_ID) {
            return (&mut self.rows_mut()[0], false);
        }
        match std::mem::take(self) {
            Self::Empty => unreachable!("Key::Empty is transient"),
            Self::One(old) => {
                let KeyFixed { max, width_ns, rows: [r0] } = *old;
                *self = Self::Two(Box::new(KeyFixed { max, width_ns, rows: [new(), r0] }));
                (&mut self.rows_mut()[0], true)
            }
            Self::Two(old) => {
                let KeyFixed { max, width_ns, rows: [r0, r1] } = *old;
                *self = Self::Three(Box::new(KeyFixed { max, width_ns, rows: [new(), r0, r1] }));
                (&mut self.rows_mut()[0], true)
            }
            Self::Three(old) => {
                let KeyFixed { max, width_ns, rows: [r0, r1, r2] } = *old;
                *self = Self::Four(Box::new(KeyFixed { max, width_ns, rows: [new(), r0, r1, r2] }));
                (&mut self.rows_mut()[0], true)
            }
            Self::Four(old) => {
                let KeyFixed { max, width_ns, rows } = *old;
                let mut v = Vec::with_capacity(5);
                v.push(new());
                v.extend(rows);
                *self = Self::Many(Box::new(KeyMany { max, width_ns, rows: v.into_boxed_slice() }));
                (&mut self.rows_mut()[0], true)
            }
            Self::Many(old) => {
                let KeyMany { max, width_ns, rows } = *old;
                if rows.is_empty() {
                    *self = Self::one(max, width_ns, new());
                    return (&mut self.rows_mut()[0], true);
                }
                let mut v = Vec::with_capacity(rows.len() + 1);
                v.push(new());
                v.extend(rows.into_vec());
                *self = Self::Many(Box::new(KeyMany { max, width_ns, rows: v.into_boxed_slice() }));
                (&mut self.rows_mut()[0], true)
            }
        }
    }

    fn remove_row(&mut self, pid: PeerId) -> Option<Row> {
        let pos = self.rows().iter().position(|r| r.peer == pid)?;
        let max = self.max();
        let width_ns = self.width_ns();
        let mut v: Vec<Row> = match std::mem::take(self) {
            Self::Empty => unreachable!(),
            Self::One(k) => k.rows.into_iter().collect(),
            Self::Two(k) => k.rows.into_iter().collect(),
            Self::Three(k) => k.rows.into_iter().collect(),
            Self::Four(k) => k.rows.into_iter().collect(),
            Self::Many(k) => k.rows.into_vec(),
        };
        let removed = v.remove(pos);
        *self = Self::from_vec(max, width_ns, v);
        Some(removed)
    }

    fn retain_rows(&mut self, mut keep: impl FnMut(&mut Row) -> bool) {
        match self {
            Self::Empty => {}
            Self::One(k) => {
                if !keep(&mut k.rows[0]) {
                    *self = Self::Empty;
                }
            }
            _ => {
                let rs = self.rows_mut();
                let mut mask = 0u64;
                let mut overflow = Vec::new();
                let mut kept = 0usize;
                for (i, r) in rs.iter_mut().enumerate() {
                    if keep(r) {
                        kept += 1;
                        if i < 64 {
                            mask |= 1 << i;
                        } else {
                            overflow.push(i);
                        }
                    }
                }
                if kept == rs.len() {
                    return;
                }
                if kept == 0 {
                    *self = Self::Empty;
                    return;
                }
                let max = self.max();
                let width_ns = self.width_ns();
                let old: Vec<Row> = match std::mem::take(self) {
                    Self::Empty | Self::One(_) => unreachable!(),
                    Self::Two(k) => k.rows.into_iter().collect(),
                    Self::Three(k) => k.rows.into_iter().collect(),
                    Self::Four(k) => k.rows.into_iter().collect(),
                    Self::Many(k) => k.rows.into_vec(),
                };
                let mut v = Vec::with_capacity(kept);
                let mut ov_idx = 0usize;
                for (i, r) in old.into_iter().enumerate() {
                    let is_kept = if i < 64 {
                        (mask & (1 << i)) != 0
                    } else if overflow.get(ov_idx) == Some(&i) {
                        ov_idx += 1;
                        true
                    } else {
                        false
                    };
                    if is_kept {
                        v.push(r);
                    }
                }
                *self = Self::from_vec(max, width_ns, v);
            }
        }
    }

    #[inline]
    fn used_ns(&self, now_ns: u64) -> u64 {
        self.rows().iter().fold(0, |sum, r| sum.saturating_add(r.used.at(now_ns)))
    }

    #[cfg(test)]
    fn used(&self, now: Duration) -> u64 {
        self.used_ns(to_ns(now))
    }

    /// Folds a departed process's rate usage into the one row of departed processes, its drop times rounded up to a
    /// bucket so that the row stays a window long whatever number of processes departed. Returns whether a new row was
    /// added and the resulting drop bounds (if any).
    fn depart(&mut self, used: &RowUsed, now_ns: u64) -> (bool, Option<(u64, u64)>) {
        let width = self.width_ns();
        if width == 0 {
            return (false, None);
        }
        let mut new_buf = [(0u64, 0u64); 1];
        let Some(drops) = used.rate_slice(&mut new_buf) else { return (false, None) };
        let (row, made) = self.entry_departed(|| Row::new(DEPARTED_ID, RowUsed::RateEmpty, 0, now_ns));
        let mut kept_buf = [(0u64, 0u64); 1];
        let Some(kept) = row.used.rate_slice(&mut kept_buf) else { return (made, None) };
        let mut merged: BTreeMap<u64, u64> = BTreeMap::new();
        for &(at, units) in kept.iter().chain(drops).filter(|(at, _)| *at > now_ns) {
            let rounded = at.div_ceil(width).saturating_mul(width);
            *merged.entry(rounded).or_insert(0) += units;
        }
        let merged_vec: Vec<(u64, u64)> = merged.into_iter().collect();
        row.used = RowUsed::from_slice(&merged_vec);
        (made, row.used.rate_drop_bounds())
    }
}

/// The row of departed processes, whose usage still counts until it leaves the window.
#[cfg(test)]
fn departed() -> Peer {
    (Arc::from(""), 0)
}

/// Exact water-filling into `out` matching the max-min fair specification in [`targets`].
fn targets_into(max: u64, rows: &[(u64, Option<u64>)], out: &mut [u64]) {
    debug_assert_eq!(out.len(), rows.len());
    let mut fixed = 0u64;
    let mut n = 0usize;
    let mut last_idx = 0usize;
    for (i, &(u, d)) in rows.iter().enumerate() {
        if d.is_some() {
            n += 1;
            last_idx = i;
        } else {
            fixed = fixed.saturating_add(u);
        }
    }
    let budget = max.saturating_sub(fixed);
    if n == 0 || budget == 0 {
        out.fill(0);
        return;
    }
    if n == 1 {
        out.fill(0);
        out[last_idx] = budget;
        return;
    }
    let mut stack_needs = [0u64; 32];
    let mut heap_needs = Vec::new();
    let needs: &mut [u64] = if n <= stack_needs.len() {
        &mut stack_needs[..n]
    } else {
        heap_needs.resize(n, 0);
        &mut heap_needs
    };
    let mut total_need = 0u128;
    let mut k = 0usize;
    for &(u, d) in rows {
        if let Some(dem) = d {
            let need = u.saturating_add(dem);
            needs[k] = need;
            k += 1;
            total_need += need as u128;
        }
    }
    if total_need <= budget as u128 {
        let left = budget - total_need as u64;
        let q = left / n as u64;
        let rem = left % n as u64;
        let mut share_k = 0u64;
        for (i, &(u, d)) in rows.iter().enumerate() {
            if let Some(dem) = d {
                out[i] = u.saturating_add(dem) + q + u64::from(share_k < rem);
                share_k += 1;
            } else {
                out[i] = 0;
            }
        }
        return;
    }
    if budget == u64::MAX {
        // Matches saturating `u64` level evaluation where `at(u64::MAX)` saturates to `u64::MAX <= budget`.
        for (i, &(u, d)) in rows.iter().enumerate() {
            out[i] = match d {
                Some(dem) => u.saturating_add(dem),
                None => 0,
            };
        }
        return;
    }
    needs.sort_unstable();
    let mut rem = budget as u128;
    let mut level = 0u64;
    let mut left = 0u64;
    for (idx, &need_i) in needs.iter().enumerate() {
        let rem_rows = (n - idx) as u128;
        if (need_i as u128) * rem_rows <= rem {
            rem -= need_i as u128;
        } else {
            level = (rem / rem_rows) as u64;
            left = (rem % rem_rows) as u64;
            break;
        }
    }
    for (i, &(u, d)) in rows.iter().enumerate() {
        if let Some(dem) = d {
            let need = u.saturating_add(dem);
            if need <= level {
                out[i] = need;
            } else if left > 0 {
                out[i] = level + 1;
                left -= 1;
            } else {
                out[i] = level;
            }
        } else {
            out[i] = 0;
        }
    }
}

/// The grants a key's rows ask for, in row order: max-min fair. Every row that asks gets one level, but never more
/// than its usage and demand; what no row needs is spread evenly over every row, so that one that uses the key only
/// now and then is not refused while that spread covers its cost. A row using more than the level gets the level, and
/// admits again once its usage drains below it: floored at its usage, a row over its share kept it, refilling as its
/// window slid, while a row whose window had just emptied got nothing, over a second after a node's fallback took the
/// key over its limit, in the World. The level does not follow a row's usage or demand while those are on either side
/// of it, so replicas whose rows differ in small moves still give the same grants; a row asking little does not take a
/// share it would not use. Remainders go to the rows first in order. A pure function of the rows. `None` is a row not
/// to grant.
#[cfg(test)]
pub(crate) fn targets(max: u64, rows: &[(u64, Option<u64>)]) -> Vec<u64> {
    let mut out = vec![0; rows.len()];
    targets_into(max, rows, &mut out);
    out
}

/// One replica node's rows and grants, for every key it replicates.
#[derive(Clone, Debug)]
pub(crate) struct Replica {
    incarnation: u128,
    lease: Duration,
    lease_ns: u64,
    /// Pulling the rows of the other candidates: young for every key after a start, for the keys handed to it after a
    /// handover.
    pulling: bool,
    /// While pulling after handovers: this node, and the candidates before each; a key is young unless this node
    /// replicated it in every one of them.
    handed: Option<(Arc<str>, Vec<Candidates>)>,
    /// Young after a pause, until every node has reported again.
    quiet_until: Duration,
    /// Every key was granted again since it was last young.
    settled: bool,
    ticked: Duration,
    /// When `tick` last walked the rows (ns).
    walked_ns: u64,
    /// The last grants message, to any node: numbered across nodes, so that a node this replica forgot and hears from
    /// again never sees a number it has taken in already.
    gseq: u64,
    /// Base subtracted from `gseq` when storing 32-bit `mark`/`changed` offsets on [`Row`].
    gseq_base: u64,
    peer_ids: BTreeMap<Peer, PeerId>,
    peer_slots: PeerSlots,
    free_peers: Vec<u32>,
    keys: BTreeMap<u64, Key>,
    /// Older hold generation for rows with `ROW_OLD_HELD` set (rarely non-empty).
    old_held: BTreeMap<(u64, PeerId), u64>,
    /// Pull arrival timestamp (ns) for rows with `ROW_PULLED` set (empty outside handover pulls).
    pulled_at: BTreeMap<(u64, PeerId), u64>,
    row_count: usize,
    /// Exact count of `DEPARTED_ID` rows currently stored in `keys`.
    departed_rows: usize,
    /// Conservative lower bound on `row.reported` across all rows in `keys` (ns).
    min_reported_ns: u64,
    /// Conservative lower bound on rate drop timestamps across all rows in `keys` (ns).
    min_rate_drop_ns: u64,
    /// Conservative upper bound on rate drop timestamps across all rows in `keys` (ns).
    max_rate_drop_ns: u64,
    /// Reports that named another maximum for a key than the one before.
    pub mismatched: u64,
}

impl std::hash::Hash for Replica {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.incarnation.hash(state);
        self.lease.hash(state);
        self.pulling.hash(state);
        self.handed.hash(state);
        self.quiet_until.hash(state);
        self.settled.hash(state);
        self.ticked.hash(state);
        self.walked_ns.hash(state);
        self.gseq.hash(state);
        self.mismatched.hash(state);
        self.peer_ids.len().hash(state);
        for (peer, &pid) in &self.peer_ids {
            peer.hash(state);
            let p = &self.peer_slots[pid.0 as usize].as_ref().expect("live peer").1;
            p.seq.hash(state);
            p.heard.hash(state);
            p.row_count.hash(state);
            p.pending_count.hash(state);
            p.fresh_count.hash(state);
            p.cursor.hash(state);
            p.sent.hash(state);
            p.push.hash(state);
            p.pushed.hash(state);
        }
        self.keys.len().hash(state);
        for (&id, key) in &self.keys {
            id.hash(state);
            key.max().hash(state);
            key.width_ns().hash(state);
            key.rows_len().hash(state);
            for row in key.rows() {
                if row.peer == DEPARTED_ID {
                    ("", 0u128).hash(state);
                } else {
                    let (peer, _) = self.peer_slots[row.peer.0 as usize].as_ref().expect("live peer");
                    peer.hash(state);
                }
                row.used.hash(state);
                row.demand.hash(state);
                row.grant.hash(state);
                let h0 = if row.has_old_held() { self.old_held.get(&(id, row.peer)).copied().unwrap_or(0) } else { 0 };
                [h0, row.held1].hash(state);
                let mark = if row.mark == 0 { 0u64 } else { self.gseq_base + row.mark as u64 };
                let changed = if row.changed == 0 { 0u64 } else { self.gseq_base + row.changed as u64 };
                mark.hash(state);
                changed.hash(state);
                row.reported.hash(state);
                let pulled = if row.has_pulled() {
                    self.pulled_at.get(&(id, row.peer)).copied().unwrap_or(ROW_PULLED_NONE)
                } else {
                    ROW_PULLED_NONE
                };
                pulled.hash(state);
                row.in_pending().hash(state);
                row.in_fresh().hash(state);
            }
        }
    }
}

impl Replica {
    /// Young until `pulled`: it has not got the rows of the key's other replicas yet. It frees a node's
    /// grants `lease` after it last heard from that node.
    pub(crate) fn new(incarnation: u128, lease: Duration, now: Duration) -> Self {
        Self {
            incarnation,
            lease,
            lease_ns: to_ns(lease),
            pulling: true,
            handed: None,
            quiet_until: now,
            settled: false,
            ticked: now,
            walked_ns: to_ns(now),
            gseq: 0,
            gseq_base: 0,
            peer_ids: BTreeMap::new(),
            // Slot 0 is permanently reserved for `DEPARTED_ID`.
            peer_slots: vec![None],
            free_peers: Vec::new(),
            keys: BTreeMap::new(),
            old_held: BTreeMap::new(),
            pulled_at: BTreeMap::new(),
            row_count: 0,
            departed_rows: 0,
            min_reported_ns: u64::MAX,
            min_rate_drop_ns: u64::MAX,
            max_rate_drop_ns: 0,
            mismatched: 0,
        }
    }

    #[inline]
    fn next_rel(&mut self) -> u32 {
        if self.gseq - self.gseq_base >= u32::MAX as u64 - 1 {
            let shift = (self.gseq - self.gseq_base) / 2;
            self.gseq_base += shift;
            let shift32 = shift as u32;
            for key in self.keys.values_mut() {
                for row in key.rows_mut() {
                    row.mark = row.mark.saturating_sub(shift32);
                    row.changed = row.changed.saturating_sub(shift32);
                }
            }
        }
        (self.gseq + 1 - self.gseq_base) as u32
    }

    #[inline]
    fn note_bounds(&mut self, bounds: Option<(u64, u64)>) {
        if let Some((lo, hi)) = bounds {
            if lo < self.min_rate_drop_ns {
                self.min_rate_drop_ns = lo;
            }
            if hi > self.max_rate_drop_ns {
                self.max_rate_drop_ns = hi;
            }
        }
    }

    fn intern_peer(&mut self, peer: Peer, now_ns: u64) -> PeerId {
        if let Some(&pid) = self.peer_ids.get(&peer) {
            return pid;
        }
        let idx = if let Some(free) = self.free_peers.pop() {
            free
        } else {
            let idx = u32::try_from(self.peer_slots.len()).expect("fewer than u32::MAX peers");
            self.peer_slots.push(None);
            idx
        };
        let pid = PeerId(idx);
        self.peer_ids.insert(peer.clone(), pid);
        self.peer_slots[idx as usize] = Some((peer, PeerState::new(now_ns)));
        pid
    }

    #[cfg(test)]
    fn row(&self, id: u64, peer: &Peer) -> &Row {
        let pid = if peer.0.is_empty() && peer.1 == 0 {
            DEPARTED_ID
        } else {
            *self.peer_ids.get(peer).expect("peer present")
        };
        self.keys[&id].row(pid).expect("row present")
    }

    #[cfg(test)]
    fn row_held(&self, id: u64, peer: &Peer) -> u64 {
        self.row(id, peer).held(id, &self.old_held)
    }

    /// Young for every key: its grants do not count. After a handover it is young only for the keys handed to it.
    pub(crate) fn young(&self, now: Duration) -> bool {
        self.pulling && self.handed.is_none() || now < self.quiet_until
    }

    /// Pulling, young for every key or for the keys handed to it.
    pub(crate) fn pulling(&self) -> bool {
        self.pulling
    }

    /// Pulling after its start, young for every key: what `/readyz` waits for. A handover leaves it ready.
    pub(crate) fn starting(&self) -> bool {
        self.pulling && self.handed.is_none()
    }

    /// Whether it went unticked long enough that it must have been paused: a driver ticks before it answers then.
    pub(crate) fn paused(&self, now: Duration) -> bool {
        now.saturating_sub(self.ticked) > self.lease / 2
    }

    pub(crate) fn keys(&self) -> usize {
        self.keys.len()
    }

    pub(crate) fn rows(&self) -> usize {
        debug_assert_eq!(self.row_count, self.keys.values().map(Key::rows_len).sum::<usize>());
        self.row_count
    }

    /// Whether it is young; once it no longer is, grants every key again, since a node takes in the zeros it sent
    /// while young as soon as it is not.
    fn wake(&mut self, now: Duration) -> bool {
        let young = self.young(now);
        if !young && !self.settled {
            self.settled = true;
            let next_rel = self.next_rel();
            let now_ns = to_ns(now);
            let Self { keys, peer_slots, old_held, lease_ns, handed: h, .. } = self;
            for (&id, key) in keys.iter_mut() {
                if !handed(h, id) {
                    regrant_key(key, peer_slots, old_held, id, *lease_ns, next_rel, now_ns, None);
                }
            }
        }
        young
    }

    /// Single-pass fused report ingest + regrant + reported-entry collection for a sequence of items with strictly
    /// increasing distinct ids (<= `MAX_ITEMS`). Eliminates 2 of 3 B-tree lookups per item and avoids pushing dead
    /// tombstones into `p.fresh` for the reporting peer.
    #[allow(clippy::too_many_arguments)]
    fn report_fused<'a>(
        &mut self,
        pid: PeerId,
        items: impl Iterator<Item = &'a Item>,
        len: usize,
        fell: Vec<u64>,
        seq: u64,
        young: bool,
        next_rel: u32,
        now_ns: u64,
    ) -> Grants {
        let lease_ns = self.lease_ns;
        let pending_count = self.peer_slots[pid.0 as usize].as_ref().expect("interned").1.pending_count;
        let max_extra = (2 * RESEND).min(MAX_ITEMS - len);
        let mut reported = Vec::with_capacity(len);
        let mut entries = Vec::with_capacity(len + max_extra.min(pending_count + len));

        if len > 0 && now_ns < self.min_reported_ns {
            self.min_reported_ns = now_ns;
        }
        let mut min_drop = self.min_rate_drop_ns;
        let mut max_drop = self.max_rate_drop_ns;

        for item in items {
            let width_ns = match item.usage {
                Reported::Rate { width, .. } => to_ns(width),
                Reported::Permits(_) => 0,
            };
            let (key, made, bounds) = match self.keys.entry(item.id) {
                BTreeEntry::Vacant(v) => {
                    let used = RowUsed::of(&item.usage, now_ns);
                    let bounds = used.rate_drop_bounds();
                    let key = v.insert(Key::one(item.max, width_ns, Row::new(pid, used, item.demand, now_ns)));
                    (key, true, bounds)
                }
                BTreeEntry::Occupied(o) => {
                    let key = o.into_mut();
                    if key.max() != item.max {
                        self.mismatched += 1;
                        key.set_max(item.max);
                    }
                    let (row, made) =
                        key.entry_row(pid, &self.peer_slots, || Row::new(pid, RowUsed::Permits(0), 0, now_ns));
                    row.used.update_from(&item.usage, now_ns);
                    let bounds = row.used.rate_drop_bounds();
                    row.demand = item.demand;
                    row.reported = now_ns;
                    if row.has_pulled() {
                        row.flags &= !ROW_PULLED;
                        self.pulled_at.remove(&(item.id, pid));
                    }
                    (key, made, bounds)
                }
            };
            if let Some((lo, hi)) = bounds {
                if lo < min_drop {
                    min_drop = lo;
                }
                if hi > max_drop {
                    max_drop = hi;
                }
            }
            {
                let row = key.row_mut(pid).expect("inserted or found above");
                let p = &mut self.peer_slots[pid.0 as usize].as_mut().expect("interned").1;
                if made {
                    self.row_count += 1;
                    p.row_count += 1;
                }
                if p.mark_pending(row, item.id) {
                    row.changed = next_rel;
                }
            }
            let is_handed = handed(&self.handed, item.id);
            if !young && !is_handed {
                regrant_key(key, &mut self.peer_slots, &self.old_held, item.id, lease_ns, next_rel, now_ns, Some(pid));
            }
            let row = key.row_mut(pid).expect("present");
            if row.in_fresh() {
                row.flags &= !ROW_FRESH;
                self.peer_slots[pid.0 as usize].as_mut().expect("interned").1.fresh_count -= 1;
            }
            if !is_handed {
                let grant = row.grant;
                entries.push((item.id, grant, key.used_ns(now_ns)));
            }
            reported.push(item.id);
        }
        self.min_rate_drop_ns = min_drop;
        self.max_rate_drop_ns = max_drop;

        if !young && !fell.is_empty() {
            let mut extra = fell;
            extra.sort_unstable();
            extra.dedup();
            let Self { keys, peer_slots, old_held, handed: h, .. } = self;
            for id in extra {
                if reported.binary_search(&id).is_err()
                    && !handed(h, id)
                    && let Some(key) = keys.get_mut(&id)
                {
                    regrant_key(key, peer_slots, old_held, id, lease_ns, next_rel, now_ns, None);
                }
            }
        }
        self.grants_finish(pid, seq, Some(&reported), entries, young, now_ns)
    }

    /// Takes in a node's report and answers it, or `None` for one older than what it has. Every entry reported is
    /// answered with its grant, zero or more: a node counts only replicas that know it, and one that dropped the
    /// entry, or missed an answer, gets it again.
    pub(crate) fn report(&mut self, node: &Arc<str>, report: &Report, now: Duration) -> Option<Grants> {
        let now_ns = to_ns(now);
        let young = self.wake(now);
        let peer = (node.clone(), report.incarnation);
        let pid = self.intern_peer(peer, now_ns);
        let next_rel = self.next_rel();
        let lease_ns = self.lease_ns;
        let incarnation = self.incarnation;
        let gseq = self.gseq;
        let gseq_base = self.gseq_base;

        let (freed, had_rows) = {
            let p = &self.peer_slots[pid.0 as usize].as_ref().expect("interned").1;
            if report.seq <= p.seq {
                return None;
            }
            (!p.live(lease_ns, now_ns), p.row_count > 0)
        };

        let mut freed_ids = Vec::new();
        if freed && had_rows {
            // Its grants were freed: they start again from zero, and the node hears so before it trusts them again.
            let Self { keys, peer_slots, old_held, pulled_at, .. } = self;
            let p = &mut peer_slots[pid.0 as usize].as_mut().expect("interned").1;
            for (&id, key) in keys.iter_mut() {
                if let Some(row) = key.row_mut(pid) {
                    row.grant = 0;
                    row.held1 = 0;
                    if row.has_old_held() {
                        row.flags &= !ROW_OLD_HELD;
                        old_held.remove(&(id, pid));
                    }
                    if row.has_pulled() {
                        row.flags &= !ROW_PULLED;
                        pulled_at.remove(&(id, pid));
                    }
                    row.changed = next_rel;
                    p.mark_fresh(row, id);
                    freed_ids.push(id);
                }
            }
        }

        let fell = {
            let Self { keys, peer_slots, old_held, .. } = self;
            let p = &mut peer_slots[pid.0 as usize].as_mut().expect("interned").1;
            (p.seq, p.heard) = (report.seq, now_ns);
            let acked = if report.replica == incarnation { report.acked } else { 0 };
            p.settle(pid, keys, old_held, acked, gseq, gseq_base)
        };

        // Fast fused single-lookup path whenever the peer was not freed and items fit in one answer without duplicates.
        let len = report.items.len();
        if !freed && len <= MAX_ITEMS {
            let mut strictly_sorted = true;
            for i in 1..len {
                if report.items[i].id <= report.items[i - 1].id {
                    strictly_sorted = false;
                    break;
                }
            }
            if strictly_sorted {
                return Some(self.report_fused(
                    pid,
                    report.items.iter(),
                    len,
                    fell,
                    report.seq,
                    young,
                    next_rel,
                    now_ns,
                ));
            }
            let mut order: Vec<(u64, u32)> =
                report.items.iter().enumerate().map(|(i, item)| (item.id, i as u32)).collect();
            order.sort_unstable_by_key(|&(id, _)| id);
            if order.windows(2).all(|w| w[0].0 != w[1].0) {
                let items = &report.items;
                return Some(self.report_fused(
                    pid,
                    order.iter().map(|&(_, idx)| &items[idx as usize]),
                    len,
                    fell,
                    report.seq,
                    young,
                    next_rel,
                    now_ns,
                ));
            }
        }

        if !report.items.is_empty() {
            if now_ns < self.min_reported_ns {
                self.min_reported_ns = now_ns;
            }
            let mut min_drop = self.min_rate_drop_ns;
            let mut max_drop = self.max_rate_drop_ns;
            for item in &report.items {
                let width_ns = match item.usage {
                    Reported::Rate { width, .. } => to_ns(width),
                    Reported::Permits(_) => 0,
                };
                let (row, made) = match self.keys.entry(item.id) {
                    BTreeEntry::Vacant(v) => {
                        let used = RowUsed::of(&item.usage, now_ns);
                        let key = v.insert(Key::one(item.max, width_ns, Row::new(pid, used, item.demand, now_ns)));
                        (&mut key.rows_mut()[0], true)
                    }
                    BTreeEntry::Occupied(o) => {
                        let key = o.into_mut();
                        if key.max() != item.max {
                            self.mismatched += 1;
                            key.set_max(item.max);
                        }
                        let (row, made) =
                            key.entry_row(pid, &self.peer_slots, || Row::new(pid, RowUsed::Permits(0), 0, now_ns));
                        row.used.update_from(&item.usage, now_ns);
                        row.demand = item.demand;
                        row.reported = now_ns;
                        if row.has_pulled() {
                            row.flags &= !ROW_PULLED;
                            self.pulled_at.remove(&(item.id, pid));
                        }
                        (row, made)
                    }
                };
                if let Some((lo, hi)) = row.used.rate_drop_bounds() {
                    if lo < min_drop {
                        min_drop = lo;
                    }
                    if hi > max_drop {
                        max_drop = hi;
                    }
                }
                let p = &mut self.peer_slots[pid.0 as usize].as_mut().expect("interned").1;
                if made {
                    self.row_count += 1;
                    p.row_count += 1;
                }
                if p.mark_pending(row, item.id) {
                    row.changed = next_rel;
                }
            }
            self.min_rate_drop_ns = min_drop;
            self.max_rate_drop_ns = max_drop;
        }

        let mut reported: Vec<u64> = Vec::with_capacity(report.items.len());
        let mut sorted = true;
        let mut prev = 0u64;
        for (idx, item) in report.items.iter().enumerate() {
            if idx > 0 && item.id <= prev {
                sorted = false;
            }
            prev = item.id;
            reported.push(item.id);
        }
        if !sorted {
            reported.sort_unstable();
            reported.dedup();
        }
        if !young {
            // The room an acknowledged lower freed goes to the rows that wait for it now.
            if !freed && fell.is_empty() {
                self.regrant_each(&reported, now_ns);
            } else {
                let mut touched: Vec<u64> = if freed { freed_ids } else { fell };
                touched.extend(&reported);
                touched.sort_unstable();
                touched.dedup();
                self.regrant_each(&touched, now_ns);
            }
        }
        Some(self.grants(pid, report.seq, Some(&reported), young, now_ns))
    }

    /// The next grants message to `pid`, answering its report `answers`: the grants of the entries an answer's report
    /// named, those set since the last message to the node, at most `RESEND`, and in an answer at most `RESEND` more
    /// of those it has not acknowledged, from where the last answer's walk stopped, so that each goes again until it is
    /// acknowledged. The walk visits at most that many, and a message at most `MAX_ITEMS`.
    fn grants(&mut self, pid: PeerId, answers: u64, reported: Option<&[u64]>, young: bool, now_ns: u64) -> Grants {
        let Self { peer_slots, keys, handed: h, .. } = self;
        let p = &mut peer_slots[pid.0 as usize].as_mut().expect("a peer that reported").1;
        let (answer, rep_slice) = (reported.is_some(), reported.unwrap_or_default());
        let rep_slice = &rep_slice[..rep_slice.len().min(MAX_ITEMS)];
        let room = |taken: usize| RESEND.min(MAX_ITEMS - rep_slice.len() - taken);
        let fresh_cap = room(0);
        let max_extra = if answer { room(0) + room(0) } else { fresh_cap };
        let mut entries = Vec::with_capacity(rep_slice.len() + max_extra.min(p.pending_count));

        // 1. Entries named by the report (clears their fresh flags before popping from `p.fresh`).
        for &id in rep_slice {
            let Some(key) = keys.get_mut(&id) else { continue };
            let Some(row) = key.row_mut(pid) else { continue };
            if row.in_fresh() {
                row.flags &= !ROW_FRESH;
                p.fresh_count -= 1;
            }
            debug_assert!(row.in_pending(), "reported entry must be pending");
            // A key handed to it has no grant until it pulled, so the node counts it among the replicas that gave none.
            if !handed(h, id) {
                let grant = row.grant;
                entries.push((id, grant, key.used_ns(now_ns)));
            }
        }
        self.grants_finish(pid, answers, reported.map(|_| rep_slice), entries, young, now_ns)
    }

    fn grants_finish(
        &mut self,
        pid: PeerId,
        answers: u64,
        reported: Option<&[u64]>,
        mut entries: Vec<(u64, u64, u64)>,
        young: bool,
        now_ns: u64,
    ) -> Grants {
        let next = self.gseq + 1;
        let Self { peer_slots, keys, handed: h, .. } = self;
        let p = &mut peer_slots[pid.0 as usize].as_mut().expect("a peer that reported").1;
        let (answer, reported) = (reported.is_some(), reported.unwrap_or_default());
        let room = |taken: usize| RESEND.min(MAX_ITEMS - reported.len() - taken);
        let fresh_cap = room(0);

        // 2. Up to `RESEND` fresh entries set since the last message, smallest id first via min-heap.
        let mut fresh_taken = Vec::new();
        if p.fresh_count == 0 {
            if !p.fresh.is_empty() {
                p.clear_fresh();
            }
        } else if fresh_cap > 0 {
            if answer {
                fresh_taken.reserve(fresh_cap.min(p.fresh_count));
            }
            let mut taken = 0usize;
            while taken < fresh_cap
                && let Some(Reverse(id)) = p.fresh.pop()
            {
                let Some(key) = keys.get_mut(&id) else { continue };
                let Some(row) = key.row_mut(pid) else { continue };
                if !row.in_fresh() {
                    continue;
                }
                row.flags &= !ROW_FRESH;
                p.fresh_count -= 1;
                taken += 1;
                if answer {
                    fresh_taken.push(id);
                }
                debug_assert!(row.in_pending(), "fresh entry must be pending");
                if !handed(h, id) {
                    let grant = row.grant;
                    entries.push((id, grant, key.used_ns(now_ns)));
                }
            }
            if p.fresh_count == 0 {
                p.clear_fresh();
            } else if p.fresh.len() > p.fresh_count.saturating_mul(4).saturating_add(256) {
                let live: Vec<Reverse<u64>> = p
                    .fresh
                    .drain()
                    .filter(|&Reverse(id)| keys.get(&id).and_then(|k| k.row(pid)).is_some_and(Row::in_fresh))
                    .collect();
                p.fresh = BinaryHeap::from(live);
            }
        }

        // 3. In an answer, up to `RESEND` more unacknowledged entries from `p.cursor`.
        if answer {
            let walk_cap = room(fresh_taken.len());
            if p.pending_count == 0 {
                if !p.pending.is_empty() {
                    p.clear_pending(pid, keys);
                }
            } else if walk_cap > 0 {
                if !p.pending_sorted {
                    p.pending.sort_unstable();
                    p.pending.dedup();
                    p.pending_sorted = true;
                }
                if p.pending.len() > p.pending_count.saturating_mul(2).saturating_add(64) {
                    p.pending.retain(|&id| {
                        let Some(row) = keys.get_mut(&id).and_then(|k| k.row_mut(pid)) else {
                            return false;
                        };
                        if row.in_pending() {
                            true
                        } else {
                            row.pending_gen = 0;
                            false
                        }
                    });
                }
                let from = p.cursor;
                let start = p.pending.partition_point(|&id| id < from);
                let mut walked = 0usize;
                let mut last_walked = None;
                for &id in p.pending[start..].iter().chain(&p.pending[..start]) {
                    if reported.binary_search(&id).is_ok() || fresh_taken.binary_search(&id).is_ok() {
                        continue;
                    }
                    let Some(key) = keys.get_mut(&id) else { continue };
                    let Some(row) = key.row_mut(pid) else { continue };
                    if !row.in_pending() {
                        continue;
                    }
                    if row.in_fresh() {
                        row.flags &= !ROW_FRESH;
                        p.fresh_count -= 1;
                    }
                    if !handed(h, id) {
                        let grant = row.grant;
                        entries.push((id, grant, key.used_ns(now_ns)));
                    }
                    last_walked = Some(id);
                    walked += 1;
                    if walked == walk_cap {
                        break;
                    }
                }
                p.cursor = last_walked.map_or(from, |id| id.wrapping_add(1));
                if p.fresh_count == 0 && !p.fresh.is_empty() {
                    p.clear_fresh();
                }
            }
        }

        if p.sent.len() == UNACKED {
            p.sent.pop_front();
        }
        p.sent.push_back((next, entries.iter().map(|e| e.0).collect()));
        p.push = false;
        self.gseq = next;
        Grants { incarnation: self.incarnation, answers, gseq: next, young, entries }
    }

    /// Takes in a node's acknowledgement of pushed grants, from its reply: grants message `acked` of this
    /// replica's incarnation `replica`.
    pub(crate) fn ack(&mut self, peer: &Peer, replica: u128, acked: u64, now: Duration) {
        let young = self.wake(now);
        if replica != self.incarnation {
            return;
        }
        let Some(&pid) = self.peer_ids.get(peer) else { return };
        let gseq = self.gseq;
        let gseq_base = self.gseq_base;
        let Self { keys, peer_slots, old_held, .. } = self;
        let fell = peer_slots[pid.0 as usize]
            .as_mut()
            .expect("live peer")
            .1
            .settle(pid, keys, old_held, acked, gseq, gseq_base);
        if !young {
            self.regrant_each(&fell, to_ns(now));
        }
    }

    /// `regrant`s each of `ids` but those handed to it, a change first carried by the next grants message.
    fn regrant_each(&mut self, ids: &[u64], now_ns: u64) {
        if ids.is_empty() {
            return;
        }
        let next_rel = self.next_rel();
        let Self { keys, peer_slots, old_held, lease_ns, handed: h, .. } = self;
        for &id in ids {
            if !handed(h, id)
                && let Some(key) = keys.get_mut(&id)
            {
                regrant_key(key, peer_slots, old_held, id, *lease_ns, next_rel, now_ns, None);
            }
        }
    }

    /// Grants to push now, at most one message per node a report cycle: each answers the last report the node sent, and
    /// carries the grants set since the last message to it.
    pub(crate) fn pushes(&mut self, now: Duration) -> Vec<(Peer, Grants)> {
        if self.young(now) {
            return Vec::new();
        }
        let now_ns = to_ns(now);
        let lease_ns = self.lease_ns;
        let mut due: Vec<(Peer, PeerId)> = Vec::new();
        for (peer, &pid) in &self.peer_ids {
            let p = &self.peer_slots[pid.0 as usize].as_ref().expect("live peer").1;
            if p.push && p.live(lease_ns, now_ns) && now_ns >= p.pushed.saturating_add(REPORT_EVERY_NS) {
                due.push((peer.clone(), pid));
            }
        }
        let mut out = Vec::with_capacity(due.len());
        for (peer, pid) in due {
            let answers = {
                let p = &mut self.peer_slots[pid.0 as usize].as_mut().expect("listed above").1;
                if p.fresh_count == 0 {
                    p.push = false;
                    continue;
                }
                p.pushed = now_ns;
                p.seq
            };
            let grants = self.grants(pid, answers, None, false, now_ns);
            out.push((peer, grants));
        }
        out
    }

    /// `id`'s rows in node order, as `targets` sees them, each with the grant it plans: what `regrant` moves each
    /// grant towards.
    #[cfg(test)]
    pub(crate) fn plan(&self, id: u64, now: Duration) -> Vec<(Peer, (u64, Option<u64>), u64)> {
        let Some(key) = self.keys.get(&id) else { return Vec::new() };
        let now_ns = to_ns(now);
        let asks = asks(key, &self.peer_slots, self.lease_ns, now_ns);
        let targets = targets(key.max(), &asks);
        key.rows()
            .iter()
            .zip(asks)
            .zip(targets)
            .map(|((row, ask), target)| {
                let peer = if row.peer == DEPARTED_ID {
                    departed()
                } else {
                    self.peer_slots[row.peer.0 as usize].as_ref().expect("live peer").0.clone()
                };
                (peer, ask, target)
            })
            .collect()
    }

    /// Notices a pause and, once a `WALK_EVERY`, drops rows no one needs and lowers to zero the grants of rows nobody
    /// reported for long.
    pub(crate) fn tick(&mut self, now: Duration) {
        if self.paused(now) {
            // Its rows are stale and its clock jumped: its grants wait for a round of fresh reports.
            (self.quiet_until, self.settled) = (now + HEARTBEAT + REPORT_EVERY, false);
        }
        self.ticked = now;
        let now_ns = to_ns(now);
        let mut stale = Vec::new();
        if now_ns >= self.walked_ns.saturating_add(WALK_EVERY_NS) {
            self.walked_ns = now_ns;
            let mut any_silent = false;
            let mut all_silent = true;
            for &pid in self.peer_ids.values() {
                let p = &self.peer_slots[pid.0 as usize].as_ref().expect("live peer").1;
                if now_ns >= p.heard.saturating_add(SILENT_NS) {
                    any_silent = true;
                } else {
                    all_silent = false;
                }
            }
            if all_silent && now_ns >= self.max_rate_drop_ns {
                // Every peer is silent (including departed rows) and all rate drops have expired: every row and peer is
                // gone, so clear in O(N) without per-key B-tree rebalancing.
                self.keys.clear();
                self.peer_ids.clear();
                self.peer_slots.truncate(1);
                self.free_peers.clear();
                self.old_held.clear();
                self.pulled_at.clear();
                self.row_count = 0;
                self.departed_rows = 0;
                self.min_reported_ns = u64::MAX;
                self.min_rate_drop_ns = u64::MAX;
                self.max_rate_drop_ns = 0;
            } else {
                let skip_keys = self.departed_rows == 0
                    && !any_silent
                    && now_ns < self.min_reported_ns.saturating_add(ROW_KEEP_NS)
                    && self.pulled_at.is_empty()
                    && now_ns < self.min_rate_drop_ns;
                let Self {
                    peer_ids,
                    peer_slots,
                    free_peers,
                    keys,
                    old_held,
                    pulled_at,
                    row_count,
                    departed_rows,
                    min_reported_ns,
                    min_rate_drop_ns,
                    max_rate_drop_ns,
                    ..
                } = self;
                if !skip_keys {
                    let mut new_min_reported = u64::MAX;
                    let mut new_min_drop = u64::MAX;
                    let mut new_max_drop = 0u64;
                    let mut new_departed = 0usize;
                    keys.retain(|&id, key| {
                        key.retain_rows(|row| {
                            row.used.retain_after(now_ns);
                            // The node dropped the key, or its view never moved it here: the next acknowledgement ends
                            // the hold.
                            if row.has_pulled()
                                && pulled_at
                                    .get(&(id, row.peer))
                                    .is_none_or(|&at| now_ns >= at.saturating_add(ROW_KEEP_NS))
                            {
                                row.flags &= !ROW_PULLED;
                                pulled_at.remove(&(id, row.peer));
                            }
                            // Its node refreshes the permits it holds: one it has not refreshed for this long no longer
                            // reports the key here, its view having moved the key, and holds nothing here.
                            if let RowUsed::Permits(held) = &mut row.used
                                && now_ns >= row.reported.saturating_add(ROW_KEEP_NS)
                            {
                                *held = 0;
                            }
                            let slot = peer_slots[row.peer.0 as usize].as_mut().map(|(_, p)| p);
                            let silent = slot.as_deref().is_none_or(|p| now_ns >= p.heard.saturating_add(SILENT_NS));
                            let empty = row.used.at(now_ns) == 0;
                            let unused = empty
                                && row.held(id, old_held) == 0
                                && row.grant == 0
                                && now_ns >= row.reported.saturating_add(ROW_KEEP_NS);
                            let gone = unused || silent && (empty || matches!(row.used, RowUsed::Permits(_)));
                            if gone {
                                *row_count -= 1;
                                if row.has_old_held() {
                                    old_held.remove(&(id, row.peer));
                                }
                                if row.has_pulled() {
                                    pulled_at.remove(&(id, row.peer));
                                }
                                if let Some(p) = slot {
                                    p.row_count -= 1;
                                    if row.in_pending() {
                                        p.pending_count -= 1;
                                    }
                                    if row.in_fresh() {
                                        p.fresh_count -= 1;
                                    }
                                }
                            } else {
                                if empty && row.grant > 0 && now_ns >= row.reported.saturating_add(ROW_KEEP_NS) {
                                    stale.push(id);
                                }
                                if row.reported < new_min_reported {
                                    new_min_reported = row.reported;
                                }
                                if row.peer == DEPARTED_ID {
                                    new_departed += 1;
                                }
                                if let Some((lo, hi)) = row.used.rate_drop_bounds() {
                                    if lo < new_min_drop {
                                        new_min_drop = lo;
                                    }
                                    if hi > new_max_drop {
                                        new_max_drop = hi;
                                    }
                                }
                            }
                            !gone
                        });
                        !key.is_empty()
                    });
                    *min_reported_ns = new_min_reported;
                    *min_rate_drop_ns = new_min_drop;
                    *max_rate_drop_ns = new_max_drop;
                    *departed_rows = new_departed;
                }
                peer_ids.retain(|_, &mut pid| {
                    let keep = {
                        let p = &mut peer_slots[pid.0 as usize].as_mut().expect("live peer").1;
                        if p.pending_count == 0 && !p.pending.is_empty() {
                            p.clear_pending(pid, keys);
                        }
                        if p.fresh_count == 0 && !p.fresh.is_empty() {
                            p.clear_fresh();
                        }
                        p.row_count > 0 || now_ns < p.heard.saturating_add(SILENT_NS)
                    };
                    if !keep {
                        peer_slots[pid.0 as usize] = None;
                        free_peers.push(pid.0);
                    }
                    keep
                });
            }
        }
        if !self.wake(now) {
            stale.dedup();
            self.regrant_each(&stale, now_ns);
        }
    }

    /// The view moved from `old` to `new`. Retires the processes it shows gone: their node left, or restarted as a
    /// later incarnation, which retires every earlier one, even one it heard from late that no view here showed
    /// (§2.4). When `new` hands `me` keys, it is young for them until `pulled` (§2.6). Returns whether to pull, from
    /// every other candidate of `new`.
    pub(crate) fn see(&mut self, me: &str, old: &Members, new: &Members, now: Duration) -> bool {
        self.retire(
            |node, inc| match new.incarnation(node) {
                Some(shown) => shown > inc,
                None => old.incarnation(node).is_some_and(|was| was >= inc),
            },
            now,
        );
        if !new.candidates.gains(&old.candidates, me) {
            return false;
        }
        if !self.pulling {
            (self.pulling, self.handed) = (true, Some((Arc::from(me), Vec::new())));
        }
        if let Some((_, before)) = &mut self.handed {
            before.push(old.candidates.clone());
        }
        true
    }

    /// Retires the processes `gone` names: their permits went with them, and their rate usage stays until it leaves
    /// the window, in the row of departed processes.
    fn retire(&mut self, gone: impl Fn(&str, u128) -> bool, now: Duration) {
        let now_ns = to_ns(now);
        let gone_peers: Vec<(Peer, PeerId)> = self
            .peer_ids
            .iter()
            .filter(|((node, incarnation), _)| gone(node, *incarnation))
            .map(|(p, &pid)| (p.clone(), pid))
            .collect();
        if gone_peers.is_empty() {
            return;
        }
        let mut any_rows = false;
        for (peer, pid) in &gone_peers {
            self.peer_ids.remove(peer);
            if let Some((_, p)) = self.peer_slots[pid.0 as usize].take() {
                any_rows |= p.row_count > 0;
                self.free_peers.push(pid.0);
            }
        }
        if !any_rows {
            return;
        }
        let mut min_drop = self.min_rate_drop_ns;
        let mut max_drop = self.max_rate_drop_ns;
        for (&id, key) in self.keys.iter_mut() {
            for &(_, pid) in &gone_peers {
                if let Some(row) = key.remove_row(pid) {
                    self.row_count -= 1;
                    if row.has_old_held() {
                        self.old_held.remove(&(id, pid));
                    }
                    if row.has_pulled() {
                        self.pulled_at.remove(&(id, pid));
                    }
                    let (made, bounds) = key.depart(&row.used, now_ns);
                    if made {
                        self.row_count += 1;
                        self.departed_rows += 1;
                        if now_ns < self.min_reported_ns {
                            self.min_reported_ns = now_ns;
                        }
                    }
                    if let Some((lo, hi)) = bounds {
                        if lo < min_drop {
                            min_drop = lo;
                        }
                        if hi > max_drop {
                            max_drop = hi;
                        }
                    }
                }
            }
        }
        self.min_rate_drop_ns = min_drop;
        self.max_rate_drop_ns = max_drop;
    }

    /// Rows of the keys from `from` on that `want` names, a page of at most `max` unless one key has more, and where
    /// the next page starts.
    pub(crate) fn pull(
        &self,
        from: u64,
        max: usize,
        want: impl Fn(u64) -> bool,
        now: Duration,
    ) -> (Vec<Pulled>, Option<u64>) {
        let now_ns = to_ns(now);
        let mut rows = Vec::new();
        let empty_node: Arc<str> = Arc::from("");
        for (id, key) in self.keys.range((Included(from), Unbounded)).filter(|(id, _)| want(**id)) {
            if !rows.is_empty() && rows.len() + key.rows_len() > max {
                return (rows, Some(*id));
            }
            let width = Duration::from_nanos(key.width_ns());
            let key_max = key.max();
            rows.extend(key.rows().iter().map(|row| {
                let (node, incarnation) = if row.peer == DEPARTED_ID {
                    (empty_node.clone(), 0)
                } else {
                    let (n, inc) = &self.peer_slots[row.peer.0 as usize].as_ref().expect("live peer").0;
                    (n.clone(), *inc)
                };
                Pulled {
                    id: *id,
                    max: key_max,
                    width,
                    node,
                    incarnation,
                    used: row.used.to_pulled(now_ns),
                    demand: row.demand,
                    held: row.held(*id, &self.old_held),
                }
            }));
        }
        (rows, None)
    }

    /// Takes in a page of another replica's rows of the keys it is young for, keeping the larger usage and the larger
    /// hold where both have a row. The hold stands in for the grants of the incarnation this one replaces, which it
    /// cannot know: a node admits on a majority, so one of the others it pulls from gave the node at least as much. It
    /// counts until the node, having reported the key here since, acknowledges an answer carrying it; or a lease after
    /// the pull if the node stays silent, or `ROW_KEEP` after it if the node never reports the key. A row of an
    /// incarnation `view` shows a later one of is retired as it arrives; one of a node it does not show may be of one
    /// that joined since, and stays.
    pub(crate) fn absorb(&mut self, rows: Vec<Pulled>, view: &Members, now: Duration) {
        let now_ns = to_ns(now);
        let next_rel = self.next_rel();
        for r in rows {
            if self.handed.is_some() && !handed(&self.handed, r.id) {
                continue;
            }
            let used = RowUsed::from_pulled(&r.used, now_ns);
            if view.incarnation(&r.node).is_some_and(|shown| shown > r.incarnation) {
                let width_ns = to_ns(r.width);
                let key = self.keys.entry(r.id).or_insert_with(|| Key::empty_with(r.max, width_ns));
                let (made, bounds) = key.depart(&used, now_ns);
                if made {
                    self.row_count += 1;
                    self.departed_rows += 1;
                    if now_ns < self.min_reported_ns {
                        self.min_reported_ns = now_ns;
                    }
                }
                self.note_bounds(bounds);
                continue;
            }
            let is_departed = r.node.is_empty();
            let pid = if is_departed { DEPARTED_ID } else { self.intern_peer((r.node, r.incarnation), now_ns) };
            let held = r.held;
            let width_ns = to_ns(r.width);
            let mut bounds = used.rate_drop_bounds();
            let (row, made) = match self.keys.entry(r.id) {
                BTreeEntry::Vacant(v) => {
                    let row = Row { held1: held, ..Row::new(pid, used, r.demand, now_ns) };
                    let key = v.insert(Key::one(r.max, width_ns, row));
                    (&mut key.rows_mut()[0], true)
                }
                BTreeEntry::Occupied(o) => {
                    let key = o.into_mut();
                    let (row, made) = if pid == DEPARTED_ID {
                        key.entry_departed(|| Row { held1: held, ..Row::new(pid, used.clone(), r.demand, now_ns) })
                    } else {
                        key.entry_row(pid, &self.peer_slots, || Row {
                            held1: held,
                            ..Row::new(pid, used.clone(), r.demand, now_ns)
                        })
                    };
                    if !made {
                        row.held1 = row.held1.max(r.held);
                        if row.used.at(now_ns) < used.at(now_ns) {
                            row.used = used;
                        } else {
                            bounds = None;
                        }
                    }
                    (row, made)
                }
            };
            if made {
                self.row_count += 1;
                if pid == DEPARTED_ID {
                    self.departed_rows += 1;
                }
                if now_ns < self.min_reported_ns {
                    self.min_reported_ns = now_ns;
                }
            }
            if !is_departed {
                let p = &mut self.peer_slots[pid.0 as usize].as_mut().expect("interned").1;
                if made {
                    p.row_count += 1;
                }
                // Answers carry the entry, even to a node that no longer reports it, so that the hold can end.
                if row.held(r.id, &self.old_held) > row.grant {
                    p.mark_fresh(row, r.id);
                    row.changed = next_rel;
                    row.flags |= ROW_PULLED;
                    self.pulled_at.insert((r.id, pid), now_ns);
                }
            }
            self.note_bounds(bounds);
        }
    }

    /// The pull is done: its grants count from now on, and it grants every key again.
    pub(crate) fn pulled(&mut self) {
        if std::mem::take(&mut self.pulling) {
            (self.handed, self.settled) = (None, false);
        }
    }
}

/// A quota node's drive of its table and replica, with no I/O: the views it takes in, the reports it sends each cycle,
/// and the pulls of its replica while young. The cluster's driver and the simulation both run it.
pub(crate) struct Node {
    pub me: Arc<str>,
    pub replica: Replica,
    pub members: Arc<Members>,
    next_beat: Duration,
    /// When the sweep under way began.
    swept: Duration,
    /// Bumped with each pull, so that a page of an earlier one is dropped.
    round: u64,
    /// Per candidate still to pull from: where its next page starts, and when it was asked.
    pulls: BTreeMap<Arc<str>, (u64, Option<Duration>)>,
}

impl Node {
    /// A new process, young for every key until it pulled from every other candidate of `members`, whether they show
    /// it yet or not.
    pub(crate) fn new(
        me: &str,
        incarnation: u128,
        members: Members,
        table: &Table,
        lease: Duration,
        now: Duration,
    ) -> Self {
        let mut node = Self {
            me: me.into(),
            replica: Replica::new(incarnation, lease, now),
            members: Arc::new(members),
            next_beat: now,
            swept: now,
            round: 0,
            pulls: BTreeMap::new(),
        };
        node.configure(table);
        node.start_pull();
        node
    }

    fn configure(&self, table: &Table) {
        table.set_nodes(self.members.incarnations.len().max(1));
        table.set_key_replicas(self.members.candidates.per_key());
        table.relink(|node| self.members.incarnation(node));
    }

    fn start_pull(&mut self) {
        self.round += 1;
        self.pulls = self.members.to_pull(&self.me).map(|c| (c.clone(), (0, None))).collect();
        if self.pulls.is_empty() {
            self.replica.pulled();
        }
    }

    /// Takes in the quota nodes a view shows, if they changed (§2.2, §2.6).
    pub(crate) fn see(&mut self, table: &Table, new: Members, now: Duration) {
        if *self.members == new {
            return;
        }
        let new = Arc::new(new);
        let old = std::mem::replace(&mut self.members, new.clone());
        let pull = self.replica.see(&self.me, &old, &new, now);
        self.configure(table);
        table.forget(|id, replica| new.candidates.serves(id, replica));
        if pull {
            self.start_pull();
        } else {
            // A candidate the view no longer shows, or shows unreachable, has nothing left to pull.
            self.pulls.retain(|node, _| new.to_pull(&self.me).any(|c| c == node));
            if self.pulls.is_empty() {
                self.replica.pulled();
            }
        }
    }

    /// One report cycle: the replica's tick, and per replica node its link and report of what changed, or a heartbeat.
    pub(crate) fn round(&mut self, table: &Table, now: Duration) -> Vec<(Arc<str>, usize, Report)> {
        self.replica.tick(now);
        let into = now.saturating_sub(self.swept);
        if into >= SWEEP_EVERY {
            table.sweep(SWEEP_EVERY, now);
            self.swept = if into >= 2 * SWEEP_EVERY { now } else { self.swept + SWEEP_EVERY };
        }
        table.sweep(now.saturating_sub(self.swept), now);
        table.reported(now);
        let mut by: BTreeMap<Arc<str>, Vec<Item>> = BTreeMap::new();
        let mut rep_buf = [None; Candidates::REGIONS];
        for item in table.dirty(now) {
            let n = self.members.candidates.replicas_into(item.id, &mut rep_buf);
            if n == 0 {
                continue;
            }
            for slot in &rep_buf[..n - 1] {
                let r = slot.expect("filled");
                if let Some(list) = by.get_mut(r) {
                    list.push(item.clone());
                } else {
                    by.insert(r.clone(), vec![item.clone()]);
                }
            }
            let last = rep_buf[n - 1].expect("filled");
            if let Some(list) = by.get_mut(last) {
                list.push(item);
            } else {
                by.insert(last.clone(), vec![item]);
            }
        }
        if now >= self.next_beat {
            self.next_beat = now + HEARTBEAT;
            for r in table.replicas() {
                by.entry(r).or_default();
            }
        }
        let incarnation = self.replica.incarnation;
        by.into_iter()
            .filter_map(|(r, items)| {
                let link = table.link(&r, self.members.incarnation(&r)?);
                let (seq, replica, acked) = table.send(link, now);
                Some((r, link, Report { incarnation, seq, replica, acked, items }))
            })
            .collect()
    }

    /// The pages to ask for now, of pull `round`: per candidate, where its page starts.
    pub(crate) fn pulls(&mut self, now: Duration) -> (u64, Vec<(Arc<str>, u64)>) {
        let mut asks = Vec::new();
        for (peer, (start, asked)) in &mut self.pulls {
            if asked.is_none_or(|at| now >= at + PATIENCE) {
                *asked = Some(now);
                asks.push((peer.clone(), *start));
            }
        }
        (self.round, asks)
    }

    /// `from`'s page of pull `round`, or `None` when `from` refused the pull for good: it has nothing this replica can
    /// take in.
    pub(crate) fn page(&mut self, from: &str, round: u64, page: Option<(Vec<Pulled>, Option<u64>)>, now: Duration) {
        let Some(ask) = self.pulls.get_mut(from).filter(|_| round == self.round) else { return };
        if let Some((rows, next)) = page {
            self.replica.absorb(rows, &self.members, now);
            if let Some(start) = next {
                *ask = (start, None);
                return;
            }
        }
        self.pulls.remove(from);
        if self.pulls.is_empty() {
            self.replica.pulled();
        }
    }

    /// Answers `node`'s report. Back from a pause before its next cycle, the replica goes quiet first (§2.6).
    pub(crate) fn answer(&mut self, node: &Arc<str>, report: &Report, now: Duration) -> Option<Grants> {
        self.woken(now).report(node, report, now)
    }

    /// Takes in `peer`'s acknowledgement of pushed grants, from its reply.
    pub(crate) fn ack(&mut self, peer: &Peer, replica: u128, acked: u64, now: Duration) {
        self.woken(now).ack(peer, replica, acked, now);
    }

    fn woken(&mut self, now: Duration) -> &mut Replica {
        if self.replica.paused(now) {
            self.replica.tick(now);
        }
        &mut self.replica
    }

    /// The grants the replica has to push, each to the process the view shows: this node's own are taken in at once,
    /// and their acknowledgement may free room to push to another. Returns those for other nodes.
    pub(crate) fn pushes(&mut self, table: &Table, now: Duration) -> Vec<(Peer, Grants)> {
        let (mut pushes, mut out) = (self.replica.pushes(now), Vec::new());
        while let Some((peer, grants)) = pushes.pop() {
            if self.members.incarnation(&peer.0) != Some(peer.1) {
                continue;
            }
            if peer.0 != self.me {
                out.push((peer, grants));
                continue;
            }
            let me = &*self.me;
            if let Some((replica, acked)) = table.pushed(me, &grants, |id| self.members.candidates.serves(id, me), now)
            {
                self.ack(&peer, replica, acked, now);
                pushes.extend(self.replica.pushes(now));
            }
        }
        out
    }

    /// A page of the rows of the keys `from` replicates, from `start` on, by the candidates `from` sent: this node's
    /// view may not show `from` yet, or still show a node that left, and would leave out keys `from` needs (§2.6).
    pub(crate) fn serve_pull(
        &self,
        from: &str,
        regions: Vec<Vec<Arc<str>>>,
        start: u64,
        now: Duration,
    ) -> (Vec<Pulled>, Option<u64>) {
        let theirs = self.members.candidates.of(regions);
        let mask = theirs.region_mask(from);
        if mask == 0 {
            return (Vec::new(), None);
        }
        self.replica.pull(start, MAX_ITEMS, |id| theirs.serves_masked(id, from, mask), now)
    }
}

/// Whether `id` was handed to this replica in a handover it is still pulling for.
fn handed(handed: &Option<(Arc<str>, Vec<Candidates>)>, id: u64) -> bool {
    handed.as_ref().is_some_and(|(me, before)| before.iter().any(|c| !c.serves(id, me)))
}

/// Each row's usage, and its demand unless it is not to be granted: its node is silent, or it went unused for long.
#[cfg(test)]
fn asks(key: &Key, peer_slots: &[Option<(Peer, PeerState)>], lease_ns: u64, now_ns: u64) -> Vec<(u64, Option<u64>)> {
    let ask = |row: &Row| {
        let u = row.used.at(now_ns);
        let quiet = u == 0 && now_ns >= row.reported.saturating_add(ROW_KEEP_NS);
        let live = peer_slots[row.peer.0 as usize].as_ref().is_some_and(|(_, p)| p.live(lease_ns, now_ns));
        // A node that asks reports every heartbeat: demand older than two was lost with a report, or pulled.
        let demand = if now_ns < row.reported.saturating_add(2 * HEARTBEAT_NS) { row.demand } else { 0 };
        (u, (live && !quiet).then_some(demand))
    };
    key.rows().iter().map(ask).collect()
}

/// Moves `id`'s grants towards the plan, a change first carried by grants message `next`. The sum over nodes of
/// `max(usage, held)` stays within the limit: a lower is sent at once, a raise only as far as there is room, and a node
/// silent for a lease counts its usage alone. A raise grows from what the node holds, or from its usage while the sum
/// is within the limit: usage over it, taken on the fallback or charged, would otherwise turn into a grant that
/// outlives it. Room short of every raise is split max-min fair, as the limit is: handed out in node order, it went to
/// the first rows while a node that went silent held its grant, and the last node, refused by this replica, admitted
/// nothing on the smallest grant for as long, in the World. Where a row that wants more, by its demand or by usage over
/// its grant, is left short of its plan, the nodes holding a lower not yet acknowledged are pushed it, so that the room
/// comes back within a round trip and not at their next heartbeat; and a raise of a row that wants it is pushed too.
#[allow(clippy::too_many_arguments)]
fn regrant_key(
    key: &mut Key,
    peer_slots: &mut [Option<(Peer, PeerState)>],
    old_held: &BTreeMap<(u64, PeerId), u64>,
    id: u64,
    lease_ns: u64,
    next_rel: u32,
    now_ns: u64,
    skip_fresh_pid: Option<PeerId>,
) {
    let len = key.rows_len();
    if len == 0 {
        return;
    }
    if len == 1 {
        let key_max = key.max();
        let row = &mut key.rows_mut()[0];
        let Some((_, p)) = peer_slots[row.peer.0 as usize].as_mut() else { return };
        if !p.live(lease_ns, now_ns) {
            return;
        }
        let u = row.used.at(now_ns);
        let quiet = u == 0 && now_ns >= row.reported.saturating_add(ROW_KEEP_NS);
        let target = if quiet { 0 } else { key_max };
        let demand = if now_ns < row.reported.saturating_add(2 * HEARTBEAT_NS) { row.demand } else { 0 };
        let held = row.held(id, old_held);
        let have = u.max(held);
        let (room, fits) = (key_max.saturating_sub(have), have <= key_max);
        let wants = !quiet && (demand > 0 || u > row.grant);
        let base = if fits { have } else { held };
        let grant = if target < row.grant { target } else { target.min(base.saturating_add(room)).max(row.grant) };
        let short = wants && grant < target;
        if grant != row.grant {
            p.push |= wants && grant > row.grant;
            row.grant = grant;
            row.held1 = row.held1.max(grant);
            row.changed = next_rel;
            if skip_fresh_pid == Some(row.peer) {
                p.mark_pending(row, id);
            } else {
                p.mark_fresh(row, id);
            }
        }
        if short && row.held(id, old_held) > row.grant {
            p.push = true;
        }
        return;
    }
    const STACK: usize = 32;
    let mut asks_s = [(0u64, None::<u64>); STACK];
    let mut plan_s = [0u64; STACK];
    let mut raise_s = [(0u64, None::<u64>); STACK];
    let mut shares_s = [0u64; STACK];
    let mut live_s = [false; STACK];
    let mut have_s = [0u64; STACK];

    let mut asks_v = Vec::new();
    let mut plan_v = Vec::new();
    let mut raise_v = Vec::new();
    let mut shares_v = Vec::new();
    let mut live_v = Vec::new();
    let mut have_v = Vec::new();

    let (asks, plan, raises, shares, lives, haves) = if len <= STACK {
        (
            &mut asks_s[..len],
            &mut plan_s[..len],
            &mut raise_s[..len],
            &mut shares_s[..len],
            &mut live_s[..len],
            &mut have_s[..len],
        )
    } else {
        asks_v.resize(len, (0, None));
        plan_v.resize(len, 0);
        raise_v.resize(len, (0, None));
        shares_v.resize(len, 0);
        live_v.resize(len, false);
        have_v.resize(len, 0);
        (
            asks_v.as_mut_slice(),
            plan_v.as_mut_slice(),
            raise_v.as_mut_slice(),
            shares_v.as_mut_slice(),
            live_v.as_mut_slice(),
            have_v.as_mut_slice(),
        )
    };

    let key_max = key.max();
    let rows = key.rows();
    let mut total = 0u64;
    for (i, row) in rows.iter().enumerate() {
        let u = row.used.at(now_ns);
        let quiet = u == 0 && now_ns >= row.reported.saturating_add(ROW_KEEP_NS);
        let is_live = peer_slots[row.peer.0 as usize].as_ref().is_some_and(|(_, p)| p.live(lease_ns, now_ns));
        let demand = if now_ns < row.reported.saturating_add(2 * HEARTBEAT_NS) { row.demand } else { 0 };
        asks[i] = (u, (is_live && !quiet).then_some(demand));
        lives[i] = is_live;
        let have = u.max(row.held(id, old_held));
        haves[i] = have;
        total = total.saturating_add(if is_live { have } else { u });
    }
    targets_into(key_max, asks, plan);
    let (mut room, fits) = (key_max.saturating_sub(total), total <= key_max);
    for (i, row) in rows.iter().enumerate() {
        let target = plan[i];
        raises[i] = (0, (lives[i] && target >= row.grant).then(|| target.saturating_sub(haves[i])));
    }
    targets_into(room, raises, shares);
    let mut short = false;
    for (i, row) in key.rows_mut().iter_mut().enumerate() {
        if !lives[i] {
            continue;
        }
        let Some((_, p)) = peer_slots[row.peer.0 as usize].as_mut() else { continue };
        let (u, d) = asks[i];
        let target = plan[i];
        let share = shares[i];
        let have = haves[i];
        let wants = d.is_some_and(|d| d > 0 || u > row.grant);
        let base = if fits { have } else { row.held(id, old_held) };
        let grant =
            if target < row.grant { target } else { target.min(base.saturating_add(share.min(room))).max(row.grant) };
        room -= grant.saturating_sub(have);
        short |= wants && grant < target;
        if grant != row.grant {
            p.push |= wants && grant > row.grant;
            row.grant = grant;
            row.held1 = row.held1.max(grant);
            row.changed = next_rel;
            if skip_fresh_pid == Some(row.peer) {
                p.mark_pending(row, id);
            } else {
                p.mark_fresh(row, id);
            }
        }
    }
    if short {
        for (i, row) in key.rows().iter().enumerate() {
            if lives[i]
                && row.held(id, old_held) > row.grant
                && let Some((_, p)) = peer_slots[row.peer.0 as usize].as_mut()
            {
                p.push = true;
            }
        }
    }
}

#[cfg(test)]
mod tests;
