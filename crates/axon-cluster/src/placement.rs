use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::hash::{Hash, Hasher};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use axon::trace::mix;
use parking_lot::RwLock;

use crate::discovery::NodeRecord;
use crate::membership::{Member, View};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Strategy {
    /// Any eligible node, chosen at random.
    #[default]
    Any,
    /// Probes two random eligible nodes and takes the one running fewer actors (or reporting lower custom load).
    LeastLoaded,
    /// Round-robin over eligible nodes, per calling node.
    Spread,
    /// Picks among eligible nodes whose measured round-trip time is within `slack` of the lowest measured RTT,
    /// falling back to any eligible node when no RTT sample is available yet.
    Nearest { slack: Duration },
    /// Ranks eligible nodes consistently by rendezvous hash and distributes across the top `k` candidates
    /// (clamped to at least 1), preserving affinity without extra load-probe round trips.
    RendezvousTopK { k: usize },
}

/// Which nodes may host an actor. Labels are matched against node metadata; principal patterns are
/// matched against verified TLS peer principals in the view (never self-asserted metadata). Keyed spawns
/// ignore `strategy`: the owner is always the rendezvous winner, so every node agrees on it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Placement {
    pub required: BTreeMap<String, String>,
    /// Among eligible nodes, those matching the most preferred labels win.
    pub preferred: BTreeMap<String, String>,
    /// When non-empty, target nodes must hold a verified peer principal matching at least one pattern
    /// (`axon_net::PeerPrincipal::matches`).
    pub required_principals: BTreeSet<String>,
    pub strategy: Strategy,
}

impl Placement {
    pub fn require(mut self, label: impl Into<String>, value: impl Into<String>) -> Self {
        self.required.insert(label.into(), value.into());
        self
    }

    pub fn prefer(mut self, label: impl Into<String>, value: impl Into<String>) -> Self {
        self.preferred.insert(label.into(), value.into());
        self
    }

    /// Requires target nodes to hold a verified TLS principal matching `pattern`
    /// (exact match, trailing `*` prefix wildcard, or leading `*.` DNS wildcard).
    /// Calling this multiple times permits any matching pattern in the set.
    pub fn require_principal(mut self, pattern: impl Into<String>) -> Self {
        self.required_principals.insert(pattern.into());
        self
    }

    pub fn strategy(mut self, strategy: Strategy) -> Self {
        self.strategy = strategy;
        self
    }

    /// Whether `node` carries every `required` label and, when `required_principals` is non-empty,
    /// holds a verified peer principal in `view` matching at least one required pattern.
    pub(crate) fn admits_in(&self, view: &View, node: &NodeRecord) -> bool {
        if !node.has_labels(&self.required) {
            return false;
        }
        if self.required_principals.is_empty() {
            return true;
        }
        view.principal(&node.id).is_some_and(|p| self.required_principals.iter().any(|pat| p.matches(pat)))
    }

    /// Available members advertising `kind` that satisfy the labels and principal requirements. Of those, the ones that advertise it leased
    /// when any member that satisfies the labels and is not leaving does, reachable or not
    /// ([`NodeRecord::kind_leased`](crate::NodeRecord::kind_leased)), so that a key runs under a lease or by the view,
    /// never both: a leased node cut from this one still holds its keys' leases. Of those, only the ones that serve
    /// the most of the schemas the others' own callers use: in a rolling upgrade, the nodes that serve the old schema
    /// beside the new one, so every caller reaches a key placed there. Every node reads the same view, so all pick the
    /// same.
    pub fn candidates<'a>(&self, view: &'a View, kind: &str) -> Vec<&'a Member> {
        let known = view.known(kind, self);
        let mut out = Vec::with_capacity(known.len());
        for &(idx, _) in known.iter() {
            out.push(&view.members[idx]);
        }
        out
    }

    /// Indices into `view.members` of [`Self::candidates`], avoiding per-member `Vec<u16>` schema allocations.
    pub(crate) fn candidate_indices(&self, view: &View, kind: &str) -> Vec<usize> {
        let mut leased = false;
        let mut advertised: Vec<(usize, &str, bool)> = Vec::new();
        for (idx, m) in view.members.iter().enumerate() {
            if m.record.draining() || !self.admits_in(view, &m.record) {
                continue;
            }
            let Some((schemas, is_leased)) = m.record.kind_raw(kind) else { continue };
            if is_leased {
                leased = true;
            }
            if m.reachable {
                advertised.push((idx, schemas, is_leased));
            }
        }
        advertised.retain(|&(_, _, is_leased)| is_leased == leased);
        if advertised.is_empty() {
            return Vec::new();
        }
        // Collect distinct caller-own schemas (first schema in each eligible member's entry).
        let mut own_inline = [0u16; 8];
        let mut own_len = 0usize;
        let mut own_overflow: Vec<u16> = Vec::new();
        for &(_, schemas, _) in &advertised {
            if let Some(first) = schemas.split('+').filter_map(|s| s.parse::<u16>().ok()).next() {
                if own_len < own_inline.len() {
                    if !own_inline[..own_len].contains(&first) {
                        own_inline[own_len] = first;
                        own_len += 1;
                    }
                } else if !own_inline.contains(&first) && !own_overflow.contains(&first) {
                    own_overflow.push(first);
                }
            }
        }
        let spoken = |schemas: &str| -> usize {
            let has = |target: u16| schemas.split('+').filter_map(|s| s.parse::<u16>().ok()).any(|s| s == target);
            let mut count = 0usize;
            for &s in &own_inline[..own_len] {
                if has(s) {
                    count += 1;
                }
            }
            for &s in &own_overflow {
                if has(s) {
                    count += 1;
                }
            }
            count
        };
        let mut most = 0usize;
        let mut scored: Vec<(usize, usize)> = Vec::with_capacity(advertised.len());
        for &(idx, schemas, _) in &advertised {
            let sp = spoken(schemas);
            if sp > most {
                most = sp;
            }
            scored.push((idx, sp));
        }
        if self.preferred.is_empty() {
            return scored.into_iter().filter(|&(_, sp)| sp == most).map(|(idx, _)| idx).collect();
        }
        let preferred_score = |idx: usize| -> usize {
            let rec = &view.members[idx].record;
            self.preferred.iter().filter(|(k, v)| rec.label(k) == Some(v.as_str())).count()
        };
        let mut best = 0usize;
        let mut out: Vec<usize> = Vec::with_capacity(scored.len());
        for (idx, sp) in scored {
            if sp != most {
                continue;
            }
            let pref = preferred_score(idx);
            if pref > best {
                best = pref;
                out.clear();
                out.push(idx);
            } else if pref == best {
                out.push(idx);
            }
        }
        out
    }
}

/// Cached candidates and admitted node sets for one view, each worked out once per distinct query.
/// A clone starts empty, since a view is cloned only to be changed.
#[derive(Default)]
pub(crate) struct Candidates {
    maps: RwLock<CandidateMaps>,
    /// Fast-path cache for admitted nodes when both `required` and `required_principals` are empty.
    all_admitted: OnceLock<Arc<AdmittedSet>>,
    /// Indices of `!m.available()` members in `View::members`, worked out once on first `unavailable_ahead`.
    unavailable: OnceLock<Box<[usize]>>,
}

/// Contiguously packed admitted node ids for cache-friendly rendezvous scoring.
pub(crate) struct AdmittedSet {
    pub(crate) nodes: Arc<[Arc<str>]>,
    packed: Box<[u8]>,
    spans: Box<[(u32, u16)]>,
    /// Pre-packed little-endian 8-byte words when every node id has exact length 8 bytes.
    packed_u64: Box<[u64]>,
}

impl AdmittedSet {
    fn from_nodes(nodes: Arc<[Arc<str>]>) -> Self {
        let total_bytes: usize = nodes.iter().map(|n| n.len()).sum();
        let can_pack = total_bytes <= u32::MAX as usize && nodes.iter().all(|n| n.len() <= u16::MAX as usize);
        if !can_pack {
            return Self { nodes, packed: Box::new([]), spans: Box::new([]), packed_u64: Box::new([]) };
        }
        let all_len_8 = !nodes.is_empty() && nodes.iter().all(|n| n.len() == 8);
        if all_len_8 {
            let mut words = Vec::with_capacity(nodes.len());
            for n in nodes.iter() {
                let bytes: [u8; 8] = n.as_bytes().try_into().expect("checked len == 8");
                words.push(u64::from_le_bytes(bytes));
            }
            return Self { nodes, packed: Box::new([]), spans: Box::new([]), packed_u64: words.into_boxed_slice() };
        }
        let mut packed = Vec::with_capacity(total_bytes);
        let mut spans = Vec::with_capacity(nodes.len());
        for n in nodes.iter() {
            let off = packed.len() as u32;
            let len = n.len() as u16;
            packed.extend_from_slice(n.as_bytes());
            spans.push((off, len));
        }
        Self { nodes, packed: packed.into_boxed_slice(), spans: spans.into_boxed_slice(), packed_u64: Box::new([]) }
    }

    /// Ranks all admitted nodes into `dst` (which must have length `self.nodes.len() <= 40`), storing
    /// `(!score, !(idx as u32))` sorted highest rendezvous rank first without heap allocation.
    #[inline]
    pub(crate) fn order_indices_inline(&self, prefix: u64, dst: &mut [(u64, u32)]) {
        debug_assert_eq!(dst.len(), self.nodes.len());
        self.fill_scores(prefix, dst);
        dst.sort_unstable();
    }

    /// Ranks all admitted nodes for a precomputed `(scope, key)` FNV prefix, highest rendezvous rank first.
    pub(crate) fn order_with_prefix(&self, prefix: u64) -> Vec<Arc<str>> {
        let n = self.nodes.len();
        if n <= 1 {
            return self.nodes.to_vec();
        }
        if n <= 40 {
            let mut buf = [(0u64, 0u32); 40];
            self.fill_scores(prefix, &mut buf[..n]);
            buf[..n].sort_unstable();
            let mut out = Vec::with_capacity(n);
            for &(_, inv_idx) in &buf[..n] {
                out.push(self.nodes[(!inv_idx) as usize].clone());
            }
            return out;
        }
        if n <= 96 {
            let mut buf = [(0u64, 0u32); 96];
            self.fill_scores(prefix, &mut buf[..n]);
            let mut out_buf = [(0u64, 0u32); 96];
            bucket_sort_64(&buf[..n], &mut out_buf[..n]);
            let mut out = Vec::with_capacity(n);
            for &(_, inv_idx) in &out_buf[..n] {
                out.push(self.nodes[(!inv_idx) as usize].clone());
            }
            return out;
        }
        if n <= 256 {
            let mut buf = [(0u64, 0u32); 256];
            self.fill_scores(prefix, &mut buf[..n]);
            let mut out_buf = [(0u64, 0u32); 256];
            bucket_sort_64(&buf[..n], &mut out_buf[..n]);
            let mut out = Vec::with_capacity(n);
            for &(_, inv_idx) in &out_buf[..n] {
                out.push(self.nodes[(!inv_idx) as usize].clone());
            }
            return out;
        }
        let mut ranked = vec![(0u64, 0u32); n];
        self.fill_scores(prefix, &mut ranked);
        ranked.sort_unstable();
        let mut out = Vec::with_capacity(n);
        for (_, inv_idx) in ranked {
            out.push(self.nodes[(!inv_idx) as usize].clone());
        }
        out
    }

    /// Computes `(!score, !(idx as u32))` for every node using 4-way interleaved FNV-1a + splitmix64.
    /// Since `self.nodes` is sorted ascending by node id, ascending `(!score, !idx)` matches descending `(score, node_id)`.
    #[inline]
    fn fill_scores(&self, prefix: u64, dst: &mut [(u64, u32)]) {
        let n = self.nodes.len();
        if !self.packed_u64.is_empty() {
            let words = &self.packed_u64;
            let mut i = 0usize;
            while i + 4 <= n {
                let (mut w0, mut w1, mut w2, mut w3) = (words[i], words[i + 1], words[i + 2], words[i + 3]);
                let (mut h0, mut h1, mut h2, mut h3) = (prefix, prefix, prefix, prefix);
                for _ in 0..8 {
                    h0 = (h0 ^ (w0 & 0xff)).wrapping_mul(FNV_PRIME);
                    h1 = (h1 ^ (w1 & 0xff)).wrapping_mul(FNV_PRIME);
                    h2 = (h2 ^ (w2 & 0xff)).wrapping_mul(FNV_PRIME);
                    h3 = (h3 ^ (w3 & 0xff)).wrapping_mul(FNV_PRIME);
                    w0 >>= 8;
                    w1 >>= 8;
                    w2 >>= 8;
                    w3 >>= 8;
                }
                dst[i] = (!mix(h0), !(i as u32));
                dst[i + 1] = (!mix(h1), !((i + 1) as u32));
                dst[i + 2] = (!mix(h2), !((i + 2) as u32));
                dst[i + 3] = (!mix(h3), !((i + 3) as u32));
                i += 4;
            }
            while i < n {
                let mut w = words[i];
                let mut h = prefix;
                for _ in 0..8 {
                    h = (h ^ (w & 0xff)).wrapping_mul(FNV_PRIME);
                    w >>= 8;
                }
                dst[i] = (!mix(h), !(i as u32));
                i += 1;
            }
            return;
        }
        let packed = &self.packed;
        let spans = &self.spans;
        if spans.is_empty() {
            for (i, node) in self.nodes.iter().enumerate() {
                dst[i] = (!mix(fnv_slice(prefix, node.as_bytes())), !(i as u32));
            }
            return;
        }
        let mut i = 0usize;
        while i + 4 <= n {
            let (o0, l0) = spans[i];
            let (o1, l1) = spans[i + 1];
            let (o2, l2) = spans[i + 2];
            let (o3, l3) = spans[i + 3];
            let s0 = &packed[o0 as usize..o0 as usize + l0 as usize];
            let s1 = &packed[o1 as usize..o1 as usize + l1 as usize];
            let s2 = &packed[o2 as usize..o2 as usize + l2 as usize];
            let s3 = &packed[o3 as usize..o3 as usize + l3 as usize];
            let (h0, h1, h2, h3) = score4(prefix, s0, s1, s2, s3);
            dst[i] = (!h0, !(i as u32));
            dst[i + 1] = (!h1, !((i + 1) as u32));
            dst[i + 2] = (!h2, !((i + 2) as u32));
            dst[i + 3] = (!h3, !((i + 3) as u32));
            i += 4;
        }
        while i < n {
            let (o, l) = spans[i];
            let s = &packed[o as usize..o as usize + l as usize];
            dst[i] = (!mix(fnv_slice(prefix, s)), !(i as u32));
            i += 1;
        }
    }
}

/// 6-bit MSB bucket distribution + tiny insertion sort per bucket for `40 < n <= 256`.
#[inline]
fn bucket_sort_64(src: &[(u64, u32)], dst: &mut [(u64, u32)]) {
    const BUCKETS: usize = 64;
    let mut counts = [0u16; BUCKETS];
    for &(k, _) in src {
        counts[(k >> 58) as usize] += 1;
    }
    let mut starts = [0u16; BUCKETS];
    let mut sum = 0u16;
    for b in 0..BUCKETS {
        starts[b] = sum;
        sum += counts[b];
    }
    let mut cursors = starts;
    for &item in src {
        let b = (item.0 >> 58) as usize;
        let p = cursors[b] as usize;
        dst[p] = item;
        cursors[b] = (p + 1) as u16;
    }
    for b in 0..BUCKETS {
        let s = starts[b] as usize;
        let e = cursors[b] as usize;
        if e - s > 1 {
            for idx in (s + 1)..e {
                let val = dst[idx];
                let mut j = idx;
                while j > s && dst[j - 1] > val {
                    dst[j] = dst[j - 1];
                    j -= 1;
                }
                dst[j] = val;
            }
        }
    }
}

#[derive(Default)]
struct CandidateMaps {
    known: HashMap<u64, Vec<KnownEntry>, axon::IdHash>,
    known_count: usize,
    admitted: HashMap<u64, Vec<AdmittedEntry>, axon::IdHash>,
    admitted_count: usize,
}

/// Cached candidate `(member_index, node_id)` slice for a `(kind, required, preferred)` triple.
type KnownNodes = Arc<[(usize, Arc<str>)]>;

struct KnownEntry {
    kind: Box<str>,
    required: BTreeMap<String, String>,
    preferred: BTreeMap<String, String>,
    required_principals: BTreeSet<String>,
    nodes: KnownNodes,
}

struct AdmittedEntry {
    required: BTreeMap<String, String>,
    required_principals: BTreeSet<String>,
    set: Arc<AdmittedSet>,
}

const MAX_CACHED_CANDIDATES: usize = 1024;

#[derive(Default)]
struct FastKeyHasher(u64);

impl Hasher for FastKeyHasher {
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

    #[inline]
    fn write_usize(&mut self, i: usize) {
        const K: u64 = 0x517c_c1b7_2722_0a95;
        self.0 = (self.0.rotate_left(5) ^ (i as u64)).wrapping_mul(K);
    }
}

#[inline]
fn hash_known(kind: &str, placement: &Placement) -> u64 {
    let mut h = FastKeyHasher::default();
    kind.hash(&mut h);
    placement.required.hash(&mut h);
    placement.preferred.hash(&mut h);
    placement.required_principals.hash(&mut h);
    h.finish()
}

#[inline]
fn hash_required(required: &BTreeMap<String, String>, required_principals: &BTreeSet<String>) -> u64 {
    let mut h = FastKeyHasher::default();
    required.hash(&mut h);
    required_principals.hash(&mut h);
    h.finish()
}

impl std::fmt::Debug for Candidates {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Candidates(..)")
    }
}

impl Clone for Candidates {
    fn clone(&self) -> Self {
        Self::default()
    }
}

impl View {
    /// [`rendezvous`] over [`Placement::candidates`].
    pub(crate) fn owner(&self, kind: &str, key: &str, placement: &Placement) -> Option<&str> {
        self.owner_past(kind, key, placement, &[])
    }

    /// [`Self::owner`] returning a cached `Arc<str>` with zero heap allocation on cache hit.
    pub(crate) fn owner_arc(&self, kind: &str, key: &str, placement: &Placement) -> Option<Arc<str>> {
        self.owner_past_arc(kind, key, placement, &[])
    }

    /// The owner were the nodes `passed` gone: the next of the rendezvous order, which a keyed start falls through.
    pub(crate) fn owner_past(&self, kind: &str, key: &str, placement: &Placement, passed: &[String]) -> Option<&str> {
        let nodes = self.known(kind, placement);
        let prefix = prefix(kind, key);
        let best = nodes
            .iter()
            .filter(|(_, n)| passed.is_empty() || !passed.iter().any(|p| p.as_str() == n.as_ref()))
            .max_by_key(|(_, n)| rank(prefix, n))
            .map(|&(idx, _)| idx);
        best.map(|idx| self.members[idx].record.id.as_str())
    }

    /// [`Self::owner_past`] returning a cached `Arc<str>` without re-allocating the node id.
    pub(crate) fn owner_past_arc(
        &self,
        kind: &str,
        key: &str,
        placement: &Placement,
        passed: &[String],
    ) -> Option<Arc<str>> {
        let nodes = self.known(kind, placement);
        let prefix = prefix(kind, key);
        nodes
            .iter()
            .filter(|(_, n)| passed.is_empty() || !passed.iter().any(|p| p.as_str() == n.as_ref()))
            .max_by_key(|(_, n)| rank(prefix, n))
            .map(|(_, n)| n.clone())
    }

    /// Whether `node` advertises `kind` leased: a caller walks past it as past a leased owner.
    pub(crate) fn leases(&self, node: &str, kind: &str) -> bool {
        self.get(node).and_then(|m| m.record.kind_leased(kind)) == Some(true)
    }

    /// The members advertising `kind` that this view finds unavailable and that would rank ahead of `node` for the
    /// key: a node whose view still has them skips them for this caller.
    pub(crate) fn unavailable_ahead(&self, kind: &str, key: &str, node: &str) -> Vec<String> {
        let unavail = self
            .candidates
            .unavailable
            .get_or_init(|| self.members.iter().enumerate().filter(|(_, m)| !m.available()).map(|(i, _)| i).collect());
        if unavail.is_empty() {
            return Vec::new();
        }
        let prefix = prefix(kind, key);
        let at = rank(prefix, node);
        unavail
            .iter()
            .map(|&i| &self.members[i])
            .filter(|m| rank(prefix, &m.record.id) > at && m.record.has_kind(kind))
            .map(|m| m.record.id.clone())
            .collect()
    }

    /// Cached `(member_index, node_id)` slice for `(kind, placement.required, placement.preferred, placement.required_principals)`.
    fn known(&self, kind: &str, placement: &Placement) -> KnownNodes {
        let h = hash_known(kind, placement);
        {
            let maps = self.candidates.maps.read();
            if let Some(bucket) = maps.known.get(&h) {
                for entry in bucket {
                    if &*entry.kind == kind
                        && entry.required == placement.required
                        && entry.preferred == placement.preferred
                        && entry.required_principals == placement.required_principals
                    {
                        return entry.nodes.clone();
                    }
                }
            }
        }
        let nodes: KnownNodes = placement
            .candidate_indices(self, kind)
            .into_iter()
            .map(|idx| (idx, Arc::<str>::from(self.members[idx].record.id.as_str())))
            .collect();
        let mut maps = self.candidates.maps.write();
        if let Some(bucket) = maps.known.get(&h) {
            for entry in bucket {
                if &*entry.kind == kind
                    && entry.required == placement.required
                    && entry.preferred == placement.preferred
                    && entry.required_principals == placement.required_principals
                {
                    return entry.nodes.clone();
                }
            }
        }
        if maps.known_count < MAX_CACHED_CANDIDATES {
            maps.known_count += 1;
            maps.known.entry(h).or_default().push(KnownEntry {
                kind: kind.into(),
                required: placement.required.clone(),
                preferred: placement.preferred.clone(),
                required_principals: placement.required_principals.clone(),
                nodes: nodes.clone(),
            });
        }
        nodes
    }

    /// Cached sorted admitted node ids for `placement.required` and `placement.required_principals`.
    #[inline]
    pub(crate) fn admitted_cached(&self, placement: &Placement) -> Arc<[Arc<str>]> {
        self.admitted_set_cached(placement).nodes.clone()
    }

    /// Cached packed admitted node set for `placement.required` and `placement.required_principals`.
    #[inline]
    pub(crate) fn admitted_set_cached(&self, placement: &Placement) -> Arc<AdmittedSet> {
        if placement.required.is_empty() && placement.required_principals.is_empty() {
            return self
                .candidates
                .all_admitted
                .get_or_init(|| {
                    let nodes: Arc<[Arc<str>]> =
                        self.admitted(placement).map(|m| Arc::<str>::from(m.record.id.as_str())).collect();
                    Arc::new(AdmittedSet::from_nodes(nodes))
                })
                .clone();
        }
        let h = hash_required(&placement.required, &placement.required_principals);
        {
            let maps = self.candidates.maps.read();
            if let Some(bucket) = maps.admitted.get(&h) {
                for entry in bucket {
                    if entry.required == placement.required
                        && entry.required_principals == placement.required_principals
                    {
                        return entry.set.clone();
                    }
                }
            }
        }
        let nodes: Arc<[Arc<str>]> = self.admitted(placement).map(|m| Arc::<str>::from(m.record.id.as_str())).collect();
        let set = Arc::new(AdmittedSet::from_nodes(nodes));
        let mut maps = self.candidates.maps.write();
        if let Some(bucket) = maps.admitted.get(&h) {
            for entry in bucket {
                if entry.required == placement.required && entry.required_principals == placement.required_principals {
                    return entry.set.clone();
                }
            }
        }
        if maps.admitted_count < MAX_CACHED_CANDIDATES {
            maps.admitted_count += 1;
            maps.admitted.entry(h).or_default().push(AdmittedEntry {
                required: placement.required.clone(),
                required_principals: placement.required_principals.clone(),
                set: set.clone(),
            });
        }
        set
    }
}

/// Precomputed FNV-1a prefix for the empty scope `""` followed by a zero separator byte.
pub(crate) const EMPTY_SCOPE_PREFIX: u64 = FNV_OFFSET.wrapping_mul(FNV_PRIME);

/// Precomputes the FNV-1a prefix for `scope` followed by a zero separator byte.
#[inline]
pub(crate) fn scope_prefix(scope: &str) -> u64 {
    fnv_byte(fnv_slice(FNV_OFFSET, scope.as_bytes()), 0)
}

/// Extends a precomputed `scope_prefix` with `key` and a zero separator byte.
#[inline]
pub(crate) fn key_prefix_from(scope_prefix: u64, key: &str) -> u64 {
    fnv_byte(fnv_slice(scope_prefix, key.as_bytes()), 0)
}

/// [`hash`] of `kind`, `key` and a node id, in two steps: FNV reads a byte at a time, so the kind and key are hashed
/// once for all the nodes.
#[inline]
fn prefix(kind: &str, key: &str) -> u64 {
    key_prefix_from(scope_prefix(kind), key)
}

#[inline]
fn score(prefix: u64, node: &str) -> u64 {
    mix(fnv_slice(prefix, node.as_bytes()))
}

const FNV_PRIME: u64 = 0x0100_0000_01b3;

/// Computes four independent FNV-1a + splitmix64 scores in parallel to exploit instruction-level parallelism.
#[inline]
fn score4(prefix: u64, s0: &[u8], s1: &[u8], s2: &[u8], s3: &[u8]) -> (u64, u64, u64, u64) {
    let min_len = s0.len().min(s1.len()).min(s2.len()).min(s3.len());
    let (mut h0, mut h1, mut h2, mut h3) = (prefix, prefix, prefix, prefix);
    for i in 0..min_len {
        h0 = (h0 ^ s0[i] as u64).wrapping_mul(FNV_PRIME);
        h1 = (h1 ^ s1[i] as u64).wrapping_mul(FNV_PRIME);
        h2 = (h2 ^ s2[i] as u64).wrapping_mul(FNV_PRIME);
        h3 = (h3 ^ s3[i] as u64).wrapping_mul(FNV_PRIME);
    }
    if s0.len() > min_len {
        h0 = fnv_slice(h0, &s0[min_len..]);
    }
    if s1.len() > min_len {
        h1 = fnv_slice(h1, &s1[min_len..]);
    }
    if s2.len() > min_len {
        h2 = fnv_slice(h2, &s2[min_len..]);
    }
    if s3.len() > min_len {
        h3 = fnv_slice(h3, &s3[min_len..]);
    }
    (mix(h0), mix(h1), mix(h2), mix(h3))
}

#[inline]
pub(crate) fn fnv_slice(mut h: u64, bytes: &[u8]) -> u64 {
    for &byte in bytes {
        h = (h ^ byte as u64).wrapping_mul(FNV_PRIME);
    }
    h
}

#[inline]
fn fnv_byte(h: u64, byte: u8) -> u64 {
    (h ^ byte as u64).wrapping_mul(FNV_PRIME)
}

/// FNV-1a from `seed`, finished with `mix`, as FNV's high bits mix poorly: the same on every node, whatever the process.
pub(crate) fn hash(seed: u64, bytes: impl Iterator<Item = u8>) -> u64 {
    mix(fnv(FNV_OFFSET ^ seed, bytes))
}

const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;

/// FNV-1a's rounds from `h`, unfinished.
pub(crate) fn fnv(mut h: u64, bytes: impl Iterator<Item = u8>) -> u64 {
    for byte in bytes {
        h = (h ^ byte as u64).wrapping_mul(FNV_PRIME);
    }
    h
}

/// Highest-random-weight owner: order-independent, and a membership change moves only the
/// keys whose winner changed.
pub fn rendezvous<'a>(kind: &str, key: &str, candidates: &[&'a Member]) -> Option<&'a Member> {
    let prefix = prefix(kind, key);
    let mut best: Option<(u64, &'a Member)> = None;
    let mut i = 0usize;
    let n = candidates.len();
    while i + 4 <= n {
        let (m0, m1, m2, m3) = (candidates[i], candidates[i + 1], candidates[i + 2], candidates[i + 3]);
        let (h0, h1, h2, h3) = score4(
            prefix,
            m0.record.id.as_bytes(),
            m1.record.id.as_bytes(),
            m2.record.id.as_bytes(),
            m3.record.id.as_bytes(),
        );
        for (h, m) in [(h0, m0), (h1, m1), (h2, m2), (h3, m3)] {
            if best.is_none_or(|(bh, bm)| h > bh || (h == bh && m.record.id > bm.record.id)) {
                best = Some((h, m));
            }
        }
        i += 4;
    }
    while i < n {
        let m = candidates[i];
        let h = score(prefix, &m.record.id);
        if best.is_none_or(|(bh, bm)| h > bh || (h == bh && m.record.id > bm.record.id)) {
            best = Some((h, m));
        }
        i += 1;
    }
    best.map(|(_, m)| m)
}

/// Every node ranked for `key`, first choice first: [`rendezvous`]'s order for no kind, so a node leaving moves only the
/// keys it led.
#[cfg(test)]
pub(crate) fn order<'a>(key: &str, nodes: impl Iterator<Item = &'a str>) -> Vec<&'a str> {
    let prefix = prefix("", key);
    let mut ranked: Vec<(u64, &'a str)> = nodes.map(|n| (score(prefix, n), n)).collect();
    ranked.sort_unstable_by(|a, b| b.0.cmp(&a.0).then_with(|| b.1.cmp(a.1)));
    ranked.into_iter().map(|(_, n)| n).collect()
}

/// Ranks a cached slice of `Arc<str>` node ids for `(scope, key)`, highest rendezvous rank first.
pub(crate) fn order_arcs_with(scope: &str, key: &str, nodes: &[Arc<str>]) -> Vec<Arc<str>> {
    let prefix = prefix(scope, key);
    let mut ranked: Vec<(u64, &Arc<str>)> = nodes.iter().map(|n| (score(prefix, n), n)).collect();
    ranked.sort_unstable_by(|a, b| b.0.cmp(&a.0).then_with(|| b.1.cmp(a.1)));
    ranked.into_iter().map(|(_, n)| n.clone()).collect()
}

/// A node's place in a key's order, highest first; the id breaks a tie.
#[inline]
fn rank(prefix: u64, node: &str) -> (u64, &str) {
    (score(prefix, node), node)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_packed_order_is_the_order_of_the_ids() {
        for (n, width) in [(1, 8), (5, 8), (40, 8), (41, 8), (97, 8), (256, 8), (300, 8), (7, 0), (60, 0), (257, 0)] {
            let nodes: Arc<[Arc<str>]> = (0..n)
                .map(|i| Arc::from(if width == 8 { format!("node-{i:03}") } else { format!("n{}", i * 37) }))
                .collect::<std::collections::BTreeSet<Arc<str>>>()
                .into_iter()
                .collect();
            let set = AdmittedSet::from_nodes(nodes.clone());
            for key in ["", "k", "route-key-0042", "a much longer key than the others"] {
                let got = set.order_with_prefix(key_prefix_from(EMPTY_SCOPE_PREFIX, key));
                assert_eq!(got, order_arcs_with("", key, &nodes), "{n} nodes, key {key:?}");
            }
        }
    }
    use crate::discovery::{KINDS, NodeRecord};

    fn view(nodes: &[(&str, &str)]) -> View {
        let members = nodes.iter().map(|(id, region)| {
            let metadata = [(KINDS.into(), "a,pricer".into()), ("region".into(), region.to_string())].into();
            let record = NodeRecord {
                id: id.to_string(),
                incarnation: 1,
                address: "127.0.0.1:1".parse().unwrap(),
                metadata,
                version: 0,
            };
            Member { record, reachable: true }
        });
        View { members: members.collect(), ..View::default() }
    }

    #[test]
    fn labels_filter_and_rendezvous_is_stable() {
        let full = view(&[("a", "eu"), ("b", "eu"), ("c", "us"), ("d", "us")]);
        let eu = Placement::default().require("region", "eu");
        assert_eq!(eu.candidates(&full, "pricer").len(), 2);
        assert!(eu.candidates(&full, "other").is_empty());
        assert_eq!(Placement::default().prefer("region", "us").candidates(&full, "pricer").len(), 2);
        assert_eq!(Placement::default().prefer("region", "mars").candidates(&full, "pricer").len(), 4);

        let any = Placement::default();
        let smaller = view(&[("a", "eu"), ("b", "eu"), ("c", "us")]);
        let (mut moved, mut per_node) = (0, std::collections::BTreeMap::<_, u32>::new());
        for i in 0..4000 {
            let key = format!("key-{i}");
            let before = &rendezvous("pricer", &key, &any.candidates(&full, "pricer")).unwrap().record.id;
            let after = &rendezvous("pricer", &key, &any.candidates(&smaller, "pricer")).unwrap().record.id;
            *per_node.entry(before.clone()).or_default() += 1;
            moved += (before != after) as u32;
            assert!(before == after || before == "d", "only the removed node's keys move");
        }
        assert!(per_node.values().all(|n| (800..1200).contains(n)), "{per_node:?}");
        assert!((800..1200).contains(&moved));
    }

    #[test]
    fn only_nodes_serving_every_callers_schema_of_a_kind_are_candidates() {
        let ids = |kinds: [&str; 3], kind| {
            let mut rolling = view(&[("a", "eu"), ("b", "eu"), ("c", "us")]);
            for (member, kinds) in rolling.members.iter_mut().zip(kinds) {
                member.record.metadata.insert(KINDS.into(), kinds.into());
            }
            Placement::default().candidates(&rolling, kind).iter().map(|m| m.record.id.clone()).collect::<Vec<_>>()
        };
        // b's callers use 2 and it serves 1 beside it: only b answers both.
        let one_step = ["a/1,pricer/1", "pricer/2+1", "pricer/1"];
        assert_eq!(ids(one_step, "pricer"), ["b"]);
        assert_eq!(ids(one_step, "a"), ["a"]);
        // b serves 2 before any caller uses it, so keys stay spread; then callers move to 2 where both are served.
        assert_eq!(ids(["pricer/1", "pricer/1+2", "pricer/1"], "pricer"), ["a", "b", "c"]);
        assert_eq!(ids(["pricer/1+2", "pricer/2+1", "pricer/1+2"], "pricer"), ["a", "b", "c"]);
        // Without `also`, neither build answers the other's callers: both stay candidates.
        assert_eq!(ids(["pricer/1", "pricer/2", "pricer/1"], "pricer"), ["a", "b", "c"]);
    }

    #[test]
    fn a_leased_node_this_one_cannot_reach_keeps_the_unleased_nodes_out() {
        let ids = |reachable: bool, placement: &Placement| {
            let mut mixed = view(&[("a", "eu"), ("b", "eu"), ("c", "us")]);
            for (member, kinds) in mixed.members.iter_mut().zip(["pricer/1", "pricer/1/u", "pricer/1/u"]) {
                member.record.metadata.insert(KINDS.into(), kinds.into());
            }
            mixed.members[0].reachable = reachable;
            placement.candidates(&mixed, "pricer").iter().map(|m| m.record.id.clone()).collect::<Vec<_>>()
        };
        let any = Placement::default();
        assert_eq!(ids(true, &any), ["a"]);
        // a may still run the keys under their leases: b and c would run them twice.
        assert!(ids(false, &any).is_empty());
        // A placement a's labels do not satisfy has only unleased nodes.
        assert_eq!(ids(false, &Placement::default().require("region", "us")), ["c"]);
    }

    #[test]
    fn a_view_places_every_key_as_its_candidates_do_and_a_changed_copy_works_them_out_again() {
        let placements = [
            Placement::default(),
            Placement::default().require("region", "eu"),
            Placement::default().require("region", "eu").strategy(Strategy::Spread),
            Placement::default().require("region", "us"),
            Placement::default().prefer("region", "us"),
            Placement::default().prefer("region", "mars"),
            Placement::default().require("region", "mars"),
        ];
        let agree = |view: &View| {
            for key in (0..100).map(|i| format!("key-{i}")) {
                for (kind, placement) in
                    ["pricer", "a", "other"].iter().flat_map(|k| placements.iter().map(move |p| (k, p)))
                {
                    let fresh = rendezvous(kind, &key, &placement.candidates(view, kind)).map(|m| m.record.id.as_str());
                    assert_eq!(view.owner(kind, &key, placement), fresh, "{kind}/{key} under {placement:?}");
                }
            }
        };
        let full = view(&[("a", "eu"), ("b", "eu"), ("c", "us"), ("d", "us")]);
        agree(&full);
        let mut without_d = full.clone();
        without_d.members[3].reachable = false;
        agree(&without_d);
        assert!((0..100).any(|i| full.owner("pricer", &format!("key-{i}"), &placements[0]) == Some("d")));
        // The owner past the nodes ahead of it is the owner once they are gone, and a caller that finds them gone
        // names them to the node it asks.
        for key in (0..100).map(|i| format!("key-{i}")) {
            let (mut fewer, mut passed) = (full.clone(), Vec::new());
            while let Some(node) = full.owner_past("pricer", &key, &placements[0], &passed).map(String::from) {
                assert_eq!(fewer.owner("pricer", &key, &placements[0]), Some(node.as_str()), "{key}: {passed:?}");
                let (mut ahead, mut gone) = (fewer.unavailable_ahead("pricer", &key, &node), passed.clone());
                ahead.sort();
                gone.sort();
                assert_eq!(ahead, gone, "{key}");
                fewer.members.iter_mut().find(|m| m.record.id == node).expect("a member").reachable = false;
                // A clone works the candidates out again.
                fewer = fewer.clone();
                passed.push(node);
            }
            assert_eq!(passed.len(), 4, "{key}");
        }
    }

    #[test]
    fn a_node_set_orders_a_key_alike_everywhere_and_a_leaver_moves_only_its_keys() {
        let (four, backwards, three) = (["a", "b", "c", "d"], ["d", "c", "b", "a"], ["a", "b", "c"]);
        let mut heads = BTreeMap::<&str, u32>::new();
        for key in (0..4000).map(|i| format!("key-{i}")) {
            let full = order(&key, four.into_iter());
            assert_eq!(full, order(&key, backwards.into_iter()), "{key}: the members' order changed it");
            *heads.entry(full[0]).or_default() += 1;
            let without_d: Vec<_> = full.iter().copied().filter(|&n| n != "d").collect();
            assert_eq!(order(&key, three.into_iter()), without_d, "{key}: d leaving moved another node");
        }
        assert!(heads.values().all(|n| (800..1200).contains(n)), "{heads:?}");
        assert_eq!(order("key", std::iter::empty()), Vec::<&str>::new());
    }

    #[test]
    fn every_version_scores_a_key_alike() {
        let score = score(prefix("account", "42"), "n1");
        assert_eq!(score, 0x4e53_4851_142c_5769, "nodes of two versions would place it apart");
        assert_eq!(score, hash(0, "account\x0042\x00n1".bytes()));
    }
}
