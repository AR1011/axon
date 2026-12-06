//! Who may do what, per principal: a verified TLS certificate principal (SPIFFE URI or DNS SAN)
//! when present, or the node id after its first DNS label otherwise.

use std::collections::HashMap;
use std::hash::{BuildHasher, Hasher};

use axon_net::Peer;

use crate::engine::{Action, Authorizer};

#[derive(Clone, Copy, Debug, Default)]
struct StrFxBuildHasher;

struct StrFxHasher(u64);

impl BuildHasher for StrFxBuildHasher {
    type Hasher = StrFxHasher;

    #[inline]
    fn build_hasher(&self) -> Self::Hasher {
        StrFxHasher(0)
    }
}

impl Hasher for StrFxHasher {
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
        let mut tail = 0u64;
        for &b in rem {
            tail = (tail << 8) | u64::from(b);
        }
        if !rem.is_empty() {
            h = (h.rotate_left(5) ^ tail).wrapping_mul(K);
        }
        self.0 = h;
    }
}

/// The principal a node id belongs to: the id after its first DNS label, so `n3.svc-a.example` is `svc-a.example`.
/// An id with no dot is its own principal. One wildcard certificate per deployable (`*.svc-a.example`) then binds
/// each of its nodes to the principal; under `SharedSecret` the id is a claim, and so is its principal.
#[inline]
pub fn principal(node_id: &str) -> &str {
    node_id.split_once('.').map_or(node_id, |(_, rest)| rest)
}

/// The start of a principal's grants: `Allow::call("jobs.").spawn("session")`.
pub enum Allow {}

impl Allow {
    /// Calls to every endpoint whose name starts with `prefix` (`"*"` for any).
    pub fn call(prefix: impl Into<String>) -> Grants {
        Grants::default().call(prefix)
    }

    /// Starting actors of `kind`, `*` for any.
    pub fn spawn(kind: impl Into<String>) -> Grants {
        Grants::default().spawn(kind)
    }

    /// Asking where a key of `kind` runs, `*` for any.
    pub fn watch(kind: impl Into<String>) -> Grants {
        Grants::default().watch(kind)
    }

    /// `access` to the streams of `namespace`, `*` for any: axon-stream's `Access`.
    pub fn stream<A: Into<u8>>(namespace: impl Into<String>, access: impl IntoIterator<Item = A>) -> Grants {
        Grants::default().stream(namespace, access)
    }
}

#[derive(Clone, Debug)]
struct StreamGrant {
    namespace: Box<str>,
    /// Bitmask for access codes `0..64` (covers all `axon_stream::Access` values in O(1)).
    low_mask: u64,
    /// Overflow access codes `>= 64`.
    high: Vec<u8>,
}

impl StreamGrant {
    fn new(namespace: String, access: impl IntoIterator<Item = u8>) -> Self {
        let mut low_mask = 0u64;
        let mut high = Vec::new();
        for a in access {
            if a < 64 {
                low_mask |= 1u64 << a;
            } else {
                high.push(a);
            }
        }
        Self { namespace: namespace.into_boxed_str(), low_mask, high }
    }

    #[inline]
    fn allows(&self, namespace: &str, access: u8) -> bool {
        if &*self.namespace != "*" && &*self.namespace != namespace {
            return false;
        }
        if access < 64 { (self.low_mask & (1u64 << access)) != 0 } else { self.high.contains(&access) }
    }
}

/// What one principal may do; [`Allow`] starts one.
#[derive(Clone, Debug, Default)]
pub struct Grants {
    calls: Vec<String>,
    spawns: Vec<String>,
    watches: Vec<String>,
    streams: Vec<StreamGrant>,
    has_axon_call: bool,
}

impl Grants {
    pub fn call(mut self, prefix: impl Into<String>) -> Self {
        let prefix = prefix.into();
        if prefix.starts_with("axon.") {
            self.has_axon_call = true;
        }
        self.calls.push(prefix);
        self
    }

    pub fn spawn(mut self, kind: impl Into<String>) -> Self {
        self.spawns.push(kind.into());
        self
    }

    pub fn watch(mut self, kind: impl Into<String>) -> Self {
        self.watches.push(kind.into());
        self
    }

    pub fn stream<A: Into<u8>>(mut self, namespace: impl Into<String>, access: impl IntoIterator<Item = A>) -> Self {
        self.streams.push(StreamGrant::new(namespace.into(), access.into_iter().map(Into::into)));
        self
    }

    fn merge(&mut self, more: Grants) {
        self.has_axon_call |= more.has_axon_call;
        self.calls.extend(more.calls);
        self.spawns.extend(more.spawns);
        self.watches.extend(more.watches);
        self.streams.extend(more.streams);
    }

    #[inline]
    fn names_axon(&self) -> bool {
        self.has_axon_call
    }

    #[inline]
    fn calls_explicit(&self, name: &str) -> bool {
        self.calls.iter().any(|p| p == "*" || name.starts_with(p.as_str()))
    }

    #[inline]
    fn allows_stream(&self, namespace: &str, access: u8) -> bool {
        self.streams.iter().any(|g| g.allows(namespace, access))
    }
}

#[inline]
fn names(kinds: &[String], kind: &str) -> bool {
    kinds.iter().any(|k| k == "*" || k == kind)
}

#[derive(Clone, Debug)]
enum WildcardKind {
    Any,
    Prefix(Box<str>),
    DnsSuffix(Box<str>),
    Literal,
}

#[derive(Clone, Debug)]
struct WildcardRule {
    pattern: Box<str>,
    kind: WildcardKind,
    grants: Grants,
}

impl WildcardRule {
    fn new(pattern: String, grants: Grants) -> Self {
        let kind = if pattern == "*" {
            WildcardKind::Any
        } else if let Some(prefix) = pattern.strip_suffix('*') {
            WildcardKind::Prefix(prefix.into())
        } else if let Some(suffix) = pattern.strip_prefix('*')
            && suffix.starts_with('.')
        {
            WildcardKind::DnsSuffix(suffix.into())
        } else {
            WildcardKind::Literal
        };
        Self { pattern: pattern.into_boxed_str(), kind, grants }
    }

    #[inline]
    fn matches_verified(&self, s: &str, is_uri: bool, derived: Option<&str>) -> bool {
        if !s.is_empty() {
            let direct = match &self.kind {
                WildcardKind::Any => true,
                WildcardKind::Prefix(prefix) => s.starts_with(&**prefix),
                WildcardKind::DnsSuffix(suffix) => {
                    s == &*self.pattern
                        || (!is_uri
                            && s.strip_suffix(&**suffix).is_some_and(|label| !label.is_empty() && !label.contains('.')))
                }
                WildcardKind::Literal => s == &*self.pattern,
            };
            if direct {
                return true;
            }
        }
        derived.is_some_and(|d| d == &*self.pattern)
    }
}

#[inline]
fn is_wildcard_pattern(pat: &str) -> bool {
    let bytes = pat.as_bytes();
    !bytes.is_empty() && (bytes[0] == b'*' || bytes[bytes.len() - 1] == b'*')
}

/// A table of [`Grants`] per principal or principal pattern (`PeerPrincipal::matches`): what each deployable or
/// workload identity may call, start, watch and do to streams.
///
/// When a peer presents a verified TLS certificate principal (`Peer::auth.principal`), rules match exclusively
/// against that verified principal and never fall back to the self-asserted `node_id`. When no verified principal
/// is present (plaintext / `SharedSecret`), rules match against `principal(node_id)`.
///
/// Every member may call the cluster's own `axon.*` endpoints unless a matching rule names `axon.`; a principal
/// with no rule may do nothing else. It is the cluster's [`Authorizer`] and, in axon-stream with its `cluster`
/// feature, the stream one.
#[derive(Clone, Debug, Default)]
pub struct Rules {
    /// Exact non-wildcard rules for O(1) lookup (never iterated in hash order).
    exact: HashMap<Box<str>, Grants, StrFxBuildHasher>,
    /// Wildcard rules (`*`, trailing `*`, or leading `*.`) scanned in insertion order.
    wildcards: Vec<WildcardRule>,
}

impl Rules {
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds `grants` to what `principal` (an exact principal, a trailing `*` prefix pattern such as
    /// `"spiffe://cluster.local/ns/default/*"`, or a DNS principal such as `"svc-a.example"`) may do.
    pub fn allow(mut self, principal: impl Into<String>, grants: Grants) -> Self {
        let pat = principal.into();
        if is_wildcard_pattern(&pat) {
            if let Some(existing) = self.wildcards.iter_mut().find(|w| &*w.pattern == pat.as_str()) {
                existing.grants.merge(grants);
            } else {
                self.wildcards.push(WildcardRule::new(pat, grants));
            }
        } else if let Some(existing) = self.exact.get_mut(pat.as_str()) {
            existing.merge(grants);
        } else {
            self.exact.insert(pat.into_boxed_str(), grants);
        }
        self
    }

    #[inline]
    fn exact_node_grants(&self, node_id: &str) -> Option<&Grants> {
        let derived = principal(node_id);
        if is_wildcard_pattern(derived) {
            self.wildcards.iter().find(|w| &*w.pattern == derived).map(|w| &w.grants)
        } else {
            self.exact.get(derived)
        }
    }

    /// Visits every [`Grants`] entry matching a verified principal `s`, stopping early if `f` returns `true`.
    #[inline]
    fn any_verified(&self, s: &str, mut f: impl FnMut(&Grants) -> bool) -> bool {
        let is_uri = s.contains("://");
        let derived = (!is_uri).then(|| principal(s));
        if !s.is_empty()
            && let Some(g) = self.exact.get(s)
            && f(g)
        {
            return true;
        }
        if let Some(d) = derived
            && (s.is_empty() || d != s)
            && let Some(g) = self.exact.get(d)
            && f(g)
        {
            return true;
        }
        for w in &self.wildcards {
            if w.matches_verified(s, is_uri, derived) && f(&w.grants) {
                return true;
            }
        }
        false
    }

    /// Whether node `node_id` (without a verified TLS principal) may have `access` (axon-stream's `Access`)
    /// to the streams of `namespace`.
    pub fn allows_stream(&self, node_id: &str, namespace: &str, access: impl Into<u8>) -> bool {
        let access = access.into();
        self.exact_node_grants(node_id).is_some_and(|g| g.allows_stream(namespace, access))
    }

    /// Whether a peer carrying verified TLS principal `principal` may have `access` (axon-stream's `Access`)
    /// to the streams of `namespace`.
    pub fn allows_stream_principal(&self, principal: &str, namespace: &str, access: impl Into<u8>) -> bool {
        let access = access.into();
        self.any_verified(principal, |g| g.allows_stream(namespace, access))
    }

    #[inline]
    fn authorize_verified(&self, s: &str, action: Action<'_>) -> bool {
        match action {
            Action::Call { name } => {
                let mut names_axon = false;
                let explicit = self.any_verified(s, |g| {
                    if g.calls_explicit(name) {
                        return true;
                    }
                    if g.names_axon() {
                        names_axon = true;
                    }
                    false
                });
                explicit || (name.starts_with("axon.") && !names_axon)
            }
            Action::Spawn { kind } => self.any_verified(s, |g| names(&g.spawns, kind)),
            Action::Watch { kind } => self.any_verified(s, |g| names(&g.watches, kind)),
        }
    }

    #[inline]
    fn authorize_node(&self, node_id: &str, action: Action<'_>) -> bool {
        match (self.exact_node_grants(node_id), action) {
            (Some(g), Action::Call { name }) => {
                g.calls_explicit(name) || (name.starts_with("axon.") && !g.names_axon())
            }
            (None, Action::Call { name }) => name.starts_with("axon."),
            (Some(g), Action::Spawn { kind }) => names(&g.spawns, kind),
            (Some(g), Action::Watch { kind }) => names(&g.watches, kind),
            (None, Action::Spawn { .. } | Action::Watch { .. }) => false,
        }
    }
}

impl Authorizer for Rules {
    #[inline]
    fn authorize(&self, peer: &Peer, action: Action<'_>) -> bool {
        match peer.auth.principal.as_ref() {
            Some(verified) => self.authorize_verified(verified.as_str(), action),
            None => self.authorize_node(&peer.identity.node_id, action),
        }
    }
}

#[cfg(test)]
mod tests {
    use axon_net::{Compression, Identity, Lane, PeerAuth, PeerPrincipal};

    use super::*;

    fn peer_with(node_id: &str, principal: Option<&str>) -> Peer {
        Peer {
            identity: Identity::new(node_id),
            remote: None,
            secure: principal.is_some(),
            auth: PeerAuth { principal: principal.map(PeerPrincipal::new), expires_at: None },
            compression: Compression::None,
            max_frame: 1024,
            version: 8,
            lane: Lane::Control,
            congestion_refused: None,
        }
    }

    #[test]
    fn a_principal_is_the_node_id_after_its_first_label() {
        assert_eq!(principal("n3.svc-a.example"), "svc-a.example");
        assert_eq!(principal("svc-a.example"), "example");
        assert_eq!(principal("n3"), "n3");
    }

    #[test]
    fn verified_spiffe_principal_matches_rules_and_never_falls_back_to_spoofed_node_id() {
        let rules = Rules::new()
            .allow("admin.example", Allow::call("admin.").spawn("worker"))
            .allow("spiffe://cluster.local/ns/default/sa/frontend", Allow::call("echo.v1"))
            .allow("spiffe://cluster.local/ns/default/*", Allow::watch("worker"));

        // Spoofed node_id claiming admin.example, but verified cert is frontend: admin.* is denied!
        let frontend = peer_with("n1.admin.example", Some("spiffe://cluster.local/ns/default/sa/frontend"));
        assert!(rules.authorize(&frontend, Action::Call { name: "echo.v1" }));
        assert!(rules.authorize(&frontend, Action::Watch { kind: "worker" }));
        assert!(!rules.authorize(&frontend, Action::Call { name: "admin.reset" }));
        assert!(!rules.authorize(&frontend, Action::Spawn { kind: "worker" }));
        assert!(rules.authorize(&frontend, Action::Call { name: "axon.directory" }));

        // Wildcard DNS SAN cert continues to match deployable principal rules.
        let dns_peer = peer_with("n1.admin.example", Some("*.admin.example"));
        assert!(rules.authorize(&dns_peer, Action::Call { name: "admin.reset" }));
        assert!(rules.authorize(&dns_peer, Action::Spawn { kind: "worker" }));
    }
}
