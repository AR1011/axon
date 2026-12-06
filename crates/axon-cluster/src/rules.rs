//! Who may do what, per principal: a verified TLS certificate principal (SPIFFE URI or DNS SAN)
//! when present, or the node id after its first DNS label otherwise.

use std::collections::BTreeMap;

use axon_net::{Peer, PeerPrincipal};

use crate::engine::{Action, Authorizer};

/// The principal a node id belongs to: the id after its first DNS label, so `n3.svc-a.example` is `svc-a.example`.
/// An id with no dot is its own principal. One wildcard certificate per deployable (`*.svc-a.example`) then binds
/// each of its nodes to the principal; under `SharedSecret` the id is a claim, and so is its principal.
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

/// What one principal may do; [`Allow`] starts one.
#[derive(Clone, Debug, Default)]
pub struct Grants {
    calls: Vec<String>,
    spawns: Vec<String>,
    watches: Vec<String>,
    streams: Vec<(String, Vec<u8>)>,
}

impl Grants {
    pub fn call(mut self, prefix: impl Into<String>) -> Self {
        self.calls.push(prefix.into());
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
        self.streams.push((namespace.into(), access.into_iter().map(Into::into).collect()));
        self
    }

    fn merge(&mut self, more: Grants) {
        self.calls.extend(more.calls);
        self.spawns.extend(more.spawns);
        self.watches.extend(more.watches);
        self.streams.extend(more.streams);
    }

    fn names_axon(&self) -> bool {
        self.calls.iter().any(|p| p.starts_with("axon."))
    }

    fn calls_explicit(&self, name: &str) -> bool {
        self.calls.iter().any(|p| p == "*" || name.starts_with(p.as_str()))
    }

    fn allows_stream(&self, namespace: &str, access: u8) -> bool {
        self.streams.iter().any(|(ns, granted)| (ns == "*" || ns == namespace) && granted.contains(&access))
    }
}

fn names(kinds: &[String], kind: &str) -> bool {
    kinds.iter().any(|k| k == "*" || k == kind)
}

/// Matches a verified peer principal against a rule pattern.
/// For non-URI (DNS SAN) verified principals such as `*.svc-a.example` or `n1.svc-a.example`,
/// also matches its verified DNS deployable principal (`svc-a.example`).
fn verified_matches(p: &PeerPrincipal, pattern: &str) -> bool {
    if p.matches(pattern) {
        return true;
    }
    let s = p.as_str();
    !s.contains("://") && principal(s) == pattern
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
    principals: BTreeMap<String, Grants>,
}

impl Rules {
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds `grants` to what `principal` (an exact principal, a trailing `*` prefix pattern such as
    /// `"spiffe://cluster.local/ns/default/*"`, or a DNS principal such as `"svc-a.example"`) may do.
    pub fn allow(mut self, principal: impl Into<String>, grants: Grants) -> Self {
        self.principals.entry(principal.into()).or_default().merge(grants);
        self
    }

    /// All grant entries matching a verified TLS principal.
    fn matching_verified<'a>(&'a self, p: &'a PeerPrincipal) -> impl Iterator<Item = &'a Grants> + 'a {
        self.principals.iter().filter(move |(pat, _)| verified_matches(p, pat)).map(|(_, g)| g)
    }

    /// All grant entries matching an unverified node id via [`principal`].
    fn matching_node<'a>(&'a self, node_id: &'a str) -> impl Iterator<Item = &'a Grants> + 'a {
        let derived = principal(node_id);
        self.principals.iter().filter(move |(pat, _)| pat.as_str() == derived).map(|(_, g)| g)
    }

    /// Whether node `node_id` (without a verified TLS principal) may have `access` (axon-stream's `Access`)
    /// to the streams of `namespace`.
    pub fn allows_stream(&self, node_id: &str, namespace: &str, access: impl Into<u8>) -> bool {
        let access = access.into();
        self.matching_node(node_id).any(|g| g.allows_stream(namespace, access))
    }

    /// Whether a peer carrying verified TLS principal `principal` may have `access` (axon-stream's `Access`)
    /// to the streams of `namespace`.
    pub fn allows_stream_principal(&self, principal: &str, namespace: &str, access: impl Into<u8>) -> bool {
        let access = access.into();
        let p = PeerPrincipal::new(principal);
        self.matching_verified(&p).any(|g| g.allows_stream(namespace, access))
    }

    fn check_grants<'a>(&self, grants: impl Iterator<Item = &'a Grants>, action: Action<'_>) -> bool {
        match action {
            Action::Call { name } => {
                let mut explicit = false;
                let mut names_axon = false;
                for g in grants {
                    if g.calls_explicit(name) {
                        explicit = true;
                        break;
                    }
                    if g.names_axon() {
                        names_axon = true;
                    }
                }
                explicit || (name.starts_with("axon.") && !names_axon)
            }
            Action::Spawn { kind } => {
                let mut allowed = false;
                for g in grants {
                    if names(&g.spawns, kind) {
                        allowed = true;
                        break;
                    }
                }
                allowed
            }
            Action::Watch { kind } => {
                let mut allowed = false;
                for g in grants {
                    if names(&g.watches, kind) {
                        allowed = true;
                        break;
                    }
                }
                allowed
            }
        }
    }
}

impl Authorizer for Rules {
    fn authorize(&self, peer: &Peer, action: Action<'_>) -> bool {
        match peer.auth.principal.as_ref() {
            Some(verified) => self.check_grants(self.matching_verified(verified), action),
            None => self.check_grants(self.matching_node(&peer.identity.node_id), action),
        }
    }
}

#[cfg(test)]
mod tests {
    use axon_net::{Compression, Identity, Lane, PeerAuth};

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
