use std::fmt;
use std::net::SocketAddr;
use std::ops::{Deref, RangeInclusive};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use crate::tls::crypto::rand::{SecureRandom, SystemRandom};
use tokio::sync::Semaphore;
use tokio_rustls::rustls::pki_types::{CertificateDer, ServerName};

use crate::frame::{Codecs, Compression, HEADER_LEN};
use crate::{Error, Lane, Network};

/// The handshake nonce and incarnation bits: the system's randomness, or the seeded stream where a simulation
/// seeded the thread.
pub(crate) fn random<const N: usize>() -> [u8; N] {
    let mut bytes = [0; N];
    if axon::trace::simulated() {
        for chunk in bytes.chunks_mut(8) {
            chunk.copy_from_slice(&axon::trace::random_u64().to_le_bytes()[..chunk.len()]);
        }
    } else {
        SystemRandom::new().fill(&mut bytes).expect("system randomness unavailable");
    }
    bytes
}

/// A node id plus a per-process incarnation, so a restarted node is a different peer.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Identity {
    pub node_id: String,
    pub incarnation: u128,
}

impl Identity {
    /// The incarnation is `unix millis << 64 | random`, so a later boot of a node compares greater.
    pub fn new(node_id: impl Into<String>) -> Self {
        let millis = axon::trace::unix_micros() / 1000;
        Self { node_id: node_id.into(), incarnation: (millis as u128) << 64 | u64::from_be_bytes(random()) as u128 }
    }
}

/// A verified peer principal extracted from a peer's TLS certificate Subject Alternative Names
/// (URI / SPIFFE ID or DNS SAN) or supplied by an [`Authenticator`].
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct PeerPrincipal(Arc<str>);

impl PeerPrincipal {
    pub fn new(value: impl Into<Arc<str>>) -> Self {
        Self(value.into())
    }

    #[inline]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// True when the principal is a SPIFFE URI (`spiffe://...`).
    #[inline]
    pub fn is_spiffe(&self) -> bool {
        self.0.starts_with("spiffe://")
    }

    /// Matches this principal against `pattern`:
    /// - `"*"` matches any non-empty principal.
    /// - Exact string equality matches directly.
    /// - A trailing `"*"` (such as `"spiffe://cluster.local/ns/default/*"`) matches by prefix.
    /// - A leading `"*."` (such as `"*.backend.example"`) matches a single left-most DNS label
    ///   on non-URI principals.
    #[inline]
    pub fn matches(&self, pattern: &str) -> bool {
        principal_matches_str(self.as_str(), pattern)
    }
}

#[inline]
pub(crate) fn principal_matches_str(s: &str, pattern: &str) -> bool {
    let sb = s.as_bytes();
    let pb = pattern.as_bytes();
    if sb.is_empty() || pb.is_empty() {
        return false;
    }
    let last = pb[pb.len() - 1];
    if last == b'*' {
        return pb.len() == 1 || sb.starts_with(&pb[..pb.len() - 1]);
    }
    if pb[0] == b'*' {
        if sb == pb {
            return true;
        }
        let suffix = &pb[1..];
        if suffix.first() == Some(&b'.')
            && let Some(label) = sb.strip_suffix(suffix)
        {
            return !label.is_empty() && !label.contains(&b'.') && !s.contains("://");
        }
        return false;
    }
    sb == pb
}

impl Deref for PeerPrincipal {
    type Target = str;

    #[inline]
    fn deref(&self) -> &str {
        &self.0
    }
}

impl AsRef<str> for PeerPrincipal {
    #[inline]
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for PeerPrincipal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<&str> for PeerPrincipal {
    fn from(s: &str) -> Self {
        Self(Arc::from(s))
    }
}

impl From<String> for PeerPrincipal {
    fn from(s: String) -> Self {
        Self(Arc::from(s))
    }
}

impl From<Arc<str>> for PeerPrincipal {
    fn from(s: Arc<str>) -> Self {
        Self(s)
    }
}

impl PartialEq<str> for PeerPrincipal {
    fn eq(&self, other: &str) -> bool {
        self.0.as_ref() == other
    }
}

impl PartialEq<&str> for PeerPrincipal {
    fn eq(&self, other: &&str) -> bool {
        self.0.as_ref() == *other
    }
}

impl PartialEq<String> for PeerPrincipal {
    fn eq(&self, other: &String) -> bool {
        self.0.as_ref() == other.as_str()
    }
}

/// Verified authentication metadata bound to an established session.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PeerAuth {
    /// Verified peer principal (e.g. SPIFFE URI or DNS SAN); `None` in plaintext or unverified mode.
    pub principal: Option<PeerPrincipal>,
    /// Verified peer leaf certificate expiry (`notAfter`), when available over TLS.
    pub expires_at: Option<SystemTime>,
}

impl PeerAuth {
    /// The verified principal string, if present.
    #[inline]
    pub fn principal(&self) -> Option<&str> {
        self.principal.as_deref()
    }

    /// Peer leaf certificate expiry in seconds since `UNIX_EPOCH`, if known.
    pub fn expires_at_unix_secs(&self) -> Option<u64> {
        self.expires_at.map(|t| t.duration_since(SystemTime::UNIX_EPOCH).map_or(0, |d| d.as_secs()))
    }

    /// True when `expires_at` is set and has passed at `now_unix_micros`.
    #[inline]
    pub fn is_expired_at(&self, now_unix_micros: u64) -> bool {
        let Some(exp) = self.expires_at else { return false };
        let exp_us = exp.duration_since(SystemTime::UNIX_EPOCH).map_or(0, |d| d.as_micros() as u64);
        now_unix_micros >= exp_us
    }

    /// True when `expires_at` is set and has passed on the node's wall clock (`axon::trace::unix_micros`).
    #[inline]
    pub fn is_expired(&self) -> bool {
        self.is_expired_at(axon::trace::unix_micros())
    }

    /// Remaining certificate lifetime at `now_unix_micros`, saturating at zero when expired.
    #[inline]
    pub fn remaining_at(&self, now_unix_micros: u64) -> Option<Duration> {
        let exp = self.expires_at?;
        let exp_us = exp.duration_since(SystemTime::UNIX_EPOCH).map_or(0, |d| d.as_micros() as u64);
        Some(Duration::from_micros(exp_us.saturating_sub(now_unix_micros)))
    }

    /// Remaining certificate lifetime on the node's wall clock (`axon::trace::unix_micros`).
    pub fn remaining(&self) -> Option<Duration> {
        self.remaining_at(axon::trace::unix_micros())
    }
}

/// Transport security policy enforced during validation and handshakes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum PlaintextPolicy {
    /// Defers to [`Config::allow_plaintext`]: plaintext is allowed when `allow_plaintext` is true.
    #[default]
    Allow,
    /// Refuses plaintext sessions unconditionally, even if [`Config::allow_plaintext`] is true.
    Refuse,
    /// Requires TLS with a verified peer certificate and a non-empty [`PeerAuth::principal`].
    RequireVerifiedPeer,
}

/// What an authenticator learns about the peer, after the peer's proof verified.
pub struct PeerContext<'a> {
    pub identity: &'a Identity,
    pub namespace: &'a str,
    pub remote: Option<SocketAddr>,
    /// The stream is TLS.
    pub secure: bool,
    /// The peer's verified certificate chain, leaf first.
    pub certificates: &'a [CertificateDer<'static>],
}

/// A `secret`, `authorize`, or `authenticate` that panics refuses the peer, as a failed authentication,
/// wherever it is asked.
pub trait Authenticator: Send + Sync + 'static {
    /// Key for the mutual challenge–response. It never crosses the wire.
    fn secret(&self) -> &[u8] {
        &[]
    }

    /// Also asked outside any session, with this node's own identity, `remote: None` and its own certificates, when
    /// `Cluster::set_tls` checks that new certificates still pass as this node.
    fn authorize(&self, peer: &PeerContext<'_>) -> bool;

    /// Authenticates `peer` and returns verified [`PeerAuth`] metadata on acceptance, or `None` to refuse.
    ///
    /// The default delegates to [`authorize`](Self::authorize) and, when `peer.secure` is true with a verified
    /// leaf certificate, extracts its SAN principal and `notAfter` expiry. Plaintext sessions return empty
    /// [`PeerAuth::default()`].
    fn authenticate(&self, peer: &PeerContext<'_>) -> Option<PeerAuth> {
        if !self.authorize(peer) {
            return None;
        }
        if peer.secure
            && let Some(leaf) = peer.certificates.first()
        {
            return Some(crate::x509::peer_auth_from_cert(leaf));
        }
        Some(PeerAuth::default())
    }
}

/// Proves possession of a cluster-wide secret. It does not bind the claimed node id: any
/// holder can claim any id. Use [`CertificateIdentity`] or [`WorkloadCertIdentity`] when that matters.
pub struct SharedSecret(Vec<u8>);

impl SharedSecret {
    pub const MIN_LEN: usize = 16;

    pub fn new(secret: impl Into<Vec<u8>>) -> Result<Self, Error> {
        let secret = secret.into();
        if secret.len() < Self::MIN_LEN {
            return Err(Error::Config("shared secret shorter than 16 bytes"));
        }
        Ok(Self(secret))
    }
}

impl Authenticator for SharedSecret {
    fn secret(&self) -> &[u8] {
        &self.0
    }

    fn authorize(&self, _: &PeerContext<'_>) -> bool {
        true
    }
}

/// mTLS identity binding: the claimed node id must be a name the peer's verified leaf
/// certificate is valid for. Chain trust is the TLS verifier's job.
pub struct CertificateIdentity;

impl Authenticator for CertificateIdentity {
    fn authorize(&self, peer: &PeerContext<'_>) -> bool {
        use tokio_rustls::rustls::{client::verify_server_name, server::ParsedCertificate};
        let (Some(leaf), Ok(name)) = (peer.certificates.first(), ServerName::try_from(peer.identity.node_id.as_str()))
        else {
            return false;
        };
        peer.secure && ParsedCertificate::try_from(leaf).is_ok_and(|cert| verify_server_name(&cert, &name).is_ok())
    }
}

/// mTLS workload certificate binding: extracts a verified [`PeerPrincipal`] from the peer's leaf
/// certificate Subject Alternative Names (URI / SPIFFE IDs or DNS SANs) independent of `node_id`.
/// Chain trust is the TLS verifier's job.
#[derive(Clone, Debug)]
pub struct WorkloadCertIdentity {
    /// Required URI SAN prefix (e.g. `"spiffe://cluster.local/"`). When `None`, prefers `spiffe://`
    /// URI SANs, then any URI SAN, then DNS SANs (when `allow_dns_fallback` is true).
    pub uri_prefix: Option<String>,
    /// Allowed principal patterns ([`PeerPrincipal::matches`]). Empty accepts any verified principal.
    pub allowed_principals: Vec<String>,
    /// Whether to fall back to a DNS SAN when no matching URI SAN is present.
    pub allow_dns_fallback: bool,
}

impl Default for WorkloadCertIdentity {
    fn default() -> Self {
        Self::new()
    }
}

impl WorkloadCertIdentity {
    /// Accepts any verified mTLS peer certificate with a URI SAN (preferring `spiffe://`) or DNS SAN.
    pub fn new() -> Self {
        Self { uri_prefix: None, allowed_principals: Vec::new(), allow_dns_fallback: true }
    }

    /// Requires a verified mTLS peer certificate carrying a SPIFFE URI SAN in `trust_domain`
    /// (for example `"cluster.local"` -> `"spiffe://cluster.local/"`), disabling DNS SAN fallback.
    pub fn spiffe(trust_domain: impl AsRef<str>) -> Self {
        let domain = trust_domain.as_ref().trim_matches('/');
        Self {
            uri_prefix: Some(format!("spiffe://{domain}/")),
            allowed_principals: Vec::new(),
            allow_dns_fallback: false,
        }
    }

    /// Restricts accepted peers to principals matching at least one added pattern.
    pub fn allow_principal(mut self, pattern: impl Into<String>) -> Self {
        self.allowed_principals.push(pattern.into());
        self
    }

    /// Configures whether DNS SANs are accepted when no matching URI SAN is present.
    pub fn with_dns_fallback(mut self, allow: bool) -> Self {
        self.allow_dns_fallback = allow;
        self
    }
}

impl Authenticator for WorkloadCertIdentity {
    fn authorize(&self, peer: &PeerContext<'_>) -> bool {
        self.authenticate(peer).is_some()
    }

    fn authenticate(&self, peer: &PeerContext<'_>) -> Option<PeerAuth> {
        if !peer.secure {
            return None;
        }
        let leaf = peer.certificates.first()?;
        let mut matched_uri: Option<&str> = None;
        let mut first_uri: Option<&str> = None;
        let mut first_dns: Option<&str> = None;
        let uri_prefix = self.uri_prefix.as_deref();
        let allow_dns = self.allow_dns_fallback;
        let (_, not_after) = crate::x509::parse_cert_fields(
            leaf.as_ref(),
            &mut |u| {
                if let Some(prefix) = uri_prefix {
                    if matched_uri.is_none() && u.starts_with(prefix) {
                        matched_uri = Some(u);
                    }
                } else {
                    if first_uri.is_none() {
                        first_uri = Some(u);
                    }
                    if matched_uri.is_none() && u.starts_with("spiffe://") {
                        matched_uri = Some(u);
                    }
                }
            },
            &mut |d| {
                if allow_dns && first_dns.is_none() {
                    first_dns = Some(d);
                }
            },
        )?;
        let principal_str = if uri_prefix.is_some() {
            matched_uri.or(if allow_dns { first_dns } else { None })?
        } else {
            matched_uri.or(first_uri).or(if allow_dns { first_dns } else { None })?
        };
        if !self.allowed_principals.is_empty()
            && !self.allowed_principals.iter().any(|pat| principal_matches_str(principal_str, pat))
        {
            return None;
        }
        if let Some(exp) = not_after {
            let exp_us = exp.duration_since(SystemTime::UNIX_EPOCH).map_or(0, |d| d.as_micros() as u64);
            if axon::trace::unix_micros() >= exp_us {
                return None;
            }
        }
        Some(PeerAuth { principal: Some(PeerPrincipal::new(principal_str)), expires_at: not_after })
    }
}

#[derive(Clone, Debug)]
pub struct Limits {
    /// Largest payload, before compression. The peer's value lowers ours for outbound frames.
    pub max_frame: usize,
    pub outbound_frames: usize,
    pub outbound_bytes: usize,
    pub inbound_frames: usize,
    /// Charged per delivered payload and held until the application drops the frame, or takes it in a batch
    /// ([`Receiver::recv_batch`](crate::Receiver::recv_batch)).
    pub inbound_bytes: usize,
    pub write_batch_frames: usize,
    pub write_batch_bytes: usize,
}

/// `Live`'s, and every session's before lanes.
impl Default for Limits {
    fn default() -> Self {
        Self::lane(1 << 20, 8 << 20)
    }
}

impl Limits {
    /// `max_frame`, and `bytes` each way: the outbox and what the application may hold of what came in.
    fn lane(max_frame: usize, bytes: usize) -> Self {
        Self {
            max_frame,
            outbound_frames: 256,
            outbound_bytes: bytes,
            inbound_frames: 256,
            inbound_bytes: bytes,
            write_batch_frames: 256,
            write_batch_bytes: 256 << 10,
        }
    }
}

/// What a session of one [`Lane`] runs with. Both ends read their own: the responder learns the lane from the hello.
#[derive(Clone, Debug)]
pub struct LaneConfig {
    pub limits: Limits,
    /// Preferred outbound codec; falls back to none if the peer does not accept it.
    pub compression: Compression,
    /// A cap on the bytes one session of the lane writes a second, pings and pongs apart: a bucket as deep as one
    /// write batch. `None`: no cap.
    pub max_bytes_per_sec: Option<u64>,
    /// `TCP_NOTSENT_LOWAT` on the lane's sockets, on Linux: the kernel holds at most this much unsent, so the rest
    /// waits in the bounded outbox. `None` leaves the kernel's default.
    pub notsent_lowat: Option<u32>,
    /// `TCP_CONGESTION` on the lane's sockets, on Linux, such as `illinois`: the congestion control they run instead of
    /// the host's `tcp_congestion_control`, on every session of the lane, its calls too, except a seed server's and its
    /// discovery's, which keep the host's. One the kernel refuses (not
    /// loaded, not in `net.ipv4.tcp_allowed_congestion_control`, or not Linux) leaves the host's, and the session still
    /// comes up: [`Peer::congestion_refused`](crate::Peer::congestion_refused) names it. A session with no socket of its
    /// own (a simulation's) sets nothing and refuses nothing. `None` leaves the host's.
    pub congestion: Option<String>,
}

impl LaneConfig {
    fn new(limits: Limits) -> Self {
        Self {
            limits,
            compression: Compression::None,
            max_bytes_per_sec: None,
            notsent_lowat: Some(128 << 10),
            congestion: None,
        }
    }
}

/// A [`LaneConfig`] for each lane. A peer with every lane up both ways holds at most 168 MiB of frames at the defaults.
#[derive(Clone, Debug)]
pub struct Lanes {
    /// 1 MiB frames, 2 MiB each way.
    pub control: LaneConfig,
    /// 1 MiB frames, 8 MiB each way.
    pub live: LaneConfig,
    /// 8 MiB frames, 32 MiB each way.
    pub bulk: LaneConfig,
}

impl Default for Lanes {
    fn default() -> Self {
        Self {
            control: LaneConfig::new(Limits::lane(1 << 20, 2 << 20)),
            live: LaneConfig::new(Limits::default()),
            bulk: LaneConfig::new(Limits::lane(8 << 20, 32 << 20)),
        }
    }
}

impl Lanes {
    pub fn get(&self, lane: Lane) -> &LaneConfig {
        match lane {
            Lane::Control => &self.control,
            Lane::Live => &self.live,
            Lane::Bulk => &self.bulk,
        }
    }

    pub fn get_mut(&mut self, lane: Lane) -> &mut LaneConfig {
        match lane {
            Lane::Control => &mut self.control,
            Lane::Live => &mut self.live,
            Lane::Bulk => &mut self.bulk,
        }
    }
}

#[derive(Clone)]
pub struct Config {
    pub identity: Identity,
    /// Sessions only form between equal namespaces.
    pub namespace: String,
    pub auth: Arc<dyn Authenticator>,
    pub allow_plaintext: bool,
    /// Transport security policy enforced on session validation and handshakes.
    pub plaintext_policy: PlaintextPolicy,
    /// When true (the default), live TLS sessions are closed on keepalive ticks once the peer's
    /// verified leaf certificate `notAfter` passes on the node's wall clock.
    pub enforce_cert_expiry: bool,
    /// Remaining certificate lifetime threshold below which [`SessionStats::cert_expiring_soon`](crate::SessionStats::cert_expiring_soon)
    /// becomes true. `None` disables the warning flag.
    pub cert_expiry_warning: Option<Duration>,
    /// Codecs this side will decode.
    pub accept: Codecs,
    pub zstd_level: i32,
    pub compression_threshold: usize,
    pub compression_min_savings: usize,
    pub lanes: Lanes,
    /// A dial's connect, TLS and authentication share it, as an accepted connection's wait for its turn, TLS and
    /// authentication do.
    pub handshake_timeout: Duration,
    /// How long a dial waits for its TCP connect, within `handshake_timeout`. A machine that answers no SYN by then is
    /// taken for gone, as one that refuses it; the handshake after the connect keeps the rest of its budget.
    pub connect_timeout: Duration,
    /// How long one write may make no progress before the session closes, so a slow link that keeps moving stays up.
    /// Over TLS the flush that ends a batch drains up to rustls's 64 KiB buffer within it: at the default 5 s, a TLS
    /// link must move 13 KB/s.
    pub write_timeout: Duration,
    /// Times the first and every Nth frame through queue, encode, write and decode. 0 disables.
    pub timing_sample_every: u32,
    pub keepalive_interval: Duration,
    /// Nothing received for this long closes the session. Pongs count.
    pub idle_timeout: Duration,
    /// Where dials and listeners get their streams. `None` is TCP; a simulator sets its own.
    pub network: Option<Arc<dyn Network>>,
    /// The wire versions this node speaks: [`VERSIONS`](crate::VERSIONS). A test sets another to act as a later
    /// build.
    #[doc(hidden)]
    pub versions: RangeInclusive<u16>,
}

impl Config {
    pub fn new(node_id: impl Into<String>, auth: impl Authenticator) -> Self {
        Self {
            identity: Identity::new(node_id),
            namespace: "default".into(),
            auth: Arc::new(auth),
            allow_plaintext: false,
            plaintext_policy: PlaintextPolicy::Allow,
            enforce_cert_expiry: true,
            cert_expiry_warning: Some(Duration::from_secs(3600)),
            accept: Codecs::ALL,
            zstd_level: 1,
            compression_threshold: 512,
            compression_min_savings: 32,
            lanes: Lanes::default(),
            handshake_timeout: Duration::from_secs(5),
            connect_timeout: Duration::from_secs(5),
            write_timeout: Duration::from_secs(5),
            timing_sample_every: 128,
            keepalive_interval: Duration::from_secs(10),
            idle_timeout: Duration::from_secs(30),
            network: None,
            versions: crate::VERSIONS,
        }
    }

    /// Refuses a config no session could run with; `secure` says whether the session has TLS.
    pub fn validate(&self, secure: bool) -> Result<(), Error> {
        let check = |ok: bool, why| if ok { Ok(()) } else { Err(Error::Config(why)) };
        match self.plaintext_policy {
            PlaintextPolicy::Allow => {
                check(secure || self.allow_plaintext, "plaintext sessions require allow_plaintext")?
            }
            PlaintextPolicy::Refuse | PlaintextPolicy::RequireVerifiedPeer => {
                check(secure, "plaintext sessions refused by plaintext_policy")?;
            }
        }
        let name = |s: &str| axon::valid_text(s, axon::MAX_NAME);
        check(name(&self.identity.node_id), "node id must be 1..=256 bytes without control characters")?;
        check(name(&self.namespace), "namespace must be 1..=256 bytes without control characters")?;
        check(*self.versions.start() >= 2 && !self.versions.is_empty(), "versions must be a range from 2 up")?;
        for lane in Lane::ALL.map(|lane| self.lanes.get(lane)) {
            let l = &lane.limits;
            check((1..=1 << 30).contains(&l.max_frame), "max_frame must be 1..=1GiB")?;
            check(l.outbound_frames > 0 && l.inbound_frames > 0, "frame queues must be non-zero")?;
            check(l.write_batch_frames > 0 && l.write_batch_bytes > 0, "write batch must be non-zero")?;
            let permits = HEADER_LEN + l.max_frame..=Semaphore::MAX_PERMITS.min(u32::MAX as usize);
            check(permits.contains(&l.outbound_bytes), "outbound_bytes must hold one maximal frame")?;
            check(permits.contains(&l.inbound_bytes), "inbound_bytes must hold one maximal frame")?;
            check(lane.max_bytes_per_sec != Some(0), "max_bytes_per_sec must be non-zero")?;
            check(lane.notsent_lowat != Some(0), "notsent_lowat must be non-zero")?;
            check(
                lane.congestion.as_deref().is_none_or(|n| {
                    (1..crate::tcp::CA_NAME).contains(&n.len())
                        && n.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
                }),
                "congestion must be 1..=15 bytes of a-z, 0-9 and _, as the kernel's names",
            )?;
        }
        check(!self.handshake_timeout.is_zero() && !self.write_timeout.is_zero(), "timeouts must be non-zero")?;
        LinkTimings::of(self).validate(self)
    }
}

/// A session's keepalive, idle timeout and dial connect timeout, which may differ from its [`Config`]'s: a dial takes
/// them in the config it is given ([`applied`](Self::applied)), an accepted session from
/// [`Session::set_timings`](crate::Session::set_timings).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LinkTimings {
    pub keepalive: Duration,
    /// Nothing received for this long closes the session. Pongs count.
    pub idle: Duration,
    /// How long a dial waits for its TCP connect, within the `Config`'s `handshake_timeout`.
    pub connect: Duration,
}

impl LinkTimings {
    /// The `Config`'s own.
    pub fn of(cfg: &Config) -> Self {
        Self { keepalive: cfg.keepalive_interval, idle: cfg.idle_timeout, connect: cfg.connect_timeout }
    }

    /// Refuses timings no session of `cfg` could run with.
    pub fn validate(&self, cfg: &Config) -> Result<(), Error> {
        let check = |ok: bool, why| if ok { Ok(()) } else { Err(Error::Config(why)) };
        check(!self.connect.is_zero(), "timeouts must be non-zero")?;
        check(self.connect <= cfg.handshake_timeout, "connect_timeout must be within handshake_timeout")?;
        self.validate_ticks()
    }

    /// Refuses a keepalive a session could not tick on: zero, or not below the idle timeout.
    pub(crate) fn validate_ticks(&self) -> Result<(), Error> {
        let check = |ok: bool, why| if ok { Ok(()) } else { Err(Error::Config(why)) };
        check(!self.keepalive.is_zero(), "timeouts must be non-zero")?;
        check(self.keepalive < self.idle, "keepalive_interval must be below idle_timeout")
    }

    /// `cfg` with these in place of its own.
    pub fn applied(self, cfg: &Config) -> Config {
        Config {
            keepalive_interval: self.keepalive,
            idle_timeout: self.idle,
            connect_timeout: self.connect,
            ..cfg.clone()
        }
    }
}

#[cfg(test)]
mod tests {
    use axon::trace::{random_u64, simulate_seed};

    use super::random;

    #[test]
    fn random_draws_on_the_thread_s_seeded_stream_only_while_a_simulation_seeded_it() {
        simulate_seed(Some(7));
        let (one, two) = (random_u64(), random_u64());
        simulate_seed(Some(7));
        assert_eq!((random::<8>(), random_u64()), (one.to_le_bytes(), two));
        simulate_seed(Some(7));
        simulate_seed(None);
        let bytes = random::<8>();
        assert_eq!(random_u64(), one, "unseeded, random took nothing from the thread's stream: it is ring");
        assert_ne!(bytes, one.to_le_bytes());
    }
}
