//! TLS certificate bundle loading ([`Tls`], [`TlsFiles`]), self-check validation, and feature-selected crypto provider.

use std::fmt;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::PathBuf;
use std::sync::{Arc, OnceLock};

use tokio_rustls::rustls::crypto::CryptoProvider;
use tokio_rustls::rustls::pki_types::pem::PemObject;
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use tokio_rustls::rustls::server::WebPkiClientVerifier;
use tokio_rustls::rustls::sign::{CertifiedKey, SingleCertAndKey};
use tokio_rustls::rustls::{ClientConfig, ClientConnection, Connection, RootCertStore, ServerConfig, ServerConnection};

use crate::{Config, Error, PeerContext, PeerPrincipal, WorkloadServerVerifier};

#[cfg(not(any(feature = "ring", feature = "aws-lc-rs")))]
compile_error!("axon-net requires at least one crypto feature: `ring` (default) or `aws-lc-rs`");

pub(crate) mod crypto {
    #[cfg(feature = "ring")]
    pub(crate) use ring::{hmac, rand};

    #[cfg(all(feature = "aws-lc-rs", not(feature = "ring")))]
    pub(crate) use aws_lc_rs::{hmac, rand};
}

/// Returns the crate's active rustls [`CryptoProvider`] based on enabled features (`ring` by default, or `aws-lc-rs`).
pub fn default_crypto_provider() -> CryptoProvider {
    #[cfg(feature = "ring")]
    {
        #[allow(deprecated)]
        tokio_rustls::rustls::crypto::ring::default_provider()
    }
    #[cfg(all(feature = "aws-lc-rs", not(feature = "ring")))]
    {
        tokio_rustls::rustls::crypto::aws_lc_rs::default_provider()
    }
}

fn default_provider_arc() -> Arc<CryptoProvider> {
    static PROVIDER: OnceLock<Arc<CryptoProvider>> = OnceLock::new();
    PROVIDER.get_or_init(|| Arc::new(default_crypto_provider())).clone()
}

/// PEM file paths and verification options for building a mutual-TLS [`Tls`] pair.
#[derive(Clone, Debug)]
pub struct TlsFiles {
    /// PEM-encoded leaf certificate chain (leaf first).
    pub cert_chain: PathBuf,
    /// PEM-encoded private key matching `cert_chain`.
    pub private_key: PathBuf,
    /// PEM-encoded CA certificate bundle trusted for peer authentication.
    pub ca_bundle: PathBuf,
    /// Optional SPIFFE trust domain (e.g. `"cluster.local"`). When `Some`, wires
    /// [`WorkloadServerVerifier::spiffe`] on the client configuration.
    pub trust_domain: Option<String>,
    /// Optional explicit rustls [`CryptoProvider`]; defaults to [`default_crypto_provider`].
    pub crypto_provider: Option<Arc<CryptoProvider>>,
}

impl TlsFiles {
    /// Creates a [`TlsFiles`] descriptor for the given certificate chain, private key, and CA bundle paths.
    pub fn new(cert_chain: impl Into<PathBuf>, private_key: impl Into<PathBuf>, ca_bundle: impl Into<PathBuf>) -> Self {
        Self {
            cert_chain: cert_chain.into(),
            private_key: private_key.into(),
            ca_bundle: ca_bundle.into(),
            trust_domain: None,
            crypto_provider: None,
        }
    }

    /// Configures SPIFFE workload verification under `trust_domain` (e.g. `"cluster.local"`).
    pub fn with_trust_domain(mut self, trust_domain: impl Into<String>) -> Self {
        self.trust_domain = Some(trust_domain.into());
        self
    }

    /// Overrides the rustls [`CryptoProvider`] used to build the [`Tls`] pair.
    pub fn with_crypto_provider(mut self, provider: Arc<CryptoProvider>) -> Self {
        self.crypto_provider = Some(provider);
        self
    }
}

/// A matched server and client rustls configuration pair for mutual TLS.
#[derive(Clone)]
pub struct Tls {
    pub server: Arc<ServerConfig>,
    pub client: Arc<ClientConfig>,
}

impl fmt::Debug for Tls {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Tls").finish_non_exhaustive()
    }
}

impl Tls {
    /// Loads a mutual-TLS [`Tls`] pair from PEM files on disk.
    ///
    /// When [`TlsFiles::trust_domain`] is `Some`, automatically configures [`WorkloadServerVerifier::spiffe`]
    /// on the client config so peers authenticate by SPIFFE URI SAN independent of dial address.
    pub fn from_pem_files(files: &TlsFiles) -> Result<Self, Error> {
        let cert_pem = std::fs::read(&files.cert_chain)?;
        let key_pem = std::fs::read(&files.private_key)?;
        let ca_pem = std::fs::read(&files.ca_bundle)?;
        Self::from_pem_bytes(&cert_pem, &key_pem, &ca_pem, files.trust_domain.as_deref(), files.crypto_provider.clone())
    }

    /// Parses PEM byte slices into a mutual-TLS [`Tls`] pair.
    pub fn from_pem_bytes(
        cert_chain: &[u8],
        private_key: &[u8],
        ca_bundle: &[u8],
        trust_domain: Option<&str>,
        crypto_provider: Option<Arc<CryptoProvider>>,
    ) -> Result<Self, Error> {
        let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(cert_chain)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| Error::Config("invalid certificate chain PEM"))?;
        if certs.is_empty() {
            return Err(Error::Config("certificate chain PEM is empty"));
        }
        let key = PrivateKeyDer::from_pem_slice(private_key).map_err(|_| Error::Config("invalid private key PEM"))?;
        let mut roots = RootCertStore::empty();
        let mut ca_count = 0usize;
        for cert in CertificateDer::pem_slice_iter(ca_bundle) {
            let cert = cert.map_err(|_| Error::Config("invalid CA bundle PEM"))?;
            roots.add(cert).map_err(|_| Error::Config("invalid CA certificate in bundle"))?;
            ca_count += 1;
        }
        if ca_count == 0 {
            return Err(Error::Config("CA bundle PEM is empty"));
        }
        let roots = Arc::new(roots);
        let provider = crypto_provider.unwrap_or_else(default_provider_arc);
        // `CertifiedKey::from_der` validates key/cert match; share one resolver across server and client configs.
        let certified = CertifiedKey::from_der(certs, key, &provider)
            .map_err(|_| Error::Config("certificate chain does not match private key"))?;
        let resolver = Arc::new(SingleCertAndKey::from(certified));

        let client_verifier = WebPkiClientVerifier::builder_with_provider(roots.clone(), provider.clone())
            .build()
            .map_err(|_| Error::Config("invalid client certificate verifier"))?;
        let server = ServerConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .map_err(|_| Error::Config("invalid TLS protocol versions"))?
            .with_client_cert_verifier(client_verifier)
            .with_cert_resolver(resolver.clone());

        let client_builder = ClientConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .map_err(|_| Error::Config("invalid TLS protocol versions"))?;
        let client = if let Some(domain) = trust_domain {
            let domain = domain.trim_matches('/');
            if domain.is_empty() {
                return Err(Error::Config("trust domain must be non-empty"));
            }
            let server_verifier =
                WorkloadServerVerifier::with_provider(roots, provider, Some(format!("spiffe://{domain}/")))?;
            client_builder
                .dangerous()
                .with_custom_certificate_verifier(server_verifier)
                .with_client_cert_resolver(resolver)
        } else {
            client_builder.with_root_certificates(roots).with_client_cert_resolver(resolver)
        };

        Ok(Self { server: Arc::new(server), client: Arc::new(client) })
    }

    /// Verifies that this [`Tls`] pair completes an in-memory mutual-TLS handshake with itself under `name`,
    /// satisfies `transport.auth` on both sides, and is not expired (when `enforce_cert_expiry` is enabled).
    /// Returns this node's verified [`PeerPrincipal`] when accepted.
    pub fn check(&self, transport: &Config, name: ServerName<'static>) -> Result<Option<PeerPrincipal>, &'static str> {
        let refused = Err("the certificates do not pass a TLS handshake under this node's id");
        let client = ClientConnection::new(self.client.clone(), name).map(Connection::from);
        let server = ServerConnection::new(self.server.clone()).map(Connection::from);
        let (Ok(mut client), Ok(mut server)) = (client, server) else { return refused };
        let mut scratch = Vec::with_capacity(4096);
        // TLS 1.2 with a client certificate takes two round trips, TLS 1.3 after a HelloRetryRequest three.
        for _ in 0..4 {
            if !client.is_handshaking() && !server.is_handshaking() {
                break;
            }
            if shuttle(&mut client, &mut server, &mut scratch)
                .and_then(|()| shuttle(&mut server, &mut client, &mut scratch))
                .is_none()
            {
                return refused;
            }
        }
        if client.is_handshaking() || server.is_handshaking() {
            return refused;
        }
        let takes = |certificates: Option<&[_]>| {
            let (identity, namespace) = (&transport.identity, &transport.namespace);
            let certificates = certificates.unwrap_or_default();
            let peer = PeerContext { identity, namespace, remote: None, secure: true, certificates };
            catch_unwind(AssertUnwindSafe(|| transport.auth.authenticate(&peer))).ok().flatten()
        };
        let (Some(client_auth), Some(server_auth)) =
            (takes(client.peer_certificates()), takes(server.peer_certificates()))
        else {
            return Err("this node's authenticator does not take the certificates as this node's id");
        };
        if transport.enforce_cert_expiry && (client_auth.is_expired() || server_auth.is_expired()) {
            return Err("the certificates are expired");
        }
        Ok(server_auth.principal.or(client_auth.principal))
    }
}

fn shuttle(from: &mut Connection, to: &mut Connection, scratch: &mut Vec<u8>) -> Option<()> {
    scratch.clear();
    while from.wants_write() {
        from.write_tls(scratch).ok()?;
    }
    let mut rest = &scratch[..];
    while !rest.is_empty() {
        to.read_tls(&mut rest).ok()?;
        to.process_new_packets().ok()?;
    }
    Some(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{CertificateIdentity, WorkloadCertIdentity};

    fn write_pem_bundle(dir: &std::path::Path, dns: &str, spiffe: Option<&str>) -> TlsFiles {
        std::fs::create_dir_all(dir).unwrap();
        let ca_key = rcgen::KeyPair::generate().unwrap();
        let mut ca_params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
        ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let ca_cert = ca_params.self_signed(&ca_key).unwrap();

        let leaf_key = rcgen::KeyPair::generate().unwrap();
        let mut leaf_params = rcgen::CertificateParams::new(vec![dns.to_owned()]).unwrap();
        if let Some(uri) = spiffe {
            leaf_params.subject_alt_names.push(rcgen::SanType::URI(uri.try_into().unwrap()));
        }
        let leaf_cert = leaf_params.signed_by(&leaf_key, &ca_cert, &ca_key).unwrap();

        let cert_chain = dir.join("cert.pem");
        let private_key = dir.join("key.pem");
        let ca_bundle = dir.join("ca.pem");
        std::fs::write(&cert_chain, leaf_cert.pem()).unwrap();
        std::fs::write(&private_key, leaf_key.serialize_pem()).unwrap();
        std::fs::write(&ca_bundle, ca_cert.pem()).unwrap();
        TlsFiles {
            cert_chain,
            private_key,
            ca_bundle,
            trust_domain: spiffe.map(|_| "cluster.local".to_owned()),
            crypto_provider: None,
        }
    }

    #[test]
    fn from_pem_files_builds_valid_mtls_and_spiffe_configs() {
        let root = std::env::temp_dir().join(format!("axon-net-pem-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);

        // Plain DNS mTLS
        let dns_files = write_pem_bundle(&root.join("dns"), "node-a.example", None);
        let tls = Tls::from_pem_files(&dns_files).expect("dns tls");
        let cfg = Config::new("node-a.example", CertificateIdentity);
        let principal = tls.check(&cfg, ServerName::try_from("node-a.example").unwrap()).expect("valid check");
        assert_eq!(principal.as_deref(), Some("node-a.example"));

        // SPIFFE mTLS with WorkloadServerVerifier auto-wired
        let spiffe_files =
            write_pem_bundle(&root.join("spiffe"), "worker-1", Some("spiffe://cluster.local/ns/default/sa/worker"));
        let spiffe_tls = Tls::from_pem_files(&spiffe_files).expect("spiffe tls");
        let spiffe_cfg = Config::new("worker-1", WorkloadCertIdentity::spiffe("cluster.local"));
        let spiffe_principal =
            spiffe_tls.check(&spiffe_cfg, ServerName::try_from("127.0.0.1").unwrap()).expect("valid spiffe check");
        assert_eq!(spiffe_principal.as_deref(), Some("spiffe://cluster.local/ns/default/sa/worker"));

        // Invalid PEM returns Error::Config
        std::fs::write(&dns_files.private_key, "not a key").unwrap();
        assert!(matches!(Tls::from_pem_files(&dns_files), Err(Error::Config(_))));

        let _ = std::fs::remove_dir_all(&root);
    }
}
