//! Minimal, bounds-checked X.509 DER certificate inspection for SAN principals and validity windows.

use std::fmt;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use tokio_rustls::rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use tokio_rustls::rustls::crypto::{
    CryptoProvider, WebPkiSupportedAlgorithms, verify_tls12_signature, verify_tls13_signature,
};
use tokio_rustls::rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use tokio_rustls::rustls::server::{WebPkiClientVerifier, danger::ClientCertVerifier};
use tokio_rustls::rustls::{
    CertificateError, DigitallySignedStruct, Error as TlsError, RootCertStore, SignatureScheme,
};

use crate::{PeerAuth, PeerPrincipal};

/// OID 2.5.29.17 (`id-ce-subjectAltName`).
const OID_SUBJECT_ALT_NAME: &[u8] = &[0x55, 0x1d, 0x11];

/// Verified metadata extracted from an X.509 leaf certificate.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CertInfo {
    pub not_before: Option<SystemTime>,
    pub not_after: Option<SystemTime>,
    pub uris: Vec<String>,
    pub dns_names: Vec<String>,
}

impl CertInfo {
    /// Selects the primary workload principal: first `spiffe://` URI SAN, then any URI SAN,
    /// then any DNS SAN.
    pub fn primary_principal(&self) -> Option<PeerPrincipal> {
        if let Some(spiffe) = self.uris.iter().find(|u| u.starts_with("spiffe://")) {
            return Some(PeerPrincipal::new(spiffe.as_str()));
        }
        if let Some(uri) = self.uris.first() {
            return Some(PeerPrincipal::new(uri.as_str()));
        }
        self.dns_names.first().map(|dns| PeerPrincipal::new(dns.as_str()))
    }
}

/// Extracts [`CertInfo`] from a DER-encoded X.509 certificate. Returns `None` if malformed.
pub fn parse_cert_info(cert: &CertificateDer<'_>) -> Option<CertInfo> {
    let mut uris = Vec::new();
    let mut dns_names = Vec::new();
    let (not_before, not_after) =
        parse_cert_fields(cert.as_ref(), &mut |u| uris.push(u.to_owned()), &mut |d| dns_names.push(d.to_owned()))?;
    Some(CertInfo { not_before, not_after, uris, dns_names })
}

/// Zero-allocation DER parser yielding validated URI and DNS SAN slices alongside validity times.
pub(crate) fn parse_cert_fields<'a>(
    der: &'a [u8],
    on_uri: &mut impl FnMut(&'a str),
    on_dns: &mut impl FnMut(&'a str),
) -> Option<(Option<SystemTime>, Option<SystemTime>)> {
    let (tag, cert_body, rest) = read_tlv(der)?;
    if tag != 0x30 || !rest.is_empty() {
        return None;
    }
    let (tbs_tag, mut tbs, _) = read_tlv(cert_body)?;
    if tbs_tag != 0x30 {
        return None;
    }

    // Optional [0] EXPLICIT Version
    if tbs.first() == Some(&0xa0) {
        let (_, _, next) = read_tlv(tbs)?;
        tbs = next;
    }
    // serialNumber (INTEGER), signature (SEQUENCE), issuer (SEQUENCE)
    for expected in [0x02u8, 0x30, 0x30] {
        let (t, _, next) = read_tlv(tbs)?;
        if t != expected {
            return None;
        }
        tbs = next;
    }
    // validity (SEQUENCE { notBefore Time, notAfter Time })
    let (val_tag, val_body, next) = read_tlv(tbs)?;
    if val_tag != 0x30 {
        return None;
    }
    tbs = next;
    let (nb_tag, nb_bytes, val_rest) = read_tlv(val_body)?;
    let (na_tag, na_bytes, val_tail) = read_tlv(val_rest)?;
    if !val_tail.is_empty() {
        return None;
    }
    let not_before = parse_time(nb_tag, nb_bytes);
    let not_after = parse_time(na_tag, na_bytes);

    // subject (SEQUENCE), subjectPublicKeyInfo (SEQUENCE)
    for expected in [0x30u8, 0x30] {
        let (t, _, next) = read_tlv(tbs)?;
        if t != expected {
            return None;
        }
        tbs = next;
    }

    // Optional issuerUniqueID [1], subjectUniqueID [2], extensions [3]
    while !tbs.is_empty() {
        let (t, val, next) = read_tlv(tbs)?;
        tbs = next;
        if t == 0xa3 {
            parse_extensions(val, on_uri, on_dns)?;
            break;
        }
    }

    Some((not_before, not_after))
}

/// Extracts [`PeerAuth`] from a verified leaf certificate using default SAN precedence.
pub(crate) fn peer_auth_from_cert(cert: &CertificateDer<'_>) -> PeerAuth {
    let mut spiffe: Option<&str> = None;
    let mut first_uri: Option<&str> = None;
    let mut first_dns: Option<&str> = None;
    let Some((_, not_after)) = parse_cert_fields(
        cert.as_ref(),
        &mut |u| {
            if first_uri.is_none() {
                first_uri = Some(u);
            }
            if spiffe.is_none() && u.starts_with("spiffe://") {
                spiffe = Some(u);
            }
        },
        &mut |d| {
            if first_dns.is_none() {
                first_dns = Some(d);
            }
        },
    ) else {
        return PeerAuth::default();
    };
    let principal = spiffe.or(first_uri).or(first_dns).map(PeerPrincipal::new);
    PeerAuth { principal, expires_at: not_after }
}

fn parse_extensions<'a>(
    input: &'a [u8],
    on_uri: &mut impl FnMut(&'a str),
    on_dns: &mut impl FnMut(&'a str),
) -> Option<()> {
    let (seq_tag, mut exts, rest) = read_tlv(input)?;
    if seq_tag != 0x30 || !rest.is_empty() {
        return None;
    }
    while !exts.is_empty() {
        let (ext_tag, ext_body, next) = read_tlv(exts)?;
        exts = next;
        if ext_tag != 0x30 {
            return None;
        }
        let (oid_tag, oid, mut ext_rest) = read_tlv(ext_body)?;
        if oid_tag != 0x06 {
            return None;
        }
        // Optional critical BOOLEAN
        if ext_rest.first() == Some(&0x01) {
            let (_, _, after_bool) = read_tlv(ext_rest)?;
            ext_rest = after_bool;
        }
        let (val_tag, octets, tail) = read_tlv(ext_rest)?;
        if val_tag != 0x04 || !tail.is_empty() {
            return None;
        }
        if oid == OID_SUBJECT_ALT_NAME {
            parse_san(octets, on_uri, on_dns)?;
        }
    }
    Some(())
}

fn parse_san<'a>(octets: &'a [u8], on_uri: &mut impl FnMut(&'a str), on_dns: &mut impl FnMut(&'a str)) -> Option<()> {
    let (seq_tag, mut names, rest) = read_tlv(octets)?;
    if seq_tag != 0x30 || !rest.is_empty() {
        return None;
    }
    while !names.is_empty() {
        let (tag, value, next) = read_tlv(names)?;
        names = next;
        match tag {
            // [2] dNSName (IA5String)
            0x82 => {
                if !value.is_empty()
                    && value.len() <= axon::MAX_NAME
                    && let Ok(s) = std::str::from_utf8(value)
                    && axon::valid_text(s, axon::MAX_NAME)
                {
                    on_dns(s);
                }
            }
            // [6] uniformResourceIdentifier (IA5String)
            0x86 => {
                if !value.is_empty()
                    && value.len() <= axon::MAX_NAME
                    && let Ok(s) = std::str::from_utf8(value)
                    && axon::valid_text(s, axon::MAX_NAME)
                {
                    on_uri(s);
                }
            }
            _ => {}
        }
    }
    Some(())
}

/// Reads one DER TLV element `(tag, value_slice, remaining_slice)`.
#[inline]
fn read_tlv(input: &[u8]) -> Option<(u8, &[u8], &[u8])> {
    let (&tag, rest) = input.split_first()?;
    let (&len_byte, rest) = rest.split_first()?;
    let (len, rest) = if len_byte < 0x80 {
        (usize::from(len_byte), rest)
    } else if len_byte == 0x81 {
        let (&b0, rest) = rest.split_first()?;
        if b0 < 0x80 {
            return None;
        }
        (usize::from(b0), rest)
    } else if len_byte == 0x82 {
        let (&[b0, b1], rest) = rest.split_first_chunk::<2>()?;
        if b0 == 0 {
            return None;
        }
        (((b0 as usize) << 8) | (b1 as usize), rest)
    } else {
        let num_bytes = usize::from(len_byte & 0x7f);
        if num_bytes == 0 || num_bytes > 4 || rest.len() < num_bytes || rest[0] == 0 {
            return None;
        }
        let mut len = 0usize;
        for &b in &rest[..num_bytes] {
            len = (len << 8) | usize::from(b);
        }
        if len < 0x80 {
            return None;
        }
        (len, &rest[num_bytes..])
    };
    let (value, tail) = rest.split_at_checked(len)?;
    Some((tag, value, tail))
}

#[inline]
fn parse_two_digits_pair(a: u8, b: u8) -> Option<u32> {
    let da = a.wrapping_sub(b'0');
    let db = b.wrapping_sub(b'0');
    if da <= 9 && db <= 9 { Some(u32::from(da) * 10 + u32::from(db)) } else { None }
}

#[inline]
fn parse_time(tag: u8, bytes: &[u8]) -> Option<SystemTime> {
    let (year, &[m0, m1, d0, d1, h0, h1, n0, n1, s0, s1]): (i64, &[u8; 10]) = match tag {
        // UTCTime: YYMMDDHHMMSSZ
        0x17 => {
            let &[y0, y1, ref rest @ .., z] = bytes else { return None };
            if z != b'Z' {
                return None;
            }
            let rest: &[u8; 10] = rest.try_into().ok()?;
            let yy = parse_two_digits_pair(y0, y1)? as i64;
            let year = if yy >= 50 { 1900 + yy } else { 2000 + yy };
            (year, rest)
        }
        // GeneralizedTime: YYYYMMDDHHMMSS[.frac]Z
        0x18 => {
            if bytes.len() < 15 || bytes[bytes.len() - 1] != b'Z' {
                return None;
            }
            let &[y0, y1, y2, y3, ..] = bytes else { return None };
            let rest: &[u8; 10] = bytes[4..14].try_into().ok()?;
            let hi = parse_two_digits_pair(y0, y1)? as i64;
            let lo = parse_two_digits_pair(y2, y3)? as i64;
            (hi * 100 + lo, rest)
        }
        _ => return None,
    };
    let month = parse_two_digits_pair(m0, m1)?;
    let day = parse_two_digits_pair(d0, d1)?;
    let hour = parse_two_digits_pair(h0, h1)?;
    let minute = parse_two_digits_pair(n0, n1)?;
    let second = parse_two_digits_pair(s0, s1)?;
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) || hour >= 24 || minute >= 60 || second > 60 {
        return None;
    }
    let days = days_from_civil(year, month, day);
    let secs = days
        .checked_mul(86_400)?
        .checked_add(i64::from(hour) * 3600 + i64::from(minute) * 60 + i64::from(second.min(59)))?;
    if secs < 0 {
        return Some(SystemTime::UNIX_EPOCH);
    }
    Some(SystemTime::UNIX_EPOCH + Duration::from_secs(secs as u64))
}

/// Converts a proleptic Gregorian date to days since 1970-01-01.
#[inline]
fn days_from_civil(y: i64, m: u32, d: u32) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = (y - era * 400) as u64;
    let m = u64::from(m);
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + u64::from(d) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe as i64 - 719_468
}

/// Client-side TLS certificate verifier for workload / SPIFFE mTLS certificates whose identity is
/// carried in Subject Alternative Name URIs (or DNS SANs) independent of the node's dial name.
///
/// Validates the full X.509 certificate chain, signatures, and validity window against the given
/// `RootCertStore` (using rustls's WebPKI verifier), and optionally checks that the leaf carries
/// a URI SAN with `uri_prefix`.
pub struct WorkloadServerVerifier {
    chain: Arc<dyn ClientCertVerifier>,
    algs: WebPkiSupportedAlgorithms,
    uri_prefix: Option<String>,
}

impl fmt::Debug for WorkloadServerVerifier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WorkloadServerVerifier").field("uri_prefix", &self.uri_prefix).finish()
    }
}

impl WorkloadServerVerifier {
    /// Builds a verifier trusting certificates signed by `roots` using the ring crypto provider.
    pub fn new(roots: Arc<RootCertStore>) -> Result<Arc<Self>, crate::Error> {
        Self::with_provider(roots, Arc::new(tokio_rustls::rustls::crypto::ring::default_provider()), None)
    }

    /// Builds a verifier trusting certificates signed by `roots` and requiring a SPIFFE URI SAN
    /// within `trust_domain` (e.g. `"cluster.local"` -> `"spiffe://cluster.local/"`).
    pub fn spiffe(roots: Arc<RootCertStore>, trust_domain: impl AsRef<str>) -> Result<Arc<Self>, crate::Error> {
        let domain = trust_domain.as_ref().trim_matches('/');
        if domain.is_empty() {
            return Err(crate::Error::Config("trust domain must be non-empty"));
        }
        Self::with_provider(
            roots,
            Arc::new(tokio_rustls::rustls::crypto::ring::default_provider()),
            Some(format!("spiffe://{domain}/")),
        )
    }

    /// Builds a verifier using an explicit rustls `CryptoProvider` and optional URI SAN prefix.
    pub fn with_provider(
        roots: Arc<RootCertStore>,
        provider: Arc<CryptoProvider>,
        uri_prefix: Option<String>,
    ) -> Result<Arc<Self>, crate::Error> {
        let algs = provider.signature_verification_algorithms;
        let chain = WebPkiClientVerifier::builder_with_provider(roots, provider)
            .build()
            .map_err(|_| crate::Error::Config("invalid root certificate store"))?;
        Ok(Arc::new(Self { chain, algs, uri_prefix }))
    }
}

impl ServerCertVerifier for WorkloadServerVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, TlsError> {
        self.chain.verify_client_cert(end_entity, intermediates, now)?;
        let info = parse_cert_info(end_entity).ok_or(TlsError::InvalidCertificate(CertificateError::BadEncoding))?;
        if let Some(prefix) = &self.uri_prefix {
            if !info.uris.iter().any(|u| u.starts_with(prefix.as_str())) {
                return Err(TlsError::InvalidCertificate(CertificateError::NotValidForName));
            }
        } else if info.primary_principal().is_none() {
            return Err(TlsError::InvalidCertificate(CertificateError::NotValidForName));
        }
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, TlsError> {
        verify_tls12_signature(message, cert, dss, &self.algs)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, TlsError> {
        verify_tls13_signature(message, cert, dss, &self.algs)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.algs.supported_schemes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_spiffe_uri_dns_and_validity_from_x509_leaf() {
        let key = rcgen::KeyPair::generate().unwrap();
        let mut params = rcgen::CertificateParams::new(vec!["worker-1.backend.example".to_owned()]).unwrap();
        params
            .subject_alt_names
            .push(rcgen::SanType::URI("spiffe://cluster.local/ns/default/sa/worker".try_into().unwrap()));
        params.not_before = rcgen::date_time_ymd(2025, 1, 15);
        params.not_after = rcgen::date_time_ymd(2030, 6, 30);
        let cert = params.self_signed(&key).unwrap();
        let info = parse_cert_info(cert.der()).expect("parsed leaf");
        assert_eq!(info.uris, ["spiffe://cluster.local/ns/default/sa/worker"]);
        assert_eq!(info.dns_names, ["worker-1.backend.example"]);
        assert_eq!(info.primary_principal().as_deref(), Some("spiffe://cluster.local/ns/default/sa/worker"));
        let nb = info.not_before.expect("not_before").duration_since(SystemTime::UNIX_EPOCH).unwrap().as_secs();
        let na = info.not_after.expect("not_after").duration_since(SystemTime::UNIX_EPOCH).unwrap().as_secs();
        assert_eq!(nb, days_from_civil(2025, 1, 15) as u64 * 86_400);
        assert_eq!(na, days_from_civil(2030, 6, 30) as u64 * 86_400);
    }

    #[test]
    fn generalized_time_after_2049_and_dns_fallback_parse_cleanly() {
        let key = rcgen::KeyPair::generate().unwrap();
        let mut params = rcgen::CertificateParams::new(vec!["*.frontend.example".to_owned()]).unwrap();
        params.not_before = rcgen::date_time_ymd(2026, 1, 1);
        params.not_after = rcgen::date_time_ymd(2055, 3, 10);
        let cert = params.self_signed(&key).unwrap();
        let info = parse_cert_info(cert.der()).expect("parsed leaf");
        assert!(info.uris.is_empty());
        assert_eq!(info.dns_names, ["*.frontend.example"]);
        assert_eq!(info.primary_principal().as_deref(), Some("*.frontend.example"));
        let na = info.not_after.expect("not_after").duration_since(SystemTime::UNIX_EPOCH).unwrap().as_secs();
        assert_eq!(na, days_from_civil(2055, 3, 10) as u64 * 86_400);
    }

    #[test]
    fn malformed_and_truncated_der_returns_none_without_panicking() {
        let key = rcgen::KeyPair::generate().unwrap();
        let params = rcgen::CertificateParams::new(vec!["node-a".to_owned()]).unwrap();
        let der = params.self_signed(&key).unwrap().der().to_vec();
        for cut in 0..der.len() {
            let truncated = CertificateDer::from(&der[..cut]);
            assert!(parse_cert_info(&truncated).is_none(), "truncated at {cut} should not parse");
        }
        assert!(parse_cert_info(&CertificateDer::from(&[][..])).is_none());
        assert!(parse_cert_info(&CertificateDer::from(&[0x30, 0x80, 0x00, 0x00][..])).is_none());
        assert!(parse_cert_info(&CertificateDer::from(&[0x30, 0x81, 0x01, 0x00][..])).is_none());
    }
}
