//! High-concurrency remote actor RPC benchmark (256 to 32k in-flight calls over TCP loopback).
//! `cargo run --release -p axon-cluster --example rpc_scale`
#![expect(clippy::disallowed_methods, reason = "a benchmark measures real time")]

use std::sync::Arc;
use std::time::Instant;

use axon::{Actor, ActorSystem, Context, MailboxLimits};
use axon_cluster::*;
use axon_net::SharedSecret;
use bytes::Bytes;

struct Echo;

impl Actor for Echo {
    type Message = (Bytes, Option<Reply>);
    type Error = ();

    fn on_message(&mut self, (body, reply): Self::Message, _: &mut Context<'_, Self>) -> Result<(), ()> {
        drop(reply.map(|r| r.send(body)));
        Ok(())
    }
}

struct EchoApi;

impl WireProtocol for EchoApi {
    type Message = Bytes;
    type Reply = Bytes;
    const ID: u64 = 0xE1;
    const SCHEMA: u16 = 1;

    fn encode(body: Bytes) -> Result<Bytes, CallError> {
        Ok(body)
    }

    fn decode_reply(body: Bytes) -> Result<Bytes, CallError> {
        Ok(body)
    }
}

impl ActorProtocol for EchoApi {
    type Mailbox = (Bytes, Option<Reply>);

    fn encode_reply(body: Bytes) -> Result<Bytes, CallError> {
        Ok(body)
    }

    fn decode(body: Bytes, reply: Option<Reply>) -> Result<Self::Mailbox, Rejection> {
        Ok((body, reply))
    }
}

fn tls_pair() -> Option<Tls> {
    if !std::env::var_os("AXON_TLS").is_some_and(|v| !v.is_empty() && v != "0") {
        return None;
    }
    use axon_net::rustls::pki_types::PrivatePkcs8KeyDer;
    use axon_net::rustls::server::WebPkiClientVerifier;
    use axon_net::rustls::{ClientConfig, RootCertStore, ServerConfig};
    use std::sync::OnceLock;

    static PAIR: OnceLock<Tls> = OnceLock::new();
    Some(
        PAIR.get_or_init(|| {
            let made = rcgen::generate_simple_self_signed(vec![
                "server".to_owned(),
                "client".to_owned(),
                "localhost".to_owned(),
            ])
            .unwrap();
            let cert = made.cert.der().clone();
            let key = PrivatePkcs8KeyDer::from(made.key_pair.serialize_der());
            let mut roots = RootCertStore::empty();
            roots.add(cert.clone()).unwrap();
            let roots = Arc::new(roots);
            let provider = Arc::new(axon_net::default_crypto_provider());
            let verifier =
                WebPkiClientVerifier::builder_with_provider(roots.clone(), provider.clone()).build().unwrap();
            let server = ServerConfig::builder_with_provider(provider.clone())
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_client_cert_verifier(verifier)
                .with_single_cert(vec![cert.clone()], key.clone_key().into())
                .unwrap();
            let client = ClientConfig::builder_with_provider(provider)
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_root_certificates(roots)
                .with_client_auth_cert(vec![cert], key.into())
                .unwrap();
            Tls { server: Arc::new(server), client: Arc::new(client) }
        })
        .clone(),
    )
}

async fn node(id: &str, discovery: &MemoryDiscovery, out_frames: usize) -> (ActorSystem, Cluster) {
    let tls = tls_pair();
    let mut transport = axon_net::Config::new(id, SharedSecret::new(*b"benchmark-secret-0123").unwrap());
    transport.allow_plaintext = tls.is_none();
    transport.lanes.live.limits.outbound_frames = out_frames;
    transport.lanes.live.limits.inbound_frames = out_frames;
    transport.lanes.live.limits.outbound_bytes = 64 << 20;
    transport.lanes.live.limits.inbound_bytes = 64 << 20;
    let mut cfg = ClusterConfig::new("127.0.0.1:0".parse().unwrap(), transport, discovery.clone());
    cfg.tls = tls;
    cfg.max_pending = 1 << 16;
    cfg.max_inbound_replies = 1 << 16;
    let system = ActorSystem::builder().build().unwrap();
    let cluster = Cluster::start(&system, cfg).await.unwrap();
    (system, cluster)
}

async fn bench_level(
    label: &str,
    remote: Arc<RemoteRef<EchoApi>>,
    shared_ref: bool,
    in_flight: usize,
    total_reqs: usize,
    body: Bytes,
) {
    let per_worker = (total_reqs / in_flight).max(4);
    let actual_total = per_worker * in_flight;
    let start = Instant::now();
    let mut workers = tokio::task::JoinSet::new();
    for _ in 0..in_flight {
        let remote = remote.clone();
        let cloned = (!shared_ref).then(|| (*remote).clone());
        let body = body.clone();
        workers.spawn(async move {
            let mut lats = Vec::with_capacity(per_worker);
            for _ in 0..per_worker {
                let t0 = Instant::now();
                if let Some(r) = &cloned {
                    r.request(body.clone()).await.unwrap();
                } else {
                    remote.request(body.clone()).await.unwrap();
                }
                lats.push(t0.elapsed().as_nanos() as u64);
            }
            lats
        });
    }
    let mut all = Vec::with_capacity(actual_total);
    while let Some(res) = workers.join_next().await {
        all.extend_from_slice(&res.unwrap());
    }
    let elapsed = start.elapsed().as_secs_f64();
    all.sort_unstable();
    let pct = |p: f64| all[((all.len() - 1) as f64 * p) as usize] as f64 / 1e3;
    println!(
        "{label:<22} inflight={in_flight:>5} req/s={:>9.0} p50={:>7.1}us p99={:>8.1}us p99.9={:>8.1}us",
        actual_total as f64 / elapsed,
        pct(0.50),
        pct(0.99),
        pct(0.999),
    );
}

#[tokio::main]
async fn main() {
    for (out_frames, tag) in [(4096usize, "out4k"), (65536usize, "out64k")] {
        let discovery = MemoryDiscovery::new();
        let (server_sys, server) = node("server", &discovery, out_frames).await;
        let (_client_sys, client) = node("client", &discovery, out_frames).await;
        let actor = server_sys
            .spawn(Echo)
            .mailbox(MailboxLimits { messages: 65536, ..MailboxLimits::default() })
            .start()
            .unwrap();
        server.publish::<EchoApi>(&actor, "echo").unwrap();
        client.wait_view(|view| view.members.len() == 2).await.unwrap();
        let remote = Arc::new(client.resolve::<EchoApi>("echo").await.unwrap());
        let body256 = Bytes::from(vec![7u8; 256]);
        let body4k = Bytes::from(vec![7u8; 4096]);

        for _ in 0..2000 {
            remote.request(body256.clone()).await.unwrap();
        }
        for &inflight in &[256usize, 1024, 4096, 8192, 16384, 32768] {
            let total = (inflight * 16).clamp(200_000, 400_000);
            bench_level(&format!("cloned-{tag}-256B"), remote.clone(), false, inflight, total, body256.clone()).await;
        }
        for &inflight in &[1024usize, 8192, 32768] {
            let total = (inflight * 16).clamp(200_000, 400_000);
            bench_level(&format!("shared-{tag}-256B"), remote.clone(), true, inflight, total, body256.clone()).await;
        }
        if out_frames == 65536 {
            for &inflight in &[256usize, 4096] {
                bench_level(&format!("cloned-{tag}-4KB"), remote.clone(), false, inflight, 100_000, body4k.clone())
                    .await;
            }
        }
    }
}
