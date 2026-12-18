//! Same-process TCP loopback: one-way throughput, then sequential echo RTT.
//! usage: loopback [frames] [payload bytes]
#![expect(clippy::disallowed_methods, reason = "a benchmark measures real time")]
use std::time::Instant;

use axon_net::*;
use bytes::Bytes;

fn tls_enabled() -> bool {
    std::env::var_os("AXON_TLS").is_some_and(|v| !v.is_empty() && v != "0")
}

fn tls_pair() -> (std::sync::Arc<axon_net::rustls::ServerConfig>, ClientTls) {
    use axon_net::rustls::pki_types::{PrivatePkcs8KeyDer, ServerName};
    use axon_net::rustls::{ClientConfig, RootCertStore, ServerConfig};
    use std::sync::{Arc, OnceLock};

    static PAIR: OnceLock<(Arc<ServerConfig>, ClientTls)> = OnceLock::new();
    let (srv, cli) = PAIR.get_or_init(|| {
        let made = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
        let cert = made.cert.der().clone();
        let key = PrivatePkcs8KeyDer::from(made.key_pair.serialize_der());
        let mut roots = RootCertStore::empty();
        roots.add(cert.clone()).unwrap();
        let provider = Arc::new(axon_net::default_crypto_provider());
        let server = ServerConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![cert], key.into())
            .unwrap();
        let client = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(Arc::new(roots))
            .with_no_client_auth();
        (Arc::new(server), ClientTls { name: ServerName::try_from("localhost").unwrap(), config: Arc::new(client) })
    });
    (srv.clone(), cli.clone())
}

fn config(name: &str, codec: Compression, tls: bool) -> Config {
    let mut cfg = Config::new(name, SharedSecret::new("local-benchmark-only").unwrap());
    cfg.allow_plaintext = !tls;
    cfg.lanes.control.compression = codec;
    cfg.compression_threshold = 0;
    cfg.compression_min_savings = 1;
    cfg
}

async fn sessions(codec: Compression) -> (Session, Session) {
    let any = "127.0.0.1:0".parse().unwrap();
    let tls = tls_enabled();
    let (server_tls, client_tls) = if tls {
        let (s, c) = tls_pair();
        (Some(s), Some(c))
    } else {
        (None, None)
    };
    let mut listener =
        Listener::bind(any, server_tls, config("server", codec, tls), AcceptLimits::default()).await.unwrap();
    let client = connect(listener.local_addr(), Lane::Control, client_tls.as_ref(), &config("client", codec, tls))
        .await
        .unwrap();
    (client, listener.accept().await.unwrap())
}

async fn throughput(codec: Compression, payload: Bytes, frames: u64) -> (f64, f64) {
    let (client, mut server) = sessions(codec).await;
    let receiving = tokio::spawn(async move {
        for id in 0..frames {
            assert_eq!(server.receiver.recv().await.unwrap().id, id);
        }
        server
    });
    let started = Instant::now();
    for id in 0..frames {
        let frame = Frame { id, payload: payload.clone(), ..Default::default() };
        client.sender.submit(frame, None).await.unwrap();
    }
    client.sender.flush().await.unwrap();
    let _server = receiving.await.unwrap();
    let stats = client.sender.stats();
    (started.elapsed().as_secs_f64(), stats.tx_wire_bytes as f64 / stats.tx_payload_bytes as f64)
}

async fn roundtrip(codec: Compression, payload: Bytes, frames: usize) -> (f64, f64) {
    let (mut client, mut server) = sessions(codec).await;
    tokio::spawn(async move {
        while let Ok(got) = server.receiver.recv().await {
            let _ = server.sender.submit(got.into_frame(), None).await;
        }
    });
    let mut samples = Vec::with_capacity(frames);
    for id in 0..frames as u64 {
        let started = Instant::now();
        client.sender.submit(Frame { id, payload: payload.clone(), ..Default::default() }, None).await.unwrap();
        assert_eq!(client.receiver.recv().await.unwrap().id, id);
        samples.push(started.elapsed().as_nanos() as f64 / 1e3);
    }
    samples.sort_unstable_by(f64::total_cmp);
    (samples[frames / 2], samples[(frames - 1) * 99 / 100])
}

#[tokio::main]
async fn main() {
    let mut args = std::env::args().skip(1).map(|a| a.parse::<usize>().expect("number"));
    let (frames, size) = (args.next().unwrap_or(200_000), args.next().unwrap_or(256));
    println!("pattern       codec    frames/s    payload MB/s  wire/payload  RTT p50 us  RTT p99 us");
    for pattern in ["repeated", "pseudorandom"] {
        let mut state = 0x1234_5678_u32;
        let payload: Bytes = (0..size)
            .map(|i| {
                if pattern == "repeated" {
                    return (i % 16) as u8;
                }
                state ^= state << 13;
                state ^= state >> 17;
                state ^= state << 5;
                state as u8
            })
            .collect();
        for codec in [Compression::None, Compression::Lz4, Compression::Zstd] {
            let (elapsed, ratio) = throughput(codec, payload.clone(), frames as u64).await;
            let (p50, p99) = roundtrip(codec, payload.clone(), frames.clamp(100, 10_000)).await;
            println!(
                "{pattern:<13} {:<6} {:>11.0} {:>15.1} {ratio:>13.3} {p50:>11.1} {p99:>11.1}",
                format!("{codec:?}"),
                frames as f64 / elapsed,
                (frames * size) as f64 / elapsed / 1e6,
            );
        }
    }
}
