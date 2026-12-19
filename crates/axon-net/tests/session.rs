#![expect(clippy::disallowed_methods, reason = "these tests run on real threads and real time")]
use std::collections::HashMap;
use std::io;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axon_net::rustls::pki_types::{PrivatePkcs8KeyDer, ServerName};
use axon_net::rustls::server::WebPkiClientVerifier;
use axon_net::rustls::{ClientConfig, ServerConfig};
use axon_net::*;
use bytes::Bytes;
use common::{Identity, config, identity, one_way, trust};
use tokio::sync::mpsc;
use tokio::time::Instant;

mod common;

const SECOND: Duration = Duration::from_secs(1);
const MS: Duration = Duration::from_millis(1);

fn frame(id: u64, payload: impl Into<Bytes>) -> Frame {
    Frame { kind: 1, schema: 1, protocol: 42, id, payload: payload.into(), ..Frame::default() }
}

async fn pair(a: &Config, b: &Config) -> (Result<Session, Error>, Result<Session, Error>) {
    pair_on(Lane::Control, a, b).await
}

async fn pair_on(lane: Lane, a: &Config, b: &Config) -> (Result<Session, Error>, Result<Session, Error>) {
    let (x, y) = tokio::io::duplex(1 << 16);
    tokio::join!(establish(x, Role::Initiator(lane), a), establish(y, Role::Responder, b))
}

async fn connected(a: &Config, b: &Config) -> (Session, Session) {
    connected_on(Lane::Control, a, b).await
}

async fn connected_on(lane: Lane, a: &Config, b: &Config) -> (Session, Session) {
    let (a, b) = pair_on(lane, a, b).await;
    (a.unwrap(), b.unwrap())
}

#[tokio::test]
async fn frames_arrive_in_order_with_each_codec_and_stats_add_up() {
    for codec in [Compression::None, Compression::Lz4, Compression::Zstd] {
        let mut a = config("a");
        a.lanes.control.compression = codec;
        let (a, mut b) = connected(&a, &config("b")).await;
        assert_eq!((a.peer().identity.node_id.as_str(), a.peer().compression), ("b", codec));
        let sender = a.sender.clone();
        let sending = tokio::spawn(async move {
            for i in 0..500 {
                sender.submit(frame(i, vec![i as u8; 1500]), None).await.unwrap();
            }
            sender.flush().await.unwrap();
        });
        for i in 0..500 {
            let got = b.receiver.recv().await.unwrap();
            assert_eq!((got.id, got.kind, got.protocol, &got.payload[..]), (i, 1, 42, &vec![i as u8; 1500][..]));
        }
        sending.await.unwrap();
        let (tx, rx) = (a.sender.stats(), b.sender.stats());
        assert_eq!(
            (tx.tx_frames, rx.rx_frames, tx.tx_payload_bytes, rx.rx_payload_bytes),
            (500, 500, 750_000, 750_000)
        );
        assert_eq!(tx.tx_wire_bytes, rx.rx_wire_bytes);
        assert_eq!(tx.tx_compressed_frames, if codec == Compression::None { 0 } else { 500 });
        assert!(tx.tx_batches < 500 && (codec == Compression::None || tx.tx_wire_bytes < 100_000));
        assert_eq!((tx.outbound_queued_frames, tx.outbound_reserved_bytes, rx.inbound_reserved_bytes), (0, 0, 0));
    }
}

#[tokio::test]
async fn a_packed_frame_crosses_a_session_without_a_codec_and_a_bad_one_is_handed_back() {
    let mut small = config("b");
    small.lanes.control.limits.max_frame = 16 << 10;
    let (a, mut b) = connected(&config("a"), &small).await;
    assert_eq!(a.peer().compression, Compression::None);
    let payload = b"abcd".repeat(2000);
    let packed =
        Frame { payload: axon_net::frame::pack(&payload, 1).unwrap(), packed: Compression::Zstd, ..frame(7, "") };
    a.sender.submit(packed.clone(), None).await.unwrap();
    a.sender.flush().await.unwrap();
    let got = b.receiver.recv().await.unwrap();
    assert_eq!((got.id, got.packed, &got.payload[..]), (7, Compression::None, &payload[..]));
    let (tx, rx) = (a.sender.stats(), b.sender.stats());
    assert_eq!((tx.tx_payload_bytes, rx.rx_payload_bytes, tx.tx_compressed_frames), (8000, 8000, 1));
    assert!(tx.tx_wire_bytes < 200);

    // Small on the wire, too large once decoded for this peer: refused here, the session lives.
    let big = Frame { payload: axon_net::frame::pack(&vec![0; (16 << 10) + 1], 1).unwrap(), ..packed.clone() };
    assert_eq!(a.sender.try_submit(big).unwrap_err().reason, SubmitReason::Oversized);
    let short = Frame { payload: Bytes::from_static(b"ab"), ..packed.clone() };
    assert_eq!(a.sender.try_submit(short).unwrap_err().reason, SubmitReason::Oversized);
    a.sender.submit(packed, None).await.unwrap();
    assert_eq!(b.receiver.recv().await.unwrap().payload.len(), 8000);
}

struct DenyAll;

impl Authenticator for DenyAll {
    fn authorize(&self, _: &PeerContext<'_>) -> bool {
        false
    }
}

#[tokio::test]
async fn authentication_is_mutual_and_default_deny() {
    let mut wrong = config("b");
    wrong.auth = Arc::new(SharedSecret::new("a-different-secret").unwrap());
    let mut other_ns = config("b");
    other_ns.namespace = "staging".into();
    let mut deny = config("b");
    deny.auth = Arc::new(DenyAll);
    for bad in [wrong, other_ns, deny] {
        let (a, b) = pair(&config("a"), &bad).await;
        assert!(matches!((a.err(), b.err()), (Some(Error::Auth), Some(Error::Auth))));
        let (b, a) = pair(&bad, &config("a")).await;
        assert!(matches!((a.err(), b.err()), (Some(Error::Auth), Some(Error::Auth))));
    }
    assert!(SharedSecret::new("short").is_err());

    let mut plain = config("a");
    plain.allow_plaintext = false;
    let mut unnamed = config("a");
    unnamed.namespace = String::new();
    let any = "127.0.0.1:0".parse().unwrap();
    for bad in [plain, unnamed] {
        assert!(matches!(pair(&bad, &config("b")).await.0, Err(Error::Config(_))));
        assert!(matches!(connect(any, Lane::Control, None, &bad).await, Err(Error::Config(_))));
        assert!(matches!(Listener::bind(any, None, bad, AcceptLimits::default()).await, Err(Error::Config(_))));
    }
}

#[tokio::test]
async fn garbage_and_silence_fail_the_handshake_without_detail() {
    use tokio::io::AsyncWriteExt;
    let (mut x, y) = tokio::io::duplex(1 << 16);
    x.write_all(b"GET / HTTP/1.1\r\n\r\n").await.unwrap();
    let got = establish(y, Role::Responder, &config("b")).await;
    assert!(matches!(got, Err(Error::Negotiation(Negotiation::Magic))));

    let (_silent, y) = tokio::io::duplex(1 << 16);
    let mut cfg = config("b");
    // A silent peer times out in 50 ms, not the shipped 5 s.
    (cfg.handshake_timeout, cfg.connect_timeout) = (Duration::from_millis(50), Duration::from_millis(50));
    assert!(matches!(establish(y, Role::Responder, &cfg).await, Err(Error::Timeout(Timeout::Handshake))));
}

/// Wire v8 is a clean break: a v8 node speaks only 8, so it and a v7 node refuse each other, each naming both ranges,
/// in either direction of the dial.
#[tokio::test]
async fn a_v8_node_and_a_v7_node_refuse_each_other_naming_both_ranges() {
    assert_eq!(VERSIONS, 8..=8);
    let mut v7 = config("old");
    v7.versions = 7..=7;
    let v8 = config("new");
    let version = |ours, theirs| format!("{:?}", Some(Error::Negotiation(Negotiation::Version { ours, theirs })));
    for (dials, answers, refused) in [(&v7, &v8, [(7, 7), (8, 8)]), (&v8, &v7, [(8, 8), (7, 7)])] {
        let (a, b) = pair(dials, answers).await;
        let seen = (format!("{:?}", a.err()), format!("{:?}", b.err()));
        assert_eq!(seen, (version(refused[0], refused[1]), version(refused[1], refused[0])));
    }
}

/// Each side speaks a range of wire versions, and a session runs the highest both speak. Only ranges that do not meet
/// are refused, by both sides, naming both, and a listener counts that apart from other failed negotiations.
#[tokio::test]
async fn a_session_runs_the_highest_version_both_speak_and_ranges_that_do_not_meet_are_refused_naming_both() {
    let speaking = |node: &str, versions: std::ops::RangeInclusive<u16>| {
        let mut cfg = config(node);
        cfg.versions = versions;
        cfg
    };
    assert_eq!(config("a").versions, VERSIONS);
    for (x, y, runs) in [(2..=3, 2..=3, 3), (2..=2, 2..=3, 2), (2..=3, 3..=4, 3), (2..=5, 3..=3, 3)] {
        for (x, y) in [(x.clone(), y.clone()), (y, x)] {
            let (a, b) = connected(&speaking("a", x.clone()), &speaking("b", y.clone())).await;
            assert_eq!((a.peer().version, b.peer().version), (runs, runs), "{x:?} with {y:?}");
        }
    }
    let (a, b) = pair(&speaking("a", 2..=2), &speaking("b", 3..=4)).await;
    let (a, b) = (a.err(), b.err());
    let version = |ours, theirs| Some(Error::Negotiation(Negotiation::Version { ours, theirs }));
    assert_eq!(
        (format!("{a:?}"), format!("{b:?}")),
        (format!("{:?}", version((2, 2), (3, 4))), format!("{:?}", version((3, 4), (2, 2))))
    );
    let said = a.unwrap().to_string();
    assert!(said.contains("2..=2") && said.contains("3..=4"), "{said}");

    let any = "127.0.0.1:0".parse().unwrap();
    let listener = Listener::bind(any, None, speaking("server", 3..=4), AcceptLimits::default()).await.unwrap();
    let refused = connect(listener.local_addr(), Lane::Control, None, &speaking("client", 2..=2)).await.err();
    assert!(matches!(refused, Some(Error::Negotiation(Negotiation::Version { .. }))), "{refused:?}");
    handshake_failures(&listener).await;
    assert_eq!((HANDSHAKE_FAILURE_REASONS[4], listener.stats().handshake_failures), ("version", [0, 0, 0, 0, 1]));

    // Version 1's hello, `"AXON" | version u16 | body_len u16 | body`, is refused as version 1, not as a malformed one.
    let mut v1 = b"AXON\x00\x01\x00\x40".to_vec();
    v1.resize(8 + 0x40, 7);
    let (mut x, y) = tokio::io::duplex(1 << 16);
    tokio::io::AsyncWriteExt::write_all(&mut x, &v1).await.unwrap();
    let low_high = (*VERSIONS.start(), *VERSIONS.end());
    let refused = establish(y, Role::Responder, &config("b")).await.err();
    let v1_refused =
        matches!(refused, Some(Error::Negotiation(Negotiation::Version { ours, theirs: (1, 1) })) if ours == low_high);
    assert!(v1_refused, "{refused:?}");

    #[expect(clippy::reversed_empty_ranges, reason = "an empty range is the case under test")]
    for bad in [1..=2, 3..=2] {
        assert!(matches!(pair(&speaking("a", bad), &config("b")).await.0, Err(Error::Config(_))));
    }
}

/// Each lane negotiates its own codec and frame size, from each end's entry for it, and has its own outbox.
#[tokio::test]
async fn compression_is_negotiated_and_limits_only_shrink() {
    let mut a = config("a");
    a.lanes.live.compression = Compression::Zstd;
    a.lanes.bulk.compression = Compression::Lz4;
    a.lanes.live.limits.outbound_frames = 2;
    let mut b = config("b");
    b.accept = Codecs::NONE.with(Compression::Lz4);
    b.lanes.live.limits.max_frame = 4096;
    let ((live, mut far_live), (bulk, _far_bulk)) =
        (connected_on(Lane::Live, &a, &b).await, connected_on(Lane::Bulk, &a, &b).await);
    let peer = |s: &Session| (s.peer().compression, s.peer().max_frame);
    assert_eq!((peer(&live), peer(&far_live)), ((Compression::None, 4096), (Compression::None, 4096)));
    assert_eq!(peer(&bulk), (Compression::Lz4, 8 << 20), "Bulk's frame is 8 MiB at both ends by default");

    let rejected = live.sender.try_submit(frame(1, vec![0; 4097])).unwrap_err();
    assert_eq!((rejected.reason, rejected.frame.payload.len()), (SubmitReason::Oversized, 4097));
    live.sender.try_submit(frame(2, vec![0; 4096])).unwrap();
    assert_eq!(far_live.receiver.recv().await.unwrap().id, 2);
    assert_eq!(live.sender.stats().tx_compressed_frames, 0);
    bulk.sender.try_submit(frame(3, vec![0; 64 << 10])).unwrap();
    bulk.sender.flush().await.unwrap();
    assert_eq!(bulk.sender.stats().tx_compressed_frames, 1);

    // Live's outbox fills while its peer reads nothing; Bulk's still takes frames.
    let full = loop {
        if let Err(e) = live.sender.try_submit(frame(4, vec![0; 4096])) {
            break e.reason;
        }
    };
    assert_eq!(full, SubmitReason::Full);
    bulk.sender.try_submit(frame(5, "")).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_frame_to_an_idle_session_is_written_by_the_caller_even_off_the_runtime() {
    let (a, mut b) = connected(&config("a"), &config("b")).await;
    // Past the keepalive each side sends as the session comes up, and its answer.
    while a.sender.stats().pongs == 0 || b.sender.stats().pongs == 0 {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    tokio::time::sleep(Duration::from_millis(1)).await;
    let (sender, batches) = (a.sender.clone(), a.sender.stats().tx_batches);
    let stats = std::thread::spawn(move || {
        sender.try_submit(frame(0, "now")).unwrap();
        sender.stats()
    });
    let stats = stats.join().unwrap();
    assert_eq!((stats.tx_frames, stats.tx_batches - batches, stats.outbound_reserved_bytes), (1, 1, 0));
    assert_eq!(b.receiver.recv().await.unwrap().id, 0);
}

#[tokio::test]
async fn a_full_outbox_rejects_definitely_and_credit_returns_when_frames_drop() {
    let mut a = config("a");
    a.lanes.control.limits.outbound_frames = 4;
    let mut b = config("b");
    b.lanes.control.limits.inbound_frames = 1;
    let (x, y) = tokio::io::duplex(1024);
    let (a, b) = tokio::join!(establish(x, Role::Initiator(Lane::Control), &a), establish(y, Role::Responder, &b));
    let (a, mut b) = (a.unwrap(), b.unwrap());

    let mut admitted = 0;
    let full = loop {
        match a.sender.try_submit(frame(admitted, vec![7; 1024])) {
            Ok(()) => admitted += 1,
            Err(e) => break e,
        }
        tokio::task::yield_now().await;
    };
    assert_eq!((full.reason, full.frame.id), (SubmitReason::Full, admitted));
    let waited = a.sender.submit(full.frame, Some(Instant::now() + Duration::from_millis(30))).await.unwrap_err();
    assert_eq!(waited.reason, SubmitReason::Deadline);
    assert_eq!(a.sender.stats().tx_rejected, [1, 0, 1, 0]);

    let pending = tokio::spawn({
        let sender = a.sender.clone();
        async move { sender.submit(waited.frame, None).await }
    });
    for i in 0..=admitted {
        assert_eq!(b.receiver.recv().await.unwrap().id, i);
    }
    pending.await.unwrap().unwrap();
}

#[tokio::test]
async fn shutdown_flushes_then_the_peer_sees_a_clean_close() {
    let (a, mut b) = connected(&config("a"), &config("b")).await;
    // A deadline already passed still admits a frame that fits: it only bounds a wait for room.
    for i in 0..100 {
        a.sender.submit(frame(i, "bye"), Some(Instant::now())).await.unwrap();
    }
    a.sender.shutdown(Instant::now() + SECOND).await.unwrap();
    assert_eq!(a.sender.try_submit(frame(0, "late")).unwrap_err().reason, SubmitReason::Closed);
    for i in 0..100 {
        assert_eq!(b.receiver.recv().await.unwrap().id, i);
    }
    assert!(matches!(b.receiver.recv().await, Err(Error::PeerClosed)));
    assert!(matches!(a.sender.closed().await, Error::Closed));
    assert_eq!(b.sender.stats().closed, Some("peer_closed"));
}

#[tokio::test]
async fn dropping_the_receiver_closes_both_directions() {
    let (a, b) = connected(&config("a"), &config("b")).await;
    drop(a.receiver);
    assert!(matches!(a.sender.closed().await, Error::Closed));
    assert!(matches!(b.sender.closed().await, Error::PeerClosed));
}

#[tokio::test(start_paused = true)]
async fn keepalive_holds_an_idle_session_open_and_measures_rtt() {
    let (a, b) = connected(&config("a"), &config("b")).await;
    tokio::time::sleep(Duration::from_secs(300)).await;
    let stats = a.sender.stats();
    assert!(a.sender.is_active() && b.sender.is_active());
    assert!(stats.pings >= 29 && stats.pongs >= 29 && stats.tx_frames == 0);
}

/// A stream whose bytes arrive `delay` after they were written, each way.
fn delayed(delay: Duration) -> (tokio::io::DuplexStream, tokio::io::DuplexStream) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    async fn carry(
        mut from: tokio::io::ReadHalf<tokio::io::DuplexStream>,
        mut to: impl AsyncWriteExt + Unpin + Send + 'static,
        delay: Duration,
    ) {
        let (tx, mut rx) = mpsc::channel::<(Instant, Vec<u8>)>(1024);
        tokio::spawn(async move {
            while let Some((at, bytes)) = rx.recv().await {
                tokio::time::sleep_until(at).await;
                if to.write_all(&bytes).await.is_err() {
                    return;
                }
            }
        });
        let mut buf = vec![0; 1 << 16];
        while let Ok(n @ 1..) = from.read(&mut buf).await {
            if tx.send((Instant::now() + delay, buf[..n].to_vec())).await.is_err() {
                return;
            }
        }
    }
    let ((a, a_far), (b, b_far)) = (tokio::io::duplex(1 << 16), tokio::io::duplex(1 << 16));
    let ((a_rx, a_tx), (b_rx, b_tx)) = (tokio::io::split(a_far), tokio::io::split(b_far));
    tokio::spawn(carry(a_rx, b_tx, delay));
    tokio::spawn(carry(b_rx, a_tx, delay));
    (a, b)
}

/// A session pings as it comes up, so the round trip is known after one, not after a `keepalive_interval`.
#[tokio::test(start_paused = true)]
async fn the_round_trip_is_known_one_round_trip_after_a_dial() {
    let (x, y) = delayed(Duration::from_millis(100));
    let (a, b) = (config("a"), config("b"));
    let (a, b) = tokio::join!(establish(x, Role::Initiator(Lane::Control), &a), establish(y, Role::Responder, &b));
    let (a, b) = (a.unwrap(), b.unwrap());
    assert_eq!(a.sender.min_rtt(), Duration::ZERO);
    tokio::time::sleep(Duration::from_millis(300)).await;
    for end in [&a, &b] {
        let rtt = end.sender.min_rtt();
        assert!((Duration::from_millis(200)..Duration::from_millis(210)).contains(&rtt), "{rtt:?}");
    }
}

/// A stream that carries bytes each way until `cut` is set, then drops them, and the close of the end that gives up.
fn cuttable(cut: Arc<std::sync::atomic::AtomicBool>) -> (tokio::io::DuplexStream, tokio::io::DuplexStream) {
    use std::sync::atomic::Ordering::Relaxed;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let carry = |mut from: tokio::io::ReadHalf<tokio::io::DuplexStream>,
                 mut to: tokio::io::WriteHalf<tokio::io::DuplexStream>,
                 cut: Arc<std::sync::atomic::AtomicBool>| async move {
        let mut buf = vec![0; 1 << 16];
        while let Ok(n @ 1..) = from.read(&mut buf).await {
            if !cut.load(Relaxed) && to.write_all(&buf[..n]).await.is_err() {
                return;
            }
        }
        if cut.load(Relaxed) {
            std::future::pending::<()>().await;
        }
    };
    let ((a, a_far), (b, b_far)) = (tokio::io::duplex(1 << 16), tokio::io::duplex(1 << 16));
    let ((a_rx, a_tx), (b_rx, b_tx)) = (tokio::io::split(a_far), tokio::io::split(b_far));
    tokio::spawn(carry(a_rx, b_tx, cut.clone()));
    tokio::spawn(carry(b_rx, a_tx, cut));
    (a, b)
}

/// An accepted session learns its peer only from the handshake, so its timings are set after it: its reader ticks on
/// them at once, and the other end keeps its `Config`'s.
#[tokio::test(start_paused = true)]
async fn a_session_given_its_own_timings_goes_idle_on_them_and_its_peer_on_the_config() {
    let cut = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (x, y) = cuttable(cut.clone());
    let (a, b) = (config("a"), config("b"));
    let (a, b) = tokio::join!(establish(x, Role::Initiator(Lane::Control), &a), establish(y, Role::Responder, &b));
    let (a, b) = (a.unwrap(), b.unwrap());
    // Round numbers on the paused clock, well apart from the config's 10 s and 30 s.
    b.set_timings(LinkTimings { keepalive: SECOND, idle: 3 * SECOND, connect: SECOND }).unwrap();
    // A keepalive the session could not tick on.
    assert!(b.set_timings(LinkTimings { keepalive: 3 * SECOND, idle: 3 * SECOND, connect: SECOND }).is_err());
    // The config's next tick is 10 s away: the set ticks at once, and again a second later.
    tokio::time::sleep(1500 * MS).await;
    let pings = b.sender.stats().pings;
    assert!(pings >= 3, "b pings on its own timings at once, not a config keepalive later: {pings}");
    tokio::time::sleep(18500 * MS).await;
    let (a_end, b_end) = (a.sender.stats().closed, b.sender.stats().closed);
    assert!(a_end.is_none() && b_end.is_none(), "keepalives hold both ends on their own timings: {a_end:?} {b_end:?}");
    let pings = b.sender.stats().pings;
    assert!(pings >= 11, "b pings every second from the set: {pings}");
    cut.store(true, std::sync::atomic::Ordering::Relaxed);
    let silent = Instant::now();
    let b_idle = b.sender.closed().await;
    assert!(matches!(b_idle, Error::Timeout(Timeout::Idle)), "{b_idle:?}");
    let took = silent.elapsed();
    // Counted from the last pong, up to a keepalive before the cut, to a tick at or after 3 s of silence.
    assert!((2 * SECOND..4 * SECOND + MS).contains(&took), "b goes idle on its own 3 s: {took:?}");
    assert!(a.sender.is_active(), "a runs on the config's 30 s");
    let a_idle = a.sender.closed().await;
    assert!(matches!(a_idle, Error::Timeout(Timeout::Idle)), "{a_idle:?}");
    let took = silent.elapsed();
    assert!((29 * SECOND..40 * SECOND + MS).contains(&took), "a goes idle on the config's 30 s: {took:?}");
}

/// A silent peer's session ends as idle whichever half runs first: a writer that saw the reader go and called it
/// `Closed` made the cluster wait out a handshake for a peer that had only stopped answering. Many sessions on several
/// workers, each with a caller waiting on its receiver as the cluster's does, so a writer can run before its reader has
/// said why it stopped.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_peer_that_stops_reading_is_timed_out_as_idle() {
    let mut a = config("a");
    // Short, so that two thousand sessions time out in well under a second.
    (a.keepalive_interval, a.idle_timeout) = (Duration::from_millis(50), Duration::from_millis(150));
    let mut b = config("b");
    b.lanes.control.limits.inbound_frames = 1;
    let (mut ends, mut peers) = (Vec::new(), Vec::new());
    for _ in 0..2000 {
        let (a, b) = connected(&a, &b).await;
        // b's consumer never receives: its reader blocks on delivery and stops answering pings. A starved runtime can
        // time the session out before the last submit; its reason is still asserted below.
        for i in 0..3 {
            drop(a.sender.submit(frame(i, "x"), None).await);
        }
        let (mut receiver, sender) = (a.receiver, a.sender);
        ends.push(tokio::spawn(async move { (receiver.recv().await.err(), sender.stats().closed) }));
        peers.push(b);
    }
    for end in ends {
        let end = end.await.unwrap();
        assert!(matches!(end, (Some(Error::Timeout(Timeout::Idle)), Some("timeout_idle"))), "{end:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_slow_consumer_is_not_a_silent_peer() {
    let mut a = config("a");
    // a's pings would refresh b's clock and hide the fault, and a's idle timer would time b out as in the test above.
    (a.keepalive_interval, a.idle_timeout) = (Duration::from_secs(1000), Duration::from_secs(2000));
    let mut b = config("b");
    b.lanes.control.limits.inbound_frames = 1;
    let (a, mut b) = connected(&a, &b).await;
    for i in 0..3 {
        a.sender.submit(frame(i, "x"), None).await.unwrap();
    }
    // b's reader waits on its consumer three times as long as b's idle timeout.
    tokio::time::sleep(Duration::from_secs(90)).await;
    for i in 0..3 {
        assert_eq!(b.receiver.recv().await.unwrap().id, i);
    }
    tokio::time::sleep(Duration::from_secs(60)).await;
    assert!(b.sender.is_active());
}

#[tokio::test]
async fn listener_accepts_tcp_and_redial_backs_off_a_dead_address() {
    let any = "127.0.0.1:0".parse().unwrap();
    let mut listener = Listener::bind(any, None, config("server"), AcceptLimits::default()).await.unwrap();
    let addr = listener.local_addr();

    let mut intruder = config("intruder");
    intruder.auth = Arc::new(SharedSecret::new("not-the-cluster-secret").unwrap());
    assert!(matches!(connect(addr, Lane::Control, None, &intruder).await, Err(Error::Auth)));

    let client = connect(addr, Lane::Control, None, &config("client")).await.unwrap();
    let mut server = listener.accept().await.unwrap();
    assert_eq!((server.peer().identity.node_id.as_str(), server.peer().remote.is_some()), ("client", true));
    client.sender.submit(frame(9, "over tcp"), None).await.unwrap();
    assert_eq!(&server.receiver.recv().await.unwrap().payload[..], b"over tcp");
    #[cfg(any(target_os = "linux", target_vendor = "apple"))]
    for session in [&client, &server] {
        let tcp = session.sender.stats().tcp.expect("the kernel reports on a TCP session");
        assert!(tcp.mss > 0 && tcp.cwnd_bytes > 0, "{tcp:?}");
    }
    let stats = listener.stats();
    assert_eq!((stats.accepted, stats.handshake_failures), (1, [1, 0, 0, 0, 0]));
    let timings = client.sender.stats().timings;
    assert_eq!(
        (timings.sample_every, timings.queue.count(), timings.encode.count(), timings.write.count()),
        (128, 1, 1, 1)
    );
    assert_eq!(server.sender.stats().timings.decode.count(), 1);

    drop(listener);
    let mut redial = Redial::new(addr, Lane::Control, None, config("client"), Backoff::default());
    assert!(matches!(redial.connect().await, Err(DialError::Failed(Error::Io(_)))));
    assert!(
        matches!(redial.connect().await, Err(DialError::Backoff { retry_in }) if retry_in <= Duration::from_millis(120))
    );
    tokio::time::sleep(Duration::from_millis(130)).await;
    assert!(matches!(redial.connect().await, Err(DialError::Failed(_))));
    assert_eq!(redial.failures(), 2);
}

/// At the defaults: a peer dials a session on each of three lanes.
#[tokio::test]
async fn handshake_slots_are_limited_per_ip() {
    let limits = AcceptLimits::default();
    let per_ip = limits.max_handshakes_per_ip;
    assert_eq!((limits.max_connections, limits.max_handshakes, per_ip), (3072, 64, 16));
    let mut listener = Listener::bind("127.0.0.1:0".parse().unwrap(), None, config("server"), limits).await.unwrap();
    let addr = listener.local_addr();
    let idle: Vec<_> = futures(per_ip + 1, || tokio::net::TcpStream::connect(addr)).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(listener.stats().rejected_per_ip, 1);
    drop(idle);
    tokio::time::sleep(Duration::from_millis(50)).await;
    let _client = connect(addr, Lane::Control, None, &config("client")).await.unwrap();
    assert!(listener.accept().await.is_some());
}

#[tokio::test]
async fn handshakes_over_the_cap_wait_their_turn() {
    let (server, client) = one_way(&identity("node-a"), "node-a");
    for (server, client) in [(None, None), (Some(server), Some(client))] {
        let limits = AcceptLimits { max_handshakes: 1, max_handshakes_per_ip: 64, ..Default::default() };
        let any = "127.0.0.1:0".parse().unwrap();
        let mut listener = Listener::bind(any, server, config("server"), limits).await.unwrap();
        let addr = listener.local_addr();
        let dials: Vec<_> = (0..32)
            .map(|i| {
                let client = client.clone();
                tokio::spawn(
                    async move { connect(addr, Lane::Control, client.as_ref(), &config(&format!("c{i}"))).await },
                )
            })
            .collect();
        for dial in dials {
            dial.await.unwrap().unwrap();
            assert!(listener.accept().await.is_some());
        }
    }
}

#[tokio::test]
async fn a_silent_dial_holds_a_handshake_slot_only_for_its_own_budget() {
    let mut server = config("server");
    // The budget under test.
    (server.handshake_timeout, server.connect_timeout) = (Duration::from_millis(500), Duration::from_millis(500));
    let limits = AcceptLimits { max_handshakes: 1, ..Default::default() };
    let mut listener = Listener::bind("127.0.0.1:0".parse().unwrap(), None, server, limits).await.unwrap();
    let addr = listener.local_addr();
    let mut silent = Vec::new();
    for _ in 0..2 {
        silent.push(tokio::net::TcpStream::connect(addr).await.unwrap());
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    // Served when the second silent dial's budget, counted from its accept, runs out: at 600 ms, not 1000.
    let mut client = config("client");
    // Longer than the wait the test measures, so the dial is served, not timed out.
    (client.handshake_timeout, client.connect_timeout) = (Duration::from_millis(700), Duration::from_millis(700));
    connect(addr, Lane::Control, None, &client).await.unwrap();
    assert!(listener.accept().await.is_some());
    let stats = listener.stats();
    assert_eq!((stats.rejected_busy, stats.handshake_failures), (0, [0, 0, 2, 0, 0]));
}

async fn futures<F: Future>(n: usize, mut make: impl FnMut() -> F) -> Vec<F::Output> {
    let mut out = Vec::new();
    for _ in 0..n {
        out.push(make().await);
    }
    out
}

/// Waits up to a second for the listener to count a failed handshake, which it does after the dialler has seen it fail.
async fn handshake_failures(listener: &Listener) {
    let deadline = Instant::now() + SECOND;
    while listener.stats().handshake_failures.iter().sum::<u64>() == 0 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

/// Valid only from the first day of `from` to the first of `to`: how a good certificate looks to a clock that far off.
fn dated(name: &str, from: i32, to: i32) -> Identity {
    let mut params = rcgen::CertificateParams::new(vec![name.to_owned()]).unwrap();
    (params.not_before, params.not_after) = (rcgen::date_time_ymd(from, 1, 1), rcgen::date_time_ymd(to, 1, 1));
    let key = rcgen::KeyPair::generate().unwrap();
    let cert = params.self_signed(&key).unwrap();
    Identity { cert: cert.der().clone(), key: PrivatePkcs8KeyDer::from(key.serialize_der()) }
}

#[tokio::test]
async fn a_certificate_outside_its_validity_is_refused_at_the_handshake_and_the_listener_serves_on() {
    for bad in [dated("node-a", 2000, 2001), dated("node-a", 2990, 2999)] {
        let (server, client) = one_way(&bad, "node-a");
        let any = "127.0.0.1:0".parse().unwrap();
        let mut listener = Listener::bind(any, Some(server), config("node-a"), AcceptLimits::default()).await.unwrap();
        let addr = listener.local_addr();
        let refused = connect(addr, Lane::Control, Some(&client), &config("node-b")).await.err();
        assert!(matches!(refused, Some(Error::Io(_))), "{refused:?}");

        let (server, client) = one_way(&identity("node-a"), "node-a");
        listener.tls().unwrap().set(server);
        connect(addr, Lane::Control, Some(&client), &config("node-b")).await.unwrap();
        assert!(listener.accept().await.is_some());
        handshake_failures(&listener).await;
        assert_eq!(listener.stats().handshake_failures, [0, 0, 0, 1, 0]);
    }
}

#[tokio::test]
async fn a_redial_reaches_the_process_that_replaced_a_gone_one_as_a_newer_incarnation() {
    let any = "127.0.0.1:0".parse().unwrap();
    let mut listener = Listener::bind(any, None, config("server"), AcceptLimits::default()).await.unwrap();
    let addr = listener.local_addr();
    // A fixed 50 ms redial, so the new process is reached within the test.
    let backoff = Backoff { initial: Duration::from_millis(50), max: Duration::from_millis(50), jitter: 0.0 };
    let mut redial = Redial::new(addr, Lane::Control, None, config("client"), backoff);
    let first = redial.connect().await.unwrap();
    let served = listener.accept().await.unwrap();
    // The process goes, its sessions with it.
    listener.close().await;
    drop(served);
    first.sender.closed().await;
    assert!(matches!(redial.connect().await, Err(DialError::Failed(_))));
    tokio::time::sleep(Duration::from_millis(60)).await;

    let mut listener = Listener::bind(addr, None, config("server"), AcceptLimits::default()).await.unwrap();
    let second = redial.connect().await.unwrap();
    assert!(listener.accept().await.is_some());
    let (was, is) = (first.peer().identity.incarnation, second.peer().identity.incarnation);
    assert!(is > was, "the new process is a newer incarnation: {is:x} after {was:x}");
    assert_eq!(redial.failures(), 0);
}

/// node-a serves and node-b dials, each trusting only the other's certificate.
fn mtls() -> (Arc<ServerConfig>, ClientTls) {
    let (server, client) = (identity("node-a"), identity("node-b"));
    let provider = Arc::new(axon_net::default_crypto_provider());
    let server_tls = ServerConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_client_cert_verifier(
            WebPkiClientVerifier::builder_with_provider(trust(&client.cert), provider.clone()).build().unwrap(),
        )
        .with_single_cert(vec![server.cert.clone()], server.key.clone_key().into())
        .unwrap();
    let client_tls = ClientTls {
        name: ServerName::try_from("node-a").unwrap(),
        config: Arc::new(
            ClientConfig::builder_with_provider(provider)
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_root_certificates(trust(&server.cert))
                .with_client_auth_cert(vec![client.cert.clone()], client.key.clone_key().into())
                .unwrap(),
        ),
    };
    (Arc::new(server_tls), client_tls)
}

#[tokio::test]
async fn mtls_binds_the_node_id_to_the_certificate() {
    let (server_tls, client_tls) = mtls();
    let any = "127.0.0.1:0".parse().unwrap();
    let cfg = Config::new("node-a", CertificateIdentity);
    let mut listener = Listener::bind(any, Some(server_tls), cfg, AcceptLimits::default()).await.unwrap();
    let addr = listener.local_addr();

    let impostor = Config::new("node-c", CertificateIdentity);
    assert!(matches!(connect(addr, Lane::Control, Some(&client_tls), &impostor).await, Err(Error::Auth)));
    assert!(matches!(
        connect(addr, Lane::Control, None, &Config::new("node-b", CertificateIdentity)).await,
        Err(Error::Config(_))
    ));

    let session =
        connect(addr, Lane::Control, Some(&client_tls), &Config::new("node-b", CertificateIdentity)).await.unwrap();
    let mut accepted = listener.accept().await.unwrap();
    assert!(session.peer().secure && accepted.peer().secure);
    assert_eq!(accepted.peer().identity.node_id, "node-b");
    session.sender.submit(frame(1, "over mtls"), None).await.unwrap();
    assert_eq!(&accepted.receiver.recv().await.unwrap().payload[..], b"over mtls");
}

type Accepts = mpsc::Sender<io::Result<(Box<dyn Io>, SocketAddr)>>;

/// Streams in memory; every dial comes from 10.0.0.2.
#[derive(Default)]
struct Duplex {
    listeners: Mutex<HashMap<SocketAddr, Accepts>>,
}

impl Duplex {
    const CLIENT: IpAddr = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2));

    fn listener(&self, at: SocketAddr) -> Option<Accepts> {
        self.listeners.lock().unwrap().get(&at).cloned()
    }
}

impl Network for Duplex {
    fn connect(&self, to: SocketAddr, _: Lane) -> Dial {
        let listener = self.listener(to);
        let from = SocketAddr::new(Self::CLIENT, 40_000);
        Box::pin(async move {
            let (near, far) = tokio::io::duplex(1 << 16);
            let listener = listener.ok_or(io::ErrorKind::ConnectionRefused)?;
            listener.send(Ok((Box::new(far), from))).await.map_err(|_| io::ErrorKind::ConnectionRefused)?;
            Ok(Box::new(near) as Box<dyn Io>)
        })
    }

    fn bind(&self, at: SocketAddr) -> io::Result<(SocketAddr, Incoming)> {
        let (tx, rx) = mpsc::channel(8);
        self.listeners.lock().unwrap().insert(at, tx);
        Ok((at, rx))
    }
}

#[tokio::test]
async fn sessions_run_over_a_custom_network() {
    let network = Arc::new(Duplex::default());
    let on = |mut cfg: Config| {
        cfg.network = Some(network.clone());
        cfg
    };

    // No interface here has 10.0.0.1: only the network can bind it.
    let at: SocketAddr = "10.0.0.1:7000".parse().unwrap();
    let limits = AcceptLimits { max_handshakes_per_ip: 2, ..Default::default() };
    let mut listener = Listener::bind(at, None, on(config("server")), limits).await.unwrap();
    assert_eq!(listener.local_addr(), at);
    let client = connect(at, Lane::Control, None, &on(config("client"))).await.unwrap();
    let mut server = listener.accept().await.unwrap();
    assert_eq!(server.peer().remote.map(|r| r.ip()), Some(Duplex::CLIENT));
    client.sender.submit(frame(1, "in memory"), None).await.unwrap();
    assert_eq!(&server.receiver.recv().await.unwrap().payload[..], b"in memory");
    // No socket, so no fd to ask the kernel about.
    assert!(client.sender.stats().tcp.is_none() && server.sender.stats().tcp.is_none());

    // Three silent dials from one address: the third is turned away.
    let mut silent = Vec::new();
    for _ in 0..3 {
        silent.push(network.connect(at, Lane::Control).await.unwrap());
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(listener.stats().rejected_per_ip, 1);
    drop(silent);

    // An accept error (EMFILE) is counted, and the listener goes on.
    network.listener(at).unwrap().send(Err(io::Error::from_raw_os_error(24))).await.unwrap();
    let _again = connect(at, Lane::Control, None, &on(config("client"))).await.unwrap();
    assert!(listener.accept().await.is_some());
    let stats = listener.stats();
    assert_eq!((stats.accepted, stats.accept_errors, stats.handshake_failures), (2, 1, [0, 0, 0, 2, 0]));

    // Closing drops the listener's end, so the address refuses dials.
    listener.close().await;
    assert!(matches!(connect(at, Lane::Control, None, &on(config("client"))).await, Err(Error::Io(_))));

    // TLS on the same network. CertificateIdentity passes only if each side saw the other's certificate.
    let (server_tls, client_tls) = mtls();
    let cfg = on(Config::new("node-a", CertificateIdentity));
    let mut listener = Listener::bind(at, Some(server_tls), cfg, AcceptLimits::default()).await.unwrap();
    let impostor = on(Config::new("node-c", CertificateIdentity));
    assert!(matches!(connect(at, Lane::Control, Some(&client_tls), &impostor).await, Err(Error::Auth)));
    let session =
        connect(at, Lane::Control, Some(&client_tls), &on(Config::new("node-b", CertificateIdentity))).await.unwrap();
    let mut accepted = listener.accept().await.unwrap();
    assert!(session.peer().secure && accepted.peer().secure);
    assert_eq!(accepted.peer().identity.node_id, "node-b");
    session.sender.submit(frame(2, "tls in memory"), None).await.unwrap();
    assert_eq!(&accepted.receiver.recv().await.unwrap().payload[..], b"tls in memory");
    assert!(session.sender.stats().tcp.is_none() && accepted.sender.stats().tcp.is_none());
}

/// Dials never answer; a bind hands out port 7001 for :0 and then closes at once.
struct Silent;

impl Network for Silent {
    fn connect(&self, _: SocketAddr, _: Lane) -> Dial {
        Box::pin(std::future::pending())
    }

    fn bind(&self, at: SocketAddr) -> io::Result<(SocketAddr, Incoming)> {
        Ok((SocketAddr::new(at.ip(), 7001), mpsc::channel(1).1))
    }
}

#[tokio::test]
async fn a_silent_network_times_out_dials_and_ends_listeners() {
    let mut cfg = config("client");
    cfg.network = Some(Arc::new(Silent));
    // Short, so the silent dials time out quickly.
    (cfg.handshake_timeout, cfg.connect_timeout) = (Duration::from_millis(100), Duration::from_millis(100));

    // A crashed machine never answers: the dial ends at the caller's deadline.
    let dialled =
        tokio::time::timeout(SECOND, connect("10.0.0.1:7000".parse().unwrap(), Lane::Control, None, &cfg)).await;
    assert!(matches!(dialled, Ok(Err(Error::Timeout(Timeout::Connect)))));
    // And at connect_timeout when that comes first: a machine that answers no SYN is gone.
    // Short, as above; the handshake's own budget is long.
    (cfg.handshake_timeout, cfg.connect_timeout) = (Duration::from_secs(60), Duration::from_millis(100));
    let dialled =
        tokio::time::timeout(SECOND, connect("10.0.0.1:7000".parse().unwrap(), Lane::Control, None, &cfg)).await;
    assert!(matches!(dialled, Ok(Err(Error::Timeout(Timeout::Connect)))));

    // The listener reports the address the network gave, and ends when the network closes its channel.
    let mut listener = Listener::bind("10.0.0.1:0".parse().unwrap(), None, cfg, AcceptLimits::default()).await.unwrap();
    assert_eq!(listener.local_addr(), "10.0.0.1:7001".parse().unwrap());
    assert!(tokio::time::timeout(SECOND, listener.accept()).await.expect("accept loop must end").is_none());
}

/// Each dial is answered after the delay, on a stream whose far end never says a word.
struct Slow(Duration, Mutex<Vec<tokio::io::DuplexStream>>);

impl Network for Slow {
    fn connect(&self, _: SocketAddr, _: Lane) -> Dial {
        let (near, far) = tokio::io::duplex(1 << 16);
        self.1.lock().unwrap().push(far);
        let delay = self.0;
        Box::pin(async move {
            tokio::time::sleep(delay).await;
            Ok(Box::new(near) as Box<dyn Io>)
        })
    }

    fn bind(&self, _: SocketAddr) -> io::Result<(SocketAddr, Incoming)> {
        Err(io::ErrorKind::Unsupported.into())
    }
}

#[tokio::test(start_paused = true)]
async fn a_slow_connect_and_a_stalled_handshake_share_one_handshake_timeout() {
    let mut cfg = config("client");
    cfg.network = Some(Arc::new(Slow(Duration::from_millis(600), Mutex::default())));
    // A round second, so the bound reads plainly; the clock is paused.
    (cfg.handshake_timeout, cfg.connect_timeout) = (SECOND, SECOND);
    let started = Instant::now();
    let dialled = connect("10.0.0.1:7000".parse().unwrap(), Lane::Control, None, &cfg).await.err();
    assert!(matches!(dialled, Some(Error::Timeout(Timeout::Handshake))), "{dialled:?}");
    let took = started.elapsed();
    assert!(took < SECOND + Duration::from_millis(10), "the connect's 600 ms came out of the same budget: {took:?}");
}

/// The connect has its own bound, apart from the keepalive: a SYN the kernel sends again at 1 s still connects when
/// `connect_timeout` is longer. The handshake after it keeps the rest of `handshake_timeout`.
#[tokio::test(start_paused = true)]
async fn a_dial_waits_connect_timeout_for_its_connect_and_handshake_timeout_for_the_rest() {
    let at: SocketAddr = "10.0.0.1:7000".parse().unwrap();
    let mut cfg = config("client");
    // A keepalive shorter than the connect, as ClusterConfig::new sets them, and round numbers on the paused clock.
    (cfg.keepalive_interval, cfg.connect_timeout, cfg.handshake_timeout) = (SECOND, 2 * SECOND, 5 * SECOND);
    cfg.network = Some(Arc::new(Silent));
    let started = Instant::now();
    let dialled = connect(at, Lane::Control, None, &cfg).await.err();
    assert!(matches!(dialled, Some(Error::Timeout(Timeout::Connect))), "{dialled:?}");
    let took = started.elapsed();
    assert!((2 * SECOND..2 * SECOND + MS).contains(&took), "a hanging connect fails at connect_timeout: {took:?}");

    cfg.network = Some(Arc::new(Slow(Duration::from_millis(1500), Mutex::default())));
    let started = Instant::now();
    let dialled = connect(at, Lane::Control, None, &cfg).await.err();
    assert!(matches!(dialled, Some(Error::Timeout(Timeout::Handshake))), "{dialled:?}");
    let took = started.elapsed();
    assert!((5 * SECOND..5 * SECOND + MS).contains(&took), "the handshake keeps the rest of its budget: {took:?}");

    // Past the handshake's budget it could never be waited for.
    cfg.connect_timeout = 6 * SECOND;
    assert!(matches!(connect(at, Lane::Control, None, &cfg).await, Err(Error::Config(_))));
}

#[tokio::test]
async fn the_hello_names_the_lane_and_the_responder_echoes_it() {
    for lane in Lane::ALL {
        let (a, b) = connected_on(lane, &config("a"), &config("b")).await;
        let max_frame = if lane == Lane::Bulk { 8 << 20 } else { 1 << 20 };
        assert_eq!((a.peer().lane, b.peer().lane), (lane, lane));
        assert_eq!((a.peer().max_frame, b.peer().max_frame), (max_frame, max_frame), "{lane:?}");
    }
    let any = "127.0.0.1:0".parse().unwrap();
    let mut listener = Listener::bind(any, None, config("server"), AcceptLimits::default()).await.unwrap();
    let client = connect(listener.local_addr(), Lane::Live, None, &config("client")).await.unwrap();
    let server = listener.accept().await.unwrap();
    assert_eq!((client.peer().lane, server.peer().lane), (Lane::Live, Lane::Live));
}

/// `a`'s Bulk lane capped at `per_sec`.
fn capped(per_sec: u64) -> Config {
    let mut a = config("a");
    a.lanes.bulk.max_bytes_per_sec = Some(per_sec);
    a
}

/// Reads `n` frames off `b`, checking their order, and returns when the last came.
fn read_in_order(mut b: Session, n: u64) -> tokio::task::JoinHandle<Instant> {
    tokio::spawn(async move {
        for i in 0..n {
            assert_eq!(b.receiver.recv().await.unwrap().id, i, "frames in submission order");
        }
        Instant::now()
    })
}

/// 64 frames of 64 KiB from `a` to `b`: how long until the last arrived, in order.
async fn burst(a: &Session, b: Session) -> Duration {
    let started = Instant::now();
    let arrived = read_in_order(b, 64);
    for i in 0..64 {
        a.sender.submit(frame(i, vec![7; 64 << 10]), None).await.unwrap();
    }
    arrived.await.unwrap() - started
}

#[tokio::test(start_paused = true)]
async fn a_capped_session_writes_no_faster_than_its_rate_and_keeps_order() {
    const RATE: u64 = 1 << 20;
    const FRAME: usize = 64 << 10;
    let (a, b) = connected_on(Lane::Bulk, &capped(RATE), &config("b")).await;
    let took = burst(&a, b).await;
    // The bucket starts full, one write batch deep, and the last frame it takes may overdraw it by up to a frame.
    let wire = 64 * (FRAME + axon_net::frame::HEADER_LEN);
    let depth = config("a").lanes.bulk.limits.write_batch_bytes;
    let least = Duration::from_secs_f64((wire - depth - FRAME) as f64 / RATE as f64);
    let most = Duration::from_secs_f64(wire as f64 / RATE as f64) + 100 * MS;
    assert!((least..most).contains(&took), "{wire} bytes at {RATE}/s in {took:?}, not within {least:?}..{most:?}");
    let paced = a.sender.stats().paced;
    assert!(paced > took / 2, "paced {paced:?} of {took:?}");
    let (uncapped, b) = connected_on(Lane::Bulk, &config("a"), &config("b")).await;
    assert!(burst(&uncapped, b).await < 10 * MS, "only the capped lane waits");
    assert_eq!(uncapped.sender.stats().paced, Duration::ZERO);
}

#[tokio::test(start_paused = true)]
async fn a_capped_session_still_answers_pings_on_time() {
    let quick = |mut cfg: Config| {
        // Keepalives the test can count within a backlog of 16 s.
        (cfg.keepalive_interval, cfg.idle_timeout) = (SECOND, 3 * SECOND);
        cfg
    };
    let (a, b) = connected_on(Lane::Bulk, &quick(capped(64 << 10)), &quick(config("b"))).await;
    let far = b.sender.clone();
    let arrived = read_in_order(b, 16);
    for i in 0..16 {
        a.sender.submit(frame(i, vec![7; 64 << 10]), None).await.unwrap();
    }
    tokio::time::sleep(8 * SECOND).await;
    for (side, stats) in [("a", a.sender.stats()), ("b", far.stats())] {
        assert!(stats.pongs >= 6, "{side}: {} pongs in 8 s", stats.pongs);
        assert!(stats.rtt_ns < 50_000_000, "{side}: a keepalive took {} ms behind the cap", stats.rtt_ns / 1_000_000);
    }
    assert!(a.sender.stats().outbound_queued_frames > 0, "still behind the cap");
    assert!(a.sender.is_active() && far.is_active(), "behind the cap and up");
    arrived.await.unwrap();
}

/// What the session's first TCP sample read back.
#[cfg(target_os = "linux")]
async fn tcp(s: &Session) -> TcpHealth {
    for _ in 0..100 {
        if let Some(tcp) = s.sender.stats().tcp {
            return tcp;
        }
        tokio::time::sleep(10 * MS).await;
    }
    panic!("no TCP sample")
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn tcp_notsent_lowat_is_set_on_dialled_and_accepted_sockets() {
    let mut server = config("server");
    server.lanes.bulk.notsent_lowat = Some(64 << 10);
    server.lanes.control.notsent_lowat = None;
    let any = "127.0.0.1:0".parse().unwrap();
    let mut listener = Listener::bind(any, None, server, AcceptLimits::default()).await.unwrap();
    // The server's Control is left at the kernel's default.
    for (lane, dialled, accepted) in [
        (Lane::Control, Some(128 << 10), None),
        (Lane::Live, Some(128 << 10), Some(128 << 10)),
        (Lane::Bulk, Some(128 << 10), Some(64 << 10)),
    ] {
        let client = connect(listener.local_addr(), lane, None, &config("client")).await.unwrap();
        let server = listener.accept().await.unwrap();
        let (dialled_now, accepted_now) = (tcp(&client).await.notsent_lowat, tcp(&server).await.notsent_lowat);
        assert_eq!((dialled_now, accepted_now), (dialled, accepted), "{lane:?}");
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_lanes_congestion_control_is_set_on_both_ends_and_one_refused_keeps_the_hosts() {
    let host = axon_net::host_tcp().expect("a Linux host").congestion;
    // One this process may set, other than the host's, so the set shows.
    let allowed = std::fs::read_to_string("/proc/sys/net/ipv4/tcp_allowed_congestion_control").unwrap();
    let Some(named) = allowed.split_whitespace().find(|n| *n != host) else {
        return eprintln!("skipped: no congestion control other than {host} is allowed here");
    };
    let (mut server, mut client) = (config("server"), config("client"));
    for cfg in [&mut server, &mut client] {
        (cfg.lanes.live.congestion, cfg.lanes.bulk.congestion) = (Some(named.into()), Some("no_such".into()));
    }
    let any = "127.0.0.1:0".parse().unwrap();
    let mut listener = Listener::bind(any, None, server, AcceptLimits::default()).await.unwrap();
    for (lane, runs, refused) in
        [(Lane::Control, host.as_str(), None), (Lane::Live, named, None), (Lane::Bulk, host.as_str(), Some("no_such"))]
    {
        let client = connect(listener.local_addr(), lane, None, &client).await.expect("a refused one still connects");
        let server = listener.accept().await.unwrap();
        for (side, s) in [("dialled", &client), ("accepted", &server)] {
            assert_eq!(tcp(s).await.congestion.as_deref(), Some(runs), "{lane:?} {side}");
            assert_eq!(s.peer().congestion_refused.as_deref(), refused, "{lane:?} {side}");
        }
        client.sender.submit(frame(0, vec![7; 16]), None).await.unwrap();
        assert!(read_in_order(server, 1).await.is_ok(), "{lane:?} carries frames");
    }
}

#[test]
fn a_congestion_control_name_the_kernel_could_not_hold_is_refused_by_validate() {
    for (name, ok) in [
        ("illinois", true),
        ("a_name_of_15_by", true),
        ("", false),
        ("a_name_of_16_byt", false),
        ("bb r", false),
        ("Illinois", false),
        ("../x", false),
    ] {
        let mut cfg = config("a");
        cfg.lanes.bulk.congestion = Some(name.into());
        assert_eq!(cfg.validate(false).is_ok(), ok, "{name:?}");
    }
}

/// An encode error mid-batch must return outbound credit for every frame still sitting in the batch.
#[tokio::test]
async fn an_encode_error_mid_batch_releases_credit_for_remaining_queued_frames() {
    let mut b = config("b");
    b.accept = Codecs::NONE;
    let (a, _b) = connected(&config("a"), &b).await;
    // Queue enough frames back-to-back that the unaccepted packed frame and subsequent valid frames land in one batch.
    let bad =
        Frame { payload: axon_net::frame::pack(&vec![7; 1024], 1).unwrap(), packed: Compression::Zstd, ..frame(1, "") };
    let _ = a.sender.try_submit(frame(0, vec![1; 4096]));
    let _ = a.sender.try_submit(bad);
    for id in 2..16 {
        let _ = a.sender.try_submit(frame(id, vec![2; 4096]));
    }
    assert!(matches!(a.sender.closed().await, Error::Frame(FrameError::Codec)));
    for _ in 0..200 {
        let s = a.sender.stats();
        if s.outbound_reserved_bytes == 0 && s.outbound_queued_frames == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let s = a.sender.stats();
    assert_eq!((s.outbound_queued_frames, s.outbound_reserved_bytes), (0, 0));
}

fn spiffe_cert(
    ca_cert: &rcgen::Certificate,
    ca_key: &rcgen::KeyPair,
    spiffe_uri: &str,
    not_before_secs: u64,
    not_after_secs: u64,
) -> (axon_net::rustls::pki_types::CertificateDer<'static>, axon_net::rustls::pki_types::PrivatePkcs8KeyDer<'static>) {
    let key = rcgen::KeyPair::generate().unwrap();
    let mut params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
    params.subject_alt_names.push(rcgen::SanType::URI(spiffe_uri.try_into().unwrap()));
    params.not_before = (std::time::SystemTime::UNIX_EPOCH + Duration::from_secs(not_before_secs)).into();
    params.not_after = (std::time::SystemTime::UNIX_EPOCH + Duration::from_secs(not_after_secs)).into();
    let cert = params.signed_by(&key, ca_cert, ca_key).unwrap().der().clone();
    let key = axon_net::rustls::pki_types::PrivatePkcs8KeyDer::from(key.serialize_der());
    (cert, key)
}

fn test_ca(cn: &str) -> (rcgen::Certificate, rcgen::KeyPair) {
    let key = rcgen::KeyPair::generate().unwrap();
    let mut params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
    params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    params.distinguished_name.push(rcgen::DnType::CommonName, cn);
    (params.self_signed(&key).unwrap(), key)
}

#[tokio::test]
async fn spiffe_workload_cert_extracts_verified_principal_and_rejects_wrong_trust_domain() {
    let (ca_cert, ca_key) = test_ca("test-ca");
    let now_secs = axon::trace::unix_micros() / 1_000_000;
    let (srv_cert, srv_key) = spiffe_cert(
        &ca_cert,
        &ca_key,
        "spiffe://cluster.local/ns/default/sa/backend",
        now_secs.saturating_sub(60),
        now_secs + 7200,
    );
    let (cli_cert, cli_key) = spiffe_cert(
        &ca_cert,
        &ca_key,
        "spiffe://cluster.local/ns/default/sa/frontend",
        now_secs.saturating_sub(60),
        now_secs + 7200,
    );
    let (wrong_cert, wrong_key) = spiffe_cert(
        &ca_cert,
        &ca_key,
        "spiffe://other.local/ns/default/sa/worker",
        now_secs.saturating_sub(60),
        now_secs + 7200,
    );

    let mut roots = axon_net::rustls::RootCertStore::empty();
    roots.add(ca_cert.der().clone()).unwrap();
    let roots = Arc::new(roots);

    let provider = Arc::new(axon_net::default_crypto_provider());
    let server_tls = Arc::new(
        ServerConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_client_cert_verifier(
                WebPkiClientVerifier::builder_with_provider(roots.clone(), provider.clone()).build().unwrap(),
            )
            .with_single_cert(vec![srv_cert], srv_key.into())
            .unwrap(),
    );
    let verifier = axon_net::WorkloadServerVerifier::spiffe(roots.clone(), "cluster.local").unwrap();
    let make_client_tls = |cert, key: axon_net::rustls::pki_types::PrivatePkcs8KeyDer<'static>| ClientTls {
        name: ServerName::try_from("backend.local").unwrap(),
        config: Arc::new(
            ClientConfig::builder_with_provider(provider.clone())
                .with_safe_default_protocol_versions()
                .unwrap()
                .dangerous()
                .with_custom_certificate_verifier(verifier.clone())
                .with_client_auth_cert(vec![cert], key.into())
                .unwrap(),
        ),
    };

    let auth = axon_net::WorkloadCertIdentity::spiffe("cluster.local");
    let mut srv_cfg = Config::new("backend-pod-1", auth.clone());
    srv_cfg.plaintext_policy = axon_net::PlaintextPolicy::RequireVerifiedPeer;
    let mut listener =
        Listener::bind("127.0.0.1:0".parse().unwrap(), Some(server_tls), srv_cfg, AcceptLimits::default())
            .await
            .unwrap();
    let addr = listener.local_addr();

    let mut cli_cfg = Config::new("frontend-pod-2", auth.clone());
    cli_cfg.plaintext_policy = axon_net::PlaintextPolicy::RequireVerifiedPeer;
    let client_tls = make_client_tls(cli_cert, cli_key);
    let session = connect(addr, Lane::Control, Some(&client_tls), &cli_cfg).await.unwrap();
    let accepted = listener.accept().await.unwrap();

    assert_eq!(session.peer().principal().map(|p| p.as_str()), Some("spiffe://cluster.local/ns/default/sa/backend"));
    assert_eq!(accepted.peer().principal().map(|p| p.as_str()), Some("spiffe://cluster.local/ns/default/sa/frontend"));
    assert!(session.peer().cert_expires_at().is_some());
    assert!(session.sender.stats().cert_expires_in_secs.is_some_and(|s| s > 3600));
    assert!(!session.sender.stats().cert_expiring_soon);

    // A peer with a URI in another trust domain is rejected even though signed by the same CA.
    let wrong_tls = make_client_tls(wrong_cert, wrong_key);
    let wrong_cfg = Config::new("worker-wrong", axon_net::WorkloadCertIdentity::new());
    assert!(matches!(connect(addr, Lane::Control, Some(&wrong_tls), &wrong_cfg).await, Err(Error::Auth)));

    // Plaintext sessions cleanly report no verified principal or expiry.
    let (plain_a, plain_b) = connected(&config("plain-a"), &config("plain-b")).await;
    assert_eq!(plain_a.peer().principal(), None);
    assert_eq!(plain_b.peer().cert_expires_at(), None);
    assert_eq!(plain_a.sender.stats().cert_expires_in_secs, None);
    assert!(!plain_a.sender.stats().cert_expiring_soon);
}

#[tokio::test]
async fn plaintext_policy_refuses_plaintext_and_requires_verified_peer() {
    let mut refuse = config("node-a");
    refuse.allow_plaintext = true;
    refuse.plaintext_policy = axon_net::PlaintextPolicy::Refuse;
    assert!(matches!(refuse.validate(false), Err(Error::Config(_))));
    assert!(refuse.validate(true).is_ok());

    let mut require = config("node-a");
    require.allow_plaintext = true;
    require.plaintext_policy = axon_net::PlaintextPolicy::RequireVerifiedPeer;
    assert!(matches!(require.validate(false), Err(Error::Config(_))));

    // One-way TLS (server cert only, no client cert) is rejected when server sets RequireVerifiedPeer.
    let (server_tls, client_tls) = one_way(&identity("node-a"), "node-a");
    let mut srv = config("node-a");
    srv.plaintext_policy = axon_net::PlaintextPolicy::RequireVerifiedPeer;
    let listener =
        Listener::bind("127.0.0.1:0".parse().unwrap(), Some(server_tls), srv, AcceptLimits::default()).await.unwrap();
    let addr = listener.local_addr();
    let cli = config("node-b");
    assert!(matches!(connect(addr, Lane::Control, Some(&client_tls), &cli).await, Err(Error::Auth)));
}

#[tokio::test]
async fn expired_peer_certificate_closes_live_session_and_warning_flag_fires_before_expiry() {
    let (ca_cert, ca_key) = test_ca("short-lived-ca");
    let now_secs = axon::trace::unix_micros() / 1_000_000;
    let (srv_cert, srv_key) = spiffe_cert(
        &ca_cert,
        &ca_key,
        "spiffe://cluster.local/ns/default/sa/backend",
        now_secs.saturating_sub(60),
        now_secs + 3600,
    );
    // Client cert expires in 2 seconds.
    let (cli_cert, cli_key) = spiffe_cert(
        &ca_cert,
        &ca_key,
        "spiffe://cluster.local/ns/default/sa/worker",
        now_secs.saturating_sub(60),
        now_secs + 2,
    );

    let mut roots = axon_net::rustls::RootCertStore::empty();
    roots.add(ca_cert.der().clone()).unwrap();
    let roots = Arc::new(roots);

    let provider = Arc::new(axon_net::default_crypto_provider());
    let server_tls = Arc::new(
        ServerConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_client_cert_verifier(
                WebPkiClientVerifier::builder_with_provider(roots.clone(), provider.clone()).build().unwrap(),
            )
            .with_single_cert(vec![srv_cert], srv_key.into())
            .unwrap(),
    );
    let verifier = axon_net::WorkloadServerVerifier::spiffe(roots.clone(), "cluster.local").unwrap();
    let client_tls = ClientTls {
        name: ServerName::try_from("backend.local").unwrap(),
        config: Arc::new(
            ClientConfig::builder_with_provider(provider)
                .with_safe_default_protocol_versions()
                .unwrap()
                .dangerous()
                .with_custom_certificate_verifier(verifier)
                .with_client_auth_cert(vec![cli_cert], cli_key.into())
                .unwrap(),
        ),
    };

    let mut srv_cfg = Config::new("backend-1", axon_net::WorkloadCertIdentity::spiffe("cluster.local"));
    // Fast keepalive ticks so expiry enforcement runs within the test.
    srv_cfg.keepalive_interval = Duration::from_millis(100);
    srv_cfg.idle_timeout = Duration::from_secs(5);
    srv_cfg.cert_expiry_warning = Some(Duration::from_secs(60));
    srv_cfg.enforce_cert_expiry = true;

    let mut listener =
        Listener::bind("127.0.0.1:0".parse().unwrap(), Some(server_tls), srv_cfg, AcceptLimits::default())
            .await
            .unwrap();
    let addr = listener.local_addr();

    let mut cli_cfg = Config::new("worker-1", axon_net::WorkloadCertIdentity::spiffe("cluster.local"));
    // Match short keepalive for test responsiveness.
    cli_cfg.keepalive_interval = Duration::from_millis(100);
    cli_cfg.idle_timeout = Duration::from_secs(5);

    let client = connect(addr, Lane::Control, Some(&client_tls), &cli_cfg).await.unwrap();
    let accepted = listener.accept().await.unwrap();

    // Warning flag is set immediately while the short-lived peer cert is within the 60 s warning window.
    let stats = accepted.sender.stats();
    assert!(stats.cert_expiring_soon, "short-lived peer cert should set cert_expiring_soon");
    assert!(stats.cert_expires_in_secs.is_some_and(|s| s <= 3));

    // Once the peer cert expires, read_loop closes the session with Error::CertExpired.
    let reason = tokio::time::timeout(Duration::from_secs(5), accepted.sender.closed())
        .await
        .expect("session closes promptly on cert expiry");
    assert!(matches!(reason, Error::CertExpired), "expected CertExpired, got {reason:?}");
    let _ = tokio::time::timeout(Duration::from_secs(5), client.sender.closed()).await;

    // A fresh connection presenting the expired cert is rejected.
    let retry = connect(addr, Lane::Control, Some(&client_tls), &cli_cfg).await;
    assert!(retry.is_err(), "expired peer cert must be rejected on new handshake");
}

/// Catches a batch of large frames, written from where their payloads lie, that loses, repeats or reorders bytes, or
/// miscounts them, when the socket takes only part of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn large_frames_over_tcp_arrive_whole_and_in_order_when_the_socket_takes_them_in_parts() {
    const SIZES: [usize; 4] = [1024, 70_000, 4096, 200_000];
    fn body(i: u64) -> Vec<u8> {
        (0..SIZES[i as usize % 4]).map(|j| (i as usize * 31 + j) as u8).collect()
    }
    let any = "127.0.0.1:0".parse().unwrap();
    let mut listener = Listener::bind(any, None, config("server"), AcceptLimits::default()).await.unwrap();
    let client = connect(listener.local_addr(), Lane::Bulk, None, &config("client")).await.unwrap();
    let mut server = listener.accept().await.unwrap();
    let sender = client.sender.clone();
    let sending = tokio::spawn(async move {
        for i in 0..300 {
            let mut frame = frame(i, body(i));
            if i % 3 == 0 {
                frame.prefix.put(&[i as u8; 5]);
            }
            sender.submit(frame, None).await.unwrap();
        }
        sender.flush().await.unwrap();
    });
    // The reader starts late, so the socket fills and stops taking a batch part of the way through it.
    tokio::time::sleep(50 * MS).await;
    for i in 0..300 {
        let got = server.receiver.recv().await.unwrap();
        let mut want = if i % 3 == 0 { vec![i as u8; 5] } else { Vec::new() };
        want.extend(body(i));
        assert!(
            got.id == i && got.payload[..] == want[..],
            "frame {i} came as {} of {} bytes",
            got.id,
            got.payload.len()
        );
    }
    sending.await.unwrap();
    let (tx, rx) = (client.sender.stats(), server.sender.stats());
    // 75 rounds of the four sizes and 100 prefixes of 5 bytes; on the wire a 32 byte header each as well.
    assert_eq!(
        (tx.tx_frames, rx.rx_frames, tx.tx_payload_bytes, rx.rx_payload_bytes),
        (300, 300, 20_634_500, 20_634_500)
    );
    // The rest are pings and pongs, a header each.
    assert!(tx.tx_wire_bytes >= 20_644_100 && (tx.tx_wire_bytes - 20_644_100) % 32 == 0, "{}", tx.tx_wire_bytes);
    assert_eq!(tx.tx_wire_bytes, rx.rx_wire_bytes);
    assert_eq!((tx.tx_compressed_frames, tx.outbound_queued_frames, tx.outbound_reserved_bytes), (0, 0, 0));
}

/// Notes its number in `0` when woken.
struct Wakes(Arc<Mutex<Vec<usize>>>, usize);

impl std::task::Wake for Wakes {
    fn wake(self: Arc<Self>) {
        self.0.lock().unwrap().push(self.1);
    }
}

/// Catches senders that wait for room in a full outbox and are woken out of order, or not at all when the one woken
/// gives up before it takes the room.
#[tokio::test]
async fn senders_waiting_for_room_are_woken_in_order_and_one_that_gives_up_wakes_the_next() {
    let mut a = config("a");
    a.lanes.control.limits.outbound_frames = 1;
    let mut b = config("b");
    b.lanes.control.limits.inbound_frames = 1;
    let (x, y) = tokio::io::duplex(1024);
    let (a, b) = tokio::join!(establish(x, Role::Initiator(Lane::Control), &a), establish(y, Role::Responder, &b));
    let (a, mut b) = (a.unwrap(), b.unwrap());

    // b takes nothing, so every stage on the way to it fills, and then no room comes for 50 ms.
    let mut admitted = 0;
    while a.sender.submit(frame(admitted, vec![7; 1024]), Some(Instant::now() + 50 * MS)).await.is_ok() {
        admitted += 1;
    }
    let woken = Arc::new(Mutex::new(Vec::new()));
    let mut waiting: Vec<_> = (0..3).map(|i| Some(Box::pin(a.sender.submit(frame(admitted + i, "x"), None)))).collect();
    for (i, submit) in waiting.iter_mut().enumerate() {
        let waker = Arc::new(Wakes(woken.clone(), i)).into();
        let submit = submit.as_mut().unwrap().as_mut();
        assert!(submit.poll(&mut std::task::Context::from_waker(&waker)).is_pending());
    }

    // Room comes once b takes a frame. A sender is woken once until it asks again, and none asks here, so they are
    // woken first come first however often the writer finds the room still free.
    let mut got = Vec::new();
    while woken.lock().unwrap().is_empty() {
        got.push(b.receiver.recv().await.unwrap().id);
        tokio::time::sleep(MS).await;
    }
    assert!([0, 1, 2].starts_with(&woken.lock().unwrap()), "woken as {:?}", woken.lock().unwrap());
    // The first gives up before it takes the room, which wakes the second if nothing has yet.
    waiting[0] = None;
    assert!(woken.lock().unwrap().starts_with(&[0, 1]) && [0, 1, 2].starts_with(&woken.lock().unwrap()));
    let (second, third) = (waiting[1].take().unwrap(), waiting[2].take().unwrap());
    let rest = async {
        while got.last() != Some(&(admitted + 2)) {
            got.push(b.receiver.recv().await.unwrap().id);
        }
    };
    let (second, third, ()) = tokio::join!(second, third, rest);
    assert!(second.is_ok() && third.is_ok());
    // The frame of the one that gave up was never sent.
    let sent: Vec<u64> = (0..admitted).chain([admitted + 1, admitted + 2]).collect();
    assert_eq!(got, sent);
    assert_eq!(a.sender.stats().tx_rejected, [0, 0, 1, 0]);
}

/// Catches a batch receive that reorders frames, takes more than asked, keeps their byte credit, or reports the end
/// of the session ahead of frames that came before it.
#[tokio::test]
async fn a_batch_receive_takes_what_waits_in_order_and_ends_only_once_all_is_taken() {
    let (a, mut b) = connected(&config("a"), &config("b")).await;
    for i in 0..10 {
        a.sender.submit(frame(i, vec![i as u8; 100]), None).await.unwrap();
    }
    a.sender.shutdown(Instant::now() + SECOND).await.unwrap();
    assert!(matches!(b.sender.closed().await, Error::PeerClosed));
    assert_eq!(b.sender.stats().inbound_reserved_bytes, 1000);

    let mut frames = vec![frame(99, "kept")];
    assert_eq!(b.receiver.recv_batch(&mut frames, 4).await.unwrap(), 4);
    assert_eq!(b.sender.stats().inbound_reserved_bytes, 600);
    let one = b.receiver.recv().await.unwrap();
    // Asked for none, it still takes one: it never returns empty-handed.
    assert_eq!(b.receiver.recv_batch(&mut frames, 0).await.unwrap(), 1);
    assert_eq!(b.receiver.recv_batch(&mut frames, 100).await.unwrap(), 4);
    assert_eq!((one.id, b.sender.stats().inbound_reserved_bytes), (4, 100));
    drop(one);
    assert_eq!(b.sender.stats().inbound_reserved_bytes, 0);
    assert_eq!(frames.iter().map(|f| f.id).collect::<Vec<_>>(), [99, 0, 1, 2, 3, 5, 6, 7, 8, 9]);
    assert!(frames[1..].iter().all(|f| f.payload[..] == [f.id as u8; 100]));
    assert!(matches!(b.receiver.recv_batch(&mut frames, 4).await, Err(Error::PeerClosed)));
    assert_eq!(frames.len(), 10);
}

/// A live session over TCP: the dialling end, then the accepting one.
async fn over_tcp(client: Config, server: Config) -> (Session, Session) {
    let any = "127.0.0.1:0".parse().unwrap();
    let mut listener = Listener::bind(any, None, server, AcceptLimits::default()).await.unwrap();
    let a = connect(listener.local_addr(), Lane::Live, None, &client).await.unwrap();
    (a, listener.accept().await.unwrap())
}

/// A live session over mutual TLS between `node-b`, which dials, and `node-a`: the two ends in that order. `limits`
/// sets each end's.
async fn over_tls(limits: fn(Config) -> Config) -> (Session, Session) {
    let (server_tls, client_tls) = mtls();
    let any = "127.0.0.1:0".parse().unwrap();
    let server = limits(Config::new("node-a", CertificateIdentity));
    let mut listener = Listener::bind(any, Some(server_tls), server, AcceptLimits::default()).await.unwrap();
    let client = limits(Config::new("node-b", CertificateIdentity));
    let (a, b) = tokio::join!(connect(listener.local_addr(), Lane::Live, Some(&client_tls), &client), async {
        listener.accept().await.unwrap()
    });
    (a.unwrap(), b)
}

/// Catches a TLS writer that loses, repeats or reorders bytes when the session takes a batch written from where its
/// payloads lie in parts, and a reader that packs the records of several reads into one buffer wrong: 640 KiB each
/// way at once.
#[tokio::test]
async fn tls_large_vectored_batches_and_concurrent_duplex_transfer() {
    let (a, b) = over_tls(|cfg| cfg).await;

    const COUNT: u64 = 160;
    const SIZE: usize = 4096;
    let (a_tx, mut a_rx) = (a.sender, a.receiver);
    let (b_tx, mut b_rx) = (b.sender, b.receiver);

    let send_a = tokio::spawn(async move {
        for i in 0..COUNT {
            a_tx.submit(frame(i, vec![(i & 0xff) as u8; SIZE]), None).await.unwrap();
        }
        a_tx.flush().await.unwrap();
        a_tx
    });
    let send_b = tokio::spawn(async move {
        for i in 0..COUNT {
            b_tx.submit(frame(1000 + i, vec![((i ^ 0x5a) & 0xff) as u8; SIZE]), None).await.unwrap();
        }
        b_tx.flush().await.unwrap();
        b_tx
    });
    let recv_b = tokio::spawn(async move {
        let mut got = 0u64;
        let mut batch = Vec::new();
        while got < COUNT {
            batch.clear();
            let n = b_rx.recv_batch(&mut batch, 64).await.unwrap();
            for f in batch.drain(..n) {
                assert_eq!(f.id, got);
                assert_eq!(f.payload.len(), SIZE);
                assert!(f.payload.iter().all(|&b| b == (got & 0xff) as u8));
                got += 1;
            }
        }
        b_rx
    });
    let recv_a = tokio::spawn(async move {
        let mut got = 0u64;
        let mut batch = Vec::new();
        while got < COUNT {
            batch.clear();
            let n = a_rx.recv_batch(&mut batch, 64).await.unwrap();
            for f in batch.drain(..n) {
                assert_eq!(f.id, 1000 + got);
                assert_eq!(f.payload.len(), SIZE);
                assert!(f.payload.iter().all(|&b| b == ((got ^ 0x5a) & 0xff) as u8));
                got += 1;
            }
        }
        a_rx
    });

    let (a_tx, b_tx, b_rx, a_rx) = tokio::join!(send_a, send_b, recv_b, recv_a);
    let (_b_rx, _a_rx) = (b_rx.unwrap(), a_rx.unwrap());
    let (a_tx, b_tx) = (a_tx.unwrap(), b_tx.unwrap());
    a_tx.shutdown(Instant::now() + 5 * SECOND).await.unwrap();
    drop((b_tx, _b_rx, _a_rx));
}

/// Catches a TCP reader that, after a frame longer than its 256 KiB read chunk, sizes the read for the next header or
/// for the rest of the next frame wrong: such frames one after another, and small ones between them.
#[tokio::test]
async fn tcp_streaming_large_frames_above_read_chunk_deliver_exact_payloads() {
    let (a, mut b) = over_tcp(with_large_frames(config("a")), with_large_frames(config("b"))).await;

    let sizes: &[usize] = &[512 << 10, 512 << 10, 64, 700 << 10, 128, 512 << 10];
    let tx = a.sender.clone();
    let writer = tokio::spawn(async move {
        for (i, &sz) in sizes.iter().enumerate() {
            tx.submit(frame(i as u64, vec![(i as u8).wrapping_add(11); sz]), None).await.unwrap();
        }
        tx.shutdown(Instant::now() + 5 * SECOND).await.unwrap();
    });

    for (i, &sz) in sizes.iter().enumerate() {
        let got = b.receiver.recv().await.unwrap();
        assert_eq!(got.id, i as u64);
        assert_eq!(got.payload.len(), sz);
        let fill = (i as u8).wrapping_add(11);
        assert!(got.payload.iter().all(|&byte| byte == fill));
    }
    writer.await.unwrap();
    assert!(matches!(b.receiver.recv().await, Err(Error::PeerClosed)));
}

/// A stream that, once `armed`, fails the read after one that gave bytes, once, and hears nothing after: a transport
/// that reports an error a single time, as a TLS stream does.
struct FailsOnceBehindBytes {
    inner: tokio::io::DuplexStream,
    armed: Arc<std::sync::atomic::AtomicBool>,
    gave: bool,
    failed: bool,
}

impl tokio::io::AsyncRead for FailsOnceBehindBytes {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        if self.failed {
            return std::task::Poll::Pending;
        }
        if self.gave {
            self.failed = true;
            return std::task::Poll::Ready(Err(io::ErrorKind::ConnectionReset.into()));
        }
        let before = buf.filled().len();
        let read = std::pin::Pin::new(&mut self.inner).poll_read(cx, buf);
        self.gave = self.armed.load(std::sync::atomic::Ordering::Relaxed) && buf.filled().len() > before;
        read
    }
}

impl tokio::io::AsyncWrite for FailsOnceBehindBytes {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        bytes: &[u8],
    ) -> std::task::Poll<io::Result<usize>> {
        std::pin::Pin::new(&mut self.inner).poll_write(cx, bytes)
    }

    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

/// A read error met while taking more bytes behind a frame ends the session with that error once the frame is handed
/// over. Dropped, a stream that reports it only once leaves the session open until it is timed out as idle.
#[tokio::test(start_paused = true)]
async fn a_read_error_behind_a_frame_ends_the_session_with_it_after_the_frame() {
    let armed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (x, y) = tokio::io::duplex(1 << 20);
    let y = FailsOnceBehindBytes { inner: y, armed: armed.clone(), gave: false, failed: false };
    let (a, b) = (config("a"), config("b"));
    let (a, b) = tokio::join!(establish(x, Role::Initiator(Lane::Control), &a), establish(y, Role::Responder, &b));
    let (a, mut b) = (a.unwrap(), b.unwrap());
    // Reads this large grow the read buffer, so the reader goes on to take what else is ready after each read.
    for id in 0..4 {
        a.sender.submit(frame(id, vec![7; 64 << 10]), None).await.unwrap();
        assert_eq!(b.receiver.recv().await.unwrap().id, id);
    }
    // The pings of a session coming up have been answered: the next bytes b reads are the frame.
    tokio::time::sleep(MS).await;
    armed.store(true, std::sync::atomic::Ordering::Relaxed);
    a.sender.submit(frame(4, "last"), None).await.unwrap();
    assert_eq!(b.receiver.recv().await.unwrap().id, 4);
    let end = b.receiver.recv().await.err().expect("the session ended");
    assert!(matches!(&end, Error::Io(e) if e.kind() == io::ErrorKind::ConnectionReset), "{end:?}");
}

/// Frames whose length on the wire sits on, one under and one over each size the reader treats apart: its 4 KiB
/// in-place floor, its 256 KiB read chunk, 1 MiB and the largest frame, each followed by a one-byte frame that must
/// start on the right byte. Returns how the session ended for the reader, after the last of them.
async fn frames_at_the_readers_edges_arrive_whole(a: Session, mut b: Session) -> Error {
    const MAX: usize = 2 << 20;
    const HEADER: usize = 32;
    fn body(i: usize, len: usize) -> Vec<u8> {
        (0..len).map(|j| (i * 31 + j) as u8).collect()
    }
    let mut sizes = Vec::new();
    for edge in [4096, 256 << 10, 1 << 20, MAX] {
        for len in [edge - HEADER - 1, edge - HEADER, edge - HEADER + 1, edge - 1, edge, edge + 1] {
            if len <= MAX {
                sizes.extend([len, 1]);
            }
        }
    }
    assert_eq!(sizes.len(), 46);
    assert_eq!(a.peer().max_frame, MAX);
    let over = a.sender.submit(frame(0, vec![0; MAX + 1]), None).await.unwrap_err();
    assert_eq!(over.reason, SubmitReason::Oversized);

    let (sender, sent) = (a.sender.clone(), sizes.clone());
    let sending = tokio::spawn(async move {
        for (i, len) in sent.into_iter().enumerate() {
            sender.submit(frame(i as u64, body(i, len)), None).await.unwrap();
        }
        sender.shutdown(Instant::now() + 30 * SECOND).await.unwrap();
    });
    for (i, len) in sizes.into_iter().enumerate() {
        let got = b.receiver.recv().await.unwrap();
        assert_eq!((got.id, got.payload.len()), (i as u64, len));
        assert!(got.payload[..] == body(i, len)[..], "frame {i} of {len} bytes");
    }
    sending.await.unwrap();
    b.receiver.recv().await.map(|extra| extra.id).expect_err("a frame past the last")
}

fn with_large_frames(mut cfg: Config) -> Config {
    cfg.lanes.live.limits.max_frame = 2 << 20;
    cfg.lanes.live.limits.outbound_bytes = 16 << 20;
    cfg.lanes.live.limits.inbound_bytes = 16 << 20;
    cfg
}

/// Catches a TCP reader that sizes a frame's tail wrong where a frame ends on, just under or just over one of its
/// buffer sizes: the frame, or the one after it, arrives cut, shifted or not at all.
#[tokio::test]
async fn frames_at_the_readers_edges_arrive_whole_over_tcp() {
    let (a, b) = over_tcp(with_large_frames(config("client")), with_large_frames(config("server"))).await;
    let end = frames_at_the_readers_edges_arrive_whole(a, b).await;
    assert!(matches!(end, Error::PeerClosed), "{end:?}");
}

/// The same over TLS, whose reader fills its buffer a record at a time and whose writer hands batches over in parts.
/// How the session ends is not checked: a writer drops its stream without a TLS close.
#[tokio::test]
async fn frames_at_the_readers_edges_arrive_whole_over_tls() {
    let (a, b) = over_tls(with_large_frames).await;
    frames_at_the_readers_edges_arrive_whole(a, b).await;
}
