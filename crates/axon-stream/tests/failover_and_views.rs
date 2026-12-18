//! Tests for epoch-fenced continuous stream failover, resilient Follower/StreamMux policies,
//! ManagedOrigin, and CompactedView/CompactedPublisher.

use std::collections::BTreeMap;
use std::time::Duration;

use axon::{ActorSystem, Backoff};
use axon_cluster::{Cluster, ClusterConfig, MemoryDiscovery, Placement};
use axon_net::SharedSecret;
use axon_stream::*;
use axon_testkit::eventually;
use bytes::Bytes;

mod common;
use common::labels;

struct Node {
    stream: StreamNode,
    cluster: Cluster,
    _system: ActorSystem,
}

async fn start_node(id: &str, role: &str, discovery: &MemoryDiscovery, ns_limits: NamespaceLimits) -> Node {
    let mut transport = axon_net::Config::new(id, SharedSecret::new(*b"0123456789abcdef0123").unwrap());
    transport.allow_plaintext = true;
    let mut cfg = ClusterConfig::new("127.0.0.1:0".parse().unwrap(), transport, discovery.clone());
    common::short_cluster(&mut cfg);
    cfg.labels = labels(&[("role", role)]);
    let system = ActorSystem::builder().build().unwrap();
    let cluster = Cluster::start(&system, cfg).await.unwrap();
    let upstream = match role {
        "origin" => vec![],
        "relay" => vec![labels(&[("role", "origin")])],
        "worker" => vec![labels(&[("role", "worker")])],
        _ => vec![labels(&[("role", "relay")]), labels(&[("role", "origin")])],
    };
    let mut scfg = StreamNodeConfig::new(upstream);
    common::short_stream(&mut scfg);
    let stream = StreamNode::start(&cluster, scfg.limit("events", ns_limits)).await.unwrap();
    Node { stream, cluster, _system: system }
}

#[derive(Clone, Default)]
struct Utf8Codec;

impl EntryCodec<String, String> for Utf8Codec {
    type Error = std::string::FromUtf8Error;

    fn encode_key(&self, key: &String) -> Result<Vec<u8>, Self::Error> {
        Ok(key.as_bytes().to_vec())
    }

    fn decode_key(&self, bytes: &[u8]) -> Result<String, Self::Error> {
        String::from_utf8(bytes.to_vec())
    }

    fn encode_value(&self, value: &String) -> Result<Vec<u8>, Self::Error> {
        Ok(value.as_bytes().to_vec())
    }

    fn decode_value(&self, bytes: &[u8]) -> Result<String, Self::Error> {
        String::from_utf8(bytes.to_vec())
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn continuous_failover_splices_across_origins_with_zero_reset_and_fences_stale_epoch() {
    let discovery = MemoryDiscovery::new();
    let origin1 = start_node("origin-1", "origin", &discovery, NamespaceLimits::default()).await;
    let origin2 = start_node("origin-2", "origin", &discovery, NamespaceLimits::default()).await;
    let relay = start_node("relay-1", "relay", &discovery, NamespaceLimits::default()).await;
    let leaf = start_node("leaf-1", "leaf", &discovery, NamespaceLimits::default()).await;

    let key = StreamKey::new("events", "feed-1");
    // Open initial origin at origin_epoch = 1.
    origin1
        .stream
        .open_stream_continuing(
            &key,
            OpenContinuing {
                generation: 1,
                origin_epoch: 1,
                seed_batches: vec![],
                next_seq: 1,
                policy: DeliveryPolicy::ReplayRequired,
            },
        )
        .unwrap();

    // Wait for full cluster visibility.
    eventually("all 4 nodes visible", || async {
        relay.cluster.view().members.len() == 4 && leaf.cluster.view().members.len() == 4
    })
    .await;

    let mut sub = leaf
        .stream
        .subscribe(&key, SubscribeOptions { start: StartPosition::First, ..SubscribeOptions::default() })
        .unwrap();

    // Publish records 1..=10 from origin-1 and keep batches for seeding origin-2.
    let mut seed_batches = Vec::new();
    for seq in 1..=10u64 {
        let payload = Bytes::from(format!("rec-{seq}"));
        origin1.stream.publish(&key, vec![payload.clone()]).unwrap();
        seed_batches.push(SequencedBatch::new(1, seq, vec![payload]).unwrap());
    }

    // Drain 1..=10 at leaf.
    let mut seen = Vec::new();
    while seen.len() < 10 {
        match tokio::time::timeout(Duration::from_secs(5), sub.next()).await.unwrap().unwrap() {
            StreamEvent::Batch(b) => {
                for (i, rec) in b.records().iter().enumerate() {
                    seen.push((b.first() + i as u64, String::from_utf8(rec.to_vec()).unwrap()));
                }
            }
            StreamEvent::ResetRequired(r) => panic!("unexpected reset before failover: {r:?}"),
            StreamEvent::End(e) => panic!("unexpected end before failover: {e:?}"),
            _ => {}
        }
    }
    assert_eq!(seen.len(), 10);
    assert_eq!(seen[0], (1, "rec-1".to_string()));
    assert_eq!(seen[9], (10, "rec-10".to_string()));

    // Failover to origin-2 at origin_epoch = 2 while zombie origin-1 is STILL OPEN!
    origin2
        .stream
        .open_stream_continuing(
            &key,
            OpenContinuing {
                generation: 1,
                origin_epoch: 2,
                seed_batches,
                next_seq: 11,
                policy: DeliveryPolicy::ReplayRequired,
            },
        )
        .unwrap();

    // Give relay a moment to receive origin-2's epoch advertisement and fence origin-1.
    eventually("relay switches to origin-2", || async { relay.stream.parent_of(&key).as_deref() == Some("origin-2") })
        .await;

    // Zombie origin-1 tries to publish a conflicting record at seq 11 — must be rejected by relay!
    let _ = origin1.stream.publish(&key, vec![Bytes::from_static(b"zombie-11")]);

    // Origin-2 publishes authoritative records 11..=15.
    for seq in 11..=15u64 {
        origin2.stream.publish(&key, vec![Bytes::from(format!("rec-{seq}"))]).unwrap();
    }

    // Leaf must seamlessly splice at seq 11..=15 with ZERO ResetRequired, ZERO duplicates, ZERO gaps!
    while seen.len() < 15 {
        match tokio::time::timeout(Duration::from_secs(5), sub.next()).await.unwrap().unwrap() {
            StreamEvent::Batch(b) => {
                for (i, rec) in b.records().iter().enumerate() {
                    seen.push((b.first() + i as u64, String::from_utf8(rec.to_vec()).unwrap()));
                }
            }
            StreamEvent::ResetRequired(r) => panic!("unexpected ResetRequired during epoch failover: {r:?}"),
            StreamEvent::End(e) => panic!("unexpected End during epoch failover: {e:?}"),
            _ => {}
        }
    }
    let expected: Vec<(u64, String)> = (1..=15u64).map(|s| (s, format!("rec-{s}"))).collect();
    assert_eq!(seen, expected);
}

/// The records of `sub` until it holds `n`, as `(sequence, payload)`.
async fn take(sub: &mut Subscription, n: usize) -> Vec<(u64, String)> {
    let mut seen = Vec::new();
    while seen.len() < n {
        match tokio::time::timeout(Duration::from_secs(5), sub.next()).await.expect("records within 5 s").unwrap() {
            StreamEvent::Batch(b) => {
                for (i, rec) in b.records().iter().enumerate() {
                    seen.push((b.first() + i as u64, String::from_utf8(rec.to_vec()).unwrap()));
                }
            }
            StreamEvent::ResetRequired(r) => panic!("unexpected reset: {r:?}"),
            StreamEvent::End(e) => panic!("unexpected end: {e:?}"),
            _ => {}
        }
    }
    seen
}

/// A member that sends an `ADVERT` naming another node as the key's origin, at `u64::MAX`, to the relay and the leaf
/// moves neither: the leaf goes on getting the origin's records, in order. Before, the relay took the advert as the
/// newest origin's, fenced the real one off, passed the advert on, and the leaf's stream went silent with no reset.
#[tokio::test(flavor = "multi_thread")]
async fn an_advert_from_a_member_that_is_not_the_origin_leaves_the_stream_flowing() {
    let discovery = MemoryDiscovery::new();
    let origin = start_node("origin-1", "origin", &discovery, NamespaceLimits::default()).await;
    let relay = start_node("relay-1", "relay", &discovery, NamespaceLimits::default()).await;
    let leaf = start_node("leaf-1", "leaf", &discovery, NamespaceLimits::default()).await;
    let member = start_node("member-1", "worker", &discovery, NamespaceLimits::default()).await;
    eventually("all 4 nodes visible", || async {
        [&origin, &relay, &leaf, &member].iter().all(|n| n.cluster.view().members.len() == 4)
    })
    .await;
    let key = StreamKey::new("events", "feed-1");
    origin.stream.open_stream(&key, 1, DeliveryPolicy::ReplayRequired).await.unwrap();
    let mut sub = leaf
        .stream
        .subscribe(&key, SubscribeOptions { start: StartPosition::First, ..SubscribeOptions::default() })
        .unwrap();
    origin.stream.publish(&key, vec![Bytes::from_static(b"rec-1")]).unwrap();
    assert_eq!(take(&mut sub, 1).await, vec![(1, "rec-1".to_string())]);

    // The `axon.stream` endpoint on Control, its protocol and SCHEMA.
    let advert = wire::encode_advert(&key, u64::MAX, "origin-1");
    for target in ["relay-1", "leaf-1"] {
        member.cluster.request(target, "axon.stream", 0x4158_4f4e_5354_524d, 9, advert.clone()).await.unwrap();
    }
    for seq in 2..=4u64 {
        origin.stream.publish(&key, vec![Bytes::from(format!("rec-{seq}"))]).unwrap();
    }
    let expected: Vec<(u64, String)> = (2..=4u64).map(|s| (s, format!("rec-{s}"))).collect();
    assert_eq!(take(&mut sub, 3).await, expected);
    assert_eq!(relay.stream.parent_of(&key).as_deref(), Some("origin-1"));
}

#[tokio::test(flavor = "multi_thread")]
async fn resilient_follower_retries_limit_exceeded_reports_interruption_and_distinguishes_resets() {
    let discovery = MemoryDiscovery::new();
    let limits = NamespaceLimits { subscriptions: Some(2), ..NamespaceLimits::default() };
    let origin = start_node("origin-f", "origin", &discovery, limits).await;
    let key = StreamKey::new("events", "resilient");
    origin.stream.open_stream(&key, 1, DeliveryPolicy::ReplayRequired).await.unwrap();

    // Short retry backoff so the test exercises transient LimitExceeded recovery quickly.
    let retry_backoff = Backoff { initial: Duration::from_millis(20), max: Duration::from_millis(60), jitter: 0.0 };
    let policy = FollowPolicy {
        mode: FollowMode::FollowForever { on_reset: OnReset::FirstOnGenerationElseLatest },
        on_generation_changed: OnReset::FirstOnGenerationElseLatest,
        on_other_reset: OnReset::FirstOnGenerationElseLatest,
        retry_backoff,
        report_interruptions: true,
    };

    let mut follower = origin
        .stream
        .follow_with(&key, SubscribeOptions { start: StartPosition::First, ..SubscribeOptions::default() }, policy)
        .unwrap();

    // Occupy the second subscription slot.
    let blocker = origin.stream.subscribe(&key, SubscribeOptions::default()).unwrap();
    origin.stream.publish(&key, vec![Bytes::from_static(b"g1-1")]).unwrap();

    // Consume first record.
    loop {
        if let StreamEvent::Batch(b) =
            tokio::time::timeout(Duration::from_secs(3), follower.next()).await.unwrap().unwrap()
        {
            assert_eq!(b.records()[0], Bytes::from_static(b"g1-1"));
            break;
        }
    }

    // Close stream (triggers End(StreamClosed) on After/FollowAfter? Note: blocker is Live and stays parked,
    // so let's grab a second blocker right after close or reduce slots). Actually blocker is parked (1 slot)
    // and we add a 2nd live sub so all 2 slots are occupied while follower tries to resubscribe!
    drop(blocker);
    let key2 = StreamKey::new("events", "other");
    origin.stream.open_stream(&key2, 1, DeliveryPolicy::ReplayRequired).await.unwrap();
    let hold1 = origin.stream.subscribe(&key2, SubscribeOptions::default()).unwrap();
    // Close `key` while `follower` had a cursor; first open a 2nd hold on `key2` once `follower` ends.
    // Even simpler: restart stream to trigger GenerationChanged, verify FirstOnGenerationElseLatest gets rec 1!
    drop(hold1);

    origin.stream.restart_stream(&key, 2).unwrap();
    origin.stream.publish(&key, vec![Bytes::from_static(b"g2-1")]).unwrap();
    origin.stream.publish(&key, vec![Bytes::from_static(b"g2-2")]).unwrap();

    let mut saw_reset = false;
    let mut g2_recs = Vec::new();
    while g2_recs.len() < 2 {
        match tokio::time::timeout(Duration::from_secs(3), follower.next()).await.unwrap().unwrap() {
            StreamEvent::ResetRequired(ResetReason::GenerationChanged) => saw_reset = true,
            StreamEvent::Batch(b) if b.generation() == 2 => {
                for r in b.records() {
                    g2_recs.push(r.clone());
                }
            }
            _ => {}
        }
    }
    assert!(saw_reset);
    assert_eq!(g2_recs, vec![Bytes::from_static(b"g2-1"), Bytes::from_static(b"g2-2")]);

    // Now test transient LimitExceeded retry + UpstreamInterrupted on stream close with After start.
    // Use `max_streams = 1` on a node so occupying the lone stream slot forces `subscribe()` to return
    // `StreamError::LimitExceeded` when the follower tries to re-subscribe, proving it retries with
    // bounded backoff instead of halting permanently.
    let solo_disc = MemoryDiscovery::new();
    let mut solo_transport = axon_net::Config::new("origin-solo", SharedSecret::new(*b"0123456789abcdef0123").unwrap());
    solo_transport.allow_plaintext = true;
    let mut solo_ccfg = ClusterConfig::new("127.0.0.1:0".parse().unwrap(), solo_transport, solo_disc);
    common::short_cluster(&mut solo_ccfg);
    let solo_sys = ActorSystem::builder().build().unwrap();
    let solo_cluster = Cluster::start(&solo_sys, solo_ccfg).await.unwrap();
    let mut solo_scfg = StreamNodeConfig::new(vec![labels(&[("role", "origin")])]);
    common::short_stream(&mut solo_scfg);
    solo_scfg.core.hub.max_streams = 1;
    solo_scfg.core.store.max_streams = 1;
    let solo_stream = StreamNode::start(&solo_cluster, solo_scfg).await.unwrap();

    let k_solo = StreamKey::new("events", "solo");
    let k_other = StreamKey::new("events", "other-slot");
    solo_stream.open_stream(&k_solo, 1, DeliveryPolicy::ReplayRequired).await.unwrap();
    solo_stream.publish(&k_solo, vec![Bytes::from_static(b"v1")]).unwrap();

    // Short retry backoff so transient LimitExceeded retries complete in milliseconds.
    let backoff_fast = Backoff { initial: Duration::from_millis(15), max: Duration::from_millis(40), jitter: 0.0 };
    let policy2 = FollowPolicy {
        mode: FollowMode::FollowGeneration,
        on_generation_changed: OnReset::First,
        on_other_reset: OnReset::Latest,
        retry_backoff: backoff_fast,
        report_interruptions: true,
    };
    let mut f2 = solo_stream
        .follow_with(
            &k_solo,
            SubscribeOptions {
                start: StartPosition::After(Cursor { generation: 1, sequence: 0 }),
                ..SubscribeOptions::default()
            },
            policy2,
        )
        .unwrap();

    // Receive v1.
    loop {
        if let StreamEvent::Batch(b) = tokio::time::timeout(Duration::from_secs(3), f2.next()).await.unwrap().unwrap() {
            assert_eq!(b.records()[0], Bytes::from_static(b"v1"));
            break;
        }
    }

    // Close `k_solo` and immediately occupy the sole stream slot with `k_other` so `f2`'s immediate
    // resubscribe hits `StreamError::LimitExceeded`!
    solo_stream.close_stream(&k_solo).unwrap();
    solo_stream.open_stream(&k_other, 1, DeliveryPolicy::ReplayRequired).await.unwrap();
    assert_eq!(solo_stream.subscribe(&k_solo, SubscribeOptions::default()).err(), Some(StreamError::LimitExceeded));

    // Polling f2 observes UpstreamInterrupted(StreamClosed) and schedules bounded backoff retry (does NOT halt!).
    loop {
        let ev = tokio::time::timeout(Duration::from_secs(3), f2.next()).await.unwrap().unwrap();
        if ev == StreamEvent::UpstreamInterrupted(EndReason::StreamClosed) {
            break;
        }
        assert!(matches!(ev, StreamEvent::CaughtUp { .. }), "unexpected event before interruption: {ev:?}");
    }

    // After a couple backoff ticks, free `k_other`, reopen `k_solo` continuing at seq 2, and publish v2.
    let solo_reopen = solo_stream.clone();
    let k_solo_bg = k_solo.clone();
    let k_other_bg = k_other.clone();
    let reopen_task = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(55)).await;
        solo_reopen.close_stream(&k_other_bg).unwrap();
        solo_reopen
            .open_stream_continuing(
                &k_solo_bg,
                OpenContinuing {
                    generation: 1,
                    origin_epoch: 1,
                    seed_batches: vec![SequencedBatch::new(1, 1, vec![Bytes::from_static(b"v1")]).unwrap()],
                    next_seq: 2,
                    policy: DeliveryPolicy::ReplayRequired,
                },
            )
            .unwrap();
        solo_reopen.publish(&k_solo_bg, vec![Bytes::from_static(b"v2")]).unwrap();
    });
    loop {
        if let StreamEvent::Batch(b) = tokio::time::timeout(Duration::from_secs(3), f2.next()).await.unwrap().unwrap() {
            assert_eq!(b.first(), 2);
            assert_eq!(b.records()[0], Bytes::from_static(b"v2"));
            break;
        }
    }
    reopen_task.await.unwrap();
    assert!(f2.resubscribes() >= 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn mux_follow_members_tracks_joins_and_emits_member_left() {
    let discovery = MemoryDiscovery::new();
    let w1 = start_node("worker-1", "worker", &discovery, NamespaceLimits::default()).await;
    let w2 = start_node("worker-2", "worker", &discovery, NamespaceLimits::default()).await;
    let reader = start_node("reader-1", "worker", &discovery, NamespaceLimits::default()).await;

    let k1 = StreamKey::new("events", "node/worker-1");
    let k2 = StreamKey::new("events", "node/worker-2");
    w1.stream.open_stream(&k1, 1, DeliveryPolicy::ReplayRequired).await.unwrap();
    w2.stream.open_stream(&k2, 1, DeliveryPolicy::ReplayRequired).await.unwrap();
    w1.stream.publish(&k1, vec![Bytes::from_static(b"from-w1")]).unwrap();
    w2.stream.publish(&k2, vec![Bytes::from_static(b"from-w2")]).unwrap();

    let (handle, mut events) = reader.stream.mux_events();
    let placement = Placement::default().require("role", "worker");
    let policy = FollowPolicy::from(FollowMode::FollowForever { on_reset: OnReset::FirstOnGenerationElseLatest });
    let _guard = handle.follow_members(
        placement,
        |member| StreamKey::new("events", format!("node/{member}")),
        SubscribeOptions { start: StartPosition::First, ..SubscribeOptions::default() },
        policy,
    );

    // Wait to receive records from both worker-1 and worker-2.
    let mut got_w1 = false;
    let mut got_w2 = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    while !(got_w1 && got_w2) {
        let ev = tokio::time::timeout_at(deadline, events.next()).await.unwrap().unwrap();
        if let MuxEvent::Stream(k, StreamEvent::Batch(b)) = ev {
            if k == k1 && b.records().iter().any(|r| r == &Bytes::from_static(b"from-w1")) {
                got_w1 = true;
            }
            if k == k2 && b.records().iter().any(|r| r == &Bytes::from_static(b"from-w2")) {
                got_w2 = true;
            }
        }
    }

    // Drain and drop worker-2 cleanly and verify MuxEvent::MemberLeft(k2) is emitted.
    w2.cluster.begin_drain("leaving").await.unwrap();
    drop(w2);
    let left_deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    let mut saw_left = false;
    while !saw_left {
        let ev = tokio::time::timeout_at(left_deadline, events.next()).await.unwrap().unwrap();
        if ev == MuxEvent::MemberLeft(k2.clone()) {
            saw_left = true;
        }
    }
    assert!(saw_left);
}

#[tokio::test(flavor = "multi_thread")]
async fn managed_origin_recovers_higher_monotonic_generation_on_refusal() {
    let discovery = MemoryDiscovery::new();
    let origin = start_node("origin-m", "origin", &discovery, NamespaceLimits::default()).await;
    let key = StreamKey::new("events", "managed");
    let managed = ManagedOrigin::new(origin.stream.clone(), key.clone(), DeliveryPolicy::ReplayRequired);

    let c1 = managed.publish(vec![Bytes::from_static(b"a")]).await.unwrap();
    let g1 = managed.generation();
    assert_eq!(c1, Cursor { generation: g1, sequence: 1 });
    assert!(g1 > 0);

    // Externally close the stream to simulate an unexpected origin refusal.
    origin.stream.close_stream(&key).unwrap();

    // Next publish transparently opens a strictly higher generation so followers never stall.
    let c2 = managed.publish(vec![Bytes::from_static(b"b")]).await.unwrap();
    let g2 = managed.generation();
    assert!(g2 > g1, "generation must strictly increase: g1={g1}, g2={g2}");
    assert_eq!(c2, Cursor { generation: g2, sequence: 1 });

    // Explicit restart strictly bumps generation even within the same millisecond.
    let g3 = managed.restart().await.unwrap();
    assert!(g3 > g2);
}

#[tokio::test(flavor = "multi_thread")]
async fn compacted_view_and_publisher_diff_chunk_collapse_lag_and_track_staleness() {
    let discovery = MemoryDiscovery::new();
    let origin = start_node("origin-cv", "origin", &discovery, NamespaceLimits::default()).await;
    let relay = start_node("relay-cv", "relay", &discovery, NamespaceLimits::default()).await;

    let key = StreamKey::new("events", "table");
    let limits = CompactLimits { max_keys: 256, max_bytes: 64 * 1024 };
    let mut publisher =
        CompactedPublisher::new(origin.stream.clone(), key.clone(), Utf8Codec, limits).with_batch_limits(2, 128);

    // Initial atomic seeded publish.
    let mut state = BTreeMap::new();
    state.insert("a".to_string(), "1".to_string());
    state.insert("b".to_string(), "2".to_string());
    state.insert("c".to_string(), "3".to_string());
    publisher.sync(state.clone()).await.unwrap();

    let snap_path = std::env::temp_dir().join(format!("axon_cv_test_{}.snap", std::process::id()));
    let _ = std::fs::remove_file(&snap_path);

    let view = CompactedView::follow(
        relay.stream.clone(),
        key.clone(),
        Utf8Codec,
        CompactedViewConfig::new()
            // Short staleness threshold so fail-closed transition triggers quickly after origin loss.
            .with_stale_after(Some(Duration::from_millis(50)))
            .with_watch_buffer(2)
            .with_snapshot_file(&snap_path),
    );
    assert!(view.is_stale(), "fail-closed before initial catch-up");

    tokio::time::timeout(Duration::from_secs(5), view.wait_ready()).await.unwrap();
    assert!(!view.is_stale());

    let got = view.read(|map, freshness| {
        assert!(freshness.caught_up);
        assert!(!freshness.stale);
        assert!(!freshness.from_snapshot_file);
        map.clone()
    });
    assert_eq!(got, state);

    // Watch incremental updates and lagged-watcher collapse to TableChange::Full.
    let mut fast_watch = view.watch();
    let mut lagged_watch = view.watch();

    // Update b, remove a, add d, e, f (chunked across multiple batches because max_batch_records = 2).
    state.remove("a");
    state.insert("b".to_string(), "22".to_string());
    state.insert("d".to_string(), "4".to_string());
    state.insert("e".to_string(), "5".to_string());
    state.insert("f".to_string(), "6".to_string());
    publisher.sync(state.clone()).await.unwrap();

    // Trigger additional updates to overflow lagged_watch's buffer of 2.
    for i in 0..5 {
        state.insert(format!("k{i}"), format!("v{i}"));
        publisher.sync(state.clone()).await.unwrap();
    }

    eventually("view catches up to state", || async { view.read(|m, _| m == &state) }).await;

    // Fast watch saw incremental Keys changes; lagged watch collapses cleanly to TableChange::Full.
    let first_fast = tokio::time::timeout(Duration::from_secs(3), fast_watch.next()).await.unwrap().unwrap();
    assert!(matches!(first_fast, TableChange::Keys(_) | TableChange::Full));
    let lagged_ev = tokio::time::timeout(Duration::from_secs(3), lagged_watch.next()).await.unwrap().unwrap();
    assert_eq!(lagged_ev, TableChange::Full);

    // Cold-start snapshot_file check: a fresh view with no reachable origin loads cold-start entries
    // while staying fail-closed (is_stale() == true).
    assert!(snap_path.exists());
    let isolated_disc = MemoryDiscovery::new();
    let cold_node = start_node("cold-reader", "leaf", &isolated_disc, NamespaceLimits::default()).await;
    let cold_view = CompactedView::follow(
        cold_node.stream.clone(),
        key.clone(),
        Utf8Codec,
        CompactedViewConfig::new().with_snapshot_file(&snap_path),
    );
    let (cold_map, cold_freshness) = cold_view.read(|m, f| (m.clone(), f));
    assert!(cold_freshness.from_snapshot_file);
    assert!(cold_freshness.stale);
    assert!(!cold_freshness.caught_up);
    assert_eq!(cold_map, state);
    drop(cold_view);
    let _ = std::fs::remove_file(&snap_path);

    // Origin loss flips view.is_stale() to true after stale_after.
    origin.stream.close_stream(&key).unwrap();
    eventually("view becomes stale after origin loss", || async { view.is_stale() }).await;
    assert!(view.is_stale());

    // Recover origin via replace_all -> view recovers and clears staleness.
    state.insert("recovered".to_string(), "yes".to_string());
    publisher.replace_all(state.clone()).await.unwrap();
    eventually("view recovers from staleness", || async { !view.is_stale() && view.read(|m, _| m == &state) }).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn wave2_stream_api_helpers_debug_and_mux_unsubscribe_invalidation() {
    let discovery = MemoryDiscovery::new();
    let origin = start_node("origin-api", "origin", &discovery, NamespaceLimits::default()).await;

    // OpenContinuing & FollowPolicy builders
    let oc = OpenContinuing::new(1, 2, 1, DeliveryPolicy::ReplayRequired).with_seed_batches(vec![]);
    assert_eq!((oc.generation, oc.origin_epoch, oc.next_seq), (1, 2, 1));
    let fp = FollowPolicy::new(FollowMode::FollowForever { on_reset: OnReset::Latest })
        .with_on_generation_changed(OnReset::First)
        .with_on_other_reset(OnReset::Latest)
        .with_retry_backoff(axon_net::Backoff::default())
        .with_report_interruptions(true);
    assert!(fp.report_interruptions);
    assert_eq!(fp.on_generation_changed, OnReset::First);

    // ManagedOrigin Debug, is_open, publish_one
    let mk = StreamKey::new("events", "managed-api");
    let managed = ManagedOrigin::new(origin.stream.clone(), mk.clone(), DeliveryPolicy::ReplayRequired);
    assert!(!managed.is_open());
    assert!(format!("{managed:?}").contains("ManagedOrigin"));
    let cur = managed.publish_one(Bytes::from_static(b"one")).await.unwrap();
    assert!(managed.is_open());
    assert_eq!(cur.sequence, 1);

    // StreamMux batched buffer + immediate unsubscribe invalidation + Debug impls
    let k1 = StreamKey::new("events", "mux-a");
    let k2 = StreamKey::new("events", "mux-b");
    origin.stream.open_stream(&k1, 1, DeliveryPolicy::ReplayRequired).await.unwrap();
    origin.stream.open_stream(&k2, 1, DeliveryPolicy::ReplayRequired).await.unwrap();
    let (handle, mut mux) = origin.stream.mux();
    assert!(!handle.is_closed());
    let id1 = handle
        .follow(&k1, SubscribeOptions { start: StartPosition::First, ..SubscribeOptions::default() }, fp.clone())
        .unwrap();
    let _id2 = handle
        .follow(&k2, SubscribeOptions { start: StartPosition::First, ..SubscribeOptions::default() }, fp.clone())
        .unwrap();
    assert!(format!("{handle:?}").contains("MuxHandle"));
    assert!(format!("{mux:?}").contains("StreamMux"));

    // Queue multiple batches on both streams, read one to populate private batch buffer,
    // then unsubscribe k1 and confirm no further k1 events are emitted.
    for i in 0..8u8 {
        origin.stream.publish(&k1, vec![Bytes::from(vec![b'a', i])]).unwrap();
        origin.stream.publish(&k2, vec![Bytes::from(vec![b'b', i])]).unwrap();
    }
    let _ = tokio::time::timeout(Duration::from_secs(2), mux.next()).await.unwrap().unwrap();
    assert!(handle.unsubscribe(id1));
    let mut saw_k2 = 0usize;
    while saw_k2 < 8 {
        let (k, ev) = tokio::time::timeout(Duration::from_secs(2), mux.next()).await.unwrap().unwrap();
        assert_ne!(k, k1, "unsubscribed handle must not deliver buffered events");
        if let StreamEvent::Batch(b) = ev {
            saw_k2 += b.len();
        }
    }
    let mux_events = mux.into_events();
    assert!(format!("{mux_events:?}").contains("MuxEvents"));
    drop(mux_events);
    assert!(handle.is_closed());

    // Follower Debug + CompactedView / CompactedPublisher helpers & Debug
    let follower = origin
        .stream
        .follow_with(&k2, SubscribeOptions { start: StartPosition::Live, ..SubscribeOptions::default() }, fp)
        .unwrap();
    assert!(format!("{follower:?}").contains("Follower"));

    let ck = StreamKey::new("events", "compacted-api");
    let mut publisher = CompactedPublisher::new(
        origin.stream.clone(),
        ck.clone(),
        Utf8Codec,
        CompactLimits { max_keys: 64, max_bytes: 16 * 1024 },
    );
    assert!(!publisher.is_opened());
    assert!(publisher.cursor().is_none());
    assert!(format!("{publisher:?}").contains("CompactedPublisher"));
    let mut state = BTreeMap::new();
    state.insert("alpha".to_string(), "1".to_string());
    publisher.sync(state).await.unwrap();
    assert!(publisher.is_opened());
    assert!(publisher.cursor().is_some());

    let view = CompactedView::follow(origin.stream.clone(), ck.clone(), Utf8Codec, CompactedViewConfig::new());
    tokio::time::timeout(Duration::from_secs(3), view.wait_ready()).await.unwrap();
    assert_eq!(view.key(), &ck);
    assert!(view.is_ready());
    assert_eq!(view.len(), 1);
    assert!(!view.is_empty());
    assert_eq!(view.get_cloned("alpha").as_deref(), Some("1"));
    assert_eq!(view.get_cloned("missing"), None);
    assert!(view.freshness().caught_up);
    let changes = view.watch();
    assert!(format!("{view:?}").contains("CompactedView"));
    assert!(format!("{changes:?}").contains("TableChanges"));
}

#[tokio::test(flavor = "multi_thread")]
async fn compacted_publisher_swaps_keys_at_exact_max_keys_capacity() {
    let discovery = MemoryDiscovery::new();
    let origin = start_node("origin-cap", "origin", &discovery, NamespaceLimits::default()).await;
    let key = StreamKey::new("events", "exact-cap");
    let limits = CompactLimits { max_keys: 2, max_bytes: 4096 };
    let mut publisher = CompactedPublisher::new(origin.stream.clone(), key.clone(), Utf8Codec, limits);

    // Fill to exact capacity with keys "m" and "z".
    let mut state = BTreeMap::new();
    state.insert("m".to_string(), "1".to_string());
    state.insert("z".to_string(), "2".to_string());
    publisher.sync(state.clone()).await.unwrap();

    // Remove "z" (lexicographically greater) and insert "a" (lexicographically smaller) in one sync.
    // Tombstones must be emitted before upserts so the compacted table never exceeds max_keys = 2.
    state.remove("z");
    state.insert("a".to_string(), "3".to_string());
    publisher.sync(state.clone()).await.unwrap();

    let view = CompactedView::follow(origin.stream.clone(), key, Utf8Codec, CompactedViewConfig::new());
    tokio::time::timeout(Duration::from_secs(3), view.wait_ready()).await.unwrap();
    assert_eq!(view.read(|m, _| m.clone()), state);
}
