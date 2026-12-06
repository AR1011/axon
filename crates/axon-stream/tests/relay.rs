//! The stream tree over real loopback TCP: relays crash and return mid-stream and every leaf
//! still sees each record exactly once, in order, with one upstream copy per relay.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::time::Duration;

use axon::{ActorSystem, Lane};
use axon_cluster::{Cluster, ClusterConfig, ClusterError, MemoryDiscovery};
use axon_net::SharedSecret;
use axon_stream::*;
use axon_testkit::eventually;
use bytes::Bytes;
use tokio::sync::watch;

mod common;
use common::{NoStreams, key, labels};

struct Node {
    stream: StreamNode,
    cluster: Cluster,
    system: ActorSystem,
}

async fn node(id: &str, role: &str, discovery: &MemoryDiscovery) -> Node {
    node_limited(id, role, discovery, NamespaceLimits::default()).await
}

/// With `md` held to `limits`.
async fn node_limited(id: &str, role: &str, discovery: &MemoryDiscovery, md: NamespaceLimits) -> Node {
    let mut transport = axon_net::Config::new(id, SharedSecret::new(*b"0123456789abcdef0123").unwrap());
    transport.allow_plaintext = true;
    let mut cfg = ClusterConfig::new("127.0.0.1:0".parse().unwrap(), transport, discovery.clone());
    common::short_cluster(&mut cfg);
    cfg.labels = labels(&[("role", role), ("region", "eu")]);
    let system = ActorSystem::builder().build().unwrap();
    let cluster = Cluster::start(&system, cfg).await.unwrap();
    let upstream = match role {
        "origin" => vec![],
        "relay" => vec![labels(&[("role", "origin")])],
        _ => vec![labels(&[("role", "relay"), ("region", "eu")]), labels(&[("role", "origin")])],
    };
    let mut cfg = StreamNodeConfig::new(upstream);
    common::short_stream(&mut cfg);
    let stream = StreamNode::start(&cluster, cfg.limit("md", md)).await.unwrap();
    Node { stream, cluster, system }
}

/// Reads the leaf until it has every record published, failing on anything but the next number; a live subscription
/// outlives the stream's close.
fn collect(leaf: &Node, mut published: watch::Receiver<u64>) -> tokio::task::JoinHandle<u64> {
    let mut subscription = leaf.stream.subscribe(&key(), SubscribeOptions::default()).unwrap();
    tokio::spawn(async move {
        let mut last = 0;
        loop {
            tokio::select! {
                event = subscription.next() => match event.expect("subscription open") {
                    StreamEvent::Batch(batch) => {
                        for (sequence, record) in (batch.first()..).zip(batch.records()) {
                            assert_eq!((sequence, &record[..]), (last + 1, &sequence.to_be_bytes()[..]));
                            last = sequence;
                        }
                    }
                    terminal if terminal.is_terminal() => panic!("unexpected {terminal:?} after {last}"),
                    _ => {}
                },
                _ = published.changed() => {}
            }
            let target = *published.borrow();
            if target > 0 && target == last {
                return last;
            }
        }
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn leaves_see_every_record_once_while_relays_crash_and_return() {
    let discovery = MemoryDiscovery::new();
    let origin = node("origin", "origin", &discovery).await;
    let mut relays =
        vec![Some(node("relay-a", "relay", &discovery).await), Some(node("relay-b", "relay", &discovery).await)];
    let mut leaves = Vec::new();
    for id in ["leaf-1", "leaf-2", "leaf-3"] {
        leaves.push(node(id, "leaf", &discovery).await);
    }
    origin.stream.open_stream(&key(), 1, DeliveryPolicy::ReplayRequired).await.unwrap();
    let (tell_published, published) = watch::channel(0);
    let collectors: Vec<_> = leaves.iter().map(|leaf| collect(leaf, published.clone())).collect();
    eventually("every leaf is positioned behind a relay", || async {
        leaves.iter().all(|l| {
            l.stream.cursor(&key()).is_some() && l.stream.parent_of(&key()).is_some_and(|p| p.starts_with("relay"))
        })
    })
    .await;

    let (publisher, stop) = (origin.stream.clone(), Arc::new(AtomicBool::new(false)));
    let stopped = stop.clone();
    let publishing = tokio::spawn(async move {
        let mut next = 1u64;
        while !stopped.load(Relaxed) {
            let records = (next..next + 3).map(|n| Bytes::copy_from_slice(&n.to_be_bytes())).collect();
            publisher.publish(&key(), records).unwrap();
            next += 3;
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        next - 1
    });

    for round in 0..4 {
        let victim = round % 2;
        let name = ["relay-a", "relay-b"][victim];
        tokio::time::sleep(Duration::from_millis(300)).await;
        relays[victim] = None;
        eventually("no leaf depends on the dead relay", || async {
            leaves.iter().all(|l| l.stream.parent_of(&key()).is_some_and(|p| p != name))
        })
        .await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        relays[victim] = Some(node(name, "relay", &discovery).await);
    }
    // A leaf's timeline names the stream whose parent it lost, and nothing a timeline does not need (but the host's TCP
    // limits, once a start on a host below the push window).
    let told = |l: &Node| {
        let events = l.cluster.events().since(0, usize::MAX).into_iter().filter(|e| e.kind != "host_tcp_limits");
        events.map(|e| (e.kind, e.subject))
    };
    let told: Vec<_> = leaves.iter().flat_map(told).collect();
    assert!(told.contains(&("parent_lost", "md/btc".to_owned())), "{told:?}");
    assert!(
        told.iter().all(|(kind, _)| ["parent_lost", "reset", "orphaned", "parent_restored"].contains(kind)),
        "{told:?}"
    );
    // Once per loss: four relay crashes, and a leaf loses its parent only when it was on the one that went.
    for leaf in &leaves {
        let lost = leaf.cluster.events().since(0, usize::MAX).iter().filter(|e| e.kind == "parent_lost").count();
        assert!(lost <= 4, "{lost} parent_lost on one leaf: {told:?}");
    }
    // With both relays down the leaves go direct, and come back once a relay does.
    relays.clear();
    eventually("every leaf pulls from the origin", || async {
        leaves.iter().all(|l| l.stream.parent_of(&key()).as_deref() == Some("origin"))
    })
    .await;
    relays.push(Some(node("relay-a", "relay", &discovery).await));
    relays.push(Some(node("relay-b", "relay", &discovery).await));
    eventually("every leaf is back behind a relay", || async {
        leaves.iter().all(|l| l.stream.parent_of(&key()).is_some_and(|p| p.starts_with("relay")))
    })
    .await;
    eventually("the origin feeds relays only", || async {
        origin.stream.stats().downstream.iter().all(|d| (d.branches > 0) == d.node.starts_with("relay"))
    })
    .await;

    stop.store(true, Relaxed);
    let published = publishing.await.unwrap();
    assert!(published > 500, "published {published}");
    tell_published.send(published).unwrap();
    for collector in collectors {
        let read = tokio::time::timeout(Duration::from_secs(30), collector).await;
        assert_eq!(read.expect("every leaf reads every record within 30 s").unwrap(), published);
    }
    origin.stream.close_stream(&key()).unwrap();
    let switches: u64 = leaves.iter().map(|l| l.stream.stats().switches).sum();
    assert!(switches >= 3, "leaves moved back to a relay {switches} times");
    assert!(leaves.iter().all(|l| l.stream.stats().local_resets == 0));

    let Node { stream, cluster, system: _system } = origin;
    drop(stream);
    eventually("a dropped stream node frees its endpoint", || async {
        StreamNode::start(&cluster, StreamNodeConfig::new(vec![])).await.is_ok()
    })
    .await;
}

/// A fresh node has no history of its own: the cursor it resumes from is asked of its parent.
#[tokio::test(flavor = "multi_thread")]
async fn a_restarted_edge_resumes_after_its_cursor_from_the_origin() {
    let discovery = MemoryDiscovery::new();
    let origin = node("origin", "origin", &discovery).await;
    origin.stream.open_stream(&key(), 1, DeliveryPolicy::ReplayRequired).await.unwrap();
    let publish = |range: std::ops::RangeInclusive<u64>| {
        for n in range {
            origin.stream.publish(&key(), vec![Bytes::copy_from_slice(&n.to_be_bytes())]).unwrap();
        }
    };
    let read = |mut subscription: Subscription, mut last: u64, through: u64| async move {
        let mut events = Vec::new();
        while last < through {
            match subscription.next().await.expect("subscription open") {
                StreamEvent::Batch(batch) => {
                    for (sequence, record) in (batch.first()..).zip(batch.records()) {
                        assert_eq!((sequence, &record[..]), (last + 1, &sequence.to_be_bytes()[..]));
                        last = sequence;
                    }
                }
                event => events.push(event),
            }
        }
        (subscription, events)
    };

    let edge = node("edge", "leaf", &discovery).await;
    let subscription = edge.stream.subscribe(&key(), SubscribeOptions::default()).unwrap();
    eventually("the edge is positioned", || async { edge.stream.cursor(&key()).is_some() }).await;
    publish(1..=10);
    let reading = tokio::time::timeout(Duration::from_secs(10), read(subscription, 0, 10));
    let (subscription, _) = reading.await.expect("the first ten records");
    drop((subscription, edge));

    publish(11..=20);
    let edge = node("edge", "leaf", &discovery).await;
    let cursor = Cursor { generation: 1, sequence: 10 };
    let options = SubscribeOptions { start: StartPosition::After(cursor), ..Default::default() };
    let resumed = edge.stream.subscribe(&key(), options).expect("a cursor start on a node without the stream");
    let reading = tokio::spawn(tokio::time::timeout(Duration::from_secs(10), read(resumed, 10, 30)));
    tokio::time::sleep(Duration::from_millis(100)).await;
    publish(21..=30);
    let (_, events) = reading.await.unwrap().expect("the records after the cursor");
    assert_eq!(events, [StreamEvent::Ready { start: Some(cursor) }, StreamEvent::CaughtUp { through: cursor }]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_traced_publish_is_a_span_on_every_hop_and_reaches_the_subscriber() {
    let discovery = MemoryDiscovery::new();
    let origin = node("origin", "origin", &discovery).await;
    let relay = node("relay-a", "relay", &discovery).await;
    let leaf = node("leaf-1", "leaf", &discovery).await;
    origin.stream.open_stream(&key(), 1, DeliveryPolicy::ReplayRequired).await.unwrap();
    let mut subscription = leaf.stream.subscribe(&key(), SubscribeOptions::default()).unwrap();
    // Positioned, not only parented: a live start is where the pull reached the origin, and what was published
    // before that is not this subscription's (guide/streams.md, Quick start).
    eventually("the leaf is positioned through the relay", || async {
        leaf.stream.cursor(&key()).is_some() && leaf.stream.parent_of(&key()).as_deref() == Some("relay-a")
    })
    .await;

    origin.stream.publish(&key(), vec![Bytes::from_static(b"untraced")]).unwrap();
    let root = axon::TraceContext::root();
    root.enter(|| origin.stream.publish(&key(), vec![Bytes::from_static(b"traced")]).unwrap());
    let reading = async {
        let mut seen = Vec::new();
        while seen.len() < 2 {
            match subscription.next().await.expect("subscription open") {
                StreamEvent::Batch(batch) => seen.push(batch.trace()),
                event => assert!(!event.is_terminal(), "{event:?} after {seen:?}"),
            }
        }
        seen
    };
    let seen = tokio::time::timeout(Duration::from_secs(10), reading).await.expect("both records within 10 s");
    let at = |node: &Node| node.system.tracer().since(0, 10);
    // A hop records its span once it has handled the push, which can be after the subscriber has the batch.
    eventually("a span on every hop", || async { [&origin, &relay, &leaf].iter().all(|n| !at(n).is_empty()) }).await;
    let (published, hop_1, hop_2) = (at(&origin), at(&relay), at(&leaf));
    assert_eq!((published.len(), hop_1.len(), hop_2.len()), (1, 1, 1));
    assert_eq!((published[0].parent, published[0].peer.as_deref()), (0, None));
    assert_eq!((hop_1[0].parent, hop_2[0].parent), (published[0].span, hop_1[0].span));
    assert_eq!(
        (&*hop_2[0].name, hop_2[0].peer.as_deref(), hop_2[0].kind),
        ("md/btc", Some("relay-a"), axon::SpanKind::Stream)
    );
    assert_eq!(seen, [None, Some(axon::TraceContext { span: hop_2[0].span, ..root })]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_subscriber_that_falls_behind_still_sees_every_record_in_order() {
    let origin = node("origin", "origin", &MemoryDiscovery::new()).await;
    origin.stream.open_stream(&key(), 1, DeliveryPolicy::ReplayRequired).await.unwrap();
    let mut subscription = origin.stream.subscribe(&key(), SubscribeOptions::default()).unwrap();
    // Nothing polls while these land: the first wake fills the subscription, the rest wait in the hub.
    for sequence in 1..=100u64 {
        origin.stream.publish(&key(), vec![Bytes::copy_from_slice(&sequence.to_be_bytes())]).unwrap();
    }
    let mut last = 0;
    let reading = tokio::time::timeout(Duration::from_secs(10), read_to(&mut subscription, &mut last, 100)).await;
    reading.expect("every record within 10 s");
    drop(subscription);
    assert_eq!((origin.stream.stats().hub.queued_records, origin.stream.stats().hub.subscriptions), (0, 0));
}

/// A producer that moves after its node crashed, to a node that relays its key: a keyed actor restarting where
/// followers already pull the key. Nothing closed the key there, so the relay still holds the dead origin's position.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_relaying_a_key_originates_it_once_the_origin_crashed() {
    let discovery = MemoryDiscovery::new();
    let origin = node("origin", "origin", &discovery).await;
    let relay = node("relay-a", "relay", &discovery).await;
    let leaf = node("leaf", "leaf", &discovery).await;
    origin.stream.open_stream(&key(), 1, DeliveryPolicy::ReplayRequired).await.unwrap();
    let mut followers = [&relay, &leaf].map(|n| n.stream.subscribe(&key(), SubscribeOptions::default()).unwrap());
    eventually("both are positioned", || async { [&relay, &leaf].iter().all(|n| n.stream.cursor(&key()).is_some()) })
        .await;
    // Reads batches until one ends at `through`: never a terminal event, never past it.
    async fn reach(follower: &mut Subscription, through: Cursor) {
        loop {
            let event = tokio::time::timeout(Duration::from_secs(10), follower.next()).await.expect("a batch");
            match event.expect("open") {
                StreamEvent::Batch(batch) if batch.cursor() == through => return,
                StreamEvent::Batch(batch) => assert!(batch.generation() <= through.generation, "{batch:?}"),
                event => assert!(!event.is_terminal(), "{event:?}"),
            }
        }
    }
    origin.stream.publish(&key(), vec![Bytes::from_static(b"one")]).unwrap();
    for follower in &mut followers {
        reach(follower, Cursor { generation: 1, sequence: 1 }).await;
    }

    drop(origin); // a crash: no close reaches the relay
    relay.stream.open_stream(&key(), 2, DeliveryPolicy::ReplayRequired).await.unwrap();
    // The leaf's branch ends with the relay's old stream, and it joins the new one where it finds it.
    eventually("the leaf follows the new origin", || async {
        leaf.stream.cursor(&key()).is_some_and(|c| c.generation == 2)
    })
    .await;
    relay.stream.publish(&key(), vec![Bytes::from_static(b"two")]).unwrap();
    for follower in &mut followers {
        reach(follower, Cursor { generation: 2, sequence: 1 }).await;
    }
}

/// A namespace's subscriptions are held on the node they are made on, not by the branches they pull, and its ring
/// bytes by the streams a node originates, not by those it relays.
#[tokio::test(flavor = "multi_thread")]
async fn a_namespace_holds_subscriptions_where_they_are_made_and_ring_bytes_where_streams_start() {
    let discovery = MemoryDiscovery::new();
    let md = NamespaceLimits { subscriptions: Some(1), ring_bytes: Some(16), ..NamespaceLimits::default() };
    let origin = node_limited("origin", "origin", &discovery, md).await;
    let relay = node_limited("relay-a", "relay", &discovery, md).await;
    origin.stream.open_stream(&key(), 1, DeliveryPolicy::ReplayRequired).await.unwrap();
    let _here = origin.stream.subscribe(&key(), SubscribeOptions::default()).unwrap();
    let mut far = relay.stream.subscribe(&key(), SubscribeOptions::default()).unwrap();
    let full = relay.stream.subscribe(&key(), SubscribeOptions::default()).err();
    assert!(matches!(full, Some(StreamError::QuotaExceeded { limit: NamespaceLimit::Subscriptions, .. })), "{full:?}");
    eventually("the relay is positioned", || async { relay.stream.cursor(&key()).is_some() }).await;
    for n in 1..=4u64 {
        origin.stream.publish(&key(), vec![Bytes::copy_from_slice(&n.to_be_bytes())]).unwrap();
    }
    let mut last = 0;
    tokio::time::timeout(Duration::from_secs(10), read_to(&mut far, &mut last, 4))
        .await
        .expect("the far subscriber reads");
    // The relayed ring holds 32 bytes of md, and a stream the relay starts has its own 16.
    let eth = StreamKey::new("md", "eth");
    relay.stream.open_stream(&eth, 1, DeliveryPolicy::ReplayRequired).await.unwrap();
    relay.stream.publish(&eth, vec![Bytes::from(vec![0; 16])]).unwrap();
    assert_eq!(relay.stream.stats().retained_bytes, 48);
}

/// A leaf follows a key in each of two namespaces whose keys wait on their parents 2 s and 6 s. The origin goes, and
/// comes back 4 s later with a new generation: the first key's follower was told `OriginLost` at about 2 s, the
/// second's never, and both take the new generation.
#[tokio::test(flavor = "multi_thread")]
async fn a_namespace_with_a_longer_upstream_timeout_waits_longer_before_origin_lost() {
    let discovery = MemoryDiscovery::new();
    let near = key();
    let far = StreamKey::new("fx", "eur");
    let origin = node("origin", "origin", &discovery).await;
    let mut transport = axon_net::Config::new("leaf", SharedSecret::new(*b"0123456789abcdef0123").unwrap());
    transport.allow_plaintext = true;
    let mut cfg = ClusterConfig::new("127.0.0.1:0".parse().unwrap(), transport, discovery.clone());
    common::short_cluster(&mut cfg);
    cfg.labels = labels(&[("role", "leaf")]);
    let system = ActorSystem::builder().build().unwrap();
    let cluster = Cluster::start(&system, cfg).await.unwrap();
    let mut cfg = StreamNodeConfig::new(vec![labels(&[("role", "origin")])]);
    common::short_stream(&mut cfg);
    // Shorter and longer than the time the origin is away.
    cfg.core.timings.upstream_timeout = Duration::from_secs(2);
    let far_timings = RelayTimings { upstream_timeout: Duration::from_secs(6), ..cfg.core.timings };
    let cfg = cfg.relay_timings("fx", far_timings);
    let leaf = StreamNode::start(&cluster, cfg).await.unwrap();
    for key in [&near, &far] {
        origin.stream.open_stream(key, 1, DeliveryPolicy::ReplayRequired).await.unwrap();
    }
    let mut followers = [&near, &far].map(|key| leaf.subscribe(key, SubscribeOptions::default()).unwrap());
    eventually("the leaf is positioned on both", || async {
        [&near, &far].iter().all(|key| leaf.cursor(key).is_some())
    })
    .await;

    let gone = tokio::time::Instant::now();
    drop(origin);
    let mut lost = [None, None];
    let back = gone + Duration::from_secs(4);
    while tokio::time::Instant::now() < back {
        for (follower, lost) in followers.iter_mut().zip(&mut lost) {
            if let Ok(event) = tokio::time::timeout(Duration::from_millis(20), follower.next()).await {
                match event.expect("open") {
                    StreamEvent::OriginLost => *lost = Some(gone.elapsed()),
                    event => assert!(!event.is_terminal(), "{event:?}"),
                }
            }
        }
    }
    let told = lost[0].expect("the near key's follower was told OriginLost");
    assert!(told >= Duration::from_secs(2) && told < Duration::from_secs(4), "told after {told:?}");
    assert_eq!(lost[1], None, "the far key's follower was told before its 6 s");

    let origin = node("origin", "origin", &discovery).await;
    for key in [&near, &far] {
        origin.stream.open_stream(key, 2, DeliveryPolicy::ReplayRequired).await.unwrap();
    }
    eventually("the leaf follows the new generation", || async {
        [&near, &far].iter().all(|key| leaf.cursor(key).is_some_and(|c| c.generation == 2))
    })
    .await;
    for key in [&near, &far] {
        origin.stream.publish(key, vec![Bytes::from_static(b"two")]).unwrap();
    }
    for follower in &mut followers {
        loop {
            let event = tokio::time::timeout(Duration::from_secs(10), follower.next()).await.expect("a record");
            match event.expect("open") {
                StreamEvent::Batch(batch) if batch.generation() == 2 => break,
                event => assert!(!matches!(event, StreamEvent::OriginLost) && !event.is_terminal(), "{event:?}"),
            }
        }
    }
}

/// Reads on from `last` through `through`, in order, with nothing terminal between.
async fn read_to(follower: &mut Subscription, last: &mut u64, through: u64) {
    while *last < through {
        match follower.next().await.expect("subscription open") {
            StreamEvent::Batch(batch) => {
                for (sequence, record) in (batch.first()..).zip(batch.records()) {
                    assert_eq!((sequence, &record[..]), (*last + 1, &sequence.to_be_bytes()[..]));
                    *last = sequence;
                }
            }
            event => assert!(!event.is_terminal(), "{event:?} after {last}"),
        }
    }
}

/// A revoked edge cannot refresh its interest, and a parent drops a child it has not heard from for
/// `downstream_expiry`: nothing published after that reaches it, and its session and push task end. Granted access
/// again, it asks again and reads on from its cursor, the records it missed included. An expiry one lost interest
/// would outlast is refused.
#[tokio::test(flavor = "multi_thread")]
async fn a_revoked_edge_gets_no_more_records_once_its_parent_drops_it() {
    let discovery = MemoryDiscovery::new();
    let (origin, edge) = (node("origin", "origin", &discovery).await, node("edge", "leaf", &discovery).await);
    origin.stream.open_stream(&key(), 1, DeliveryPolicy::ReplayRequired).await.unwrap();
    let publish = |range: std::ops::RangeInclusive<u64>| {
        for n in range {
            origin.stream.publish(&key(), vec![Bytes::copy_from_slice(&n.to_be_bytes())]).unwrap();
        }
    };
    let sessions = origin.stream.stats().hub.sessions;
    let mut follower = edge.stream.subscribe(&key(), SubscribeOptions::default()).unwrap();
    eventually("the edge is positioned", || async { edge.stream.cursor(&key()).is_some() }).await;
    publish(1..=1);
    let mut last = 0;
    let first = tokio::time::timeout(Duration::from_secs(10), read_to(&mut follower, &mut last, 1)).await;
    first.expect("the first record");

    origin.cluster.set_authorizer(Some(Arc::new(NoStreams("edge"))));
    eventually("the origin drops the edge", || async { origin.stream.stats().downstream.is_empty() }).await;
    assert_eq!(origin.stream.stats().hub.sessions, sessions);
    eventually("the edge's push task ends", || async { origin.stream.pumps() == 0 }).await;
    publish(2..=11);
    let late = tokio::time::timeout(Duration::from_secs(1), read_to(&mut follower, &mut last, 2)).await;
    assert!(late.is_err(), "the revoked edge read through {last}");

    origin.cluster.set_authorizer(None);
    let missed = tokio::time::timeout(Duration::from_secs(10), read_to(&mut follower, &mut last, 11)).await;
    missed.expect("the records published while it was revoked");
    assert_eq!(edge.stream.stats().local_resets, 0);

    let mut cfg = StreamNodeConfig::new(vec![]);
    // refresh 2 s, request_timeout 1 s, retry_failed 500 ms and two ticks of 200 ms.
    cfg.downstream_expiry = Duration::from_millis(3900);
    let refused = StreamNode::start(&origin.cluster, cfg).await.err();
    assert!(matches!(refused, Some(ClusterError::Config("downstream_expiry must outlast one lost interest"))));
}

/// A namespace on `Control` is refused, and so is a `max_push_bytes` larger than the frame of a lane in use: `Live`
/// always, `Bulk` once a namespace names it. `Control`'s frame bounds only the interests.
#[tokio::test(flavor = "multi_thread")]
async fn start_refuses_a_namespace_on_control_and_a_push_larger_than_its_lanes_frame() {
    let mut transport = axon_net::Config::new("small", SharedSecret::new(*b"0123456789abcdef0123").unwrap());
    transport.allow_plaintext = true;
    (transport.lanes.live.limits.max_frame, transport.lanes.bulk.limits.max_frame) = (512 << 10, 256 << 10);
    transport.lanes.control.limits.max_frame = 128 << 10;
    let cfg = ClusterConfig::new("127.0.0.1:0".parse().unwrap(), transport, MemoryDiscovery::new());
    let system = ActorSystem::builder().build().unwrap();
    let cluster = Cluster::start(&system, cfg).await.unwrap();
    let start = async |pushes: usize, namespace: &str, lane: Lane| {
        let mut cfg = StreamNodeConfig::new(vec![]).lane(namespace, lane);
        // A batch the hub admits must fit a push.
        (cfg.core.max_push_bytes, cfg.core.hub.max_batch_bytes) = (pushes, 128 << 10);
        StreamNode::start(&cluster, cfg).await
    };
    let frame = "max_push_bytes exceeds the max_frame of a lane in use";
    let refused = start(256 << 10, "md", Lane::Control).await.err();
    assert!(matches!(refused, Some(ClusterError::Config("a namespace's pushes go on Live or Bulk"))), "{refused:?}");
    // A push is a call body: the frame less the 8-byte contract id in front of it.
    let refused = start((512 << 10) - 8 + 1, "md", Lane::Live).await.err();
    assert!(matches!(refused, Some(ClusterError::Config(e)) if e == frame), "Live: {refused:?}");
    let refused = start(300 << 10, "bulk", Lane::Bulk).await.err();
    assert!(matches!(refused, Some(ClusterError::Config(e)) if e == frame), "Bulk: {refused:?}");
    let node = start((256 << 10) - 8, "bulk", Lane::Bulk).await.expect("pushes that fit Live and Bulk");
    drop((node, cluster));
    system.shutdown().await.unwrap();
}

/// Two origins share one role; only one opens the key. When a follower lags past that origin's ring in the same
/// generation, the other origin's `UnknownStream` refusal must not block the local reset: the follower resets and
/// resumes live on the origin that carries the stream.
#[tokio::test(flavor = "multi_thread")]
async fn lagged_follower_resets_when_a_second_origin_does_not_carry_the_stream() {
    let discovery = MemoryDiscovery::new();
    let start_node = async |id: &str, role: &str, max_records: usize| {
        let mut transport = axon_net::Config::new(id, SharedSecret::new(*b"0123456789abcdef0123").unwrap());
        transport.allow_plaintext = true;
        let mut cfg = ClusterConfig::new("127.0.0.1:0".parse().unwrap(), transport, discovery.clone());
        common::short_cluster(&mut cfg);
        cfg.labels = labels(&[("role", role)]);
        let system = ActorSystem::builder().build().unwrap();
        let cluster = Cluster::start(&system, cfg).await.unwrap();
        let upstream = if role == "origin" { vec![] } else { vec![labels(&[("role", "origin")])] };
        let mut cfg = StreamNodeConfig::new(upstream);
        common::short_stream(&mut cfg);
        cfg.core.rings = vec![RingLimits { namespace: key().namespace().into(), max_records, max_bytes: 1 << 20 }];
        let stream = StreamNode::start(&cluster, cfg).await.unwrap();
        Node { stream, cluster, system }
    };

    let origin_a = start_node("origin-a", "origin", 4).await;
    let origin_b = start_node("origin-b", "origin", 4).await;
    let leaf = start_node("leaf", "leaf", 64).await;
    origin_a.stream.open_stream(&key(), 1, DeliveryPolicy::ReplayRequired).await.unwrap();
    let publish = |range: std::ops::RangeInclusive<u64>| {
        for n in range {
            origin_a.stream.publish(&key(), vec![Bytes::copy_from_slice(&n.to_be_bytes())]).unwrap();
        }
    };

    let mut follower = leaf.stream.subscribe(&key(), SubscribeOptions::default()).unwrap();
    eventually("leaf follows origin-a", || async {
        leaf.stream.cursor(&key()).is_some() && leaf.stream.parent_of(&key()).as_deref() == Some("origin-a")
    })
    .await;
    publish(1..=3);
    let mut last = 0;
    tokio::time::timeout(Duration::from_secs(10), read_to(&mut follower, &mut last, 3)).await.expect("initial records");

    // Hold leaf off origin-a until its downstream branch expires, then roll past the 4-record ring.
    origin_a.cluster.set_authorizer(Some(Arc::new(NoStreams("leaf"))));
    eventually("origin-a drops leaf", || async { origin_a.stream.stats().downstream.is_empty() }).await;
    publish(4..=20);
    origin_a.cluster.set_authorizer(None);

    let reset = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match follower.next().await.expect("subscription open") {
                StreamEvent::ResetRequired(reason) => return reason,
                StreamEvent::Batch(batch) => panic!("unexpected batch after gap: {batch:?}"),
                _ => {}
            }
        }
    })
    .await
    .expect("leaf resets after ring rollover with second origin up");
    assert_eq!(reset, ResetReason::HistoryUnavailable);

    // Resubscribe and prove the stream resumes live on origin-a.
    let mut resumed = leaf.stream.subscribe(&key(), SubscribeOptions::default()).unwrap();
    eventually("leaf reattaches to origin-a", || async {
        leaf.stream.parent_of(&key()).as_deref() == Some("origin-a") && leaf.stream.cursor(&key()).is_some()
    })
    .await;
    let mut resume_last = leaf.stream.cursor(&key()).unwrap().sequence;
    publish(21..=25);
    tokio::time::timeout(Duration::from_secs(10), read_to(&mut resumed, &mut resume_last, 25))
        .await
        .expect("resumed records");

    let stats = leaf.stream.stats();
    assert!(stats.local_resets >= 1, "expected local_resets >= 1, got {}", stats.local_resets);
    assert!(
        stats.refusals[Status::HistoryUnavailable as usize] >= 1,
        "expected HistoryUnavailable refusal, got {:?}",
        stats.refusals
    );
    assert!(
        stats.refusals[Status::UnknownStream as usize] >= 1,
        "expected UnknownStream refusal from origin-b, got {:?}",
        stats.refusals
    );
    assert!(origin_b.stream.cursor(&key()).is_none());
}

/// A parent whose stream originates at a node unauthorized to publish the namespace feeds no follower
/// (directly or via a permissive relay). Meanwhile, a relay that has no parent yet (`origin: false`) is
/// not falsely refused and starts feeding as soon as an authorized origin connects.
#[tokio::test(flavor = "multi_thread")]
async fn a_parent_whose_origin_may_not_publish_the_namespace_feeds_no_follower() {
    let discovery = MemoryDiscovery::new();
    let start_with_auth = async |id: &str,
                                 role: &str,
                                 upstream: Vec<std::collections::BTreeMap<String, String>>,
                                 auth: Arc<dyn axon_stream::Authorizer + Send + Sync>| {
        let mut transport = axon_net::Config::new(id, SharedSecret::new(*b"0123456789abcdef0123").unwrap());
        transport.allow_plaintext = true;
        let mut cfg = ClusterConfig::new("127.0.0.1:0".parse().unwrap(), transport, discovery.clone());
        common::short_cluster(&mut cfg);
        cfg.labels = labels(&[("role", role)]);
        let system = ActorSystem::builder().build().unwrap();
        let cluster = Cluster::start(&system, cfg).await.unwrap();
        let mut scfg = StreamNodeConfig::new(upstream);
        common::short_stream(&mut scfg);
        scfg.authorizer = auth;
        let stream = StreamNode::start(&cluster, scfg).await.unwrap();
        Node { stream, cluster, system }
    };

    let events_key = StreamKey::new("events", "feed");
    let rules = Arc::new(
        axon_cluster::Rules::new()
            .allow("origin.example", axon_cluster::Allow::stream("events", [axon_stream::Access::Publish]))
            .allow(
                "relay.example",
                axon_cluster::Allow::stream("events", [axon_stream::Access::Subscribe, axon_stream::Access::Replay]),
            )
            .allow(
                "leaf.example",
                axon_cluster::Allow::stream("events", [axon_stream::Access::Subscribe, axon_stream::Access::Replay]),
            ),
    );

    // 1. Rogue origin opens the stream and publishes; leaf (enforcing `rules`) refuses it Forbidden and reads nothing.
    let rogue = start_with_auth("n1.rogue.example", "origin", vec![], Arc::new(axon_stream::AllowAll)).await;
    rogue.stream.open_stream(&events_key, 1, DeliveryPolicy::ReplayRequired).await.unwrap();
    rogue.stream.publish(&events_key, vec![Bytes::from_static(b"bad-1")]).unwrap();

    // Permissive relay sits between rogue and leaf, forwarding rogue's path (`origin: true`, path `[n1.rogue.example, n1.relay.example]`).
    let _relay = start_with_auth(
        "n1.relay.example",
        "relay",
        vec![labels(&[("role", "origin")])],
        Arc::new(axon_stream::AllowAll),
    )
    .await;
    let leaf = start_with_auth("n1.leaf.example", "leaf", vec![labels(&[("role", "relay")])], rules.clone()).await;

    let mut sub = leaf.stream.subscribe(&events_key, SubscribeOptions::default()).unwrap();
    eventually("leaf refuses relay feeding from unauthorized rogue origin", || async {
        leaf.stream.stats().refusals[Status::Forbidden as usize] >= 1
    })
    .await;
    let unexpected = tokio::time::timeout(Duration::from_millis(300), async {
        loop {
            match sub.next().await {
                Some(StreamEvent::Batch(b)) => return Some(StreamEvent::Batch(b)),
                Some(StreamEvent::Ready { start: Some(c) }) => return Some(StreamEvent::Ready { start: Some(c) }),
                Some(_) => {}
                None => return None,
            }
        }
    })
    .await;
    assert!(unexpected.is_err(), "no record or position from unauthorized origin may reach follower: {unexpected:?}");
    assert!(leaf.stream.cursor(&events_key).is_none());

    // 2. Replace rogue with an authorized origin; relay switches and leaf receives records cleanly.
    drop(rogue.stream);
    drop(rogue.cluster);
    rogue.system.shutdown().await.unwrap();

    let origin = start_with_auth("n1.origin.example", "origin", vec![], rules).await;
    origin.stream.open_stream(&events_key, 2, DeliveryPolicy::ReplayRequired).await.unwrap();
    eventually("leaf follows relay once authorized origin feeds it", || async {
        leaf.stream.cursor(&events_key).is_some()
    })
    .await;
    origin.stream.publish(&events_key, vec![Bytes::from_static(b"good-1")]).unwrap();
    let got = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(StreamEvent::Batch(batch)) = sub.next().await {
                return batch.records()[0].clone();
            }
        }
    })
    .await
    .expect("authorized origin record reaches leaf");
    assert_eq!(&got[..], b"good-1");
}

/// `StreamNode::set_authorizer` revokes a live downstream child immediately without waiting for `downstream_expiry`.
#[tokio::test(flavor = "multi_thread")]
async fn stream_node_set_authorizer_revokes_live_downstream_immediately() {
    let discovery = MemoryDiscovery::new();
    let origin = node("n1.origin.example", "origin", &discovery).await;
    let leaf = node("n1.leaf.example", "leaf", &discovery).await;

    let k = StreamKey::new("events", "live");
    origin.stream.open_stream(&k, 1, DeliveryPolicy::ReplayRequired).await.unwrap();
    let mut sub = leaf.stream.subscribe(&k, SubscribeOptions::default()).unwrap();
    eventually("leaf is positioned", || async { leaf.stream.cursor(&k).is_some() }).await;
    origin.stream.publish(&k, vec![Bytes::from_static(b"first")]).unwrap();
    let first = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(StreamEvent::Batch(batch)) = sub.next().await {
                return batch.records()[0].clone();
            }
        }
    })
    .await
    .expect("first batch delivered");
    assert_eq!(&first[..], b"first");

    // Revoke leaf via StreamNode::set_authorizer (empty Rules denies all remote stream access).
    origin.stream.set_authorizer(Arc::new(axon_cluster::Rules::new()));
    eventually("leaf records Forbidden refusal synchronously", || async {
        leaf.stream.stats().refusals[Status::Forbidden as usize] >= 1
    })
    .await;
    origin.stream.publish(&k, vec![Bytes::from_static(b"blocked")]).unwrap();
    let blocked = tokio::time::timeout(Duration::from_millis(300), async {
        loop {
            match sub.next().await {
                Some(StreamEvent::Batch(b)) => return Some(b),
                None => return None,
                _ => {}
            }
        }
    })
    .await;
    assert!(blocked.is_err(), "revoked leaf must not receive batches published after set_authorizer");

    // Grant access back: leaf reconnects and catches up.
    let allow = axon_cluster::Rules::new().allow(
        "leaf.example",
        axon_cluster::Allow::stream("events", [axon_stream::Access::Subscribe, axon_stream::Access::Replay]),
    );
    origin.stream.set_authorizer(Arc::new(allow));
    let resumed = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(StreamEvent::Batch(batch)) = sub.next().await {
                return batch.records()[0].clone();
            }
        }
    })
    .await
    .expect("leaf resumes after access restored");
    assert_eq!(&resumed[..], b"blocked");
}

#[tokio::test(flavor = "multi_thread")]
async fn stream_node_seeded_open_mux_usage_and_by_key_routing() {
    let discovery = MemoryDiscovery::new();
    let origin_a = node("origin-a", "origin", &discovery).await;
    let origin_b = node("origin-b", "origin", &discovery).await;

    // Build a leaf with ParentRouting::ByKey for namespace "sharded" so each key dials its owner first.
    let mut transport = axon_net::Config::new("leaf-routed", SharedSecret::new(*b"0123456789abcdef0123").unwrap());
    transport.allow_plaintext = true;
    let mut ccfg = ClusterConfig::new("127.0.0.1:0".parse().unwrap(), transport, discovery.clone());
    common::short_cluster(&mut ccfg);
    ccfg.labels = labels(&[("role", "leaf"), ("region", "eu")]);
    let leaf_sys = ActorSystem::builder().build().unwrap();
    let leaf_cluster = Cluster::start(&leaf_sys, ccfg).await.unwrap();
    let mut scfg = StreamNodeConfig::new(vec![labels(&[("role", "origin")])])
        .parent_routing_for("sharded", ParentRouting::ByKey)
        .branch_limits_for("sharded", BranchLimits::BRANCH);
    common::short_stream(&mut scfg);
    let leaf = StreamNode::start(&leaf_cluster, scfg).await.unwrap();

    eventually("leaf sees both origins", || async {
        leaf_cluster.view().members.iter().filter(|m| m.record.label("role") == Some("origin")).count() == 2
    })
    .await;

    // Find one key routed to origin-a and one routed to origin-b by rendezvous("axon.stream", key, origins).
    let view = leaf_cluster.view();
    let origins: Vec<_> = view.members.iter().filter(|m| m.record.label("role") == Some("origin")).collect();
    let mut key_a = None;
    let mut key_b = None;
    for i in 0..256 {
        let candidate = StreamKey::new("sharded", format!("k{i}"));
        let winner = axon_cluster::rendezvous("axon.stream", &candidate.to_string(), &origins).unwrap();
        if winner.record.id == "origin-a" && key_a.is_none() {
            key_a = Some(candidate);
        } else if winner.record.id == "origin-b" && key_b.is_none() {
            key_b = Some(candidate);
        }
        if key_a.is_some() && key_b.is_some() {
            break;
        }
    }
    let (key_a, key_b) = (key_a.expect("key for origin-a"), key_b.expect("key for origin-b"));

    // Open both streams atomically with seeded Compacted state.
    let policy = DeliveryPolicy::Compacted(CompactLimits { max_keys: 16, max_bytes: 1024 });
    origin_a.stream.open_stream_seeded(&key_a, 1, policy, vec![keyed(b"owner", b"a")]).await.unwrap();
    origin_b.stream.open_stream_seeded(&key_b, 1, policy, vec![keyed(b"owner", b"b")]).await.unwrap();

    // Subscribe to both through a single StreamMux (one waker, fair round-robin).
    let (handle, mut mux) = leaf.mux();
    let id_a = handle
        .subscribe(&key_a, SubscribeOptions { start: StartPosition::SnapshotThenLive, ..Default::default() })
        .unwrap();
    let id_b = handle
        .subscribe(&key_b, SubscribeOptions { start: StartPosition::SnapshotThenLive, ..Default::default() })
        .unwrap();
    assert_eq!(handle.len(), 2);

    let mut seen_snap_a = false;
    let mut seen_snap_b = false;
    tokio::time::timeout(Duration::from_secs(10), async {
        while !(seen_snap_a && seen_snap_b) {
            let (k, ev) = mux.next().await.expect("mux open");
            if let StreamEvent::Snapshot(s) = ev {
                if k == key_a {
                    assert_eq!(s.records(), &[keyed(b"owner", b"a")]);
                    seen_snap_a = true;
                } else if k == key_b {
                    assert_eq!(s.records(), &[keyed(b"owner", b"b")]);
                    seen_snap_b = true;
                }
            }
        }
    })
    .await
    .expect("both seeded snapshots arrived through StreamMux");

    // Verify ParentRouting::ByKey routed each key directly to its owner with ZERO UnknownStream refusals!
    assert_eq!(leaf.parent_of(&key_a).as_deref(), Some("origin-a"));
    assert_eq!(leaf.parent_of(&key_b).as_deref(), Some("origin-b"));
    assert_eq!(leaf.stats().refusals[Status::UnknownStream as usize], 0);

    // Verify Subscription::usage reflects queued records before polling and drains cleanly.
    let mut direct_sub = origin_a.stream.subscribe(&key_a, SubscribeOptions::default()).unwrap();
    assert!(matches!(direct_sub.next().await, Some(StreamEvent::Ready { .. })));
    assert!(matches!(direct_sub.next().await, Some(StreamEvent::CaughtUp { .. })));
    origin_a.stream.publish(&key_a, vec![keyed(b"k1", b"val1")]).unwrap();
    let u = direct_sub.usage();
    assert!(u.records >= 1 && u.bytes > 0, "expected non-zero queued usage, got {u:?}");
    assert!(matches!(direct_sub.next().await, Some(StreamEvent::Batch(_))));
    assert_eq!(direct_sub.usage(), QueueUsage::default());
    drop(direct_sub);

    // Test restart_stream_seeded on origin_a.
    origin_a.stream.restart_stream_seeded(&key_a, 2, vec![keyed(b"owner", b"a-v2")]).unwrap();
    let mut sub_v2 = origin_a
        .stream
        .subscribe(&key_a, SubscribeOptions { start: StartPosition::SnapshotThenLive, ..Default::default() })
        .unwrap();
    assert_eq!(sub_v2.next().await, Some(StreamEvent::Ready { start: Some(Cursor { generation: 2, sequence: 0 }) }));
    assert_eq!(
        sub_v2.next().await,
        Some(StreamEvent::Snapshot(Snapshot::new(
            Cursor { generation: 2, sequence: 0 },
            vec![keyed(b"owner", b"a-v2")],
        )))
    );

    // Dynamic unsubscribe and drop cleanup.
    assert!(handle.unsubscribe(id_a));
    assert_eq!(handle.unsubscribe_key(&key_b), 1);
    assert!(handle.is_empty());
    let _ = id_b;
    drop(mux);
    assert_eq!(handle.subscribe(&key_a, SubscribeOptions::default()), Err(StreamError::UnknownSubscription));

    drop((sub_v2, leaf, leaf_cluster));
    leaf_sys.shutdown().await.unwrap();
    drop((origin_a.stream, origin_a.cluster));
    origin_a.system.shutdown().await.unwrap();
    drop((origin_b.stream, origin_b.cluster));
    origin_b.system.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn relay_cache_compacted_follower_continuity_and_disk_compaction_hooks() {
    let discovery = MemoryDiscovery::new();
    let files = Arc::new(axon::files::MemoryFiles::new());

    // Origin with DiskConfig on namespace "state" and small segment_bytes to exercise compaction & pruning.
    let mut origin_transport =
        axon_net::Config::new("origin-cap4", SharedSecret::new(*b"0123456789abcdef0123").unwrap());
    origin_transport.allow_plaintext = true;
    let mut origin_ccfg = ClusterConfig::new("127.0.0.1:0".parse().unwrap(), origin_transport, discovery.clone());
    common::short_cluster(&mut origin_ccfg);
    origin_ccfg.labels = labels(&[("role", "origin"), ("region", "eu")]);
    let origin_sys = ActorSystem::builder().build().unwrap();
    let origin_cluster = Cluster::start(&origin_sys, origin_ccfg).await.unwrap();
    let mut disk_cfg = DiskConfig::new(
        files.clone(),
        vec![Retention {
            namespace: "state".into(),
            max_bytes: 1 << 20,
            // Long initial retention so segments stay until we tighten it dynamically.
            max_age: Duration::from_secs(3600),
        }],
    );
    disk_cfg.segment_bytes = 96;
    let mut origin_scfg = StreamNodeConfig::new(vec![]);
    common::short_stream(&mut origin_scfg);
    origin_scfg.disk = Some(disk_cfg);
    let origin = StreamNode::start(&origin_cluster, origin_scfg).await.unwrap();

    // Relay with local compacted state caching enabled for "state".
    let limits = CompactLimits { max_keys: 64, max_bytes: 8192 };
    let mut relay_transport = axon_net::Config::new("relay-cap4", SharedSecret::new(*b"0123456789abcdef0123").unwrap());
    relay_transport.allow_plaintext = true;
    let mut relay_ccfg = ClusterConfig::new("127.0.0.1:0".parse().unwrap(), relay_transport, discovery.clone());
    common::short_cluster(&mut relay_ccfg);
    relay_ccfg.labels = labels(&[("role", "relay"), ("region", "eu")]);
    let relay_sys = ActorSystem::builder().build().unwrap();
    let relay_cluster = Cluster::start(&relay_sys, relay_ccfg).await.unwrap();
    let mut relay_scfg = StreamNodeConfig::new(vec![labels(&[("role", "origin")])]).cache_compacted("state", limits);
    common::short_stream(&mut relay_scfg);
    let relay = StreamNode::start(&relay_cluster, relay_scfg).await.unwrap();

    eventually("relay sees origin", || async { relay_cluster.view().get("origin-cap4").is_some() }).await;

    let key = StreamKey::new("state", "cfg");
    origin.open_stream(&key, 1, DeliveryPolicy::Compacted(limits)).await.unwrap();
    for i in 1u8..=6 {
        let val = format!("value-{i:04}");
        let at = origin.publish(&key, vec![keyed(b"alpha", val.as_bytes()), keyed(b"beta", b"keep")]).unwrap();
        origin.wait_cursor(&key, at).await.unwrap();
    }

    // 1. Inspect disk_info, compact_disk, tighten retention dynamically, and prune immediately.
    let info_before = origin.disk_info(&key).expect("durable stream info");
    assert_eq!(info_before.generation, 1);
    assert_eq!(info_before.last_sequence, 12);
    assert!(info_before.segments >= 2, "expected multiple segments before compaction: {info_before:?}");

    assert!(origin.compact_disk(&key).unwrap(), "compact_disk should roll a checkpoint segment");
    assert!(!origin.compact_disk(&key).unwrap(), "second compact_disk with no new publishes is a no-op");
    assert!(origin.set_disk_retention(Retention {
        namespace: "state".into(),
        max_bytes: 1,
        // Keep retention tight by bytes so only the newest checkpoint segment remains.
        max_age: Duration::from_secs(3600),
    }));
    let _ = origin.prune_disk();
    eventually("pruning reclaims old segments down to compacted checkpoint", || async {
        origin.disk_info(&key).is_some_and(|i| i.segments == 1 && i.first_sequence == 13)
    })
    .await;

    // 2. Relay warms its local compacted state cache on the first SnapshotThenLive and serves subsequent
    // SnapshotThenLive subscribers locally with zero additional upstream snapshot requests.
    let mut first_sub = relay
        .subscribe(&key, SubscribeOptions { start: StartPosition::SnapshotThenLive, ..Default::default() })
        .unwrap();
    let snap1 = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(StreamEvent::Snapshot(s)) = first_sub.next().await {
                return s;
            }
        }
    })
    .await
    .expect("first SnapshotThenLive arrives through relay");
    assert_eq!(snap1.through(), Cursor { generation: 1, sequence: 12 });
    assert_eq!(snap1.records(), &[keyed(b"alpha", b"value-0006"), keyed(b"beta", b"keep")]);

    let mut second_sub = relay
        .subscribe(&key, SubscribeOptions { start: StartPosition::SnapshotThenLive, ..Default::default() })
        .unwrap();
    let ready2 = second_sub.next().await;
    let snap2 = second_sub.next().await;
    assert_eq!(ready2, Some(StreamEvent::Ready { start: Some(Cursor { generation: 1, sequence: 12 }) }));
    assert_eq!(snap2, Some(StreamEvent::Snapshot(snap1)));
    drop((first_sub, second_sub));

    // 3. Follower with FollowForever { on_reset: SnapshotThenLive } auto-recovers across generation restart
    // and halts cleanly on authorization revocation.
    let mut follower = origin
        .follow(
            &key,
            SubscribeOptions { start: StartPosition::SnapshotThenLive, ..Default::default() },
            FollowMode::FollowForever { on_reset: OnReset::SnapshotThenLive },
        )
        .unwrap();
    assert!(matches!(follower.next().await, Some(StreamEvent::Ready { .. })));
    assert!(matches!(follower.next().await, Some(StreamEvent::Snapshot(_))));
    assert!(matches!(follower.next().await, Some(StreamEvent::CaughtUp { .. })));
    assert_eq!(follower.cursor(), Some(Cursor { generation: 1, sequence: 12 }));

    origin.restart_stream(&key, 2).unwrap();
    let at_g2 = origin.publish(&key, vec![keyed(b"alpha", b"gen2")]).unwrap();
    origin.wait_cursor(&key, at_g2).await.unwrap();

    // Follower notifies ResetRequired then automatically re-subscribes with SnapshotThenLive on generation 2.
    assert_eq!(follower.next().await, Some(StreamEvent::ResetRequired(ResetReason::GenerationChanged)));
    assert_eq!(follower.resets(), 1);
    assert_eq!(follower.resubscribes(), 1);
    let recovered = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match follower.next().await {
                Some(StreamEvent::Snapshot(s)) if s.through().generation == 2 => return s,
                Some(StreamEvent::Batch(b)) if b.generation() == 2 => {
                    return Snapshot::new(b.cursor(), b.records().to_vec());
                }
                Some(_) => continue,
                None => panic!("follower ended unexpectedly"),
            }
        }
    })
    .await
    .expect("follower recovers on generation 2");
    assert_eq!(recovered.through().generation, 2);

    // Revoking access halts FollowForever cleanly.
    struct DenyAll;
    impl Authorizer for DenyAll {
        fn authorize(&self, _: &PeerId, _: &StreamKey, _: Access) -> bool {
            false
        }
    }
    origin.set_authorizer(Arc::new(DenyAll));
    let terminal = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match follower.next().await {
                Some(StreamEvent::End(reason)) => return reason,
                Some(_) => continue,
                None => panic!("expected End(Revoked)"),
            }
        }
    })
    .await
    .expect("revoked follower halts");
    assert_eq!(terminal, EndReason::Revoked);
    assert_eq!(follower.next().await, None);

    drop((follower, relay, relay_cluster));
    relay_sys.shutdown().await.unwrap();
    drop((origin, origin_cluster));
    origin_sys.shutdown().await.unwrap();

    // 4. Reopen from the compacted disk files and verify full state survived checkpoint + prune.
    let mut reopen_transport =
        axon_net::Config::new("origin-cap4-reopen", SharedSecret::new(*b"0123456789abcdef0123").unwrap());
    reopen_transport.allow_plaintext = true;
    let mut reopen_ccfg = ClusterConfig::new("127.0.0.1:0".parse().unwrap(), reopen_transport, discovery);
    common::short_cluster(&mut reopen_ccfg);
    let reopen_sys = ActorSystem::builder().build().unwrap();
    let reopen_cluster = Cluster::start(&reopen_sys, reopen_ccfg).await.unwrap();
    let mut reopen_scfg = StreamNodeConfig::new(vec![]);
    common::short_stream(&mut reopen_scfg);
    reopen_scfg.disk = Some(DiskConfig::new(
        files,
        vec![Retention {
            namespace: "state".into(),
            max_bytes: 1 << 20,
            // Standard retention on reopen.
            max_age: Duration::from_secs(3600),
        }],
    ));
    let reopened = StreamNode::start(&reopen_cluster, reopen_scfg).await.unwrap();
    assert_eq!(reopened.stored(&key), Some(Cursor { generation: 2, sequence: 1 }));
    reopened.open_stream(&key, 2, DeliveryPolicy::Compacted(limits)).await.unwrap();
    let mut check_sub = reopened
        .subscribe(&key, SubscribeOptions { start: StartPosition::SnapshotThenLive, ..Default::default() })
        .unwrap();
    assert_eq!(check_sub.next().await, Some(StreamEvent::Ready { start: Some(Cursor { generation: 2, sequence: 1 }) }));
    assert_eq!(
        check_sub.next().await,
        Some(StreamEvent::Snapshot(Snapshot::new(
            Cursor { generation: 2, sequence: 1 },
            vec![keyed(b"alpha", b"gen2")],
        )))
    );
    drop((check_sub, reopened, reopen_cluster));
    reopen_sys.shutdown().await.unwrap();
}
