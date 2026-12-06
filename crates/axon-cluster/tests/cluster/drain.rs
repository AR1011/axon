use std::sync::Mutex;
use std::sync::atomic::AtomicU64;

use super::*;

#[tokio::test]
async fn begin_drain_announces_draining_refuses_new_spawns_and_keeps_existing_endpoints_live() {
    let discovery = MemoryDiscovery::new();
    let a = node("a", &discovery).await;
    let b = node("b", &discovery).await;
    a.cluster.kind::<CounterApi>("counter").register(|_, _| Ok(Counter { total: 0, tag: "a".into() })).await.unwrap();
    let actor = a.system.spawn(Counter { total: 41, tag: "a".into() }).start().unwrap();
    let remote = a.cluster.publish::<CounterApi>(&actor, "svc").unwrap();
    let mut lifecycle = b.cluster.nodes(&Placement::default()).lifecycle_changes();
    eventually("b sees both nodes", || async { b.cluster.view().members.len() == 2 }).await;

    // Drain initial Joined events.
    let mut seen = Vec::new();
    for _ in 0..2 {
        seen.push(lifecycle.next().await.unwrap());
    }
    assert!(seen.contains(&NodeLifecycle::Joined("a".into())));
    assert!(seen.contains(&NodeLifecycle::Joined("b".into())));

    // Resolve from `b` before `a` begins draining.
    let from_b = b.cluster.resolve_on::<CounterApi>("a", "svc").await.unwrap();
    let waiting = tokio::spawn({
        let cluster = a.cluster.clone();
        async move {
            cluster.wait_draining().await;
        }
    });

    a.cluster.begin_drain("rolling upgrade").await.unwrap();
    // Idempotent second call succeeds cleanly.
    a.cluster.begin_drain("rolling upgrade").await.unwrap();
    waiting.await.unwrap();

    assert!(a.cluster.is_draining());
    assert_eq!(a.cluster.drain_reason().as_deref(), Some("rolling upgrade"));
    assert!(a.cluster.stats().draining);
    assert!(a.cluster.record().draining());

    // `b` observes `NodeLifecycle::Draining("a")` distinct from `Left`.
    let mut got_draining = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        if let Ok(Some(ev)) = tokio::time::timeout(Duration::from_millis(200), lifecycle.next()).await
            && ev == NodeLifecycle::Draining("a".into())
        {
            got_draining = true;
            break;
        }
    }
    assert!(got_draining, "expected NodeLifecycle::Draining(a)");
    assert_eq!(b.cluster.nodes(&Placement::default()).draining_ids(), vec![Arc::<str>::from("a")]);
    assert_eq!(b.cluster.nodes(&Placement::default()).ids(), vec![Arc::<str>::from("b")]);

    // Existing endpoint remains live for in-flight requests while draining.
    from_b.send(Op::Add(1)).await.unwrap();
    let total = u64::from_be_bytes(from_b.request(Op::Get).await.unwrap().as_ref().try_into().unwrap());
    assert_eq!(total, 42);
    // New remote spawn on draining node is refused with `Leaving`.
    let err = b.cluster.spawn_on::<CounterApi>("a", "counter", Bytes::new()).await.unwrap_err();
    assert!(matches!(err, ClusterError::Spawn(SpawnRefusal::Leaving, _)), "got {err:?}");

    let status = a.cluster.wait_drained(Duration::from_secs(2)).await;
    assert!(status.is_drained(), "expected drained status, got {status:?}");
    a.cluster.unpublish(&remote);

    a.system.shutdown().await.unwrap();
    let mut got_left = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        if let Ok(Some(ev)) = tokio::time::timeout(Duration::from_millis(200), lifecycle.next()).await
            && ev == NodeLifecycle::Left("a".into())
        {
            got_left = true;
            break;
        }
    }
    assert!(got_left, "expected NodeLifecycle::Left(a) after shutdown");
    b.system.shutdown().await.unwrap();
}

#[tokio::test]
async fn begin_drain_releases_standalone_leases_and_blocks_new_acquires() {
    let discovery = MemoryDiscovery::new();
    let leases = MemoryLeases::new();
    let a = node_with("a", discovery.clone(), |cfg| {
        cfg.ownership = Some(Arc::new(leases.authority()));
    })
    .await;
    let b = node_with("b", discovery.clone(), |cfg| {
        cfg.ownership = Some(Arc::new(leases.authority()));
    })
    .await;

    let guard = a.cluster.leases().unwrap().acquire("coord/primary").await.unwrap();
    let first_epoch = guard.epoch();
    assert!(guard.is_valid());
    assert_eq!(a.cluster.drain_status().standalone_leases, 1);

    a.cluster.begin_drain("maintenance").await.unwrap();
    assert!(!guard.is_valid());
    assert!(!guard.fence().is_open());
    assert_eq!(a.cluster.drain_status().standalone_leases, 0);

    // Draining node refuses new standalone lease acquisitions.
    let refused = a.cluster.leases().unwrap().acquire("coord/other").await;
    assert!(refused.is_err());

    // Peer can immediately take over the released lease with a strictly higher epoch.
    let taken = b.cluster.leases().unwrap().acquire("coord/primary").await.unwrap();
    assert!(taken.epoch() > first_epoch);
    taken.release().await.unwrap();

    drop(guard);
    a.system.shutdown().await.unwrap();
    b.system.shutdown().await.unwrap();
}

#[tokio::test]
async fn begin_drain_hands_off_leased_keyed_actors_and_waits_until_drained() {
    let discovery = MemoryDiscovery::new();
    let leases = MemoryLeases::new();
    let a = node_with("a", discovery.clone(), |cfg| {
        cfg.ownership = Some(Arc::new(leases.authority()));
    })
    .await;
    let b = node_with("b", discovery.clone(), |cfg| {
        cfg.ownership = Some(Arc::new(leases.authority()));
    })
    .await;
    for (n, tag) in [(&a, "a"), (&b, "b")] {
        let tag = tag.to_owned();
        n.cluster
            .kind::<CounterApi>("acct")
            .register(move |_, _| Ok(Counter { total: 0, tag: tag.clone() }))
            .await
            .unwrap();
    }
    let placement = Placement::default();
    eventually("both nodes advertise acct", || async {
        placement.candidates(&a.cluster.view(), "acct").len() == 2
            && placement.candidates(&b.cluster.view(), "acct").len() == 2
    })
    .await;

    let key = (0..200)
        .map(|i| format!("k-{i}"))
        .find(|k| a.cluster.owner("acct", k, &placement).as_deref() == Some("a"))
        .unwrap();
    let first = a.cluster.get_or_spawn::<CounterApi>("acct", &key, Bytes::new(), &placement).await.unwrap();
    assert_eq!(first.node(), "a");
    let first_epoch = first.epoch().unwrap();
    assert_eq!(a.cluster.hosted(10).total, 1);

    a.cluster.begin_drain("upgrade").await.unwrap();
    let status = a.cluster.wait_drained(Duration::from_secs(5)).await;
    assert!(status.is_drained(), "expected full drain, got {status:?}");
    assert_eq!(a.cluster.hosted(10).total, 0);

    eventually("key handed off to b", || async { b.cluster.hosted(10).total == 1 }).await;
    let second = b.cluster.get_or_spawn::<CounterApi>("acct", &key, Bytes::new(), &placement).await.unwrap();
    assert_eq!(second.node(), "b");
    assert!(second.epoch().unwrap() > first_epoch);

    a.system.shutdown().await.unwrap();
    b.system.shutdown().await.unwrap();
}

#[tokio::test]
async fn sticky_kind_does_not_rebalance_on_join_but_migrates_on_drain() {
    let discovery = MemoryDiscovery::new();
    let a = node_with("a", discovery.clone(), |cfg| {
        // Shorten rebalance_settle to prove sticky kinds remain unmoved across multiple settle intervals.
        cfg.rebalance_settle = Duration::from_millis(50);
    })
    .await;
    a.cluster
        .kind::<CounterApi>("sticky")
        .sticky()
        .register(|_, _| Ok(Counter { total: 0, tag: "a".into() }))
        .await
        .unwrap();

    let placement = Placement::default();
    for i in 0..10 {
        let r =
            a.cluster.get_or_spawn::<CounterApi>("sticky", &format!("s-{i}"), Bytes::new(), &placement).await.unwrap();
        assert_eq!(r.node(), "a");
    }
    assert_eq!(a.cluster.hosted(20).total, 10);

    // Join node `b` with the same sticky kind.
    let b = node_with("b", discovery.clone(), |cfg| {
        // Match node `a`'s shortened rebalance_settle for deterministic test duration.
        cfg.rebalance_settle = Duration::from_millis(50);
    })
    .await;
    b.cluster
        .kind::<CounterApi>("sticky")
        .sticky()
        .register(|_, _| Ok(Counter { total: 0, tag: "b".into() }))
        .await
        .unwrap();
    eventually("both nodes advertise sticky", || async {
        placement.candidates(&a.cluster.view(), "sticky").len() == 2
            && placement.candidates(&b.cluster.view(), "sticky").len() == 2
    })
    .await;
    tokio::time::sleep(Duration::from_millis(250)).await;

    // Sticky keys stay on `a` across `b`'s join.
    assert_eq!(a.cluster.hosted(20).total, 10);
    assert_eq!(b.cluster.hosted(20).total, 0);
    assert_eq!(a.cluster.stats().handoffs, 0);

    // Cooperative drain migrates all sticky keys to `b`.
    a.cluster.begin_drain("deploy").await.unwrap();
    let status = a.cluster.wait_drained(Duration::from_secs(5)).await;
    assert!(status.is_drained(), "expected sticky keys drained, got {status:?}");
    eventually("all sticky keys migrated to b", || async { b.cluster.hosted(20).total == 10 }).await;

    a.system.shutdown().await.unwrap();
    b.system.shutdown().await.unwrap();
}

struct TracingActor {
    node: &'static str,
    log: Arc<Mutex<Vec<String>>>,
}

impl Actor for TracingActor {
    type Message = Msg;
    type Error = ();

    fn on_start(&mut self, _: &mut Context<'_, Self>) -> Result<(), ()> {
        self.log.lock().unwrap().push(format!("start:{}", self.node));
        Ok(())
    }

    fn on_message(&mut self, msg: Msg, _: &mut Context<'_, Self>) -> Result<(), ()> {
        if let Msg::Tag(Some(reply)) = msg {
            let _ = reply.send(Bytes::from_static(self.node.as_bytes()));
        }
        Ok(())
    }

    fn on_stop(&mut self, _: &StopReason) {
        self.log.lock().unwrap().push(format!("stop:{}", self.node));
    }
}

#[tokio::test]
async fn warm_before_cutover_refused_for_leased_kind_and_warms_before_stopping_unleased() {
    let discovery = MemoryDiscovery::new();
    let leases = MemoryLeases::new();
    let leased_node = node_with("leased", discovery.clone(), |cfg| {
        cfg.ownership = Some(Arc::new(leases.authority()));
    })
    .await;
    let rejected = leased_node
        .cluster
        .kind::<CounterApi>("bad")
        .handoff(HandoffMode::WarmBeforeCutover)
        .register(|_, _| Ok(Counter { total: 0, tag: "x".into() }))
        .await;
    assert!(matches!(rejected, Err(ClusterError::Config(_))), "expected Config error, got {rejected:?}");
    leased_node.system.shutdown().await.unwrap();

    // Unleased make-before-break migration: replacement starts on `b` strictly before `a` stops.
    let disc2 = MemoryDiscovery::new();
    let log = Arc::new(Mutex::new(Vec::<String>::new()));
    let a = node_with("a", disc2.clone(), |cfg| {
        // Shorten rebalance_settle so the warm handoff runs quickly once `b` joins.
        cfg.rebalance_settle = Duration::from_millis(40);
    })
    .await;
    let log_a = log.clone();
    a.cluster
        .kind::<CounterApi>("warm")
        .unleased()
        .handoff(HandoffMode::WarmBeforeCutover)
        .register(move |_, _| Ok(TracingActor { node: "a", log: log_a.clone() }))
        .await
        .unwrap();

    let placement = Placement::default();
    // Pick a key that rendezvous places on `b` once both `a` and `b` are present.
    let key = (0..200)
        .map(|i| format!("w-{i}"))
        .find(|k| {
            let m_a = a.cluster.record();
            let mut m_b = m_a.clone();
            m_b.id = "b".into();
            let members = [Member { record: m_a, reachable: true }, Member { record: m_b, reachable: true }];
            let refs: Vec<&Member> = members.iter().collect();
            rendezvous("warm", k, &refs).is_some_and(|m| m.record.id == "b")
        })
        .unwrap();

    let r = a.cluster.get_or_spawn::<CounterApi>("warm", &key, Bytes::new(), &placement).await.unwrap();
    assert_eq!(r.node(), "a");

    let b = node_with("b", disc2.clone(), |cfg| {
        // Match `a`'s rebalance_settle.
        cfg.rebalance_settle = Duration::from_millis(40);
    })
    .await;
    let log_b = log.clone();
    b.cluster
        .kind::<CounterApi>("warm")
        .unleased()
        .handoff(HandoffMode::WarmBeforeCutover)
        .register(move |_, _| Ok(TracingActor { node: "b", log: log_b.clone() }))
        .await
        .unwrap();

    eventually("warm handoff moved key to b", || async {
        a.cluster.hosted(10).total == 0 && b.cluster.hosted(10).total == 1
    })
    .await;
    let events = log.lock().unwrap().clone();
    let start_b = events.iter().position(|e| e == "start:b").expect("start:b recorded");
    let stop_a = events.iter().position(|e| e == "stop:a").expect("stop:a recorded");
    assert!(start_b < stop_a, "expected make-before-break (start:b before stop:a), log={events:?}");

    a.system.shutdown().await.unwrap();
    b.system.shutdown().await.unwrap();
}

#[tokio::test]
async fn service_ref_ranks_replicas_fails_over_and_skips_draining_nodes() {
    let discovery = MemoryDiscovery::new();
    let a = node("a", &discovery).await;
    let b = node("b", &discovery).await;
    let c = node("c", &discovery).await;

    let actor_a = a.system.spawn(Counter { total: 0, tag: "a".into() }).start().unwrap();
    let actor_b = b.system.spawn(Counter { total: 0, tag: "b".into() }).start().unwrap();
    a.cluster.publish::<CounterApi>(&actor_a, "api").unwrap();
    b.cluster.publish::<CounterApi>(&actor_b, "api").unwrap();

    eventually("c sees all three nodes", || async { c.cluster.view().members.len() == 3 }).await;

    // `NamedRef` rejects >1 replica with `Ambiguous`, whereas `ServiceRef` routes cleanly even when `c` does not publish "api".
    let named_err = c.cluster.named::<CounterApi>("api").request(Op::Tag).await.unwrap_err();
    assert!(matches!(named_err, ClusterError::Ambiguous(2)), "got {named_err:?}");

    let svc = c.cluster.service::<CounterApi>("api", &Placement::default().strategy(Strategy::Spread));
    let mut tags = HashSet::new();
    for _ in 0..12 {
        let tag = String::from_utf8(svc.request(Op::Tag).await.unwrap().to_vec()).unwrap();
        tags.insert(tag);
    }
    assert_eq!(tags, HashSet::from(["a".to_owned(), "b".to_owned()]));

    // Keyed rendezvous ranking is deterministic across repeated calls.
    let first = svc.request_for("acct-42", Op::Tag).await.unwrap();
    for _ in 0..5 {
        assert_eq!(svc.request_for("acct-42", Op::Tag).await.unwrap(), first);
    }

    // Draining node `a` is immediately skipped by `ServiceRef`.
    a.cluster.begin_drain("rolling restart").await.unwrap();
    eventually("c observes a draining", || async { c.cluster.view().get("a").is_some_and(|m| m.record.draining()) })
        .await;
    assert!(!svc.candidates().iter().any(|n| &**n == "a"));
    for _ in 0..10 {
        let tag = svc.request(Op::Tag).await.unwrap();
        assert_eq!(tag, Bytes::from_static(b"b"));
    }

    // Default `resend_on_lost_reply(false)` does NOT resend on `Timeout` (`Op::Hold`).
    let err = svc.request_within(Op::Hold, Duration::from_millis(80)).await.unwrap_err();
    assert!(matches!(err, ClusterError::Call(CallError::Timeout)), "got {err:?}");

    a.system.shutdown().await.unwrap();
    b.system.shutdown().await.unwrap();
    c.system.shutdown().await.unwrap();
}

#[tokio::test]
async fn custom_load_reporter_and_nearest_strategy_place_spawns_and_preserve_unrelated_routes() {
    let discovery = MemoryDiscovery::new();
    let load_a = Arc::new(AtomicU64::new(500));
    let load_b = Arc::new(AtomicU64::new(2));

    let la = load_a.clone();
    let a = node_with("a", discovery.clone(), move |cfg| {
        cfg.load_reporter = Some(Arc::new(move || la.load(SeqCst)));
    })
    .await;
    let lb = load_b.clone();
    let b = node_with("b", discovery.clone(), move |cfg| {
        cfg.load_reporter = Some(Arc::new(move || lb.load(SeqCst)));
    })
    .await;
    for (n, tag) in [(&a, "a"), (&b, "b")] {
        let tag = tag.to_owned();
        n.cluster
            .kind::<CounterApi>("worker")
            .register(move |_, _| Ok(Counter { total: 0, tag: tag.clone() }))
            .await
            .unwrap();
    }
    let actor_b = b.system.spawn(Counter { total: 0, tag: "b".into() }).start().unwrap();
    b.cluster.publish::<CounterApi>(&actor_b, "svc").unwrap();
    let least = Placement::default().strategy(Strategy::LeastLoaded);
    eventually("both nodes advertise worker", || async {
        least.candidates(&a.cluster.view(), "worker").len() == 2
            && least.candidates(&b.cluster.view(), "worker").len() == 2
    })
    .await;

    // `Strategy::LeastLoaded` uses custom `load_reporter` values (2 < 500 -> always `b`).
    for _ in 0..4 {
        let r = a.cluster.spawn::<CounterApi>("worker", Bytes::new(), &least).await.unwrap();
        assert_eq!(r.node(), "b");
    }

    // `Strategy::Nearest` picks an eligible node cleanly.
    let nearest = Placement::default().strategy(Strategy::Nearest { slack: Duration::from_millis(50) });
    let r = a.cluster.spawn::<CounterApi>("worker", Bytes::new(), &nearest).await.unwrap();
    assert!(r.node() == "a" || r.node() == "b");

    // Populate route cache on `a` for `b`'s `"svc"`.
    let _ = a.cluster.resolve_on::<CounterApi>("b", "svc").await.unwrap();
    let _ = a.cluster.resolve_on::<CounterApi>("b", "svc").await.unwrap();
    let hits_before = a.cluster.stats().route_hits;
    assert!(hits_before >= 1);

    // Joining an unrelated observer node `c` does NOT flush cached routes to `b`.
    let c = node("c", &discovery).await;
    eventually("a sees observer c", || async { a.cluster.view().members.len() == 3 }).await;
    let _ = a.cluster.resolve_on::<CounterApi>("b", "svc").await.unwrap();
    assert!(a.cluster.stats().route_hits > hits_before, "unrelated node join flushed cached routes to healthy peer b");

    a.system.shutdown().await.unwrap();
    b.system.shutdown().await.unwrap();
    c.system.shutdown().await.unwrap();
}

#[tokio::test]
async fn seed_server_attach_warming_and_graceful_shutdown_frees_port() {
    let system = ActorSystem::builder().build().unwrap();
    let seed =
        SeedServer::bind(SeedServerConfig::new("127.0.0.1:0".parse().unwrap(), &transport("seed"))).await.unwrap();
    let addr = seed.local_addr();
    assert!(seed.warming(), "fresh seed server should report warming during warm_up");
    seed.attach(&system).unwrap();

    // Dropping the handle after `attach` keeps the seed running until `system.shutdown()`.
    drop(seed);
    assert!(
        tokio::net::TcpListener::bind(addr).await.is_err(),
        "attached seed server should stay bound after handle drop"
    );

    system.shutdown().await.unwrap();
    // Port is cleanly released by the SystemExtension shutdown.
    let rebound = tokio::net::TcpListener::bind(addr).await;
    assert!(rebound.is_ok(), "seed server port should be free after system shutdown");
}

#[tokio::test]
async fn rendezvous_top_k_preserves_affinity_and_distributes_across_top_k_replicas() {
    let discovery = MemoryDiscovery::new();
    let a = node("a", &discovery).await;
    let b = node("b", &discovery).await;
    let c = node("c", &discovery).await;
    let d = node("d", &discovery).await;

    for (n, tag) in [(&a, "a"), (&b, "b"), (&c, "c"), (&d, "d")] {
        let actor = n.system.spawn(Counter { total: 0, tag: tag.into() }).start().unwrap();
        n.cluster.publish::<CounterApi>(&actor, "api").unwrap();
        let kind_tag = tag.to_owned();
        n.cluster
            .kind::<CounterApi>("worker")
            .register(move |_, _| Ok(Counter { total: 0, tag: kind_tag.clone() }))
            .await
            .unwrap();
    }

    let top2 = Placement::default().strategy(Strategy::RendezvousTopK { k: 2 });
    eventually("a sees all 4 replicas", || async {
        a.cluster.view().members.len() == 4 && top2.candidates(&a.cluster.view(), "worker").len() == 4
    })
    .await;

    // ServiceRef with RendezvousTopK { k: 2 } keeps affinity to the top 2 ranked nodes for a key
    // while spreading requests between those 2 and retaining the full ranked failover tail.
    let svc = a.cluster.service::<CounterApi>("api", &top2);
    let first_order = svc.candidates_for("shard-7");
    assert_eq!(first_order.len(), 4);
    let top_two: std::collections::BTreeSet<String> = first_order[..2].iter().map(|s| s.to_string()).collect();
    let mut seen_tags = std::collections::BTreeSet::new();
    for _ in 0..8 {
        let ans = svc.request_for("shard-7", Op::Tag).await.unwrap();
        seen_tags.insert(String::from_utf8(ans.to_vec()).unwrap());
    }
    assert_eq!(seen_tags, top_two, "RendezvousTopK {{ k: 2 }} should distribute strictly across top 2 replicas");

    // Non-keyed spawn with RendezvousTopK { k: 2 } also stays within the top 2 affinity hosts for caller `a`.
    let mut spawned_nodes = std::collections::BTreeSet::new();
    for _ in 0..6 {
        let r = a.cluster.spawn::<CounterApi>("worker", Bytes::new(), &top2).await.unwrap();
        spawned_nodes.insert(r.node().to_owned());
    }
    assert_eq!(
        spawned_nodes.len(),
        2,
        "expected spawns distributed across exactly 2 affinity nodes: {spawned_nodes:?}"
    );

    for n in [a, b, c, d] {
        n.system.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn discovery_status_and_view_max_age_enforce_startup_freshness() {
    // 1. SeedDiscovery reports Frozen -> Live transitions via Discovery::status and Cluster::discovery_status.
    let mut seed_cfg = SeedServerConfig::new("127.0.0.1:0".parse().unwrap(), &transport("seed-1"));
    seed_cfg.timings = SeedTimings {
        // Keep test quick while staying within SeedTimings validation (>= 3s warm_up).
        idle: Duration::from_secs(3),
        idle_hold: Duration::from_secs(3),
        closed_grace: Duration::from_secs(1),
        warm_up: Duration::from_secs(3),
    };
    let seed = SeedServer::bind(seed_cfg).await.unwrap();
    let seed_addr = seed.local_addr();

    let member_transport = transport("member-1");
    let mut client_cfg = SeedConfig::new([seed_addr.to_string()], &member_transport);
    client_cfg.timings = SeedTimings {
        // Match the seed server timings above.
        idle: Duration::from_secs(3),
        idle_hold: Duration::from_secs(3),
        closed_grace: Duration::from_secs(1),
        warm_up: Duration::from_secs(3),
    };
    let seed_disc = SeedDiscovery::start(client_cfg).await.unwrap();
    assert_ne!(seed_disc.status(), DiscoveryStatus::Live, "starts non-live while seed warms up");
    let sys = ActorSystem::builder().build().unwrap();
    let mut ccfg = ClusterConfig::new("127.0.0.1:0".parse().unwrap(), member_transport, seed_disc.clone());
    // Fast poll and short heartbeat grace to fit the 1s drops_after of the shortened SeedTimings above.
    ccfg.poll_interval = Duration::from_millis(50);
    ccfg.heartbeat_interval = Duration::from_millis(100);
    ccfg.heartbeat_grace = Duration::from_millis(400);
    let cluster = Cluster::start(&sys, ccfg).await.unwrap();
    eventually("seed discovery becomes live after warm_up", || async {
        cluster.discovery_status() == DiscoveryStatus::Live
    })
    .await;
    assert_eq!(seed_disc.status(), DiscoveryStatus::Live);

    // Closing the seed detaches the member and flips discovery_status to Frozen.
    seed.close();
    eventually("discovery status becomes frozen when seed closes", || async {
        cluster.discovery_status() == DiscoveryStatus::Frozen
    })
    .await;
    sys.shutdown().await.unwrap();

    // 2. ClusterConfig::view_max_age accepts fresh cached views and rejects expired ones.
    use axon::files::Files;
    let files = Arc::new(axon::files::MemoryFiles::new());
    let live_disc = MemoryDiscovery::new();
    let peer = node("peer-x", &live_disc).await;
    let writer = node_with("writer-y", live_disc.clone(), {
        let files = files.clone();
        move |cfg| {
            cfg.view_store = Some(files);
        }
    })
    .await;
    eventually("writer persists view containing peer-x", || async {
        writer.cluster.view().get("peer-x").is_some() && files.read("view").await.is_ok()
    })
    .await;
    writer.system.shutdown().await.unwrap();

    // Start against a failing discovery provider with generous view_max_age -> cached peer-x is loaded.
    struct FailingDiscovery;
    impl Discovery for FailingDiscovery {
        fn snapshot(&self) -> BoxFuture<'_, Result<Snapshot, DiscoveryError>> {
            Box::pin(std::future::ready(Err(DiscoveryError::Unavailable("down".into()))))
        }

        fn register(&self, _: &NodeRecord) -> BoxFuture<'_, Result<(), DiscoveryError>> {
            Box::pin(std::future::ready(Ok(())))
        }
    }
    let fresh_sys = ActorSystem::builder().build().unwrap();
    let mut fresh_cfg = ClusterConfig::new("127.0.0.1:0".parse().unwrap(), transport("writer-y"), FailingDiscovery);
    fresh_cfg.view_store = Some(files.clone());
    // Generous age bound keeps the just-written cached view valid.
    fresh_cfg.view_max_age = Some(Duration::from_secs(60));
    let fresh_cluster = Cluster::start(&fresh_sys, fresh_cfg).await.unwrap();
    assert!(fresh_cluster.view().get("peer-x").is_some(), "fresh cached view should be loaded");
    fresh_sys.shutdown().await.unwrap();

    // Sleep briefly so elapsed age > 1ms, then enforce view_max_age = 1ms -> expired view is rejected.
    tokio::time::sleep(Duration::from_millis(15)).await;
    let stale_sys = ActorSystem::builder().build().unwrap();
    let mut stale_cfg = ClusterConfig::new("127.0.0.1:0".parse().unwrap(), transport("writer-y"), FailingDiscovery);
    stale_cfg.view_store = Some(files);
    // Strict 1ms bound ensures the cached view written 15ms ago is treated as expired.
    stale_cfg.view_max_age = Some(Duration::from_millis(1));
    let stale_cluster = Cluster::start(&stale_sys, stale_cfg).await.unwrap();
    assert!(stale_cluster.view().get("peer-x").is_none(), "expired cached view must be rejected");
    stale_sys.shutdown().await.unwrap();
    peer.system.shutdown().await.unwrap();
}
