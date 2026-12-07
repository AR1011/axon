//! Tests for PaxosLeases extensions: push `watch`, async `LeaseGuard::lost`, liveness-gated renewal,
//! and directed `LeaseGuard::transfer_to`.
#![expect(clippy::disallowed_methods, reason = "these integration tests measure real-time wakeups")]

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

use axon::ActorSystem;
use axon_cluster::{
    Cluster, ClusterConfig, LeaseOptions, MemoryDiscovery, MemoryLeases, OwnershipError, PaxosConfig, PaxosLeases,
};
use axon_testkit::world::Disk;
use bytes::Bytes;

mod common;

const ACCEPTORS: [&str; 3] = ["p-0", "p-1", "p-2"];

struct Node {
    system: ActorSystem,
    cluster: Cluster,
}

async fn start_paxos_node(id: &str, discovery: &MemoryDiscovery, lease: Duration) -> Node {
    let mut paxos = PaxosConfig::new(ACCEPTORS);
    // Short lease so expiry and liveness tests finish within a few seconds.
    paxos.lease = lease;
    paxos.store = Some(Arc::new(Disk::default()));
    let leases = Arc::new(PaxosLeases::new(paxos).unwrap());
    let mut cfg = ClusterConfig::new("127.0.0.1:0".parse().unwrap(), common::transport(id), discovery.clone());
    common::short(&mut cfg);
    // Short renew interval so liveness staleness is detected quickly in tests.
    cfg.lease_renew_interval = Some(Duration::from_millis(50));
    cfg.ownership = Some(leases);
    let system = ActorSystem::builder().build().unwrap();
    let cluster = Cluster::start(&system, cfg).await.unwrap();
    Node { system, cluster }
}

async fn start_cluster(lease: Duration) -> [Node; 3] {
    let discovery = MemoryDiscovery::new();
    let n0 = start_paxos_node("p-0", &discovery, lease).await;
    let n1 = start_paxos_node("p-1", &discovery, lease).await;
    let n2 = start_paxos_node("p-2", &discovery, lease).await;
    // Wait until every node sees all 3 acceptors.
    for n in [&n0, &n1, &n2] {
        let cluster = n.cluster.clone();
        axon_testkit::eventually("all three acceptors listed", || {
            let c = cluster.clone();
            async move { c.view().members.len() == 3 }
        })
        .await;
    }
    [n0, n1, n2]
}

async fn acquire_ready(cluster: &Cluster, key: &str, opts: LeaseOptions) -> axon_cluster::LeaseGuard {
    let deadline = Instant::now() + Duration::from_secs(6);
    loop {
        match cluster.leases().unwrap().acquire_with(key, opts.clone()).await {
            Ok(guard) => return guard,
            Err(err) if Instant::now() > deadline => panic!("{key} never granted: {err:?}"),
            Err(_) => tokio::time::sleep(Duration::from_millis(40)).await,
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn paxos_watch_wakes_on_acquire_value_transfer_and_release() {
    let [n0, n1, n2] = start_cluster(Duration::from_secs(2)).await;
    let key = "svc/leader";

    // Wait for acceptors to finish warmup by probing once.
    let warmup = acquire_ready(&n0.cluster, "svc/warmup", LeaseOptions::default()).await;
    warmup.release().await.unwrap();

    let client = n2.cluster.leases().unwrap();
    assert!(format!("{client:?}").contains("LeaseClient"));
    let mut watch = client.watch(key).with_fallback_resync(Duration::from_millis(500));
    assert_eq!(watch.key(), key);
    assert!(format!("{watch:?}").contains("LeaseWatch"));
    assert!(watch.latest().is_none());

    // Initial snapshot before any holder.
    let first = tokio::time::timeout(Duration::from_secs(3), watch.changed()).await.unwrap().unwrap();
    assert_eq!(first.holder.as_deref(), None);
    assert_eq!(watch.latest().and_then(|s| s.holder.as_deref()), None);

    // Acquire on p-0 -> watch wakes promptly via acceptor push notification.
    let t0 = Instant::now();
    let guard0 = n0.cluster.leases().unwrap().acquire(key).await.unwrap();
    assert!(format!("{guard0:?}").contains("LeaseGuard"));
    let snap = tokio::time::timeout(Duration::from_secs(2), watch.changed()).await.unwrap().unwrap();
    assert_eq!(snap.holder.as_deref(), Some("p-0"));
    assert_eq!(snap.epoch, guard0.epoch());
    assert!(t0.elapsed() < Duration::from_secs(2), "watch took too long on acquire: {:?}", t0.elapsed());

    // Put value -> watch wakes with the new payload.
    let t1 = Instant::now();
    guard0.set_value(Some(Bytes::from_static(b"v1"))).await.unwrap();
    let snap = tokio::time::timeout(Duration::from_secs(2), watch.changed()).await.unwrap().unwrap();
    assert_eq!(snap.holder.as_deref(), Some("p-0"));
    assert_eq!(snap.value.as_deref(), Some(&b"v1"[..]));
    assert!(t1.elapsed() < Duration::from_secs(2), "watch took too long on put_value: {:?}", t1.elapsed());

    // Directed transfer to p-1 with updated payload -> p-1 acquires -> watch observes p-1 + new payload.
    guard0.transfer_to("p-1", Some(Bytes::from_static(b"v2")), Duration::from_millis(800)).await.unwrap();
    let guard1 = n1.cluster.leases().unwrap().acquire(key).await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    let mut saw_p1 = false;
    while Instant::now() < deadline {
        let snap = tokio::time::timeout(Duration::from_secs(2), watch.changed()).await.unwrap().unwrap();
        if snap.holder.as_deref() == Some("p-1") && snap.value.as_deref() == Some(&b"v2"[..]) {
            saw_p1 = true;
            break;
        }
    }
    assert!(saw_p1, "watch did not observe p-1 handoff, latest={:?}", watch.latest());

    // Release -> watch observes holder == None.
    guard1.release().await.unwrap();
    let snap = tokio::time::timeout(Duration::from_secs(2), watch.changed()).await.unwrap().unwrap();
    assert_eq!(snap.holder.as_deref(), None);

    for n in [n0, n1, n2] {
        n.system.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn liveness_gated_renewal_stops_only_stale_lease_and_fires_lost() {
    let [n0, n1, n2] = start_cluster(Duration::from_secs(2)).await;
    let counter_a = Arc::new(AtomicU64::new(1));
    let counter_b = Arc::new(AtomicU64::new(1));

    let guard_a = acquire_ready(
        &n0.cluster,
        "svc/worker-a",
        LeaseOptions::default().with_liveness(counter_a.clone(), Duration::from_millis(250)),
    )
    .await;
    let guard_b = acquire_ready(
        &n0.cluster,
        "svc/worker-b",
        LeaseOptions::default().with_liveness(counter_b.clone(), Duration::from_millis(250)),
    )
    .await;

    // Keep counter_b ticking in the background while counter_a advances briefly then stalls.
    let stop_b = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stop_b_task = stop_b.clone();
    let cb = counter_b.clone();
    let ticker = tokio::spawn(async move {
        while !stop_b_task.load(Relaxed) {
            cb.fetch_add(1, Relaxed);
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    });

    // Advance counter_a for 300ms: both leases must remain valid and lost() must NOT fire.
    for _ in 0..6 {
        counter_a.fetch_add(1, Relaxed);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(guard_a.is_valid());
    assert!(guard_b.is_valid());
    assert!(tokio::time::timeout(Duration::from_millis(60), guard_a.lost()).await.is_err());

    // Now freeze counter_a while counter_b keeps ticking.
    // guard_a.lost() must resolve once stale_after elapses, and p-1 must be able to take worker-a.
    tokio::time::timeout(Duration::from_secs(2), guard_a.lost()).await.expect("stale lease did not fire lost()");
    assert!(!guard_a.is_valid());

    let taken_a = acquire_ready(&n1.cluster, "svc/worker-a", LeaseOptions::default()).await;
    assert!(taken_a.epoch() > guard_a.epoch());

    // Meanwhile guard_b must remain completely unaffected and held by p-0!
    assert!(guard_b.is_valid());
    let rival_b = n1.cluster.leases().unwrap().acquire("svc/worker-b").await;
    assert!(
        matches!(rival_b, Err(OwnershipError::Held(Some(ref h))) if h == "p-0"),
        "worker-b was lost: {:?}",
        rival_b.err()
    );

    stop_b.store(true, Relaxed);
    ticker.await.unwrap();
    taken_a.release().await.unwrap();
    guard_b.release().await.unwrap();
    for n in [n0, n1, n2] {
        n.system.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn lease_guard_lost_resolves_when_authority_expires_lease() {
    let discovery = MemoryDiscovery::new();
    let mem = MemoryLeases::new();
    let authority = Arc::new(mem.authority());
    let mut cfg = ClusterConfig::new("127.0.0.1:0".parse().unwrap(), common::transport("m-0"), discovery);
    common::short(&mut cfg);
    // Fast renew so expiry triggers lost() promptly.
    cfg.lease_renew_interval = Some(Duration::from_millis(30));
    cfg.ownership = Some(authority.clone());
    let system = ActorSystem::builder().build().unwrap();
    let cluster = Cluster::start(&system, cfg).await.unwrap();

    let guard = cluster.leases().unwrap().acquire("svc/ephemeral").await.unwrap();
    assert!(guard.is_valid());
    mem.expire(&authority);
    tokio::time::timeout(Duration::from_secs(2), guard.lost()).await.expect("lost() did not resolve on expire");
    assert!(!guard.is_valid());
    system.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn directed_transfer_to_favors_target_and_fences_contenders_during_grace() {
    let [n0, n1, n2] = start_cluster(Duration::from_secs(2)).await;
    let key = "svc/primary";

    let guard0 = acquire_ready(&n0.cluster, key, LeaseOptions::default()).await;
    let epoch0 = guard0.epoch();

    // Transfer from p-0 to p-1 with a payload and a 700ms grace window.
    guard0.transfer_to("p-1", Some(Bytes::from_static(b"handoff-state")), Duration::from_millis(700)).await.unwrap();

    // During grace, non-target contender p-2 must see Held(Some("p-1")).
    let contender = n2.cluster.leases().unwrap().acquire(key).await;
    assert!(
        matches!(contender, Err(OwnershipError::Held(Some(ref target))) if target == "p-1"),
        "expected Held(Some(\"p-1\")), got {:?}",
        contender.err()
    );

    // Target p-1 acquires immediately with zero backoff and sees the updated payload.
    let guard1 = n1.cluster.leases().unwrap().acquire(key).await.expect("target p-1 should acquire immediately");
    let epoch1 = guard1.epoch();
    assert!(epoch1 > epoch0);
    let snap = guard1.get().await.unwrap();
    assert_eq!(snap.holder.as_deref(), Some("p-1"));
    assert_eq!(snap.value.as_deref(), Some(&b"handoff-state"[..]));

    // Now transfer from p-1 to p-0 with a short 250ms grace and let p-0 ignore it.
    guard1.transfer_to("p-0", None, Duration::from_millis(250)).await.unwrap();
    let during = n2.cluster.leases().unwrap().acquire(key).await;
    assert!(
        matches!(during, Err(OwnershipError::Held(Some(ref target))) if target == "p-0"),
        "expected Held(Some(\"p-0\")) during grace, got {:?}",
        during.err()
    );

    // After grace expires, p-2 can acquire cleanly.
    tokio::time::sleep(Duration::from_millis(350)).await;
    let guard2 = acquire_ready(&n2.cluster, key, LeaseOptions::default()).await;
    assert!(guard2.epoch() > epoch1);
    guard2.release().await.unwrap();

    for n in [n0, n1, n2] {
        n.system.shutdown().await.unwrap();
    }
}
