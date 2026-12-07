//! Tests for lookup-only keyed resolution (`Cluster::find_keyed`, `KeyedRef::request_if_running`)
//! and incarnation-aware helpers (`View::is_boot_alive`, `KeyedRef::target_boot`).

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::time::Duration;

use axon::{Actor, ActorSystem, Context};
use axon_cluster::{
    ActorProtocol, CallError, Cluster, ClusterConfig, MemoryDiscovery, PartitionConfig, PartitionMap, PaxosConfig,
    PaxosLeases, Placement, Rejection, Reply, SpawnContext, WireProtocol,
};
use axon_testkit::eventually;
use axon_testkit::world::Disk;
use bytes::Bytes;

mod common;

struct Worker {
    tag: String,
}

enum WorkerMsg {
    Ping(Reply<String>),
    Stop(Reply<String>),
}

impl Actor for Worker {
    type Message = WorkerMsg;
    type Error = ();

    fn on_message(&mut self, msg: WorkerMsg, cx: &mut Context<'_, Self>) -> Result<(), ()> {
        match msg {
            WorkerMsg::Ping(reply) => {
                drop(reply.send(self.tag.clone()));
            }
            WorkerMsg::Stop(reply) => {
                drop(reply.send(self.tag.clone()));
                cx.stop();
            }
        }
        Ok(())
    }
}

struct WorkerApi;

#[derive(Clone, Copy)]
enum Op {
    Ping,
    Stop,
}

impl WireProtocol for WorkerApi {
    type Message = Op;
    type Reply = String;
    const ID: u64 = 0xD1;
    const SCHEMA: u16 = 1;

    fn encode(msg: Op) -> Result<Bytes, CallError> {
        Ok(Bytes::copy_from_slice(&[match msg {
            Op::Ping => 1,
            Op::Stop => 2,
        }]))
    }

    fn decode_reply(body: Bytes) -> Result<String, CallError> {
        String::from_utf8(body.to_vec()).map_err(|_| CallError::Codec("utf8".into()))
    }
}

impl ActorProtocol for WorkerApi {
    type Mailbox = WorkerMsg;

    fn encode_reply(reply: String) -> Result<Bytes, CallError> {
        Ok(Bytes::from(reply))
    }

    fn decode(body: Bytes, reply: Option<Reply<String>>) -> Result<WorkerMsg, Rejection> {
        let reply = reply.ok_or(Rejection::InvalidMessage)?;
        match body.first().copied() {
            Some(1) => Ok(WorkerMsg::Ping(reply)),
            Some(2) => Ok(WorkerMsg::Stop(reply)),
            _ => Err(Rejection::InvalidMessage),
        }
    }
}

struct Node {
    system: ActorSystem,
    cluster: Cluster,
}

async fn start_node(
    id: &str,
    discovery: &MemoryDiscovery,
    acceptors: Option<&[&str]>,
    role: Option<&str>,
    spawns: Arc<AtomicUsize>,
) -> Node {
    let mut cfg = ClusterConfig::new("127.0.0.1:0".parse().unwrap(), common::transport(id), discovery.clone());
    common::short(&mut cfg);
    if let Some(role) = role {
        cfg.labels.insert("role".into(), role.into());
    }
    if let Some(accs) = acceptors {
        let mut paxos = PaxosConfig::new(accs.iter().copied());
        // Short lease so test cluster warms up quickly.
        paxos.lease = Duration::from_secs(2);
        paxos.store = Some(Arc::new(Disk::default()));
        cfg.ownership = Some(Arc::new(PaxosLeases::new(paxos).unwrap()));
    }
    let system = ActorSystem::builder().build().unwrap();
    let cluster = Cluster::start(&system, cfg).await.unwrap();
    let name = id.to_owned();
    cluster
        .kind::<WorkerApi>("worker")
        .register(move |_cx: &SpawnContext, _: Bytes| {
            spawns.fetch_add(1, Relaxed);
            Ok(Worker { tag: name.clone() })
        })
        .await
        .unwrap();
    Node { system, cluster }
}

#[tokio::test(flavor = "multi_thread")]
async fn find_keyed_and_request_if_running_never_spawn_on_miss() {
    let discovery = MemoryDiscovery::new();
    let spawns = Arc::new(AtomicUsize::new(0));
    let accs = ["n0", "n1", "n2"];
    let n0 = start_node("n0", &discovery, Some(&accs), None, spawns.clone()).await;
    let n1 = start_node("n1", &discovery, Some(&accs), None, spawns.clone()).await;
    let n2 = start_node("n2", &discovery, Some(&accs), None, spawns.clone()).await;

    for n in [&n0, &n1, &n2] {
        let c = n.cluster.clone();
        eventually("all 3 nodes see worker kind", || {
            let c = c.clone();
            async move { c.view().members.iter().filter(|m| m.record.has_kind("worker")).count() == 3 }
        })
        .await;
    }

    // Wait for acceptors to finish warmup.
    let warm = loop {
        match n0.cluster.leases().unwrap().acquire("warm/check").await {
            Ok(g) => break g,
            Err(_) => tokio::time::sleep(Duration::from_millis(40)).await,
        }
    };
    warm.release().await.unwrap();

    let anywhere = Placement::default();

    // 1. Lookup on missing key returns Ok(None) and NEVER invokes the factory!
    let found = n0.cluster.find_keyed::<WorkerApi>("worker", "k1", &anywhere).await.unwrap();
    assert!(found.is_none());
    assert_eq!(spawns.load(Relaxed), 0);

    let keyed = n1.cluster.keyed::<WorkerApi>("worker", "k1", Bytes::new(), &anywhere);
    let reply = keyed.request_if_running(Op::Ping, Duration::from_secs(2)).await.unwrap();
    assert_eq!(reply, None);
    assert_eq!(spawns.load(Relaxed), 0);

    // 2. Spawn once, then verify find_keyed and request_if_running resolve it without spawning again.
    let spawned = n2.cluster.get_or_spawn::<WorkerApi>("worker", "k1", Bytes::new(), &anywhere).await.unwrap();
    let expected_owner = spawned.request(Op::Ping).await.unwrap();
    assert_eq!(spawns.load(Relaxed), 1);

    let found = n0.cluster.find_keyed::<WorkerApi>("worker", "k1", &anywhere).await.unwrap();
    let found = found.expect("running actor must be found");
    assert_eq!(found.request(Op::Ping).await.unwrap(), expected_owner);
    assert_eq!(spawns.load(Relaxed), 1);

    let reply = keyed.request_if_running(Op::Ping, Duration::from_secs(2)).await.unwrap();
    assert_eq!(reply.as_deref(), Some(expected_owner.as_str()));
    assert_eq!(spawns.load(Relaxed), 1);

    // 3. Stop the actor, then verify lookup returns Ok(None) and never respawns it.
    let stopped = keyed.request_if_running(Op::Stop, Duration::from_secs(2)).await.unwrap();
    assert_eq!(stopped.as_deref(), Some(expected_owner.as_str()));

    eventually("actor stops across cluster", || {
        let c = n0.cluster.clone();
        let p = anywhere.clone();
        async move { matches!(c.find_keyed::<WorkerApi>("worker", "k1", &p).await, Ok(None)) }
    })
    .await;

    let after = keyed.request_if_running(Op::Ping, Duration::from_secs(2)).await.unwrap();
    assert_eq!(after, None);
    assert_eq!(spawns.load(Relaxed), 1, "stopped actor must never be respawned by lookup");

    for n in [n0, n1, n2] {
        n.system.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn view_is_boot_alive_and_target_boot_detect_inplace_restart() {
    let discovery = MemoryDiscovery::new();
    let spawns = Arc::new(AtomicUsize::new(0));
    let a = start_node("a", &discovery, None, Some("caller"), spawns.clone()).await;
    let b1 = start_node("b", &discovery, None, Some("host"), spawns.clone()).await;

    eventually("a sees b", || {
        let c = a.cluster.clone();
        async move { c.view().get("b").is_some_and(|m| m.record.has_kind("worker")) }
    })
    .await;

    let mut host_only = Placement::default();
    host_only.required.insert("role".into(), "host".into());

    let keyed = a.cluster.keyed::<WorkerApi>("worker", "pin", Bytes::new(), &host_only);
    assert!(keyed.target_boot().is_none());

    let tag = keyed.request(Op::Ping).await.unwrap();
    assert_eq!(tag, "b");

    let (node, inc1) = keyed.target_boot().expect("cached route must expose target boot");
    assert_eq!(node.as_ref(), "b");
    assert_ne!(inc1, 0);
    assert!(a.cluster.view().is_boot_alive("b", inc1));
    assert!(!a.cluster.view().is_boot_alive("b", inc1.wrapping_add(1)));
    assert!(!a.cluster.view().is_boot_alive("missing", inc1));

    // Restart b in-place with the same node_id ("b") -> new incarnation.
    b1.cluster.begin_drain("restart").await.unwrap();
    b1.system.shutdown().await.unwrap();
    let b2 = start_node("b", &discovery, None, Some("host"), spawns.clone()).await;

    eventually("a sees b's new incarnation", || {
        let c = a.cluster.clone();
        async move { c.view().get("b").is_some_and(|m| m.available() && m.record.incarnation != inc1) }
    })
    .await;

    let view = a.cluster.view();
    let inc2 = view.get("b").unwrap().record.incarnation;
    assert_ne!(inc2, inc1);
    assert!(!view.is_boot_alive("b", inc1), "old incarnation must no longer be boot-alive");
    assert!(view.is_boot_alive("b", inc2), "new incarnation must be boot-alive");

    b2.system.shutdown().await.unwrap();
    a.system.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn partition_map_immediately_displaces_old_incarnation_of_same_node_id() {
    let discovery = MemoryDiscovery::new();

    let mut cfg_old = ClusterConfig::new("127.0.0.1:0".parse().unwrap(), common::transport("dup"), discovery.clone());
    common::short(&mut cfg_old);
    let sys_old = ActorSystem::builder().build().unwrap();
    let cluster_old = Cluster::start(&sys_old, cfg_old).await.unwrap();

    let pcfg = PartitionConfig {
        partitions: 16,
        // Fast settle for the unit test.
        view_wait: Duration::from_secs(2),
        view_settle: Duration::from_millis(100),
        join_hold: Duration::from_millis(500),
    };
    let mut map_old = PartitionMap::start(&cluster_old, Placement::default(), pcfg).await.unwrap();
    assert!(!map_old.is_displaced());
    assert_eq!(map_old.owned_by_self().len(), 16);

    // Boot a newer incarnation with the exact same node_id ("dup") while the old boot is still alive.
    let mut cfg_new = ClusterConfig::new("127.0.0.1:0".parse().unwrap(), common::transport("dup"), discovery.clone());
    common::short(&mut cfg_new);
    let sys_new = ActorSystem::builder().build().unwrap();
    let _cluster_new = Cluster::start(&sys_new, cfg_new).await.unwrap();

    // The old boot's PartitionMap must immediately notice displacement, clear owned_by_self, and wake changed().
    let displaced_snap = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if map_old.is_displaced() {
                return map_old.snapshot();
            }
            let snap = map_old.changed().await.expect("partition map closed early");
            if snap.is_displaced() {
                return snap;
            }
        }
    })
    .await
    .expect("old incarnation was not displaced in time");

    assert!(displaced_snap.is_displaced());
    assert!(displaced_snap.owned_by_self().is_empty());
    assert!(map_old.is_displaced());
    assert!(map_old.owned_by_self().is_empty());

    sys_new.shutdown().await.unwrap();
    sys_old.shutdown().await.unwrap();
}

#[tokio::test]
async fn partition_map_helpers_and_debug() {
    let discovery = MemoryDiscovery::new();
    let mut cfg1 = ClusterConfig::new("127.0.0.1:0".parse().unwrap(), common::transport("pm-h1"), discovery.clone());
    common::short(&mut cfg1);
    let sys1 = ActorSystem::builder().build().unwrap();
    let c1 = Cluster::start(&sys1, cfg1).await.unwrap();

    let mut cfg2 = ClusterConfig::new("127.0.0.1:0".parse().unwrap(), common::transport("pm-h2"), discovery.clone());
    common::short(&mut cfg2);
    let sys2 = ActorSystem::builder().build().unwrap();
    let _c2 = Cluster::start(&sys2, cfg2).await.unwrap();

    eventually("2 nodes visible", || async { c1.view().members.len() == 2 }).await;

    let pcfg = PartitionConfig::new(32)
        .with_view_wait(Duration::from_secs(3))
        .with_view_settle(Duration::from_millis(20))
        .with_join_hold(Duration::ZERO);
    let map = PartitionMap::start(&c1, Placement::default(), pcfg).await.unwrap();
    assert_eq!(map.partitions(), 32);
    assert!(map.revision() >= 1);
    assert!(format!("{map:?}").contains("PartitionMap"));

    let snap = map.snapshot();
    assert_eq!(snap.partitions(), 32);
    assert_eq!(snap.owned_by_self_slice(), snap.owned_by_self().as_slice());
    for p in 0..32u32 {
        assert_eq!(snap.owner_str(p), snap.owner(p).as_deref());
        assert_eq!(map.owns(p), snap.owns(p));
        assert_eq!(map.owns(p), snap.owner_str(p) == Some("pm-h1"));
    }
    drop(map);
    sys2.shutdown().await.unwrap();
    sys1.shutdown().await.unwrap();
}
