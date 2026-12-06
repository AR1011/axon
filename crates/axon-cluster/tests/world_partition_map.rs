//! Deterministic `World` simulation tests for stabilized `PartitionMap`:
//! initial settling, newcomer `join_hold` flap absorption, immediate leave/crash failover,
//! and instant same-`node_id` incarnation displacement.
use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::time::Duration;

use axon::ActorSystem;
use axon_cluster::{
    Cluster, ClusterConfig, PartitionConfig, PartitionMap, Placement, SeedConfig, SeedDiscovery, SeedServer,
    SeedServerConfig,
};
use axon_net::SharedSecret;
use axon_testkit::world::{Crash, Host, World, WorldConfig};
use axon_testkit::{check_seeds, seeds};

const SECRET: &str = "at-least-16-bytes-long";
const SEED_PORT: u16 = 7001;
const INITIAL: [&str; 3] = ["a", "b", "c"];
const PARTITIONS: u32 = 32;

#[derive(Clone)]
struct Node {
    _system: ActorSystem,
    cluster: Cluster,
    map: PartitionMap,
    _seed: Option<std::sync::Arc<SeedServer>>,
}

async fn boot_node(host: Host, seeds_list: &'static [&'static str], cfg: PartitionConfig) -> Node {
    let transport = host.transport(SharedSecret::new(SECRET).unwrap());
    let system = ActorSystem::builder().runtime(host.runtime()).build().unwrap();
    let is_seed = seeds_list.contains(&host.name());
    let seed = if is_seed {
        let addr = SocketAddr::new(host.ip(), SEED_PORT);
        Some(std::sync::Arc::new(SeedServer::bind(SeedServerConfig::new(addr, &transport)).await.unwrap()))
    } else {
        None
    };
    let entries: Vec<_> = seeds_list.iter().map(|n| SocketAddr::new(host.ip_of(n), SEED_PORT).to_string()).collect();
    let discovery = SeedDiscovery::start(SeedConfig::new(entries, &transport)).await.unwrap();
    let mut ccfg = ClusterConfig::new(host.addr(), transport, discovery);
    // With seeds, matching the cluster guide's heartbeat settings.
    ccfg.heartbeat_interval = Duration::from_millis(500);
    ccfg.heartbeat_grace = Duration::from_secs(1);
    let cluster = Cluster::start(&system, ccfg).await.unwrap();
    let map = PartitionMap::start(&cluster, Placement::default(), cfg).await.unwrap();
    Node { _system: system, cluster, map, _seed: seed }
}

fn owners_vec(w: &World<Node>, name: &str) -> Vec<Option<String>> {
    let (_, n) = w.nodes().find(|(at, _)| *at == name).expect("node is up");
    (0..PARTITIONS).map(|p| n.map.owner(p).map(|o| o.to_string())).collect()
}

fn verify_agreement(w: &World<Node>, names: &[&str], seed: u64, context: &str) {
    let first = owners_vec(w, names[0]);
    assert!(first.iter().all(Option::is_some), "seed {seed} ({context}): unassigned partition in {first:?}");
    for &name in &names[1..] {
        let other = owners_vec(w, name);
        assert_eq!(other, first, "seed {seed} ({context}): {name} disagreed with {}", names[0]);
    }
    let mut union = BTreeSet::new();
    for &name in names {
        let (_, n) = w.nodes().find(|(at, _)| *at == name).unwrap();
        assert!(!n.map.is_displaced(), "seed {seed} ({context}): {name} unexpectedly displaced");
        for p in n.map.owned_by_self() {
            assert!(union.insert(p), "seed {seed} ({context}): partition {p} owned twice");
        }
    }
    assert_eq!(union.len(), PARTITIONS as usize, "seed {seed} ({context}): union mismatch");
}

#[test]
fn partition_map_settles_and_absorbs_newcomer_flap() {
    check_seeds(seeds(0..8), |seed| {
        let mut w = World::<Node>::new(WorldConfig { seed, limit: Duration::from_secs(60), ..WorldConfig::default() });
        let pcfg = PartitionConfig {
            partitions: PARTITIONS,
            // Short virtual timers so settle, flap, and hold-release fit comfortably in 60s sim time.
            view_wait: Duration::from_secs(5),
            view_settle: Duration::from_millis(800),
            join_hold: Duration::from_secs(4),
        };
        for name in INITIAL {
            let pcfg = pcfg.clone();
            w.add(name, move |host| boot_node(host, &INITIAL, pcfg.clone()));
        }
        w.run_until("all three nodes settle", Duration::from_secs(8), |w| {
            INITIAL.iter().all(|name| {
                w.nodes().find(|(at, _)| at == name).is_some_and(|(_, n)| n.map.snapshot().active_members.len() == 3)
            })
        });
        verify_agreement(&w, &INITIAL, seed, "initial settle");
        let before: BTreeMap<&str, Vec<Option<String>>> = INITIAL.iter().map(|&n| (n, owners_vec(&w, n))).collect();

        // Newcomer "d" joins and crashes before `join_hold` (4s) elapses: ZERO churn on a, b, c!
        let d_cfg = pcfg.clone();
        w.add("d", move |host| boot_node(host, &INITIAL, d_cfg.clone()));
        w.run_until("a sees d in view", Duration::from_secs(3), |w| {
            w.nodes().any(|(at, n)| at == "a" && n.cluster.view().get("d").is_some())
        });
        w.run_for(Duration::from_secs(1));
        for &name in &INITIAL {
            assert_eq!(owners_vec(&w, name), before[name], "seed {seed}: {name} moved partitions during join_hold");
        }
        w.crash("d", Crash::Process);
        w.run_for(Duration::from_secs(6));
        for &name in &INITIAL {
            assert_eq!(owners_vec(&w, name), before[name], "seed {seed}: {name} churned after newcomer flap");
        }

        // Newcomer "e" joins and stays past `join_hold` (4s): all four converge on a 4-way split.
        let e_cfg = pcfg.clone();
        w.add("e", move |host| boot_node(host, &INITIAL, e_cfg.clone()));
        w.run_until("e joins partition ownership on all four", Duration::from_secs(12), |w| {
            ["a", "b", "c", "e"].iter().all(|name| {
                w.nodes().find(|(at, _)| at == name).is_some_and(|(_, n)| n.map.snapshot().active_members.len() == 4)
            })
        });
        verify_agreement(&w, &["a", "b", "c", "e"], seed, "after join_hold");
        println!("world digest partition_flap seed {seed}: {:016x}", w.digest());
    })
    .unwrap();
}

#[test]
fn partition_map_fails_over_immediately_on_crash_without_join_hold() {
    check_seeds(seeds(0..8), |seed| {
        let mut w = World::<Node>::new(WorldConfig { seed, limit: Duration::from_secs(60), ..WorldConfig::default() });
        let pcfg = PartitionConfig {
            partitions: PARTITIONS,
            // Long join_hold (12s) proves crash failover is immediate and not gated by join_hold.
            view_wait: Duration::from_secs(5),
            view_settle: Duration::from_millis(800),
            join_hold: Duration::from_secs(12),
        };
        for name in INITIAL {
            let pcfg = pcfg.clone();
            w.add(name, move |host| boot_node(host, &INITIAL, pcfg.clone()));
        }
        w.run_until("all three settled", Duration::from_secs(8), |w| {
            INITIAL.iter().all(|name| {
                w.nodes().find(|(at, _)| at == name).is_some_and(|(_, n)| n.map.snapshot().active_members.len() == 3)
            })
        });
        verify_agreement(&w, &INITIAL, seed, "before crash");

        let crashed_at = w.now();
        w.crash("c", Crash::Process);
        w.run_until("a and b drop c immediately on leave", Duration::from_secs(5), |w| {
            ["a", "b"].iter().all(|name| {
                w.nodes().find(|(at, _)| at == name).is_some_and(|(_, n)| {
                    let s = n.map.snapshot();
                    s.active_members.len() == 2 && !s.active_members.iter().any(|m| m.as_ref() == "c")
                })
            })
        });
        let failover_time = w.now() - crashed_at;
        assert!(
            failover_time < Duration::from_secs(5),
            "seed {seed}: failover waited {failover_time:?} (should not wait for 12s join_hold)"
        );
        verify_agreement(&w, &["a", "b"], seed, "after crash");
        println!("world digest partition_crash seed {seed}: {:016x}", w.digest());
    })
    .unwrap();
}
