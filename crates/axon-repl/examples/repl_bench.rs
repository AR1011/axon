//! 3-node quorum replication throughput and latency benchmark over TCP loopback.
//! `cargo run --release -p axon-repl --example repl_bench`
#![expect(clippy::disallowed_methods, reason = "a benchmark measures real time")]

use std::sync::Arc;
use std::time::{Duration, Instant};

use axon::ActorSystem;
use axon::files::{Files, MemoryFiles, OsFiles};
use axon_cluster::{Cluster, ClusterConfig, MemoryDiscovery, PaxosConfig, PaxosLeases};
use axon_net::{Config as NetConfig, SharedSecret};
use axon_repl::{ReplConfig, ReplGroup, ReplRole, ReplicatedApp, Voter};
use bytes::Bytes;

struct NoopApp;

impl ReplicatedApp for NoopApp {
    fn apply_committed(&mut self, _epoch: u64, _seq: u64, _payload: &[u8]) {}
}

struct Node {
    _system: ActorSystem,
    cluster: Cluster,
    name: String,
    node_id: u32,
}

async fn start_cluster(names: &[&str]) -> Vec<Node> {
    let discovery = MemoryDiscovery::new();
    let acceptors: Vec<String> = names.iter().map(|s| (*s).to_owned()).collect();
    let mut nodes = Vec::with_capacity(names.len());
    for (idx, &name) in names.iter().enumerate() {
        let mut paxos = PaxosConfig::new(acceptors.clone());
        // Short lease for benchmark startup.
        paxos.lease = Duration::from_secs(5);
        paxos.store = Some(Arc::new(MemoryFiles::new()));
        let leases = Arc::new(PaxosLeases::new(paxos).unwrap());
        let mut net = NetConfig::new(name, SharedSecret::new(*b"repl-bench-secret-0123").unwrap());
        net.allow_plaintext = true;
        let mut ccfg = ClusterConfig::new("127.0.0.1:0".parse().unwrap(), net, discovery.clone());
        // Short heartbeat for quick benchmark convergence.
        ccfg.heartbeat_interval = Duration::from_millis(100);
        ccfg.heartbeat_grace = Duration::from_millis(400);
        ccfg.lease_renew_interval = Some(Duration::from_millis(500));
        ccfg.ownership = Some(leases);
        let system = ActorSystem::builder().build().unwrap();
        let cluster = Cluster::start(&system, ccfg).await.unwrap();
        nodes.push(Node { _system: system, cluster, name: name.to_owned(), node_id: (idx + 1) as u32 });
    }
    for n in &nodes {
        n.cluster.wait_view(|v| v.members.len() == names.len()).await.unwrap();
    }
    nodes
}

async fn run_suite(label: &str, use_disk: bool) {
    let names = ["r1", "r2", "r3"];
    let nodes = start_cluster(&names).await;
    let voters: Vec<Voter> = nodes.iter().map(|n| Voter::new(n.node_id, 1, n.name.clone())).collect();
    let mut groups = Vec::with_capacity(nodes.len());
    let mut tmp_dirs = Vec::new();
    for n in &nodes {
        let files: Arc<dyn Files> = if use_disk {
            let dir = std::env::temp_dir().join(format!("axon-repl-bench-{}-{}", std::process::id(), n.name));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();
            tmp_dirs.push(dir.clone());
            Arc::new(OsFiles::new(dir))
        } else {
            Arc::new(MemoryFiles::new())
        };
        let mut cfg = ReplConfig::new("bench-group", n.node_id, 1).with_initial_voters(voters.clone());
        // Fast election so benchmark starts within a second.
        cfg.election_silence = Duration::from_millis(250);
        cfg.heartbeat = Duration::from_millis(80);
        cfg.grace = Duration::from_millis(500);
        let leases = n.cluster.leases().expect("leases enabled");
        let group = ReplGroup::start(&n.cluster, &leases, files, cfg, NoopApp).await.unwrap();
        groups.push(Arc::new(group));
    }

    let primary_idx = loop {
        if let Some(i) = groups.iter().position(|g| matches!(g.current_role(), ReplRole::Primary { .. })) {
            break i;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    let primary = groups[primary_idx].clone();
    let ReplRole::Primary { epoch } = primary.current_role() else { unreachable!() };
    let payload = Bytes::from(vec![7u8; 256]);

    for _ in 0..200 {
        primary.propose(epoch, payload.clone()).await.unwrap();
    }

    let levels: &[(usize, usize)] = if use_disk {
        &[(1, 500), (64, 16_000), (512, 32_000)]
    } else {
        &[(1, 2_000), (64, 50_000), (512, 100_000), (2048, 100_000)]
    };

    for &(inflight, total) in levels {
        let per = (total / inflight).max(4);
        let actual = per * inflight;
        let t0 = Instant::now();
        let mut set = tokio::task::JoinSet::new();
        for _ in 0..inflight {
            let p = primary.clone();
            let payload = payload.clone();
            set.spawn(async move {
                let mut lats = Vec::with_capacity(per);
                for _ in 0..per {
                    let s = Instant::now();
                    p.propose(epoch, payload.clone()).await.unwrap();
                    lats.push(s.elapsed().as_nanos() as u64);
                }
                lats
            });
        }
        let mut all = Vec::with_capacity(actual);
        while let Some(res) = set.join_next().await {
            all.extend_from_slice(&res.unwrap());
        }
        let secs = t0.elapsed().as_secs_f64();
        all.sort_unstable();
        let pct = |q: f64| all[((all.len() - 1) as f64 * q) as usize] as f64 / 1e3;
        println!(
            "{label:<14} single inflight={inflight:>4} commits/s={:>9.0} p50={:>7.1}us p99={:>8.1}us p99.9={:>8.1}us",
            actual as f64 / secs,
            pct(0.50),
            pct(0.99),
            pct(0.999),
        );
    }

    let batch_levels: &[(usize, usize)] = if use_disk { &[(16, 400)] } else { &[(16, 2000), (64, 4000)] };
    for &(inflight, batches) in batch_levels {
        let per = (batches / inflight).max(2);
        let actual_batches = per * inflight;
        let batch_sz = 64usize;
        let t0 = Instant::now();
        let mut set = tokio::task::JoinSet::new();
        for _ in 0..inflight {
            let p = primary.clone();
            let payload = payload.clone();
            set.spawn(async move {
                let mut lats = Vec::with_capacity(per);
                for _ in 0..per {
                    let items = vec![payload.clone(); batch_sz];
                    let s = Instant::now();
                    p.propose_batch(epoch, items).await.unwrap();
                    lats.push(s.elapsed().as_nanos() as u64);
                }
                lats
            });
        }
        let mut all = Vec::with_capacity(actual_batches);
        while let Some(res) = set.join_next().await {
            all.extend_from_slice(&res.unwrap());
        }
        let secs = t0.elapsed().as_secs_f64();
        all.sort_unstable();
        let pct = |q: f64| all[((all.len() - 1) as f64 * q) as usize] as f64 / 1e3;
        println!(
            "{label:<14} batch64 inflight={inflight:>3} entries/s={:>9.0} p50={:>7.1}us p99={:>8.1}us p99.9={:>8.1}us",
            (actual_batches * batch_sz) as f64 / secs,
            pct(0.50),
            pct(0.99),
            pct(0.999),
        );
    }

    for g in groups {
        if let Ok(g) = Arc::try_unwrap(g) {
            drop(g);
        }
    }
    for dir in tmp_dirs {
        let _ = std::fs::remove_dir_all(dir);
    }
}

#[tokio::main]
async fn main() {
    run_suite("repl-mem", false).await;
    run_suite("repl-nvme", true).await;
}
