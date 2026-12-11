//! Deterministic `axon_testkit::World` simulations for `axon-repl`:
//! 3-node (2-of-3) and 5-node (3-of-5) groups under virtual clocks, asymmetric partitions,
//! message drops and delays, `Crash::Process` and `Crash::Machine` (torn WAL writes),
//! planned 1-RTT switchover, single-member voter replacement, and log compaction with restarts, failover and a
//! snapshot for a follower that fell below the floor.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axon::ActorSystem;
use axon_cluster::{Cluster, ClusterConfig, MemoryDiscovery, PaxosConfig, PaxosLeases};
use axon_net::SharedSecret;
use axon_repl::{BoxFuture, CommitReceipt, ReplConfig, ReplGroup, ReplRole, ReplicatedApp, Voter};
use axon_testkit::world::{Crash, Host, Wire, World, WorldConfig};
use axon_testkit::{check_seeds, seeds};
use bytes::Bytes;

const SECRET: &str = "axon-repl-world-simulation-secret";

#[derive(Clone, Default)]
struct SimApp {
    applied: Arc<Mutex<Vec<(u64, u64, Bytes)>>>,
    /// Every node's state by name, which a snapshot copies; empty in the tests that take none.
    nodes: Arc<Mutex<BTreeMap<String, SimApp>>>,
}

impl SimApp {
    fn snapshot(&self) -> Vec<(u64, u64, Bytes)> {
        self.applied.lock().unwrap().clone()
    }
}

impl ReplicatedApp for SimApp {
    fn apply_committed(&mut self, epoch: u64, seq: u64, payload: &[u8]) {
        let mut applied = self.applied.lock().unwrap();
        // State kept across a restart sees the entries above the log floor again.
        if applied.last().is_none_or(|(_, last, _)| *last < seq) {
            applied.push((epoch, seq, Bytes::copy_from_slice(payload)));
        }
    }

    fn bootstrap_snapshot(&mut self, primary: &str) -> BoxFuture<'static, Result<u64, String>> {
        let source = self.nodes.lock().unwrap().get(primary).map(SimApp::snapshot);
        let target = self.applied.clone();
        Box::pin(async move {
            let copied = source.ok_or("unknown primary")?;
            let seq = copied.last().map_or(0, |(_, seq, _)| *seq);
            *target.lock().unwrap() = copied;
            Ok(seq)
        })
    }
}

#[derive(Clone)]
struct SimNode {
    _system: ActorSystem,
    _cluster: Cluster,
    group: Arc<ReplGroup>,
    app: SimApp,
    node_id: u32,
}

async fn boot_sim_node(
    host: Host,
    discovery: MemoryDiscovery,
    acceptors: Vec<String>,
    group_name: String,
    node_id: u32,
    initial_voters: Option<Vec<Voter>>,
    app: SimApp,
) -> SimNode {
    let mut transport = host.transport(SharedSecret::new(SECRET).unwrap());
    transport.allow_plaintext = true;
    let system = ActorSystem::builder().runtime(host.runtime()).build().unwrap();

    let mut paxos = PaxosConfig::new(acceptors);
    // Short virtual lease duration so multiple failovers fit comfortably inside each simulation run.
    paxos.lease = Duration::from_secs(2);
    paxos.store = Some(Arc::new(host.disk().dir("leases")));
    let leases_auth = Arc::new(PaxosLeases::new(paxos).unwrap());

    let mut ccfg = ClusterConfig::new(host.addr(), transport, discovery);
    // Short virtual heartbeats and renewal intervals for deterministic simulation runs.
    ccfg.heartbeat_interval = Duration::from_millis(200);
    ccfg.heartbeat_grace = Duration::from_millis(700);
    ccfg.lease_renew_interval = Some(Duration::from_millis(150));
    ccfg.ownership = Some(leases_auth);
    let cluster = Cluster::start(&system, ccfg).await.unwrap();

    let mut rcfg = ReplConfig::new(group_name, node_id, 1);
    rcfg.initial_voters = initial_voters;
    rcfg.max_in_flight = 8;
    // Virtual-clock replication timers tuned for multi-fault simulation runs.
    rcfg.heartbeat = Duration::from_millis(100);
    rcfg.election_silence = Duration::from_millis(450);
    rcfg.grace = Duration::from_secs(1);

    let leases = cluster.leases().expect("paxos leases attached");
    let files = Arc::new(host.disk().dir("repl"));
    let group = ReplGroup::start(&cluster, &leases, files, rcfg, app.clone()).await.unwrap();

    SimNode { _system: system, _cluster: cluster, group: Arc::new(group), app, node_id }
}

fn find_primary(w: &World<SimNode>, names: &[&str]) -> Option<(String, u32, u64)> {
    let mut found = Vec::new();
    for &name in names {
        if let Some((_, n)) = w.nodes().find(|(at, _)| *at == name)
            && let ReplRole::Primary { epoch } = *n.group.role().borrow()
        {
            found.push((name.to_owned(), n.node_id, epoch));
        }
    }
    found.into_iter().max_by_key(|(_, _, e)| *e)
}

fn wait_primary(w: &mut World<SimNode>, names: &[&str], min_epoch: u64, what: &str) -> (String, u32, u64) {
    let owned: Vec<String> = names.iter().map(|s| (*s).to_owned()).collect();
    w.run_until(what, Duration::from_secs(20), |w| {
        let refs: Vec<&str> = owned.iter().map(String::as_str).collect();
        find_primary(w, &refs).is_some_and(|(_, _, e)| e >= min_epoch)
    });
    find_primary(w, names).expect("primary present after run_until")
}

fn propose_batch(
    w: &mut World<SimNode>,
    primary: &str,
    epoch: u64,
    prefix: &str,
    count: u32,
    committed: &mut BTreeMap<u64, (u64, Bytes)>,
) -> u64 {
    let mut last_seq = 0;
    for i in 0..count {
        let payload = Bytes::from(format!("{prefix}-{i:03}"));
        let p_clone = payload.clone();
        let h = w.spawn_on(primary, move |n| {
            let g = n.group.clone();
            async move { g.propose(epoch, p_clone).await }
        });
        let receipt: CommitReceipt = w
            .join(h)
            .expect("proposal task completed")
            .unwrap_or_else(|e| panic!("propose on {primary} epoch {epoch} failed: {e}"));
        assert_eq!(receipt.epoch, epoch);
        if let Some(prev) = committed.insert(receipt.seq, (receipt.epoch, payload.clone())) {
            panic!(
                "linearizability violation: seq {} committed twice: {:?} vs {:?}",
                receipt.seq,
                prev,
                (receipt.epoch, payload)
            );
        }
        last_seq = receipt.seq;
    }
    last_seq
}

fn verify_linearizable_convergence(
    w: &mut World<SimNode>,
    names: &[&str],
    expected_commit: u64,
    committed: &BTreeMap<u64, (u64, Bytes)>,
    seed: u64,
    phase: &str,
) {
    let owned: Vec<String> = names.iter().map(|s| (*s).to_owned()).collect();
    w.run_until(&format!("all replicas converge ({phase})"), Duration::from_secs(20), |w| {
        owned.iter().all(|name| {
            w.nodes()
                .find(|(at, _)| *at == name.as_str())
                .is_some_and(|(_, n)| *n.group.commit_index().borrow() >= expected_commit)
        })
    });

    let mut reference: Option<Vec<(u64, u64, Bytes)>> = None;
    for &name in names {
        let (_, n) = w.nodes().find(|(at, _)| *at == name).expect("node up");
        let applied = n.app.snapshot();
        // Every confirmed CommitReceipt MUST appear with the exact (epoch, seq, payload).
        for (&seq, (epoch, payload)) in committed {
            let entry = applied
                .iter()
                .find(|(_, s, _)| *s == seq)
                .unwrap_or_else(|| panic!("seed {seed} ({phase}): {name} missing committed seq {seq}"));
            assert_eq!(
                (entry.0, &entry.2),
                (*epoch, payload),
                "seed {seed} ({phase}): {name} diverged at committed seq {seq}"
            );
        }
        if let Some(ref first) = reference {
            assert_eq!(&applied, first, "seed {seed} ({phase}): {name} applied state differs from {}", names[0]);
        } else {
            reference = Some(applied);
        }
    }
}

#[test]
fn world_repl_three_node_partitions_crashes_and_switchover() {
    check_seeds(seeds(0..4), |seed| {
        let names = ["a", "b", "c"];
        let mut w =
            World::<SimNode>::new(WorldConfig { seed, limit: Duration::from_secs(120), ..WorldConfig::default() });
        let discovery = MemoryDiscovery::new();
        let acceptors: Vec<String> = names.iter().map(|s| (*s).to_owned()).collect();
        let voters: Vec<Voter> = names.iter().enumerate().map(|(i, &n)| Voter::new((i + 1) as u32, 1, n)).collect();

        for (i, &name) in names.iter().enumerate() {
            let disc = discovery.clone();
            let acc = acceptors.clone();
            let vs = voters.clone();
            let nid = (i + 1) as u32;
            w.add(name, move |host| {
                boot_sim_node(host, disc.clone(), acc.clone(), "sim-3".into(), nid, Some(vs.clone()), SimApp::default())
            });
        }

        w.drift("a", 5000);
        w.drift("b", -5000);
        let mut committed = BTreeMap::new();
        let (p1, _p1_id, e1) = wait_primary(&mut w, &names, 1, "initial 3-node primary");
        let seq1 = propose_batch(&mut w, &p1, e1, "p1", 8, &mut committed);
        verify_linearizable_convergence(&mut w, &names, seq1, &committed, seed, "initial");

        // Phase 2: Asymmetric partition isolating current primary + jittery links on survivors.
        let others: Vec<&str> = names.iter().copied().filter(|&n| n != p1.as_str()).collect();
        w.cut(&[p1.as_str()], &others);
        let jittery = Wire {
            latency: Duration::from_millis(12),
            jitter: Duration::from_millis(15),
            stall_every: 20,
            stall: Duration::from_millis(40),
            ..Wire::default()
        };
        w.wire(others[0], others[1], jittery);
        w.wire(others[1], others[0], jittery);
        let (p2, _p2_id, e2) = wait_primary(&mut w, &others, e1 + 1, "failover across partition");
        assert_ne!(p2, p1);
        let seq2 = propose_batch(&mut w, &p2, e2, "p2", 8, &mut committed);
        w.wire(others[0], others[1], Wire::default());
        w.wire(others[1], others[0], Wire::default());
        w.heal();
        verify_linearizable_convergence(&mut w, &names, seq2, &committed, seed, "after partition heal");

        // Phase 3: Crash::Process on active primary, failover, then restart crashed node.
        w.crash(&p2, Crash::Process);
        let survivors: Vec<&str> = names.iter().copied().filter(|&n| n != p2.as_str()).collect();
        let (p3, _p3_id, e3) = wait_primary(&mut w, &survivors, e2 + 1, "failover after Crash::Process");
        let seq3 = propose_batch(&mut w, &p3, e3, "p3", 8, &mut committed);
        w.restart(&p2);
        verify_linearizable_convergence(&mut w, &names, seq3, &committed, seed, "after process crash restart");
        w.run_for(Duration::from_secs(3));

        // Phase 4: Crash::Machine (power-loss torn-write disk) on a follower while primary keeps committing.
        let follower = names.iter().copied().find(|&n| n != p3.as_str()).unwrap();
        w.crash(follower, Crash::Machine);
        let seq4 = propose_batch(&mut w, &p3, e3, "p4", 8, &mut committed);
        w.restart(follower);
        verify_linearizable_convergence(&mut w, &names, seq4, &committed, seed, "after machine crash restart");
        w.run_for(Duration::from_secs(3));

        // Phase 5: Planned 1-RTT switchover to another voter and continue committing.
        let sw_h = w.spawn_on(&p3, |n| {
            let g = n.group.clone();
            async move { g.switchover(None).await }
        });
        let new_primary_id = w.join(sw_h).unwrap().expect("planned switchover succeeded");
        let (p4, p4_id, e4) = wait_primary(&mut w, &names, e3 + 1, "primary after planned switchover");
        assert_eq!(p4_id, new_primary_id);
        let seq5 = propose_batch(&mut w, &p4, e4, "p5", 6, &mut committed);
        verify_linearizable_convergence(&mut w, &names, seq5, &committed, seed, "after switchover");

        println!("world digest repl_three_node seed {seed}: {:016x}", w.digest());
    })
    .unwrap();
}

#[test]
fn world_repl_five_node_double_crash_and_voter_replacement() {
    check_seeds(seeds(0..4), |seed| {
        let names = ["a", "b", "c", "d", "e"];
        let mut w =
            World::<SimNode>::new(WorldConfig { seed, limit: Duration::from_secs(120), ..WorldConfig::default() });
        let discovery = MemoryDiscovery::new();
        let acceptors: Vec<String> = names.iter().map(|s| (*s).to_owned()).collect();
        let voters: Vec<Voter> = names.iter().enumerate().map(|(i, &n)| Voter::new((i + 1) as u32, 1, n)).collect();

        for (i, &name) in names.iter().enumerate() {
            let disc = discovery.clone();
            let acc = acceptors.clone();
            let vs = voters.clone();
            let nid = (i + 1) as u32;
            w.add(name, move |host| {
                boot_sim_node(host, disc.clone(), acc.clone(), "sim-5".into(), nid, Some(vs.clone()), SimApp::default())
            });
        }

        let mut committed = BTreeMap::new();
        let (p1, _p1_id, e1) = wait_primary(&mut w, &names, 1, "initial 5-node primary");
        let seq1 = propose_batch(&mut w, &p1, e1, "five-p1", 8, &mut committed);
        verify_linearizable_convergence(&mut w, &names, seq1, &committed, seed, "5-node initial");

        // Crash TWO nodes simultaneously (the primary with Crash::Process + one follower with Crash::Machine)!
        let victim2 = names.iter().copied().find(|&n| n != p1.as_str()).unwrap();
        w.crash(&p1, Crash::Process);
        w.crash(victim2, Crash::Machine);

        let survivors: Vec<&str> = names.iter().copied().filter(|&n| n != p1.as_str() && n != victim2).collect();
        assert_eq!(survivors.len(), 3);
        let (p2, _p2_id, e2) = wait_primary(&mut w, &survivors, e1 + 1, "3-of-5 survivor failover");
        let seq2 = propose_batch(&mut w, &p2, e2, "five-p2", 8, &mut committed);

        // Restart both crashed nodes and verify full 5-node convergence.
        w.restart(&p1);
        w.restart(victim2);
        verify_linearizable_convergence(&mut w, &names, seq2, &committed, seed, "5-node after double crash");

        // Add 6th node "f" (no initial_voters) and atomically replace a non-primary voter via replace_voter.
        let disc_f = discovery.clone();
        let acc_f = acceptors.clone();
        w.add("f", move |host| {
            boot_sim_node(host, disc_f.clone(), acc_f.clone(), "sim-5".into(), 6, None, SimApp::default())
        });
        w.run_for(Duration::from_millis(600));

        let old_name = names.iter().copied().find(|&n| n != p2.as_str()).unwrap();
        let old_id = (names.iter().position(|&n| n == old_name).unwrap() + 1) as u32;
        let rep_h = w.spawn_on(&p2, move |n| {
            let g = n.group.clone();
            async move { g.replace_voter(old_id, Voter::new(6, 1, "f")).await }
        });
        w.join(rep_h).unwrap().expect("replace_voter succeeded");

        // Crash replaced voter; remaining 5 active voters must continue committing cleanly.
        w.crash(old_name, Crash::Process);
        let seq3 = propose_batch(&mut w, &p2, e2, "five-p3", 8, &mut committed);
        let active: Vec<&str> = names.iter().copied().filter(|&n| n != old_name).chain(std::iter::once("f")).collect();
        verify_linearizable_convergence(&mut w, &active, seq3, &committed, seed, "5-node after replace_voter");

        println!("world digest repl_five_node seed {seed}: {:016x}", w.digest());
    })
    .unwrap();
}

fn compact(w: &mut World<SimNode>, name: &str, through: u64) -> u64 {
    let h = w.spawn_on(name, move |n| {
        let g = n.group.clone();
        async move { g.compact_log(through).await }
    });
    w.join(h).expect("compaction task completed").unwrap_or_else(|e| panic!("compact {name} through {through}: {e}"))
}

#[test]
fn world_repl_compaction_restart_failover_and_snapshot() {
    check_seeds(seeds(0..4), |seed| {
        let names = ["a", "b", "c"];
        let mut w =
            World::<SimNode>::new(WorldConfig { seed, limit: Duration::from_secs(120), ..WorldConfig::default() });
        let discovery = MemoryDiscovery::new();
        let acceptors: Vec<String> = names.iter().map(|s| (*s).to_owned()).collect();
        let voters: Vec<Voter> = names.iter().enumerate().map(|(i, &n)| Voter::new((i + 1) as u32, 1, n)).collect();
        // Each node's state lives outside the World, so it survives its crashes as persisted state would.
        let registry = Arc::new(Mutex::new(BTreeMap::new()));

        for (i, &name) in names.iter().enumerate() {
            let disc = discovery.clone();
            let acc = acceptors.clone();
            let vs = voters.clone();
            let nid = (i + 1) as u32;
            let app = SimApp { nodes: registry.clone(), ..SimApp::default() };
            registry.lock().unwrap().insert(name.to_owned(), app.clone());
            w.add(name, move |host| {
                boot_sim_node(host, disc.clone(), acc.clone(), "sim-floor".into(), nid, Some(vs.clone()), app.clone())
            });
        }

        let mut committed = BTreeMap::new();
        let (p1, _, e1) = wait_primary(&mut w, &names, 1, "initial primary");
        let seq1 = propose_batch(&mut w, &p1, e1, "f1", 10, &mut committed);
        verify_linearizable_convergence(&mut w, &names, seq1, &committed, seed, "initial");
        for name in names {
            assert_eq!(compact(&mut w, name, seq1), seq1);
        }

        // The primary restarts from its floor while another takes over.
        w.crash(&p1, Crash::Process);
        let survivors: Vec<&str> = names.iter().copied().filter(|&n| n != p1.as_str()).collect();
        let (p2, _, e2) = wait_primary(&mut w, &survivors, e1 + 1, "failover after compaction");
        let seq2 = propose_batch(&mut w, &p2, e2, "f2", 8, &mut committed);
        w.restart(&p1);
        verify_linearizable_convergence(&mut w, &names, seq2, &committed, seed, "restart from the floor");

        // A follower loses power; the primary compacts past its log, and it comes back through a snapshot.
        let follower = names.iter().copied().find(|&n| n != p2.as_str()).unwrap();
        w.crash(follower, Crash::Machine);
        let seq3 = propose_batch(&mut w, &p2, e2, "f3", 10, &mut committed);
        assert_eq!(compact(&mut w, &p2, seq3), seq3);
        w.restart(follower);
        let seq4 = propose_batch(&mut w, &p2, e2, "f4", 4, &mut committed);
        verify_linearizable_convergence(&mut w, &names, seq4, &committed, seed, "snapshot below the floor");
        w.run_until("the follower's floor is the primary's", Duration::from_secs(10), |w| {
            w.nodes().find(|(at, _)| *at == follower).is_some_and(|(_, n)| n.group.current_log_floor() >= seq3)
        });

        println!("world digest repl_compaction seed {seed}: {:016x}", w.digest());
    })
    .unwrap();
}
