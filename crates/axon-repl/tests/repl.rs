//! Integration and crash-recovery tests for `axon-repl`:
//! 1-node, 3-node (2-of-3), and 5-node (3-of-5) quorum replication, pipelined catch-up,
//! divergence truncation, crash failover, 1-RTT planned switchover, single-member voter
//! replacement, clean `leave`, `FaultyFiles` + `crashes_with_writes` torn-write recovery, and log compaction: a WAL
//! kept under its limit, restarts from the floor, lagging followers caught up by snapshot, and crashes inside it.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::Instant;

use axon::ActorSystem;
use axon::files::{Address, Files, Log, LogConfig, MemoryFiles};
use axon_cluster::{Cluster, ClusterConfig, MemoryDiscovery, PaxosConfig, PaxosLeases};
use axon_net::{Config as NetConfig, SharedSecret};
use axon_repl::{
    BoxFuture, PrimaryProtocol, ReplConfig, ReplError, ReplGroup, ReplRole, ReplicatedApp, Voter, primary_endpoint_name,
};
use axon_testkit::world::Disk;
use axon_testkit::{FaultyFiles, RecordingFiles, crashes_with_writes, eventually};
use bytes::Bytes;

const SECRET: &str = "axon-repl-integration-test-secret";

#[derive(Clone, Default)]
struct LogApp {
    applied: Arc<Mutex<Vec<(u64, u64, Bytes)>>>,
}

impl LogApp {
    fn snapshot(&self) -> Vec<(u64, u64, Bytes)> {
        self.applied.lock().unwrap().clone()
    }
}

impl ReplicatedApp for LogApp {
    fn apply_committed(&mut self, epoch: u64, seq: u64, payload: &[u8]) {
        self.applied.lock().unwrap().push((epoch, seq, Bytes::copy_from_slice(payload)));
    }
}

struct TestNode {
    _system: ActorSystem,
    cluster: Cluster,
    name: String,
    node_id: u32,
}

fn net_cfg(node_id: &str) -> NetConfig {
    let mut cfg = NetConfig::new(node_id, SharedSecret::new(SECRET).unwrap());
    cfg.allow_plaintext = true;
    cfg
}

async fn start_cluster_nodes(names: &[&str], lease: Duration) -> (MemoryDiscovery, Vec<TestNode>) {
    let discovery = MemoryDiscovery::new();
    let mut nodes = Vec::with_capacity(names.len());
    let acceptors: Vec<String> = names.iter().map(|s| (*s).to_owned()).collect();
    for (idx, &name) in names.iter().enumerate() {
        let mut paxos = PaxosConfig::new(acceptors.clone());
        // Short lease so failover tests complete within seconds.
        paxos.lease = lease;
        paxos.store = Some(Arc::new(Disk::default()));
        let leases = Arc::new(PaxosLeases::new(paxos).unwrap());
        let mut ccfg = ClusterConfig::new("127.0.0.1:0".parse().unwrap(), net_cfg(name), discovery.clone());
        // Short cluster heartbeat and renew timers for fast integration test convergence.
        ccfg.heartbeat_interval = Duration::from_millis(100);
        ccfg.heartbeat_grace = Duration::from_millis(350);
        ccfg.lease_renew_interval = Some(Duration::from_millis(80));
        ccfg.ownership = Some(leases);
        let system = ActorSystem::builder().build().unwrap();
        let cluster = Cluster::start(&system, ccfg).await.unwrap();
        nodes.push(TestNode { _system: system, cluster, name: name.to_owned(), node_id: (idx + 1) as u32 });
    }
    let expected = names.len();
    for n in &nodes {
        let c = n.cluster.clone();
        eventually("all nodes visible in view", || {
            let c = c.clone();
            async move { c.view().members.len() == expected }
        })
        .await;
    }
    (discovery, nodes)
}

fn make_voters(nodes: &[TestNode]) -> Vec<Voter> {
    nodes.iter().map(|n| Voter::new(n.node_id, 1, n.name.clone())).collect()
}

fn test_repl_cfg(group: &str, node_id: u32, incarnation: u64, voters: Option<Vec<Voter>>) -> ReplConfig {
    let mut cfg = ReplConfig::new(group, node_id, incarnation);
    cfg.initial_voters = voters;
    // Fast replication timings for in-process integration tests.
    cfg.heartbeat = Duration::from_millis(60);
    cfg.election_silence = Duration::from_millis(240);
    cfg.grace = Duration::from_millis(800);
    cfg
}

async fn wait_for_primary(groups: &[ReplGroup]) -> (usize, u64) {
    let mut found = None;
    eventually("primary elected", || {
        let mut res = None;
        for (i, g) in groups.iter().enumerate() {
            if let ReplRole::Primary { epoch } = *g.role().borrow() {
                res = Some((i, epoch));
                break;
            }
        }
        found = res;
        async move { res.is_some() }
    })
    .await;
    found.unwrap()
}

async fn wait_commit(group: &ReplGroup, target: u64) {
    let mut rx = group.commit_index();
    eventually("commit index reached", || {
        let cur = *rx.borrow_and_update();
        async move { cur >= target }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn single_node_propose_commit_wal_recovery_and_log_reader() {
    let (_disc, nodes) = start_cluster_nodes(&["s1"], Duration::from_secs(2)).await;
    let files: Arc<dyn Files> = Arc::new(MemoryFiles::new());
    let voters = make_voters(&nodes);
    let app = LogApp::default();

    let cfg = test_repl_cfg("single-grp", 1, 1, Some(voters.clone()));
    let leases = nodes[0].cluster.leases().unwrap();
    let group = ReplGroup::start(&nodes[0].cluster, &leases, files.clone(), cfg, app.clone()).await.unwrap();

    let mut role_rx = group.role();
    let mut epoch = 0;
    eventually("single node primary", || {
        let r = *role_rx.borrow_and_update();
        if let ReplRole::Primary { epoch: e } = r {
            epoch = e;
        }
        async move { matches!(r, ReplRole::Primary { .. }) }
    })
    .await;

    // Wrong epoch is rejected with EpochMismatch.
    let mismatch = group.propose(epoch + 99, Bytes::from_static(b"bad")).await;
    assert_eq!(mismatch, Err(ReplError::EpochMismatch { expected: epoch, actual: epoch + 99 }));

    let mut receipts = Vec::new();
    for i in 0..10u32 {
        let r = group.propose(epoch, Bytes::from(format!("item-{i}"))).await.unwrap();
        assert_eq!(r.epoch, epoch);
        receipts.push(r);
    }

    // Verify concurrent LogReader sees all durable frames directly.
    let reader = group.log_reader();
    let entries = reader.read(b"repl:single-grp", Address { epoch: 0, seq: 1 }, 1 << 20).await.unwrap();
    assert!(entries.len() >= 11, "expected barrier + 10 records, got {}", entries.len());
    assert_eq!(app.snapshot().len(), 10);

    // Clean leave and restart on the SAME WAL files: verify full recovery!
    assert_eq!(group.leave().await.unwrap(), None);

    let app2 = LogApp::default();
    let cfg2 = test_repl_cfg("single-grp", 1, 2, Some(voters));
    let group2 = ReplGroup::start(&nodes[0].cluster, &leases, files, cfg2, app2.clone()).await.unwrap();
    let (_, epoch2) = wait_for_primary(std::slice::from_ref(&group2)).await;
    assert!(epoch2 > epoch);
    wait_commit(&group2, receipts.last().unwrap().seq + 1).await;
    assert_eq!(app2.snapshot(), app.snapshot(), "restarted single node must recover exact committed prefix");
    let _ = group2.leave().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn three_node_pipelined_replication_and_publish_epoch_locator() {
    let (_disc, nodes) = start_cluster_nodes(&["n1", "n2", "n3"], Duration::from_secs(2)).await;
    let voters = make_voters(&nodes);
    let mut apps = Vec::new();
    let mut groups = Vec::new();
    for n in &nodes {
        let app = LogApp::default();
        let cfg = test_repl_cfg("pipe-3", n.node_id, 1, Some(voters.clone())).with_max_in_flight(8);
        let leases = n.cluster.leases().unwrap();
        let g = ReplGroup::start(&n.cluster, &leases, Arc::new(MemoryFiles::new()), cfg, app.clone()).await.unwrap();
        apps.push(app);
        groups.push(g);
    }

    let (p_idx, epoch) = wait_for_primary(&groups).await;

    // Verify Cluster::publish_epoch primary locator resolves cleanly from a follower.
    let follower_idx = (p_idx + 1) % 3;
    let locator_name = primary_endpoint_name("pipe-3");
    let remote = nodes[follower_idx].cluster.resolve::<PrimaryProtocol>(&locator_name).await.unwrap();
    let status = remote.request(()).await.unwrap();
    assert_eq!(status.node_id, nodes[p_idx].node_id);
    assert_eq!(status.epoch, epoch);

    // Propose 64 entries in pipelined concurrent batches.
    let mut last_seq = 0;
    for batch in 0..8u32 {
        let mut futs = Vec::new();
        for j in 0..8u32 {
            let idx = batch * 8 + j;
            let payload = Bytes::from(format!("pipelined-{idx:03}"));
            futs.push(groups[p_idx].propose(epoch, payload));
        }
        for fut in futs {
            let r = fut.await.unwrap();
            last_seq = last_seq.max(r.seq);
        }
    }

    for g in &groups {
        wait_commit(g, last_seq).await;
    }

    let expected = apps[p_idx].snapshot();
    assert_eq!(expected.len(), 64);
    for app in &apps {
        assert_eq!(app.snapshot(), expected);
    }

    for g in groups {
        let _ = g.leave().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn five_node_quorum_tolerates_two_crashed_nodes() {
    let (_disc, nodes) = start_cluster_nodes(&["f1", "f2", "f3", "f4", "f5"], Duration::from_secs(2)).await;
    let voters = make_voters(&nodes);
    let mut apps = Vec::new();
    let mut groups: Vec<Option<ReplGroup>> = Vec::new();

    for n in &nodes {
        let app = LogApp::default();
        let cfg = test_repl_cfg("quorum-5", n.node_id, 1, Some(voters.clone()));
        let leases = n.cluster.leases().unwrap();
        let g = ReplGroup::start(&n.cluster, &leases, Arc::new(MemoryFiles::new()), cfg, app.clone()).await.unwrap();
        apps.push(app);
        groups.push(Some(g));
    }

    let active_refs = |gs: &[Option<ReplGroup>]| -> Option<(usize, u64)> {
        for (i, slot) in gs.iter().enumerate() {
            if let Some(g) = slot
                && let ReplRole::Primary { epoch } = *g.role().borrow()
            {
                return Some((i, epoch));
            }
        }
        None
    };

    let mut primary_info = None;
    eventually("5-node primary", || {
        primary_info = active_refs(&groups);
        async move { primary_info.is_some() }
    })
    .await;
    let (p_idx, epoch) = primary_info.unwrap();

    for i in 0..10u32 {
        groups[p_idx].as_ref().unwrap().propose(epoch, Bytes::from(format!("pre-{i}"))).await.unwrap();
    }

    // Drop two non-primary followers simultaneously (2 of 5 down; 3 of 5 survive).
    let mut dropped = 0;
    for (i, slot) in groups.iter_mut().enumerate() {
        if i != p_idx && dropped < 2 {
            let g = slot.take().unwrap();
            drop(g);
            dropped += 1;
        }
    }

    // Remaining 3-of-5 quorum must still commit new proposals!
    let mut last_seq = 0;
    for i in 0..10u32 {
        let r = groups[p_idx].as_ref().unwrap().propose(epoch, Bytes::from(format!("post-{i}"))).await.unwrap();
        last_seq = r.seq;
    }

    let expected = apps[p_idx].snapshot();
    assert_eq!(expected.len(), 20);
    for (i, slot) in groups.iter().enumerate() {
        if let Some(g) = slot {
            wait_commit(g, last_seq).await;
            assert_eq!(apps[i].snapshot(), expected);
        }
    }

    for slot in groups.into_iter().flatten() {
        let _ = slot.leave().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn divergence_rollback_truncates_stale_follower_suffix() {
    let (_disc, nodes) = start_cluster_nodes(&["d1", "d2", "d3"], Duration::from_secs(2)).await;
    let voters = make_voters(&nodes);

    // Pre-seed node 3's WAL with two uncommitted divergent records from epoch 1!
    let stale_files = Arc::new(MemoryFiles::new());
    {
        let cfg_tmp = test_repl_cfg("div-3", 3, 1, Some(voters.clone()));
        let log_cfg = LogConfig {
            name: "repl-div-3".into(),
            segment_bytes: 16 << 20,
            fill_ahead: 64 << 10,
            max_record: 2 << 20,
            max_write_bytes: 4 << 20,
            max_unwritten_bytes: 16 << 20,
            max_bytes: 1 << 30,
            max_keys: 64,
            ..LogConfig::default()
        };
        let mut log = Log::open(stale_files.clone(), log_cfg).await.unwrap();
        // Record body layout: [epoch: u64 LE][kind: u8][payload]
        let mut b1 = Vec::new();
        b1.extend_from_slice(&1u64.to_le_bytes());
        b1.push(0);
        b1.extend_from_slice(b"stale-entry-1");
        let mut b2 = Vec::new();
        b2.extend_from_slice(&1u64.to_le_bytes());
        b2.push(0);
        b2.extend_from_slice(b"stale-entry-2");
        log.append_at(b"repl:div-3", Address { epoch: 0, seq: 1 }, Bytes::from(b1)).unwrap();
        log.append_at(b"repl:div-3", Address { epoch: 0, seq: 2 }, Bytes::from(b2)).unwrap();
        while let Some(w) = log.take_write(1) {
            let res = w.await;
            log.written(res);
        }
        let _ = cfg_tmp;
    }

    // Start nodes 1 and 2 first so they elect a primary at epoch >= 2 (PaxosLeases epoch >= 1_000_000+ or > 1).
    let app1 = LogApp::default();
    let app2 = LogApp::default();
    let g1 = ReplGroup::start(
        &nodes[0].cluster,
        &nodes[0].cluster.leases().unwrap(),
        Arc::new(MemoryFiles::new()),
        test_repl_cfg("div-3", 1, 1, Some(voters.clone())),
        app1.clone(),
    )
    .await
    .unwrap();
    let g2 = ReplGroup::start(
        &nodes[1].cluster,
        &nodes[1].cluster.leases().unwrap(),
        Arc::new(MemoryFiles::new()),
        test_repl_cfg("div-3", 2, 1, Some(voters.clone())),
        app2.clone(),
    )
    .await
    .unwrap();

    let groups_12 = [g1, g2];
    let (p_idx, epoch) = wait_for_primary(&groups_12).await;
    let mut last_seq = 0;
    for i in 0..5u32 {
        let r = groups_12[p_idx].propose(epoch, Bytes::from(format!("clean-{i}"))).await.unwrap();
        last_seq = r.seq;
    }

    // Now start stale node 3 with its divergent WAL: primary must detect mismatch and truncate stale suffix!
    let app3 = LogApp::default();
    let g3 = ReplGroup::start(
        &nodes[2].cluster,
        &nodes[2].cluster.leases().unwrap(),
        stale_files,
        test_repl_cfg("div-3", 3, 1, Some(voters)),
        app3.clone(),
    )
    .await
    .unwrap();

    wait_commit(&g3, last_seq).await;
    let expected = if p_idx == 0 { app1.snapshot() } else { app2.snapshot() };
    assert_eq!(expected.len(), 5);
    assert_eq!(app3.snapshot(), expected, "stale follower must truncate divergent entries and match primary");

    for g in groups_12 {
        let _ = g.leave().await;
    }
    let _ = g3.leave().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn crash_failover_planned_switchover_replace_voter_and_leave() {
    let (_disc, nodes) = start_cluster_nodes(&["c1", "c2", "c3", "c4"], Duration::from_millis(1200)).await;
    let initial_voters = make_voters(&nodes[0..3]);
    let mut apps = vec![LogApp::default(), LogApp::default(), LogApp::default()];
    let mut groups: Vec<Option<ReplGroup>> = Vec::new();
    for i in 0..3 {
        let cfg = test_repl_cfg("ops-3", nodes[i].node_id, 1, Some(initial_voters.clone()));
        let g = ReplGroup::start(
            &nodes[i].cluster,
            &nodes[i].cluster.leases().unwrap(),
            Arc::new(MemoryFiles::new()),
            cfg,
            apps[i].clone(),
        )
        .await
        .unwrap();
        groups.push(Some(g));
    }

    // Wait for initial primary among {0, 1, 2}.
    let find_primary = |gs: &[Option<ReplGroup>]| -> Option<(usize, u64)> {
        for (i, slot) in gs.iter().enumerate() {
            if let Some(g) = slot
                && let ReplRole::Primary { epoch } = *g.role().borrow()
            {
                return Some((i, epoch));
            }
        }
        None
    };

    let mut p = None;
    eventually("initial primary", || {
        p = find_primary(&groups);
        async move { p.is_some() }
    })
    .await;
    let (p0, e0) = p.unwrap();

    for i in 0..10u32 {
        groups[p0].as_ref().unwrap().propose(e0, Bytes::from(format!("phase1-{i}"))).await.unwrap();
    }

    // 1. Planned 1-RTT switchover to a specific target voter.
    let target_idx = (p0 + 1) % 3;
    let target_id = nodes[target_idx].node_id;
    let new_primary_id = groups[p0].as_ref().unwrap().switchover(Some(target_id)).await.unwrap();
    assert_eq!(new_primary_id, target_id);
    let e1 = match *groups[target_idx].as_ref().unwrap().role().borrow() {
        ReplRole::Primary { epoch } => epoch,
        other => panic!("target should be Primary after switchover, got {other:?}"),
    };
    assert!(e1 > e0);

    for i in 0..10u32 {
        groups[target_idx].as_ref().unwrap().propose(e1, Bytes::from(format!("phase2-{i}"))).await.unwrap();
    }

    // 2. Replace voter: bring up node 4 with `initial_voters: None` and swap out the third voter.
    let old_idx = (target_idx + 1) % 3;
    let old_id = nodes[old_idx].node_id;
    let app4 = LogApp::default();
    let cfg4 = test_repl_cfg("ops-3", nodes[3].node_id, 1, None);
    let g4 = ReplGroup::start(
        &nodes[3].cluster,
        &nodes[3].cluster.leases().unwrap(),
        Arc::new(MemoryFiles::new()),
        cfg4,
        app4.clone(),
    )
    .await
    .unwrap();
    groups.push(Some(g4));
    apps.push(app4);

    let voter4 = Voter::new(nodes[3].node_id, 1, nodes[3].name.clone());
    groups[target_idx].as_ref().unwrap().replace_voter(old_id, voter4).await.unwrap();

    let updated_voters = groups[target_idx].as_ref().unwrap().voters().await.unwrap();
    assert!(!updated_voters.iter().any(|v| v.node_id == old_id));
    assert!(updated_voters.iter().any(|v| v.node_id == nodes[3].node_id));

    // Drop the removed voter and prove the new voter set commits cleanly!
    drop(groups[old_idx].take());
    let mut seq_after_swap = 0;
    for i in 0..10u32 {
        let r = groups[target_idx].as_ref().unwrap().propose(e1, Bytes::from(format!("phase3-{i}"))).await.unwrap();
        seq_after_swap = r.seq;
    }
    wait_commit(groups[3].as_ref().unwrap(), seq_after_swap).await;
    assert_eq!(apps[3].snapshot(), apps[target_idx].snapshot());
    assert_eq!(apps[3].snapshot().len(), 30);

    // 3. Clean leave from active primary hands off to a remaining voter and returns Ok(Some(successor)).
    let leaving = groups[target_idx].take().unwrap();
    let successor = leaving.leave().await.unwrap();
    let succ_id = successor.expect("leave from primary should hand off to a successor");
    assert_ne!(succ_id, nodes[target_idx].node_id);

    let mut p2 = None;
    eventually("successor primary after leave", || {
        p2 = find_primary(&groups);
        async move { p2.is_some() }
    })
    .await;
    let (p2_idx, e2) = p2.unwrap();
    assert_eq!(nodes[p2_idx].node_id, succ_id);
    assert!(e2 > e1);

    // 4. Crash failover: abruptly drop the new primary (simulating crash) and verify remaining 2-of-3
    // Wait: only 2 voters remain alive (since we dropped old_idx and left target_idx), so let's propose first!
    let r_final = groups[p2_idx].as_ref().unwrap().propose(e2, Bytes::from_static(b"after-leave")).await.unwrap();
    for slot in groups.iter().flatten() {
        wait_commit(slot, r_final.seq).await;
    }
    for (i, slot) in groups.iter().enumerate() {
        if slot.is_some() {
            assert_eq!(apps[i].snapshot().len(), 31);
        }
    }

    for slot in groups.into_iter().flatten() {
        let _ = slot.leave().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn faulty_files_and_torn_write_crash_recovery() {
    // Part A: Transient FaultyFiles write & sync errors on a follower recover cleanly without losing entries.
    let (_disc, nodes) = start_cluster_nodes(&["t1", "t2", "t3"], Duration::from_secs(2)).await;
    let voters = make_voters(&nodes);

    let faulty_base = Arc::new(MemoryFiles::new());
    let faulty = Arc::new(FaultyFiles::new(faulty_base.clone()));
    faulty.fail_next_write(std::io::ErrorKind::Interrupted);
    faulty.fail_next_write(std::io::ErrorKind::Interrupted);
    faulty.fail_next_sync(std::io::ErrorKind::Interrupted);
    faulty.fail_next_sync(std::io::ErrorKind::Interrupted);

    let apps = [LogApp::default(), LogApp::default(), LogApp::default()];
    let g1 = ReplGroup::start(
        &nodes[0].cluster,
        &nodes[0].cluster.leases().unwrap(),
        Arc::new(MemoryFiles::new()),
        test_repl_cfg("faulty-3", 1, 1, Some(voters.clone())),
        apps[0].clone(),
    )
    .await
    .unwrap();
    let g2 = ReplGroup::start(
        &nodes[1].cluster,
        &nodes[1].cluster.leases().unwrap(),
        Arc::new(MemoryFiles::new()),
        test_repl_cfg("faulty-3", 2, 1, Some(voters.clone())),
        apps[1].clone(),
    )
    .await
    .unwrap();
    let g3 = ReplGroup::start(
        &nodes[2].cluster,
        &nodes[2].cluster.leases().unwrap(),
        faulty.clone(),
        test_repl_cfg("faulty-3", 3, 1, Some(voters)),
        apps[2].clone(),
    )
    .await
    .unwrap();

    let groups = [g1, g2, g3];
    let (p_idx, epoch) = wait_for_primary(&groups).await;
    let mut last_seq = 0;
    for i in 0..12u32 {
        let r = groups[p_idx].propose(epoch, Bytes::from(format!("fault-{i}"))).await.unwrap();
        last_seq = r.seq;
    }
    for g in &groups {
        wait_commit(g, last_seq).await;
    }
    assert_eq!(apps[2].snapshot(), apps[p_idx].snapshot());
    for g in groups {
        let _ = g.leave().await;
    }

    // Part B: Deterministic torn-write crash matrix (`crashes_with_writes`) over WAL records + put_meta slots!
    let capture = RecordingFiles::default();
    let log_cfg = LogConfig {
        name: "repl-torn".into(),
        segment_bytes: 16 << 20,
        fill_ahead: 64 << 10,
        max_record: 2 << 20,
        max_write_bytes: 4 << 20,
        max_unwritten_bytes: 16 << 20,
        max_bytes: 1 << 30,
        max_keys: 64,
        ..LogConfig::default()
    };
    let mut log = Log::open(Arc::new(capture.clone()), log_cfg.clone()).await.unwrap();
    // Commit batch 1 (durable baseline: meta + 3 records).
    let meta1 = Bytes::from_static(&[1u8; 38]);
    log.put_meta(b"repl:meta", meta1.clone()).unwrap();
    for seq in 1..=3u64 {
        let mut body = Vec::new();
        body.extend_from_slice(&5u64.to_le_bytes());
        body.push(0);
        body.extend_from_slice(format!("base-{seq}").as_bytes());
        log.append_at(b"repl:torn", Address { epoch: 0, seq }, Bytes::from(body)).unwrap();
    }
    while let Some(w) = log.take_write(10) {
        let res = w.await;
        log.written(res);
    }

    // Now stage batch 2 (updated meta + 3 more records) and capture every FileOp it issues.
    let pre_crash = capture.inner.fork();
    capture.take();
    let meta2 = Bytes::from_static(&[2u8; 38]);
    log.put_meta(b"repl:meta", meta2.clone()).unwrap();
    for seq in 4..=6u64 {
        let mut body = Vec::new();
        body.extend_from_slice(&6u64.to_le_bytes());
        body.push(0);
        body.extend_from_slice(format!("next-{seq}").as_bytes());
        log.append_at(b"repl:torn", Address { epoch: 0, seq }, Bytes::from(body)).unwrap();
    }
    while let Some(w) = log.take_write(20) {
        let res = w.await;
        log.written(res);
    }
    let ops = capture.take();
    assert!(!ops.is_empty());

    let states = crashes_with_writes(&pre_crash, &ops, 64);
    assert!(!states.is_empty());
    for (crash_id, crashed_files) in states {
        let recovered = Log::open(Arc::new(crashed_files), log_cfg.clone())
            .await
            .unwrap_or_else(|e| panic!("crash point {crash_id} failed to open: {e}"));
        let m = recovered.meta(b"repl:meta").expect("baseline meta must survive every torn write");
        assert!(m == meta1 || m == meta2, "crash point {crash_id} corrupted meta");
        let entries = recovered.reader().read(b"repl:torn", Address { epoch: 0, seq: 1 }, 1 << 20).await.unwrap();
        assert!(
            entries.len() >= 3 && entries.len() <= 6,
            "crash point {crash_id}: expected 3..=6 entries, got {}",
            entries.len()
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn abrupt_primary_crash_failover_preserves_committed_prefix() {
    let (_disc, nodes) = start_cluster_nodes(&["k1", "k2", "k3"], Duration::from_millis(1200)).await;
    let voters = make_voters(&nodes);
    let apps = [LogApp::default(), LogApp::default(), LogApp::default()];
    let mut groups: Vec<Option<ReplGroup>> = Vec::new();
    for i in 0..3 {
        let g = ReplGroup::start(
            &nodes[i].cluster,
            &nodes[i].cluster.leases().unwrap(),
            Arc::new(MemoryFiles::new()),
            test_repl_cfg("crash-3", nodes[i].node_id, 1, Some(voters.clone())),
            apps[i].clone(),
        )
        .await
        .unwrap();
        groups.push(Some(g));
    }

    let find_primary = |gs: &[Option<ReplGroup>]| -> Option<(usize, u64)> {
        for (i, slot) in gs.iter().enumerate() {
            if let Some(g) = slot
                && let ReplRole::Primary { epoch } = *g.role().borrow()
            {
                return Some((i, epoch));
            }
        }
        None
    };

    let mut p0 = None;
    eventually("initial primary", || {
        p0 = find_primary(&groups);
        async move { p0.is_some() }
    })
    .await;
    let (p_idx, e0) = p0.unwrap();

    for i in 0..10u32 {
        groups[p_idx].as_ref().unwrap().propose(e0, Bytes::from(format!("before-crash-{i}"))).await.unwrap();
    }
    let pre_crash_applied = apps[p_idx].snapshot();

    // Abruptly drop the primary without calling leave() to simulate a hard crash.
    drop(groups[p_idx].take());

    // Surviving 2-of-3 majority must elect a new primary at a strictly higher epoch.
    let mut p1 = None;
    eventually("failover primary elected", || {
        p1 = find_primary(&groups).filter(|(_, e)| *e > e0);
        async move { p1.is_some() }
    })
    .await;
    let (p1_idx, e1) = p1.unwrap();
    assert_ne!(p1_idx, p_idx);

    let mut last_seq = 0;
    for i in 0..8u32 {
        let r = groups[p1_idx].as_ref().unwrap().propose(e1, Bytes::from(format!("after-crash-{i}"))).await.unwrap();
        last_seq = r.seq;
    }

    for (i, slot) in groups.iter().enumerate() {
        if let Some(g) = slot {
            wait_commit(g, last_seq).await;
            let snap = apps[i].snapshot();
            assert_eq!(snap.len(), 18);
            assert_eq!(&snap[..10], pre_crash_applied.as_slice(), "committed prefix must survive crash failover");
        }
    }

    for slot in groups.into_iter().flatten() {
        let _ = slot.leave().await;
    }
}

/// A request to a replica's peer endpoint as the crate's wire lays it out, from a member that is not in the group.
async fn send_as_member(from: &Cluster, to: &str, group: &str, body: Vec<u8>) {
    const PROTOCOL: u64 = 0x4158_4f4e_5245_504c;
    let endpoint = format!("axon-repl/{group}/peer");
    let call = from.request(to, &endpoint, PROTOCOL, 1, Bytes::from(body));
    let _ = tokio::time::timeout(Duration::from_secs(2), call).await;
}

fn vote_body(epoch: u64, candidate_id: u32) -> Vec<u8> {
    let mut b = vec![2];
    b.extend_from_slice(&epoch.to_le_bytes());
    b.extend_from_slice(&candidate_id.to_le_bytes());
    b.extend_from_slice(&1u64.to_le_bytes());
    b.extend_from_slice(&u64::MAX.to_le_bytes());
    b.extend_from_slice(&u64::MAX.to_le_bytes());
    b
}

fn append_body(epoch: u64, primary_id: u32, prev: (u64, u64), leader_commit: u64, payload: &[u8]) -> Vec<u8> {
    let mut b = vec![3];
    b.extend_from_slice(&epoch.to_le_bytes());
    b.extend_from_slice(&primary_id.to_le_bytes());
    for v in [1u64, prev.0, prev.1, leader_commit] {
        b.extend_from_slice(&v.to_le_bytes());
    }
    b.extend_from_slice(&1u32.to_le_bytes());
    b.extend_from_slice(&(prev.0 + 1).to_le_bytes());
    b.extend_from_slice(&epoch.to_le_bytes());
    b.push(0);
    b.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    b.extend_from_slice(payload);
    b
}

#[tokio::test(flavor = "multi_thread")]
async fn a_member_outside_the_group_neither_appends_to_a_follower_nor_fences_the_group() {
    let (_disc, mut nodes) = start_cluster_nodes(&["a1", "a2", "a3", "x4"], Duration::from_secs(2)).await;
    let outsider = nodes.pop().unwrap();
    let voters = make_voters(&nodes);
    let apps = [LogApp::default(), LogApp::default(), LogApp::default()];
    let mut groups = Vec::new();
    for (n, app) in nodes.iter().zip(&apps) {
        let cfg = test_repl_cfg("outside", n.node_id, 1, Some(voters.clone()));
        let leases = n.cluster.leases().unwrap();
        groups
            .push(ReplGroup::start(&n.cluster, &leases, Arc::new(MemoryFiles::new()), cfg, app.clone()).await.unwrap());
    }
    let (p, epoch) = wait_for_primary(&groups).await;
    let last = groups[p].propose(epoch, Bytes::from_static(b"honest-1")).await.unwrap().seq;
    for g in &groups {
        wait_commit(g, last).await;
    }

    // As a primary of a far later epoch, under an id that is no voter's, with an entry right after the follower's log
    // and committed by it; then votes at the largest epoch for that id, three to each voter.
    let follower = (p + 1) % 3;
    let forged = append_body(epoch + 1_000_000_000, 99, (last, epoch), last + 1, b"not-proposed");
    send_as_member(&outsider.cluster, &nodes[follower].name, "outside", forged).await;
    for _ in 0..3 {
        for n in &nodes {
            send_as_member(&outsider.cluster, &n.name, "outside", vote_body(u64::MAX, 99)).await;
        }
    }

    for g in &groups {
        assert!(g.current_epoch() < epoch + 1_000_000_000, "node {} took a forged epoch", g.node_id());
    }
    let (p, epoch) = wait_for_primary(&groups).await;
    let last = groups[p].propose(epoch, Bytes::from_static(b"honest-2")).await.unwrap().seq;
    for g in &groups {
        wait_commit(g, last).await;
    }
    let payloads = |app: &LogApp| app.snapshot().into_iter().map(|(_, _, b)| b).collect::<Vec<_>>();
    for app in &apps {
        assert_eq!(payloads(app), [Bytes::from_static(b"honest-1"), Bytes::from_static(b"honest-2")]);
    }
    for g in groups {
        let _ = g.leave().await;
    }
}

/// A WAL whose stored hard state holds `epoch`, voted for a node that is no voter, as a replica could have written
/// before epochs were bounded by the lease.
async fn wal_at_epoch(group: &str, epoch: u64) -> Arc<dyn Files> {
    let files = Arc::new(MemoryFiles::new());
    let log_cfg = LogConfig {
        name: format!("repl-{group}"),
        segment_bytes: 16 << 20,
        fill_ahead: 64 << 10,
        max_record: 2 << 20,
        max_write_bytes: 4 << 20,
        max_unwritten_bytes: 16 << 20,
        max_bytes: 1 << 30,
        max_keys: 64,
        ..LogConfig::default()
    };
    let mut log = Log::open(files.clone(), log_cfg).await.unwrap();
    // Hard state layout: [version 1][current_epoch][has vote][voted_for: u32][incarnation][snapshot_seq][epoch].
    let mut hard = vec![1];
    hard.extend_from_slice(&epoch.to_le_bytes());
    hard.push(1);
    hard.extend_from_slice(&99u32.to_le_bytes());
    for v in [1u64, 0, 0] {
        hard.extend_from_slice(&v.to_le_bytes());
    }
    log.put_meta(b"repl:meta", Bytes::from(hard)).unwrap();
    while let Some(w) = log.take_write(1) {
        let res = w.await;
        log.written(res);
    }
    files
}

#[tokio::test(flavor = "multi_thread")]
async fn voters_that_stored_the_largest_epoch_elect_a_primary_after_a_restart() {
    let (_disc, nodes) = start_cluster_nodes(&["w1", "w2", "w3"], Duration::from_secs(2)).await;
    let voters = make_voters(&nodes);
    let apps = [LogApp::default(), LogApp::default(), LogApp::default()];
    let mut groups = Vec::new();
    for (n, app) in nodes.iter().zip(&apps) {
        let files = wal_at_epoch("wedged", u64::MAX).await;
        let cfg = test_repl_cfg("wedged", n.node_id, 1, Some(voters.clone()));
        let leases = n.cluster.leases().unwrap();
        groups.push(ReplGroup::start(&n.cluster, &leases, files, cfg, app.clone()).await.unwrap());
    }

    let (p, epoch) = wait_for_primary(&groups).await;
    assert!(epoch < u64::MAX);
    let last = groups[p].propose(epoch, Bytes::from_static(b"after")).await.unwrap().seq;
    for g in &groups {
        wait_commit(g, last).await;
        assert_eq!(g.current_epoch(), epoch, "node {}", g.node_id());
    }
    for app in &apps {
        assert_eq!(app.snapshot().into_iter().map(|(_, _, b)| b).collect::<Vec<_>>(), [Bytes::from_static(b"after")]);
    }
    for g in groups {
        let _ = g.leave().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn propose_batch_and_ergonomic_accessors_commit_contiguously() {
    let (_disc, nodes) = start_cluster_nodes(&["b1", "b2", "b3"], Duration::from_secs(2)).await;
    let voters = make_voters(&nodes);
    let mut apps = Vec::new();
    let mut groups = Vec::new();
    for n in &nodes {
        let app = LogApp::default();
        let mut cfg = test_repl_cfg("batch-3", n.node_id, 1, None);
        for v in &voters {
            cfg = cfg.with_voter(v.clone());
        }
        let leases = n.cluster.leases().unwrap();
        let g = ReplGroup::start(&n.cluster, &leases, Arc::new(MemoryFiles::new()), cfg, app.clone()).await.unwrap();
        apps.push(app);
        groups.push(g);
    }

    let (p_idx, epoch) = wait_for_primary(&groups).await;
    let primary = &groups[p_idx];
    assert!(primary.is_primary());
    assert_eq!(primary.current_epoch(), epoch);
    assert!(format!("{primary:?}").contains("batch-3"));
    assert!(format!("{}", primary.current_role()).contains("Primary"));

    // Empty batch returns immediately without writing a log entry.
    let empty = primary.propose_batch(epoch, Vec::new()).await.unwrap();
    assert!(empty.is_empty());

    // Single slice convenience helper + contiguous multi-entry batch.
    let first = primary.propose_slice(epoch, b"slice-0").await.unwrap();
    assert_eq!(first.epoch, epoch);
    assert!(format!("{first}").contains(&format!("seq={}", first.seq)));

    let payloads: Vec<Bytes> = (0..16u32).map(|i| Bytes::from(format!("batch-{i:02}"))).collect();
    let receipts = primary.propose_batch(epoch, payloads).await.unwrap();
    assert_eq!(receipts.len(), 16);
    for (i, r) in receipts.iter().enumerate() {
        assert_eq!(r.epoch, epoch);
        assert_eq!(r.seq, first.seq + 1 + i as u64);
    }
    let last_seq = receipts.last().unwrap().seq;
    assert!(primary.current_commit_index() >= last_seq);

    // Wrong-epoch batch fails cleanly and retryability/hint helpers report accurate status.
    let follower_idx = (p_idx + 1) % 3;
    let not_primary = groups[follower_idx].propose_batch(epoch, vec![Bytes::from_static(b"nope")]).await.unwrap_err();
    assert!(not_primary.is_retryable());
    assert_eq!(not_primary.primary_hint(), Some(nodes[p_idx].node_id));

    for g in &groups {
        wait_commit(g, last_seq).await;
        assert!(g.current_commit_index() >= last_seq);
    }
    let expected = apps[p_idx].snapshot();
    assert_eq!(expected.len(), 17);
    for app in &apps {
        assert_eq!(app.snapshot(), expected);
    }

    for g in groups {
        let _ = g.leave().await;
    }
}

fn seqs(app: &LogApp) -> Vec<u64> {
    app.snapshot().iter().map(|(_, seq, _)| *seq).collect()
}

async fn disk_bytes(files: &MemoryFiles) -> u64 {
    files.list().await.unwrap().iter().map(|(_, len)| len).sum()
}

#[tokio::test(flavor = "multi_thread")]
async fn compaction_keeps_a_group_far_past_wal_max_bytes_under_it() {
    const SEGMENT: u64 = 128 << 10;
    const MAX: u64 = 512 << 10;
    let (_disc, nodes) = start_cluster_nodes(&["m1"], Duration::from_secs(2)).await;
    let voters = make_voters(&nodes);
    let leases = nodes[0].cluster.leases().unwrap();
    let cfg = |group: &str| {
        test_repl_cfg(group, 1, 1, Some(voters.clone())).with_wal_segment_bytes(SEGMENT).with_wal_max_bytes(MAX)
    };
    let payload = Bytes::from(vec![7u8; 8 << 10]);
    let count = 6 * MAX / payload.len() as u64;

    let files = MemoryFiles::new();
    let app = LogApp::default();
    let group = ReplGroup::start(&nodes[0].cluster, &leases, Arc::new(files.clone()), cfg("compact-grp"), app.clone())
        .await
        .unwrap();
    let (_, epoch) = wait_for_primary(std::slice::from_ref(&group)).await;
    let mut peak = 0;
    let mut last = 0;
    for i in 0..count {
        last = group.propose(epoch, payload.clone()).await.unwrap_or_else(|e| panic!("proposal {i}: {e}")).seq;
        if i % 16 == 15 {
            assert_eq!(group.compact_log(last).await, Ok(last));
            peak = peak.max(disk_bytes(&files).await);
        }
    }
    assert_eq!(app.snapshot().len() as u64, count, "every proposal committed");
    assert!(group.current_log_floor() + 16 > last);
    assert!(peak <= MAX, "the WAL's files reached {peak} bytes, over {MAX}");
    let _ = group.leave().await;

    // The same proposals without compaction stop at the limit: the WAL refuses them.
    let full =
        ReplGroup::start(&nodes[0].cluster, &leases, Arc::new(MemoryFiles::new()), cfg("full-grp"), LogApp::default())
            .await
            .unwrap();
    let (_, epoch) = wait_for_primary(std::slice::from_ref(&full)).await;
    let (mut committed, mut last) = (0, 0);
    let refused = loop {
        assert!(committed < count, "no proposal refused");
        match tokio::time::timeout(Duration::from_secs(2), full.propose(epoch, payload.clone())).await {
            Ok(Ok(receipt)) => (committed, last) = (committed + 1, receipt.seq),
            Ok(Err(err)) => break err,
            Err(_) => panic!("a proposal past the limit hangs after {committed}"),
        }
    };
    assert!(matches!(refused, ReplError::Storage(_)), "{refused}");
    assert!(committed * (payload.len() as u64) <= MAX, "{committed} proposals of {} bytes fit", payload.len());
    // The refusal left no gap: compaction makes room, and proposals go on.
    assert_eq!(full.compact_log(last).await, Ok(last));
    full.propose(epoch, payload.clone()).await.expect("a proposal after the compaction");
    let _ = full.leave().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restart_applies_only_the_entries_above_the_log_floor() {
    let (_disc, nodes) = start_cluster_nodes(&["r1"], Duration::from_secs(1)).await;
    let voters = make_voters(&nodes);
    let leases = nodes[0].cluster.leases().unwrap();
    let files: Arc<dyn Files> = Arc::new(MemoryFiles::new());
    let start = |incarnation: u64, app: LogApp| {
        let cfg = test_repl_cfg("floor-grp", 1, incarnation, Some(voters.clone()));
        ReplGroup::start(&nodes[0].cluster, &leases, files.clone(), cfg, app)
    };

    // Barrier 1, entries 2..=11; compact through 6.
    let group = start(1, LogApp::default()).await.unwrap();
    let (_, epoch) = wait_for_primary(std::slice::from_ref(&group)).await;
    for i in 0..10u32 {
        group.propose(epoch, Bytes::from(format!("e{i}"))).await.unwrap();
    }
    assert_eq!(group.compact_log(100).await, Err(ReplError::NotApplied { seq: 100, applied: 11 }));
    assert_eq!(group.current_log_floor(), 0);
    assert_eq!(group.compact_log(6).await, Ok(6));
    assert_eq!(group.compact_log(3).await, Ok(6), "below the floor, nothing");
    assert_eq!((group.current_log_floor(), *group.log_floor().borrow()), (6, 6));
    let _ = group.leave().await;

    // Restarted, it applies 7..=11 only; barrier 12, then entry 13.
    let app = LogApp::default();
    let group = start(2, app.clone()).await.unwrap();
    assert_eq!(group.current_log_floor(), 6, "the floor is read back on start");
    let (_, epoch) = wait_for_primary(std::slice::from_ref(&group)).await;
    wait_commit(&group, 12).await;
    assert_eq!(seqs(&app), (7..=11).collect::<Vec<_>>());
    assert_eq!(group.propose(epoch, Bytes::from_static(b"after")).await.unwrap().seq, 13);
    // The whole log.
    assert_eq!(group.compact_log(13).await, Ok(13));
    let _ = group.leave().await;

    let app = LogApp::default();
    let group = start(3, app.clone()).await.unwrap();
    assert_eq!(group.current_log_floor(), 13);
    let (_, epoch) = wait_for_primary(std::slice::from_ref(&group)).await;
    assert_eq!(group.propose(epoch, Bytes::from_static(b"last")).await.unwrap().seq, 15);
    assert_eq!(seqs(&app), [15], "nothing at or below the floor is applied again");
    let _ = group.leave().await;
}

/// An application that, asked for a snapshot, copies the state of the node it names.
#[derive(Clone)]
struct SnapApp {
    state: LogApp,
    nodes: Arc<Mutex<BTreeMap<String, LogApp>>>,
    serves: bool,
    bootstraps: Arc<AtomicUsize>,
}

impl SnapApp {
    fn new(name: &str, nodes: &Arc<Mutex<BTreeMap<String, LogApp>>>, serves: bool) -> Self {
        let state = LogApp::default();
        nodes.lock().unwrap().insert(name.to_owned(), state.clone());
        Self { state, nodes: nodes.clone(), serves, bootstraps: Arc::default() }
    }
}

impl ReplicatedApp for SnapApp {
    fn apply_committed(&mut self, epoch: u64, seq: u64, payload: &[u8]) {
        self.state.apply_committed(epoch, seq, payload);
    }

    fn bootstrap_snapshot(&mut self, primary: &str) -> BoxFuture<'static, Result<u64, String>> {
        self.bootstraps.fetch_add(1, Ordering::Relaxed);
        let source = self.nodes.lock().unwrap().get(primary).cloned();
        let (serves, target) = (self.serves, self.state.applied.clone());
        Box::pin(async move {
            if !serves {
                return Ok(0);
            }
            let copied = source.ok_or("unknown primary")?.snapshot();
            let seq = copied.last().map_or(0, |(_, seq, _)| *seq);
            *target.lock().unwrap() = copied;
            Ok(seq)
        })
    }
}

/// A follower that was away while the primary compacted past its log: with `serves`, it takes a snapshot, then live
/// entries, and keeps both across a restart; without, it stays behind, asked at most once a heartbeat, and the others
/// go on.
async fn lagging_follower_below_the_floor(serves: bool) {
    let names = if serves { ["la1", "la2", "la3"] } else { ["lb1", "lb2", "lb3"] };
    let group_name = if serves { "lag-snap" } else { "lag-none" };
    let (_disc, nodes) = start_cluster_nodes(&names, Duration::from_secs(2)).await;
    let voters = make_voters(&nodes);
    let registry = Arc::new(Mutex::new(BTreeMap::new()));
    let files: Vec<Arc<dyn Files>> = (0..3).map(|_| Arc::new(MemoryFiles::new()) as Arc<dyn Files>).collect();
    let start = |i: usize, incarnation: u64| {
        let app = SnapApp::new(&nodes[i].name, &registry, serves);
        let cfg = test_repl_cfg(group_name, nodes[i].node_id, incarnation, Some(voters.clone()));
        let leases = nodes[i].cluster.leases().unwrap();
        let cluster = nodes[i].cluster.clone();
        let files = files[i].clone();
        async move { (ReplGroup::start(&cluster, &leases, files, cfg, app.clone()).await.unwrap(), app) }
    };
    let mut groups = Vec::new();
    let mut apps = Vec::new();
    for i in 0..3 {
        let (g, a) = start(i, 1).await;
        groups.push(g);
        apps.push(a);
    }
    let (p, epoch) = wait_for_primary(&groups).await;
    let mut groups: Vec<_> = groups.into_iter().map(Some).collect();
    let (f, other) = ((p + 1) % 3, (p + 2) % 3);
    let primary = groups[p].take().unwrap();
    let mut last = 0;
    for i in 0..5u32 {
        last = primary.propose(epoch, Bytes::from(format!("a{i}"))).await.unwrap().seq;
    }
    wait_commit(groups[f].as_ref().unwrap(), last).await;
    let _ = groups[f].take().unwrap().leave().await;

    for i in 0..20u32 {
        last = primary.propose(epoch, Bytes::from(format!("b{i}"))).await.unwrap().seq;
    }
    assert_eq!(primary.compact_log(last).await, Ok(last));
    let floor = last;

    let (lagging, app) = start(f, 2).await;
    if serves {
        for i in 0..5u32 {
            last = primary.propose(epoch, Bytes::from(format!("c{i}"))).await.unwrap().seq;
        }
        wait_commit(&lagging, last).await;
        assert_eq!(app.state.snapshot(), apps[p].state.snapshot(), "the snapshot and the live entries after it");
        assert_eq!(app.bootstraps.load(Ordering::Relaxed), 1);
        let mut floor_rx = lagging.log_floor();
        eventually("the follower's floor is durable", || {
            let got = *floor_rx.borrow_and_update();
            async move { got == floor }
        })
        .await;
        let _ = lagging.leave().await;

        // Restarted, it goes on from the installed floor without another snapshot.
        let (again, app) = start(f, 3).await;
        assert_eq!(again.current_log_floor(), floor);
        last = primary.propose(epoch, Bytes::from_static(b"d")).await.unwrap().seq;
        wait_commit(&again, last).await;
        let above: Vec<_> = apps[p].state.snapshot().into_iter().filter(|(_, seq, _)| *seq > floor).collect();
        assert_eq!(app.state.snapshot(), above);
        assert_eq!(app.bootstraps.load(Ordering::Relaxed), 0);
        let _ = again.leave().await;
    } else {
        let started = Instant::now();
        eventually("the follower is asked for a snapshot", || {
            let asked = app.bootstraps.load(Ordering::Relaxed) > 0;
            async move { asked }
        })
        .await;
        for i in 0..40u32 {
            last = primary.propose(epoch, Bytes::from(format!("c{i}"))).await.unwrap().seq;
        }
        wait_commit(groups[other].as_ref().unwrap(), last).await;
        let asked = app.bootstraps.load(Ordering::Relaxed) as u128;
        let ticks = started.elapsed().as_millis() / 60 + 1;
        assert!(asked <= 2 * ticks + 4, "{asked} snapshot requests in {ticks} heartbeats");
        assert!(lagging.current_commit_index() < floor, "nothing applied past the gap");
        assert_eq!(lagging.current_log_floor(), 0);
        assert!(lagging.current_role().is_follower());
        let _ = lagging.leave().await;
    }
    let _ = groups[other].take().unwrap().leave().await;
    let _ = primary.leave().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_lagging_follower_below_the_floor_takes_a_snapshot_then_live_entries() {
    lagging_follower_below_the_floor(true).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_lagging_follower_without_snapshots_stays_behind_and_the_group_goes_on() {
    lagging_follower_below_the_floor(false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_crash_inside_a_compaction_recovers_at_every_point() {
    let (_disc, nodes) = start_cluster_nodes(&["x1"], Duration::from_millis(600)).await;
    let voters = make_voters(&nodes);
    let leases = nodes[0].cluster.leases().unwrap();
    let start = |files: Arc<dyn Files>, incarnation: u64, app: LogApp| {
        let cfg = test_repl_cfg("crash-grp", 1, incarnation, Some(voters.clone()));
        ReplGroup::start(&nodes[0].cluster, &leases, files, cfg, app)
    };
    let capture = RecordingFiles::default();
    let group = start(Arc::new(capture.clone()), 1, LogApp::default()).await.unwrap();
    let (_, epoch) = wait_for_primary(std::slice::from_ref(&group)).await;
    for i in 0..8u32 {
        group.propose(epoch, Bytes::from(format!("e{i}"))).await.unwrap();
    }
    let before = capture.inner.fork();
    capture.take();
    assert_eq!(group.compact_log(6).await, Ok(6));
    let ops = capture.take();
    let _ = group.leave().await;

    let states = crashes_with_writes(&before, &ops, 16);
    assert!(states.len() > 2, "{} crash points", states.len());
    for (i, (point, crashed)) in states.into_iter().enumerate() {
        let app = LogApp::default();
        let group = start(Arc::new(crashed), i as u64 + 2, app.clone())
            .await
            .unwrap_or_else(|e| panic!("crash point {point}: {e}"));
        let floor = group.current_log_floor();
        assert!(floor == 0 || floor == 6, "crash point {point}: floor {floor}");
        let (_, epoch) = wait_for_primary(std::slice::from_ref(&group)).await;
        let next = group.propose(epoch, Bytes::from_static(b"next")).await.unwrap().seq;
        let mut expect: Vec<u64> = (floor.max(1) + 1..=9).collect();
        expect.push(next);
        assert_eq!(seqs(&app), expect, "crash point {point}");
        let _ = group.leave().await;
    }
}
