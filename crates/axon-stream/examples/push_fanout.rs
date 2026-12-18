//! Multi-follower network stream push/follow fan-out benchmark over TCP loopback.
//! `cargo run --release -p axon-stream --features cluster --example push_fanout`
#![expect(clippy::disallowed_methods, reason = "a benchmark measures real time")]

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use axon::ActorSystem;
use axon_cluster::{Cluster, ClusterConfig, MemoryDiscovery};
use axon_net::SharedSecret;
use axon_stream::{DeliveryPolicy, StreamEvent, StreamKey, StreamNode, StreamNodeConfig, SubscribeOptions};
use bytes::Bytes;

async fn start_node(
    id: &str,
    role: &str,
    discovery: &MemoryDiscovery,
    upstream: Vec<BTreeMap<String, String>>,
) -> (ActorSystem, Cluster, StreamNode) {
    let mut transport = axon_net::Config::new(id, SharedSecret::new(*b"stream-bench-secret-01").unwrap());
    transport.allow_plaintext = true;
    transport.lanes.live.limits.outbound_bytes = 64 << 20;
    transport.lanes.live.limits.inbound_bytes = 64 << 20;
    let mut ccfg = ClusterConfig::new("127.0.0.1:0".parse().unwrap(), transport, discovery.clone());
    ccfg.labels.insert("role".into(), role.into());
    // Fast membership convergence for benchmark setup.
    ccfg.heartbeat_interval = Duration::from_millis(100);
    ccfg.heartbeat_grace = Duration::from_millis(400);
    let system = ActorSystem::builder().build().unwrap();
    let cluster = Cluster::start(&system, ccfg).await.unwrap();
    let mut scfg = StreamNodeConfig::new(upstream);
    // Short tick so benchmark reconciles immediately.
    scfg.tick = Duration::from_millis(20);
    scfg.core.hub.max_queued_bytes = 256 << 20;
    scfg.core.hub.max_queued_records = 4 << 20;
    scfg.core.branch.max_bytes = 64 << 20;
    scfg.core.branch.max_records = 1 << 20;
    scfg.core.store.max_bytes_per_stream = 256 << 20;
    scfg.core.store.max_records_per_stream = 1 << 20;
    let node = StreamNode::start(&cluster, scfg).await.unwrap();
    (system, cluster, node)
}

async fn bench_fanout(followers: usize, record_bytes: usize, batches: usize, batch_size: usize) {
    let discovery = MemoryDiscovery::new();
    let mut tier = BTreeMap::new();
    tier.insert("role".into(), "origin".into());

    let (_orig_sys, orig_cluster, origin) = start_node("origin", "origin", &discovery, vec![]).await;
    let key = StreamKey::new("bench", "feed");
    origin.open_stream(&key, 1, DeliveryPolicy::ReplayRequired).await.unwrap();

    let mut nodes = Vec::with_capacity(followers);
    for i in 0..followers {
        nodes.push(start_node(&format!("f{i}"), "follower", &discovery, vec![tier.clone()]).await);
    }
    let expected = followers + 1;
    orig_cluster.wait_view(|v| v.members.len() == expected).await.unwrap();
    for (_, c, _) in &nodes {
        c.wait_view(|v| v.members.len() == expected).await.unwrap();
    }

    let mut subs = Vec::with_capacity(followers);
    for (_, _, node) in &nodes {
        subs.push(
            node.subscribe(&key, {
                let mut o = SubscribeOptions::default();
                // Above the 164 MB the largest case publishes with no pause: a follower that runs late is then not
                // reset as a slow consumer. At 128 MiB, 8 runs of the 4096B cases in 25 ended that way.
                o.limits.max_bytes = 256 << 20;
                o.limits.max_records = 1 << 20;
                o.limits.max_events = 1 << 20;
                o
            })
            .unwrap(),
        );
    }

    let payload = Bytes::from(vec![7u8; record_bytes]);
    let mut ready = vec![false; followers];
    while !ready.iter().all(|&r| r) {
        let _ = origin.publish(&key, vec![payload.clone(); batch_size]);
        for (i, sub) in subs.iter_mut().enumerate() {
            if !ready[i]
                && let Ok(Some(StreamEvent::Batch(_))) =
                    tokio::time::timeout(Duration::from_millis(5), sub.next()).await
            {
                ready[i] = true;
            }
        }
    }

    let start_seq = origin.publish(&key, vec![payload.clone(); batch_size]).unwrap().sequence;
    for sub in &mut subs {
        loop {
            match sub.next().await {
                Some(StreamEvent::Batch(b)) if b.last() >= start_seq => break,
                Some(_) => continue,
                None => panic!("subscription closed during warmup"),
            }
        }
    }

    let target_records = (batches * batch_size) as u64;
    let end_seq = start_seq + target_records;
    let mut consumers = tokio::task::JoinSet::new();
    for mut sub in subs {
        consumers.spawn(async move {
            let mut got = 0u64;
            while let Some(ev) = sub.next().await {
                match ev {
                    StreamEvent::Batch(b) => {
                        got += b.len() as u64;
                        if b.last() >= end_seq {
                            break;
                        }
                    }
                    other if other.is_terminal() => panic!("follower ended early: {other:?} after {got} recs"),
                    _ => {}
                }
            }
            got
        });
    }

    let t0 = Instant::now();
    for i in 0..batches {
        loop {
            match origin.publish(&key, vec![payload.clone(); batch_size]) {
                Ok(_) => break,
                Err(_) => tokio::task::yield_now().await,
            }
        }
        if i % 256 == 255 {
            tokio::task::yield_now().await;
        }
    }
    let pub_secs = t0.elapsed().as_secs_f64();
    let mut delivered = 0u64;
    while let Some(res) = consumers.join_next().await {
        delivered += res.unwrap();
    }
    let total_secs = t0.elapsed().as_secs_f64();
    assert_eq!(delivered, target_records * followers as u64);
    println!(
        "push_fanout followers={followers:>2} rec={record_bytes:>4}B pub={:>9.0} rec/s  deliv={:>10.0} rec/s  mb/s={:>7.1}  wall={:>6.2}s",
        target_records as f64 / pub_secs,
        delivered as f64 / total_secs,
        (delivered as f64 * record_bytes as f64) / total_secs / 1e6,
        total_secs,
    );
}

#[tokio::main]
async fn main() {
    for &followers in &[1usize, 4, 8, 16] {
        bench_fanout(followers, 256, 20_000, 16).await;
    }
    for &followers in &[1usize, 4, 8] {
        bench_fanout(followers, 4096, 2_500, 16).await;
    }
}
