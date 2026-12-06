//! Integration tests for epoch-ordered publishing, response-aware ServiceRef failover,
//! NamedRef invalidation and custom retry policies, FallbackRef rolling upgrades,
//! scatter/broadcast RPC, and KeyedPipeline.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use axon::{Actor, ActorSystem, Context};
use axon_cluster::*;
use axon_testkit::eventually;
use bytes::{Buf, BufMut, Bytes, BytesMut};
use parking_lot::Mutex;
use tokio::time::Instant;

mod common;

#[derive(Clone, Debug, PartialEq, Eq)]
enum Op {
    Tag,
    Echo(u64),
    SoftRefuse,
    DropReply,
    Hold,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Resp {
    node: String,
    value: u64,
    soft_refused: bool,
    distrusted: bool,
}

struct TestApi;

impl WireProtocol for TestApi {
    type Message = Op;
    type Reply = Resp;
    const ID: u64 = 0x5151;
    const SCHEMA: u16 = 1;
    const NAME: &'static str = "test_api";

    fn encode(msg: Op) -> Result<Bytes, CallError> {
        let mut out = BytesMut::with_capacity(9);
        match msg {
            Op::Tag => out.put_u8(1),
            Op::Echo(v) => {
                out.put_u8(2);
                out.put_u64(v);
            }
            Op::SoftRefuse => out.put_u8(3),
            Op::DropReply => out.put_u8(4),
            Op::Hold => out.put_u8(5),
        }
        Ok(out.freeze())
    }

    fn decode_reply(mut body: Bytes) -> Result<Resp, CallError> {
        if body.len() < 12 {
            return Err(CallError::Codec("short reply".into()));
        }
        let value = body.get_u64();
        let soft_refused = body.get_u8() != 0;
        let distrusted = body.get_u8() != 0;
        let len = body.get_u16() as usize;
        let node = String::from_utf8(body.split_to(len).to_vec()).map_err(|e| CallError::Codec(e.to_string()))?;
        Ok(Resp { node, value, soft_refused, distrusted })
    }
}

impl ActorProtocol for TestApi {
    type Mailbox = (Op, Option<Reply<Resp>>);

    fn encode_reply(resp: Resp) -> Result<Bytes, CallError> {
        let mut out = BytesMut::with_capacity(12 + resp.node.len());
        out.put_u64(resp.value);
        out.put_u8(u8::from(resp.soft_refused));
        out.put_u8(u8::from(resp.distrusted));
        out.put_u16(resp.node.len() as u16);
        out.put_slice(resp.node.as_bytes());
        Ok(out.freeze())
    }

    fn decode(mut body: Bytes, reply: Option<Reply<Resp>>) -> Result<Self::Mailbox, Rejection> {
        let op = match body.try_get_u8().map_err(|_| Rejection::InvalidMessage)? {
            1 => Op::Tag,
            2 => Op::Echo(body.try_get_u64().map_err(|_| Rejection::InvalidMessage)?),
            3 => Op::SoftRefuse,
            4 => Op::DropReply,
            5 => Op::Hold,
            _ => return Err(Rejection::InvalidMessage),
        };
        Ok((op, reply))
    }
}

/// V2 schema of the same protocol ID for testing `FallbackRef`.
struct TestApiV2;

impl WireProtocol for TestApiV2 {
    type Message = Op;
    type Reply = Resp;
    const ID: u64 = TestApi::ID;
    const SCHEMA: u16 = 2;
    const NAME: &'static str = "test_api_v2";

    fn encode(msg: Op) -> Result<Bytes, CallError> {
        let mut out = BytesMut::from(&b"v2"[..]);
        out.put_slice(&TestApi::encode(msg)?);
        Ok(out.freeze())
    }

    fn decode_reply(mut body: Bytes) -> Result<Resp, CallError> {
        if body.len() < 2 || &body[..2] != b"v2" {
            return Err(CallError::Codec("expected v2 tag".into()));
        }
        body.advance(2);
        TestApi::decode_reply(body)
    }
}

impl ActorProtocol for TestApiV2 {
    type Mailbox = (Op, Option<Reply<Resp>>);

    fn encode_reply(resp: Resp) -> Result<Bytes, CallError> {
        let mut out = BytesMut::from(&b"v2"[..]);
        out.put_slice(&TestApi::encode_reply(resp)?);
        Ok(out.freeze())
    }

    fn decode(mut body: Bytes, reply: Option<Reply<Resp>>) -> Result<Self::Mailbox, Rejection> {
        if body.len() < 2 || &body[..2] != b"v2" {
            return Err(Rejection::InvalidMessage);
        }
        body.advance(2);
        TestApi::decode(body, reply)
    }
}

#[derive(Clone, Copy)]
enum Mode {
    Normal,
    SoftRefuse,
    DropReply,
    Distrusted,
    Hold,
}

struct Worker {
    node: String,
    mode: Arc<Mutex<Mode>>,
    hits: Arc<AtomicUsize>,
    tells: Arc<Mutex<Vec<u64>>>,
    held: Vec<Reply<Resp>>,
}

struct WorkerControl {
    mode: Arc<Mutex<Mode>>,
    hits: Arc<AtomicUsize>,
    tells: Arc<Mutex<Vec<u64>>>,
}

impl Worker {
    fn new(node: &str, mode: Mode) -> (Self, WorkerControl) {
        let mode = Arc::new(Mutex::new(mode));
        let hits = Arc::new(AtomicUsize::new(0));
        let tells = Arc::new(Mutex::new(Vec::new()));
        let actor = Self {
            node: node.to_owned(),
            mode: mode.clone(),
            hits: hits.clone(),
            tells: tells.clone(),
            held: Vec::new(),
        };
        (actor, WorkerControl { mode, hits, tells })
    }
}

impl Actor for Worker {
    type Message = (Op, Option<Reply<Resp>>);
    type Error = ();

    fn on_message(&mut self, (op, reply): Self::Message, _: &mut Context<'_, Self>) -> Result<(), ()> {
        self.hits.fetch_add(1, Ordering::SeqCst);
        if reply.is_none() {
            if let Op::Echo(v) = op {
                self.tells.lock().push(v);
            }
            return Ok(());
        }
        let reply = reply.expect("checked some");
        let mode = *self.mode.lock();
        match (op, mode) {
            (Op::Hold, _) | (_, Mode::Hold) => {
                self.held.push(reply);
            }
            (Op::DropReply, _) | (_, Mode::DropReply) => {
                drop(reply);
            }
            (Op::SoftRefuse, _) | (_, Mode::SoftRefuse) => {
                let _ = reply.send(Resp { node: self.node.clone(), value: 0, soft_refused: true, distrusted: false });
            }
            (Op::Echo(v), Mode::Distrusted) => {
                let _ = reply.send(Resp { node: self.node.clone(), value: v, soft_refused: false, distrusted: true });
            }
            (Op::Echo(v), Mode::Normal) => {
                let _ = reply.send(Resp { node: self.node.clone(), value: v, soft_refused: false, distrusted: false });
            }
            (Op::Tag, Mode::Distrusted) => {
                let _ = reply.send(Resp { node: self.node.clone(), value: 1, soft_refused: false, distrusted: true });
            }
            (Op::Tag, Mode::Normal) => {
                let _ = reply.send(Resp { node: self.node.clone(), value: 1, soft_refused: false, distrusted: false });
            }
        }
        Ok(())
    }
}

struct Node {
    system: ActorSystem,
    cluster: Cluster,
}

async fn start_node(id: &str, discovery: &MemoryDiscovery, labels: &[(&str, &str)]) -> Node {
    let mut cfg = ClusterConfig::new("127.0.0.1:0".parse().unwrap(), common::transport(id), discovery.clone());
    common::short(&mut cfg);
    for &(k, v) in labels {
        cfg.labels.insert(k.to_owned(), v.to_owned());
    }
    let system = ActorSystem::builder().build().unwrap();
    let cluster = Cluster::start(&system, cfg).await.unwrap();
    Node { system, cluster }
}

async fn all_see(nodes: &[&Node], count: usize) {
    eventually("all nodes see cluster", || async { nodes.iter().all(|n| n.cluster.view().members.len() == count) })
        .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn publish_epoch_resolves_highest_epoch_and_keeps_equal_epochs_ambiguous() {
    let discovery = MemoryDiscovery::new();
    let a = start_node("a", &discovery, &[]).await;
    let b = start_node("b", &discovery, &[]).await;
    let c = start_node("c", &discovery, &[]).await;
    all_see(&[&a, &b, &c], 3).await;

    let (wa, _) = Worker::new("a", Mode::Normal);
    let (wb, _) = Worker::new("b", Mode::Normal);
    let ha = a.system.spawn(wa).start().unwrap();
    let hb = b.system.spawn(wb).start().unwrap();

    // Epoch 1 on a, epoch 2 on b -> resolve deterministically selects b.
    let ra = a.cluster.publish_epoch::<TestApi>(&ha, "leader", 1).unwrap();
    let rb = b.cluster.publish_epoch::<TestApi>(&hb, "leader", 2).unwrap();
    assert_eq!(ra.epoch(), Some(1));
    assert_eq!(rb.epoch(), Some(2));

    let resolved = c.cluster.resolve::<TestApi>("leader").await.unwrap();
    assert_eq!(resolved.node(), "b");
    assert_eq!(resolved.epoch(), Some(2));
    assert_eq!(resolved.request(Op::Tag).await.unwrap().node, "b");

    // NamedRef also selects epoch 2 and exposes epoch().
    let named = c.cluster.named::<TestApi>("leader");
    assert_eq!(named.request(Op::Tag).await.unwrap().node, "b");
    assert_eq!(named.node().as_deref(), Some("b"));
    assert_eq!(named.epoch(), Some(2));

    // Equal highest epochs still return Ambiguous(2).
    let (wa2, _) = Worker::new("a", Mode::Normal);
    let (wb2, _) = Worker::new("b", Mode::Normal);
    let ha2 = a.system.spawn(wa2).start().unwrap();
    let hb2 = b.system.spawn(wb2).start().unwrap();
    let _ = a.cluster.publish_epoch::<TestApi>(&ha2, "tie", 5).unwrap();
    let _ = b.cluster.publish_epoch::<TestApi>(&hb2, "tie", 5).unwrap();
    assert!(matches!(c.cluster.resolve::<TestApi>("tie").await, Err(ClusterError::Ambiguous(2))));

    // Publish epoch 3 on a (replacing epoch 1) -> invalidate switches NamedRef immediately to a.
    a.cluster.unpublish(&ra);
    let _ra3 = a.cluster.publish_epoch::<TestApi>(&ha, "leader", 3).unwrap();
    named.invalidate(None);
    assert_eq!(named.request(Op::Tag).await.unwrap().node, "a");
    assert_eq!(named.epoch(), Some(3));

    for n in [c, b, a] {
        n.system.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn service_ref_failover_policy_try_next_lost_reply_distrust_and_relook() {
    let discovery = MemoryDiscovery::new();
    let a = start_node("a", &discovery, &[("role", "worker")]).await;
    let b = start_node("b", &discovery, &[("role", "worker")]).await;
    let c = start_node("c", &discovery, &[("role", "client")]).await;
    all_see(&[&a, &b, &c], 3).await;

    let (wa, ctrl_a) = Worker::new("a", Mode::SoftRefuse);
    let (wb, ctrl_b) = Worker::new("b", Mode::Normal);
    let (mode_a, hits_a) = (ctrl_a.mode, ctrl_a.hits);
    let (mode_b, hits_b) = (ctrl_b.mode, ctrl_b.hits);
    let ha = a.system.spawn(wa).start().unwrap();
    let hb = b.system.spawn(wb).start().unwrap();
    a.cluster.publish::<TestApi>(&ha, "svc").unwrap();
    b.cluster.publish::<TestApi>(&hb, "svc").unwrap();

    let placement = Placement::default().require("role", "worker");
    // Find a key whose primary rendezvous replica is "a" and secondary is "b".
    let base_svc = c.cluster.service::<TestApi>("svc", &placement);
    let key = (0..200)
        .map(|i| format!("k-{i}"))
        .find(|k| base_svc.candidates_for(k).first().map(|n| n.as_ref()) == Some("a"))
        .expect("key owned by a");

    // 1. try_next: a soft-refuses -> held and tries b -> b accepts!
    let svc_try_next = base_svc.clone().with_policy(FailoverPolicy::new().try_next(|r: &Resp| r.soft_refused));
    let ans = svc_try_next.request_for(&key, Op::Echo(42)).await.unwrap();
    assert_eq!(ans.node, "b");
    assert!(!ans.soft_refused);

    // If BOTH soft-refuse, return the held soft refusal from a.
    *mode_b.lock() = Mode::SoftRefuse;
    let ans_both = svc_try_next.request_for(&key, Op::Echo(42)).await.unwrap();
    assert_eq!(ans_both.node, "a");
    assert!(ans_both.soft_refused);

    // 2. resend_once_on_lost_reply: a drops reply (NoReply), b succeeds -> succeeds!
    *mode_a.lock() = Mode::DropReply;
    *mode_b.lock() = Mode::Normal;
    let svc_lost = base_svc.clone().with_policy(FailoverPolicy::new().resend_once_on_lost_reply(true));
    let ans_lost = svc_lost.request_for(&key, Op::Echo(99)).await.unwrap();
    assert_eq!(ans_lost.node, "b");
    assert_eq!(ans_lost.value, 99);

    // resend_once_on_lost_reply NEVER retries on Timeout!
    *mode_a.lock() = Mode::Hold;
    hits_b.store(0, Ordering::SeqCst);
    let timed = svc_lost.request_for_within(&key, Op::Echo(7), Duration::from_millis(80)).await;
    assert!(matches!(timed, Err(ClusterError::Call(CallError::Timeout))), "{timed:?}");
    assert_eq!(hits_b.load(Ordering::SeqCst), 0, "must not resend on Timeout");

    // retry_on_timeout(true) DOES fail over on Timeout when total deadline exceeds request_timeout.
    let mut short_cfg = ClusterConfig::new("127.0.0.1:0".parse().unwrap(), common::transport("d"), discovery.clone());
    common::short(&mut short_cfg);
    // Short per-attempt request timeout so retry_on_timeout fails over within one call budget.
    short_cfg.request_timeout = Duration::from_millis(80);
    let d_sys = ActorSystem::builder().build().unwrap();
    let d_cluster = Cluster::start(&d_sys, short_cfg).await.unwrap();
    eventually("d sees cluster", || async { d_cluster.view().members.len() == 4 }).await;
    let svc_timeout =
        d_cluster.service::<TestApi>("svc", &placement).with_policy(FailoverPolicy::new().retry_on_timeout(true));
    let ans_to = svc_timeout.request_for_within(&key, Op::Echo(8), Duration::from_secs(2)).await.unwrap();
    assert_eq!(ans_to.node, "b");
    assert_eq!(ans_to.value, 8);
    d_sys.shutdown().await.unwrap();

    // 3. distrust_resend: a drops reply (NoReply), b returns a distrusted reply -> surfaces original NoReply!
    *mode_a.lock() = Mode::DropReply;
    *mode_b.lock() = Mode::Distrusted;
    let svc_distrust = base_svc
        .clone()
        .with_policy(FailoverPolicy::new().resend_once_on_lost_reply(true).distrust_resend(|r: &Resp| r.distrusted));
    let err = svc_distrust.request_for(&key, Op::Echo(11)).await;
    assert!(matches!(err, Err(ClusterError::Call(CallError::NoReply))), "{err:?}");

    // 4. relook: endpoint not published yet -> retries rounds until published!
    let late_svc = c.cluster.service::<TestApi>("late_svc", &placement).with_policy(FailoverPolicy::new().relook(true));
    let a_cluster = a.cluster.clone();
    let ha_clone = ha.clone();
    *mode_a.lock() = Mode::Normal;
    let pub_task = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(80)).await;
        a_cluster.publish::<TestApi>(&ha_clone, "late_svc").unwrap();
    });
    let late = late_svc.request_within(Op::Echo(55), Duration::from_secs(2)).await.unwrap();
    pub_task.await.unwrap();
    assert_eq!(late.value, 55);
    let _ = hits_a;

    for n in [c, b, a] {
        n.system.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn named_ref_request_until_with_and_fallback_ref_rolling_upgrade() {
    let discovery = MemoryDiscovery::new();
    let server = start_node("server", &discovery, &[]).await;
    let client = start_node("client", &discovery, &[]).await;
    all_see(&[&server, &client], 2).await;

    let (w, _) = Worker::new("server", Mode::Normal);
    let h = server.system.spawn(w).start().unwrap();
    // Server starts serving V1 only.
    server.cluster.publish::<TestApi>(&h, "api").unwrap();

    // NamedRef::request_until_with stops immediately on Stop action.
    let missing = client.cluster.named::<TestApi>("missing").with_answer_margin(Duration::from_millis(5));
    let mut attempts = 0usize;
    let err = missing
        .request_until_with(Op::Tag, Instant::now() + Duration::from_secs(1), |_| {
            attempts += 1;
            if attempts >= 2 { RetryAction::Stop } else { RetryAction::ReResolve }
        })
        .await;
    assert!(matches!(err, Err(ClusterError::NotFound)), "{err:?}");
    assert_eq!(attempts, 2);

    // FallbackRef<TestApiV2, TestApi>: calls V2 -> SchemaMismatch -> falls back to V1 and caches downgrade!
    let fb = client.cluster.named_with_fallback::<TestApiV2, TestApi>("api", Duration::from_millis(120));
    assert!(!fb.is_downgraded());
    let r1 = fb.request(Op::Echo(10)).await.unwrap();
    assert_eq!(r1.value, 10);
    assert!(fb.is_downgraded(), "downgrade cached after SchemaMismatch");

    // Second call during probe window goes straight to V1.
    let r2 = fb.request(Op::Echo(20)).await.unwrap();
    assert_eq!(r2.value, 20);
    assert!(fb.is_downgraded());

    // Server upgrades to serve V2 side-by-side!
    server.cluster.publish::<TestApiV2>(&h, "api").unwrap();
    // Wait for probe_every to elapse, then next call probes V2 and clears downgraded mark.
    tokio::time::sleep(Duration::from_millis(140)).await;
    fb.invalidate(None);
    let r3 = fb.request(Op::Echo(30)).await.unwrap();
    assert_eq!(r3.value, 30);
    assert!(!fb.is_downgraded(), "upgraded to V2 once probe succeeded");

    for n in [client, server] {
        n.system.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn broadcast_tell_cooldown_and_scatter_request_on_service_and_keyed_refs() {
    let discovery = MemoryDiscovery::new();
    let a = start_node("a", &discovery, &[("pool", "p")]).await;
    let b = start_node("b", &discovery, &[("pool", "p")]).await;
    let c = start_node("c", &discovery, &[("pool", "p")]).await;
    all_see(&[&a, &b, &c], 3).await;

    // Publish on a and b; c does NOT publish "fan" so c fails lookup and enters cooldown!
    let (wa, ctrl_a) = Worker::new("a", Mode::Normal);
    let (wb, ctrl_b) = Worker::new("b", Mode::Normal);
    let (tells_a, tells_b) = (ctrl_a.tells, ctrl_b.tells);
    let ha = a.system.spawn(wa).start().unwrap();
    let hb = b.system.spawn(wb).start().unwrap();
    a.cluster.publish::<TestApi>(&ha, "fan").unwrap();
    b.cluster.publish::<TestApi>(&hb, "fan").unwrap();

    let placement = Placement::default().require("pool", "p");
    let svc = a.cluster.service::<TestApi>("fan", &placement);

    // 1. broadcast_tell with skip_self = false: delivers to a and b, fails on c (NotFound).
    let opts = BroadcastOptions {
        per_peer_timeout: Duration::from_secs(1),
        failure_cooldown: Duration::from_secs(5),
        skip_self: false,
        max_concurrency: 2,
    };
    let rep1 = svc.broadcast_tell(Op::Echo(77), opts.clone()).await;
    assert_eq!(rep1.delivered, 2);
    assert_eq!(rep1.skipped_cooldown, 0);
    assert_eq!(rep1.failed.len(), 1);
    assert_eq!(rep1.failed[0].0.as_ref(), "c");

    // Second broadcast immediately skips c via failure cooldown!
    let rep2 = svc.broadcast_tell(Op::Echo(88), opts.clone()).await;
    assert_eq!(rep2.delivered, 2);
    assert_eq!(rep2.skipped_cooldown, 1);
    assert!(rep2.failed.is_empty());

    eventually("tells delivered to a and b", || async { tells_a.lock().len() == 2 && tells_b.lock().len() == 2 }).await;

    // skip_self = true only hits b (c still in cooldown).
    let rep3 = svc.broadcast_tell(Op::Echo(99), BroadcastOptions { skip_self: true, ..opts }).await;
    assert_eq!(rep3.delivered, 1);
    assert_eq!(rep3.skipped_cooldown, 1);

    // 2. ServiceRef::scatter_request gathers from all replicas concurrently within one deadline.
    let gathered = svc.scatter_request(Op::Echo(123), Duration::from_secs(2)).await;
    assert_eq!(gathered.len(), 3);
    let ok_nodes: Vec<_> =
        gathered.iter().filter_map(|(n, r)| r.as_ref().ok().map(|v| (n.as_ref(), v.value))).collect();
    assert_eq!(ok_nodes.len(), 2);
    assert!(ok_nodes.iter().all(|(_, v)| *v == 123));

    // 3. KeyedRefs::scatter_request across keyed actors.
    for node in [&a, &b] {
        let name = node.cluster.identity().node_id.clone();
        node.cluster
            .kind::<TestApi>("kv")
            .unleased()
            .register(move |_, _| {
                let (actor, _) = Worker::new(&name, Mode::Normal);
                Ok(actor)
            })
            .await
            .unwrap();
    }
    eventually("kv kind visible", || async { a.cluster.owner("kv", "k1", &Placement::default()).is_some() }).await;
    let refs = a.cluster.keyed_refs::<TestApi>("kv", &Placement::default(), 64);
    let keys = ["k1", "k2", "k3", "k4"].into_iter().map(|k| (k, Bytes::new()));
    let keyed_res = refs.scatter_request(keys, Op::Echo(321), Duration::from_secs(3)).await;
    assert_eq!(keyed_res.len(), 4);
    for (k, r) in &keyed_res {
        let resp = r.as_ref().unwrap_or_else(|e| panic!("key {k} failed: {e:?}"));
        assert_eq!(resp.value, 321);
    }

    for n in [c, b, a] {
        n.system.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn keyed_pipeline_preserves_per_key_fifo_no_cross_key_hol_and_monotonic_watermark() {
    let in_flight = Arc::new(AtomicUsize::new(0));
    let max_in_flight = Arc::new(AtomicUsize::new(0));
    let per_key_order: Arc<Mutex<Vec<(String, u64)>>> = Arc::new(Mutex::new(Vec::new()));
    let slow_unblocked = Arc::new(AtomicBool::new(false));
    let slow_failures = Arc::new(AtomicUsize::new(0));

    let in_f = in_flight.clone();
    let max_f = max_in_flight.clone();
    let order = per_key_order.clone();
    let unblocked = slow_unblocked.clone();
    let fails = slow_failures.clone();

    let cfg = PipelineConfig {
        window: 3,
        max_queued: 32,
        // Short test backoff for deterministic fast test execution.
        backoff: axon_net::Backoff { initial: Duration::from_millis(5), max: Duration::from_millis(20), jitter: 0.0 },
        attempt_timeout: None,
        max_retries: Some(10),
    };

    let pipe = KeyedPipeline::<String, TestApi>::with_sender(
        move |key: String, op: Op| {
            let in_f = in_f.clone();
            let max_f = max_f.clone();
            let order = order.clone();
            let unblocked = unblocked.clone();
            let fails = fails.clone();
            async move {
                let cur = in_f.fetch_add(1, Ordering::SeqCst) + 1;
                max_f.fetch_max(cur, Ordering::SeqCst);
                let val = match op {
                    Op::Echo(v) => v,
                    _ => 0,
                };
                if key == "slow" && !unblocked.load(Ordering::SeqCst) {
                    fails.fetch_add(1, Ordering::SeqCst);
                    in_f.fetch_sub(1, Ordering::SeqCst);
                    return Err(ClusterError::Call(CallError::Busy));
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
                order.lock().push((key.clone(), val));
                in_f.fetch_sub(1, Ordering::SeqCst);
                Ok(Resp { node: key, value: val, soft_refused: false, distrusted: false })
            }
        },
        cfg,
    );

    // Submit seq 1 on "slow" (which fails transiently), then seq 2..=6 on "fast-a" and "fast-b".
    let s1 = pipe.submit("slow".into(), Op::Echo(1)).await.unwrap();
    assert_eq!(s1, 1);
    for v in 1..=3u64 {
        pipe.submit("fast-a".into(), Op::Echo(v)).await.unwrap();
    }
    for v in 1..=3u64 {
        pipe.submit("fast-b".into(), Op::Echo(v)).await.unwrap();
    }

    // fast-a and fast-b MUST complete with zero head-of-line blocking even while "slow" is backing off!
    eventually("fast keys complete while slow key backs off", || async {
        let log = per_key_order.lock();
        let fa: Vec<u64> = log.iter().filter(|(k, _)| k == "fast-a").map(|(_, v)| *v).collect();
        let fb: Vec<u64> = log.iter().filter(|(k, _)| k == "fast-b").map(|(_, v)| *v).collect();
        fa == [1, 2, 3] && fb == [1, 2, 3]
    })
    .await;

    // Out-of-order completion watermark MUST stay at 0 because seq 1 ("slow") is still pending!
    assert_eq!(pipe.completed_through(), 0);
    assert!(slow_failures.load(Ordering::SeqCst) >= 1);

    // Unblock "slow": seq 1 succeeds and watermark jumps straight to 7!
    slow_unblocked.store(true, Ordering::SeqCst);
    let wm = tokio::time::timeout(Duration::from_secs(3), pipe.flush()).await.expect("flushed");
    assert_eq!(wm, 7);
    assert_eq!(pipe.completed_through(), 7);
    assert!(max_in_flight.load(Ordering::SeqCst) <= 3, "bounded by window=3");

    // Sparse caller-supplied sequence IDs (e.g. WAL LSNs) work and reject non-monotonic seqs.
    pipe.submit_seq(100, "fast-a".into(), Op::Echo(100)).await.unwrap();
    assert_eq!(pipe.submit_seq(100, "fast-a".into(), Op::Echo(100)).await, Err(PipelineError::OutOfOrder));
    assert_eq!(pipe.wait_through(100).await, 100);

    pipe.close();
    assert_eq!(pipe.try_submit("fast-a".into(), Op::Echo(101)), Err(PipelineError::Closed));
}
