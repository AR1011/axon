use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn a_trace_crosses_nodes_and_untraced_calls_carry_nothing() {
    let discovery = MemoryDiscovery::new();
    let (a, b) = (node("a", &discovery).await, node("b", &discovery).await);
    sees(&b, 2).await;
    let actor = a.system.spawn(Counter { total: 0, tag: "a".into() }).start().unwrap();
    let local = a.cluster.publish::<CounterApi>(&actor, "counter").unwrap();
    let remote = b.cluster.resolve::<CounterApi>("counter").await.unwrap();

    remote.send(Op::Add(1)).await.unwrap();
    let root = TraceContext::root();
    let total = root
        .scope(async {
            remote.tell(Op::Add(2)).await.unwrap();
            local.send(Op::Add(3)).await.unwrap();
            number(remote.request(Op::Get).await.unwrap())
        })
        .await;
    assert_eq!(total, 6);

    // A handle span is recorded when the handler returns, after the reply it sent.
    let handles = || a.system.tracer().since(0, 100).into_iter().filter(|s| s.kind == SpanKind::Handle).count();
    eventually("three handle spans", || async { handles() >= 3 }).await;
    let (calls, local_calls) = (b.system.tracer().trace(root.trace), a.system.tracer().since(0, 100));
    assert_eq!(
        calls.iter().map(|s| (&*s.name, s.parent, s.peer.as_deref())).collect::<Vec<_>>(),
        [("tell", 0, Some("a")), ("request", 0, Some("a"))]
    );
    assert!(calls.iter().all(|s| s.kind == SpanKind::Call && s.error.is_none()));
    let handled: HashSet<u64> = local_calls.iter().filter(|s| s.kind == SpanKind::Handle).map(|s| s.parent).collect();
    let sent = local_calls.iter().find(|s| s.kind == SpanKind::Call).expect("the local send");
    assert_eq!(handled, HashSet::from([calls[0].span, sent.span, calls[1].span]));
    assert_eq!(local_calls.len(), 4, "the untraced send left no span");
    assert!(local_calls.iter().all(|s| s.trace == root.trace));

    // A context begun outside, with both halves of its id and flags of its own, reads back whole on the far node.
    let echo = |_: &axon_net::Identity, _: Bytes, reply: Option<axon_cluster::Reply>| {
        let here = TraceContext::current().expect("the call carried its trace");
        reply.expect("a request").send(Bytes::copy_from_slice(&here.to_bytes())).map_err(|_| Rejection::Stopped)
    };
    a.cluster.serve("echo", 0xE1, 1, echo).unwrap();
    // Unsampled (flags = 0x02): propagates trace_id and flags across RPC, records zero spans.
    let unsampled_id = axon::TraceId::new(0xfedc_ba98_7654_3210_0123_4567_89ab_cdee).unwrap();
    let unsampled = TraceContext::new(unsampled_id, 0x1234, 0x02);
    let answer = unsampled.scope(b.cluster.request("a", "echo", 0xE1, 1, Bytes::new())).await.unwrap();
    let far = TraceContext::from_bytes(answer[..].try_into().unwrap()).unwrap();
    assert_eq!((far.trace, far.flags), (unsampled_id, 0x02));
    assert!(b.system.tracer().trace(unsampled_id).is_empty(), "unsampled RPC records no call span");

    // Sampled with extra flags (0x03): propagates and records the Call span with flags = 0x03.
    let id = axon::TraceId::new(0xfedc_ba98_7654_3210_0123_4567_89ab_cdef).unwrap();
    let outside = TraceContext::new(id, 0x1234, 0x03);
    let answer = outside.scope(b.cluster.request("a", "echo", 0xE1, 1, Bytes::new())).await.unwrap();
    let far = TraceContext::from_bytes(answer[..].try_into().unwrap()).unwrap();
    assert_eq!((far.trace, far.flags), (id, 0x03));
    let calls = b.system.tracer().trace(id);
    let call = calls.iter().find(|s| s.span == far.span).expect("the far end is a call's child");
    assert_eq!((call.kind, call.parent, call.flags), (SpanKind::Call, outside.span, 0x03));
}

/// Keeps the fields of every `axon::trace` event in `CAPTURED`.
struct Capture;

static CAPTURED: std::sync::Mutex<Vec<HashMap<&'static str, String>>> = std::sync::Mutex::new(Vec::new());

impl tracing::Subscriber for Capture {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        if event.metadata().target() == "axon::trace" {
            let mut fields = HashMap::new();
            let mut visit =
                |f: &tracing::field::Field, v: &dyn std::fmt::Debug| drop(fields.insert(f.name(), format!("{v:?}")));
            event.record(&mut visit);
            CAPTURED.lock().unwrap().push(fields);
        }
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

#[tokio::test(flavor = "multi_thread")]
async fn the_tracing_bridge_joins_a_call_to_the_handler_it_reached_on_the_other_node() {
    tracing::subscriber::set_global_default(Capture).unwrap();
    let discovery = MemoryDiscovery::new();
    let (a, b) = (node("a", &discovery).await, node("b", &discovery).await);
    sees(&b, 2).await;
    publish_counter(&a, 0, "counter");
    let remote = b.cluster.resolve::<CounterApi>("counter").await.unwrap();

    let root = TraceContext::root();
    root.scope(async { remote.request(Op::Get).await.unwrap() }).await;
    let trace = root.trace.to_string();
    let spans = || -> Vec<_> {
        let captured = CAPTURED.lock().unwrap();
        captured.iter().filter(|f| f.get("trace") == Some(&trace) && f.contains_key("span")).cloned().collect()
    };
    eventually("the call and the handler reach the subscriber", || async { spans().len() == 2 }).await;
    let spans = spans();
    let kind = |kind: &str| spans.iter().find(|f| f["message"] == kind).unwrap_or_else(|| panic!("{spans:?}"));
    let (call, handle) = (kind("Call"), kind("Handle"));
    assert_eq!((call["name"].as_str(), call["peer"].as_str()), ("request", "\"a\""));
    assert_eq!(call["parent"], format!("{:016x}", root.span));
    assert_eq!(handle["parent"], call["span"], "the far node's handler is a child of the call");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_body_that_fills_the_frame_is_sent_without_its_trace_rather_than_refused() {
    let discovery = MemoryDiscovery::new();
    let (a, b) = (node("a", &discovery).await, node("b", &discovery).await);
    sees(&b, 2).await;
    let echo = |_: &axon_net::Identity, body: Bytes, reply: Option<axon_cluster::Reply>| {
        let traced = TraceContext::current().is_some() as u8;
        reply
            .expect("a request")
            .send(Bytes::from(vec![traced, (body.len() % 251) as u8]))
            .map_err(|_| Rejection::Stopped)
    };
    a.cluster.serve("echo", 0xE0, 1, echo).unwrap();
    let full = b.cluster.max_frame(axon::Lane::Live);
    for (len, traced) in [(full, 0), (full - TraceContext::WIRE_LEN, 1)] {
        let ask = b.cluster.request("a", "echo", 0xE0, 1, Bytes::from(vec![7; len]));
        let answer = TraceContext::root().scope(ask).await.unwrap();
        assert_eq!(answer[..], [traced, (len % 251) as u8], "a body of {len} bytes");
    }
}

/// A request whose kind says it starts with a trace context that is short, or names no trace, is refused unrun.
#[tokio::test(flavor = "multi_thread")]
async fn a_call_with_a_short_or_zero_trace_context_is_refused_unrun() {
    let discovery = MemoryDiscovery::new();
    let a = node("a", &discovery).await;
    let ran = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let r = ran.clone();
    let count = move |_: &axon_net::Identity, _: Bytes, reply: Option<axon_cluster::Reply>| {
        r.fetch_add(1, SeqCst);
        reply.expect("a request").send(Bytes::new()).map_err(|_| Rejection::Stopped)
    };
    let endpoint = a.cluster.serve("count", 0xE2, 1, count).unwrap();
    let mut raw =
        axon_net::connect(a.cluster.local_addr(), axon_net::Lane::Control, None, &transport("z")).await.unwrap();
    // REQUEST with TRACED, from the call frame's pinned bytes; the answer is END with the rejection's code.
    let (traced_request, end) = (0x8003, 5);
    // A call's body starts with its contract's id, so the trace context comes after it: 20 bytes are short of a
    // context's 25.
    let contract = 0xE2u64.to_be_bytes();
    let short = [&contract[..], &[7; 20][..]].concat();
    let zero = [&contract[..], &[0; TraceContext::WIRE_LEN][..], b"hi"].concat();
    for (id, body) in [(1, short), (2, zero)] {
        let frame = axon_net::Frame {
            kind: traced_request,
            schema: 1,
            protocol: endpoint,
            id,
            payload: body.into(),
            ..axon_net::Frame::default()
        };
        raw.sender.submit(frame, None).await.unwrap();
        let answer = tokio::time::timeout(Duration::from_secs(5), raw.receiver.recv()).await.unwrap().unwrap();
        let answer = answer.into_frame();
        let refused = [Rejection::InvalidMessage as u8];
        assert_eq!((answer.kind, answer.id, &answer.payload[..]), (end, id, &refused[..]), "call {id}");
    }
    assert_eq!(ran.load(SeqCst), 0, "nothing ran");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_call_span_names_its_error_kind() {
    let discovery = MemoryDiscovery::new();
    let a = node("a", &discovery).await;
    // Short, so that a call nobody answers times out within the test.
    let b = node_with("b", discovery.clone(), |cfg| cfg.request_timeout = Duration::from_secs(1)).await;
    sees(&b, 2).await;
    let held = Arc::new(std::sync::Mutex::new(Vec::new()));
    let h = held.clone();
    let silent = move |_: &axon_net::Identity, _: Bytes, reply: Option<axon_cluster::Reply>| {
        h.lock().unwrap().push(reply);
        Ok(())
    };
    a.cluster.serve("silent", 0xE3, 1, silent).unwrap();
    a.cluster.serve("full", 0xE4, 1, |_: &axon_net::Identity, _, _| Err(Rejection::Full)).unwrap();

    let root = TraceContext::root();
    let ask = |name, protocol| root.scope(b.cluster.request("a", name, protocol, 1, Bytes::new()));
    assert!(matches!(ask("silent", 0xE3).await, Err(ClusterError::Call(CallError::Timeout))));
    assert!(matches!(ask("full", 0xE4).await, Err(ClusterError::Call(CallError::Rejected(Rejection::Full)))));
    // A call the far node holds when it crashes: its session is cut, and nobody knows whether it ran.
    let crash = async {
        eventually("the call is with the far node", || async { held.lock().unwrap().len() == 2 }).await;
        drop(a);
    };
    let (cut, ()) = tokio::join!(ask("silent", 0xE3), crash);
    assert!(matches!(cut, Err(ClusterError::Call(CallError::OutcomeUnknown))), "{cut:?}");

    let spans = b.system.tracer().trace(root.trace);
    // Each call's lookup of its endpoint is a call of its own, which succeeded.
    let errors: Vec<_> = spans.iter().filter(|s| s.error.is_some()).map(|s| (s.kind, s.error)).collect();
    let call = |error| (SpanKind::Call, Some(error));
    assert_eq!(errors, [call("timeout"), call("rejected.full"), call("outcome_unknown")]);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_abandoned_rpc_records_a_span_with_abandoned_error() {
    let discovery = MemoryDiscovery::new();
    let (a, b) = (node("a", &discovery).await, node("b", &discovery).await);
    sees(&b, 2).await;
    let arrived = Arc::new(std::sync::Mutex::new(Vec::new()));
    let seen = arrived.clone();
    a.cluster
        .serve("hang", 0xE5, 1, move |_: &axon_net::Identity, _, reply| {
            seen.lock().unwrap().push(reply);
            Ok(())
        })
        .unwrap();

    // Warm the route cache first outside the trace so the trace only contains the abandoned request.
    let _ =
        tokio::time::timeout(Duration::from_millis(80), b.cluster.request("a", "hang", 0xE5, 1, Bytes::new())).await;
    arrived.lock().unwrap().clear();

    let root = TraceContext::root();
    let timed = tokio::time::timeout(
        Duration::from_millis(80),
        root.scope(b.cluster.request("a", "hang", 0xE5, 1, Bytes::new())),
    )
    .await;
    assert!(timed.is_err(), "caller cancels before reply");

    let spans = b.system.tracer().trace(root.trace);
    let abandoned = spans
        .iter()
        .find(|s| s.kind == SpanKind::Call && s.error == Some("abandoned"))
        .expect("dropping an in-flight RPC records an abandoned span");
    assert_eq!(abandoned.peer.as_deref(), Some("a"));
    assert!(abandoned.busy > Duration::ZERO);
}

#[tokio::test(flavor = "multi_thread")]
async fn link_meters_render_registered_protocol_names_instead_of_hex() {
    let discovery = MemoryDiscovery::new();
    let (a, b) = (node("a", &discovery).await, node("b", &discovery).await);
    sees(&a, 2).await;
    sees(&b, 2).await;

    // 1. Raw endpoint with explicit protocol name registration on both sides.
    a.cluster
        .endpoint("named_raw", 0xABCD, 1)
        .protocol_name("my.protocol")
        .serve(|_: &axon_net::Identity, body, reply| reply.expect("request").send(body).map_err(|_| Rejection::Stopped))
        .unwrap();
    b.cluster.register_protocol_name(0xABCD, "my.protocol");
    let reply = b.cluster.request("a", "named_raw", 0xABCD, 1, Bytes::from_static(b"hi")).await.unwrap();
    assert_eq!(reply, Bytes::from_static(b"hi"));

    // 2. Named WireProtocol / Contract auto-registers its NAME.
    struct NamedApi;
    impl WireProtocol for NamedApi {
        type Message = Bytes;
        type Reply = Bytes;
        const ID: u64 = 0xBEEF;
        const SCHEMA: u16 = 1;
        const NAME: &'static str = "echo.v1";

        fn encode(message: Bytes) -> Result<Bytes, CallError> {
            Ok(message)
        }
        fn decode_reply(body: Bytes) -> Result<Bytes, CallError> {
            Ok(body)
        }
    }
    impl ActorProtocol for NamedApi {
        type Mailbox = (Bytes, Option<axon_cluster::Reply<Bytes>>);
        fn decode(body: Bytes, reply: Option<axon_cluster::Reply<Bytes>>) -> Result<Self::Mailbox, Rejection> {
            Ok((body, reply))
        }
        fn encode_reply(reply: Bytes) -> Result<Bytes, CallError> {
            Ok(reply)
        }
    }
    struct EchoActor;
    impl Actor for EchoActor {
        type Message = (Bytes, Option<axon_cluster::Reply<Bytes>>);
        type Error = ();
        fn on_message(&mut self, (b, r): Self::Message, _: &mut Context<'_, Self>) -> Result<(), ()> {
            if let Some(r) = r {
                let _ = r.send(b);
            }
            Ok(())
        }
    }
    let actor = a.system.spawn(EchoActor).start().unwrap();
    a.cluster.publish::<NamedApi>(&actor, "echo_named").unwrap();
    let remote = b.cluster.resolve::<NamedApi>("echo_named").await.unwrap();
    assert_eq!(remote.request(Bytes::from_static(b"ok")).await.unwrap(), Bytes::from_static(b"ok"));

    for (label, node) in [("a", &a), ("b", &b)] {
        let protos: HashSet<String> = node.cluster.stats().links.into_iter().filter_map(|l| l.protocol).collect();
        assert!(protos.contains("my.protocol"), "{label} missing my.protocol: {protos:?}");
        assert!(protos.contains("echo.v1"), "{label} missing echo.v1: {protos:?}");
        assert!(!protos.contains("000000000000abcd"), "{label} rendered hex instead of name: {protos:?}");
        assert!(!protos.contains("000000000000beef"), "{label} rendered hex instead of name: {protos:?}");
    }
}
