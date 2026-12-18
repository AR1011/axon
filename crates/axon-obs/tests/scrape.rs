//! Scrape-on-demand bounded-cardinality Prometheus exposition and decoupled `HealthSnapshot`,
//! built and verified with zero `dashboard` feature dependencies.

use std::time::Duration;

use axon::{Actor, ActorSystem, Context, TraceContext, TraceId};
use axon_cluster::{MemoryDiscovery, Rejection};
use axon_obs::{
    ActorMetrics, ConnectionMetrics, HealthSnapshot, HistogramMode, MetricSections, MetricsScraper, ScrapeConfig,
    StreamMetrics, Telemetry, TelemetryConfig, TimingMode, scrape_prometheus,
};
use axon_stream::{
    DeliveryPolicy, Payload, StartPosition, StreamEvent, StreamKey, StreamNode, StreamNodeConfig, SubscribeOptions,
};
use axon_testkit::eventually;
use bytes::Bytes;

mod common;

struct Kind<const N: usize>;

impl<const N: usize> Actor for Kind<N> {
    type Message = u64;
    type Error = ();

    fn on_message(&mut self, _: u64, _: &mut Context<'_, Self>) -> Result<(), ()> {
        Ok(())
    }

    fn label(_: &u64) -> &'static str {
        "tick"
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn health_snapshot_works_without_dashboard_and_tracks_shutdown() {
    let discovery = MemoryDiscovery::new();
    let (system, cluster) = common::loopback("h1", discovery, ActorSystem::builder(), |_| {}).await;
    let snap = HealthSnapshot::check(&system, Some(&cluster));
    assert!(snap.ok);
    assert_eq!(snap.checks.system, "ok");
    assert_eq!(snap.checks.cluster, "ok");
    assert_eq!(snap.checks.ownership, "ok");
    assert_eq!(snap.checks.quotas, "ok");

    let weak_sys = system.downgrade();
    let weak_cluster = cluster.downgrade();
    assert!(HealthSnapshot::check_weak(&weak_sys, Some(&weak_cluster)).ok);

    system.shutdown().await.unwrap();
    drop((system, cluster));
    let gone = HealthSnapshot::check_weak(&weak_sys, Some(&weak_cluster));
    assert!(!gone.ok);
    assert_eq!(gone.checks.system, "stopped");
    assert_eq!(gone.checks.cluster, "stopped");
}

#[tokio::test(flavor = "multi_thread")]
async fn bounded_scrape_defaults_avoid_peer_churn_expose_lane_rtt_and_namespace_streams() {
    let discovery = MemoryDiscovery::new();
    let (sys_a, cluster_a) =
        common::loopback("node-a", discovery.clone(), ActorSystem::builder().timing_sample_every(1), |cfg| {
            cfg.labels.insert("region".into(), "west".into());
            cfg.labels.insert("service".into(), "frontend".into());
            cfg.transport.timing_sample_every = 1;
        })
        .await;
    let (sys_b, cluster_b) =
        common::loopback("node-b", discovery.clone(), ActorSystem::builder().timing_sample_every(1), |cfg| {
            cfg.labels.insert("region".into(), "east".into());
            cfg.labels.insert("service".into(), "worker".into());
            cfg.transport.timing_sample_every = 1;
        })
        .await;
    eventually("membership converges", || async { cluster_a.view().members.len() == 2 }).await;

    // Serve a named protocol on node-b and call it from node-a to populate per-lane RTT and LinkMeter.
    cluster_b
        .endpoint("ping", 0x9001, 1)
        .protocol_name("test.ping")
        .serve(|_: &axon_net::Identity, body, reply| reply.expect("request").send(body).map_err(|_| Rejection::Stopped))
        .unwrap();
    cluster_a.register_protocol_name(0x9001, "test.ping");
    for _ in 0..4 {
        let rep = cluster_a.request("node-b", "ping", 0x9001, 1, Bytes::from_static(b"ok")).await.unwrap();
        assert_eq!(rep, Bytes::from_static(b"ok"));
    }

    // Spawn 4 distinct actor types to exercise ActorMetrics capping.
    let a0 = sys_a.spawn(Kind::<0>).start().unwrap();
    let a1 = sys_a.spawn(Kind::<1>).start().unwrap();
    let a2 = sys_a.spawn(Kind::<2>).start().unwrap();
    let a3 = sys_a.spawn(Kind::<3>).start().unwrap();
    for a in [&a0, &a1, &a2, &a3] {
        a.send(1u64).await.unwrap();
    }

    // Open streams in 4 distinct namespaces and publish records + verify unsampled trace skips stream spans.
    let streams_a = StreamNode::start(&cluster_a, StreamNodeConfig::new(vec![])).await.unwrap();
    let keys = [
        StreamKey::new("events", "a"),
        StreamKey::new("logs", "b"),
        StreamKey::new("metrics", "c"),
        StreamKey::new("alerts", "d"),
    ];
    let mut subs = Vec::new();
    for key in &keys {
        streams_a.open_stream(key, 1, DeliveryPolicy::ReplayRequired).await.unwrap();
        subs.push(
            streams_a.subscribe(key, SubscribeOptions { start: StartPosition::Live, ..Default::default() }).unwrap(),
        );
    }
    let unsampled_id = TraceId::new(0x1111_2222_3333_4444_5555_6666_7777_8888).unwrap();
    let unsampled = TraceContext::new(unsampled_id, 0x42, 0x00);
    unsampled.enter(|| {
        for key in &keys {
            streams_a.publish(key, vec![Payload::from_static(b"hello")]).unwrap();
        }
    });
    assert!(sys_a.tracer().trace(unsampled_id).is_empty(), "unsampled stream publish records zero spans");
    for sub in &mut subs {
        let batch = loop {
            let ev = tokio::time::timeout(Duration::from_secs(2), sub.next()).await.unwrap().unwrap();
            match ev {
                StreamEvent::Ready { .. } | StreamEvent::CaughtUp { .. } => continue,
                StreamEvent::Batch(b) => break b,
                other => panic!("expected batch, got {other:?}"),
            }
        };
        assert_eq!(batch.trace(), Some(unsampled), "unsampled TraceContext still propagated on batch");
    }

    // 1. Default ScrapeConfig: zero peer= labels, lane-labeled request_rtt, namespace-labeled streams, no actor timings.
    let default_text = scrape_prometheus(&sys_a, Some(&cluster_a), Some(&streams_a), &ScrapeConfig::default());
    assert!(!default_text.contains(r#"peer=""#), "default ConnectionMetrics::Off emits zero peer labels");
    assert!(
        default_text.contains(r#"axon_cluster_request_rtt_seconds_count{lane="live"}"#),
        "cluster.request_rtt carries lane label:\n{default_text}"
    );
    assert!(
        default_text.contains(r#"protocol="test.ping""#),
        "LinkMeter renders registered protocol name:\n{default_text}"
    );
    assert!(
        default_text.contains(r#"axon_stream_published_batches_total{namespace="events"} 1"#),
        "ByNamespace emits per-namespace counters:\n{default_text}"
    );
    assert!(
        !default_text.contains("axon_actor_handler_seconds"),
        "default TimingMode::Off omits actor timing histograms"
    );
    let default_series = default_text.lines().filter(|l| !l.starts_with('#') && !l.is_empty()).count();
    assert!(default_series < 350, "default bounded scrape kept series low: {default_series}");

    // 2. Overflow folding: max_namespaces=2 -> _other; max_types=2 -> _other; ByPrincipal -> service label.
    let capped_dims = ScrapeConfig {
        connections: ConnectionMetrics::ByPrincipal { max_groups: 1 },
        streams: StreamMetrics::ByNamespace { max_namespaces: 2 },
        actors: ActorMetrics::ByType { max_types: 2, timings: TimingMode::TypeOnly },
        histograms: HistogramMode::Native,
        ..Default::default()
    };
    let text = scrape_prometheus(&sys_a, Some(&cluster_a), Some(&streams_a), &capped_dims);
    assert!(text.contains(r#"namespace="_other""#), "stream namespaces past cap fold into _other:\n{text}");
    assert!(text.contains(r#"actor_type="_other""#), "actor types past cap fold into _other:\n{text}");
    assert!(text.contains(r#"principal="worker""#), "ByPrincipal groups by service metadata:\n{text}");
    assert!(text.contains("schema:3,count:"), "Native histogram renders 1-line sparse native format:\n{text}");
    assert!(text.contains("axon_actor_handler_seconds{"), "TimingMode::TypeOnly emits type timings");
    assert!(!text.contains("axon_actor_message_handler_seconds"), "TypeOnly omits per-message histograms");

    // 3. SummaryOnly + StreamMetrics::Aggregate + section toggles.
    let minimal = ScrapeConfig {
        sections: MetricSections {
            runtime: false,
            actors: false,
            cluster: true,
            links: false,
            connections: false,
            streams: true,
            quotas: false,
            trace: false,
        },
        streams: StreamMetrics::Aggregate,
        histograms: HistogramMode::SummaryOnly,
        ..Default::default()
    };
    let min_text = scrape_prometheus(&sys_a, Some(&cluster_a), Some(&streams_a), &minimal);
    assert!(!min_text.contains("axon_runtime_"), "runtime section toggled off");
    assert!(!min_text.contains("axon_actor_"), "actors section toggled off");
    assert!(!min_text.contains("axon_link_"), "links section toggled off");
    assert!(!min_text.contains(r#"namespace=""#), "StreamMetrics::Aggregate omits namespace label");
    assert!(min_text.contains("axon_stream_published_batches_total 4\n"), "{min_text}");
    assert!(!min_text.contains("_bucket{"), "SummaryOnly emits no _bucket lines");

    // 4. MetricsScraper hard max_series cap accumulates axon_metrics_series_capped_total across scrapes.
    let scraper = MetricsScraper::new(&sys_a)
        .with_cluster(&cluster_a)
        .with_streams(&streams_a)
        .with_config(ScrapeConfig { max_series: Some(10), ..Default::default() });
    let s1 = scraper.scrape();
    let count1 = s1.lines().filter(|l| !l.starts_with('#') && !l.is_empty()).count();
    assert_eq!(count1, 10);
    let dropped1 = scraper.capped_total();
    assert!(dropped1 > 0);
    let _s2 = scraper.scrape();
    assert!(scraper.capped_total() >= dropped1 * 2, "cumulative capped_total rises monotonically");

    // 5. TelemetryConfig { background_loop: false } serves on-demand prometheus_text() with no background task.
    let telemetry =
        Telemetry::start(&sys_a, &cluster_a, TelemetryConfig { background_loop: false, ..Default::default() })
            .await
            .unwrap();
    telemetry.watch_streams(&streams_a);
    assert!(telemetry.snapshot().is_empty(), "background_loop: false does not run periodic snapshot sampler");
    let on_demand = telemetry.prometheus_text();
    assert!(on_demand.contains("axon_runtime_actors "));
    assert!(on_demand.contains(r#"axon_stream_published_batches_total{namespace="events"} 1"#));
    assert!(on_demand.contains("axon_stream_push_unsent_total 0"));

    drop(subs);
    drop(streams_a);
    sys_b.shutdown().await.unwrap();
    sys_a.shutdown().await.unwrap();
}

/// End-to-end mTLS SPIFFE stream trust: `require_upstream_principal` blocks label-spoofing upstreams,
/// `Rules` authorizes stream subscribe/publish by verified SPIFFE principal, and Prometheus scrapes group
/// connections by verified principal and expose cert expiry warning metrics.
#[tokio::test(flavor = "multi_thread")]
async fn spiffe_mtls_stream_upstream_principal_and_cert_expiry_metrics() {
    use axon_cluster::{Allow, Cluster, ClusterConfig, MemoryDiscovery, Rules, Tls};
    use axon_net::rustls::pki_types::PrivatePkcs8KeyDer;
    use axon_net::rustls::{ClientConfig, RootCertStore, ServerConfig, server::WebPkiClientVerifier};
    use axon_net::{PlaintextPolicy, WorkloadCertIdentity, WorkloadServerVerifier};
    use axon_stream::{Access, DeliveryPolicy, StreamEvent, StreamKey, StreamNode, StreamNodeConfig, SubscribeOptions};
    use std::collections::BTreeMap;
    use std::sync::Arc;

    let ca_key = rcgen::KeyPair::generate().unwrap();
    let mut ca_params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
    ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    ca_params.distinguished_name.push(rcgen::DnType::CommonName, "stream-ca");
    let ca_cert = ca_params.self_signed(&ca_key).unwrap();

    let now_secs = axon::trace::unix_micros() / 1_000_000;
    let make_tls = |spiffe_uri: &str, ttl_secs: u64| -> Tls {
        let key = rcgen::KeyPair::generate().unwrap();
        let mut leaf = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
        leaf.subject_alt_names.push(rcgen::SanType::URI(spiffe_uri.try_into().unwrap()));
        leaf.not_before = (std::time::SystemTime::UNIX_EPOCH + Duration::from_secs(now_secs.saturating_sub(60))).into();
        leaf.not_after = (std::time::SystemTime::UNIX_EPOCH + Duration::from_secs(now_secs + ttl_secs)).into();
        let cert = leaf.signed_by(&key, &ca_cert, &ca_key).unwrap().der().clone();
        let key = PrivatePkcs8KeyDer::from(key.serialize_der());
        let mut roots = RootCertStore::empty();
        roots.add(ca_cert.der().clone()).unwrap();
        let roots = Arc::new(roots);
        let provider = Arc::new(axon_net::default_crypto_provider());
        let verifier = WorkloadServerVerifier::spiffe(roots.clone(), "cluster.local").unwrap();
        Tls {
            server: Arc::new(
                ServerConfig::builder_with_provider(provider.clone())
                    .with_safe_default_protocol_versions()
                    .unwrap()
                    .with_client_cert_verifier(
                        WebPkiClientVerifier::builder_with_provider(roots, provider.clone()).build().unwrap(),
                    )
                    .with_single_cert(vec![cert.clone()], key.clone_key().into())
                    .unwrap(),
            ),
            client: Arc::new(
                ClientConfig::builder_with_provider(provider)
                    .with_safe_default_protocol_versions()
                    .unwrap()
                    .dangerous()
                    .with_custom_certificate_verifier(verifier)
                    .with_client_auth_cert(vec![cert], key.into())
                    .unwrap(),
            ),
        }
    };

    let origin_uri = "spiffe://cluster.local/ns/default/sa/origin";
    let spoof_uri = "spiffe://cluster.local/ns/default/sa/guest";
    let leaf_uri = "spiffe://cluster.local/ns/default/sa/frontend";

    let discovery = MemoryDiscovery::new();
    let start_cluster = async |id: &str, role: &str, tls: Tls| {
        let mut transport = axon_net::Config::new(id, WorkloadCertIdentity::spiffe("cluster.local"));
        transport.plaintext_policy = PlaintextPolicy::RequireVerifiedPeer;
        // Short warning window (10 min) so the 120 s cert triggers cert_expiring_soon in metrics.
        transport.cert_expiry_warning = Some(Duration::from_secs(600));
        let mut cfg = ClusterConfig::new("127.0.0.1:0".parse().unwrap(), transport, discovery.clone());
        // Short discovery poll for fast test convergence.
        cfg.poll_interval = Duration::from_millis(50);
        cfg.tls = Some(tls);
        cfg.labels.insert("role".into(), role.into());
        let sys = ActorSystem::builder().build().unwrap();
        let cluster = Cluster::start(&sys, cfg).await.unwrap();
        (sys, cluster)
    };

    // Origin has a 120 s leaf cert (within the 600 s warning window).
    let (sys_origin, cluster_origin) = start_cluster("origin-1", "origin", make_tls(origin_uri, 120)).await;
    // Spoof advertises `role=origin` with a guest SPIFFE identity.
    let (sys_spoof, cluster_spoof) = start_cluster("spoof-1", "origin", make_tls(spoof_uri, 3600)).await;
    let (sys_leaf, cluster_leaf) = start_cluster("frontend-1", "leaf", make_tls(leaf_uri, 3600)).await;

    let rules = Arc::new(
        Rules::new()
            .allow(origin_uri, Allow::stream("events", [Access::Publish]))
            .allow(leaf_uri, Allow::stream("events", [Access::Subscribe, Access::Replay])),
    );

    let key = StreamKey::new("events", "updates");
    let mut origin_scfg = StreamNodeConfig::new(vec![]);
    origin_scfg.authorizer = rules.clone();
    let stream_origin = StreamNode::start(&cluster_origin, origin_scfg).await.unwrap();
    stream_origin.open_stream(&key, 1, DeliveryPolicy::ReplayRequired).await.unwrap();
    stream_origin.publish(&key, vec![bytes::Bytes::from_static(b"verified-origin")]).unwrap();

    let stream_spoof = StreamNode::start(&cluster_spoof, StreamNodeConfig::new(vec![])).await.unwrap();
    stream_spoof.open_stream(&key, 1, DeliveryPolicy::ReplayRequired).await.unwrap();
    stream_spoof.publish(&key, vec![bytes::Bytes::from_static(b"spoofed-origin")]).unwrap();

    let tier: BTreeMap<String, String> = [("role".into(), "origin".into())].into();
    let mut leaf_scfg = StreamNodeConfig::new(vec![tier]).require_upstream_principal(origin_uri);
    leaf_scfg.authorizer = rules;
    let stream_leaf = StreamNode::start(&cluster_leaf, leaf_scfg).await.unwrap();

    let mut sub = stream_leaf.subscribe(&key, SubscribeOptions::default()).unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while tokio::time::Instant::now() < deadline && stream_leaf.parent_of(&key).as_deref() != Some("origin-1") {
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(stream_leaf.parent_of(&key).as_deref(), Some("origin-1"));

    stream_origin.publish(&key, vec![bytes::Bytes::from_static(b"live-verified")]).unwrap();
    let got = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(StreamEvent::Batch(batch)) = sub.next().await {
                return batch.records()[0].clone();
            }
        }
    })
    .await
    .expect("verified origin batch received");
    assert_eq!(&got[..], b"live-verified");

    // Prometheus scrape exposes cert_expiring_soon and verified SPIFFE principal grouping.
    let agg_text = scrape_prometheus(&sys_leaf, Some(&cluster_leaf), Some(&stream_leaf), &ScrapeConfig::default());
    assert!(agg_text.contains("axon_cluster_transport_cert_min_expiry_seconds"), "{agg_text}");
    assert!(agg_text.contains("axon_cluster_transport_cert_expiring_soon"), "{agg_text}");
    let by_principal =
        ScrapeConfig { connections: ConnectionMetrics::ByPrincipal { max_groups: 8 }, ..Default::default() };
    let principal_text = scrape_prometheus(&sys_leaf, Some(&cluster_leaf), Some(&stream_leaf), &by_principal);
    assert!(principal_text.contains(origin_uri), "expected verified SPIFFE principal label: {principal_text}");

    drop((sub, stream_leaf, stream_spoof, stream_origin));
    sys_leaf.shutdown().await.unwrap();
    sys_spoof.shutdown().await.unwrap();
    sys_origin.shutdown().await.unwrap();
}
