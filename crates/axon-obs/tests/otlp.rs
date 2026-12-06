#![cfg(feature = "otlp")]

use std::sync::Arc;
use std::time::Duration;

use axon::{Actor, ActorSystem, Context, TraceContext};
use axon_obs::{OtlpConfig, OtlpExporter};
use parking_lot::Mutex;
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

struct Echo;

impl Actor for Echo {
    type Message = &'static str;
    type Error = ();

    fn on_message(&mut self, msg: Self::Message, _cx: &mut Context<'_, Self>) -> Result<(), Self::Error> {
        let _ = msg;
        Ok(())
    }
}

/// Minimal HTTP/1.1 collector returning `status_line` and recording `(headers_lower, json_body)`.
async fn start_mock_collector(
    status_line: &'static str,
) -> (String, Arc<Mutex<Vec<(String, Value)>>>, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let received: Arc<Mutex<Vec<(String, Value)>>> = Arc::new(Mutex::new(Vec::new()));
    let store = received.clone();
    let task = tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else { return };
            let store = store.clone();
            tokio::spawn(async move {
                let mut buf = Vec::with_capacity(4096);
                let mut chunk = [0u8; 2048];
                let header_end;
                loop {
                    let n = match sock.read(&mut chunk).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => n,
                    };
                    buf.extend_from_slice(&chunk[..n]);
                    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        header_end = pos + 4;
                        break;
                    }
                }
                let head = String::from_utf8_lossy(&buf[..header_end]).to_ascii_lowercase();
                let content_len: usize = head
                    .lines()
                    .find_map(|l| l.strip_prefix("content-length:"))
                    .and_then(|v| v.trim().parse().ok())
                    .unwrap_or(0);
                while buf.len() < header_end + content_len {
                    let n = match sock.read(&mut chunk).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => n,
                    };
                    buf.extend_from_slice(&chunk[..n]);
                }
                let body = &buf[header_end..header_end + content_len];
                if let Ok(json) = serde_json::from_slice::<Value>(body) {
                    store.lock().push((head, json));
                }
                let resp = format!("HTTP/1.1 {status_line}\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{{}}");
                let _ = sock.write_all(resp.as_bytes()).await;
                let _ = sock.shutdown().await;
            });
        }
    });
    (format!("http://{addr}/v1/traces"), received, task)
}

#[tokio::test]
async fn otlp_exporter_exports_traced_spans_caps_per_trace_and_counts_failures() {
    let (endpoint, received, server) = start_mock_collector("200 OK").await;
    let system = ActorSystem::builder().build().unwrap();
    let mut cfg = OtlpConfig::new(endpoint, "demo-service")
        .header("X-Collector-Token", "secret-token")
        .resource_attr("env", "test");
    // Fast interval for test responsiveness; explicit flush also drives export deterministically.
    cfg.flush_interval = Duration::from_secs(60);
    // Cap each trace at 2 spans to verify runaway-trace protection.
    cfg.max_spans_per_trace = 2;
    let exporter = OtlpExporter::start(&system, "node-a", cfg).unwrap();

    let actor = system.spawn(Echo).name("echo").start().unwrap();
    // Send 4 messages under the same trace id: 2 should export, 2 should be capped.
    let shared_trace = TraceContext::root();
    for _ in 0..4 {
        shared_trace.scope(async { actor.send("ping").await.unwrap() }).await;
    }
    // Send 1 message under a distinct trace id: must export cleanly.
    let other_trace = TraceContext::root();
    other_trace.scope(async { actor.send("pong").await.unwrap() }).await;

    axon_testkit::eventually("all 5 spans recorded in tracer ring", || async { system.tracer().recorded() >= 5 }).await;

    exporter.flush().await.unwrap();
    let stats = exporter.stats();
    assert_eq!(stats.exported_spans, 3, "2 from shared trace + 1 from other trace: {stats:?}");
    assert_eq!(stats.capped_trace_spans, 2, "excess 2 spans from shared trace capped: {stats:?}");
    assert_eq!(stats.export_batches, 1);
    assert_eq!(stats.export_failures, 0);

    let payloads = received.lock().clone();
    assert_eq!(payloads.len(), 1);
    assert!(payloads[0].0.contains("x-collector-token: secret-token"), "custom header missing");
    let spans = payloads[0].1["resourceSpans"][0]["scopeSpans"][0]["spans"].as_array().unwrap();
    assert_eq!(spans.len(), 3);
    let r_attrs = payloads[0].1["resourceSpans"][0]["resource"]["attributes"].as_array().unwrap();
    assert!(r_attrs.iter().any(|a| a["key"] == "service.name" && a["value"]["stringValue"] == "demo-service"));
    assert!(r_attrs.iter().any(|a| a["key"] == "env" && a["value"]["stringValue"] == "test"));

    system.shutdown().await.unwrap();
    server.abort();

    // Verify export errors increment export_failures and dropped_spans without blocking or panicking.
    let (bad_endpoint, _, bad_server) = start_mock_collector("503 Service Unavailable").await;
    let sys2 = ActorSystem::builder().build().unwrap();
    let mut cfg2 = OtlpConfig::new(bad_endpoint, "demo-service");
    // Explicit flush drives the single failing request.
    cfg2.flush_interval = Duration::from_secs(60);
    let exporter2 = OtlpExporter::start(&sys2, "node-b", cfg2).unwrap();
    let actor2 = sys2.spawn(Echo).start().unwrap();
    TraceContext::root().scope(async { actor2.send("fail-me").await.unwrap() }).await;
    axon_testkit::eventually("span recorded", || async { sys2.tracer().recorded() >= 1 }).await;
    assert!(exporter2.flush().await.is_err());
    let s2 = exporter2.stats();
    assert_eq!(s2.export_failures, 1);
    assert_eq!(s2.dropped_spans, 1);
    sys2.shutdown().await.unwrap();
    bad_server.abort();
}
