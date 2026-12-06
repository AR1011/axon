//! OpenTelemetry OTLP/HTTP JSON trace encoding and non-blocking background span exporter.
//!
//! [`encode_otlp_traces_json`] and [`OtlpResource`] work with `--no-default-features` (JSON only).
//! Enable feature `otlp` for [`OtlpExporter`], which drains [`axon::Tracer`] segments in a background
//! task with bounded queue depth and per-trace span caps so tracing never blocks actor threads.

use std::collections::BTreeMap;

use serde_json::{Map, Number, Value};

use crate::traces::SpanRecord;

/// Resource identity attached to exported OTLP trace payloads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OtlpResource {
    pub service_name: String,
    pub service_instance_id: String,
    pub attributes: BTreeMap<String, String>,
}

impl OtlpResource {
    pub fn new(service_name: impl Into<String>, service_instance_id: impl Into<String>) -> Self {
        Self {
            service_name: service_name.into(),
            service_instance_id: service_instance_id.into(),
            attributes: BTreeMap::new(),
        }
    }
}

const DEC_PAIRS: &[u8; 200] = b"\
0001020304050607080910111213141516171819\
2021222324252627282930313233343536373839\
4041424344454647484950515253545556575859\
6061626364656667686970717273747576777879\
8081828384858687888990919293949596979899";

#[inline]
pub(crate) fn u64_to_string(mut n: u64) -> String {
    let mut buf = [0u8; 20];
    let mut pos = buf.len();
    while n >= 100 {
        let rem = (n % 100) as usize * 2;
        n /= 100;
        pos -= 2;
        buf[pos] = DEC_PAIRS[rem];
        buf[pos + 1] = DEC_PAIRS[rem + 1];
    }
    if n >= 10 {
        let rem = n as usize * 2;
        pos -= 2;
        buf[pos] = DEC_PAIRS[rem];
        buf[pos + 1] = DEC_PAIRS[rem + 1];
    } else {
        pos -= 1;
        buf[pos] = b'0' + n as u8;
    }
    std::str::from_utf8(&buf[pos..]).expect("ascii digits").to_owned()
}

#[inline]
fn otlp_string_attr(key: &str, value: &str) -> Value {
    let mut inner = Map::new();
    inner.insert("stringValue".to_owned(), Value::String(value.to_owned()));
    let mut outer = Map::new();
    outer.insert("key".to_owned(), Value::String(key.to_owned()));
    outer.insert("value".to_owned(), Value::Object(inner));
    Value::Object(outer)
}

#[inline]
fn otlp_int_attr(key: &str, value: u64) -> Value {
    let mut inner = Map::new();
    inner.insert("intValue".to_owned(), Value::String(u64_to_string(value)));
    let mut outer = Map::new();
    outer.insert("key".to_owned(), Value::String(key.to_owned()));
    outer.insert("value".to_owned(), Value::Object(inner));
    Value::Object(outer)
}

/// Encodes `spans` into an OpenTelemetry OTLP/HTTP JSON `ExportTraceServiceRequest` document
/// (`POST /v1/traces`, `Content-Type: application/json`).
pub fn encode_otlp_traces_json(resource: &OtlpResource, spans: &[SpanRecord]) -> Value {
    let mut resource_attrs =
        Vec::with_capacity(1 + usize::from(!resource.service_instance_id.is_empty()) + resource.attributes.len());
    resource_attrs.push(otlp_string_attr("service.name", &resource.service_name));
    if !resource.service_instance_id.is_empty() {
        resource_attrs.push(otlp_string_attr("service.instance.id", &resource.service_instance_id));
    }
    for (k, v) in &resource.attributes {
        resource_attrs.push(otlp_string_attr(k, v));
    }

    let mut encoded_spans = Vec::with_capacity(spans.len());
    for span in spans {
        let start_ns = span.start_us.saturating_mul(1_000);
        let end_ns = start_ns.saturating_add(span.busy_ns);
        // OTLP SpanKind enum values: 1=INTERNAL, 2=SERVER, 3=CLIENT, 5=CONSUMER.
        let kind: u8 = match span.kind.as_str() {
            "handle" => 2,
            "call" => 3,
            "stream" => 5,
            _ => 1,
        };
        let attr_cap = usize::from(!span.kind.is_empty())
            + usize::from(!span.node_id.is_empty())
            + usize::from(!span.actor.is_empty())
            + usize::from(!span.actor_name.is_empty())
            + usize::from(!span.actor_type.is_empty())
            + usize::from(!span.peer.is_empty())
            + usize::from(span.wait_ns > 0)
            + span.attrs.len();
        let mut attrs = Vec::with_capacity(attr_cap);
        if !span.kind.is_empty() {
            attrs.push(otlp_string_attr("axon.kind", &span.kind));
        }
        if !span.node_id.is_empty() {
            attrs.push(otlp_string_attr("axon.node_id", &span.node_id));
        }
        if !span.actor.is_empty() {
            attrs.push(otlp_string_attr("axon.actor", &span.actor));
        }
        if !span.actor_name.is_empty() {
            attrs.push(otlp_string_attr("axon.actor_name", &span.actor_name));
        }
        if !span.actor_type.is_empty() {
            attrs.push(otlp_string_attr("axon.actor_type", &span.actor_type));
        }
        if !span.peer.is_empty() {
            attrs.push(otlp_string_attr("axon.peer", &span.peer));
        }
        if span.wait_ns > 0 {
            attrs.push(otlp_int_attr("axon.wait_ns", span.wait_ns));
        }
        for (k, v) in &span.attrs {
            attrs.push(otlp_string_attr(k, v));
        }

        let mut status_map = Map::new();
        if span.failed {
            status_map.insert("code".to_owned(), Value::Number(Number::from(2u8)));
            status_map.insert("message".to_owned(), Value::String(span.error.clone()));
        } else {
            status_map.insert("code".to_owned(), Value::Number(Number::from(1u8)));
        }

        // Insert keys in ascending lexicographic order to avoid shifting entries in BTreeMap's leaf node.
        let mut obj = Map::new();
        obj.insert("attributes".to_owned(), Value::Array(attrs));
        obj.insert("endTimeUnixNano".to_owned(), Value::String(u64_to_string(end_ns)));
        obj.insert("kind".to_owned(), Value::Number(Number::from(kind)));
        if !span.links.is_empty() {
            let mut links = Vec::with_capacity(span.links.len());
            for (trace_id, span_id) in &span.links {
                let mut link = Map::new();
                link.insert("spanId".to_owned(), Value::String(span_id.clone()));
                link.insert("traceId".to_owned(), Value::String(trace_id.clone()));
                links.push(Value::Object(link));
            }
            obj.insert("links".to_owned(), Value::Array(links));
        }
        obj.insert("name".to_owned(), Value::String(span.name.clone()));
        if !span.parent.is_empty() {
            obj.insert("parentSpanId".to_owned(), Value::String(span.parent.clone()));
        }
        obj.insert("spanId".to_owned(), Value::String(span.span.clone()));
        obj.insert("startTimeUnixNano".to_owned(), Value::String(u64_to_string(start_ns)));
        obj.insert("status".to_owned(), Value::Object(status_map));
        obj.insert("traceId".to_owned(), Value::String(span.trace.clone()));
        encoded_spans.push(Value::Object(obj));
    }

    let mut scope = Map::new();
    scope.insert("name".to_owned(), Value::String("axon-obs".to_owned()));
    scope.insert("version".to_owned(), Value::String(env!("CARGO_PKG_VERSION").to_owned()));

    let mut scope_span = Map::new();
    scope_span.insert("scope".to_owned(), Value::Object(scope));
    scope_span.insert("spans".to_owned(), Value::Array(encoded_spans));

    let mut res_obj = Map::new();
    res_obj.insert("attributes".to_owned(), Value::Array(resource_attrs));

    let mut resource_span = Map::new();
    resource_span.insert("resource".to_owned(), Value::Object(res_obj));
    resource_span.insert("scopeSpans".to_owned(), Value::Array(vec![Value::Object(scope_span)]));

    let mut root = Map::new();
    root.insert("resourceSpans".to_owned(), Value::Array(vec![Value::Object(resource_span)]));
    Value::Object(root)
}

#[cfg(feature = "otlp")]
mod exporter {
    use std::collections::{BTreeMap, HashMap, VecDeque};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;

    use axon::{ActorSystem, ExtensionFuture, SystemExtension, WeakActorSystem};
    use parking_lot::Mutex;
    use tokio::sync::Notify;
    use tokio::task::JoinHandle;
    use tokio::time::MissedTickBehavior;

    use super::{OtlpResource, encode_otlp_traces_json};
    use crate::traces::SpanRecord;

    /// Configuration for [`OtlpExporter`].
    #[derive(Clone, Debug)]
    pub struct OtlpConfig {
        /// OTLP/HTTP traces endpoint, e.g. `http://127.0.0.1:4318/v1/traces`.
        pub endpoint: String,
        /// OpenTelemetry `service.name` resource attribute.
        pub service_name: String,
        /// Extra resource attributes attached to every exported batch.
        pub resource_attributes: BTreeMap<String, String>,
        /// Extra HTTP headers sent on every export request (for example `Authorization`).
        pub headers: BTreeMap<String, String>,
        /// How often the background task drains the tracer ring and exports queued spans.
        pub flush_interval: Duration,
        /// Per-request HTTP timeout.
        pub timeout: Duration,
        /// Maximum spans encoded in a single HTTP POST batch.
        pub max_batch_spans: usize,
        /// Maximum spans exported per trace id (bounds runaway traces; excess increments `capped_trace_spans`).
        /// Set to `0` for no per-trace cap.
        pub max_spans_per_trace: usize,
        /// Maximum spans buffered in memory before oldest spans are dropped (`dropped_spans`).
        pub max_queue_spans: usize,
    }

    impl OtlpConfig {
        pub fn new(endpoint: impl Into<String>, service_name: impl Into<String>) -> Self {
            Self {
                endpoint: endpoint.into(),
                service_name: service_name.into(),
                resource_attributes: BTreeMap::new(),
                headers: BTreeMap::new(),
                flush_interval: Duration::from_secs(2),
                timeout: Duration::from_secs(5),
                max_batch_spans: 512,
                max_spans_per_trace: 128,
                max_queue_spans: 4096,
            }
        }

        pub fn header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
            self.headers.insert(name.into(), value.into());
            self
        }

        pub fn resource_attr(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
            self.resource_attributes.insert(key.into(), value.into());
            self
        }

        fn validate(&self) -> Result<(), String> {
            if self.endpoint.trim().is_empty() {
                return Err("OtlpConfig::endpoint must not be empty".into());
            }
            if self.service_name.trim().is_empty() {
                return Err("OtlpConfig::service_name must not be empty".into());
            }
            if self.flush_interval < Duration::from_millis(10) {
                return Err("OtlpConfig::flush_interval must be at least 10ms".into());
            }
            if self.timeout.is_zero() {
                return Err("OtlpConfig::timeout must be non-zero".into());
            }
            if self.max_batch_spans == 0 || self.max_queue_spans == 0 {
                return Err("OtlpConfig::max_batch_spans and max_queue_spans must be at least 1".into());
            }
            Ok(())
        }
    }

    /// Cumulative counters exposed by [`OtlpExporter::stats`].
    #[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize)]
    pub struct OtlpStats {
        pub exported_spans: u64,
        pub dropped_spans: u64,
        pub capped_trace_spans: u64,
        pub export_batches: u64,
        pub export_failures: u64,
        pub missed_ring_spans: u64,
    }

    /// Bounded LRU-like per-trace span counter keeping memory O(1) while capping runaway traces.
    struct TraceCap {
        limit: usize,
        max_entries: usize,
        counts: HashMap<String, usize>,
        order: VecDeque<String>,
    }

    impl TraceCap {
        fn new(limit: usize, max_entries: usize) -> Self {
            Self { limit, max_entries: max_entries.max(64), counts: HashMap::new(), order: VecDeque::new() }
        }

        fn admit(&mut self, trace: &str) -> bool {
            if self.limit == 0 {
                return true;
            }
            if let Some(count) = self.counts.get_mut(trace) {
                if *count >= self.limit {
                    return false;
                }
                *count += 1;
                return true;
            }
            if self.counts.len() >= self.max_entries
                && let Some(oldest) = self.order.pop_front()
            {
                self.counts.remove(&oldest);
            }
            let key = trace.to_owned();
            self.order.push_back(key.clone());
            self.counts.insert(key, 1);
            true
        }
    }

    struct State {
        cursor: u64,
        queue: VecDeque<SpanRecord>,
        trace_cap: TraceCap,
    }

    struct Counters {
        exported_spans: AtomicU64,
        dropped_spans: AtomicU64,
        capped_trace_spans: AtomicU64,
        export_batches: AtomicU64,
        export_failures: AtomicU64,
        missed_ring_spans: AtomicU64,
    }

    impl Counters {
        fn new() -> Self {
            Self {
                exported_spans: AtomicU64::new(0),
                dropped_spans: AtomicU64::new(0),
                capped_trace_spans: AtomicU64::new(0),
                export_batches: AtomicU64::new(0),
                export_failures: AtomicU64::new(0),
                missed_ring_spans: AtomicU64::new(0),
            }
        }

        fn snapshot(&self) -> OtlpStats {
            OtlpStats {
                exported_spans: self.exported_spans.load(Ordering::Relaxed),
                dropped_spans: self.dropped_spans.load(Ordering::Relaxed),
                capped_trace_spans: self.capped_trace_spans.load(Ordering::Relaxed),
                export_batches: self.export_batches.load(Ordering::Relaxed),
                export_failures: self.export_failures.load(Ordering::Relaxed),
                missed_ring_spans: self.missed_ring_spans.load(Ordering::Relaxed),
            }
        }
    }

    struct Inner {
        system: WeakActorSystem,
        node_id: String,
        resource: OtlpResource,
        cfg: OtlpConfig,
        client: reqwest::Client,
        state: Mutex<State>,
        counters: Counters,
        stop: Notify,
        task: Mutex<Option<JoinHandle<()>>>,
    }

    impl Inner {
        /// Drains newly recorded spans from the system's tracer ring into the bounded local queue.
        fn drain_ring(&self) {
            let Some(system) = self.system.upgrade() else { return };
            let mut state = self.state.lock();
            let after = state.cursor;
            let page = system.tracer().since_segments(after, self.cfg.max_queue_spans);
            if page.is_empty() {
                return;
            }
            let mut names = HashMap::new();
            let mut first_seq = None;
            let mut last_seq = after;
            for span in page.iter() {
                if first_seq.is_none() {
                    first_seq = Some(span.seq);
                }
                last_seq = span.seq;
                let actor_name =
                    span.actor.and_then(|(id, _)| names.entry(id).or_insert_with(|| system.name_of(id)).clone());
                let record = SpanRecord::new(span, &self.node_id, actor_name.as_deref().unwrap_or_default());
                if !state.trace_cap.admit(&record.trace) {
                    self.counters.capped_trace_spans.fetch_add(1, Ordering::Relaxed);
                    continue;
                }
                if state.queue.len() >= self.cfg.max_queue_spans {
                    state.queue.pop_front();
                    self.counters.dropped_spans.fetch_add(1, Ordering::Relaxed);
                }
                state.queue.push_back(record);
            }
            if let Some(first) = first_seq
                && after > 0
                && first > after + 1
            {
                self.counters.missed_ring_spans.fetch_add(first - after - 1, Ordering::Relaxed);
            }
            state.cursor = last_seq;
        }

        async fn export_once(&self) -> Result<(), String> {
            self.drain_ring();
            loop {
                let batch: Vec<SpanRecord> = {
                    let mut state = self.state.lock();
                    let take = state.queue.len().min(self.cfg.max_batch_spans);
                    if take == 0 {
                        return Ok(());
                    }
                    state.queue.drain(..take).collect()
                };
                let count = batch.len() as u64;
                let payload = encode_otlp_traces_json(&self.resource, &batch);
                let mut req = self.client.post(&self.cfg.endpoint).json(&payload);
                for (k, v) in &self.cfg.headers {
                    req = req.header(k.as_str(), v.as_str());
                }
                match req.send().await {
                    Ok(resp) if resp.status().is_success() => {
                        self.counters.export_batches.fetch_add(1, Ordering::Relaxed);
                        self.counters.exported_spans.fetch_add(count, Ordering::Relaxed);
                    }
                    Ok(resp) => {
                        self.counters.export_failures.fetch_add(1, Ordering::Relaxed);
                        self.counters.dropped_spans.fetch_add(count, Ordering::Relaxed);
                        return Err(format!("OTLP endpoint returned HTTP {}", resp.status()));
                    }
                    Err(err) => {
                        self.counters.export_failures.fetch_add(1, Ordering::Relaxed);
                        self.counters.dropped_spans.fetch_add(count, Ordering::Relaxed);
                        return Err(err.to_string());
                    }
                }
            }
        }
    }

    impl SystemExtension for Inner {
        fn name(&self) -> &str {
            "otlp-exporter"
        }

        fn shutdown(&self, budget: Duration) -> ExtensionFuture {
            self.stop.notify_one();
            let task = self.task.lock().take();
            let deadline = budget.min(self.cfg.timeout);
            Box::pin(async move {
                if let Some(handle) = task {
                    let _ = tokio::time::timeout(deadline, handle).await;
                }
                Ok(())
            })
        }

        fn close(&self) {
            self.stop.notify_one();
            if let Some(handle) = self.task.lock().take() {
                handle.abort();
            }
        }
    }

    /// Background OpenTelemetry OTLP/HTTP JSON span exporter attached to an [`ActorSystem`].
    /// Dropping this handle does not stop exporting; the system owns its lifecycle and flushes it on shutdown.
    #[derive(Clone)]
    pub struct OtlpExporter(Arc<Inner>);

    impl OtlpExporter {
        pub fn start(system: &ActorSystem, node_id: impl Into<String>, config: OtlpConfig) -> Result<Self, String> {
            config.validate()?;
            let client = reqwest::Client::builder()
                .timeout(config.timeout)
                .build()
                .map_err(|e| format!("build OTLP HTTP client: {e}"))?;
            let node_id = node_id.into();
            let resource = OtlpResource {
                service_name: config.service_name.clone(),
                service_instance_id: node_id.clone(),
                attributes: config.resource_attributes.clone(),
            };
            let max_entries = config.max_queue_spans;
            let max_per_trace = config.max_spans_per_trace;
            let inner = Arc::new(Inner {
                system: system.downgrade(),
                node_id,
                resource,
                cfg: config,
                client,
                state: Mutex::new(State {
                    cursor: 0,
                    queue: VecDeque::new(),
                    trace_cap: TraceCap::new(max_per_trace, max_entries),
                }),
                counters: Counters::new(),
                stop: Notify::new(),
                task: Mutex::default(),
            });
            system.attach_extension(inner.clone()).map_err(|e| e.to_string())?;
            let worker = inner.clone();
            let handle = tokio::spawn(async move {
                let mut tick = tokio::time::interval(worker.cfg.flush_interval);
                tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
                tick.tick().await;
                loop {
                    tokio::select! {
                        _ = tick.tick() => {
                            let _ = worker.export_once().await;
                        }
                        () = worker.stop.notified() => {
                            let _ = worker.export_once().await;
                            return;
                        }
                    }
                }
            });
            *inner.task.lock() = Some(handle);
            Ok(Self(inner))
        }

        /// Immediately drains the local tracer ring and flushes pending spans to the OTLP endpoint.
        pub async fn flush(&self) -> Result<(), String> {
            self.0.export_once().await
        }

        /// Cumulative export, drop, and per-trace cap counters.
        pub fn stats(&self) -> OtlpStats {
            self.0.counters.snapshot()
        }
    }
}

#[cfg(feature = "otlp")]
pub use exporter::{OtlpConfig, OtlpExporter, OtlpStats};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encodes_otlp_json_with_w3c_ids_attrs_status_and_links() {
        let mut resource = OtlpResource::new("demo-svc", "node-1");
        resource.attributes.insert("deployment.environment".into(), "test".into());
        let mut attrs = BTreeMap::new();
        attrs.insert("custom.key".into(), "custom.val".into());
        let spans = vec![
            SpanRecord {
                trace: "0123456789abcdef0123456789abcdef".into(),
                span: "fedcba9876543210".into(),
                parent: "1111222233334444".into(),
                kind: "handle".into(),
                name: "Ping".into(),
                node_id: "node-1".into(),
                actor: "0:1:1".into(),
                actor_name: "worker".into(),
                actor_type: "Worker".into(),
                peer: "node-2".into(),
                start_us: 1_000_000,
                wait_ns: 250,
                busy_ns: 5_000,
                failed: true,
                error: "timeout".into(),
                attrs,
                links: vec![("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(), "bbbbbbbbbbbbbbbb".into())],
            },
            SpanRecord {
                trace: "0123456789abcdef0123456789abcdef".into(),
                span: "1111222233334444".into(),
                kind: "call".into(),
                name: "rpc".into(),
                start_us: 999_000,
                busy_ns: 2_000,
                ..Default::default()
            },
        ];

        let doc = encode_otlp_traces_json(&resource, &spans);
        let rs = &doc["resourceSpans"][0];
        let r_attrs = rs["resource"]["attributes"].as_array().unwrap();
        assert!(r_attrs.iter().any(|a| a["key"] == "service.name" && a["value"]["stringValue"] == "demo-svc"));
        assert!(r_attrs.iter().any(|a| a["key"] == "service.instance.id" && a["value"]["stringValue"] == "node-1"));
        assert!(r_attrs.iter().any(|a| a["key"] == "deployment.environment" && a["value"]["stringValue"] == "test"));

        let encoded = rs["scopeSpans"][0]["spans"].as_array().unwrap();
        assert_eq!(encoded.len(), 2);
        assert_eq!(encoded[0]["traceId"], "0123456789abcdef0123456789abcdef");
        assert_eq!(encoded[0]["spanId"], "fedcba9876543210");
        assert_eq!(encoded[0]["parentSpanId"], "1111222233334444");
        assert_eq!(encoded[0]["kind"], 2);
        assert_eq!(encoded[0]["startTimeUnixNano"], "1000000000");
        assert_eq!(encoded[0]["endTimeUnixNano"], "1000005000");
        assert_eq!(encoded[0]["status"]["code"], 2);
        assert_eq!(encoded[0]["status"]["message"], "timeout");
        assert_eq!(encoded[0]["links"][0]["traceId"], "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
        assert_eq!(encoded[1]["kind"], 3);
        assert!(encoded[1].get("parentSpanId").is_none());
        assert_eq!(encoded[1]["status"]["code"], 1);
    }
}
