//! Prometheus text exposition (0.0.4 and native histogram text) and scrape-on-demand bounded-cardinality collection.
//!
//! Usable directly with `--no-default-features` (no `dashboard` feature, no HTTP server, no background sampler loop):
//! call [`scrape_prometheus`] or build a [`MetricsScraper`] and serve the returned text on your own `/metrics` route.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write;
use std::sync::atomic::{AtomicU64, Ordering};

use axon::{ActorDiagnostics, ActorSystem, Histogram, HistogramSnapshot, Lane, RejectReason, Timings, WeakActorSystem};
use axon_cluster::{Cluster, KEYED_ENDS, KEYED_STARTS, PeerStats, REJECTION_NAMES, View, WeakCluster};
use axon_stream::{NamespaceStats, RelayStats, StreamNode};

use crate::model::{ActorTypeSnapshot, Sample, Value};

/// Legacy bucket stride: every 16th bucket (powers of four from 15 ns to 275 s), 18 exact bounds plus `+Inf`.
const EVERY: usize = 16;

/// Twelve exact `axon::Histogram` bucket indices spanning ~98 µs to ~5.37 s (~2.5x spacing):
/// 98 µs, 262 µs, 786 µs, 1.84 ms, 4.19 ms, 10.5 ms, 25.2 ms, 67.1 ms, 201 ms, 537 ms, 1.61 s, 5.37 s.
const COMPACT_BUCKETS: [usize; 12] = [115, 127, 139, 149, 159, 169, 179, 191, 203, 215, 227, 241];

/// Overflow label value used whenever a bounded label dimension exceeds its configured cap.
pub const OTHER_LABEL: &str = "_other";

/// Per-connection cardinality policy for [`ScrapeConfig`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ConnectionMetrics {
    /// Emit zero per-peer `peer` labels (prevents ephemeral pod-IP churn). Emits aggregate node transport
    /// counters/gauges by `(direction, lane)` and relies on uncapped `axon_link_*` region/protocol counters.
    #[default]
    Off,
    /// Group live connections by peer principal (`principal`/`service`/`role` metadata label or host prefix),
    /// capping at `max_groups` and folding overflow into `principal="_other"`.
    ByPrincipal { max_groups: usize },
    /// Opt-in per-peer debug mode keeping at most `max_peers` peers by traffic and folding overflow into `peer="_other"`.
    PerPeer { max_peers: usize },
}

/// Stream cardinality policy for [`ScrapeConfig`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StreamMetrics {
    /// Emit per-namespace stream gauges and counters with a `namespace` label (never per `StreamKey`),
    /// capping at `max_namespaces` and folding overflow into `namespace="_other"`.
    ByNamespace { max_namespaces: usize },
    /// Emit aggregate node-level stream metrics only (no `namespace` label).
    Aggregate,
}

impl Default for StreamMetrics {
    fn default() -> Self {
        Self::ByNamespace { max_namespaces: 32 }
    }
}

/// Actor timing histogram policy for [`ActorMetrics::ByType`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum TimingMode {
    /// Omit actor timing histograms from Prometheus scrapes (default: keeps series count compact).
    #[default]
    Off,
    /// Emit per-actor-type timing histograms (`mailbox_wait`, `handler`, `turn`, `timer_lag`), omitting per-message labels.
    TypeOnly,
    /// Emit per-actor-type and per-message timing histograms.
    Full,
}

/// Actor cardinality policy for [`ScrapeConfig`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ActorMetrics {
    /// Emit per-actor-type series capped at `max_types` (overflow folded into `actor_type="_other"`).
    ByType { max_types: usize, timings: TimingMode },
    /// Emit aggregate actor metrics across all types (no `actor_type` label).
    Aggregate,
}

impl Default for ActorMetrics {
    fn default() -> Self {
        Self::ByType { max_types: 64, timings: TimingMode::Off }
    }
}

/// Prometheus histogram rendering format.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum HistogramMode {
    /// Default: 12 log-spaced latency buckets (~98 µs..~5.37 s) plus `+Inf`, `_sum` and `_count` (15 series/histogram).
    #[default]
    CompactBuckets,
    /// Legacy 19-bound power-of-four buckets (15 ns..275 s + `+Inf`), `_sum` and `_count` (21 series/histogram).
    LegacyBuckets,
    /// Sparse native histogram text format (1 series/histogram preserving axon's 8-per-power-of-two buckets).
    Native,
    /// Emit only `_sum` and `_count` (2 series/histogram, zero `_bucket` series).
    SummaryOnly,
}

/// Section toggles controlling which metric groups are collected during a scrape.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MetricSections {
    pub runtime: bool,
    pub actors: bool,
    pub cluster: bool,
    pub links: bool,
    pub connections: bool,
    pub streams: bool,
    pub quotas: bool,
    pub trace: bool,
}

impl Default for MetricSections {
    fn default() -> Self {
        Self {
            runtime: true,
            actors: true,
            cluster: true,
            links: true,
            connections: true,
            streams: true,
            quotas: true,
            trace: true,
        }
    }
}

/// Bounded-cardinality configuration for scrape-on-demand Prometheus exposition.
///
/// Defaults keep a typical node around 150–250 series with zero per-peer pod-IP churn.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScrapeConfig {
    pub sections: MetricSections,
    pub connections: ConnectionMetrics,
    pub streams: StreamMetrics,
    pub actors: ActorMetrics,
    /// Named actors given their own `axon_persisted_actor_*` series (empty by default).
    pub persisted_actors: Vec<String>,
    pub histograms: HistogramMode,
    /// Maximum actors scanned per scrape when aggregating actor-type totals.
    pub scan_limit: usize,
    /// Hard cap on total emitted Prometheus series per scrape; dropped series increment
    /// `axon_metrics_series_capped_total`.
    pub max_series: Option<usize>,
}

/// Module-scoped alias for [`ScrapeConfig`].
pub type MetricsConfig = ScrapeConfig;

impl Default for ScrapeConfig {
    fn default() -> Self {
        Self {
            sections: MetricSections::default(),
            connections: ConnectionMetrics::Off,
            streams: StreamMetrics::default(),
            actors: ActorMetrics::default(),
            persisted_actors: Vec::new(),
            histograms: HistogramMode::CompactBuckets,
            scan_limit: 16_384,
            max_series: Some(2000),
        }
    }
}

/// Reusable scrape-on-demand Prometheus exporter that holds weak references to the system and cluster
/// and tracks cumulative `axon_metrics_series_capped_total` across scrapes.
pub struct MetricsScraper {
    system: WeakActorSystem,
    cluster: Option<WeakCluster>,
    streams: Option<StreamNode>,
    config: ScrapeConfig,
    capped_total: AtomicU64,
}

impl MetricsScraper {
    pub fn new(system: &ActorSystem) -> Self {
        Self {
            system: system.downgrade(),
            cluster: None,
            streams: None,
            config: ScrapeConfig::default(),
            capped_total: AtomicU64::new(0),
        }
    }

    pub fn with_cluster(mut self, cluster: &Cluster) -> Self {
        self.cluster = Some(cluster.downgrade());
        self
    }

    pub fn with_streams(mut self, streams: &StreamNode) -> Self {
        self.streams = Some(streams.clone());
        self
    }

    pub fn with_config(mut self, config: ScrapeConfig) -> Self {
        self.config = config;
        self
    }

    pub fn config(&self) -> &ScrapeConfig {
        &self.config
    }

    /// Cumulative series dropped by [`ScrapeConfig::max_series`] across all scrapes on this scraper.
    pub fn capped_total(&self) -> u64 {
        self.capped_total.load(Ordering::Relaxed)
    }

    /// Collects fresh metrics and renders them in Prometheus text format.
    pub fn scrape(&self) -> String {
        let Some(system) = self.system.upgrade() else { return String::new() };
        let cluster = self.cluster.as_ref().and_then(WeakCluster::upgrade);
        scrape_with_counter(&system, cluster.as_ref(), self.streams.as_ref(), &self.config, &self.capped_total)
    }
}

/// Scrapes `system` (with optional `cluster` and `streams`) on demand using `config` and returns Prometheus text.
pub fn scrape_prometheus(
    system: &ActorSystem,
    cluster: Option<&Cluster>,
    streams: Option<&StreamNode>,
    config: &ScrapeConfig,
) -> String {
    let counter = AtomicU64::new(0);
    scrape_with_counter(system, cluster, streams, config, &counter)
}

pub(crate) fn scrape_with_counter(
    system: &ActorSystem,
    cluster: Option<&Cluster>,
    streams: Option<&StreamNode>,
    config: &ScrapeConfig,
    capped_total: &AtomicU64,
) -> String {
    let samples = collect_samples(system, cluster, streams, config);
    render_with_cap(&samples, config.histograms, config.max_series, capped_total)
}

/// Its name, and whether its nanoseconds are given in seconds. A persisted actor's series are a family apart from its
/// type's, which already count it, so that a `sum` over a family counts each message once.
fn named(sample: &Sample) -> (String, bool) {
    let apart = if sample.labels.contains_key("actor") { "persisted_" } else { "" };
    let mut name = format!("axon_{apart}{}", sample.name.replace('.', "_"));
    let unit = match &*sample.unit {
        "nanoseconds" => "_seconds",
        "bytes" => "_bytes",
        "ratio" => "_ratio",
        _ => "",
    };
    if !name.ends_with(unit) {
        name.push_str(unit);
    }
    if matches!(sample.value, Value::Counter(_)) {
        name.push_str("_total");
    }
    (name, sample.unit == "nanoseconds")
}

/// Rust spells the infinities `inf`; Prometheus reads `+Inf`.
fn number(v: f64) -> String {
    match v {
        f64::INFINITY => "+Inf".into(),
        f64::NEG_INFINITY => "-Inf".into(),
        v => v.to_string(),
    }
}

/// `{a="x",b="y"}` with `extra` last, or nothing when there are none.
fn labels(sample: &Sample, extra: Option<(&str, &str)>) -> String {
    let mut out = String::new();
    for (key, value) in sample.labels.iter().map(|(k, v)| (&**k, v.as_str())).chain(extra) {
        out.push(if out.is_empty() { '{' } else { ',' });
        let _ = write!(out, "{key}=\"");
        for c in value.chars() {
            match c {
                '\\' => out.push_str(r"\\"),
                '"' => out.push_str("\\\""),
                '\n' => out.push_str(r"\n"),
                c => out.push(c),
            }
        }
        out.push('"');
    }
    if !out.is_empty() {
        out.push('}');
    }
    out
}

fn series_cost(value: &Value, mode: HistogramMode) -> usize {
    match value {
        Value::Counter(_) | Value::Gauge(_) => 1,
        Value::Histogram(_) => match mode {
            HistogramMode::CompactBuckets => COMPACT_BUCKETS.len() + 3,
            HistogramMode::LegacyBuckets => 21,
            HistogramMode::Native => 1,
            HistogramMode::SummaryOnly => 2,
        },
    }
}

fn histogram_legacy(out: &mut String, name: &str, sample: &Sample, h: &Histogram) {
    // `+Inf` and `_count` are the buckets' total, so they agree even where a snapshot's count ran ahead of them.
    let mut total = 0;
    for (bucket, n) in h.buckets.iter().enumerate() {
        total += n;
        if bucket % EVERY == EVERY - 1 && bucket < h.buckets.len() - 1 {
            let le = number(Histogram::upper_bound_ns(bucket) as f64 / 1e9);
            let _ = writeln!(out, "{name}_bucket{} {total}", labels(sample, Some(("le", &le))));
        }
    }
    let _ = writeln!(out, "{name}_bucket{} {total}", labels(sample, Some(("le", "+Inf"))));
    let _ = writeln!(out, "{name}_sum{} {}", labels(sample, None), number(h.sum_ns as f64 / 1e9));
    let _ = writeln!(out, "{name}_count{} {total}", labels(sample, None));
}

fn histogram_compact(out: &mut String, name: &str, sample: &Sample, h: &Histogram) {
    let mut total = 0u64;
    let mut next_bound = 0usize;
    for (bucket, n) in h.buckets.iter().enumerate() {
        total += n;
        if next_bound < COMPACT_BUCKETS.len() && bucket == COMPACT_BUCKETS[next_bound] {
            let le = number(Histogram::upper_bound_ns(bucket) as f64 / 1e9);
            let _ = writeln!(out, "{name}_bucket{} {total}", labels(sample, Some(("le", &le))));
            next_bound += 1;
        }
    }
    let _ = writeln!(out, "{name}_bucket{} {total}", labels(sample, Some(("le", "+Inf"))));
    let _ = writeln!(out, "{name}_sum{} {}", labels(sample, None), number(h.sum_ns as f64 / 1e9));
    let _ = writeln!(out, "{name}_count{} {total}", labels(sample, None));
}

fn histogram_summary(out: &mut String, name: &str, sample: &Sample, h: &Histogram) {
    let total: u64 = h.buckets.iter().sum();
    let _ = writeln!(out, "{name}_sum{} {}", labels(sample, None), number(h.sum_ns as f64 / 1e9));
    let _ = writeln!(out, "{name}_count{} {total}", labels(sample, None));
}

fn histogram_native(out: &mut String, name: &str, sample: &Sample, h: &Histogram) {
    let total: u64 = h.buckets.iter().sum();
    let zero_count: u64 = h.buckets[..16].iter().sum();
    let mut spans: Vec<(i32, usize)> = Vec::new();
    let mut deltas: Vec<i64> = Vec::new();
    let mut b = 16usize;
    let mut prev_end = 0i32;
    let mut prev_count = 0i64;
    while b < h.buckets.len() {
        if h.buckets[b] == 0 {
            b += 1;
            continue;
        }
        let start = b;
        while b < h.buckets.len() && h.buckets[b] > 0 {
            let count = h.buckets[b] as i64;
            deltas.push(count - prev_count);
            prev_count = count;
            b += 1;
        }
        let idx = (start - 16) as i32;
        spans.push((idx - prev_end, b - start));
        prev_end = (b - 16) as i32;
    }
    let label_str = labels(sample, None);
    let _ = write!(
        out,
        "{name}{label_str} {{schema:3,count:{total},sum:{},zero_threshold:0.000000015,zero_count:{zero_count}",
        number(h.sum_ns as f64 / 1e9)
    );
    if !spans.is_empty() {
        out.push_str(",positive_spans:[");
        for (i, (offset, len)) in spans.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            let _ = write!(out, "{offset}:{len}");
        }
        out.push_str("],positive_deltas:[");
        for (i, delta) in deltas.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            let _ = write!(out, "{delta}");
        }
        out.push(']');
    }
    out.push_str("}\n");
}

fn write_histogram(out: &mut String, name: &str, sample: &Sample, h: &Histogram, mode: HistogramMode) {
    match mode {
        HistogramMode::CompactBuckets => histogram_compact(out, name, sample, h),
        HistogramMode::LegacyBuckets => histogram_legacy(out, name, sample, h),
        HistogramMode::Native => histogram_native(out, name, sample, h),
        HistogramMode::SummaryOnly => histogram_summary(out, name, sample, h),
    }
}

/// Renders `samples` in Prometheus 0.0.4 text format (legacy 19-bound power-of-four histogram buckets).
/// Families appear in name order, each once with its HELP and TYPE.
pub fn render(samples: &[Sample]) -> String {
    render_with(samples, HistogramMode::LegacyBuckets)
}

/// Renders `samples` in Prometheus text format using the selected [`HistogramMode`].
pub fn render_with(samples: &[Sample], mode: HistogramMode) -> String {
    render_bounded(samples, mode, None).0
}

/// Renders `samples` using `mode`, enforcing an optional `max_series` cap and returning `(text, dropped_series)`.
pub fn render_bounded(samples: &[Sample], mode: HistogramMode, max_series: Option<usize>) -> (String, u64) {
    let counter = AtomicU64::new(0);
    let text = render_with_cap(samples, mode, max_series, &counter);
    (text, counter.load(Ordering::Relaxed))
}

fn render_with_cap(
    samples: &[Sample],
    mode: HistogramMode,
    max_series: Option<usize>,
    capped_total: &AtomicU64,
) -> String {
    let mut families: BTreeMap<String, (bool, Vec<&Sample>)> = BTreeMap::new();
    for sample in samples {
        let (name, seconds) = named(sample);
        families.entry(name).or_insert((seconds, Vec::new())).1.push(sample);
    }
    let budget = max_series.map(|cap| cap.saturating_sub(1)).unwrap_or(usize::MAX);
    let mut emitted = 0usize;
    let mut dropped = 0u64;
    let mut out = String::with_capacity(samples.len() * 128);
    for (name, (seconds, members)) in &families {
        let mut accepted: Vec<&Sample> = Vec::with_capacity(members.len());
        for sample in members {
            let cost = series_cost(&sample.value, mode);
            if emitted.saturating_add(cost) <= budget {
                emitted += cost;
                accepted.push(sample);
            } else {
                dropped += cost as u64;
            }
        }
        if accepted.is_empty() {
            continue;
        }
        let first = accepted[0];
        let unit = if *seconds { "seconds" } else { &*first.unit };
        let kind = match (&first.value, mode) {
            (Value::Histogram(_), HistogramMode::SummaryOnly) => "summary",
            _ => first.value.kind(),
        };
        let _ = writeln!(out, "# HELP {name} {}, in {unit}", first.name);
        let _ = writeln!(out, "# TYPE {name} {kind}");
        for sample in accepted {
            let label_str = labels(sample, None);
            match &sample.value {
                Value::Counter(n) if *seconds => {
                    let _ = writeln!(out, "{name}{label_str} {}", number(*n as f64 / 1e9));
                }
                Value::Counter(n) => {
                    let _ = writeln!(out, "{name}{label_str} {n}");
                }
                Value::Gauge(g) => {
                    let _ = writeln!(out, "{name}{label_str} {}", number(if *seconds { g / 1e9 } else { *g }));
                }
                Value::Histogram(h) => write_histogram(&mut out, name, sample, &Histogram::from(h), mode),
            }
        }
    }
    let total_capped = if dropped > 0 {
        capped_total.fetch_add(dropped, Ordering::Relaxed) + dropped
    } else {
        capped_total.load(Ordering::Relaxed)
    };
    if max_series.is_some() || total_capped > 0 {
        let _ = writeln!(out, "# HELP axon_metrics_series_capped_total metrics.series_capped, in series");
        let _ = writeln!(out, "# TYPE axon_metrics_series_capped_total counter");
        let _ = writeln!(out, "axon_metrics_series_capped_total {total_capped}");
    }
    out
}

// ---- on-demand bounded sample collection ----

struct Collector(Vec<Sample>);

impl Collector {
    fn push(&mut self, name: &'static str, unit: &'static str, labels: &[(&'static str, &str)], value: Value) {
        let labels = labels.iter().map(|(k, v)| ((*k).into(), (*v).to_owned())).collect();
        self.0.push(Sample { name: name.into(), unit: unit.into(), labels, value });
    }

    fn gauge(&mut self, name: &'static str, unit: &'static str, labels: &[(&'static str, &str)], value: f64) {
        self.push(name, unit, labels, Value::Gauge(value));
    }

    fn counter(&mut self, name: &'static str, unit: &'static str, labels: &[(&'static str, &str)], value: u64) {
        self.push(name, unit, labels, Value::Counter(value));
    }

    fn histogram(&mut self, name: &'static str, labels: &[(&'static str, &str)], h: &HistogramSnapshot) {
        if h.count() != 0 {
            self.push(name, "nanoseconds", labels, Value::Histogram(h.clone()));
        }
    }

    fn dense(&mut self, name: &'static str, labels: &[(&'static str, &str)], h: &Histogram) {
        if h.count != 0 {
            self.histogram(name, labels, &h.into());
        }
    }

    fn by_reason(&mut self, name: &'static str, labels: &[(&'static str, &str)], reasons: &[&str], counts: &[u64]) {
        for (reason, count) in reasons.iter().zip(counts).filter(|(_, n)| **n != 0) {
            let mut full = labels.to_vec();
            full.push(("reason", reason));
            self.counter(name, "messages", &full, *count);
        }
    }

    fn actor_timings(&mut self, labels: &[(&'static str, &str)], t: &Timings, mode: TimingMode) {
        if mode == TimingMode::Off {
            return;
        }
        self.dense("actor.mailbox_wait", labels, &t.mailbox_wait);
        self.dense("actor.handler", labels, &t.handler);
        self.dense("actor.turn", labels, &t.turn);
        self.dense("actor.timer_lag", labels, &t.timer_lag);
        if mode == TimingMode::Full {
            for m in &t.messages {
                let mut full = labels.to_vec();
                full.push(("message", m.label));
                self.dense("actor.message.handler", &full, &m.handler);
            }
        }
    }

    fn actor_type(&mut self, label: &str, t: &ActorTypeSnapshot, timings: TimingMode) {
        let labels = if label.is_empty() { Vec::new() } else { vec![("actor_type", label)] };
        let totals = &t.totals;
        self.gauge("actor.count", "actors", &labels, t.live as f64);
        self.gauge("actor.mailbox_depth", "messages", &labels, t.mailbox_depth as f64);
        self.gauge("actor.mailbox_depth_max", "messages", &labels, t.mailbox_depth_max as f64);
        self.gauge("actor.mailbox_bytes", "bytes", &labels, t.mailbox_bytes as f64);
        self.gauge("actor.waiters", "senders", &labels, t.waiters as f64);
        self.gauge("actor.requests", "requests", &labels, t.requests as f64);
        self.gauge("actor.oldest_message_age", "nanoseconds", &labels, t.oldest_message_age_ns as f64);
        self.counter("actor.admitted", "messages", &labels, totals.admitted);
        self.counter("actor.processed", "messages", &labels, totals.processed);
        self.counter("actor.turns", "turns", &labels, totals.turns);
        self.counter("actor.budget_overruns", "turns", &labels, totals.budget_overruns);
        self.counter("actor.restarts", "restarts", &labels, totals.restarts);
        self.counter("actor.asks", "requests", &labels, totals.asks);
        self.counter("actor.ask_timeouts", "requests", &labels, totals.ask_timeouts);
        self.by_reason("actor.rejected", &labels, &RejectReason::NAMES, &totals.rejected);
        if let Some(t) = &totals.timings {
            self.actor_timings(&labels, t, timings);
        }
    }

    fn persisted_actor(&mut self, name: &str, a: &ActorDiagnostics, timings: TimingMode) {
        let (labels, d) = ([("actor", name)], &a.diagnostics);
        self.gauge("actor.mailbox_depth", "messages", &labels, d.mailbox_depth as f64);
        self.gauge("actor.mailbox_bytes", "bytes", &labels, d.mailbox_bytes as f64);
        self.counter("actor.admitted", "messages", &labels, d.admitted);
        self.counter("actor.processed", "messages", &labels, d.processed);
        self.counter("actor.restarts", "restarts", &labels, a.restarts);
        self.by_reason("actor.rejected", &labels, &RejectReason::NAMES, &d.rejected);
        if let Some(t) = &d.timings {
            self.actor_timings(&labels, t, timings);
        }
    }
}

fn merge_actor_type(dst: &mut ActorTypeSnapshot, src: &ActorTypeSnapshot) {
    dst.live += src.live;
    dst.mailbox_depth += src.mailbox_depth;
    dst.mailbox_depth_max = dst.mailbox_depth_max.max(src.mailbox_depth_max);
    dst.mailbox_bytes += src.mailbox_bytes;
    dst.waiters += src.waiters;
    dst.requests += src.requests;
    dst.oldest_message_age_ns = dst.oldest_message_age_ns.max(src.oldest_message_age_ns);
    dst.totals.admitted += src.totals.admitted;
    dst.totals.processed += src.totals.processed;
    dst.totals.turns += src.totals.turns;
    dst.totals.budget_overruns += src.totals.budget_overruns;
    dst.totals.restarts += src.totals.restarts;
    dst.totals.asks += src.totals.asks;
    dst.totals.ask_timeouts += src.totals.ask_timeouts;
    for (a, b) in dst.totals.rejected.iter_mut().zip(&src.totals.rejected) {
        *a += *b;
    }
    if let Some(src_t) = &src.totals.timings {
        match &mut dst.totals.timings {
            Some(dst_t) => dst_t.merge(src_t),
            None => dst.totals.timings = Some(src_t.clone()),
        }
    }
}

fn principal_of(peer: &PeerStats, view: &View) -> String {
    if let Some(verified) = peer.principal.as_deref().filter(|v| !v.is_empty()) {
        return verified.to_owned();
    }
    if let Some(member) = view.get(&peer.node) {
        for key in ["principal", "service", "role"] {
            if let Some(val) = member.record.label(key).filter(|v| !v.is_empty()) {
                return val.to_owned();
            }
        }
    }
    if let Some((host, _)) = peer.node.rsplit_once(':') {
        return host.to_owned();
    }
    peer.node.clone()
}

#[derive(Default)]
struct ConnAgg {
    count: usize,
    tx_wire_bytes: u64,
    rx_wire_bytes: u64,
    tx_payload_bytes: u64,
    rx_payload_bytes: u64,
    tx_frames: u64,
    rx_frames: u64,
    tx_compressed_frames: u64,
    rx_compressed_frames: u64,
    tx_batches: u64,
    calls: u64,
    paced_ns: u64,
    outbound_reserved_bytes: usize,
    outbound_queued_frames: usize,
    inbound_reserved_bytes: usize,
    inbound_queued_frames: usize,
    pending: usize,
    rtt_max_ns: u64,
    tx_rejected: [u64; 4],
    cert_expiring_soon: usize,
    min_cert_expires_in_secs: Option<u64>,
}

impl ConnAgg {
    fn add(&mut self, p: &PeerStats) {
        let s = &p.session;
        self.count += 1;
        self.tx_wire_bytes += s.tx_wire_bytes;
        self.rx_wire_bytes += s.rx_wire_bytes;
        self.tx_payload_bytes += s.tx_payload_bytes;
        self.rx_payload_bytes += s.rx_payload_bytes;
        self.tx_frames += s.tx_frames;
        self.rx_frames += s.rx_frames;
        self.tx_compressed_frames += s.tx_compressed_frames;
        self.rx_compressed_frames += s.rx_compressed_frames;
        self.tx_batches += s.tx_batches;
        self.calls += p.calls;
        self.paced_ns += s.paced.as_nanos() as u64;
        self.outbound_reserved_bytes += s.outbound_reserved_bytes;
        self.outbound_queued_frames += s.outbound_queued_frames;
        self.inbound_reserved_bytes += s.inbound_reserved_bytes;
        self.inbound_queued_frames += s.inbound_queued_frames;
        self.pending += p.pending;
        self.rtt_max_ns = self.rtt_max_ns.max(s.rtt_ns);
        for (a, b) in self.tx_rejected.iter_mut().zip(s.tx_rejected) {
            *a += b;
        }
        if s.cert_expiring_soon {
            self.cert_expiring_soon += 1;
        }
        if let Some(rem) = s.cert_expires_in_secs {
            self.min_cert_expires_in_secs = Some(self.min_cert_expires_in_secs.map_or(rem, |cur| cur.min(rem)));
        }
    }

    fn emit(&self, out: &mut Collector, prefix: &'static str, labels: &[(&'static str, &str)]) {
        match prefix {
            "cluster.transport" => {
                out.gauge("cluster.transport.connections", "connections", labels, self.count as f64);
                out.counter("cluster.transport.sent_bytes", "bytes", labels, self.tx_wire_bytes);
                out.counter("cluster.transport.received_bytes", "bytes", labels, self.rx_wire_bytes);
                out.counter("cluster.transport.sent_frames", "frames", labels, self.tx_frames);
                out.counter("cluster.transport.received_frames", "frames", labels, self.rx_frames);
                out.gauge("cluster.transport.queued_bytes", "bytes", labels, self.outbound_reserved_bytes as f64);
                out.gauge("cluster.transport.pending_requests", "requests", labels, self.pending as f64);
                if self.rtt_max_ns != 0 {
                    out.gauge("cluster.transport.rtt_max", "nanoseconds", labels, self.rtt_max_ns as f64);
                }
                if let Some(min_secs) = self.min_cert_expires_in_secs {
                    out.gauge("cluster.transport.cert_min_expiry_seconds", "seconds", labels, min_secs as f64);
                    out.gauge(
                        "cluster.transport.cert_expiring_soon",
                        "connections",
                        labels,
                        self.cert_expiring_soon as f64,
                    );
                }
                out.by_reason(
                    "cluster.transport.rejected_frames",
                    labels,
                    &axon_net::SUBMIT_REASONS,
                    &self.tx_rejected,
                );
            }
            _ => {
                out.counter("connection.sent_bytes", "bytes", labels, self.tx_wire_bytes);
                out.counter("connection.received_bytes", "bytes", labels, self.rx_wire_bytes);
                out.counter("connection.sent_payload_bytes", "bytes", labels, self.tx_payload_bytes);
                out.counter("connection.received_payload_bytes", "bytes", labels, self.rx_payload_bytes);
                out.counter("connection.sent_frames", "frames", labels, self.tx_frames);
                out.counter("connection.received_frames", "frames", labels, self.rx_frames);
                out.counter("connection.sent_compressed_frames", "frames", labels, self.tx_compressed_frames);
                out.counter("connection.received_compressed_frames", "frames", labels, self.rx_compressed_frames);
                out.counter("connection.write_batches", "batches", labels, self.tx_batches);
                out.counter("connection.calls", "calls", labels, self.calls);
                out.counter("connection.paced", "nanoseconds", labels, self.paced_ns);
                out.gauge("connection.queued_bytes", "bytes", labels, self.outbound_reserved_bytes as f64);
                out.gauge("connection.queued_frames", "frames", labels, self.outbound_queued_frames as f64);
                out.gauge("connection.inbound_queued_bytes", "bytes", labels, self.inbound_reserved_bytes as f64);
                out.gauge("connection.inbound_queued_frames", "frames", labels, self.inbound_queued_frames as f64);
                out.gauge("connection.pending_requests", "requests", labels, self.pending as f64);
                if self.rtt_max_ns != 0 {
                    out.gauge("connection.rtt", "nanoseconds", labels, self.rtt_max_ns as f64);
                }
                out.by_reason("connection.rejected_frames", labels, &axon_net::SUBMIT_REASONS, &self.tx_rejected);
            }
        }
    }
}

fn merge_ns(dst: &mut NamespaceStats, src: &NamespaceStats) {
    dst.streams += src.streams;
    dst.subscriptions += src.subscriptions;
    dst.recovering += src.recovering;
    dst.queued_bytes += src.queued_bytes;
    dst.queued_records += src.queued_records;
    dst.originated += src.originated;
    dst.feeds += src.feeds;
    dst.orphaned += src.orphaned;
    dst.published_batches += src.published_batches;
    dst.published_records += src.published_records;
    dst.published_bytes += src.published_bytes;
    dst.delivered_records += src.delivered_records;
    dst.delivered_bytes += src.delivered_bytes;
    dst.replayed_records += src.replayed_records;
    dst.coalesced += src.coalesced;
    for (a, b) in dst.resets.iter_mut().zip(src.resets) {
        *a += b;
    }
    for (a, b) in dst.ends.iter_mut().zip(src.ends) {
        *a += b;
    }
    for (a, b) in dst.quota_refused.iter_mut().zip(src.quota_refused) {
        *a += b;
    }
}

fn emit_namespace_stats(out: &mut Collector, ns: &NamespaceStats) {
    let labels = [("namespace", ns.namespace.as_str())];
    out.gauge("stream.streams", "streams", &labels, ns.streams as f64);
    out.gauge("stream.subscriptions", "subscriptions", &labels, ns.subscriptions as f64);
    out.gauge("stream.recovering", "subscriptions", &labels, ns.recovering as f64);
    out.gauge("stream.queued_bytes", "bytes", &labels, ns.queued_bytes as f64);
    out.gauge("stream.queued_records", "records", &labels, ns.queued_records as f64);
    out.gauge("stream.originated", "streams", &labels, ns.originated as f64);
    out.gauge("stream.feeds", "streams", &labels, ns.feeds as f64);
    out.gauge("stream.orphaned", "streams", &labels, ns.orphaned as f64);
    out.counter("stream.published_batches", "batches", &labels, ns.published_batches);
    out.counter("stream.published_records", "records", &labels, ns.published_records);
    out.counter("stream.published_bytes", "bytes", &labels, ns.published_bytes);
    out.counter("stream.delivered_records", "records", &labels, ns.delivered_records);
    out.counter("stream.delivered_bytes", "bytes", &labels, ns.delivered_bytes);
    out.counter("stream.replayed_records", "records", &labels, ns.replayed_records);
    out.counter("stream.coalesced", "batches", &labels, ns.coalesced);
    out.by_reason("stream.resets", &labels, &axon_stream::RESET_REASONS, &ns.resets);
    out.by_reason("stream.ends", &labels, &axon_stream::END_REASONS, &ns.ends);
    out.by_reason("stream.quota_refused", &labels, &axon_stream::NAMESPACE_LIMITS, &ns.quota_refused);
}

fn emit_streams(out: &mut Collector, s: &RelayStats, policy: StreamMetrics) {
    let h = &s.hub;
    match policy {
        StreamMetrics::Aggregate => {
            out.gauge("stream.streams", "streams", &[], h.streams as f64);
            out.gauge("stream.subscriptions", "subscriptions", &[], h.subscriptions as f64);
            out.gauge("stream.recovering", "subscriptions", &[], h.recovering as f64);
            out.gauge("stream.queued_bytes", "bytes", &[], h.queued_bytes as f64);
            out.gauge("stream.queued_records", "records", &[], h.queued_records as f64);
            out.gauge("stream.originated", "streams", &[], s.originated as f64);
            out.gauge("stream.feeds", "streams", &[], s.feeds as f64);
            out.gauge("stream.orphaned", "streams", &[], s.orphaned as f64);
            out.counter("stream.published_batches", "batches", &[], h.published_batches);
            out.counter("stream.published_records", "records", &[], h.published_records);
            out.counter("stream.published_bytes", "bytes", &[], h.published_bytes);
            out.counter("stream.delivered_records", "records", &[], h.delivered_records);
            out.counter("stream.delivered_bytes", "bytes", &[], h.delivered_bytes);
            out.counter("stream.replayed_records", "records", &[], h.replayed_records);
            out.counter("stream.coalesced", "batches", &[], h.coalesced);
            out.by_reason("stream.resets", &[], &axon_stream::RESET_REASONS, &h.resets);
            out.by_reason("stream.ends", &[], &axon_stream::END_REASONS, &h.ends);
            out.by_reason("stream.quota_refused", &[], &axon_stream::NAMESPACE_LIMITS, &h.quota_refused);
        }
        StreamMetrics::ByNamespace { max_namespaces } => {
            let mut entries: Vec<NamespaceStats> = s.namespaces.clone();
            if entries.len() > max_namespaces {
                entries.sort_by(|a, b| {
                    let score =
                        |n: &NamespaceStats| (n.published_bytes + n.delivered_bytes, n.streams + n.subscriptions);
                    score(b).cmp(&score(a)).then_with(|| a.namespace.cmp(&b.namespace))
                });
                let overflow = entries.split_off(max_namespaces);
                let mut other = NamespaceStats { namespace: OTHER_LABEL.to_owned(), ..NamespaceStats::default() };
                for ns in &overflow {
                    merge_ns(&mut other, ns);
                }
                if let Some(existing) = entries.iter_mut().find(|n| n.namespace == OTHER_LABEL) {
                    merge_ns(existing, &other);
                } else {
                    entries.push(other);
                }
            }
            entries.sort_by(|a, b| a.namespace.cmp(&b.namespace));
            for ns in &entries {
                emit_namespace_stats(out, ns);
            }
        }
    }
    // Node-level stream metrics that do not carry a namespace dimension.
    out.gauge("stream.sessions", "sessions", &[], h.sessions as f64);
    out.gauge("stream.demand_keys", "streams", &[], h.demand_keys as f64);
    out.counter("stream.duplicate_records", "records", &[], h.duplicate_records);
    out.counter("stream.publish_rejected", "batches", &[], h.publish_rejected);
    out.counter("stream.recovery_blocked", "reads", &[], h.recovery_blocked);
    out.by_reason("stream.refusals", &[], &axon_stream::STATUSES, &s.refusals);
    out.counter("stream.parents_lost", "streams", &[], s.parents_lost);
    out.counter("stream.switches", "streams", &[], s.switches);
    out.counter("stream.local_resets", "streams", &[], s.local_resets);
    out.counter("stream.downstream_expired", "nodes", &[], s.downstream_expired);
    out.counter("stream.interests", "requests", &[("outcome", "sent")], s.interests_sent);
    out.counter("stream.interests", "requests", &[("outcome", "failed")], s.interests_failed);
    out.counter("stream.interests", "requests", &[("outcome", "resync")], s.resyncs);
    out.counter("stream.interest_keys", "keys", &[], s.interest_keys);
    out.gauge("stream.retained", "bytes", &[], s.retained_bytes as f64);
    if let Some(d) = &s.disk {
        out.gauge("stream.disk_streams", "streams", &[], d.streams as f64);
        out.gauge("stream.disk_bytes", "bytes", &[], d.bytes as f64);
        out.gauge("stream.disk_unwritten", "bytes", &[], d.unwritten_bytes as f64);
        out.gauge("stream.disk_failing", "bool", &[], d.failing.is_some() as u8 as f64);
        out.counter("stream.disk_writes", "writes", &[("outcome", "ok")], d.writes);
        out.counter("stream.disk_writes", "writes", &[("outcome", "failed")], d.write_failures);
        out.counter("stream.disk_refused", "batches", &[], d.refused);
        out.counter("stream.disk_truncated", "segments", &[], d.truncated);
    }
    out.counter("stream.unwanted_items", "events", &[], s.unwanted_items);
    for (direction, pushes, bytes) in [("in", s.pushes_in, s.push_bytes_in), ("out", s.pushes_out, s.push_bytes_out)] {
        out.counter("stream.pushes", "requests", &[("direction", direction)], pushes);
        out.counter("stream.push_bytes", "bytes", &[("direction", direction)], bytes);
    }
    let inflight: usize = s.downstream.iter().map(|d| d.inflight_bytes).sum();
    out.gauge("stream.push_inflight_bytes", "bytes", &[], inflight as f64);
    out.counter("stream.push_resent", "requests", &[], s.push_resent);
    out.counter("stream.push_unsent", "requests", &[], s.push_unsent);
    out.by_reason("stream.push_skipped", &[], &axon_stream::PUSH_SKIPPED, &s.push_skipped);
    out.counter("stream.push_capped", "waits", &[], s.push_capped);
}

fn collect_samples(
    system: &ActorSystem,
    cluster: Option<&Cluster>,
    streams: Option<&StreamNode>,
    config: &ScrapeConfig,
) -> Vec<Sample> {
    let mut out = Collector(Vec::with_capacity(256));
    let stats = system.stats();
    let sections = config.sections;

    if sections.runtime {
        let runtime = system.runtime_stats();
        out.gauge("runtime.actors", "actors", &[], runtime.actors as f64);
        out.counter("runtime.actors_started", "actors", &[], stats.started);
        out.counter("runtime.actors_stopped", "actors", &[], stats.stopped);
        out.counter("runtime.actors_failed", "actors", &[], stats.failed);
        out.counter("runtime.dead_letters", "messages", &[], stats.dead_letters);
        let pools = runtime.pools.iter().map(|p| (Some(p.name.as_str()), &p.workers));
        for (pool, workers) in std::iter::once((None, &runtime.workers)).chain(pools) {
            for (i, w) in workers.iter().enumerate() {
                let worker = i.to_string();
                let labels = match pool {
                    Some(pool) => vec![("pool", pool), ("worker", worker.as_str())],
                    None => vec![("worker", worker.as_str())],
                };
                out.counter("runtime.worker.turns", "turns", &labels, w.turns);
                out.counter("runtime.worker.parks", "parks", &labels, w.parks);
                out.counter("runtime.worker.busy", "nanoseconds", &labels, w.busy.as_nanos() as u64);
                out.gauge("runtime.worker.queued", "actors", &labels, w.queued as f64);
            }
        }
    }

    if sections.trace {
        let tracer = system.tracer();
        out.counter("trace.spans", "spans", &[], tracer.recorded());
        out.counter("trace.spans_evicted", "spans", &[], tracer.evicted());
        out.counter("trace.error_spans", "spans", &[], tracer.errors_recorded());
        out.counter("trace.error_spans_evicted", "spans", &[], tracer.errors_evicted());
    }

    if sections.actors {
        let persist: BTreeSet<&str> = config.persisted_actors.iter().map(String::as_str).collect();
        let mut types: BTreeMap<&'static str, ActorTypeSnapshot> = (stats.retired.into_iter())
            .map(|(actor_type, totals)| (actor_type, ActorTypeSnapshot { actor_type, totals, ..Default::default() }))
            .collect();
        let (mut after, mut scanned) = (None, 0usize);
        let timings_mode = match config.actors {
            ActorMetrics::ByType { timings, .. } => timings,
            ActorMetrics::Aggregate => TimingMode::Off,
        };
        while let Ok(page) = system.diagnostics_page(after, 1000) {
            for actor in page.actors {
                scanned += 1;
                let d = &actor.diagnostics;
                let t = types.entry(actor.actor_type).or_default();
                t.actor_type = actor.actor_type;
                t.live += 1;
                t.mailbox_depth += d.mailbox_depth as u64;
                t.mailbox_depth_max = t.mailbox_depth_max.max(d.mailbox_depth as u64);
                t.mailbox_bytes += d.mailbox_bytes as u64;
                t.waiters += d.waiters as u64;
                t.requests += d.requests as u64;
                t.oldest_message_age_ns =
                    t.oldest_message_age_ns.max(d.oldest_message_age.map_or(0, |age| age.as_nanos() as u64));
                t.totals.add(actor.restarts, d);
                if let Some(name) = actor.name.as_deref().filter(|n| persist.contains(*n)) {
                    out.persisted_actor(name, &actor, timings_mode);
                }
            }
            after = page.next;
            if after.is_none() || scanned >= config.scan_limit {
                break;
            }
        }
        match config.actors {
            ActorMetrics::Aggregate => {
                let mut agg = ActorTypeSnapshot::default();
                for t in types.values() {
                    merge_actor_type(&mut agg, t);
                }
                if !types.is_empty() {
                    out.actor_type("", &agg, TimingMode::Off);
                }
            }
            ActorMetrics::ByType { max_types, timings } => {
                let mut list: Vec<ActorTypeSnapshot> = types.into_values().collect();
                if list.len() > max_types {
                    list.sort_by(|a, b| {
                        (b.totals.processed, b.live)
                            .cmp(&(a.totals.processed, a.live))
                            .then_with(|| a.actor_type.cmp(b.actor_type))
                    });
                    let overflow = list.split_off(max_types);
                    let mut other = ActorTypeSnapshot { actor_type: OTHER_LABEL, ..Default::default() };
                    for t in &overflow {
                        merge_actor_type(&mut other, t);
                    }
                    list.sort_by_key(|t| t.actor_type);
                    for t in &list {
                        out.actor_type(t.actor_type, t, timings);
                    }
                    out.actor_type(OTHER_LABEL, &other, timings);
                } else {
                    for t in &list {
                        out.actor_type(t.actor_type, t, timings);
                    }
                }
            }
        }
    }

    if let Some(cluster) = cluster {
        let view = cluster.view();
        let c = cluster.stats();
        let e = &c.engine;

        if sections.cluster {
            out.gauge("cluster.members", "nodes", &[], c.members as f64);
            out.gauge("cluster.unreachable", "nodes", &[], c.unreachable as f64);
            out.gauge("cluster.view_stale", "bool", &[], view.stale.is_some() as u8 as f64);
            out.gauge("cluster.isolated", "bool", &[], c.isolated as u8 as f64);
            out.gauge("cluster.draining", "bool", &[], c.draining as u8 as f64);
            let sessions = e.peers.iter().filter(|p| p.down_ms.is_none()).count();
            out.gauge("cluster.connections", "connections", &[], sessions as f64);
            out.gauge("cluster.pending_requests", "requests", &[], e.pending as f64);
            out.gauge("cluster.endpoints", "endpoints", &[], e.endpoints as f64);
            out.gauge("cluster.spawned", "actors", &[], c.spawned as f64);
            for (kind, n) in [
                ("joined", c.joined),
                ("left", c.left),
                ("replaced", c.replaced),
                ("unreachable", c.became_unreachable),
            ] {
                out.counter("cluster.membership_changes", "changes", &[("kind", kind)], n);
            }
            for (outcome, n) in [
                ("succeeded", e.succeeded),
                ("rejected", e.rejected),
                ("timed_out", e.timed_out),
                ("unknown", e.unknown_outcomes),
                ("failed", e.failed),
                ("abandoned", e.abandoned),
            ] {
                out.counter("cluster.calls", "calls", &[("outcome", outcome)], n);
            }
            out.counter("cluster.calls_started", "calls", &[], e.calls);
            out.counter("cluster.inbound_calls", "calls", &[], e.inbound_calls);
            out.counter("cluster.inbound_expired", "calls", &[], e.inbound_expired);
            out.by_reason("cluster.inbound_rejected", &[], &REJECTION_NAMES, &e.inbound_rejected);
            for (lane, rtt) in Lane::ALL.into_iter().zip(&e.request_rtt_by_lane) {
                out.histogram("cluster.request_rtt", &[("lane", lane.name())], rtt);
            }
            out.counter("cluster.connects", "connections", &[], e.connects);
            out.counter("cluster.dial_failures", "dials", &[], e.dial_failures);
            out.counter("cluster.discovery_errors", "errors", &[], c.discovery_errors);
            out.counter("cluster.heartbeat_failures", "errors", &[], c.heartbeat_failures);
            out.counter("cluster.route_hits", "lookups", &[], c.route_hits);
            out.counter("cluster.route_misses", "lookups", &[], c.route_misses);
            out.counter("cluster.spawn_requests", "spawns", &[], c.spawn_requests);
            out.counter("cluster.spawn_refused", "spawns", &[], c.spawn_refused);
            out.counter("cluster.handoffs", "actors", &[], c.handoffs);
            out.counter("cluster.handoffs_failed", "actors", &[], c.handoffs_failed);
            out.counter("cluster.keyed_failed", "actors", &[], c.keyed_failed);
            out.counter("cluster.leases_lost", "leases", &[], c.leases_lost);
            out.counter("cluster.isolations", "events", &[], c.isolations);
            let hosted = cluster.hosted(0);
            for k in &hosted.kinds {
                let kind = [("kind", k.kind.as_str())];
                out.gauge("cluster.keyed", "actors", &kind, k.count as f64);
                for (how, n) in KEYED_STARTS.iter().zip(k.started) {
                    out.counter("cluster.keyed_started", "actors", &[kind[0], ("how", how)], n);
                }
                for (reason, n) in KEYED_ENDS.iter().zip(k.ended) {
                    out.counter("cluster.keyed_ended", "actors", &[kind[0], ("reason", reason)], n);
                }
            }
            let l = &e.listener;
            out.counter("listener.accepted", "connections", &[], l.accepted);
            out.counter("listener.accept_errors", "errors", &[], l.accept_errors);
            out.counter("listener.rejected", "connections", &[("reason", "busy")], l.rejected_busy);
            out.counter("listener.rejected", "connections", &[("reason", "per_ip")], l.rejected_per_ip);
            let reasons = axon_net::HANDSHAKE_FAILURE_REASONS;
            out.by_reason("listener.handshake_failures", &[], &reasons, &l.handshake_failures);
        }

        if sections.quotas
            && let Some(q) = &c.quotas
        {
            out.gauge("quota.entries", "entries", &[], q.entries as f64);
            out.gauge("quota.permits", "permits", &[], q.permits as f64);
            out.gauge("quota.keys", "keys", &[], q.keys as f64);
            out.gauge("quota.rows", "rows", &[], q.rows as f64);
            out.gauge("quota.pulling", "bool", &[], q.pulling as u8 as f64);
            out.counter("quota.denied", "requests", &[("reason", "limit")], q.denied_limit);
            out.counter("quota.denied", "requests", &[("reason", "share")], q.denied_share);
            out.counter("quota.fallback", "units", &[], q.fallback);
            out.counter("quota.mismatched", "reports", &[], q.mismatched);
            out.counter("quota.reports", "reports", &[], q.reports);
            out.counter("quota.report_failures", "reports", &[], q.report_failures);
        }

        if sections.links {
            for link in &c.links {
                let src = ("src_region", link.src_region.as_str());
                let dst = ("dst_region", link.dst_region.as_str());
                let (lane, direction) = (("lane", link.lane.name()), ("direction", link.direction));
                match &link.protocol {
                    None => out.counter("link.wire_bytes", "bytes", &[src, dst, lane, direction], link.wire_bytes),
                    Some(protocol) => {
                        let labels = [src, dst, lane, direction, ("protocol", protocol.as_str())];
                        out.counter("link.frames", "frames", &labels, link.frames);
                        out.counter("link.frame_bytes", "bytes", &labels, link.frame_bytes);
                    }
                }
            }
        }

        if sections.connections {
            let live_peers: Vec<&PeerStats> = e.peers.iter().filter(|p| p.down_ms.is_none()).collect();
            match config.connections {
                ConnectionMetrics::Off => {
                    let mut by_lane: BTreeMap<(&'static str, Lane), ConnAgg> = BTreeMap::new();
                    for p in live_peers {
                        let dir = if p.outgoing { "out" } else { "in" };
                        by_lane.entry((dir, p.lane)).or_default().add(p);
                    }
                    for ((dir, lane), agg) in &by_lane {
                        agg.emit(&mut out, "cluster.transport", &[("direction", dir), ("lane", lane.name())]);
                    }
                }
                ConnectionMetrics::ByPrincipal { max_groups } => {
                    let mut group_traffic: BTreeMap<String, u64> = BTreeMap::new();
                    for p in &live_peers {
                        let principal = principal_of(p, &view);
                        *group_traffic.entry(principal).or_default() +=
                            p.session.tx_wire_bytes + p.session.rx_wire_bytes;
                    }
                    let mut ranked: Vec<(String, u64)> = group_traffic.into_iter().collect();
                    ranked.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
                    let kept: BTreeSet<String> = ranked.into_iter().take(max_groups).map(|(g, _)| g).collect();
                    let mut grouped: BTreeMap<(String, &'static str, Lane), ConnAgg> = BTreeMap::new();
                    for p in &live_peers {
                        let principal = principal_of(p, &view);
                        let key = if kept.contains(&principal) { principal } else { OTHER_LABEL.to_owned() };
                        let dir = if p.outgoing { "out" } else { "in" };
                        grouped.entry((key, dir, p.lane)).or_default().add(p);
                    }
                    for ((principal, dir, lane), agg) in &grouped {
                        agg.emit(
                            &mut out,
                            "connection",
                            &[("principal", principal.as_str()), ("direction", dir), ("lane", lane.name())],
                        );
                    }
                }
                ConnectionMetrics::PerPeer { max_peers } => {
                    let mut peer_traffic: BTreeMap<&str, u64> = BTreeMap::new();
                    for p in &live_peers {
                        *peer_traffic.entry(p.node.as_str()).or_default() +=
                            p.session.tx_wire_bytes + p.session.rx_wire_bytes;
                    }
                    let mut ranked: Vec<(&str, u64)> = peer_traffic.into_iter().collect();
                    ranked.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(b.0)));
                    let kept: BTreeSet<&str> = ranked.into_iter().take(max_peers).map(|(n, _)| n).collect();
                    let mut grouped: BTreeMap<(&str, &'static str, Lane), ConnAgg> = BTreeMap::new();
                    for p in &live_peers {
                        let peer = if kept.contains(p.node.as_str()) { p.node.as_str() } else { OTHER_LABEL };
                        let dir = if p.outgoing { "out" } else { "in" };
                        grouped.entry((peer, dir, p.lane)).or_default().add(p);
                    }
                    for ((peer, dir, lane), agg) in &grouped {
                        agg.emit(&mut out, "connection", &[("peer", peer), ("direction", dir), ("lane", lane.name())]);
                    }
                }
            }
        }
    }

    if sections.streams
        && let Some(streams) = streams
    {
        let stats = streams.stats();
        emit_streams(&mut out, &stats, config.streams);
    }

    out.0
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn sample(name: &'static str, unit: &'static str, labels: &[(&'static str, &str)], value: Value) -> Sample {
        let labels = labels.iter().map(|(k, v)| ((*k).into(), v.to_string())).collect();
        Sample { name: name.into(), unit: unit.into(), labels, value }
    }

    /// The format, pinned: names, units, seconds, escaping, the persisted family, and a histogram whose count ran ahead
    /// of its buckets still ending in a `+Inf` equal to its `_count`.
    #[test]
    fn a_sample_renders_as_this_text() {
        let mut h = Histogram { count: 9, sum_ns: 1000, ..Default::default() };
        (h.buckets[0], h.buckets[20]) = (2, 3);
        let samples = [
            sample("stream.retained", "bytes", &[], Value::Gauge(4096.0)),
            sample("runtime.worker.busy", "nanoseconds", &[("worker", "0")], Value::Counter(1_500_000_000)),
            sample("connection.rtt", "nanoseconds", &[("peer", "b"), ("direction", "out")], Value::Gauge(250_000.0)),
            sample("actor.processed", "messages", &[("actor", "pinned")], Value::Counter(7)),
            sample("actor.message.handler", "nanoseconds", &[("actor_type", "w"), ("message", "a \"b\"\\\nc")], {
                Value::Histogram((&h).into())
            }),
        ];
        let labels = r#"actor_type="w",message="a \"b\"\\\nc""#;
        let mut expected = String::from(
            "# HELP axon_actor_message_handler_seconds actor.message.handler, in seconds\n\
             # TYPE axon_actor_message_handler_seconds histogram\n",
        );
        for (le, n) in [
            ("0.000000015", 2),
            ("0.000000063", 5),
            ("0.000000255", 5),
            ("0.000001023", 5),
            ("0.000004095", 5),
            ("0.000016383", 5),
            ("0.000065535", 5),
            ("0.000262143", 5),
            ("0.001048575", 5),
            ("0.004194303", 5),
            ("0.016777215", 5),
            ("0.067108863", 5),
            ("0.268435455", 5),
            ("1.073741823", 5),
            ("4.294967295", 5),
            ("17.179869183", 5),
            ("68.719476735", 5),
            ("274.877906943", 5),
            ("+Inf", 5),
        ] {
            expected += &format!("axon_actor_message_handler_seconds_bucket{{{labels},le=\"{le}\"}} {n}\n");
        }
        expected += &format!(
            "axon_actor_message_handler_seconds_sum{{{labels}}} 0.000001\n\
             axon_actor_message_handler_seconds_count{{{labels}}} 5\n\
             # HELP axon_connection_rtt_seconds connection.rtt, in seconds\n\
             # TYPE axon_connection_rtt_seconds gauge\n\
             axon_connection_rtt_seconds{{direction=\"out\",peer=\"b\"}} 0.00025\n\
             # HELP axon_persisted_actor_processed_total actor.processed, in messages\n\
             # TYPE axon_persisted_actor_processed_total counter\n\
             axon_persisted_actor_processed_total{{actor=\"pinned\"}} 7\n\
             # HELP axon_runtime_worker_busy_seconds_total runtime.worker.busy, in seconds\n\
             # TYPE axon_runtime_worker_busy_seconds_total counter\n\
             axon_runtime_worker_busy_seconds_total{{worker=\"0\"}} 1.5\n\
             # HELP axon_stream_retained_bytes stream.retained, in bytes\n\
             # TYPE axon_stream_retained_bytes gauge\n\
             axon_stream_retained_bytes 4096\n"
        );
        assert_eq!(render(&samples), expected);
    }

    #[test]
    fn histogram_modes_render_compact_native_and_summary() {
        let mut h = Histogram::default();
        h.record(Duration::from_nanos(5));
        h.record(Duration::from_micros(200));
        h.record(Duration::from_millis(12));
        h.record(Duration::from_secs(2));
        let samples =
            [sample("cluster.request_rtt", "nanoseconds", &[("lane", "live")], Value::Histogram((&h).into()))];

        let compact = render_with(&samples, HistogramMode::CompactBuckets);
        let bucket_lines: Vec<_> = compact.lines().filter(|l| l.contains("_bucket{")).collect();
        assert_eq!(bucket_lines.len(), COMPACT_BUCKETS.len() + 1, "{compact}");
        assert!(compact.contains(r#"axon_cluster_request_rtt_seconds_count{lane="live"} 4"#), "{compact}");

        let native = render_with(&samples, HistogramMode::Native);
        let data_lines: Vec<_> = native.lines().filter(|l| !l.starts_with('#')).collect();
        assert_eq!(data_lines.len(), 1, "native histogram is 1 series: {native}");
        assert!(data_lines[0].contains("schema:3,count:4,"), "{native}");
        assert!(data_lines[0].contains("zero_count:1,positive_spans:["), "{native}");

        let summary = render_with(&samples, HistogramMode::SummaryOnly);
        assert!(!summary.contains("_bucket"), "{summary}");
        assert!(summary.contains("# TYPE axon_cluster_request_rtt_seconds summary"), "{summary}");
        assert!(summary.contains(r#"axon_cluster_request_rtt_seconds_count{lane="live"} 4"#), "{summary}");
        assert!(summary.contains(r#"axon_cluster_request_rtt_seconds_sum{lane="live"}"#), "{summary}");
    }

    #[test]
    fn max_series_caps_output_and_emits_counter() {
        let samples: Vec<_> = (0..20)
            .map(|i| {
                let label = format!("t{i}");
                sample("actor.count", "actors", &[("actor_type", &label)], Value::Gauge(1.0))
            })
            .collect();
        let (text, dropped) = render_bounded(&samples, HistogramMode::CompactBuckets, Some(6));
        // 5 series emitted + 1 axon_metrics_series_capped_total = 6 series total, 15 dropped.
        assert_eq!(dropped, 15);
        let data_lines: Vec<_> = text.lines().filter(|l| !l.starts_with('#')).collect();
        assert_eq!(data_lines.len(), 6, "{text}");
        assert!(text.contains("axon_metrics_series_capped_total 15\n"), "{text}");
    }
}
