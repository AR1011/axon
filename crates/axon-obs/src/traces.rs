//! Spans as they leave a node, and the per-trace summaries the trace list is made of.

use std::collections::BTreeMap;

use axon::{Span, SpanKind, TraceId};
use serde::{Deserialize, Serialize};

pub const MAX_TRACE_LIMIT: usize = 1000;

/// Ids are hex, 32 digits for a trace and 16 for a span: neither survives JSON in a browser as a number. A trace
/// stored before wire v8 has 16.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpanRecord {
    pub trace: String,
    pub span: String,
    /// Empty on the first span of a trace.
    pub parent: String,
    /// `handle`, `call`, `stream` or `app`.
    pub kind: String,
    pub name: String,
    pub node_id: String,
    /// `runtime:slot:generation`, or empty.
    pub actor: String,
    /// The actor's registered name, if it had one and was still running when the span was read.
    #[serde(default)]
    pub actor_name: String,
    pub actor_type: String,
    pub peer: String,
    pub start_us: u64,
    pub wait_ns: u64,
    pub busy_ns: u64,
    /// Whether `error` is set; a span stored before there were error kinds has it alone.
    pub failed: bool,
    /// What it failed with ([`axon::Span::error`]), or empty.
    #[serde(default)]
    pub error: String,
    /// An `app` span's attributes, and a dropped message's `reason`.
    #[serde(default)]
    pub attrs: BTreeMap<String, String>,
    /// Causal links `(trace, span)` in hex, omitted when empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub links: Vec<(String, String)>,
}

/// A message a node accepted and never handled, or a group of the same within a second.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeadLetterRecord {
    pub node_id: String,
    pub seq: u64,
    pub at_us: u64,
    pub reason: String,
    /// The message label, or `tell` for one another node sent.
    pub label: String,
    /// `runtime:slot:generation`, or empty.
    pub actor: String,
    pub actor_type: String,
    /// The actor's registered name, or the endpoint a remote message was for.
    pub target: String,
    /// The node that sent it, when another node did.
    pub peer: String,
    /// Empty when none of the messages were traced.
    pub trace: String,
    pub count: u64,
}

impl DeadLetterRecord {
    pub fn new(letter: &axon::DeadLetter, node_id: &str) -> Self {
        Self {
            node_id: node_id.into(),
            seq: letter.seq,
            at_us: letter.at_us,
            reason: letter.reason.into(),
            label: letter.label.into(),
            actor: letter.actor.map(|(id, _)| id.to_string()).unwrap_or_default(),
            actor_type: letter.actor.map(|(_, kind)| kind.to_owned()).unwrap_or_default(),
            target: letter.target.as_deref().unwrap_or_default().into(),
            peer: letter.peer.as_deref().unwrap_or_default().into(),
            trace: letter.trace.map(|t| t.to_string()).unwrap_or_default(),
            count: letter.count,
        }
    }
}

/// A node's settled dead letters after `after`, for the collector.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct DeadLetterPage {
    pub incarnation: String,
    /// The position to ask after next time.
    pub next: u64,
    pub letters: Vec<DeadLetterRecord>,
}

const HEX_DIGITS: &[u8; 16] = b"0123456789abcdef";

#[inline]
pub fn hex(id: u64) -> String {
    let bytes = id.to_be_bytes();
    let mut buf = [0u8; 16];
    for (i, &b) in bytes.iter().enumerate() {
        buf[i * 2] = HEX_DIGITS[(b >> 4) as usize];
        buf[i * 2 + 1] = HEX_DIGITS[(b & 0x0f) as usize];
    }
    std::str::from_utf8(&buf).expect("ascii hex").to_owned()
}

#[inline]
fn hex_trace(id: TraceId) -> String {
    let bytes = id.get().to_be_bytes();
    let mut buf = [0u8; 32];
    for (i, &b) in bytes.iter().enumerate() {
        buf[i * 2] = HEX_DIGITS[(b >> 4) as usize];
        buf[i * 2 + 1] = HEX_DIGITS[(b & 0x0f) as usize];
    }
    std::str::from_utf8(&buf).expect("ascii hex").to_owned()
}

#[inline]
fn write_u64_bytes(buf: &mut [u8], pos: &mut usize, mut n: u64) {
    let mut tmp = [0u8; 20];
    let mut start = tmp.len();
    loop {
        start -= 1;
        tmp[start] = b'0' + (n % 10) as u8;
        n /= 10;
        if n == 0 {
            break;
        }
    }
    let slice = &tmp[start..];
    buf[*pos..*pos + slice.len()].copy_from_slice(slice);
    *pos += slice.len();
}

#[inline]
fn format_incarnation(id: axon::ActorIncarnation) -> String {
    let mut buf = [0u8; 64];
    let mut pos = 0;
    write_u64_bytes(&mut buf, &mut pos, id.runtime);
    buf[pos] = b':';
    pos += 1;
    write_u64_bytes(&mut buf, &mut pos, id.slot);
    buf[pos] = b':';
    pos += 1;
    write_u64_bytes(&mut buf, &mut pos, id.generation);
    std::str::from_utf8(&buf[..pos]).expect("ascii digits").to_owned()
}

#[inline]
fn attr_to_string(v: &axon::Attr) -> String {
    match v {
        axon::Attr::U64(n) => crate::otlp::u64_to_string(*n),
        axon::Attr::I64(n) => {
            if *n >= 0 {
                crate::otlp::u64_to_string(*n as u64)
            } else {
                let mut buf = [0u8; 21];
                let mut pos = buf.len();
                let mut mag = n.unsigned_abs();
                loop {
                    pos -= 1;
                    buf[pos] = b'0' + (mag % 10) as u8;
                    mag /= 10;
                    if mag == 0 {
                        break;
                    }
                }
                pos -= 1;
                buf[pos] = b'-';
                std::str::from_utf8(&buf[pos..]).expect("ascii digits").to_owned()
            }
        }
        axon::Attr::Bool(b) => (if *b { "true" } else { "false" }).to_owned(),
        axon::Attr::Str(s) => s.as_ref().to_owned(),
    }
}

/// 32 hex digits, or 16 for an id stored before wire v8, whose high half is 0.
pub fn parse_id(text: &str) -> Result<TraceId, String> {
    let digits = matches!(text.len(), 16 | 32) && text.bytes().all(|c| c.is_ascii_hexdigit());
    let id = digits.then(|| u128::from_str_radix(text, 16).ok()).flatten();
    id.and_then(TraceId::new).ok_or("not a trace id".to_owned())
}

/// The forms `trace` may be stored in: its 32 digits, and the 16 it had before wire v8 when its high half is 0 (else
/// the 32 again).
pub fn stored_ids(trace: TraceId) -> [String; 2] {
    let old = if trace.get() >> 64 == 0 { hex(trace.get() as u64) } else { hex_trace(trace) };
    [hex_trace(trace), old]
}

impl SpanRecord {
    pub fn new(span: &Span, node_id: &str, actor_name: &str) -> Self {
        let mut attrs = BTreeMap::new();
        if let Some(span_attrs) = &span.attrs {
            for (k, v) in span_attrs.iter() {
                attrs.insert((*k).to_owned(), attr_to_string(v));
            }
        }
        let links = match &span.links {
            Some(span_links) if !span_links.is_empty() => {
                let mut out = Vec::with_capacity(span_links.len());
                for &(t, s) in span_links.iter() {
                    out.push((hex_trace(t), hex(s)));
                }
                out
            }
            _ => Vec::new(),
        };
        let (actor, actor_type) = match span.actor {
            Some((id, kind)) => (format_incarnation(id), kind.to_owned()),
            None => (String::new(), String::new()),
        };
        Self {
            trace: hex_trace(span.trace),
            span: hex(span.span),
            parent: if span.parent == 0 { String::new() } else { hex(span.parent) },
            kind: match span.kind {
                SpanKind::Handle => "handle",
                SpanKind::Call => "call",
                SpanKind::Stream => "stream",
                SpanKind::App => "app",
            }
            .to_owned(),
            name: span.name.as_ref().to_owned(),
            node_id: node_id.to_owned(),
            actor,
            actor_name: actor_name.to_owned(),
            actor_type,
            peer: span.peer.as_deref().unwrap_or_default().to_owned(),
            start_us: span.start_us,
            wait_ns: span.wait.as_nanos() as u64,
            busy_ns: span.busy.as_nanos() as u64,
            failed: span.error.is_some(),
            error: span.error.unwrap_or_default().to_owned(),
            attrs,
            links,
        }
    }

    pub fn end_us(&self) -> u64 {
        self.start_us + self.busy_ns / 1000
    }
}

/// A node's spans after `after`, for the collector.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct SpanPage {
    pub incarnation: String,
    /// The position to ask after next time.
    pub next: u64,
    /// Spans the ring let go of after the position asked for and before this page: lost before collection.
    #[serde(default)]
    pub missed: u64,
    pub spans: Vec<SpanRecord>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TraceSummary {
    pub trace: String,
    pub start_us: u64,
    pub end_us: u64,
    pub spans: u64,
    pub failed: bool,
    pub nodes: Vec<String>,
    /// The earliest span without a parent, where whoever summarized had it.
    pub root: String,
    /// The root span's `kind`, `actor_name` and `peer`.
    #[serde(default)]
    pub root_kind: String,
    #[serde(default)]
    pub root_actor_name: String,
    #[serde(default)]
    pub root_peer: String,
    pub root_actor: String,
    pub root_node: String,
    #[serde(default)]
    pub(crate) root_start_us: u64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct TraceQuery {
    pub from_ms: u64,
    pub to_ms: u64,
    pub limit: usize,
    #[serde(default)]
    pub failed: bool,
    /// Traces at least this long.
    #[serde(default)]
    pub min_us: u64,
    /// Matches the trace id, the root's name, actor and peer, and node ids.
    #[serde(default)]
    pub search: Option<String>,
}

impl TraceQuery {
    pub fn validate(&self) -> Result<(), String> {
        if self.from_ms > self.to_ms {
            return Err("from_ms is after to_ms".into());
        }
        if !(1..=MAX_TRACE_LIMIT).contains(&self.limit) {
            return Err(format!("limit must be 1..={MAX_TRACE_LIMIT}"));
        }
        if self.search.as_ref().is_some_and(|s| s.len() > 128) {
            return Err("search is longer than 128 bytes".into());
        }
        Ok(())
    }

    fn admits(&self, t: &TraceSummary) -> bool {
        let text = |needle: &str| {
            let has = |field: &str| field.to_lowercase().contains(needle);
            has(&t.trace)
                || has(&t.root)
                || has(&t.root_actor)
                || has(&t.root_actor_name)
                || has(&t.root_peer)
                || t.nodes.iter().any(|n| has(n))
        };
        (self.from_ms..=self.to_ms).contains(&(t.start_us / 1000))
            && (!self.failed || t.failed)
            && t.end_us - t.start_us >= self.min_us
            && self.search.as_deref().is_none_or(|s| text(&s.to_lowercase()))
    }

    /// Newest first.
    pub fn apply(&self, mut traces: Vec<TraceSummary>) -> Vec<TraceSummary> {
        traces.retain(|t| self.admits(t));
        traces.sort_by(|a, b| (b.start_us, &a.trace).cmp(&(a.start_us, &b.trace)));
        traces.truncate(self.limit);
        traces
    }
}

/// One summary per trace, by trace id. Summaries of the same trace, from nodes that each saw a part, add up.
pub fn summarize<'a>(spans: impl IntoIterator<Item = &'a SpanRecord>) -> Vec<TraceSummary> {
    merge(spans.into_iter().map(|s| {
        let rooted = s.parent.is_empty();
        let pick = |field: &String| if rooted { field.clone() } else { String::new() };
        TraceSummary {
            trace: s.trace.clone(),
            start_us: s.start_us,
            end_us: s.end_us(),
            spans: 1,
            failed: s.failed,
            nodes: vec![s.node_id.clone()],
            root: pick(&s.name),
            root_kind: pick(&s.kind),
            root_actor_name: pick(&s.actor_name),
            root_peer: pick(&s.peer),
            root_actor: pick(&s.actor_type),
            root_node: pick(&s.node_id),
            root_start_us: if rooted { s.start_us } else { u64::MAX },
        }
    }))
}

pub fn merge(parts: impl IntoIterator<Item = TraceSummary>) -> Vec<TraceSummary> {
    let mut traces: BTreeMap<String, TraceSummary> = BTreeMap::new();
    for part in parts {
        let Some(t) = traces.get_mut(&part.trace) else {
            traces.insert(part.trace.clone(), part);
            continue;
        };
        t.start_us = t.start_us.min(part.start_us);
        t.end_us = t.end_us.max(part.end_us);
        t.spans += part.spans;
        t.failed |= part.failed;
        t.nodes.extend(part.nodes);
        t.nodes.sort();
        t.nodes.dedup();
        if part.root_start_us < t.root_start_us {
            t.root_start_us = part.root_start_us;
            (t.root, t.root_kind, t.root_actor_name) = (part.root, part.root_kind, part.root_actor_name);
            (t.root_peer, t.root_actor, t.root_node) = (part.root_peer, part.root_actor, part.root_node);
        }
    }
    traces.into_values().collect()
}

#[test]
fn partial_summaries_add_up_and_the_query_filters_them() {
    let span = |trace: &str, parent: &str, node: &str, start_us: u64, busy_ns: u64, failed: bool| SpanRecord {
        trace: trace.into(),
        span: hex(start_us),
        parent: parent.into(),
        name: format!("at-{start_us}"),
        kind: "call".into(),
        peer: format!("{node}-peer"),
        node_id: node.into(),
        start_us,
        busy_ns,
        failed,
        ..Default::default()
    };
    let a = [span("t1", "", "a", 5_000, 2_000_000, false), span("t1", "", "a", 4_000, 0, false)];
    let b = [span("t1", "x", "b", 6_000, 9_000_000, true), span("t2", "", "b", 9_000, 1_000, false)];
    let all = merge(summarize(&a).into_iter().chain(summarize(&b)));
    let query = TraceQuery { to_ms: 10, limit: 10, ..Default::default() };
    let listed = query.apply(all.clone());
    assert_eq!(listed.iter().map(|t| &*t.trace).collect::<Vec<_>>(), ["t2", "t1"]);
    let t1 = &listed[1];
    assert_eq!((t1.start_us, t1.end_us, t1.spans, t1.failed), (4_000, 15_000, 3, true));
    assert_eq!((&*t1.root, &*t1.root_node, &t1.nodes), ("at-4000", "a", &vec!["a".to_owned(), "b".to_owned()]));
    assert_eq!((&*t1.root_kind, &*t1.root_peer), ("call", "a-peer"));

    let only = |q: TraceQuery| q.apply(all.clone()).into_iter().map(|t| t.trace).collect::<Vec<_>>();
    assert_eq!(only(TraceQuery { failed: true, ..query.clone() }), ["t1"]);
    assert_eq!(only(TraceQuery { min_us: 5_000, ..query.clone() }), ["t1"]);
    assert_eq!(only(TraceQuery { search: Some("AT-9".into()), ..query.clone() }), ["t2"]);
    assert_eq!(only(TraceQuery { search: Some("b-PEER".into()), ..query.clone() }), ["t2"]);
    assert_eq!(only(TraceQuery { from_ms: 5, ..query.clone() }), ["t2"]);
    assert_eq!(only(TraceQuery { limit: 1, ..query.clone() }), ["t2"]);
    assert!(TraceQuery { limit: 0, ..query }.validate().is_err());
    assert_eq!(parse_id(&hex(255)).map(TraceId::get), Ok(255), "16 digits, as stored before wire v8");
    let id = TraceId::new(0xab << 64 | 255).unwrap();
    assert_eq!(parse_id(&id.to_string()), Ok(id));
    assert_eq!(stored_ids(id), [id.to_string(), id.to_string()]);
    assert_eq!(stored_ids(TraceId::new(255).unwrap()), [format!("{:032x}", 255), hex(255)]);
    for bad in ["ff", "000000000000000g", "+00000000000000f", &"0".repeat(32), &format!("0{id}")] {
        assert!(parse_id(bad).is_err(), "{bad}");
    }
}
