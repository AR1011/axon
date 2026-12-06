//! Trace context that follows messages, and the ring of finished spans a system keeps.
//!
//! The context is ambient: while a traced message is handled it is the thread's current context,
//! and everything admitted to a mailbox from that thread carries it on.

use std::borrow::Cow;
use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::future::Future;
use std::hash::{BuildHasher, Hasher, RandomState};
use std::num::NonZeroU128;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use parking_lot::Mutex;

use crate::clock::Clock;
use crate::histogram::sampled;
use crate::types::ActorIncarnation;

/// Number of threads with a simulated wall clock installed; zero on all production paths.
static WALL_SIMULATED: AtomicUsize = AtomicUsize::new(0);

struct WallSlot(Option<Rc<dyn Fn() -> u64>>);

impl Drop for WallSlot {
    fn drop(&mut self) {
        if self.0.take().is_some() {
            WALL_SIMULATED.fetch_sub(1, Ordering::Relaxed);
        }
    }
}

thread_local! {
    static HAS_CURRENT: Cell<bool> = const { Cell::new(false) };
    static CURRENT: Cell<Option<TraceContext>> = const { Cell::new(None) };
    static RANDOM: Cell<u64> = const { Cell::new(0) };
    static SEEDED: Cell<bool> = const { Cell::new(false) };
    static WALL: RefCell<WallSlot> = const { RefCell::new(WallSlot(None)) };
    static SPAN_SCRATCH: RefCell<Vec<Span>> = const { RefCell::new(Vec::new()) };
}

#[inline]
pub(crate) fn wall_simulated() -> bool {
    WALL_SIMULATED.load(Ordering::Relaxed) != 0
}

#[inline]
pub(crate) fn take_span_scratch() -> Vec<Span> {
    SPAN_SCRATCH
        .try_with(|buf| buf.try_borrow_mut().map(|mut b| std::mem::take(&mut *b)).unwrap_or_default())
        .unwrap_or_default()
}

#[inline]
pub(crate) fn put_span_scratch(mut spans: Vec<Span>) {
    spans.clear();
    if spans.capacity() == 0 || spans.capacity() > SEGMENT * 2 {
        return;
    }
    let _ = SPAN_SCRATCH.try_with(|buf| {
        if let Ok(mut b) = buf.try_borrow_mut()
            && b.capacity() == 0
        {
            *b = spans;
        }
    });
}

/// Non-cryptographic and never 0, per thread. Placement, `Backoff` jitter and trace ids draw from it, and so does
/// axon-net's randomness on a thread that `simulate_seed` seeded.
pub fn random_u64() -> u64 {
    RANDOM.with(|state| {
        let mut x = state.get();
        if x == 0 {
            #[expect(clippy::disallowed_methods, reason = "the thread's own entropy, which simulate_seed replaces")]
            let entropy = RandomState::new();
            x = entropy.build_hasher().finish() | 1;
        }
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        state.set(x);
        x
    })
}

/// splitmix64's finish: every bit of `h` moves every bit of the result. Rendezvous orders, placement and the World's
/// randomness rank with it, so its values never change.
#[doc(hidden)]
#[inline]
pub fn mix(mut h: u64) -> u64 {
    h = (h ^ (h >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    h = (h ^ (h >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    h ^ (h >> 31)
}

/// The only wall clock axon reads, so that a simulator can give each node its own.
pub fn unix_micros() -> u64 {
    if WALL_SIMULATED.load(Ordering::Relaxed) != 0 {
        // try_with: a thread-local's destructor may call this after WALL's has run.
        if let Some(micros) = WALL.try_with(|wall| wall.borrow().0.as_ref().map(|wall| wall())).ok().flatten() {
            return micros;
        }
    }
    #[expect(clippy::disallowed_methods, reason = "the wall clock itself, when no simulator set one")]
    let now = SystemTime::now();
    now.duration_since(UNIX_EPOCH).map_or(0, |d| d.as_micros() as u64)
}

/// Test only: makes `unix_micros` on this thread read `wall`, and the system clock again after `None`.
/// Production never calls it.
#[doc(hidden)]
pub fn simulate_wall(wall: Option<Rc<dyn Fn() -> u64>>) {
    WALL.with(|slot| {
        let mut slot = slot.borrow_mut();
        match (slot.0.is_some(), wall.is_some()) {
            (false, true) => {
                WALL_SIMULATED.fetch_add(1, Ordering::Relaxed);
            }
            (true, false) => {
                WALL_SIMULATED.fetch_sub(1, Ordering::Relaxed);
            }
            _ => {}
        }
        slot.0 = wall;
    });
}

/// Test only: makes this thread's `random_u64`, and axon-net's randomness with it, a stream from `seed`. After `None`,
/// axon-net takes the system's randomness again and `random_u64` goes on from where it is. Production never calls it:
/// a seeded thread's handshake nonces are predictable.
#[doc(hidden)]
pub fn simulate_seed(seed: Option<u64>) {
    if let Some(seed) = seed {
        RANDOM.set(seed | 1);
    }
    SEEDED.set(seed.is_some());
}

/// Whether `simulate_seed` seeded this thread: axon-net then draws from `random_u64` instead of the system's randomness.
#[doc(hidden)]
pub fn simulated() -> bool {
    SEEDED.get()
}

/// A trace's id: 128 bits and never 0, as a W3C `traceparent` carries it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TraceId(NonZeroU128);

impl TraceId {
    pub const fn new(id: u128) -> Option<Self> {
        match NonZeroU128::new(id) {
            Some(id) => Some(Self(id)),
            None => None,
        }
    }

    pub const fn get(self) -> u128 {
        self.0.get()
    }

    fn random() -> Self {
        let id = (random_u64() as u128) << 64 | random_u64() as u128;
        Self(NonZeroU128::new(id).expect("random_u64 is never 0"))
    }
}

/// 32 hex digits, as W3C writes it.
impl std::fmt::Display for TraceId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let bytes = self.get().to_be_bytes();
        let mut buf = [0u8; 32];
        for (i, &b) in bytes.iter().enumerate() {
            buf[i * 2] = HEX[(b >> 4) as usize];
            buf[i * 2 + 1] = HEX[(b & 0x0f) as usize];
        }
        f.write_str(std::str::from_utf8(&buf).expect("ascii hex"))
    }
}

/// `span` is the span that causes whatever is sent next; 0 at the root. `flags` are W3C's trace flags: contexts
/// without [`SAMPLED`](Self::SAMPLED) propagate across mailboxes, timers, RPCs and streams for log correlation
/// without opening or recording spans.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct TraceContext {
    pub trace: TraceId,
    pub span: u64,
    pub flags: u8,
}

struct Restore(Option<TraceContext>);

impl Drop for Restore {
    fn drop(&mut self) {
        HAS_CURRENT.set(self.0.is_some());
        CURRENT.set(self.0);
    }
}

impl TraceContext {
    /// Trace id, span id and flags, big-endian, in `traceparent` order.
    pub const WIRE_LEN: usize = 25;
    /// W3C's `sampled` flag, which a root sets.
    pub const SAMPLED: u8 = 0x01;

    /// One begun outside the cluster, such as from a `traceparent` header.
    pub const fn new(trace: TraceId, span: u64, flags: u8) -> Self {
        Self { trace, span, flags }
    }

    /// The W3C trace flags byte.
    #[inline]
    pub const fn flags(self) -> u8 {
        self.flags
    }

    /// Whether the W3C `sampled` bit (`0x01`) is set.
    #[inline]
    pub const fn is_sampled(self) -> bool {
        (self.flags & Self::SAMPLED) != 0
    }

    /// Starts a new trace. With the `tracing` feature it says so, with the trace id, in the current `tracing` span.
    pub fn root() -> Self {
        let root = Self::fresh();
        #[cfg(feature = "tracing")]
        quietly(|| tracing::debug!(trace = %root.trace, "trace started"));
        root
    }

    fn fresh() -> Self {
        Self { trace: TraceId::random(), span: 0, flags: Self::SAMPLED }
    }

    #[inline]
    pub fn current() -> Option<Self> {
        if !HAS_CURRENT.get() {
            return None;
        }
        CURRENT.get()
    }

    /// The same trace and flags, caused by a new span.
    pub fn child(self) -> Self {
        Self { span: random_u64(), ..self }
    }

    /// Messages sent from `f` on this thread belong to this trace.
    pub fn enter<T>(self, f: impl FnOnce() -> T) -> T {
        enter(Some(self), f)
    }

    /// Messages sent from `future`, on whatever thread polls it, belong to this trace.
    pub fn scope<F: Future>(self, future: F) -> Scoped<F> {
        Scoped::new(Some(self), future)
    }

    pub fn to_bytes(self) -> [u8; Self::WIRE_LEN] {
        let mut out = [0; Self::WIRE_LEN];
        out[..16].copy_from_slice(&self.trace.get().to_be_bytes());
        out[16..24].copy_from_slice(&self.span.to_be_bytes());
        out[24] = self.flags;
        out
    }

    /// `None` for a trace id of 0.
    pub fn from_bytes(bytes: [u8; Self::WIRE_LEN]) -> Option<Self> {
        let (trace, rest) = bytes.split_first_chunk::<16>()?;
        let (span, flags) = rest.split_first_chunk::<8>()?;
        Some(Self {
            trace: TraceId::new(u128::from_be_bytes(*trace))?,
            span: u64::from_be_bytes(*span),
            flags: flags[0],
        })
    }

    /// The W3C text form, `00-<trace>-<span>-<flags>`; `None` at a root, whose span is 0, which W3C forbids. Inside a
    /// handler, [`current`](Self::current) names the span that runs.
    pub fn traceparent(&self) -> Option<String> {
        (self.span != 0).then(|| format!("00-{}-{:016x}-{:02x}", self.trace, self.span, self.flags))
    }

    /// `None` unless `text` is a valid `traceparent`: lowercase hex, neither id 0, version `00` exactly 55
    /// characters, a later version at least that and `-` after it, and never version `ff`.
    pub fn from_traceparent(text: &str) -> Option<Self> {
        let hex = |at: usize, len: usize| {
            let digits = text.get(at..at + len)?;
            let lower = digits.bytes().all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c));
            lower.then(|| u128::from_str_radix(digits, 16).ok()).flatten()
        };
        let bytes = text.as_bytes();
        let fits = match hex(0, 2)? {
            0x00 => bytes.len() == 55,
            0xff => false,
            _ => bytes.len() == 55 || bytes.get(55) == Some(&b'-'),
        };
        if !fits || [2, 35, 52].iter().any(|&at| bytes.get(at) != Some(&b'-')) {
            return None;
        }
        let span = hex(36, 16)? as u64;
        if span == 0 {
            return None;
        }
        Some(Self::new(TraceId::new(hex(3, 32)?)?, span, hex(53, 2)? as u8))
    }
}

/// Runs `f` with `context` current, none included, and puts back what was current before.
pub fn enter<T>(context: Option<TraceContext>, f: impl FnOnce() -> T) -> T {
    let _restore = Restore(replace_current(context));
    f()
}

#[inline]
pub(crate) fn replace_current(context: Option<TraceContext>) -> Option<TraceContext> {
    let had = HAS_CURRENT.replace(context.is_some());
    if !had && context.is_none() {
        return None;
    }
    CURRENT.replace(context)
}

/// Replaces the current trace context when `HAS_CURRENT` is already known to be true.
#[inline]
pub(crate) fn set_current_active(context: TraceContext) {
    CURRENT.set(Some(context));
}

pin_project_lite::pin_project! {
    /// A future polled with a [`TraceContext`] active on whichever thread polls it, with no heap allocation.
    pub struct Scoped<F> {
        context: Option<TraceContext>,
        #[pin]
        future: F,
    }
}

impl<F> Scoped<F> {
    pub fn new(context: Option<TraceContext>, future: F) -> Self {
        Self { context, future }
    }
}

impl<F: Future> Future for Scoped<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        let context = *this.context;
        enter(context, || this.future.poll(cx))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SpanKind {
    /// An actor handled a message.
    Handle,
    /// A call to another node, from submission to its answer.
    Call,
    /// A node took a stream batch.
    Stream,
    /// A step the application recorded itself, with [`Tracer::app`].
    App,
}

/// An attribute's value on an [`SpanKind::App`] span.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Attr {
    U64(u64),
    I64(i64),
    Bool(bool),
    Str(Cow<'static, str>),
}

impl From<u64> for Attr {
    fn from(value: u64) -> Self {
        Self::U64(value)
    }
}

impl From<i64> for Attr {
    fn from(value: i64) -> Self {
        Self::I64(value)
    }
}

impl From<bool> for Attr {
    fn from(value: bool) -> Self {
        Self::Bool(value)
    }
}

impl From<&'static str> for Attr {
    fn from(value: &'static str) -> Self {
        Self::Str(value.into())
    }
}

impl From<String> for Attr {
    fn from(value: String) -> Self {
        Self::Str(value.into())
    }
}

impl std::fmt::Display for Attr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::U64(n) => {
                let mut buf = [0u8; 20];
                let mut pos = buf.len();
                let mut v = *n;
                loop {
                    pos -= 1;
                    buf[pos] = b'0' + (v % 10) as u8;
                    v /= 10;
                    if v == 0 {
                        break;
                    }
                }
                f.write_str(std::str::from_utf8(&buf[pos..]).expect("ascii digits"))
            }
            Self::I64(n) => {
                let mut buf = [0u8; 21];
                let mut pos = buf.len();
                let neg = *n < 0;
                let mut v = n.unsigned_abs();
                loop {
                    pos -= 1;
                    buf[pos] = b'0' + (v % 10) as u8;
                    v /= 10;
                    if v == 0 {
                        break;
                    }
                }
                if neg {
                    pos -= 1;
                    buf[pos] = b'-';
                }
                f.write_str(std::str::from_utf8(&buf[pos..]).expect("ascii digits"))
            }
            Self::Bool(b) => f.write_str(if *b { "true" } else { "false" }),
            Self::Str(text) => f.write_str(text),
        }
    }
}

#[derive(Clone, Debug)]
pub struct Span {
    /// Position in the recording system's ring, from 1.
    pub seq: u64,
    pub trace: TraceId,
    pub span: u64,
    /// 0 for the first span of a trace.
    pub parent: u64,
    /// W3C trace flags from the originating [`TraceContext`].
    pub flags: u8,
    pub kind: SpanKind,
    /// The message label, the call kind, the stream, or the application's step.
    pub name: Cow<'static, str>,
    pub actor: Option<(ActorIncarnation, &'static str)>,
    pub peer: Option<Arc<str>>,
    pub start_us: u64,
    /// Time in the mailbox before the handler ran.
    pub wait: Duration,
    pub busy: Duration,
    /// What it ended with, when it failed: `error` or `panic` for a handler, `dead_letter` for a message dropped
    /// before a handler ran it, a call's `CallError::kind`, `abandoned` for a dropped call, a stream's error, or the
    /// application's own.
    pub error: Option<&'static str>,
    /// An `App` span's attributes, and a dropped message's `reason`; `None` on axon's other spans. Shared rather than
    /// owned, so that copying a page of spans out of the ring costs no more for them (guide/benchmarks.md).
    pub attrs: Option<Arc<[(&'static str, Attr)]>>,
    /// Causal links to spans in other traces or earlier batches; `None` unless added with [`AppSpan::link`].
    pub links: Option<Arc<[(TraceId, u64)]>>,
}

impl Span {
    /// A span under `parent` that starts now; the caller fills in the rest.
    pub fn begin(parent: TraceContext, id: u64, kind: SpanKind, name: impl Into<Cow<'static, str>>) -> Self {
        Self::begin_at(parent, id, kind, name.into(), unix_micros())
    }

    #[inline]
    pub(crate) fn begin_at(
        parent: TraceContext,
        id: u64,
        kind: SpanKind,
        name: Cow<'static, str>,
        start_us: u64,
    ) -> Self {
        Self {
            seq: 0,
            trace: parent.trace,
            span: id,
            parent: parent.span,
            flags: parent.flags,
            kind,
            name,
            actor: None,
            peer: None,
            start_us,
            wait: Duration::ZERO,
            busy: Duration::ZERO,
            error: None,
            attrs: None,
            links: None,
        }
    }
}

/// Spans in a sealed segment of the ring.
pub(crate) const SEGMENT: usize = 64;

/// Spans in consecutive positions, the newest last, in segments. A reader clones the segments it wants under the
/// lock and copies their spans after it, so the lock is held for an `Arc` a segment.
struct Ring {
    /// The last position given out.
    next: u64,
    /// Full segments of [`SEGMENT`] spans, oldest first.
    sealed: VecDeque<Arc<Vec<Span>>>,
    /// The newest spans, fewer than [`SEGMENT`]. A writer copies them first if a reader still holds them.
    open: Arc<Vec<Span>>,
}

impl Ring {
    /// The position of the oldest span still in memory, kept or not.
    fn base(&self) -> u64 {
        self.next + 1 - (self.sealed.len() * SEGMENT + self.open.len()) as u64
    }

    fn segment(&self, index: usize) -> &Arc<Vec<Span>> {
        self.sealed.get(index).unwrap_or(&self.open)
    }

    #[inline]
    fn open_mut(&mut self) -> &mut Vec<Span> {
        if Arc::get_mut(&mut self.open).is_none() {
            // A reader still holds the open spans: copy them, with room for the whole segment.
            let mut open = Vec::with_capacity(SEGMENT);
            open.extend_from_slice(&self.open);
            self.open = Arc::new(open);
        }
        Arc::get_mut(&mut self.open).expect("open segment uniquely owned")
    }

    /// Seals the full `open` segment and prepares the next one, recycling an evicted segment when unshared.
    #[cold]
    #[inline(never)]
    fn seal_open(&mut self, capacity: usize) -> Option<Arc<Vec<Span>>> {
        let mut evicted = None;
        let mut next_open = None;
        // The oldest segment goes once the newer ones (including the one being sealed) hold `capacity` spans.
        if self.sealed.len() * SEGMENT >= capacity {
            let mut old = self.sealed.pop_front();
            if let Some(buf) = old.as_mut().and_then(Arc::get_mut) {
                buf.clear();
                next_open = old;
            } else {
                evicted = old;
            }
        }
        let replacement = next_open.unwrap_or_else(|| Arc::new(Vec::with_capacity(SEGMENT)));
        let sealed = std::mem::replace(&mut self.open, replacement);
        self.sealed.push_back(sealed);
        evicted
    }
}

/// A page of spans borrowed directly from the tracer ring's shared segments without cloning `Span` structs.
#[derive(Clone, Debug, Default)]
pub struct SegmentPage {
    segments: Vec<(Arc<Vec<Span>>, std::ops::Range<usize>)>,
    len: usize,
    next: u64,
    missed: u64,
}

impl SegmentPage {
    /// The underlying shared segment buffers and valid index ranges within each.
    pub fn segments(&self) -> &[(Arc<Vec<Span>>, std::ops::Range<usize>)] {
        &self.segments
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Position (`seq`) of the last span in this page, or the requested `after` cursor if empty.
    pub fn next(&self) -> u64 {
        self.next
    }

    /// Spans evicted between `after` and the first span returned in this page.
    pub fn missed(&self) -> u64 {
        self.missed
    }

    /// Iterates every span in this page in sequence order without cloning.
    pub fn iter(&self) -> impl Iterator<Item = &Span> {
        self.segments.iter().flat_map(|(segment, range)| segment[range.clone()].iter())
    }
}

struct ErrorRing {
    recorded: u64,
    spans: VecDeque<Span>,
}

impl ErrorRing {
    fn new(capacity: usize) -> Self {
        Self { recorded: 0, spans: VecDeque::with_capacity(capacity) }
    }

    fn push(&mut self, span: Span, capacity: usize) {
        if capacity == 0 {
            return;
        }
        self.recorded += 1;
        if self.spans.len() == capacity {
            self.spans.pop_front();
        }
        self.spans.push_back(span);
    }
}

/// The most recent spans of one system.
pub struct Tracer {
    capacity: usize,
    error_capacity: usize,
    sample_every: u32,
    ring: Mutex<Ring>,
    /// Dedicated small ring retaining failed (`error.is_some()`) spans across healthy traffic bursts.
    errors: Mutex<ErrorRing>,
    /// The most spans a reader looked at in one hold of the ring's lock.
    #[cfg(test)]
    most_held: AtomicUsize,
    /// What an [`AppSpan`]'s `busy` is read on.
    clock: Clock,
}

impl Tracer {
    /// The most spans a reader looks at in one hold of the ring's lock, so a traced handler recording a span waits
    /// for one page at most.
    pub const PAGE: usize = 256;

    /// Keeps `capacity` spans. One in `sample_every` messages that arrive outside any trace starts
    /// one; 0 leaves starting traces to [`TraceContext::root`].
    pub fn new(capacity: usize, sample_every: u32) -> Arc<Self> {
        Self::clocked(capacity, sample_every, Clock::system())
    }

    pub(crate) fn clocked(capacity: usize, sample_every: u32, clock: Clock) -> Arc<Self> {
        // Room for every segment the ring holds at its fullest, taken now: a recorder never waits on the list growing.
        let sealed = VecDeque::with_capacity(if capacity == 0 { 0 } else { capacity.div_ceil(SEGMENT) + 2 });
        let ring = Mutex::new(Ring { next: 0, sealed, open: Arc::new(Vec::with_capacity(SEGMENT)) });
        let error_capacity = if capacity == 0 { 0 } else { (capacity / 8).clamp(16.min(capacity), 4096) };
        Arc::new(Self {
            capacity,
            error_capacity,
            sample_every,
            ring,
            errors: Mutex::new(ErrorRing::new(error_capacity)),
            #[cfg(test)]
            most_held: AtomicUsize::new(0),
            clock,
        })
    }

    #[inline]
    pub(crate) fn sample_every(&self) -> u32 {
        self.sample_every
    }

    #[inline]
    pub(crate) fn bridge_active() -> bool {
        #[cfg(feature = "tracing")]
        {
            tracing::level_filters::STATIC_MAX_LEVEL >= tracing::Level::DEBUG
                && tracing::level_filters::LevelFilter::current() >= tracing::Level::DEBUG
        }
        #[cfg(not(feature = "tracing"))]
        {
            false
        }
    }

    pub(crate) fn sample(&self, ordinal: u64) -> Option<TraceContext> {
        // Not `root`: this runs under the mailbox's lock, and the trace starts at the receiver.
        sampled(self.sample_every, ordinal).then(TraceContext::fresh)
    }

    /// With the `tracing` feature the span is an `axon::trace` event first, whatever the capacity.
    pub fn record(&self, mut span: Span) {
        #[cfg(feature = "tracing")]
        if Self::bridge_active() {
            emit(&span);
        }
        if self.capacity == 0 {
            return;
        }
        let mut ring = self.ring.lock();
        ring.next += 1;
        span.seq = ring.next;
        let error_copy = (span.error.is_some() && self.error_capacity > 0).then(|| span.clone());
        let open = ring.open_mut();
        open.push(span);
        let evicted = if open.len() == SEGMENT { ring.seal_open(self.capacity) } else { None };
        drop(ring);
        drop(evicted);
        if let Some(err_span) = error_copy {
            self.errors.lock().push(err_span, self.error_capacity);
        }
    }

    /// Records a batch of finished spans under a single hold of the ring lock.
    pub(crate) fn record_batch(&self, spans: &mut Vec<Span>) {
        if spans.is_empty() {
            return;
        }
        #[cfg(feature = "tracing")]
        if Self::bridge_active() {
            for span in spans.iter() {
                emit(span);
            }
        }
        if self.capacity == 0 {
            spans.clear();
            return;
        }
        let mut ring = self.ring.lock();
        let mut evicted_one: Option<Arc<Vec<Span>>> = None;
        let mut evicted_more: Vec<Arc<Vec<Span>>> = Vec::new();
        let mut error_spans: Vec<Span> = Vec::new();
        let mut next = ring.next;
        let mut open = ring.open_mut();
        for mut span in spans.drain(..) {
            next += 1;
            span.seq = next;
            if span.error.is_some() && self.error_capacity > 0 {
                error_spans.push(span.clone());
            }
            open.push(span);
            if open.len() == SEGMENT {
                ring.next = next;
                if let Some(ev) = ring.seal_open(self.capacity) {
                    if evicted_one.is_none() {
                        evicted_one = Some(ev);
                    } else {
                        evicted_more.push(ev);
                    }
                }
                open = ring.open_mut();
            }
        }
        ring.next = next;
        drop(ring);
        drop(evicted_one);
        drop(evicted_more);
        if !error_spans.is_empty() {
            let mut errors = self.errors.lock();
            for err_span in error_spans {
                errors.push(err_span, self.error_capacity);
            }
        }
    }

    /// A span of the application's under the current trace, named `name`; `None` outside a sampled trace.
    /// It records itself when dropped (or when [`AppSpan::scope`] finishes or is dropped).
    pub fn app(self: &Arc<Self>, name: impl Into<Cow<'static, str>>) -> Option<AppSpan> {
        let parent = TraceContext::current()?;
        if !parent.is_sampled() {
            return None;
        }
        let here = parent.child();
        let began = self.clock.now();
        let span = Span::begin_at(parent, here.span, SpanKind::App, name.into(), self.clock.wall_micros_at(began));
        Some(AppSpan { tracer: self.clone(), span: Some(span), attrs: Vec::new(), links: Vec::new(), here, began })
    }

    /// Spans recorded so far, including the ones the ring has dropped.
    pub fn recorded(&self) -> u64 {
        self.ring.lock().next
    }

    /// Spans the ring let go of to make room for newer ones.
    pub fn evicted(&self) -> u64 {
        self.recorded().saturating_sub(self.capacity as u64)
    }

    /// Capacity of the dedicated error-span ring.
    pub fn error_capacity(&self) -> usize {
        self.error_capacity
    }

    /// Failed (`error.is_some()`) spans recorded into the error ring so far.
    pub fn errors_recorded(&self) -> u64 {
        self.errors.lock().recorded
    }

    /// Failed spans evicted from the error ring.
    pub fn errors_evicted(&self) -> u64 {
        self.errors_recorded().saturating_sub(self.error_capacity as u64)
    }

    /// Up to `limit` spans after position `after`, oldest first, read a [`PAGE`](Self::PAGE) at a time.
    pub fn since(&self, after: u64, limit: usize) -> Vec<Span> {
        self.read(after, limit, None)
    }

    /// Up to `limit` spans after position `after` returned as shared segment slices without cloning `Span` structs.
    pub fn since_segments(&self, mut after: u64, limit: usize) -> SegmentPage {
        let start_after = after;
        if limit == 0 || self.capacity == 0 {
            return SegmentPage { segments: Vec::new(), len: 0, next: start_after, missed: 0 };
        }
        let mut segments = Vec::with_capacity((limit.min(Self::PAGE) / SEGMENT) + 2);
        let (mut len, mut newest, mut missed) = (0usize, None, 0u64);
        while len < limit {
            let page = Self::PAGE.min(limit - len);
            let ring = self.ring.lock();
            let first_page = newest.is_none();
            let newest = *newest.get_or_insert(ring.next);
            let base = ring.base();
            let first = after.saturating_add(1).max(base).max((ring.next + 1).saturating_sub(self.capacity as u64));
            let avail = newest.saturating_add(1).saturating_sub(first) as usize;
            let held = avail.min(page);
            if held == 0 {
                break;
            }
            if first_page {
                missed = first.saturating_sub(start_after.saturating_add(1));
            }
            let (from, to) = ((first - base) as usize, (first - base) as usize + held);
            let mut at = from;
            while at < to {
                let start = at / SEGMENT * SEGMENT;
                let end = (start + SEGMENT).min(to);
                segments.push((ring.segment(at / SEGMENT).clone(), at - start..end - start));
                at = end;
            }
            drop(ring);
            len += held;
            after = first + held as u64 - 1;
            #[cfg(test)]
            self.most_held.fetch_max(held, Ordering::Relaxed);
            if held < page {
                break;
            }
        }
        SegmentPage { segments, len, next: if len == 0 { start_after } else { after }, missed }
    }

    /// Up to `limit` retained failed (`error.is_some()`) spans with `seq > after`, oldest first.
    /// These survive high-volume healthy span bursts that evict the main ring.
    pub fn errors_since(&self, after: u64, limit: usize) -> Vec<Span> {
        if limit == 0 || self.error_capacity == 0 {
            return Vec::new();
        }
        let errors = self.errors.lock();
        let skip = errors.spans.partition_point(|s| s.seq <= after);
        errors.spans.iter().skip(skip).take(limit).cloned().collect()
    }

    /// The spans of `trace` the ring holds (plus any failed spans still retained in the error ring), read a page at a time.
    pub fn trace(&self, trace: TraceId) -> Vec<Span> {
        let mut out = self.read(0, usize::MAX, Some(trace));
        if self.error_capacity > 0 {
            let errors = self.errors.lock();
            let mut added = false;
            for err in errors.spans.iter().filter(|s| s.trace == trace) {
                if out.binary_search_by_key(&err.seq, |s| s.seq).is_err() {
                    out.push(err.clone());
                    added = true;
                }
            }
            if added {
                out.sort_by_key(|s| s.seq);
            }
        }
        out
    }

    /// Copies the spans after `after`, of `trace` alone if given, up to `limit`, taking a page of them per hold of
    /// the lock. It stops at the newest span of its first hold, so writers faster than it cannot keep it reading.
    /// A span the ring lets go between two holds is skipped, as it would be had the reader come later.
    fn read(&self, mut after: u64, limit: usize, trace: Option<TraceId>) -> Vec<Span> {
        let keep = |span: &&Span| trace.is_none_or(|trace| span.trace == trace);
        let (mut out, mut newest) = (Vec::new(), None);
        // Allocated outside the lock, and big enough for any page.
        let mut segments = Vec::with_capacity(Self::PAGE / SEGMENT + 1);
        while out.len() < limit {
            let page = Self::PAGE.min(limit - out.len());
            let ring = self.ring.lock();
            let first_page = newest.is_none();
            let newest = *newest.get_or_insert(ring.next);
            let base = ring.base();
            let first = after.saturating_add(1).max(base).max((ring.next + 1).saturating_sub(self.capacity as u64));
            let avail = newest.saturating_add(1).saturating_sub(first) as usize;
            let held = avail.min(page);
            if held == 0 {
                break;
            }
            let (from, to) = ((first - base) as usize, (first - base) as usize + held);
            let mut at = from;
            while at < to {
                let start = at / SEGMENT * SEGMENT;
                let end = (start + SEGMENT).min(to);
                segments.push((ring.segment(at / SEGMENT).clone(), at - start..end - start));
                at = end;
            }
            drop(ring);
            if trace.is_none() {
                if first_page {
                    out.reserve(avail.min(limit));
                }
                for (segment, range) in segments.drain(..) {
                    out.extend_from_slice(&segment[range]);
                }
            } else {
                for (segment, range) in segments.drain(..) {
                    out.extend(segment[range].iter().filter(keep).cloned());
                }
            }
            after = first + held as u64 - 1;
            #[cfg(test)]
            self.most_held.fetch_max(held, Ordering::Relaxed);
            if held < page {
                break;
            }
        }
        out
    }
}

/// A step of the application's inside a trace, from [`Tracer::app`]. What is sent under [`enter`](Self::enter) or
/// [`scope`](Self::scope) is its child. Dropped, it records itself, `busy` from its start.
pub struct AppSpan {
    tracer: Arc<Tracer>,
    span: Option<Span>,
    attrs: Vec<(&'static str, Attr)>,
    links: Vec<(TraceId, u64)>,
    here: TraceContext,
    began: Duration,
}

impl AppSpan {
    /// The [`TraceContext`] representing this span.
    #[inline]
    pub const fn context(&self) -> TraceContext {
        self.here
    }

    pub fn attr(&mut self, key: &'static str, value: impl Into<Attr>) -> &mut Self {
        self.attrs.push((key, value.into()));
        self
    }

    /// Links this span to another span (for example, a producer span in a batch or another trace).
    pub fn link(&mut self, trace: TraceId, span: u64) -> &mut Self {
        self.links.push((trace, span));
        self
    }

    /// Marks it failed, with `kind` the name of what went wrong.
    pub fn error(&mut self, kind: &'static str) -> &mut Self {
        if let Some(span) = &mut self.span {
            span.error = Some(kind);
        }
        self
    }

    /// Runs `f` with this span current, so that what `f` sends is caused by it.
    pub fn enter<T>(&self, f: impl FnOnce() -> T) -> T {
        self.here.enter(f)
    }

    /// Keeps this span alive across `.await`, activating its [`TraceContext`] on every poll, and records it
    /// when `future` completes or is dropped.
    pub fn scope<F: Future>(self, future: F) -> AppScoped<F> {
        AppScoped { span: Some(self), future }
    }
}

impl Drop for AppSpan {
    fn drop(&mut self) {
        let Some(mut span) = self.span.take() else { return };
        span.busy = self.tracer.clock.now().saturating_sub(self.began);
        span.attrs = (!self.attrs.is_empty()).then(|| std::mem::take(&mut self.attrs).into());
        span.links = (!self.links.is_empty()).then(|| std::mem::take(&mut self.links).into());
        self.tracer.record(span);
    }
}

pin_project_lite::pin_project! {
    /// A future running inside an [`AppSpan`], activating its [`TraceContext`] on every poll and recording
    /// the span when the future completes or is dropped, with no heap allocation.
    pub struct AppScoped<F> {
        span: Option<AppSpan>,
        #[pin]
        future: F,
    }
}

impl<F: Future> Future for AppScoped<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        let context = this.span.as_ref().map(AppSpan::context);
        let polled = enter(context, || this.future.poll(cx));
        if polled.is_ready() {
            drop(this.span.take());
        }
        polled
    }
}

// Out of line: inline, it cost every recorded span 33 ns with no subscriber listening (guide/benchmarks.md).
#[cfg(feature = "tracing")]
#[cold]
fn emit(span: &Span) {
    quietly(|| {
        tracing::debug!(
            trace = %span.trace,
            span = %format_args!("{:016x}", span.span),
            parent = %format_args!("{:016x}", span.parent),
            name = %span.name,
            actor = span.actor.map(|(_, actor)| actor),
            peer = span.peer.as_deref(),
            start_us = span.start_us,
            wait_us = span.wait.as_micros() as u64,
            busy_us = span.busy.as_micros() as u64,
            error = span.error,
            "{:?}",
            span.kind,
        );
    });
}

/// The subscriber is the application's code, run on a worker or inside a call: its panic ends here.
#[cfg(feature = "tracing")]
fn quietly(event: impl FnOnce()) {
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(event));
}

#[cfg(test)]
#[test]
fn mix_is_splitmix64s_finish() {
    // splitmix64's first output from state 0.
    assert_eq!(mix(0x9e37_79b9_7f4a_7c15), 0xe220_a839_7b1d_cdaf);
}

#[cfg(test)]
#[test]
fn the_ring_takes_its_full_size_at_the_start_and_never_grows_under_its_lock() {
    let tracer = Tracer::new(1000, 0);
    let room = tracer.ring.lock().sealed.capacity();
    assert!(room > 1000 / SEGMENT, "room for {room} segments");
    for id in 1..=5000 {
        tracer.record(Span::begin(TraceContext::fresh(), id, SpanKind::Handle, "work"));
        assert_eq!(tracer.ring.lock().sealed.capacity(), room, "grew at span {id}");
    }
}

#[cfg(test)]
#[test]
fn reading_the_whole_ring_holds_its_lock_for_one_page_at_most() {
    const SPANS: usize = 65_536;
    let tracer = Tracer::new(SPANS, 0);
    let (one, other) = (TraceContext::root(), TraceContext::root());
    for i in 0..SPANS + 10 {
        let parent = if i % 1000 == 0 { one } else { other };
        tracer.record(Span::begin(parent, i as u64 + 1, SpanKind::Handle, "work"));
    }
    assert_eq!(tracer.evicted(), 10);
    // What `Request::Traces` asks for.
    let all = tracer.since(0, usize::MAX);
    assert_eq!((all.len(), all[0].seq, all[SPANS - 1].seq), (SPANS, 11, SPANS as u64 + 10));
    assert!(all.windows(2).all(|w| w[1].seq == w[0].seq + 1), "no span is skipped or repeated between pages");
    assert_eq!(tracer.trace(one.trace).len(), 65, "every thousandth, but the first, which the ring let go");
    assert_eq!(tracer.since(SPANS as u64, 1000).len(), 10);
    assert_eq!(tracer.most_held.load(Ordering::Relaxed), Tracer::PAGE);
}
