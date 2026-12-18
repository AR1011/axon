//! What crossed the links to each region, on each lane, by protocol, for the node's life: spec/lanes.md § 8.1.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, OnceLock};

use axon::Lane;
use axon_net::frame::HEADER_LEN;
use axon_net::{Frame, Sender, SubmitError};
use parking_lot::{Mutex, RwLock};
use tokio::time::Instant;

use crate::membership::Membership;
use crate::wire::protocol_label;

const TX_SHARDS: usize = 32;

#[inline]
fn tx_shard() -> usize {
    if axon::trace::simulated() {
        return 0;
    }
    static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    std::thread_local! {
        static SHARD: usize = NEXT.fetch_add(1, Relaxed) & (TX_SHARDS - 1);
    }
    SHARD.with(|&s| s)
}

#[repr(align(64))]
#[derive(Default)]
struct HalfMeter {
    frames: AtomicU64,
    bytes: AtomicU64,
}

/// One protocol's frames on one link and their bytes: the header and the payload before compression. Sent counters
/// are sharded across cache lines so concurrent senders do not contend on one cache line, while the single receive
/// task updates `rx` on its own cache line.
pub(crate) struct Meter {
    tx: [HalfMeter; TX_SHARDS],
    rx: HalfMeter,
}

impl Default for Meter {
    fn default() -> Self {
        Self { tx: std::array::from_fn(|_| HalfMeter::default()), rx: HalfMeter::default() }
    }
}

impl Meter {
    #[inline]
    fn bytes(frame: &Frame) -> u64 {
        (HEADER_LEN + frame.decoded_len().unwrap_or(0)) as u64
    }

    #[inline]
    fn sent(&self, bytes: u64) {
        let shard = &self.tx[tx_shard()];
        shard.frames.fetch_add(1, Relaxed);
        shard.bytes.fetch_add(bytes, Relaxed);
    }

    #[inline]
    fn received_bytes(&self, bytes: u64) {
        self.rx.frames.fetch_add(1, Relaxed);
        self.rx.bytes.fetch_add(bytes, Relaxed);
    }

    #[inline]
    fn received_batch(&self, frames: u64, bytes: u64) {
        self.rx.frames.fetch_add(frames, Relaxed);
        self.rx.bytes.fetch_add(bytes, Relaxed);
    }

    fn read(&self) -> [u64; 4] {
        let (mut tx_f, mut tx_b) = (0u64, 0u64);
        for s in &self.tx {
            tx_f += s.frames.load(Relaxed);
            tx_b += s.bytes.load(Relaxed);
        }
        [tx_f, tx_b, self.rx.frames.load(Relaxed), self.rx.bytes.load(Relaxed)]
    }
}

type ExtraMeters = RwLock<BTreeMap<u64, Arc<Meter>>>;

/// One link's meters: a meter per protocol it carried, its session's bytes, and the peer's region once the view names
/// the peer. A link accepted before the view lists its peer is counted from then on, all of it. The region is looked
/// for when the link opens, on each protocol's first frame, on each read and at the close; a link whose peer the view
/// named at none of those is filed under `""`.
pub(crate) struct LinkMeters {
    id: u64,
    region: OnceLock<Arc<str>>,
    sender: Sender,
    /// Inline fast slots for the first two protocols seen on this link: zero locks and zero extra heap allocation on
    /// single-protocol links and `Control` links carrying `CONTROL_PROTOCOL` plus one application protocol.
    first: OnceLock<(u64, Meter)>,
    second: OnceLock<(u64, Meter)>,
    /// Additional protocols beyond the first two, allocated lazily.
    extra: OnceLock<Box<ExtraMeters>>,
    book: Arc<Meters>,
    membership: Arc<Membership>,
}

impl LinkMeters {
    /// Calls `f` with the meter of `protocol` on this link; 0 where the protocol is unknown: a call that has gone, an
    /// endpoint that is not here and was not withdrawn lately, and the verdict on a tell to an endpoint that has gone,
    /// at its sender. A protocol's first frame also looks for the peer's region, so that a link the view named while it
    /// was up keeps it.
    #[inline]
    fn with_meter<R>(&self, protocol: u64, f: impl FnOnce(&Meter) -> R) -> R {
        if let Some((first_proto, meter)) = self.first.get() {
            if *first_proto == protocol {
                return f(meter);
            }
            if let Some((second_proto, meter)) = self.second.get() {
                if *second_proto == protocol {
                    return f(meter);
                }
                return self.with_extra_meter(protocol, f);
            }
        }
        self.with_meter_cold(protocol, f)
    }

    #[cold]
    fn with_meter_cold<R>(&self, protocol: u64, f: impl FnOnce(&Meter) -> R) -> R {
        self.region();
        let (first_proto, meter) = self.first.get_or_init(|| (protocol, Meter::default()));
        if *first_proto == protocol {
            return f(meter);
        }
        let (second_proto, meter) = self.second.get_or_init(|| (protocol, Meter::default()));
        if *second_proto == protocol {
            return f(meter);
        }
        self.with_extra_meter(protocol, f)
    }

    #[cold]
    fn with_extra_meter<R>(&self, protocol: u64, f: impl FnOnce(&Meter) -> R) -> R {
        let extra = self.extra.get_or_init(|| Box::new(RwLock::default()));
        {
            let map = extra.read();
            if let Some(meter) = map.get(&protocol) {
                return f(meter);
            }
        }
        self.region();
        let meter = extra.write().entry(protocol).or_default().clone();
        f(&meter)
    }

    #[inline]
    pub fn frame_bytes(frame: &Frame) -> u64 {
        Meter::bytes(frame)
    }

    #[inline]
    pub fn received_bytes(&self, protocol: u64, bytes: u64) {
        self.with_meter(protocol, |meter| meter.received_bytes(bytes));
    }

    #[inline]
    pub fn received_batch(&self, protocol: u64, frames: u64, bytes: u64) {
        if frames == 0 {
            return;
        }
        if let Some(meter) = self.fast_meter(protocol) {
            meter.received_batch(frames, bytes);
            return;
        }
        self.with_meter(protocol, |meter| meter.received_batch(frames, bytes));
    }

    #[inline]
    pub fn received(&self, protocol: u64, frame: &Frame) {
        self.received_bytes(protocol, Meter::bytes(frame));
    }

    #[inline]
    fn fast_meter(&self, protocol: u64) -> Option<&Meter> {
        if let Some((p, m)) = self.first.get()
            && *p == protocol
        {
            return Some(m);
        }
        if let Some((p, m)) = self.second.get()
            && *p == protocol
        {
            return Some(m);
        }
        None
    }

    /// Puts `frame` in `sender`'s outbox now, and counts it under `protocol` if it went in.
    #[inline]
    pub fn try_submit(&self, protocol: u64, sender: &Sender, frame: Frame) -> Result<(), SubmitError> {
        let bytes = Meter::bytes(&frame);
        if let Some(meter) = self.fast_meter(protocol) {
            return sender.try_submit(frame).inspect(|()| meter.sent(bytes));
        }
        self.try_submit_slow(protocol, sender, frame, bytes)
    }

    #[cold]
    fn try_submit_slow(&self, protocol: u64, sender: &Sender, frame: Frame, bytes: u64) -> Result<(), SubmitError> {
        self.with_meter(protocol, |_| {});
        sender.try_submit(frame).inspect(|()| self.with_meter(protocol, |meter| meter.sent(bytes)))
    }

    /// Waits for room in `sender`'s outbox until `deadline`, and counts `frame` under `protocol` if it went in.
    #[inline]
    pub async fn submit(
        &self,
        protocol: u64,
        sender: &Sender,
        frame: Frame,
        deadline: Option<Instant>,
    ) -> Result<(), SubmitError> {
        let bytes = Meter::bytes(&frame);
        if let Some(meter) = self.fast_meter(protocol) {
            return sender.submit(frame, deadline).await.inspect(|()| meter.sent(bytes));
        }
        self.submit_slow(protocol, sender, frame, bytes, deadline).await
    }

    #[cold]
    fn submit_slow<'a>(
        &'a self,
        protocol: u64,
        sender: &'a Sender,
        frame: Frame,
        bytes: u64,
        deadline: Option<Instant>,
    ) -> Pin<Box<dyn Future<Output = Result<(), SubmitError>> + Send + 'a>> {
        Box::pin(async move {
            self.with_meter(protocol, |_| {});
            sender.submit(frame, deadline).await.inspect(|()| self.with_meter(protocol, |meter| meter.sent(bytes)))
        })
    }

    /// The peer's `region` label, `""` for none, fixed once the view has named the peer.
    fn region(&self) -> Option<&Arc<str>> {
        if let Some(region) = self.region.get() {
            return Some(region);
        }
        let view = self.membership.view();
        let region = view.get(&self.sender.peer().identity.node_id)?.record.label("region").unwrap_or("");
        Some(self.region.get_or_init(|| self.book.intern_region(region)))
    }

    /// Takes the link's counts into its region's for good, in one step under the lock a reader takes, so that no total
    /// ever drops. Called once nothing counts on it any more: when its link is dropped.
    pub fn close(&self) {
        let mut book = self.book.book.lock();
        book.open.remove(&self.id);
        let region = self.region().cloned().unwrap_or_default();
        book.closed.entry((region, self.sender.peer().lane)).or_default().add(self);
    }
}

/// A region and lane's session bytes each way, and each protocol's frames and bytes sent and received.
#[derive(Clone, Default)]
struct Totals {
    wire: [u64; 2],
    protocols: BTreeMap<u64, [u64; 4]>,
}

impl Totals {
    fn add(&mut self, link: &LinkMeters) {
        let stats = link.sender.stats();
        self.wire[0] += stats.tx_wire_bytes;
        self.wire[1] += stats.rx_wire_bytes;
        if let Some((protocol, meter)) = link.first.get() {
            let sum = self.protocols.entry(*protocol).or_default();
            sum.iter_mut().zip(meter.read()).for_each(|(sum, n)| *sum += n);
        }
        if let Some((protocol, meter)) = link.second.get() {
            let sum = self.protocols.entry(*protocol).or_default();
            sum.iter_mut().zip(meter.read()).for_each(|(sum, n)| *sum += n);
        }
        if let Some(extra) = link.extra.get() {
            for (protocol, meter) in &*extra.read() {
                let sum = self.protocols.entry(*protocol).or_default();
                sum.iter_mut().zip(meter.read()).for_each(|(sum, n)| *sum += n);
            }
        }
    }
}

/// The links that are open, by number, and what the closed ones carried, by the peer's region and lane.
#[derive(Default)]
struct Book {
    next: u64,
    open: BTreeMap<u64, Arc<LinkMeters>>,
    closed: BTreeMap<(Arc<str>, Lane), Totals>,
}

/// Every link this node has had.
#[derive(Default)]
pub(crate) struct Meters {
    book: Mutex<Book>,
    /// Shared region labels across links on this node so idle links do not duplicate region strings.
    regions: Mutex<Vec<Arc<str>>>,
    /// Registered human-readable names for protocol ids (overrides 16-digit hex in `LinkMeter.protocol`).
    names: RwLock<BTreeMap<u64, Arc<str>>>,
}

impl Meters {
    /// Registers a human-readable name for `protocol` so [`LinkMeter::protocol`] renders it instead of 16 hex digits.
    pub fn register_protocol_name(&self, protocol: u64, name: &str) {
        if name.is_empty() {
            return;
        }
        if self.names.read().get(&protocol).is_some_and(|existing| &**existing == name) {
            return;
        }
        self.names.write().insert(protocol, Arc::from(name));
    }

    fn intern_region(&self, region: &str) -> Arc<str> {
        let mut regions = self.regions.lock();
        if let Some(existing) = regions.iter().find(|r| &***r == region) {
            return existing.clone();
        }
        let shared: Arc<str> = region.into();
        regions.push(shared.clone());
        shared
    }

    /// Meters for a link on `sender`'s session.
    pub fn open(self: &Arc<Self>, sender: &Sender, membership: &Arc<Membership>) -> Arc<LinkMeters> {
        let mut book = self.book.lock();
        book.next += 1;
        let link = Arc::new(LinkMeters {
            id: book.next,
            region: OnceLock::new(),
            sender: sender.clone(),
            first: OnceLock::new(),
            second: OnceLock::new(),
            extra: OnceLock::new(),
            book: self.clone(),
            membership: membership.clone(),
        });
        link.region();
        book.open.insert(link.id, link.clone());
        link
    }

    /// Two rows a protocol, sent and received, and two a region and lane with the session bytes, in a stable order.
    pub fn read(&self, here: &str) -> Vec<LinkMeter> {
        let totals = {
            let book = self.book.lock();
            let mut totals = book.closed.clone();
            for link in book.open.values() {
                if let Some(region) = link.region() {
                    totals.entry((region.clone(), link.sender.peer().lane)).or_default().add(link);
                }
            }
            totals
        };
        let names = self.names.read();
        let mut rows = Vec::new();
        for ((region, lane), totals) in totals {
            let row = |sent: bool, protocol, [frames, frame_bytes, wire_bytes]: [u64; 3]| {
                let (src, dst) = if sent { (here, &*region) } else { (&*region, here) };
                LinkMeter {
                    src_region: src.into(),
                    dst_region: dst.into(),
                    lane,
                    direction: if sent { "sent" } else { "received" },
                    protocol,
                    frames,
                    frame_bytes,
                    wire_bytes,
                }
            };
            let [tx, rx] = totals.wire;
            rows.extend([row(true, None, [0, 0, tx]), row(false, None, [0, 0, rx])]);
            for (protocol, [sent, sent_bytes, received, received_bytes]) in totals.protocols {
                let label = label(protocol, &names);
                rows.push(row(true, Some(label.clone()), [sent, sent_bytes, 0]));
                rows.push(row(false, Some(label), [received, received_bytes, 0]));
            }
        }
        rows
    }
}

/// Registered name, else axon's built-in name (`axon.control`, `axon.stream`, `axon.lease`, `axon.quota`),
/// else the id as 16 hex digits. 0 counts what went under no known protocol.
fn label(protocol: u64, names: &BTreeMap<u64, Arc<str>>) -> String {
    if let Some(name) = names.get(&protocol) {
        return name.to_string();
    }
    protocol_label(protocol, "").into_owned()
}

/// What crossed the links between two regions on one lane, as this node counted it, since it started. Never reset:
/// a session that closes leaves its bytes in.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub struct LinkMeter {
    /// Where the bytes went from and to: this node's `region` label and the peer's, `""` for none.
    pub src_region: String,
    pub dst_region: String,
    pub lane: Lane,
    /// `sent` or `received`, by this node: what tells the two apart when both regions are the same.
    pub direction: &'static str,
    /// The protocol's label, `axon.control` for the system endpoints and else its id in 16 hex digits; `None` on the
    /// row that holds `wire_bytes`.
    pub protocol: Option<String>,
    pub frames: u64,
    /// The frame headers and the payloads before compression: an upper bound on what crossed when compressed.
    pub frame_bytes: u64,
    /// The sessions' bytes after compression, above TLS, without the handshake.
    pub wire_bytes: u64,
}
