use std::collections::VecDeque;
use std::io::IoSlice;
use std::net::SocketAddr;
use std::ops::Deref;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, SystemTime};

use axon::{AtomicHistogram, HistogramSnapshot};
use bytes::BytesMut;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::runtime::Handle;
use tokio::sync::{Notify, OwnedSemaphorePermit, oneshot};
use tokio::time::{Instant, MissedTickBehavior, timeout_at};

use crate::error::within;
use crate::frame::{Compression, Control, Decoder, Encoder, HEADER_LEN};
use crate::handshake::{self, Link, Role};
use crate::queued::Queued;
use crate::{
    Config, Error, Frame, Identity, Lane, LinkTimings, PeerAuth, PeerPrincipal, SubmitError, SubmitReason, TcpHealth,
    Timeout,
};

const READ_INIT: usize = 256;
const READ_CHUNK: usize = 256 << 10;
/// A submit writes the socket itself only when nothing was written for this long. A caller sending more often than
/// that is batched by the writer task, so a stream of frames costs a syscall per batch, not per frame.
const WRITE_NOW_IDLE: Duration = Duration::from_micros(5);
/// Larger frames are left to the writer task, so the caller (an actor's worker, for a reply) never copies or
/// compresses more than this.
const WRITE_NOW_MAX: usize = 4 << 10;

/// Negotiated facts about the other side.
#[derive(Clone, Debug)]
pub struct Peer {
    pub identity: Identity,
    pub remote: Option<SocketAddr>,
    pub secure: bool,
    /// Verified authentication facts (principal and leaf certificate expiry) from the handshake.
    pub auth: PeerAuth,
    /// Codec used for our outbound frames.
    pub compression: Compression,
    /// Largest payload we may send: `min(ours, theirs)`.
    pub max_frame: usize,
    /// The wire version the session runs: the highest both ends speak.
    pub version: u16,
    /// The lane the initiator named. Each end runs it with its own [`Config::lanes`] entry.
    pub lane: Lane,
    /// The lane's [`LaneConfig::congestion`](crate::LaneConfig::congestion) where this end's socket refused it, and
    /// runs the host's default instead.
    pub congestion_refused: Option<String>,
}

impl Peer {
    /// Verified peer principal extracted during the handshake, if any.
    #[inline]
    pub fn principal(&self) -> Option<&PeerPrincipal> {
        self.auth.principal.as_ref()
    }

    /// Peer leaf certificate expiry (`notAfter`), when verified over TLS.
    #[inline]
    pub fn cert_expires_at(&self) -> Option<SystemTime> {
        self.auth.expires_at
    }
}

const RECENT_RTTS: usize = 4;

#[derive(Default)]
struct TimingHistograms {
    queue: AtomicHistogram,
    encode: AtomicHistogram,
    write: AtomicHistogram,
    decode: AtomicHistogram,
    rtt: AtomicHistogram,
}

#[derive(Default)]
struct Counters {
    tx_frames: AtomicU64,
    tx_wire_bytes: AtomicU64,
    tx_payload_bytes: AtomicU64,
    tx_compressed_frames: AtomicU64,
    tx_batches: AtomicU64,
    rx_frames: AtomicU64,
    rx_wire_bytes: AtomicU64,
    rx_payload_bytes: AtomicU64,
    rx_compressed_frames: AtomicU64,
    pings: AtomicU64,
    pongs: AtomicU64,
    rtt_ns: AtomicU64,
    /// The shortest of the last `RECENT_RTTS`; zero until the first pong.
    min_rtt_ns: AtomicU64,
    submits: AtomicU64,
    rejected: [AtomicU64; 4],
    paced_ns: AtomicU64,
    timings: Option<Box<TimingHistograms>>,
}

impl Counters {
    fn new(sample_every: u32) -> Self {
        Self { timings: (sample_every != 0).then(|| Box::new(TimingHistograms::default())), ..Self::default() }
    }
}

/// `queue`, `encode` and `decode` are per sampled frame, `write` per sampled batch, `rtt` per keepalive.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub struct SessionTimings {
    pub sample_every: u32,
    pub queue: HistogramSnapshot,
    pub encode: HistogramSnapshot,
    pub write: HistogramSnapshot,
    pub decode: HistogramSnapshot,
    pub rtt: HistogramSnapshot,
}

fn sampled(every: u32, ordinal: u64) -> bool {
    every != 0 && ordinal.is_multiple_of(every as u64)
}

pub const SUBMIT_REASONS: [&str; 4] = ["full", "closed", "deadline", "oversized"];

/// Byte counters sit above TLS: framed bytes, excluding the handshake and TLS/TCP overhead.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub struct SessionStats {
    pub tx_frames: u64,
    pub tx_wire_bytes: u64,
    pub tx_payload_bytes: u64,
    pub tx_compressed_frames: u64,
    pub tx_batches: u64,
    /// Frames this side refused to admit, indexed like `SUBMIT_REASONS`. Admitted frames are never dropped.
    pub tx_rejected: [u64; 4],
    pub rx_frames: u64,
    pub rx_wire_bytes: u64,
    pub rx_payload_bytes: u64,
    pub rx_compressed_frames: u64,
    pub pings: u64,
    pub pongs: u64,
    /// Last keepalive round trip; 0 until the first pong.
    pub rtt_ns: u64,
    pub outbound_queued_frames: usize,
    pub outbound_reserved_bytes: usize,
    pub inbound_queued_frames: usize,
    pub inbound_reserved_bytes: usize,
    #[cfg_attr(feature = "serde", serde(rename = "age_ns", serialize_with = "axon::ser::ns"))]
    pub age: Duration,
    /// How long the writer waited for the lane's `max_bytes_per_sec`.
    #[cfg_attr(feature = "serde", serde(rename = "paced_ns", serialize_with = "axon::ser::ns"))]
    pub paced: Duration,
    pub closed: Option<&'static str>,
    /// `None` off TCP and on platforms without the socket option. Refreshed at each keepalive tick.
    pub tcp: Option<TcpHealth>,
    /// Remaining lifetime of the peer's verified TLS leaf certificate in seconds, if known.
    #[cfg_attr(feature = "serde", serde(skip_serializing_if = "Option::is_none"))]
    pub cert_expires_in_secs: Option<u64>,
    /// True when the peer's verified TLS leaf certificate is within `Config::cert_expiry_warning` of expiry.
    #[cfg_attr(feature = "serde", serde(skip_serializing_if = "std::ops::Not::not"))]
    pub cert_expiring_soon: bool,
    pub timings: SessionTimings,
}

const CREDIT_CLOSED: usize = 1 << (usize::BITS - 1);

struct CreditWaiter {
    ticket: u64,
    cost: usize,
    granted: bool,
    waker: Option<Waker>,
}

struct WaitQueue {
    next_ticket: u64,
    tickets: VecDeque<CreditWaiter>,
}

/// Inline atomic byte-credit limiter with FIFO fairness and direct credit handoff. Avoids per-session
/// `Arc<Semaphore>` allocations and mutex traffic on the uncontended hot path, and grants released bytes
/// directly to waiting front tickets in FIFO order with zero thundering herd.
struct ByteCredit {
    limit: usize,
    reserved: AtomicUsize,
    /// Number of ungranted waiters in `queue`.
    waiters: AtomicUsize,
    queue: Mutex<WaitQueue>,
}

impl ByteCredit {
    fn new(limit: usize) -> Self {
        Self {
            limit,
            reserved: AtomicUsize::new(0),
            waiters: AtomicUsize::new(0),
            queue: Mutex::new(WaitQueue { next_ticket: 0, tickets: VecDeque::new() }),
        }
    }

    #[inline]
    fn reserved(&self) -> usize {
        self.reserved.load(Relaxed) & !CREDIT_CLOSED
    }

    #[inline]
    fn available_fast(&self) -> usize {
        let cur = self.reserved.load(Relaxed);
        if cur & CREDIT_CLOSED != 0 {
            return 0;
        }
        self.limit.saturating_sub(cur)
    }

    #[inline]
    fn try_acquire_raw(&self, cost: usize) -> Result<bool, ()> {
        let mut cur = self.reserved.load(Ordering::SeqCst);
        loop {
            if cur & CREDIT_CLOSED != 0 {
                return Err(());
            }
            if cost > self.limit.saturating_sub(cur) {
                return Ok(false);
            }
            match self.reserved.compare_exchange_weak(cur, cur + cost, Ordering::SeqCst, Ordering::SeqCst) {
                Ok(_) => return Ok(true),
                Err(next) => cur = next,
            }
        }
    }

    /// `Ok(true)` acquired, `Ok(false)` full (or waiters ahead in FIFO order), `Err(())` closed.
    #[inline]
    fn try_acquire(&self, cost: usize) -> Result<bool, ()> {
        if self.waiters.load(Ordering::SeqCst) != 0 {
            return if self.reserved.load(Ordering::SeqCst) & CREDIT_CLOSED != 0 { Err(()) } else { Ok(false) };
        }
        self.try_acquire_raw(cost)
    }

    fn grant_waiters(&self) {
        let mut to_wake: Vec<Waker> = Vec::new();
        {
            let mut q = self.queue.lock().unwrap_or_else(|e| e.into_inner());
            let mut closed = false;
            for w in &mut q.tickets {
                if w.granted {
                    continue;
                }
                match self.try_acquire_raw(w.cost) {
                    Ok(true) => {
                        w.granted = true;
                        self.waiters.fetch_sub(1, Ordering::SeqCst);
                        if let Some(waker) = w.waker.take() {
                            to_wake.push(waker);
                        }
                    }
                    Ok(false) => break,
                    Err(()) => {
                        closed = true;
                        break;
                    }
                }
            }
            if closed {
                for w in &mut q.tickets {
                    if let Some(waker) = w.waker.take() {
                        to_wake.push(waker);
                    }
                }
            }
        }
        for waker in to_wake {
            waker.wake();
        }
    }

    async fn acquire(&self, cost: usize) -> Result<(), ()> {
        match self.try_acquire(cost) {
            Ok(true) => return Ok(()),
            Err(()) => return Err(()),
            Ok(false) => {}
        }
        struct Waiter<'a> {
            credit: &'a ByteCredit,
            ticket: u64,
            cost: usize,
            active: bool,
        }
        impl Drop for Waiter<'_> {
            fn drop(&mut self) {
                if !self.active {
                    return;
                }
                let mut refund = 0usize;
                let mut try_grant = false;
                {
                    let mut q = self.credit.queue.lock().unwrap_or_else(|e| e.into_inner());
                    if let Some(pos) = q.tickets.iter().position(|w| w.ticket == self.ticket) {
                        let first_ungranted = q.tickets.iter().position(|w| !w.granted);
                        let removed = q.tickets.remove(pos).expect("position in range");
                        if removed.granted {
                            refund = self.cost;
                        } else {
                            self.credit.waiters.fetch_sub(1, Ordering::SeqCst);
                            if first_ungranted == Some(pos) {
                                try_grant = true;
                            }
                        }
                    }
                }
                if refund > 0 {
                    self.credit.release(refund);
                } else if try_grant && self.credit.waiters.load(Ordering::SeqCst) != 0 {
                    self.credit.grant_waiters();
                }
            }
        }
        let ticket = {
            let mut q = self.queue.lock().unwrap_or_else(|e| e.into_inner());
            let has_ungranted = q.tickets.iter().any(|w| !w.granted);
            if !has_ungranted {
                match self.try_acquire_raw(cost) {
                    Ok(true) => return Ok(()),
                    Err(()) => return Err(()),
                    Ok(false) => {}
                }
            }
            let ticket = q.next_ticket;
            q.next_ticket = q.next_ticket.wrapping_add(1);
            q.tickets.push_back(CreditWaiter { ticket, cost, granted: false, waker: None });
            self.waiters.fetch_add(1, Ordering::SeqCst);
            ticket
        };
        let mut waiter = Waiter { credit: self, ticket, cost, active: true };
        std::future::poll_fn(|cx| {
            let mut q = self.queue.lock().unwrap_or_else(|e| e.into_inner());
            let Some(pos) = q.tickets.iter().position(|w| w.ticket == ticket) else {
                waiter.active = false;
                return Poll::Ready(Err(()));
            };
            if q.tickets[pos].granted {
                q.tickets.remove(pos);
                waiter.active = false;
                return Poll::Ready(Ok(()));
            }
            let first_ungranted = q.tickets.iter().position(|w| !w.granted);
            if first_ungranted == Some(pos) {
                match self.try_acquire_raw(cost) {
                    Ok(true) => {
                        q.tickets.remove(pos);
                        self.waiters.fetch_sub(1, Ordering::SeqCst);
                        let has_more = q.tickets.iter().any(|w| !w.granted);
                        waiter.active = false;
                        drop(q);
                        if has_more {
                            self.grant_waiters();
                        }
                        return Poll::Ready(Ok(()));
                    }
                    Err(()) => {
                        q.tickets.remove(pos);
                        self.waiters.fetch_sub(1, Ordering::SeqCst);
                        waiter.active = false;
                        return Poll::Ready(Err(()));
                    }
                    Ok(false) => {}
                }
            } else if self.reserved.load(Ordering::SeqCst) & CREDIT_CLOSED != 0 {
                q.tickets.remove(pos);
                self.waiters.fetch_sub(1, Ordering::SeqCst);
                waiter.active = false;
                return Poll::Ready(Err(()));
            }
            q.tickets[pos].waker = Some(cx.waker().clone());
            Poll::Pending
        })
        .await
    }

    #[cold]
    fn acquire_slow(&self, cost: usize) -> Pin<Box<dyn Future<Output = Result<(), ()>> + Send + '_>> {
        Box::pin(self.acquire(cost))
    }

    #[inline]
    fn release(&self, cost: usize) {
        if cost == 0 {
            return;
        }
        self.reserved.fetch_sub(cost, Ordering::SeqCst);
        if self.waiters.load(Ordering::SeqCst) != 0 {
            self.grant_waiters();
        }
    }

    fn close(&self) {
        self.reserved.fetch_or(CREDIT_CLOSED, Ordering::SeqCst);
        let to_wake: Vec<Waker> = {
            let mut q = self.queue.lock().unwrap_or_else(|e| e.into_inner());
            q.tickets.iter_mut().filter_map(|w| w.waker.take()).collect()
        };
        for waker in to_wake {
            waker.wake();
        }
    }
}

struct CreditGuard<'a>(&'a ByteCredit, usize);

impl CreditGuard<'_> {
    #[inline]
    fn disarm(mut self) -> u32 {
        let n = self.1;
        self.1 = 0;
        n as u32
    }
}

impl Drop for CreditGuard<'_> {
    fn drop(&mut self) {
        self.0.release(self.1);
    }
}

struct CloseState {
    closed: AtomicBool,
    reason: Mutex<Option<Box<Error>>>,
    notify: Notify,
}

impl CloseState {
    fn new() -> Self {
        Self { closed: AtomicBool::new(false), reason: Mutex::new(None), notify: Notify::new() }
    }

    #[inline]
    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    fn set(&self, reason: Error) {
        let mut slot = self.reason.lock().unwrap_or_else(|e| e.into_inner());
        if slot.is_some() {
            return;
        }
        *slot = Some(Box::new(reason));
        self.closed.store(true, Ordering::SeqCst);
        drop(slot);
        self.notify.notify_waiters();
    }

    fn label(&self) -> Option<&'static str> {
        if !self.is_closed() {
            return None;
        }
        self.reason.lock().unwrap_or_else(|e| e.into_inner()).as_deref().map(Error::label)
    }

    async fn wait(&self) {
        while !self.closed.load(Ordering::SeqCst) {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.closed.load(Ordering::SeqCst) {
                return;
            }
            notified.await;
        }
    }

    async fn reason(&self) -> Error {
        self.wait().await;
        self.reason.lock().unwrap_or_else(|e| e.into_inner()).as_deref().cloned().unwrap_or(Error::Closed)
    }
}

#[derive(Clone, Copy, Default)]
struct Ctl {
    id: u64,
    pong: bool,
}

enum Command {
    Frame(Frame, u32, Option<Instant>),
    Flush(oneshot::Sender<()>),
}

struct OutboxWaiter {
    id: u64,
    waker: Option<Waker>,
}

struct OutboxState {
    queue: VecDeque<Command>,
    ctl_ids: Option<Box<[u64; 4]>>,
    queued_frames: usize,
    queued_bytes: usize,
    ctl_pong: u8,
    ctl_head: u8,
    ctl_len: u8,
    unfinished: bool,
    ctl_closed: bool,
    closed: bool,
    writer_spawned: bool,
    writer_waiting: bool,
    next_waiter_id: u64,
    waiters: VecDeque<OutboxWaiter>,
}

impl OutboxState {
    fn new(writer_spawned: bool) -> Self {
        Self {
            queue: VecDeque::new(),
            ctl_ids: None,
            queued_frames: 0,
            queued_bytes: 0,
            ctl_pong: 0,
            ctl_head: 0,
            ctl_len: 0,
            unfinished: false,
            ctl_closed: false,
            closed: false,
            writer_spawned,
            writer_waiting: false,
            next_waiter_id: 0,
            waiters: VecDeque::new(),
        }
    }

    fn push_ctl(&mut self, item: Ctl) {
        if self.ctl_len < 4 {
            let idx = (self.ctl_head + self.ctl_len) & 3;
            self.ctl_ids.get_or_insert_with(|| Box::new([0; 4]))[idx as usize] = item.id;
            if item.pong {
                self.ctl_pong |= 1 << idx;
            } else {
                self.ctl_pong &= !(1 << idx);
            }
            self.ctl_len += 1;
        }
    }

    fn pop_ctl(&mut self) -> Option<Ctl> {
        if self.ctl_len == 0 {
            return None;
        }
        let idx = self.ctl_head;
        let id = self.ctl_ids.as_ref().map_or(0, |ids| ids[idx as usize]);
        let item = Ctl { id, pong: (self.ctl_pong & (1 << idx)) != 0 };
        self.ctl_head = (idx + 1) & 3;
        self.ctl_len -= 1;
        Some(item)
    }

    /// Marks the writer task to be spawned (if not yet running) or woken (if parked).
    fn take_wake(&mut self) -> (bool, bool) {
        if !self.writer_spawned {
            self.writer_spawned = true;
            return (true, false);
        }
        let wake = self.writer_waiting;
        if wake {
            self.writer_waiting = false;
        }
        (false, wake)
    }

    /// Pops up to `count` waiting sender wakers in FIFO order into `out`.
    #[inline]
    fn take_sender_wakers(&mut self, count: usize, out: &mut Vec<Waker>) {
        let mut taken = 0usize;
        while taken < count {
            let Some(w) = self.waiters.pop_front() else { break };
            if let Some(waker) = w.waker {
                out.push(waker);
                taken += 1;
            }
        }
    }

    fn drain_all_sender_wakers(&mut self, out: &mut Vec<Waker>) {
        while let Some(w) = self.waiters.pop_front() {
            if let Some(waker) = w.waker {
                out.push(waker);
            }
        }
    }
}

struct Outbox {
    max_frames: usize,
    queued_len: AtomicUsize,
    state: Mutex<OutboxState>,
    wake_writer: Notify,
}

impl Outbox {
    fn new(max_frames: usize, writer_spawned: bool) -> Self {
        Self {
            max_frames,
            queued_len: AtomicUsize::new(0),
            state: Mutex::new(OutboxState::new(writer_spawned)),
            wake_writer: Notify::new(),
        }
    }

    fn signal_writer(&self, shared: &Arc<Shared>, spawn: bool, wake: bool) {
        if spawn {
            spawn_writer(shared.clone(), None);
        } else if wake {
            self.wake_writer.notify_one();
        }
    }

    fn try_send_ctl(&self, shared: &Arc<Shared>, item: Ctl) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if st.closed {
            return;
        }
        st.push_ctl(item);
        let (spawn, wake) = st.take_wake();
        drop(st);
        self.signal_writer(shared, spawn, wake);
    }

    fn mark_unfinished(&self, shared: &Arc<Shared>) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if st.closed {
            return;
        }
        st.unfinished = true;
        let (spawn, wake) = st.take_wake();
        drop(st);
        self.signal_writer(shared, spawn, wake);
    }

    fn push_flush(&self, shared: &Arc<Shared>, done: oneshot::Sender<()>) -> Result<(), ()> {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if st.closed {
            return Err(());
        }
        st.queue.push_back(Command::Flush(done));
        let (spawn, wake) = st.take_wake();
        drop(st);
        self.signal_writer(shared, spawn, wake);
        Ok(())
    }

    fn try_push_frame(
        &self,
        shared: &Arc<Shared>,
        frame: &mut Option<Frame>,
        credit: CreditGuard<'_>,
        stamp: impl FnOnce() -> Option<Instant>,
    ) -> Result<(), SubmitReason> {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if st.closed {
            return Err(SubmitReason::Closed);
        }
        if st.queued_frames >= self.max_frames {
            return Err(SubmitReason::Full);
        }
        let f = frame.take().expect("unadmitted frame");
        let cost = credit.disarm();
        shared.queued.queue(|| {
            st.queue.push_back(Command::Frame(f, cost, stamp()));
            st.queued_frames += 1;
            st.queued_bytes += cost as usize;
            self.queued_len.store(st.queued_frames, Relaxed);
        });
        let (spawn, wake) = st.take_wake();
        drop(st);
        self.signal_writer(shared, spawn, wake);
        Ok(())
    }

    async fn push_frame(
        &self,
        shared: &Arc<Shared>,
        frame: &mut Option<Frame>,
        credit: CreditGuard<'_>,
        stamp: impl FnOnce() -> Option<Instant>,
    ) -> Result<(), SubmitReason> {
        let mut credit = Some(credit);
        let mut stamp = Some(stamp);
        struct Waiter<'a> {
            outbox: &'a Outbox,
            id: Option<u64>,
            popped_for_wake: bool,
        }
        impl Drop for Waiter<'_> {
            fn drop(&mut self) {
                let Some(id) = self.id.take() else { return };
                let next_waker = {
                    let mut st = self.outbox.state.lock().unwrap_or_else(|e| e.into_inner());
                    if let Some(pos) = st.waiters.iter().position(|w| w.id == id) {
                        st.waiters.remove(pos);
                        None
                    } else if self.popped_for_wake && !st.closed && st.queued_frames < self.outbox.max_frames {
                        let mut one = Vec::with_capacity(1);
                        st.take_sender_wakers(1, &mut one);
                        one.pop()
                    } else {
                        None
                    }
                };
                if let Some(waker) = next_waker {
                    waker.wake();
                }
            }
        }
        let mut waiter = Waiter { outbox: self, id: None, popped_for_wake: false };
        std::future::poll_fn(|cx| {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if st.closed {
                if let Some(id) = waiter.id.take()
                    && let Some(pos) = st.waiters.iter().position(|w| w.id == id)
                {
                    st.waiters.remove(pos);
                }
                return Poll::Ready(Err(SubmitReason::Closed));
            }
            if st.queued_frames < self.max_frames {
                if let Some(id) = waiter.id.take()
                    && let Some(pos) = st.waiters.iter().position(|w| w.id == id)
                {
                    st.waiters.remove(pos);
                }
                let f = frame.take().expect("unadmitted frame");
                let cost = credit.take().expect("credit").disarm();
                let stamped = stamp.take().expect("stamp")();
                shared.queued.queue(|| {
                    st.queue.push_back(Command::Frame(f, cost, stamped));
                    st.queued_frames += 1;
                    st.queued_bytes += cost as usize;
                    self.queued_len.store(st.queued_frames, Relaxed);
                });
                let (spawn, wake) = st.take_wake();
                drop(st);
                self.signal_writer(shared, spawn, wake);
                return Poll::Ready(Ok(()));
            }
            let waker = cx.waker().clone();
            if let Some(id) = waiter.id {
                if let Some(slot) = st.waiters.iter_mut().find(|w| w.id == id) {
                    slot.waker = Some(waker);
                } else {
                    // We were popped to wake, lost a race with another sender: re-queue at front for fairness.
                    st.waiters.push_front(OutboxWaiter { id, waker: Some(waker) });
                }
            } else {
                let id = st.next_waiter_id;
                st.next_waiter_id = st.next_waiter_id.wrapping_add(1);
                st.waiters.push_back(OutboxWaiter { id, waker: Some(waker) });
                waiter.id = Some(id);
                waiter.popped_for_wake = true;
            }
            Poll::Pending
        })
        .await
    }

    /// Closes the control channel; returns `true` if no writer task was ever spawned, so the caller must clean up
    /// the write half and drain any pending state itself.
    fn close_ctl_or_claim_cleanup(&self) -> bool {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.ctl_closed = true;
        if !st.writer_spawned {
            st.writer_spawned = true;
            st.closed = true;
            return true;
        }
        let wake = st.writer_waiting;
        if wake {
            st.writer_waiting = false;
        }
        drop(st);
        if wake {
            self.wake_writer.notify_one();
        }
        false
    }

    fn close_senders(&self) {
        let mut wakers = Vec::new();
        let wake_writer = {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            st.closed = true;
            st.drain_all_sender_wakers(&mut wakers);
            let wake_writer = st.writer_waiting;
            if wake_writer {
                st.writer_waiting = false;
            }
            wake_writer
        };
        for waker in wakers {
            waker.wake();
        }
        if wake_writer {
            self.wake_writer.notify_one();
        }
    }

    fn close_and_drain(&self, out_bytes: &ByteCredit) {
        let mut wakers = Vec::new();
        let drained = {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            st.closed = true;
            st.queued_frames = 0;
            st.queued_bytes = 0;
            self.queued_len.store(0, Relaxed);
            st.drain_all_sender_wakers(&mut wakers);
            std::mem::take(&mut st.queue)
        };
        let mut credit = 0usize;
        for cmd in drained {
            if let Command::Frame(_, cost, _) = cmd {
                credit += cost as usize;
            }
        }
        out_bytes.release(credit);
        for waker in wakers {
            waker.wake();
        }
    }
}

struct InboxState {
    queue: VecDeque<(Frame, u32)>,
    receiver_dropped: bool,
    sender_closed: bool,
    receiver_waiting: bool,
}

struct Inbox {
    max_frames: usize,
    /// Total unread frames across `state.queue` and `Receiver::local`.
    queued_len: AtomicUsize,
    sender_waiting: AtomicBool,
    state: Mutex<InboxState>,
    wake_receiver: Notify,
    wake_sender: Notify,
}

impl Inbox {
    fn new(max_frames: usize) -> Self {
        Self {
            max_frames,
            queued_len: AtomicUsize::new(0),
            sender_waiting: AtomicBool::new(false),
            state: Mutex::new(InboxState {
                queue: VecDeque::new(),
                receiver_dropped: false,
                sender_closed: false,
                receiver_waiting: false,
            }),
            wake_receiver: Notify::new(),
            wake_sender: Notify::new(),
        }
    }

    #[inline]
    fn on_pop_batch(&self, n: usize) {
        if n == 0 {
            return;
        }
        self.queued_len.fetch_sub(n, Ordering::SeqCst);
        if self.sender_waiting.load(Ordering::SeqCst) && self.sender_waiting.swap(false, Ordering::SeqCst) {
            self.wake_sender.notify_one();
        }
    }

    fn try_push_batch(&self, pending: &mut VecDeque<(Frame, u32)>) -> Result<bool, Error> {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if st.receiver_dropped {
            return Err(Error::Closed);
        }
        let room = self.max_frames.saturating_sub(self.queued_len.load(Ordering::SeqCst));
        if room > 0 {
            let take = room.min(pending.len());
            if st.queue.is_empty() && take == pending.len() {
                std::mem::swap(&mut st.queue, pending);
            } else {
                for _ in 0..take {
                    if let Some(item) = pending.pop_front() {
                        st.queue.push_back(item);
                    }
                }
            }
            self.queued_len.fetch_add(take, Ordering::SeqCst);
            let wake = st.receiver_waiting;
            if wake {
                st.receiver_waiting = false;
            }
            drop(st);
            if wake {
                self.wake_receiver.notify_one();
            }
        }
        Ok(pending.is_empty())
    }

    #[cold]
    fn push_batch_slow<'a>(
        &'a self,
        pending: &'a mut VecDeque<(Frame, u32)>,
        close: &'a CloseState,
    ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>> {
        Box::pin(async move {
            struct Waiting<'a>(&'a AtomicBool);
            impl Drop for Waiting<'_> {
                fn drop(&mut self) {
                    self.0.store(false, Ordering::Release);
                }
            }
            while !pending.is_empty() {
                if close.is_closed() {
                    return Err(Error::Closed);
                }
                if self.try_push_batch(pending)? {
                    return Ok(());
                }
                let notified = self.wake_sender.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                self.sender_waiting.store(true, Ordering::SeqCst);
                let _waiting = Waiting(&self.sender_waiting);
                if self.queued_len.load(Ordering::SeqCst) < self.max_frames {
                    continue;
                }
                {
                    let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
                    if st.receiver_dropped {
                        return Err(Error::Closed);
                    }
                }
                tokio::select! {
                    biased;
                    () = close.wait() => return Err(Error::Closed),
                    () = notified => {}
                }
            }
            Ok(())
        })
    }

    fn close_sender(&self) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.sender_closed = true;
        let wake = st.receiver_waiting;
        if wake {
            st.receiver_waiting = false;
        }
        drop(st);
        if wake {
            self.wake_receiver.notify_one();
        }
    }

    fn close_receiver(&self, in_bytes: &ByteCredit) {
        let drained = {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            st.receiver_dropped = true;
            self.queued_len.store(0, Ordering::SeqCst);
            std::mem::take(&mut st.queue)
        };
        let mut credit = 0usize;
        for (_, cost) in drained {
            credit += cost as usize;
        }
        in_bytes.release(credit);
        if self.sender_waiting.swap(false, Ordering::SeqCst) {
            self.wake_sender.notify_one();
        }
    }
}

const TCP_SAMPLE_TTL: Duration = Duration::from_millis(250);

struct TcpCache {
    fd: Option<i32>,
    cached: Option<Box<(Instant, TcpHealth)>>,
}

impl TcpCache {
    fn sample(&mut self) -> Option<TcpHealth> {
        if let Some(entry) = self.cached.as_deref()
            && entry.0.elapsed() < TCP_SAMPLE_TTL
        {
            return Some(entry.1.clone());
        }
        if let Some(fd) = self.fd
            && let Some(health) = crate::tcp::sample(fd)
        {
            self.cached = Some(Box::new((Instant::now(), health.clone())));
            return Some(health);
        }
        self.cached.as_deref().map(|(_, h)| h.clone())
    }
}

struct Shared {
    peer: Peer,
    write_batch_frames: u32,
    write_batch_bytes: u32,
    close: CloseState,
    accepting: AtomicBool,
    /// Set by `Session::set_timings`; wakes `read_loop` via `close.notify`.
    retimed: AtomicBool,
    out_bytes: ByteCredit,
    in_bytes: ByteCredit,
    outbox: Outbox,
    inbox: Inbox,
    queued: Queued,
    writer: tokio::sync::Mutex<Writer>,
    counters: Counters,
    /// `fd` is present while `read_loop` owns the TCP half; cleared under the lock before the socket drops.
    tcp: Mutex<TcpCache>,
    sample_every: u32,
    write_timeout: Duration,
    enforce_cert_expiry: bool,
    cert_expiry_warning: Option<Duration>,
    handle: Handle,
    /// `(keepalive, idle)` read by the reader at each keepalive tick: `Session::set_timings` replaces them.
    timings: Mutex<(Duration, Duration)>,
    opened: Instant,
    _connection: Option<OwnedSemaphorePermit>,
}

impl Shared {
    fn close(&self, reason: Error) {
        self.accepting.store(false, Relaxed);
        self.out_bytes.close();
        self.in_bytes.close();
        self.outbox.close_senders();
        self.close.set(reason);
    }
}

/// The write half, held by the writer task for a batch or by a submit for one frame. `out[sent..]` is still to be
/// written; `out` is cleared, and its credit returned, once it has been written and flushed.
struct Writer {
    io: Option<WriteHalf>,
    encoder: Encoder,
    out: Vec<u8>,
    sent: usize,
    credit: usize,
    payload_bytes: u64,
    frames: u32,
    compressed: u32,
    written: Instant,
}

impl Writer {
    fn encode(&mut self, frame: &Frame, credit: u32, queued: Option<Instant>, c: &Counters) -> Result<(), Error> {
        let started = queued.map(|at| {
            let now = Instant::now();
            if let Some(t) = &c.timings {
                t.queue.record(now - at);
            }
            now
        });
        self.credit += credit as usize;
        self.compressed += self.encoder.encode(frame, &mut self.out)? as u32;
        if let (Some(at), Some(t)) = (started, &c.timings) {
            t.encode.record(at.elapsed());
        }
        self.frames += 1;
        self.payload_bytes += frame.decoded_len().unwrap_or(0) as u64;
        Ok(())
    }

    /// Writes as much of `out` as the stream takes without waiting.
    fn push(&mut self) -> Poll<std::io::Result<()>> {
        match self.io.as_mut() {
            None => Poll::Ready(Err(std::io::ErrorKind::NotConnected.into())),
            Some(WriteHalf::Tcp(tcp)) => {
                while self.sent < self.out.len() {
                    match tcp.try_write(&self.out[self.sent..]) {
                        Ok(0) => return Poll::Ready(Err(std::io::ErrorKind::WriteZero.into())),
                        Ok(n) => self.sent += n,
                        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => return Poll::Pending,
                        Err(e) => return Poll::Ready(Err(e)),
                    }
                }
                Poll::Ready(Ok(()))
            }
            Some(WriteHalf::Boxed(io)) => {
                let mut cx = Context::from_waker(Waker::noop());
                while self.sent < self.out.len() {
                    match Pin::new(&mut *io).poll_write(&mut cx, &self.out[self.sent..]) {
                        Poll::Ready(Ok(0)) => return Poll::Ready(Err(std::io::ErrorKind::WriteZero.into())),
                        Poll::Ready(Ok(n)) => self.sent += n,
                        Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                        Poll::Pending => return Poll::Pending,
                    }
                }
                Pin::new(io).poll_flush(&mut cx)
            }
        }
    }

    /// `started`: when the sampled batch began writing.
    fn written(&mut self, c: &Counters, out_bytes: &ByteCredit, started: Option<Instant>) {
        if let (Some(at), Some(t)) = (started, &c.timings) {
            t.write.record(at.elapsed());
        }
        c.tx_frames.fetch_add(std::mem::take(&mut self.frames) as u64, Relaxed);
        c.tx_payload_bytes.fetch_add(std::mem::take(&mut self.payload_bytes), Relaxed);
        c.tx_compressed_frames.fetch_add(std::mem::take(&mut self.compressed) as u64, Relaxed);
        c.tx_wire_bytes.fetch_add(self.out.len() as u64, Relaxed);
        c.tx_batches.fetch_add(1, Relaxed);
        self.discard(out_bytes);
        self.written = Instant::now();
    }

    fn discard(&mut self, out_bytes: &ByteCredit) {
        self.out.clear();
        let credit = std::mem::take(&mut self.credit);
        (self.sent, self.frames, self.payload_bytes, self.compressed) = (0, 0, 0, 0);
        out_bytes.release(credit);
    }
}

struct InboundCredit(Arc<Shared>, u32);

impl Drop for InboundCredit {
    fn drop(&mut self) {
        self.0.in_bytes.release(self.1 as usize);
    }
}

/// An inbound frame. It holds inbound byte credit until dropped, so retention throttles the socket.
pub struct Received {
    frame: Frame,
    _credit: InboundCredit,
}

impl Received {
    pub fn into_frame(self) -> Frame {
        self.frame
    }
}

impl Deref for Received {
    type Target = Frame;
    fn deref(&self) -> &Frame {
        &self.frame
    }
}

pub struct Session {
    pub sender: Sender,
    pub receiver: Receiver,
}

impl Session {
    pub fn peer(&self) -> &Peer {
        self.sender.peer()
    }

    /// Runs this session on its own keepalive and idle timeout, for an accepted session whose peer is known only once
    /// the handshake named it. Its reader ticks at once and pings on them, and the ticks after it judge silence by them.
    /// Refused, changing nothing, with a keepalive of zero or not below the idle timeout; `connect` is not read.
    pub fn set_timings(&self, timings: LinkTimings) -> Result<(), Error> {
        timings.validate_ticks()?;
        let shared = &self.sender.shared;
        *shared.timings.lock().unwrap_or_else(|e| e.into_inner()) = (timings.keepalive, timings.idle);
        shared.retimed.store(true, Ordering::SeqCst);
        shared.close.notify.notify_waiters();
        Ok(())
    }
}

/// Admission means the local outbox took the frame — not that the peer received it. After any
/// session failure the outcome of admitted frames is unknown.
#[derive(Clone)]
pub struct Sender {
    shared: Arc<Shared>,
}

impl Sender {
    pub fn peer(&self) -> &Peer {
        &self.shared.peer
    }

    fn stamp(&self) -> Option<Instant> {
        let every = self.shared.sample_every;
        (every != 0 && sampled(every, self.shared.counters.submits.fetch_add(1, Relaxed))).then(Instant::now)
    }

    fn cost(&self, frame: &Frame) -> Result<usize, SubmitReason> {
        if !self.shared.accepting.load(Relaxed) {
            return Err(SubmitReason::Closed);
        }
        if !frame.fits(self.shared.peer.max_frame) {
            return Err(SubmitReason::Oversized);
        }
        Ok(HEADER_LEN + frame.wire_len())
    }

    pub fn try_submit(&self, frame: Frame) -> Result<(), SubmitError> {
        let mut frame = Some(frame);
        let res = (|| {
            let f = frame.as_ref().expect("unadmitted frame");
            let cost = self.cost(f)?;
            let credit = match self.shared.out_bytes.try_acquire(cost) {
                Ok(true) => CreditGuard(&self.shared.out_bytes, cost),
                Ok(false) => return Err(SubmitReason::Full),
                Err(()) => return Err(SubmitReason::Closed),
            };
            let Err(credit) = self.write_now(f, credit) else { return Ok(()) };
            self.shared.outbox.try_push_frame(&self.shared, &mut frame, credit, || self.stamp())
        })();
        let res = res.map_err(|reason| if self.shared.close.is_closed() { SubmitReason::Closed } else { reason });
        if let Err(reason) = res {
            self.shared.counters.rejected[reason as usize].fetch_add(1, Relaxed);
            return Err(SubmitError { reason, frame: frame.expect("unadmitted frame") });
        }
        Ok(())
    }

    /// Waits for outbox capacity until `deadline`. Dropping the future never admits the frame.
    pub async fn submit(&self, frame: Frame, deadline: Option<Instant>) -> Result<(), SubmitError> {
        let mut frame = Some(frame);
        let cost = match self.cost(frame.as_ref().expect("unadmitted frame")) {
            Ok(c) => c,
            Err(reason) => {
                self.shared.counters.rejected[reason as usize].fetch_add(1, Relaxed);
                return Err(SubmitError { reason, frame: frame.expect("unadmitted frame") });
            }
        };
        if self.shared.outbox.queued_len.load(Relaxed) < self.shared.outbox.max_frames
            && let Ok(true) = self.shared.out_bytes.try_acquire(cost)
        {
            let credit = CreditGuard(&self.shared.out_bytes, cost);
            match self.write_now(frame.as_ref().expect("unadmitted frame"), credit) {
                Ok(()) => return Ok(()),
                Err(credit) => {
                    match self.shared.outbox.try_push_frame(&self.shared, &mut frame, credit, || self.stamp()) {
                        Ok(()) => return Ok(()),
                        Err(SubmitReason::Full) => {}
                        Err(reason) => {
                            self.shared.counters.rejected[reason as usize].fetch_add(1, Relaxed);
                            return Err(SubmitError { reason, frame: frame.expect("unadmitted frame") });
                        }
                    }
                }
            }
        }
        self.submit_slow(frame, cost, deadline).await
    }

    #[cold]
    fn submit_slow(
        &self,
        mut frame: Option<Frame>,
        cost: usize,
        deadline: Option<Instant>,
    ) -> Pin<Box<dyn Future<Output = Result<(), SubmitError>> + Send + '_>> {
        Box::pin(async move {
            let admitted = {
                let admit = async {
                    self.shared.out_bytes.acquire(cost).await.map_err(|()| SubmitReason::Closed)?;
                    let credit = CreditGuard(&self.shared.out_bytes, cost);
                    let Err(credit) = self.write_now(frame.as_ref().expect("unadmitted frame"), credit) else {
                        return Ok(());
                    };
                    self.shared.outbox.push_frame(&self.shared, &mut frame, credit, || self.stamp()).await
                };
                match deadline {
                    Some(deadline) => timeout_at(deadline, admit).await.unwrap_or(Err(SubmitReason::Deadline)),
                    None => admit.await,
                }
            };
            if let Err(reason) = admitted {
                self.shared.counters.rejected[reason as usize].fetch_add(1, Relaxed);
                return Err(SubmitError { reason, frame: frame.expect("unadmitted frame") });
            }
            Ok(())
        })
    }

    /// Writes the frame on the caller's thread when the socket is idle and nothing is queued ahead of it, which saves
    /// waking the writer task. What the stream does not take at once is left to that task. Hands the credit back when
    /// the frame has to go through the outbox.
    fn write_now<'a>(&self, frame: &Frame, credit: CreditGuard<'a>) -> Result<(), CreditGuard<'a>> {
        let s = &self.shared;
        if frame.wire_len() > WRITE_NOW_MAX {
            return Err(credit);
        }
        // A socket that refused the last write is left to the writer task. Credit taken here and not written is
        // returned when that task ends.
        let Some(mut w) = s.queued.write_now(
            || s.writer.try_lock().ok(),
            |w| w.out.is_empty() && w.io.is_some() && w.written.elapsed() >= WRITE_NOW_IDLE,
        ) else {
            return Err(credit);
        };
        let c = &s.counters;
        let cost = credit.disarm();
        if let Err(e) = w.encode(frame, cost, self.stamp(), c) {
            s.close(e);
            return Ok(());
        }
        let started = sampled(s.sample_every, c.tx_batches.load(Relaxed)).then(Instant::now);
        match w.push() {
            Poll::Ready(Ok(())) => w.written(c, &s.out_bytes, started),
            Poll::Ready(Err(e)) => s.close(e.into()),
            Poll::Pending => s.outbox.mark_unfinished(s),
        }
        Ok(())
    }

    /// Resolves once everything admitted before it has been written to the stream.
    pub async fn flush(&self) -> Result<(), Error> {
        let (tx, rx) = oneshot::channel();
        if self.shared.outbox.push_flush(&self.shared, tx).is_err() || rx.await.is_err() {
            return Err(self.closed().await);
        }
        Ok(())
    }

    /// Stops admission, flushes what was admitted until `deadline`, then closes.
    pub async fn shutdown(&self, deadline: Instant) -> Result<(), Error> {
        self.shared.accepting.store(false, Relaxed);
        let flushed = within(deadline, Timeout::Shutdown, self.flush()).await;
        self.close();
        flushed
    }

    pub fn close(&self) {
        self.shared.close(Error::Closed);
    }

    pub fn is_active(&self) -> bool {
        !self.shared.close.is_closed()
    }

    /// The shortest of the last four keepalive round trips; zero until the first pong. A pong held up behind a paused
    /// peer or a backlog lengthens a sample, not the shortest of four, which still follows a way that grows within
    /// four keepalives.
    pub fn min_rtt(&self) -> Duration {
        Duration::from_nanos(self.shared.counters.min_rtt_ns.load(Relaxed))
    }

    pub async fn closed(&self) -> Error {
        self.shared.close.reason().await
    }

    pub fn stats(&self) -> SessionStats {
        let (s, c) = (&self.shared, &self.shared.counters);
        let remaining = s.peer.auth.remaining();
        let cert_expires_in_secs = remaining.map(|d| d.as_secs());
        let cert_expiring_soon = remaining.zip(s.cert_expiry_warning).is_some_and(|(rem, warn)| rem <= warn);
        SessionStats {
            tx_frames: c.tx_frames.load(Relaxed),
            tx_wire_bytes: c.tx_wire_bytes.load(Relaxed),
            tx_payload_bytes: c.tx_payload_bytes.load(Relaxed),
            tx_compressed_frames: c.tx_compressed_frames.load(Relaxed),
            tx_batches: c.tx_batches.load(Relaxed),
            tx_rejected: std::array::from_fn(|i| c.rejected[i].load(Relaxed)),
            rx_frames: c.rx_frames.load(Relaxed),
            rx_wire_bytes: c.rx_wire_bytes.load(Relaxed),
            rx_payload_bytes: c.rx_payload_bytes.load(Relaxed),
            rx_compressed_frames: c.rx_compressed_frames.load(Relaxed),
            pings: c.pings.load(Relaxed),
            pongs: c.pongs.load(Relaxed),
            rtt_ns: c.rtt_ns.load(Relaxed),
            outbound_queued_frames: s.outbox.queued_len.load(Relaxed),
            outbound_reserved_bytes: s.out_bytes.reserved(),
            inbound_queued_frames: s.inbox.queued_len.load(Relaxed),
            inbound_reserved_bytes: s.in_bytes.reserved(),
            age: s.opened.elapsed(),
            paced: Duration::from_nanos(c.paced_ns.load(Relaxed)),
            closed: s.close.label(),
            tcp: s.tcp.lock().unwrap_or_else(|e| e.into_inner()).sample(),
            cert_expires_in_secs,
            cert_expiring_soon,
            timings: match &c.timings {
                Some(t) => SessionTimings {
                    sample_every: s.sample_every,
                    queue: t.queue.snapshot(),
                    encode: t.encode.snapshot(),
                    write: t.write.snapshot(),
                    decode: t.decode.snapshot(),
                    rtt: t.rtt.snapshot(),
                },
                None => SessionTimings { sample_every: s.sample_every, ..SessionTimings::default() },
            },
        }
    }
}

/// Single consumer. Dropping it closes the session in both directions.
pub struct Receiver {
    sender: Sender,
    local: VecDeque<(Frame, u32)>,
    popped: usize,
}

impl Receiver {
    #[inline]
    fn account_pop(&mut self) {
        let inbox = &self.sender.shared.inbox;
        self.popped += 1;
        if self.local.is_empty() || self.popped >= 64 || inbox.max_frames <= 64 || inbox.sender_waiting.load(Relaxed) {
            inbox.on_pop_batch(std::mem::take(&mut self.popped));
        }
    }

    async fn refill_local(&mut self) -> Result<(), Error> {
        if self.popped > 0 {
            self.sender.shared.inbox.on_pop_batch(std::mem::take(&mut self.popped));
        }
        let inbox = &self.sender.shared.inbox;
        loop {
            let closed = {
                let mut st = inbox.state.lock().unwrap_or_else(|e| e.into_inner());
                if !st.queue.is_empty() {
                    std::mem::swap(&mut self.local, &mut st.queue);
                    return Ok(());
                }
                st.sender_closed
            };
            if closed {
                return Err(self.sender.closed().await);
            }
            let notified = inbox.wake_receiver.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let closed = {
                let mut st = inbox.state.lock().unwrap_or_else(|e| e.into_inner());
                if !st.queue.is_empty() {
                    std::mem::swap(&mut self.local, &mut st.queue);
                    return Ok(());
                }
                if st.sender_closed {
                    true
                } else {
                    st.receiver_waiting = true;
                    false
                }
            };
            if closed {
                return Err(self.sender.closed().await);
            }
            notified.await;
        }
    }

    /// Yields frames in wire order, then the terminal reason once drained.
    pub async fn recv(&mut self) -> Result<Received, Error> {
        if let Some((frame, cost)) = self.local.pop_front() {
            self.account_pop();
            return Ok(Received { frame, _credit: InboundCredit(self.sender.shared.clone(), cost) });
        }
        self.refill_local().await?;
        let (frame, cost) = self.local.pop_front().expect("refilled non-empty local queue");
        self.account_pop();
        Ok(Received { frame, _credit: InboundCredit(self.sender.shared.clone(), cost) })
    }

    /// Yields up to `max` frames in wire order into `dst`, releasing their inbound byte credit in one batch.
    /// Avoids per-frame `Arc` reference-count traffic when the caller processes frames immediately.
    pub async fn recv_batch(&mut self, dst: &mut Vec<Frame>, max: usize) -> Result<usize, Error> {
        let max = max.max(1);
        if self.local.is_empty() {
            self.refill_local().await?;
        }
        let take = self.local.len().min(max);
        dst.reserve(take);
        let mut credit = 0usize;
        for _ in 0..take {
            let (frame, cost) = self.local.pop_front().expect("bounded by local.len()");
            credit += cost as usize;
            dst.push(frame);
        }
        self.sender.shared.in_bytes.release(credit);
        self.popped += take;
        let inbox = &self.sender.shared.inbox;
        if self.local.is_empty() || self.popped >= 64 || inbox.max_frames <= 64 || inbox.sender_waiting.load(Relaxed) {
            inbox.on_pop_batch(std::mem::take(&mut self.popped));
        }
        Ok(take)
    }
}

impl Drop for Receiver {
    fn drop(&mut self) {
        let mut credit = 0usize;
        for (_, cost) in self.local.drain(..) {
            credit += cost as usize;
        }
        self.sender.shared.in_bytes.release(credit);
        self.sender.shared.inbox.close_receiver(&self.sender.shared.in_bytes);
        self.sender.close();
    }
}

/// Runs the handshake over an arbitrary plaintext stream. Requires `allow_plaintext`.
pub async fn establish<S>(stream: S, role: Role, cfg: &Config) -> Result<Session, Error>
where
    S: crate::Io,
{
    cfg.validate(false)?;
    let link = Link { role, secure: false, certificates: Vec::new(), remote: None, fd: None };
    let established = establish_with(stream, link, None, cfg, shared_halves);
    within(Instant::now() + cfg.handshake_timeout, Timeout::Handshake, established).await
}

pub(crate) enum ReadHalf {
    Tcp(OwnedReadHalf),
    Boxed(Box<dyn AsyncRead + Send + Unpin>),
}

impl AsyncRead for ReadHalf {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        match &mut *self {
            ReadHalf::Tcp(tcp) => Pin::new(tcp).poll_read(cx, buf),
            ReadHalf::Boxed(io) => Pin::new(io).poll_read(cx, buf),
        }
    }
}

pub(crate) enum WriteHalf {
    Tcp(OwnedWriteHalf),
    Boxed(Box<dyn AsyncWrite + Send + Unpin>),
}

pub(crate) type Halves = (ReadHalf, WriteHalf);

/// `io::split` puts one lock around both halves, taken on every read and write; TCP's own halves need none.
pub(crate) fn tcp_halves(stream: TcpStream) -> Halves {
    let (reader, writer) = stream.into_split();
    (ReadHalf::Tcp(reader), WriteHalf::Tcp(writer))
}

/// For a stream whose halves drive one state, such as a TLS session.
pub(crate) fn shared_halves<S: crate::Io>(stream: S) -> Halves {
    let (reader, writer) = tokio::io::split(stream);
    (ReadHalf::Boxed(Box::new(reader)), WriteHalf::Boxed(Box::new(writer)))
}

pub(crate) async fn establish_with<S>(
    mut stream: S,
    link: Link,
    connection: Option<OwnedSemaphorePermit>,
    cfg: &Config,
    split: fn(S) -> Halves,
) -> Result<Session, Error>
where
    S: crate::Io,
{
    let (hello, version, lane, auth) = handshake::run(&mut stream, &link, cfg).await?;
    let lc = cfg.lanes.get(lane);
    let limits = &lc.limits;
    if let (Some(fd), Some(bytes)) = (link.fd, lc.notsent_lowat) {
        // A tuning, not a condition of the session: both ends have finished the handshake, and a kernel that refuses
        // the option still carries it. `TcpHealth::notsent_lowat` shows what took.
        drop(crate::tcp::set_notsent_lowat(fd, bytes));
    }
    let congestion_refused = match (link.fd, &lc.congestion) {
        (Some(fd), Some(name)) => crate::tcp::set_congestion(fd, name).is_err().then(|| name.clone()),
        _ => None,
    };
    let peer = Peer {
        identity: hello.identity,
        remote: link.remote,
        secure: link.secure,
        auth,
        compression: if hello.accept.contains(lc.compression) { lc.compression } else { Compression::None },
        max_frame: limits.max_frame.min(hello.max_frame),
        version,
        lane,
        congestion_refused,
    };
    let encoder = Encoder::new(
        peer.compression,
        cfg.zstd_level,
        cfg.compression_threshold,
        cfg.compression_min_savings,
        peer.max_frame,
    )?
    .on_request(hello.accept);
    let decoder = Decoder::new(cfg.accept, limits.max_frame);
    let pace = lc.max_bytes_per_sec.map(|per_sec| Pace::new(per_sec, limits.write_batch_bytes));

    let (reader, writer) = split(stream);
    let paced = pace.is_some();
    let shared = Arc::new(Shared {
        peer,
        write_batch_frames: limits.write_batch_frames.min(u32::MAX as usize) as u32,
        write_batch_bytes: limits.write_batch_bytes.min(u32::MAX as usize) as u32,
        close: CloseState::new(),
        accepting: AtomicBool::new(true),
        retimed: AtomicBool::new(false),
        out_bytes: ByteCredit::new(limits.outbound_bytes),
        in_bytes: ByteCredit::new(limits.inbound_bytes),
        outbox: Outbox::new(limits.outbound_frames, paced),
        inbox: Inbox::new(limits.inbound_frames),
        // A capped session's frames all go through its bucket, in the writer task.
        queued: Queued::new(paced),
        writer: tokio::sync::Mutex::new(Writer {
            io: Some(writer),
            encoder,
            out: Vec::new(),
            sent: 0,
            credit: 0,
            payload_bytes: 0,
            frames: 0,
            compressed: 0,
            written: Instant::now(),
        }),
        counters: Counters::new(cfg.timing_sample_every),
        tcp: Mutex::new(TcpCache { fd: link.fd, cached: None }),
        sample_every: cfg.timing_sample_every,
        write_timeout: cfg.write_timeout,
        enforce_cert_expiry: cfg.enforce_cert_expiry,
        cert_expiry_warning: cfg.cert_expiry_warning,
        handle: Handle::current(),
        timings: Mutex::new({
            let t = LinkTimings::of(cfg);
            (t.keepalive, t.idle)
        }),
        opened: Instant::now(),
        _connection: connection,
    });

    struct ReaderExit {
        shared: Arc<Shared>,
        done: bool,
    }
    impl Drop for ReaderExit {
        fn drop(&mut self) {
            if self.done {
                return;
            }
            self.shared.close(Error::Closed);
            self.shared.inbox.close_sender();
            if self.shared.outbox.close_ctl_or_claim_cleanup() {
                let s = self.shared.clone();
                self.shared.handle.spawn(async move { cleanup_writer(&s).await });
            }
        }
    }

    let reading = shared.clone();
    tokio::spawn(async move {
        // Only once the reader's reason is recorded: a writer that saw `ctl` close first would end the session as
        // `Closed`, calling a silent peer one that hung up. A reader that panics still closes it and ends the writer.
        let mut exit = ReaderExit { shared: reading.clone(), done: false };
        let reason = read_loop(reader, decoder, &reading).await;
        reading.close(reason);
        exit.done = true;
        reading.inbox.close_sender();
        if reading.outbox.close_ctl_or_claim_cleanup() {
            Box::pin(cleanup_writer(&reading)).await;
        }
    });
    if paced {
        spawn_writer(shared.clone(), pace);
    }

    let sender = Sender { shared };
    Ok(Session { receiver: Receiver { sender: sender.clone(), local: VecDeque::new(), popped: 0 }, sender })
}

fn spawn_writer(shared: Arc<Shared>, pace: Option<Pace>) {
    let handle = shared.handle.clone();
    handle.spawn(async move {
        let write_timeout = shared.write_timeout;
        let write = write_loop(shared.clone(), write_timeout, pace);
        until_closed(shared.clone(), write).await;
        cleanup_writer(&shared).await;
    });
}

async fn cleanup_writer(shared: &Shared) {
    // The socket closes once both halves are gone (a TCP write half sends its FIN here), and a submit must not
    // find this one.
    let mut w = shared.writer.lock().await;
    w.io = None;
    w.discard(&shared.out_bytes);
    drop(w);
    // Drain anything still queued so every admitted frame returns its credit and every flush resolves.
    shared.outbox.close_and_drain(&shared.out_bytes);
}

async fn until_closed(shared: Arc<Shared>, run: impl Future<Output = Error>) {
    tokio::select! {
        () = shared.close.wait() => {}
        reason = run => shared.close(reason),
    }
}

fn send_ctl(shared: &Arc<Shared>, item: Ctl) {
    if let Ok(mut guard) = shared.writer.try_lock()
        && guard.out.is_empty()
        && guard.io.is_some()
    {
        let w = &mut *guard;
        let c = &shared.counters;
        let control = if item.pong { Control::Pong } else { Control::Ping };
        let started = sampled(shared.sample_every, c.tx_batches.load(Relaxed)).then(Instant::now);
        if let Some(WriteHalf::Tcp(tcp)) = w.io.as_mut() {
            let hdr = w.encoder.control_bytes(control, item.id);
            match tcp.try_write(&hdr) {
                Ok(HEADER_LEN) => {
                    if let (Some(at), Some(t)) = (started, &c.timings) {
                        t.write.record(at.elapsed());
                    }
                    c.tx_wire_bytes.fetch_add(HEADER_LEN as u64, Relaxed);
                    c.tx_batches.fetch_add(1, Relaxed);
                    w.written = Instant::now();
                }
                Ok(0) => shared.close(std::io::Error::from(std::io::ErrorKind::WriteZero).into()),
                Ok(n) => {
                    w.out.extend_from_slice(&hdr);
                    w.sent = n;
                    shared.outbox.mark_unfinished(shared);
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    w.out.extend_from_slice(&hdr);
                    shared.outbox.mark_unfinished(shared);
                }
                Err(e) => shared.close(e.into()),
            }
            return;
        }
        w.encoder.control(control, item.id, &mut w.out);
        match w.push() {
            Poll::Ready(Ok(())) => w.written(c, &shared.out_bytes, started),
            Poll::Ready(Err(e)) => shared.close(e.into()),
            Poll::Pending => shared.outbox.mark_unfinished(shared),
        }
        return;
    }
    shared.outbox.try_send_ctl(shared, item);
}

enum ReadEvent {
    Closed,
    Retimed,
    Tick,
    Read(std::io::Result<usize>),
}

async fn next_read_event_tcp<'a>(
    tcp: &mut OwnedReadHalf,
    buf: &mut BytesMut,
    cap: usize,
    tick: &mut tokio::time::Interval,
    mut notified: Pin<&mut tokio::sync::futures::Notified<'a>>,
    shared: &'a Shared,
    check_tick_first: bool,
) -> ReadEvent {
    std::future::poll_fn(|cx| {
        if shared.close.is_closed() {
            return Poll::Ready(ReadEvent::Closed);
        }
        if shared.retimed.load(Relaxed) && shared.retimed.swap(false, Ordering::AcqRel) {
            return Poll::Ready(ReadEvent::Retimed);
        }
        if check_tick_first && tick.poll_tick(cx).is_ready() {
            return Poll::Ready(ReadEvent::Tick);
        }
        if buf.capacity() > 0 {
            if buf.capacity() - buf.len() < cap {
                buf.reserve(cap);
            }
            match tcp.try_read_buf(buf) {
                Ok(n) => return Poll::Ready(ReadEvent::Read(Ok(n))),
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
                Err(e) => return Poll::Ready(ReadEvent::Read(Err(e))),
            }
        }
        if !check_tick_first && tick.poll_tick(cx).is_ready() {
            return Poll::Ready(ReadEvent::Tick);
        }
        loop {
            match tcp.as_ref().poll_read_ready(cx) {
                Poll::Ready(Ok(())) => {
                    let was_empty = buf.capacity() == 0;
                    if was_empty || buf.capacity() - buf.len() < cap {
                        buf.reserve(cap);
                    }
                    match tcp.try_read_buf(buf) {
                        Ok(n) => return Poll::Ready(ReadEvent::Read(Ok(n))),
                        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                            if was_empty {
                                *buf = BytesMut::new();
                            }
                        }
                        Err(e) => return Poll::Ready(ReadEvent::Read(Err(e))),
                    }
                }
                Poll::Ready(Err(e)) => return Poll::Ready(ReadEvent::Read(Err(e))),
                Poll::Pending => break,
            }
        }
        // Only poll `notified` when parking; recheck close/retimed flags with SeqCst after registration (Dekker).
        while notified.as_mut().poll(cx).is_ready() {
            if shared.close.closed.load(Ordering::SeqCst) {
                return Poll::Ready(ReadEvent::Closed);
            }
            if shared.retimed.load(Ordering::SeqCst) && shared.retimed.swap(false, Ordering::SeqCst) {
                return Poll::Ready(ReadEvent::Retimed);
            }
            notified.set(shared.close.notify.notified());
        }
        if shared.close.closed.load(Ordering::SeqCst) {
            return Poll::Ready(ReadEvent::Closed);
        }
        if shared.retimed.load(Ordering::SeqCst) && shared.retimed.swap(false, Ordering::SeqCst) {
            return Poll::Ready(ReadEvent::Retimed);
        }
        Poll::Pending
    })
    .await
}

#[cold]
fn next_read_event_boxed<'a>(
    io: &'a mut Box<dyn AsyncRead + Send + Unpin>,
    buf: &'a mut BytesMut,
    cap: usize,
    tick: &'a mut tokio::time::Interval,
    shared: &'a Shared,
) -> Pin<Box<dyn Future<Output = ReadEvent> + Send + 'a>> {
    Box::pin(async move {
        if buf.capacity() - buf.len() < cap {
            buf.reserve(cap);
        }
        loop {
            if shared.close.is_closed() {
                return ReadEvent::Closed;
            }
            if shared.retimed.swap(false, Ordering::AcqRel) {
                return ReadEvent::Retimed;
            }
            let notified = shared.close.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if shared.close.is_closed() {
                return ReadEvent::Closed;
            }
            if shared.retimed.swap(false, Ordering::AcqRel) {
                return ReadEvent::Retimed;
            }
            tokio::select! {
                () = notified => {}
                _ = tick.tick() => return ReadEvent::Tick,
                res = io.read_buf(buf) => return ReadEvent::Read(res),
            }
        }
    })
}

struct LiveFd<'a>(&'a Shared);

impl Drop for LiveFd<'_> {
    fn drop(&mut self) {
        self.0.tcp.lock().unwrap_or_else(|e| e.into_inner()).fd = None;
    }
}

enum DecodeStep {
    Drained { saw_data: bool },
    FlushBatch,
    NeedCredit(Box<(Frame, usize)>),
}

struct ReadState {
    decoder: Decoder,
    buf: BytesMut,
    read_cap: usize,
    sparse: bool,
    ping: Option<(u64, Instant)>,
    ping_id: u64,
    recent: [u64; RECENT_RTTS],
    pongs: usize,
    decodes: u64,
}

impl ReadState {
    fn drain(
        &mut self,
        pending: &mut VecDeque<(Frame, u32)>,
        batch_cap: usize,
        shared: &Arc<Shared>,
    ) -> Result<DecodeStep, Error> {
        let c = &shared.counters;
        let mut saw_data = false;
        let mut rx_frames = 0u64;
        let mut rx_payload_bytes = 0u64;
        let mut rx_compressed = 0u64;
        let mut batch_cost = 0usize;
        let mut avail = shared.in_bytes.available_fast();
        let flush_counters = |rx_f: &mut u64, rx_b: &mut u64, rx_c: &mut u64| {
            if *rx_f > 0 {
                c.rx_frames.fetch_add(*rx_f, Relaxed);
                c.rx_payload_bytes.fetch_add(*rx_b, Relaxed);
                c.rx_compressed_frames.fetch_add(*rx_c, Relaxed);
                (*rx_f, *rx_b, *rx_c) = (0, 0, 0);
            }
        };
        let commit_credit =
            |pending: &mut VecDeque<(Frame, u32)>, cost: &mut usize, start_len: usize| -> Result<bool, Error> {
                let need = std::mem::take(cost);
                if need == 0 {
                    return Ok(true);
                }
                match shared.in_bytes.try_acquire(need) {
                    Ok(true) => Ok(true),
                    Ok(false) => {
                        // Roll back only frames added during this drain call; caller will retry cleanly.
                        pending.truncate(start_len);
                        Ok(false)
                    }
                    Err(()) => {
                        pending.truncate(start_len);
                        Err(Error::Closed)
                    }
                }
            };
        let start_len = pending.len();
        loop {
            let started = sampled(shared.sample_every, self.decodes).then(Instant::now);
            let (header, payload) = match self.decoder.decode_with_sparse(&mut self.buf, self.sparse) {
                Ok(Some(frame)) => frame,
                Ok(None) => {
                    if !commit_credit(pending, &mut batch_cost, start_len)? {
                        return Err(Error::Closed);
                    }
                    flush_counters(&mut rx_frames, &mut rx_payload_bytes, &mut rx_compressed);
                    return Ok(DecodeStep::Drained { saw_data });
                }
                Err(e) => {
                    let _ = commit_credit(pending, &mut batch_cost, start_len);
                    flush_counters(&mut rx_frames, &mut rx_payload_bytes, &mut rx_compressed);
                    return Err(e.into());
                }
            };
            if header.control == Control::Data {
                self.decodes += 1;
                if let (Some(at), Some(t)) = (started, &c.timings) {
                    t.decode.record(at.elapsed());
                }
            }
            match header.control {
                Control::Ping => send_ctl(shared, Ctl { id: header.id, pong: true }),
                Control::Pong => {
                    c.pongs.fetch_add(1, Relaxed);
                    if let Some((_, sent)) = self.ping.take_if(|(id, _)| *id == header.id) {
                        let rtt = sent.elapsed();
                        let ns = rtt.as_nanos() as u64;
                        c.rtt_ns.store(ns, Relaxed);
                        self.recent[self.pongs % RECENT_RTTS] = ns;
                        self.pongs += 1;
                        let count = self.pongs.min(RECENT_RTTS);
                        c.min_rtt_ns.store(self.recent[..count].iter().fold(ns, |m, &n| m.min(n)), Relaxed);
                        if let Some(t) = &c.timings {
                            t.rtt.record(rtt);
                        }
                    }
                }
                Control::Data => {
                    saw_data = true;
                    let cost = payload.len().max(1);
                    let compressed = (header.codec != Compression::None) as u64;
                    let frame = Frame {
                        kind: header.kind,
                        schema: header.schema,
                        protocol: header.protocol,
                        id: header.id,
                        payload,
                        ..Frame::default()
                    };
                    if batch_cost.saturating_add(cost) <= avail {
                        batch_cost += cost;
                        rx_frames += 1;
                        rx_payload_bytes += frame.payload.len() as u64;
                        rx_compressed += compressed;
                        pending.push_back((frame, cost as u32));
                        if pending.len() >= batch_cap {
                            if !commit_credit(pending, &mut batch_cost, start_len)? {
                                return Err(Error::Closed);
                            }
                            flush_counters(&mut rx_frames, &mut rx_payload_bytes, &mut rx_compressed);
                            return Ok(DecodeStep::FlushBatch);
                        }
                    } else {
                        // Commit credit for frames already decoded in this pass, then try exact credit for this frame.
                        if batch_cost > 0 && !commit_credit(pending, &mut batch_cost, start_len)? {
                            return Err(Error::Closed);
                        }
                        match shared.in_bytes.try_acquire(cost) {
                            Ok(true) => {
                                avail = shared.in_bytes.available_fast();
                                rx_frames += 1;
                                rx_payload_bytes += frame.payload.len() as u64;
                                rx_compressed += compressed;
                                pending.push_back((frame, cost as u32));
                                if pending.len() >= batch_cap {
                                    flush_counters(&mut rx_frames, &mut rx_payload_bytes, &mut rx_compressed);
                                    return Ok(DecodeStep::FlushBatch);
                                }
                            }
                            Ok(false) => {
                                // Deliver already-decoded frames before waiting so the consumer can free credit.
                                flush_counters(&mut rx_frames, &mut rx_payload_bytes, &mut rx_compressed);
                                c.rx_frames.fetch_add(1, Relaxed);
                                c.rx_payload_bytes.fetch_add(frame.payload.len() as u64, Relaxed);
                                c.rx_compressed_frames.fetch_add(compressed, Relaxed);
                                return Ok(DecodeStep::NeedCredit(Box::new((frame, cost))));
                            }
                            Err(()) => {
                                flush_counters(&mut rx_frames, &mut rx_payload_bytes, &mut rx_compressed);
                                return Err(Error::Closed);
                            }
                        }
                    }
                }
            }
        }
    }
}

struct PendingInGuard<'a> {
    items: VecDeque<(Frame, u32)>,
    in_bytes: &'a ByteCredit,
}

impl Drop for PendingInGuard<'_> {
    fn drop(&mut self) {
        let mut credit = 0usize;
        for (_, cost) in self.items.drain(..) {
            credit += cost as usize;
        }
        self.in_bytes.release(credit);
    }
}

async fn read_loop(mut io: ReadHalf, decoder: Decoder, shared: &Arc<Shared>) -> Error {
    // Dropped in reverse declaration order: `_fd` clears `tcp_fd` under lock before `io` drops and closes the fd.
    let _fd = LiveFd(shared);
    let mut rs = ReadState {
        decoder,
        buf: BytesMut::new(),
        read_cap: READ_INIT,
        sparse: true,
        ping: None,
        ping_id: 0,
        recent: [0u64; RECENT_RTTS],
        pongs: 0,
        decodes: 0,
    };
    let mut pending = PendingInGuard { items: VecDeque::new(), in_bytes: &shared.in_bytes };
    let batch_cap = shared.inbox.max_frames.min(256);
    let (mut keepalive, mut idle) = *shared.timings.lock().unwrap_or_else(|e| e.into_inner());
    // The first tick is at once: a ping as the session comes up measures its round trip one round trip in.
    let mut tick = tokio::time::interval(keepalive);
    tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut heard = Instant::now();
    // Kept across loop iterations so `close.notify` registers once per session instead of locking on every read.
    let close_notified = shared.close.notify.notified();
    tokio::pin!(close_notified);
    let mut reads = 0u32;
    loop {
        let mut saw_data = false;
        loop {
            match rs.drain(&mut pending.items, batch_cap, shared) {
                Ok(DecodeStep::Drained { saw_data: d }) => {
                    saw_data |= d;
                    break;
                }
                Ok(DecodeStep::FlushBatch) => {
                    saw_data = true;
                    match shared.inbox.try_push_batch(&mut pending.items) {
                        Ok(true) => {}
                        Ok(false) => {
                            if let Err(e) = shared.inbox.push_batch_slow(&mut pending.items, &shared.close).await {
                                return e;
                            }
                        }
                        Err(e) => return e,
                    }
                    // A slow consumer is not a silent peer.
                    heard = Instant::now();
                }
                Ok(DecodeStep::NeedCredit(blocked)) => {
                    saw_data = true;
                    if !pending.items.is_empty() {
                        match shared.inbox.try_push_batch(&mut pending.items) {
                            Ok(true) => {}
                            Ok(false) => {
                                if let Err(e) = shared.inbox.push_batch_slow(&mut pending.items, &shared.close).await {
                                    return e;
                                }
                            }
                            Err(e) => return e,
                        }
                    }
                    let (frame, cost) = *blocked;
                    if shared.in_bytes.acquire_slow(cost).await.is_err() {
                        return Error::Closed;
                    }
                    pending.items.push_back((frame, cost as u32));
                    match shared.inbox.try_push_batch(&mut pending.items) {
                        Ok(true) => {}
                        Ok(false) => {
                            if let Err(e) = shared.inbox.push_batch_slow(&mut pending.items, &shared.close).await {
                                return e;
                            }
                        }
                        Err(e) => return e,
                    }
                    heard = Instant::now();
                }
                Err(e) => return e,
            }
        }
        if !pending.items.is_empty() {
            match shared.inbox.try_push_batch(&mut pending.items) {
                Ok(true) => {}
                Ok(false) => {
                    if let Err(e) = shared.inbox.push_batch_slow(&mut pending.items, &shared.close).await {
                        return e;
                    }
                }
                Err(e) => return e,
            }
            heard = Instant::now();
        }
        if rs.buf.is_empty() && !saw_data && matches!(io, ReadHalf::Tcp(_)) {
            rs.buf = BytesMut::new();
            rs.read_cap = READ_INIT;
        }
        let check_tick_first = (reads & 63) == 0;
        let event = match &mut io {
            ReadHalf::Tcp(tcp) => {
                next_read_event_tcp(
                    tcp,
                    &mut rs.buf,
                    rs.read_cap,
                    &mut tick,
                    close_notified.as_mut(),
                    shared,
                    check_tick_first,
                )
                .await
            }
            ReadHalf::Boxed(io) => next_read_event_boxed(io, &mut rs.buf, rs.read_cap, &mut tick, shared).await,
        };
        reads = reads.wrapping_add(1);
        match event {
            ReadEvent::Closed => return Error::Closed,
            // New timings tick at once, not a whole keepalive of the old ones later.
            ReadEvent::Retimed => tick.reset_immediately(),
            ReadEvent::Read(Ok(0)) if rs.buf.is_empty() => return Error::PeerClosed,
            ReadEvent::Read(Ok(0)) => return std::io::Error::from(std::io::ErrorKind::UnexpectedEof).into(),
            ReadEvent::Read(Ok(n)) => {
                shared.counters.rx_wire_bytes.fetch_add(n as u64, Relaxed);
                if n >= rs.read_cap && rs.read_cap < READ_CHUNK {
                    rs.read_cap = (rs.read_cap * 8).min(READ_CHUNK);
                }
                rs.sparse = rs.buf.capacity() > 512 && rs.buf.len() < (32 << 10);
                heard = Instant::now();
            }
            ReadEvent::Read(Err(e)) => return e.into(),
            ReadEvent::Tick => {
                if rs.buf.is_empty() && matches!(io, ReadHalf::Tcp(_)) {
                    rs.buf = BytesMut::new();
                    rs.read_cap = READ_INIT;
                }
                let (new_keepalive, new_idle) = *shared.timings.lock().unwrap_or_else(|e| e.into_inner());
                let retimed = (new_keepalive, new_idle) != (keepalive, idle);
                if new_keepalive != keepalive {
                    tick = tokio::time::interval_at(Instant::now() + new_keepalive, new_keepalive);
                    tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
                }
                (keepalive, idle) = (new_keepalive, new_idle);
                // The gap so far followed the old keepalive: silence is judged on the new one from the next tick.
                if !retimed && heard.elapsed() >= idle {
                    return Error::Timeout(Timeout::Idle);
                }
                if shared.enforce_cert_expiry && shared.peer.auth.is_expired() {
                    return Error::CertExpired;
                }
                rs.ping_id += 1;
                rs.ping = Some((rs.ping_id, Instant::now()));
                shared.counters.pings.fetch_add(1, Relaxed);
                send_ctl(shared, Ctl { id: rs.ping_id, pong: false });
            }
        }
    }
}

/// `LaneConfig::max_bytes_per_sec`: a bucket filled at the rate, as deep as one write batch. The writer takes frames
/// while it holds bytes, so the last frame of a batch may overdraw it; the next frame waits until that is paid back.
/// Over any span the frames written come to at most the rate times the span, the depth and one frame.
struct Pace {
    per_sec: f64,
    depth: f64,
    tokens: f64,
    at: Instant,
}

impl Pace {
    fn new(per_sec: u64, depth: usize) -> Self {
        Self { per_sec: per_sec as f64, depth: depth as f64, tokens: depth as f64, at: Instant::now() }
    }

    fn fill(&mut self, now: Instant) {
        self.tokens = (self.tokens + self.per_sec * (now - self.at).as_secs_f64()).min(self.depth);
        self.at = now;
    }

    /// When the bucket next holds a byte, if it holds none now.
    fn until(&mut self, now: Instant) -> Option<Instant> {
        self.fill(now);
        (self.tokens < 1.0).then(|| now + Duration::from_secs_f64((1.0 - self.tokens) / self.per_sec))
    }
}

/// Ensures any dequeued frames still in `items` return their outbound credit if `write_loop` is cancelled.
struct BatchGuard<'a> {
    items: VecDeque<Command>,
    out_bytes: &'a ByteCredit,
}

impl Drop for BatchGuard<'_> {
    fn drop(&mut self) {
        let mut credit = 0usize;
        for cmd in self.items.drain(..) {
            if let Command::Frame(_, cost, _) = cmd {
                credit += cost as usize;
            }
        }
        self.out_bytes.release(credit);
    }
}

#[cold]
fn sleep_until_boxed(at: Instant) -> Pin<Box<tokio::time::Sleep>> {
    Box::pin(tokio::time::sleep_until(at))
}

#[cold]
fn write_with_timeout<'a>(
    io: &'a mut WriteHalf,
    out: &'a [u8],
    sent: &'a mut usize,
    write_timeout: Duration,
) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>> {
    Box::pin(async move {
        match io {
            WriteHalf::Tcp(tcp) => {
                while *sent < out.len() {
                    match tcp.try_write(&out[*sent..]) {
                        Ok(0) => return Err(std::io::Error::from(std::io::ErrorKind::WriteZero).into()),
                        Ok(n) => *sent += n,
                        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                            match within(Instant::now() + write_timeout, Timeout::Write, tcp.write(&out[*sent..])).await
                            {
                                Ok(0) => return Err(std::io::Error::from(std::io::ErrorKind::WriteZero).into()),
                                Ok(n) => *sent += n,
                                Err(e) => return Err(e),
                            }
                        }
                        Err(e) => return Err(e.into()),
                    }
                }
            }
            WriteHalf::Boxed(io) => {
                while *sent < out.len() {
                    match within(Instant::now() + write_timeout, Timeout::Write, io.write(&out[*sent..])).await {
                        Ok(0) => return Err(std::io::Error::from(std::io::ErrorKind::WriteZero).into()),
                        Ok(n) => *sent += n,
                        Err(e) => return Err(e),
                    }
                }
                within(Instant::now() + write_timeout, Timeout::Write, io.flush()).await?;
            }
        }
        Ok(())
    })
}

async fn write_loop(shared: Arc<Shared>, write_timeout: Duration, mut pace: Option<Pace>) -> Error {
    let c = &shared.counters;
    let write_batch_frames = shared.write_batch_frames as usize;
    let write_batch_bytes = shared.write_batch_bytes as usize;
    let max_outbound_frames = shared.outbox.max_frames;
    let mut batch = BatchGuard { items: VecDeque::new(), out_bytes: &shared.out_bytes };
    let mut flushes = Vec::new();
    let mut ctls: [Ctl; 4] = [Ctl::default(); 4];
    let mut wake_wakers: Vec<Waker> = Vec::new();
    let mut vec_hdrs: Vec<u8> = Vec::new();
    let mut vec_frames: Vec<(usize, usize, bytes::Bytes)> = Vec::new();
    loop {
        // A capped session in debt takes no frame from the outbox until it is paid back; pings and pongs still go.
        let paced = pace.as_mut().and_then(|p| {
            let now = Instant::now();
            p.until(now).map(|at| (now, at))
        });
        if paced.is_some() || shared.outbox.queued_len.load(Relaxed) == 0 {
            loop {
                let ready = {
                    let st = shared.outbox.state.lock().unwrap_or_else(|e| e.into_inner());
                    if st.ctl_len > 0 || st.unfinished || (paced.is_none() && !st.queue.is_empty()) {
                        true
                    } else if st.ctl_closed {
                        return Error::Closed;
                    } else {
                        false
                    }
                };
                if ready {
                    break;
                }
                if let Some((since, at)) = paced {
                    let notified = shared.outbox.wake_writer.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
                    {
                        let mut st = shared.outbox.state.lock().unwrap_or_else(|e| e.into_inner());
                        if st.ctl_len > 0 || st.unfinished {
                            break;
                        }
                        if st.ctl_closed {
                            return Error::Closed;
                        }
                        st.writer_waiting = true;
                    }
                    tokio::select! {
                        biased;
                        () = notified => {}
                        () = sleep_until_boxed(at) => {}
                    }
                    // Only a wait that a frame is queued behind: paying back the last frame's debt with nothing queued
                    // holds nothing up.
                    if shared.outbox.queued_len.load(Relaxed) > 0 {
                        c.paced_ns.fetch_add(since.elapsed().as_nanos() as u64, Relaxed);
                    }
                    break;
                }
                let notified = shared.outbox.wake_writer.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                {
                    let mut st = shared.outbox.state.lock().unwrap_or_else(|e| e.into_inner());
                    if st.ctl_len > 0 || st.unfinished || !st.queue.is_empty() {
                        break;
                    }
                    if st.ctl_closed {
                        return Error::Closed;
                    }
                    st.writer_waiting = true;
                }
                notified.await;
            }
        }

        let mut guard = shared.writer.lock().await;
        let w = &mut *guard;
        // Hold the writer lock across consecutive non-empty batches (bounded for fairness) to avoid
        // repeated async mutex lock/unlock churn under sustained load.
        for _streak in 0..16usize {
            if let Some(p) = &mut pace {
                p.fill(Instant::now());
            }
            let mut dequeued = 0usize;
            let mut ctl_count = 0usize;
            let mut batch_payload_bytes = 0usize;
            let mut batch_frame_count = 0usize;
            let mut more_queued = false;

            if pace.is_none() {
                wake_wakers.clear();
                {
                    let mut st = shared.outbox.state.lock().unwrap_or_else(|e| e.into_inner());
                    while let Some(item) = st.pop_ctl() {
                        ctls[ctl_count] = item;
                        ctl_count += 1;
                    }
                    if st.unfinished {
                        st.unfinished = false;
                    }
                    if ctl_count == 0 && st.ctl_closed && w.out.is_empty() && st.queue.is_empty() {
                        return Error::Closed;
                    }
                    if w.frames == 0
                        && w.out.is_empty()
                        && st.queued_frames <= write_batch_frames
                        && st.queued_bytes <= write_batch_bytes
                    {
                        std::mem::swap(&mut batch.items, &mut st.queue);
                        batch_frame_count = st.queued_frames;
                        batch_payload_bytes = st.queued_bytes;
                        st.queued_frames = 0;
                        st.queued_bytes = 0;
                    } else {
                        let mut batch_frames = w.frames as usize;
                        let mut batch_bytes = w.out.len();
                        let mut took_any = false;
                        while !st.queue.is_empty() {
                            if took_any && (batch_frames >= write_batch_frames || batch_bytes >= write_batch_bytes) {
                                break;
                            }
                            let cmd = st.queue.pop_front().expect("checked non-empty");
                            if let Command::Frame(_, cost, _) = &cmd {
                                let cost = *cost as usize;
                                st.queued_frames -= 1;
                                st.queued_bytes -= cost;
                                batch_frames += 1;
                                batch_bytes += cost;
                                batch_frame_count += 1;
                                batch_payload_bytes += cost;
                            }
                            batch.items.push_back(cmd);
                            took_any = true;
                        }
                    }
                    shared.outbox.queued_len.store(st.queued_frames, Relaxed);
                    more_queued = !st.queue.is_empty() || st.ctl_len > 0;
                    let room = max_outbound_frames.saturating_sub(st.queued_frames);
                    if room > 0 && !st.waiters.is_empty() {
                        st.take_sender_wakers(room, &mut wake_wakers);
                    }
                }
                for waker in wake_wakers.drain(..) {
                    waker.wake();
                }

                // Zero-copy vectored TCP write path for larger uncompressed payloads (>= 1 KiB avg, >= 4 KiB total):
                // avoids copying every payload into `w.out` before the kernel copies it into the socket buffer.
                let try_vectored = ctl_count == 0
                    && w.out.is_empty()
                    && w.frames == 0
                    && batch_frame_count > 0
                    && batch_payload_bytes >= 4096
                    && batch_payload_bytes >= batch_frame_count * 1024
                    && matches!(w.io, Some(WriteHalf::Tcp(_)))
                    && batch.items.iter().all(|cmd| match cmd {
                        Command::Flush(_) => true,
                        Command::Frame(f, _, _) => matches!(w.encoder.can_vectored(f), Ok(true)),
                    });

                if try_vectored {
                    vec_hdrs.clear();
                    vec_frames.clear();
                    let mut total_wire = 0usize;
                    while let Some(cmd) = batch.items.pop_front() {
                        match cmd {
                            Command::Flush(done) => flushes.push(done),
                            Command::Frame(frame, cost, queued) => {
                                dequeued += 1;
                                let started = queued.map(|at| {
                                    let now = Instant::now();
                                    if let Some(t) = &c.timings {
                                        t.queue.record(now - at);
                                    }
                                    now
                                });
                                w.credit += cost as usize;
                                let hdr_start = vec_hdrs.len();
                                let packed = w.encoder.encode_header_only(&frame, &mut vec_hdrs);
                                let hdr_end = vec_hdrs.len();
                                w.compressed += packed as u32;
                                if let (Some(at), Some(t)) = (started, &c.timings) {
                                    t.encode.record(at.elapsed());
                                }
                                w.frames += 1;
                                w.payload_bytes += frame.decoded_len().unwrap_or(0) as u64;
                                total_wire += (hdr_end - hdr_start) + frame.payload.len();
                                vec_frames.push((hdr_start, hdr_end, frame.payload));
                            }
                        }
                    }
                    let Some(io) = w.io.as_mut() else { return Error::Closed };
                    let started = sampled(shared.sample_every, c.tx_batches.load(Relaxed)).then(Instant::now);
                    let mut iovs: Vec<IoSlice<'_>> = Vec::with_capacity(vec_frames.len() * 2);
                    for (hs, he, payload) in &vec_frames {
                        iovs.push(IoSlice::new(&vec_hdrs[*hs..*he]));
                        if !payload.is_empty() {
                            iovs.push(IoSlice::new(payload));
                        }
                    }
                    let mut idx = 0usize;
                    let mut off = 0usize;
                    let mut blocked = false;
                    if let WriteHalf::Tcp(tcp) = io {
                        while idx < iovs.len() {
                            let res = if off == 0 {
                                let end = (idx + 128).min(iovs.len());
                                tcp.try_write_vectored(&iovs[idx..end])
                            } else {
                                let mut chunk: [IoSlice<'_>; 128] = [IoSlice::new(&[]); 128];
                                let end = (idx + 128).min(iovs.len());
                                let count = end - idx;
                                chunk[0] = IoSlice::new(&iovs[idx][off..]);
                                chunk[1..count].copy_from_slice(&iovs[idx + 1..end]);
                                tcp.try_write_vectored(&chunk[..count])
                            };
                            match res {
                                Ok(0) => return std::io::Error::from(std::io::ErrorKind::WriteZero).into(),
                                Ok(mut n) => {
                                    while n > 0 && idx < iovs.len() {
                                        let rem = iovs[idx].len() - off;
                                        if n >= rem {
                                            n -= rem;
                                            idx += 1;
                                            off = 0;
                                        } else {
                                            off += n;
                                            n = 0;
                                        }
                                    }
                                }
                                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                                    blocked = true;
                                    break;
                                }
                                Err(e) => return e.into(),
                            }
                        }
                    }
                    if blocked {
                        // Copy only the unwritten tail into `w.out` and finish with the standard timeout path.
                        w.out.clear();
                        w.sent = 0;
                        let mut tail = 0usize;
                        for (k, slice) in iovs[idx..].iter().enumerate() {
                            tail += if k == 0 { slice.len() - off } else { slice.len() };
                        }
                        w.out.reserve(tail);
                        for (k, slice) in iovs[idx..].iter().enumerate() {
                            let bytes = if k == 0 { &slice[off..] } else { &slice[..] };
                            w.out.extend_from_slice(bytes);
                        }
                        drop(iovs);
                        vec_frames.clear();
                        if let Err(e) = write_with_timeout(io, &w.out, &mut w.sent, write_timeout).await {
                            return e;
                        }
                        if let (Some(at), Some(t)) = (started, &c.timings) {
                            t.write.record(at.elapsed());
                        }
                        c.tx_frames.fetch_add(std::mem::take(&mut w.frames) as u64, Relaxed);
                        c.tx_payload_bytes.fetch_add(std::mem::take(&mut w.payload_bytes), Relaxed);
                        c.tx_compressed_frames.fetch_add(std::mem::take(&mut w.compressed) as u64, Relaxed);
                        c.tx_wire_bytes.fetch_add(total_wire as u64, Relaxed);
                        c.tx_batches.fetch_add(1, Relaxed);
                        w.discard(&shared.out_bytes);
                        w.written = Instant::now();
                    } else {
                        drop(iovs);
                        vec_frames.clear();
                        if let (Some(at), Some(t)) = (started, &c.timings) {
                            t.write.record(at.elapsed());
                        }
                        c.tx_frames.fetch_add(std::mem::take(&mut w.frames) as u64, Relaxed);
                        c.tx_payload_bytes.fetch_add(std::mem::take(&mut w.payload_bytes), Relaxed);
                        c.tx_compressed_frames.fetch_add(std::mem::take(&mut w.compressed) as u64, Relaxed);
                        c.tx_wire_bytes.fetch_add(total_wire as u64, Relaxed);
                        c.tx_batches.fetch_add(1, Relaxed);
                        w.discard(&shared.out_bytes);
                        w.written = Instant::now();
                    }
                    shared.queued.written(dequeued);
                    for done in flushes.drain(..) {
                        let _ = done.send(());
                    }
                    if !more_queued {
                        break;
                    }
                    continue;
                }

                for item in ctls.iter().take(ctl_count) {
                    let control = if item.pong { Control::Pong } else { Control::Ping };
                    w.encoder.control(control, item.id, &mut w.out);
                }
                while let Some(cmd) = batch.items.pop_front() {
                    match cmd {
                        Command::Flush(done) => flushes.push(done),
                        Command::Frame(frame, cost, queued) => {
                            dequeued += 1;
                            if let Err(e) = w.encode(&frame, cost, queued, c) {
                                return e;
                            }
                        }
                    }
                }
            } else {
                // Capped lane: pop one command at a time so post-compression wire size updates the token bucket accurately.
                loop {
                    wake_wakers.clear();
                    let (next_ctl, next_cmd) = {
                        let mut st = shared.outbox.state.lock().unwrap_or_else(|e| e.into_inner());
                        st.unfinished = false;
                        if let Some(ctl) = st.pop_ctl() {
                            (Some(ctl), None)
                        } else if pace.as_ref().is_some_and(|p| p.tokens < 1.0) {
                            (None, None)
                        } else if let Some(cmd) = st.queue.pop_front() {
                            if let Command::Frame(_, cost, _) = &cmd {
                                st.queued_frames -= 1;
                                st.queued_bytes -= *cost as usize;
                                shared.outbox.queued_len.store(st.queued_frames, Relaxed);
                            }
                            let room = max_outbound_frames.saturating_sub(st.queued_frames);
                            if room > 0 && !st.waiters.is_empty() {
                                st.take_sender_wakers(room, &mut wake_wakers);
                            }
                            (None, Some(cmd))
                        } else {
                            (None, None)
                        }
                    };
                    for waker in wake_wakers.drain(..) {
                        waker.wake();
                    }
                    if let Some(ctl) = next_ctl {
                        let control = if ctl.pong { Control::Pong } else { Control::Ping };
                        w.encoder.control(control, ctl.id, &mut w.out);
                    } else if let Some(cmd) = next_cmd {
                        match cmd {
                            Command::Flush(done) => flushes.push(done),
                            Command::Frame(frame, cost, queued) => {
                                dequeued += 1;
                                let before = w.out.len();
                                if let Err(e) = w.encode(&frame, cost, queued, c) {
                                    return e;
                                }
                                if let Some(p) = &mut pace {
                                    p.tokens -= (w.out.len() - before) as f64;
                                }
                            }
                        }
                    } else {
                        break;
                    }
                    if w.frames as usize >= write_batch_frames || w.out.len() >= write_batch_bytes {
                        break;
                    }
                }
            }

            if !w.out.is_empty() {
                let Some(io) = w.io.as_mut() else { return Error::Closed };
                let started = sampled(shared.sample_every, c.tx_batches.load(Relaxed)).then(Instant::now);
                // Each write must make progress within the timeout, not the whole batch: a slow link that keeps moving
                // is not a dead one.
                if let WriteHalf::Tcp(tcp) = io {
                    let mut blocked = false;
                    while w.sent < w.out.len() {
                        match tcp.try_write(&w.out[w.sent..]) {
                            Ok(0) => return std::io::Error::from(std::io::ErrorKind::WriteZero).into(),
                            Ok(n) => w.sent += n,
                            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                                blocked = true;
                                break;
                            }
                            Err(e) => return e.into(),
                        }
                    }
                    if blocked && let Err(e) = write_with_timeout(io, &w.out, &mut w.sent, write_timeout).await {
                        return e;
                    }
                } else if let Err(e) = write_with_timeout(io, &w.out, &mut w.sent, write_timeout).await {
                    return e;
                }
                w.written(c, &shared.out_bytes, started);
            }
            shared.queued.written(dequeued);
            for done in flushes.drain(..) {
                let _ = done.send(());
            }
            if pace.is_some() || !more_queued {
                break;
            }
        }
        drop(guard);
    }
}
