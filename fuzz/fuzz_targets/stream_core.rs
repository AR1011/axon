#![no_main]
//! `cargo +nightly fuzz run stream_core`. A relay with a subscriber on each of two namespaces takes whatever pushes, on
//! whatever lane, boot, channel and number, and interests a hostile parent sends, and whatever answers to its own pushes
//! a hostile child sends. Oracle: no panic; neither subscriber sees a position twice or a gap inside a generation
//! without a reset in between, a `Ready` past its position in its generation, a generation after another but for a
//! `Ready` of it, nor a generation older than one it was shown but once after each close; each push to the child on a
//! lane carries only that lane's namespaces; and once the child answers everything, nothing is left in flight to it.
//! The top bit of the first byte starts the subscribers from `First`: then their first position is 0 and their first
//! record 1. The next two put `md` and `bulk` on `Bulk`.
//!
//! A relay refuses a parent behind the newest generation it took while the feed is live. A close of the key from the
//! parent it follows ends that: the relay asks again and follows the next open at any generation, older too, and its
//! followers parked at the close get a `Ready` of it before its records. So a subscriber may go back a generation only
//! to the first generation a positioned `Ready` shows it after a close reached the relay; a batch first, or a second
//! generation, is held to the newest again. That holds for the key, across a reset and a new subscription. A close
//! reached the relay when the relay took the parent's `End(StreamClosed)` for the key, followed at least one `End` of
//! the push (it refused fewer `Unavailable` than the `End`s it took but `Revoked`), and the key is left with no parent,
//! no joining link and no position, or is no longer pulled, as only the relay's repull leaves it. An `End` it refused
//! is counted, and leaves its parent or the joining link. Each `End` the relay applies drops or renumbers its link, so
//! a push applies at most one per key, and the count is shared by the two keys. The one gap: an `End` of the other key
//! that is no refusal, a close the relay took or an `End(SlowConsumer)` that gives up a state it waited for, lets a
//! refused close pass of a key left with no parent, no joining link and no position.
use std::time::{Duration, Instant};

use axon::Lane;
use axon_stream::*;
use bytes::Bytes;
use libfuzzer_sys::fuzz_target;

/// What one subscriber was shown.
struct Seen {
    sub: u64,
    from_first: bool,
    last: Option<(u64, u64)>,
    /// The newest generation it was shown: kept across a reset, as the relay keeps it.
    newest: u64,
    /// The generation of the last positioned `Ready`.
    announced: Option<u64>,
    /// A close of the key reached the relay after everything before it was polled, and no generation was shown since:
    /// the next positioned `Ready` may go below `newest`.
    closed: bool,
}

impl Seen {
    /// A positioned `Ready` of `generation`. The first after a close is the newest from then, older or not.
    fn ready(&mut self, generation: u64) {
        self.announced = Some(generation);
        if std::mem::take(&mut self.closed) {
            self.newest = generation;
        }
    }
}

fuzz_target!(|data: &[u8]| {
    let keys = [StreamKey::new("md", "btc"), StreamKey::new("bulk", "dump")];
    let (parent, child) = (PeerId::new("p", 1), PeerId::new("c", 1));
    let first = data.first().copied().unwrap_or(0);
    let mut cfg = CoreConfig::default();
    if first & 0x40 != 0 {
        cfg.lanes.insert("md".into(), Lane::Bulk);
    }
    cfg.lanes.insert("bulk".into(), if first & 0x20 != 0 { Lane::Bulk } else { Lane::Live });
    let max_push = cfg.max_push_bytes;
    let mut core = RelayCore::new(&PeerId::new("r", 1), AllowAll, cfg.clone()).unwrap();
    let from_first = first & 0x80 != 0;
    let start = if from_first { StartPosition::First } else { StartPosition::Live };
    let mut seen = keys.clone().map(|key| {
        let sub = core.subscribe(&key, SubscribeOptions { start, ..Default::default() }).unwrap();
        Seen { sub, from_first, last: None, newest: 0, announced: None, closed: false }
    });
    #[expect(clippy::disallowed_methods, reason = "an origin only; the input moves the clock from there")]
    let mut now = Instant::now();
    // The parent takes every want: pushes are aimed at the epoch of each key's newest branch, so they reach a key
    // the relay asked for again after a close or a reset.
    let take = |core: &mut RelayCore, epochs: &mut [u32; 2], now| {
        for (to, interest) in core.reconcile(std::slice::from_ref(&parent), now) {
            for want in &interest.wants {
                epochs[usize::from(want.key == keys[1])] = want.epoch;
            }
            let answers = interest.wants.iter().map(|_| Status::Ok.into()).collect();
            core.interest_result(&to, interest.revision, Reply::Answers(answers), now);
        }
    };
    let mut epochs = [1; 2];
    take(&mut core, &mut epochs, now);

    let mut sent = Vec::new();
    for chunk in data.split(|b| *b == 0xA5) {
        let mut closes = [false; 2];
        let Some((which, rest)) = chunk.split_first() else { continue };
        let mut body = Bytes::copy_from_slice(rest);
        now += Duration::from_millis(*which as u64);
        let lane = if which & 8 != 0 { Lane::Bulk } else { Lane::Live };
        match which % 4 {
            0 => {
                if let Some((channel, seq, mut push)) = wire::decode_push(&mut body) {
                    // Aim what decodes at the streams that are open, or nearly nothing gets past the key check.
                    let mut ends = Vec::new();
                    for (i, item) in push.items.iter_mut().enumerate() {
                        let k = (i + usize::from(*which >> 4)) % 2;
                        (item.0, item.1) = (keys[k].clone(), epochs[k]);
                        if let Item::End(reason) = item.2 {
                            ends.push((i, k, reason));
                        }
                    }
                    let unavailable = |core: &RelayCore| core.stats().refusals[Status::Unavailable as usize];
                    let before = (!ends.is_empty()).then(|| unavailable(&core));
                    let answer = core.handle_push(&parent, lane, u128::from(which >> 6), channel, seq, push, now);
                    if let (PushAnswer::Applied { unwanted, .. }, Some(before)) = (answer, before) {
                        ends.retain(|(i, ..)| !unwanted.contains(&(*i as u16)));
                        // In a push only an `End` the relay applied and did not follow is refused `Unavailable`, and
                        // every one is but `Revoked` and an `End(SlowConsumer)` that gives up a state: fewer refusals
                        // than the others, and it followed one or gave up a state (the gap above).
                        let refusable = ends.iter().filter(|(.., r)| *r != EndReason::Revoked).count() as u64;
                        ends.retain(|(.., r)| *r == EndReason::StreamClosed);
                        if !ends.is_empty() && unavailable(&core) - before < refusable {
                            // Repulled: no parent, no joining link and no position, or no longer pulled.
                            let bare = |s: &StreamInfo| (&s.parent, &s.joining, s.generation) == (&None, &None, None);
                            let (streams, _) = core.streams(usize::MAX, now);
                            for (_, k, _) in ends {
                                let key = (keys[k].namespace(), keys[k].name());
                                closes[k] |= streams.iter().find(|s| (&*s.namespace, &*s.name) == key).is_none_or(bare);
                            }
                        }
                    }
                }
            }
            1 => {
                if let Some(mut interest) = wire::decode_interest(&mut body) {
                    if which & 16 != 0 {
                        for (i, want) in interest.wants.iter_mut().enumerate() {
                            want.key = keys[i % 2].clone();
                        }
                    }
                    let _ = core.handle_interest(&child, interest, now);
                }
                let rtt = (which & 4 != 0).then_some(Duration::from_millis(u64::from(*which)));
                for lane in [Lane::Live, Lane::Bulk] {
                    while let Some((id, push)) = core.next_push("c", lane, now, rtt) {
                        assert!(push.len() <= max_push);
                        let (_, _, items) = wire::decode_push(&mut push.slice(1..)).expect("a push decodes");
                        for (key, _, _) in &items.items {
                            assert_eq!(cfg.lane(key), lane, "{key:?} pushed on {lane:?}");
                        }
                        sent.push((lane, id));
                    }
                }
            }
            3 => {
                // Each byte answers one push sent, in any order and any way.
                for b in rest {
                    if sent.is_empty() {
                        break;
                    }
                    let (lane, id) = sent.remove(usize::from(*b >> 2) % sent.len());
                    match b % 4 {
                        // Now and then one past it, which drops the child, or with its first item unwanted.
                        0 => {
                            let unwanted = if b & 64 != 0 { vec![0] } else { vec![] };
                            let applied = PushAnswer::Applied { applied: id.seq + u64::from(b >> 7), unwanted };
                            core.push_answered(&child, lane, id, applied, now);
                        }
                        1 => core.push_answered(
                            &child,
                            lane,
                            id,
                            PushAnswer::Skipped { applied: u64::from(*b >> 2) },
                            now,
                        ),
                        // A call lost with its session, or one no session admitted.
                        2 if b & 64 != 0 => core.push_unsent(&child, lane, id),
                        2 => core.push_failed(&child, lane, id),
                        _ => core.push_answered(&child, lane, id, PushAnswer::Retired, now),
                    }
                }
            }
            _ => {
                // A child silent for 2 s is dropped, as a revoked one would be; its next interest joins it again.
                core.expire_unheard(now, Duration::from_secs(2));
                take(&mut core, &mut epochs, now);
            }
        }
        for (key, s) in keys.iter().zip(&mut seen) {
            while let Some(event) = core.poll(s.sub) {
                match event {
                    StreamEvent::Ready { start: Some(start) } if s.from_first => {
                        assert_eq!(start.sequence, 0, "a First start began at {start:?}");
                        (s.from_first, s.last) = (false, Some((start.generation, 0)));
                        s.ready(start.generation);
                    }
                    StreamEvent::Ready { start: Some(start) } => {
                        if let Some((_, sequence)) = s.last.filter(|(g, _)| *g == start.generation) {
                            assert!(start.sequence <= sequence, "{key:?} moved past {sequence} to {start:?}");
                        }
                        s.ready(start.generation);
                    }
                    StreamEvent::Batch(batch) => {
                        s.closed = false;
                        if s.last.is_some_and(|(g, _)| g != batch.generation()) {
                            let generation = batch.generation();
                            assert_eq!(s.announced, Some(generation), "{key:?} took {generation} with no Ready");
                        }
                        assert!(batch.generation() >= s.newest, "back to generation {}", batch.generation());
                        s.newest = batch.generation();
                        if let Some((generation, sequence)) = s.last.filter(|(g, _)| *g == batch.generation()) {
                            assert_eq!(batch.first(), sequence + 1, "{key:?} generation {generation}");
                        }
                        s.last = Some((batch.generation(), batch.last()));
                    }
                    StreamEvent::ResetRequired(_) => {
                        (s.from_first, s.last, s.announced) = (false, None, None);
                        s.sub = core.subscribe(key, SubscribeOptions::default()).unwrap();
                    }
                    StreamEvent::End(_) => return,
                    _ => {}
                }
            }
        }
        // Only now: what was queued before the close is polled above, against the generation before it.
        for (s, closed) in seen.iter_mut().zip(closes) {
            s.closed |= closed;
        }
    }
    // A child that answers each push in order, from the oldest it was not answered for.
    for (lane, id) in sent {
        core.push_answered(&child, lane, id, PushAnswer::Applied { applied: id.seq, unwanted: vec![] }, now);
    }
    for lane in [Lane::Live, Lane::Bulk] {
        for _ in 0..10_000 {
            let Some((id, _)) = core.next_push("c", lane, now, None) else { break };
            core.push_answered(&child, lane, id, PushAnswer::Applied { applied: id.seq, unwanted: vec![] }, now);
        }
    }
    for d in core.stats().downstream {
        assert_eq!((d.inflight_pushes, d.inflight_bytes), (0, 0), "left in flight to {} on {:?}", d.node, d.lane);
    }
});
