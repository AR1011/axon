use std::future::Future;
use std::marker::PhantomData;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context as TaskContext, Poll, Waker};
use std::time::Duration;

use crate::clock::{Clock, WakeId};
use crate::context::{Actor, Context, Core, TimerKind};
use crate::histogram::sampled;
use crate::jobs::{JobExecutor, ManualJobs};
use crate::lifecycle::{Lifecycle, LifecycleHandle};
use crate::mailbox::{ActorRef, DrainEnd, JobKind, JobState, Mailbox, MailboxConfig, QueueBuf};
use crate::runtime::Drive;
use crate::trace::{self, Span, SpanKind, TraceContext};
use crate::types::*;

/// A traced message being handled: the thread's current context until it is finished.
struct OpenSpan {
    span: Option<(Span, Duration)>,
    outer: Option<TraceContext>,
}

impl OpenSpan {
    fn begin<M: Send + 'static>(
        mailbox: &Mailbox<M>,
        parent: TraceContext,
        label: &'static str,
        admitted: Option<Duration>,
    ) -> Self {
        if !parent.is_sampled() {
            let outer = trace::replace_current(Some(parent));
            return Self { span: None, outer };
        }
        let (began, here) = (mailbox.clock.now(), parent.child());
        let outer = trace::replace_current(Some(here));
        let start_us = mailbox.clock.wall_micros_at(began);
        let mut span = Span::begin_at(parent, here.span, SpanKind::Handle, label.into(), start_us);
        span.wait = admitted.map_or(Duration::ZERO, |at| began.saturating_sub(at));
        Self { span: Some((span, began)), outer }
    }

    fn finish<M: Send + 'static>(self, mailbox: &Mailbox<M>, actor_type: &'static str, error: Option<&'static str>) {
        trace::replace_current(self.outer);
        if let (Some((mut span, began)), Some(tracer)) = (self.span, &mailbox.tracer) {
            span.actor = Some((mailbox.incarnation(), actor_type));
            span.busy = mailbox.clock.now().saturating_sub(began);
            span.error = error;
            tracer.record(span);
        }
    }
}

/// A handler span's error: `panic` when the handler panicked, `error` when it returned one.
fn failure(outcome: &Result<(), StopReason>) -> Option<&'static str> {
    match outcome {
        Ok(()) => None,
        Err(StopReason::Panicked) => Some("panic"),
        Err(_) => Some("error"),
    }
}

/// Owned-message iterator over one turn's share of the mailbox.
pub struct MailboxBatch<'a, M: Send + 'static> {
    /// What the actor holds, of which the turn hands out the first `limit`.
    entries: &'a mut QueueBuf<M>,
    limit: usize,
    mailbox: &'a Mailbox<M>,
    until: Option<Duration>,
    label: fn(&M) -> &'static str,
    actor_type: &'static str,
    open: Option<(&'static str, Duration)>,
    span: Option<(Span, Duration)>,
    outer: Option<TraceContext>,
    pending_spans: Vec<Span>,
    slots: usize,
    bytes: usize,
    overrun: bool,
    has_fence: bool,
    has_timings: bool,
    has_outer: bool,
    immediate_trace: bool,
}

impl<M: Send + 'static> MailboxBatch<'_, M> {
    pub fn is_empty(&self) -> bool {
        self.slots >= self.limit || self.entries.is_empty()
    }

    /// Ends the message handed out last: its timing sample and its span.
    #[inline]
    fn close(&mut self, error: Option<&'static str>) {
        if self.open.is_some()
            || self.span.is_some()
            || self.has_outer
            || !self.pending_spans.is_empty()
            || self.pending_spans.capacity() > 0
        {
            self.close_slow(None, error);
        }
    }

    #[inline]
    fn queue_finished_span(&mut self, (mut span, began): (Span, Duration), now: Duration, error: Option<&'static str>) {
        let Some(tracer) = &self.mailbox.tracer else { return };
        span.actor = Some((self.mailbox.incarnation(), self.actor_type));
        span.busy = now.saturating_sub(began);
        span.error = error;
        if self.immediate_trace {
            tracer.record(span);
            return;
        }
        if self.pending_spans.capacity() == 0 {
            self.pending_spans = trace::take_span_scratch();
            if self.pending_spans.capacity() < trace::SEGMENT {
                self.pending_spans.reserve(trace::SEGMENT);
            }
        }
        self.pending_spans.push(span);
        if self.pending_spans.len() >= trace::SEGMENT {
            tracer.record_batch(&mut self.pending_spans);
        }
    }

    #[cold]
    #[inline(never)]
    fn close_slow(&mut self, cached_now: Option<Duration>, error: Option<&'static str>) {
        let now = if self.open.is_some() || self.span.is_some() {
            Some(cached_now.unwrap_or_else(|| self.mailbox.clock.now()))
        } else {
            None
        };
        if let (Some((label, at)), Some(t), Some(now)) = (self.open.take(), self.mailbox.timings(), now) {
            t.lock().record_message(label, now.saturating_sub(at));
        }
        if let (Some(prev), Some(now)) = (self.span.take(), now) {
            self.queue_finished_span(prev, now, error);
        }
        if self.has_outer {
            trace::replace_current(self.outer.take());
            self.has_outer = false;
        }
        if !self.pending_spans.is_empty()
            && let Some(tracer) = &self.mailbox.tracer
        {
            tracer.record_batch(&mut self.pending_spans);
        }
        if self.pending_spans.capacity() > 0 {
            trace::put_span_scratch(std::mem::take(&mut self.pending_spans));
        }
    }

    #[inline(never)]
    fn next_with_extras(&mut self, cached_now: Option<Duration>) -> Option<M> {
        let (msg, bytes, at, trace) = self.entries.pop_front()?;
        self.slots += 1;
        self.bytes += bytes;
        if self.open.is_none() && self.span.is_none() && !self.has_outer && at.is_none() && trace.is_none() {
            return Some(msg);
        }
        let need_now = self.open.is_some()
            || self.span.is_some()
            || (at.is_some() && self.has_timings)
            || trace.is_some_and(TraceContext::is_sampled);
        let now = need_now.then(|| cached_now.unwrap_or_else(|| self.mailbox.clock.now()));
        if let (Some((label, at)), Some(t), Some(now)) = (self.open.take(), self.mailbox.timings(), now) {
            t.lock().record_message(label, now.saturating_sub(at));
        }
        if let (Some(prev), Some(now)) = (self.span.take(), now) {
            self.queue_finished_span(prev, now, None);
        }
        if trace.is_none() && self.has_outer {
            trace::replace_current(self.outer.take());
            self.has_outer = false;
        }
        let mut cached_label = None;
        if let (Some(at), Some(now)) = (at, now)
            && self.has_timings
            && let Some(t) = self.mailbox.timings()
        {
            t.lock().mailbox_wait.record(now.saturating_sub(at));
            let label = (self.label)(&msg);
            cached_label = Some(label);
            self.open = (!label.is_empty()).then_some((label, now));
        }
        if let Some(parent) = trace {
            if let Some(now) = now.filter(|_| parent.is_sampled()) {
                let label = cached_label.unwrap_or_else(|| (self.label)(&msg));
                let here = parent.child();
                if self.has_outer {
                    trace::set_current_active(here);
                } else {
                    self.outer = trace::replace_current(Some(here));
                    self.has_outer = true;
                }
                let start_us = self.mailbox.clock.wall_micros_at(now);
                let mut span = Span::begin_at(parent, here.span, SpanKind::Handle, label.into(), start_us);
                span.wait = at.map_or(Duration::ZERO, |admitted| now.saturating_sub(admitted));
                self.span = Some((span, now));
            } else if self.has_outer {
                trace::set_current_active(parent);
            } else {
                self.outer = trace::replace_current(Some(parent));
                self.has_outer = true;
            }
        }
        Some(msg)
    }
}

impl<M: Send + 'static> Iterator for MailboxBatch<'_, M> {
    type Item = M;

    #[inline]
    fn next(&mut self) -> Option<M> {
        if !self.entries.has_extras() {
            if self.slots >= self.limit
                || self.mailbox.stop_requested.load(Ordering::Relaxed)
                || self.mailbox.paused.load(Ordering::Relaxed)
                || self.mailbox.unstashed.load(Ordering::Relaxed)
                || (self.has_fence && self.mailbox.fenced())
            {
                return None;
            }
            if self.until.is_some() && self.slots > 0 && self.until.is_some_and(|u| self.mailbox.clock.now() >= u) {
                self.overrun = !self.entries.is_empty();
                return None;
            }
            let msg = self.entries.pop_front_plain()?;
            self.slots += 1;
            self.bytes += size_of::<M>();
            return Some(msg);
        }
        if self.slots >= self.limit
            || self.mailbox.stop_requested.load(Ordering::Relaxed)
            || self.mailbox.paused.load(Ordering::Relaxed)
            || self.mailbox.unstashed.load(Ordering::Relaxed)
            || (self.has_fence && self.mailbox.fenced())
            || self.entries.is_empty()
        {
            self.close(None);
            return None;
        }
        let cached_now = if self.slots > 0
            && let Some(u) = self.until
        {
            let now = self.mailbox.clock.now();
            if now >= u {
                self.overrun = true;
                self.close_slow(Some(now), None);
                return None;
            }
            Some(now)
        } else {
            None
        };
        self.next_with_extras(cached_now)
    }
}

pub(crate) struct Ending {
    reason: StopReason,
    deadline: Option<Duration>,
    discarded: Vec<Discarded>,
    pending_jobs: usize,
    pending_timers: usize,
}

pub(crate) struct Driver<A: Actor> {
    actor: Option<A>,
    mailbox: Arc<Mailbox<A::Message>>,
    core: Core<A::Message>,
    /// The messages taken from the mailbox and not yet handled, oldest first; allocated once an actor warms up.
    batch: Option<Box<QueueBuf<A::Message>>>,
    /// `on_start` returned `Ok`. The actor opens once it has and no pause holds it.
    started: bool,
    stopped: bool,
    /// Tracks whether the actor has seen sustained/burst traffic so single-message cold actors release empty buffers.
    warm_msgs: u8,
}

static NEXT_RUNTIME: AtomicU64 = AtomicU64::new(1);

pub(crate) fn next_runtime_id() -> u64 {
    NEXT_RUNTIME.fetch_add(1, Ordering::Relaxed)
}

fn invoke_actor<A: Actor>(
    actor: &mut Option<A>,
    mailbox: &Arc<Mailbox<A::Message>>,
    core: &mut Core<A::Message>,
    f: impl FnOnce(&mut A, &mut Context<'_, A>) -> Result<(), A::Error>,
) -> Result<(), StopReason> {
    let actor = actor.as_mut().expect("actor present while running");
    let mut cx = Context { mailbox, core, _actor: PhantomData };
    let result = catch_unwind(AssertUnwindSafe(|| f(actor, &mut cx)));
    match result {
        Ok(Ok(())) => Ok(()),
        Ok(Err(error)) => {
            let text = catch_unwind(AssertUnwindSafe(|| format!("{error:?}")));
            let dropped = catch_unwind(AssertUnwindSafe(|| drop(error)));
            Err(match (text, dropped) {
                (Ok(text), Ok(())) => StopReason::Failed(text),
                _ => StopReason::Panicked,
            })
        }
        Err(_) => Err(StopReason::Panicked),
    }
}

fn call_actor<A: Actor>(
    actor: &mut Option<A>,
    mailbox: &Arc<Mailbox<A::Message>>,
    core: &mut Core<A::Message>,
    f: impl FnOnce(&mut A, &mut Context<'_, A>) -> Result<(), A::Error>,
) -> Result<(), StopReason> {
    let every = mailbox.sample_every;
    let started = if every != 0 {
        let ex = core.extras_mut();
        ex.handler_observed += 1;
        sampled(every, ex.handler_observed).then(|| mailbox.clock.now())
    } else {
        None
    };
    let result = invoke_actor(actor, mailbox, core, f);
    if let (Some(at), Some(t)) = (started, mailbox.timings()) {
        t.lock().handler.record(mailbox.clock.now().saturating_sub(at));
    }
    result
}

impl<A: Actor> Driver<A> {
    pub(crate) fn new(
        actor: A,
        config: MailboxConfig<A::Message>,
        clock: Clock,
        incarnation: ActorIncarnation,
        jobs: Option<JobExecutor>,
        notify: Option<Waker>,
    ) -> Result<Self, SpawnError> {
        Self::new_with_limits(actor, config, None, clock, incarnation, jobs, notify)
    }

    pub(crate) fn new_with_limits(
        actor: A,
        config: MailboxConfig<A::Message>,
        shared_limits: Option<Arc<MailboxLimits>>,
        clock: Clock,
        incarnation: ActorIncarnation,
        jobs: Option<JobExecutor>,
        notify: Option<Waker>,
    ) -> Result<Self, SpawnError> {
        config.limits.validate().map_err(SpawnError::InvalidLimits)?;
        let idle = config.idle.map(|after| (after, Duration::ZERO));
        let mailbox = Mailbox::new_with_limits(config, shared_limits, clock, incarnation, notify);
        let extras = idle.map(|idle| Box::new(crate::context::CoreExtras { idle: Some(idle), ..Default::default() }));
        Ok(Self {
            actor: Some(actor),
            mailbox,
            core: Core { jobs, extras },
            batch: None,
            started: false,
            stopped: false,
            warm_msgs: 0,
        })
    }

    pub(crate) fn address(&self) -> ActorRef<A::Message> {
        ActorRef(self.mailbox.clone())
    }

    fn call(&mut self, f: impl FnOnce(&mut A, &mut Context<'_, A>) -> Result<(), A::Error>) -> Result<(), StopReason> {
        call_actor(&mut self.actor, &self.mailbox, &mut self.core, f)
    }

    /// Runs a callback without counting it as a handled message.
    fn invoke(
        &mut self,
        f: impl FnOnce(&mut A, &mut Context<'_, A>) -> Result<(), A::Error>,
    ) -> Result<(), StopReason> {
        invoke_actor(&mut self.actor, &self.mailbox, &mut self.core, f)
    }

    /// One message outside the mailbox batch: a timer, a finished job or a replayed stash message. Its handler time is
    /// sampled as any is, but it has no mailbox wait and no timing by label.
    fn handle(&mut self, msg: A::Message, trace: Option<TraceContext>) -> Result<(), StopReason> {
        let Some(parent) = trace else { return self.call(|a, cx| a.on_message(msg, cx)) };
        let label =
            if parent.is_sampled() { catch_unwind(AssertUnwindSafe(|| A::label(&msg))).unwrap_or("") } else { "" };
        let open = OpenSpan::begin(&self.mailbox, parent, label, None);
        let outcome = call_actor(&mut self.actor, &self.mailbox, &mut self.core, |a, cx| a.on_message(msg, cx));
        open.finish(&self.mailbox, std::any::type_name::<A>(), failure(&outcome));
        outcome
    }

    pub(crate) fn run_turn(&mut self, budget: TurnBudget) -> TurnReport {
        let mut report = TurnReport::default();
        if self.stopped {
            report.stopped = true;
            return report;
        }
        // The driver is the only writer: the count lives there alone, and the driver stays a word smaller.
        let turns = self.mailbox.stats.turns.load(Ordering::Relaxed) + 1;
        self.mailbox.stats.turns.store(turns, Ordering::Relaxed);
        let timed = sampled(self.mailbox.sample_every, turns);
        let began = (timed || budget.max_elapsed.is_some()).then(|| self.mailbox.clock.now());
        let until = budget.max_elapsed.zip(began).map(|(max, at)| at.saturating_add(max));

        let ending = self.core.extras.as_deref().is_some_and(|e| e.ending.is_some());
        let advanced = match ending {
            false => self.advance(budget, until, &mut report),
            true => Ok(()),
        };
        // Counted before the actor can end: its exit retires these counters into the per-type totals.
        if report.budget_overrun {
            self.mailbox.cold().budget_overruns.fetch_add(1, Ordering::Relaxed);
        }
        let processed = (report.ordinary + report.completions + report.timers) as u64;
        // The driver is the only writer.
        let prev_processed = self.mailbox.stats.processed.load(Ordering::Relaxed);
        self.mailbox.stats.processed.store(prev_processed + processed, Ordering::Relaxed);
        if let Err(reason) = advanced {
            self.terminate(reason);
        }
        if self.core.extras.as_deref().is_some_and(|e| e.ending.is_some()) {
            self.poll_ending();
        }

        if let (true, Some(at), Some(t)) = (timed, began, self.mailbox.timings()) {
            t.lock().turn.record(self.mailbox.clock.now().saturating_sub(at));
        }
        report.stopped = self.stopped;
        report.next_timer = self.core.extras.as_deref().and_then(|e| e.timers.first_key_value().map(|(k, _)| k.0));
        report.runnable &= !self.stopped;
        if self.core.extras.is_some() || self.mailbox.drain_requested.load(Ordering::Relaxed) {
            self.rearm();
        }
        report
    }

    fn advance(
        &mut self,
        budget: TurnBudget,
        until: Option<Duration>,
        report: &mut TurnReport,
    ) -> Result<(), StopReason> {
        let stop_check = |mb: &Mailbox<A::Message>| {
            if mb.fenced() || mb.stop_requested.load(Ordering::SeqCst) {
                return Err(mb.stop_reason().unwrap_or(StopReason::Stopped));
            }
            Ok(())
        };
        stop_check(&self.mailbox)?;
        if !self.started {
            self.call(|a, cx| a.on_start(cx)).map_err(|reason| match reason {
                StopReason::Failed(text) => StopReason::StartFailed(text),
                other => other,
            })?;
            self.started = true;
        }

        if self.mailbox.settled() {
            let (failure, mut left, lifted) = self.mailbox.take_settled();
            if let Some(reason) = failure {
                return Err(reason);
            }
            if lifted {
                self.active();
            }
            // Only what was there: what settles meanwhile raised the flag again, and waits for the next turn.
            while left > 0 {
                stop_check(&self.mailbox)?;
                let paused = self.mailbox.paused.load(Ordering::Relaxed);
                let (next, lifted) = {
                    let mut jobs = self.mailbox.jobs.lock();
                    let jobs = jobs.get_or_insert_default();
                    let next = match jobs.next_done(paused) {
                        Some((_, msg, trace)) => Some(Ok((msg, trace))),
                        // Downs wait for a pause as other results do.
                        None if paused => None,
                        None => jobs.fired.pop_front().map(Err),
                    };
                    (next, paused && jobs.pausing.is_empty())
                };
                let Some(next) = next else { break };
                left -= 1;
                if lifted {
                    // Its handler may pause again, which holds the rest.
                    self.mailbox.paused.store(false, Ordering::Relaxed);
                    self.active();
                }
                match next {
                    Ok((msg, trace)) => {
                        report.completions += 1;
                        self.handle(msg, trace)?;
                    }
                    Err((watch, exit)) => {
                        // None: cancelled since it was told.
                        let Some(map) = watch.map.lock().take() else { continue };
                        report.completions += 1;
                        let msg = catch_unwind(AssertUnwindSafe(|| map(exit))).map_err(|_| StopReason::Panicked)?;
                        self.handle(msg, None)?;
                    }
                }
            }
        }
        if !self.mailbox.opened() && !self.mailbox.paused.load(Ordering::Relaxed) {
            self.active();
            self.mailbox.open();
        }

        if self.mailbox.drain_requested.load(Ordering::SeqCst) {
            if let Some(ex) = self.core.extras.as_deref_mut()
                && !ex.timers.is_empty()
            {
                let timers = std::mem::take(&mut ex.timers);
                ex.dropped_timers += timers.len();
                let _ = catch_unwind(AssertUnwindSafe(|| drop(timers)));
            }
            if let Some(jobs) = self.mailbox.jobs.lock().as_deref() {
                jobs.live.values().filter(|j| matches!(j.kind, JobKind::Source)).for_each(|j| j.cancel.cancel());
            }
        }
        let timer_count = self.core.extras.as_deref().map_or(0, |e| e.timers.len());
        if timer_count > 0 {
            let now = self.mailbox.clock.now();
            for _ in 0..timer_count {
                let removed = self
                    .core
                    .extras
                    .as_deref_mut()
                    .and_then(|ex| ex.timers.first_entry().filter(|e| e.key().0 <= now).map(|e| e.remove_entry()));
                let Some(((at, seq), kind)) = removed else { break };
                stop_check(&self.mailbox)?;
                if let Some(t) =
                    self.mailbox.timings().filter(|_| sampled(self.mailbox.sample_every, report.timers as u64 + 1))
                {
                    t.lock().timer_lag.record(now.saturating_sub(at));
                }
                let (msg, trace) = match kind {
                    TimerKind::Once(msg, trace) => (msg, trace),
                    TimerKind::Every(period, mut make) => {
                        let msg = catch_unwind(AssertUnwindSafe(&mut make)).map_err(|_| StopReason::Panicked)?;
                        let next = at.saturating_add(period).max(now.saturating_add(Duration::from_nanos(1)));
                        self.core.extras_mut().timers.insert((next, seq), TimerKind::Every(period, make));
                        (msg, None)
                    }
                };
                report.timers += 1;
                self.handle(msg, trace)?;
            }
            self.core.publish_timer_count(&self.mailbox);
        } else if self.core.extras.is_some() {
            self.core.publish_timer_count(&self.mailbox);
        }

        // The replay and the batch after it share the turn's budget, and as a batch it hands out one message before
        // time can end it.
        let max = budget.max_messages.get();
        let spent =
            |n: usize, mb: &Mailbox<A::Message>| n >= max || (n > 0 && until.is_some_and(|u| mb.clock.now() >= u));
        while self.core.released()
            && !spent(report.ordinary, &self.mailbox)
            && !self.mailbox.paused.load(Ordering::Relaxed)
        {
            stop_check(&self.mailbox)?;
            let stash = self.core.extras.as_deref_mut().and_then(|e| e.stash.as_deref_mut()).expect("released");
            let (msg, trace, bytes) = stash.held.pop_front().expect("released from what is held");
            stash.released -= 1;
            stash.bytes -= bytes;
            self.mailbox.unstashed.store(stash.released > 0, Ordering::Relaxed);
            report.ordinary += 1;
            self.handle(msg, trace)?;
            self.active();
        }

        stop_check(&self.mailbox)?;
        if let Some(after) = self.idle_due() {
            // Closes admission first, as any drain: a message that raced it is still handled. The deadline keeps a job
            // that never ends from holding an actor nobody talks to.
            self.mailbox.request_drain(Some(self.mailbox.clock.now().saturating_add(after)));
        }
        // Read before the pull: a drain seen here closed admission first, so what the pull leaves is final.
        let draining = self.mailbox.drain_requested.load(Ordering::SeqCst);
        let replaying = self.core.released() || spent(report.ordinary, &self.mailbox);
        let mut batch = self.batch.as_deref_mut().map(std::mem::take).unwrap_or_default();
        let limit = match self.mailbox.paused.load(Ordering::Relaxed) || replaying {
            true => 0,
            false => max - report.ordinary,
        };
        let pulled = if limit == 0 { 0 } else { self.mailbox.pull(limit, &mut batch) };
        let has_extras = batch.has_extras();
        let mut view = MailboxBatch {
            entries: &mut batch,
            limit,
            mailbox: &self.mailbox,
            until,
            label: A::label,
            actor_type: std::any::type_name::<A>(),
            open: None,
            span: None,
            outer: None,
            pending_spans: Vec::new(),
            slots: 0,
            bytes: 0,
            overrun: false,
            has_fence: self.mailbox.has_fence(),
            has_timings: self.mailbox.sample_every != 0,
            has_outer: false,
            immediate_trace: has_extras && self.mailbox.tracer.is_some() && trace::Tracer::bridge_active(),
        };
        let outcome = if view.is_empty() {
            Ok(())
        } else {
            call_actor(&mut self.actor, &self.mailbox, &mut self.core, |a, cx| a.on_batch(&mut view, cx))
        };
        if has_extras {
            view.close(failure(&outcome));
        }
        let (slots, bytes, overrun) = (view.slots, view.bytes, view.overrun);
        // The batch hands out at least one message unless a stop, a pause or a replay is pending, so an `on_batch` that
        // took none would be handed the same batch for ever.
        let paused = self.mailbox.paused.load(Ordering::Relaxed);
        // An `on_batch` may have released the stash before it took anything.
        let replaying = replaying || self.core.released();
        let stalled = slots == 0
            && !batch.is_empty()
            && !paused
            && !replaying
            && !self.mailbox.stop_requested.load(Ordering::SeqCst);
        let outcome =
            if stalled { outcome.and(Err(StopReason::Failed("on_batch took no message".into()))) } else { outcome };
        report.ordinary += slots;
        if slots > 0 {
            self.active();
        }
        report.budget_overrun = overrun || until.is_some_and(|u| self.mailbox.clock.now() > u);
        if outcome.is_err() || self.mailbox.stop_requested.load(Ordering::SeqCst) {
            // Closed before the slots are freed, or a sender waiting for room is admitted to a mailbox about to be
            // discarded. A stop request has closed it already.
            self.mailbox.close(Phase::Stopping);
            if !batch.is_empty() {
                **self.batch.get_or_insert_with(Default::default) = batch;
            }
            self.mailbox.release(slots, bytes);
            outcome?;
            return stop_check(&self.mailbox);
        }
        let remaining =
            if slots == 0 && batch.is_empty() { pulled } else { self.mailbox.finish_batch(slots, bytes, &batch) };
        report.runnable = !paused && (remaining > 0 || !batch.is_empty() || replaying);
        if slots > 1 || !batch.is_empty() || remaining > 0 {
            self.warm_msgs = 2;
        } else if slots > 0 {
            self.warm_msgs = self.warm_msgs.saturating_add(1);
        }
        if self.warm_msgs < 2 && batch.is_empty() {
            if batch.capacity() > 0 {
                batch.release_buffer();
            }
        } else {
            **self.batch.get_or_insert_with(Default::default) = batch;
        }

        if report.ordinary + report.completions + report.timers > 0 {
            self.invoke(|a, cx| a.on_turn_end(cx))?;
            stop_check(&self.mailbox)?;
            report.runnable |= !self.mailbox.paused.load(Ordering::Relaxed) && self.core.released();
        }

        if draining {
            if !report.runnable && !paused {
                let jobs = self.mailbox.jobs.lock();
                match JobState::drain_end(jobs.as_deref()) {
                    Some(DrainEnd::Drained) => return Err(StopReason::Drained),
                    Some(DrainEnd::CloseSinks) => jobs.iter().flat_map(|jobs| jobs.live.values()).for_each(|j| {
                        if let JobKind::Sink(s) = &j.kind {
                            s.close()
                        }
                    }),
                    None => {}
                }
            }
            if self.mailbox.drain_deadline().is_some_and(|d| self.mailbox.clock.now() >= d) {
                return Err(StopReason::DrainDeadline);
            }
        }
        report.runnable |= self.core.timer_due(&self.mailbox);
        Ok(())
    }

    /// As `Drive::owed`, which `EmbeddedDriver` asks too, of an actor that need not be `Send`.
    pub(crate) fn owed(&self) -> Option<&'static str> {
        if self.stopped || self.core.extras.as_deref().is_some_and(|e| e.ending.is_some()) {
            return None;
        }
        let mb = &self.mailbox;
        if !self.started {
            return Some("on_start");
        }
        if mb.stop_requested.load(Ordering::SeqCst) {
            return Some("a stop");
        }
        if mb.settled() {
            return Some("a job result");
        }
        if !mb.paused.load(Ordering::Relaxed)
            && (self.batch.as_deref().is_some_and(|b| !b.is_empty()) || mb.depth() > 0 || self.core.released())
        {
            return Some("a message");
        }
        if self.core.timer_due(mb) {
            return Some("a timer");
        }
        if self.idle_due().is_some() {
            return Some("an idle time");
        }
        if !mb.drain_requested.load(Ordering::SeqCst) {
            return None;
        }
        if mb.drain_deadline().is_some_and(|d| mb.clock.now() >= d) {
            return Some("a drain deadline");
        }
        JobState::drain_end(mb.jobs.lock().as_deref()).map(|_| "the end of a drain")
    }

    fn terminate(&mut self, mut reason: StopReason) {
        let mb = &self.mailbox;
        mb.close(Phase::Stopping);
        let queued = mb.discard();
        let batch = self.batch.take().map(|b| *b).unwrap_or_default();
        mb.release(batch.len() + queued.len(), batch.total_bytes() + queued.total_bytes());
        let (done, pending_jobs, watches, fired) = {
            match mb.jobs.lock().as_deref_mut() {
                Some(jobs) => {
                    jobs.live.values().for_each(|j| j.cancel.cancel());
                    let watches = std::mem::take(&mut jobs.watches);
                    (std::mem::take(&mut jobs.done), jobs.live.len(), watches, std::mem::take(&mut jobs.fired))
                }
                None => Default::default(),
            }
        };
        for (target, watch) in &watches {
            target.unwatch(watch);
        }
        // Taken, not left in the Arcs: a publisher or a cancel may hold one for a moment, and what a map captured
        // must drop here, inside the catch_unwind.
        let maps = watches.iter().map(|(_, w)| w).chain(fired.iter().map(|(w, _)| w));
        let maps: Vec<_> = maps.filter_map(|w| w.map.lock().take()).collect();
        let stash = self.core.extras.as_deref_mut().and_then(|e| e.stash.take()).map(|s| s.held).unwrap_or_default();
        // Oldest first: what the actor held came before what senders queued since.
        let lost = batch.iter_with_trace().chain(queued.iter_with_trace());
        let lost = lost.chain(done.iter().map(|(_, m, t)| (m, *t))).chain(stash.iter().map(|(m, t, _)| (m, *t)));
        let mut discarded: Vec<Discarded> = Vec::new();
        for (msg, trace) in lost {
            // A label that panics costs its own message its label, not the others theirs.
            let label = catch_unwind(AssertUnwindSafe(|| A::label(msg))).unwrap_or("");
            match discarded.iter_mut().find(|d| d.label == label) {
                Some(d) => (d.count, d.trace) = (d.count + 1, d.trace.or(trace)),
                None => discarded.push(Discarded { label, count: 1, trace }),
            }
        }
        let (timers, pending_timers) = match self.core.extras.as_deref_mut() {
            Some(ex) => {
                let timers = std::mem::take(&mut ex.timers);
                let pending = ex.dropped_timers + timers.len();
                (timers, pending)
            }
            None => (std::collections::BTreeMap::new(), 0),
        };
        self.core.publish_timer_count(&self.mailbox);
        let mut actor = self.actor.take();
        let started = self.started;
        let clean = catch_unwind(AssertUnwindSafe(|| drop((queued, batch, done, stash, timers, maps, watches, fired))))
            .is_ok()
            & catch_unwind(AssertUnwindSafe(|| {
                if let (true, Some(a)) = (started, actor.as_mut()) {
                    a.on_stop(&reason);
                }
            }))
            .is_ok()
            & catch_unwind(AssertUnwindSafe(|| drop(actor))).is_ok();
        if !clean {
            reason = StopReason::Panicked;
        }
        let drained = reason == StopReason::Drained;
        let deadline = self.mailbox.drain_deadline();
        if let Some(ex) = self.core.extras.as_deref() {
            for child in &ex.children {
                if drained { child.drain(deadline) } else { child.stop() }
            }
        }
        let deadline = drained.then_some(deadline).flatten();
        self.core.extras_mut().ending = Some(Ending { reason, deadline, discarded, pending_jobs, pending_timers });
    }

    fn poll_ending(&mut self) {
        let Some(ex) = self.core.extras.as_deref_mut() else { return };
        let Some(ending) = &mut ex.ending else { return };
        let mb = &self.mailbox;
        let waker = mb.notify.as_ref();
        let wait = ending.reason == StopReason::Drained;
        ex.children.retain(|c| match (wait, waker) {
            (true, Some(w)) => c.0.signal().poll(w).is_none(),
            _ => c.exit().is_none(),
        });
        let expired = ending.deadline.is_some_and(|d| mb.clock.now() >= d);
        if wait && !ex.children.is_empty() && !expired {
            return;
        }
        let ending = ex.ending.take().expect("checked above");
        let children_pending = ex.children.len();
        let reason = match ending.reason {
            StopReason::Drained if children_pending > 0 => StopReason::DrainDeadline,
            other => other,
        };
        ex.children.clear();
        self.stopped = true;
        mb.finish(Exit {
            incarnation: mb.incarnation(),
            reason,
            discarded: ending.discarded,
            pending_jobs: ending.pending_jobs,
            pending_timers: ending.pending_timers,
            children_pending,
        });
    }

    fn active(&mut self) {
        if let Some(ex) = self.core.extras.as_deref_mut()
            && let Some(idle) = &mut ex.idle
        {
            idle.1 = self.mailbox.clock.now();
        }
    }

    /// The idle time, once it has passed.
    fn idle_due(&self) -> Option<Duration> {
        let mb = &self.mailbox;
        let (after, since) = self.core.extras.as_deref()?.idle?;
        let due = self.batch.as_deref().is_none_or(QueueBuf::is_empty)
            && !mb.paused.load(Ordering::Relaxed)
            && mb.clock.now() >= since.saturating_add(after)
            && !mb.drain_requested.load(Ordering::SeqCst)
            && mb.depth() == 0;
        due.then_some(after)
    }

    // One clock registration covers the earliest of: next timer, drain deadline, idle time, ending deadline.
    fn rearm(&mut self) {
        let mb = &self.mailbox;
        let target = if self.stopped {
            None
        } else if let Some(ending) = self.core.extras.as_deref().and_then(|e| e.ending.as_ref()) {
            ending.deadline
        } else {
            let ex = self.core.extras.as_deref();
            let timer = ex.and_then(|e| e.timers.first_key_value().map(|(k, _)| k.0));
            let draining = mb.drain_requested.load(Ordering::SeqCst);
            let drain = draining.then(|| mb.drain_deadline()).flatten();
            // A wake still to come before the idle time serves it: that turn looks again, so an actor kept busy
            // does not register a wake every turn.
            let idle = ex.and_then(|e| e.idle).filter(|_| !draining).map(|(after, since)| {
                let at = since.saturating_add(after);
                ex.and_then(|e| e.wake).map(WakeId::at).filter(|&w| w <= at && w > mb.clock.now()).unwrap_or(at)
            });
            [timer, drain, idle].into_iter().flatten().min()
        };
        let current_wake = self.core.extras.as_deref().and_then(|e| e.wake);
        if current_wake.map(WakeId::at) == target {
            return;
        }
        if let Some(id) = self.core.extras.as_deref_mut().and_then(|e| e.wake.take()) {
            mb.clock.cancel(id);
        }
        if let (Some(at), Some(waker)) = (target, &mb.notify) {
            let wake_id = mb.clock.register(at, waker.clone());
            self.core.extras_mut().wake = Some(wake_id);
        }
    }
}

impl<A: Actor + Send> Drive for Driver<A> {
    fn turn(&mut self, budget: TurnBudget) -> (bool, bool) {
        let r = self.run_turn(budget);
        (r.runnable, r.stopped)
    }

    fn abandon(&mut self) {
        if !self.stopped && self.core.extras.as_deref().is_none_or(|e| e.ending.is_none()) {
            self.terminate(StopReason::Panicked);
        }
    }

    fn owed(&self) -> Option<&'static str> {
        Driver::owed(self)
    }

    fn forsake(&mut self) {
        self.stopped = true;
    }
}

impl<A: Actor> Drop for Driver<A> {
    fn drop(&mut self) {
        if !self.stopped {
            if self.core.extras.as_deref().is_none_or(|e| e.ending.is_none()) {
                self.terminate(StopReason::DriverDropped);
            }
            if let Some(ending) = self.core.extras.as_deref_mut().and_then(|e| e.ending.as_mut()) {
                ending.deadline = Some(Duration::ZERO);
                if ending.reason == StopReason::Drained {
                    ending.reason = StopReason::DrainDeadline;
                }
            }
            self.poll_ending();
        }
        if self.core.extras.is_some() {
            self.rearm();
        }
    }
}

/// Result of spawning: the address exists immediately, readiness is separate.
pub struct SpawnHandle<M: Send + 'static> {
    pub address: ActorRef<M>,
    pub lifecycle: LifecycleHandle,
}

impl<M: Send + 'static> SpawnHandle<M> {
    pub(crate) fn new(address: ActorRef<M>) -> Self {
        Self { lifecycle: address.lifecycle(), address }
    }

    fn readiness(&self, exit: Option<&Exit>) -> Option<Result<SpawnHandle<M>, StartError>> {
        if self.address.0.opened() {
            return Some(Ok(SpawnHandle::new(self.address.clone())));
        }
        exit.map(|exit| Err(StartError::Failed(exit.reason.clone())))
    }

    /// Timing out does not cancel the actor.
    pub fn wait_ready(&self, timeout: Duration) -> Result<SpawnHandle<M>, StartError> {
        let mb = &self.address.0;
        mb.signal.wait_until(&mb.clock, timeout, |exit| self.readiness(exit)).unwrap_or(Err(StartError::TimedOut))
    }

    pub fn ready(self) -> Ready<M> {
        Ready { handle: self, spun: false }
    }
}

pub struct Ready<M: Send + 'static> {
    handle: SpawnHandle<M>,
    spun: bool,
}

// A start usually finishes within microseconds; waiting that long costs less than being woken.
const READY_SPIN: Duration = Duration::from_micros(20);

impl<M: Send + 'static> Future for Ready<M> {
    type Output = Result<SpawnHandle<M>, StartError>;

    #[expect(clippy::disallowed_methods, reason = "a 20 µs spin; it falls through to the same result")]
    fn poll(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Self::Output> {
        if !std::mem::replace(&mut self.spun, true) {
            let (since, mut spins) = (std::time::Instant::now(), 0u32);
            while !self.handle.address.0.opened()
                && matches!(self.handle.address.phase(), Phase::Starting | Phase::Running)
            {
                std::hint::spin_loop();
                spins += 1;
                if spins % 64 == 0 && since.elapsed() >= READY_SPIN {
                    break;
                }
            }
        }
        let exit = self.handle.address.0.signal.poll(cx.waker());
        match self.handle.readiness(exit.as_ref()) {
            Some(result) => Poll::Ready(result),
            None => Poll::Pending,
        }
    }
}

/// An actor driven by the caller's own thread. Nothing runs outside `run_turn`, so with a manual clock and manual
/// jobs the actor is a deterministic step function.
pub struct EmbeddedDriver<A: Actor>(Driver<A>);

impl<A: Actor> EmbeddedDriver<A> {
    pub fn new(
        actor: A,
        config: impl Into<MailboxConfig<A::Message>>,
        clock: Clock,
    ) -> Result<(Self, SpawnHandle<A::Message>), SpawnError> {
        Self::build(actor, config, clock, None)
    }

    pub fn with_jobs(
        actor: A,
        config: impl Into<MailboxConfig<A::Message>>,
        clock: Clock,
        executor: JobExecutor,
    ) -> Result<(Self, SpawnHandle<A::Message>), SpawnError> {
        Self::build(actor, config, clock, Some(executor))
    }

    fn build(
        actor: A,
        config: impl Into<MailboxConfig<A::Message>>,
        clock: Clock,
        jobs: Option<JobExecutor>,
    ) -> Result<(Self, SpawnHandle<A::Message>), SpawnError> {
        let incarnation = ActorIncarnation { runtime: next_runtime_id(), slot: 0, generation: 1 };
        let driver = Driver::new(actor, config.into(), clock, incarnation, jobs, None)?;
        let handle = SpawnHandle::new(driver.address());
        Ok((Self(driver), handle))
    }

    pub fn run_turn(&mut self, budget: TurnBudget) -> TurnReport {
        self.0.run_turn(budget)
    }

    /// Runs the jobs a manual executor holds, and turns, until nothing is due now: no job queued, message, timer due
    /// or job result. Returns how many turns handled something, or `NotIdle` if work is still due after `max_rounds`.
    pub fn run_until_idle(&mut self, max_rounds: usize) -> Result<usize, NotIdle> {
        let manual = self.0.core.jobs.as_ref().and_then(|jobs| jobs.manual_jobs().cloned());
        let mut busy = 0;
        for round in 0..=max_rounds {
            let queued = manual.as_ref().map_or(0, ManualJobs::pending);
            if queued == 0 && self.0.owed().is_none() {
                return Ok(busy);
            }
            if round == max_rounds {
                break;
            }
            // Only what is queued now: a job that wakes itself runs again next round, not forever in this one.
            if let Some(manual) = &manual {
                for _ in 0..queued {
                    manual.run_next();
                }
            }
            let turn = self.0.run_turn(TurnBudget::default());
            busy += usize::from(turn.ordinary + turn.completions + turn.timers > 0);
        }
        Err(NotIdle)
    }
}

#[cfg(test)]
mod tests;
