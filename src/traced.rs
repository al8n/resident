//! A team's facts, told to the process's `tracing` subscriber before the caller's observer hears
//! them.

use core::{any::Any, mem, panic::AssertUnwindSafe, time::Duration};
use std::panic::{catch_unwind, resume_unwind};

use tracing::{Level, Span};

use crate::{
  claim::{discard, dispose},
  event::{Event, Observer},
  held::Held,
  sync::{Mutex, lock},
};

/// The caller's observer, with the process's `tracing` subscriber told first.
///
/// The span is made at the launch, and is entered for each event alone: so no body runs inside it.
pub(crate) struct Traced<Obs> {
  observer: Obs,
  span: Span,
  /// What the subscriber panicked with as it heard of the span, where it did. The launch has nobody
  /// to tell: it goes on with the first event.
  unmade: Mutex<Held<Box<dyn Any + Send>>>,
}

impl<Obs: Observer> Traced<Obs> {
  /// `observer`, behind a span of the team `label`. The span is a root: a team outlives whatever
  /// span its launch runs in. Where the subscriber panics as it hears of the span, there is none,
  /// and the first event's teller hears of that panic.
  pub(crate) fn new(observer: Obs, label: &str) -> Self {
    // The closure runs the subscriber alone, and writes nothing of the crate's.
    let made = catch_unwind(AssertUnwindSafe(
      || tracing::error_span!(target: "resident", parent: None, "team", label),
    ));
    let (span, unmade) = match made {
      Ok(span) => (span, Held::empty()),
      Err(payload) => (Span::none(), Held::new(payload)),
    };
    Self {
      observer,
      span,
      unmade: Mutex::new(unmade),
    }
  }
}

impl<Obs: Observer> Observer for Traced<Obs> {
  /// The subscriber first, then the caller's observer: neither keeps the other from hearing. What
  /// they panicked with goes on to the teller's own catch, and is not dropped here, where a drop
  /// may block.
  ///
  /// The event has a catch of its own inside the span. So the span is never left in an unwind: a
  /// subscriber whose lock its first panic poisoned panics again as it hears of that, and there a
  /// second panic would abort the process. Where the subscriber panics as the span is entered, the
  /// event is told outside it: the subscriber that hears the event is the one that is current here,
  /// and may be another.
  fn observe(&self, event: &Event) {
    // Each closure calls another party's code alone, and writes nothing of the crate's but `told`.
    let tell = || catch_unwind(AssertUnwindSafe(|| emit(event))).err();
    let mut told = None;
    let left = catch_unwind(AssertUnwindSafe(|| {
      self.span.in_scope(|| told = Some(tell()));
    }))
    .err();
    let told = told.unwrap_or_else(tell);
    let heard = catch_unwind(AssertUnwindSafe(|| self.observer.observe(event))).err();
    // Where no span was made, none was entered or left: it is one of the two at most.
    let left = lock(&self.unmade).take().or(left);
    match [told, left, heard] {
      [None, None, None] => {}
      [Some(payload), None, None] | [None, Some(payload), None] | [None, None, Some(payload)] => {
        resume_unwind(payload)
      }
      several => resume_unwind(Box::new(Payloads(several))),
    }
  }
}

impl<Obs> Drop for Traced<Obs> {
  /// The span goes first, under a catch: its close runs the subscriber. So a panic of the
  /// observer's own drop, which comes after, unwinds past nothing that can panic again.
  ///
  /// The span may hold the last reference to its subscriber. One more is kept while the span closes,
  /// and goes under a catch of its own: so the subscriber is never dropped inside the unwind of its
  /// own panic.
  fn drop(&mut self) {
    let subscriber = self
      .span
      .with_subscriber(|(_, subscriber)| subscriber.clone());
    discard(mem::replace(&mut self.span, Span::none()));
    discard(subscriber);
    let unmade = lock(&self.unmade).take();
    if let Some(payload) = unmade {
      dispose(payload);
    }
  }
}

/// What the panics of one event left, as one payload: the subscriber's, as it heard the event and
/// as the span was made, entered or left, and then the observer's.
///
/// Its drop lets each go by itself, under a catch. So whoever lets the payload go need not know
/// that it is several: the drop of one never runs inside the unwind of another's, where a second
/// panic would abort the process.
pub(crate) struct Payloads([Option<Box<dyn Any + Send>>; 3]);

impl Payloads {
  /// The first of them: the subscriber's.
  pub(crate) fn first(&self) -> Option<&(dyn Any + Send)> {
    self.0.iter().flatten().map(|payload| &**payload).next()
  }
}

impl Drop for Payloads {
  /// Never unwinds.
  fn drop(&mut self) {
    mem::take(&mut self.0)
      .into_iter()
      .flatten()
      .for_each(dispose);
  }
}

/// A duration as whole milliseconds, for a field.
fn millis(duration: Duration) -> u64 {
  u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

/// Tells `event` to the subscriber that is current here. No field runs a caller's code: each is a
/// number, a word of the crate's, or a text that the crate holds already.
fn emit(event: &Event) {
  match event {
    Event::Watched(watch) => tracing::event!(
      target: "resident",
      Level::INFO,
      event = "watched",
      watch = %watch,
      "the team watches its members"
    ),
    Event::Built(built) => tracing::event!(
      target: "resident",
      Level::DEBUG,
      event = "built",
      member = built.member().index().get(),
      generation = built.member().generation().get(),
      took_ms = millis(built.took()),
      "a member's state stands"
    ),
    Event::Lost(report) => tracing::event!(
      target: "resident",
      Level::WARN,
      event = "lost",
      member = report.loss().member().index().get(),
      generation = report.loss().member().generation().get(),
      kind = ?report.loss().kind(),
      in_hand = report.loss().in_hand(),
      consecutive_losses = report.consecutive_losses(),
      loss = %report.loss(),
      "a member's state was lost"
    ),
    Event::Retired(retirement) => tracing::event!(
      target: "resident",
      Level::WARN,
      event = "retired",
      member = retirement.member().index().get(),
      generation = retirement.member().generation().get(),
      cause = ?retirement.cause(),
      "a member is not built again"
    ),
    Event::Slow(stall) => tracing::event!(
      target: "resident",
      Level::WARN,
      event = "slow",
      member = stall.member().index().get(),
      generation = stall.member().generation().get(),
      silence_ms = millis(stall.silence()),
      busy_ms = millis(stall.busy_duration()),
      in_hand = stall.in_hand(),
      starved = stall.is_starved(),
      in_poll = stall.is_in_poll(),
      "a member is slow"
    ),
    Event::OutOfService(stall) => tracing::event!(
      target: "resident",
      Level::WARN,
      event = "out_of_service",
      member = stall.member().index().get(),
      generation = stall.member().generation().get(),
      silence_ms = millis(stall.silence()),
      busy_ms = millis(stall.busy_duration()),
      in_hand = stall.in_hand(),
      starved = stall.is_starved(),
      in_poll = stall.is_in_poll(),
      "a member was taken out of service"
    ),
    Event::Reassigned(reassignment) => tracing::event!(
      target: "resident",
      Level::DEBUG,
      event = "reassigned",
      member = reassignment.member().index().get(),
      generation = reassignment.member().generation().get(),
      handed_off = reassignment.handed_off(),
      displaced = reassignment.displaced(),
      "a lost member's streams were dealt with"
    ),
    Event::Died(death) => tracing::event!(
      target: "resident",
      Level::ERROR,
      event = "died",
      member = death.member().index().get(),
      generation = death.member().generation().get(),
      cause = ?death.cause(),
      "the team is dead"
    ),
    Event::Detached(member) => tracing::event!(
      target: "resident",
      Level::WARN,
      event = "detached",
      member = member.index().get(),
      generation = member.generation().get(),
      "a thread was left behind"
    ),
    Event::CallbackPanicked(panicked) => tracing::event!(
      target: "resident",
      Level::WARN,
      event = "callback_panicked",
      call = ?panicked.call(),
      reason = %panicked.reason(),
      "a call of the caller's panicked"
    ),
    Event::Defect(defect) => tracing::event!(
      target: "resident",
      Level::ERROR,
      event = "defect",
      what = defect.what(),
      "a defect of the crate's own"
    ),
    Event::Stopped(report) => tracing::event!(
      target: "resident",
      Level::INFO,
      event = "stopped",
      finished = report.finished(),
      detached = report.detached(),
      "the team stopped"
    ),
  }
}

#[cfg(all(test, not(loom)))]
mod tests;
