//! The driver's letting lists, drop guards, launch reply types, and armed timers.

use core::{any::Any, mem, panic::AssertUnwindSafe, time::Duration};
use std::panic::catch_unwind;

use agnostic_lite::{AsyncSpawner, JoinHandle as _, RuntimeLite};
use fairlane::Moment;
use futures_channel::oneshot;

use super::reach::{Reach, Words};
use crate::{
  BuildFailure, CallbackKind, CallbackPanic, Claim, Event, Generation, Observer, Outcome,
  ShutdownReport, Unanswered, Unstaffed,
  after::{After, Spent},
  catch::{Caught, discard, dispose},
  cell::Owed,
  claim::{Guarded, Lend},
  event::tell,
  held::Held,
  member::LaunchSlot,
  record::Record,
  requests::{ErasedReply, ServiceCell},
  supervisor::Timer,
  sync::Arc,
  team::Tally,
  ways::Ways,
};

/// What the driver's acts let go of, each kind in a list of its own, for its caller's guard to
/// drop, each under a catch.
pub(crate) struct Letting<G: Claim, D> {
  /// Clones of the downstream: those that a cell refused, and so never rested with a member; and,
  /// until the finish or the teardown that found them has answered, those that rested, the
  /// flusher's and the driver's own.
  pub(crate) clones: Vec<D>,
  /// The origins of items whose `settled` mark was told.
  pub(crate) origins: Vec<G::Origin>,
  /// The claims of a generation that never served, which a reclaim with no outcome found.
  pub(crate) claims: Vec<Guarded<G>>,
  /// The late lends that nobody had worked off before the team's finish: each claim is settled with
  /// its outcome where it is let go, with no mark.
  pub(crate) lends: Vec<Lend<G>>,
  /// Parked reply receivers handed back when a generation's request cell closes.
  pub(crate) replies: Vec<ErasedReply>,
  /// What a caller's code panicked with on the driver's path, once its message was read.
  pub(crate) payloads: Vec<Box<dyn core::any::Any + Send>>,
  /// What goes last of what an act let go, its types erased: the payloads that a sweep took, what a
  /// stream's items held, and what the team's ways own.
  pub(crate) rest: Vec<Spent>,
}

impl<G: Claim, D> Letting<G, D> {
  pub(crate) fn is_empty(&self) -> bool {
    self.clones.is_empty()
      && self.origins.is_empty()
      && self.claims.is_empty()
      && self.lends.is_empty()
      && self.replies.is_empty()
      && self.payloads.is_empty()
      && self.rest.is_empty()
  }

  /// Settles every claim that the lists hold, each under a catch, before anything of a caller's is
  /// let go: the origin of each goes to the origins. Each is counted in `into`. What a `settle`
  /// panicked with goes into `caught`.
  pub(crate) fn settle(&mut self, into: &Tally, caught: &mut Vec<Caught>) {
    for claim in mem::take(&mut self.claims) {
      let outcome = Outcome::Unanswered(Unanswered::Dropped);
      let (owed, after) = claim.settle_for_mark(outcome, into, true, caught);
      self.leave_untold(owed, after);
    }
    for lend in mem::take(&mut self.lends) {
      match lend {
        Lend::Claim(unlent) => {
          if let Some((owed, after, rest)) = unlent.settle(into, caught) {
            self.leave_untold(owed, after);
            self.spend(rest);
          }
        }
        Lend::Spent(spent) => self.spend(spent),
      }
    }
  }

  /// `spent` goes with the rest, where it holds something.
  pub(crate) fn spend(&mut self, spent: Spent) {
    if !spent.is_empty() {
      self.rest.push(spent);
    }
  }

  /// Nobody tells `marks`: what each holds goes to the lists.
  pub(crate) fn leave_marks(&mut self, marks: Vec<Owed<G::Origin>>) {
    for owed in marks {
      owed.goes().leave_to(&mut self.origins, &mut self.rest);
    }
  }

  /// A claim was settled that nobody tells the mark of: the mark goes to the lists, and so does
  /// what its stream left.
  fn leave_untold(&mut self, owed: Owed<G::Origin>, mut after: After<G::Origin>) {
    owed.goes().leave_to(&mut self.origins, &mut self.rest);
    let endings = mem::take(&mut after.endings);
    self
      .origins
      .extend(endings.into_iter().map(|ending| ending.origin));
    self.spend(mem::take(&mut after.spent));
  }
}

impl<G: Claim, D> Drop for Letting<G, D> {
  /// Never unwinds: what the lists still hold, where no guard took it first, is let go here, each
  /// under a catch, with nobody to tell. The claims are settled first: one of a generation that
  /// never served reads `Dropped`, and one that a late lend handed to the team reads its own
  /// outcome. Every value of a caller's goes after them. The stop's report was made before, so what
  /// is settled here is counted for nobody.
  fn drop(&mut self) {
    let mut caught = Vec::new();
    self.settle(&Tally::new(), &mut caught);
    self.clones.drain(..).for_each(discard);
    self.origins.drain(..).for_each(discard);
    self.replies.drain(..).for_each(discard);
    self.payloads.drain(..).for_each(dispose);
    self.rest.clear();
    for caught in caught {
      dispose(caught.into_payload());
    }
  }
}

impl<G: Claim, D> Default for Letting<G, D> {
  fn default() -> Self {
    Self {
      clones: Vec::new(),
      origins: Vec::new(),
      claims: Vec::new(),
      lends: Vec::new(),
      replies: Vec::new(),
      payloads: Vec::new(),
      rest: Vec::new(),
    }
  }
}

/// What the `Defect` of a reclaim with no outcome says, where it found claims.
pub(crate) const UNSERVED_CLAIMS: &str =
  "a reclaim with no outcome found claims in the hands of a generation that never served";

/// Drops `value` under a catch, telling `observer` as [`CallbackKind::Drop`] if its destructor
/// panics.
fn drop_telling<V>(value: V, observer: &Held<std::sync::Arc<dyn Observer>>) {
  // The closure owns `value` alone; an unwind leaves no crate state half written.
  if let Err(payload) = catch_unwind(AssertUnwindSafe(move || drop(value))) {
    let panicked = CallbackPanic::caught(CallbackKind::Drop, payload);
    if let Some(observer) = observer.get() {
      tell(&**observer, &Event::CallbackPanicked(panicked));
    }
  }
}

/// Lets go what `spent` holds, each under a catch, telling `observer` each panic of a drop.
fn spend_telling(spent: Spent, observer: &Held<std::sync::Arc<dyn Observer>>) {
  let mut caught = Vec::new();
  spent.let_go(&mut caught);
  for item in caught {
    tell_guard_caught(observer, item);
  }
}

/// Tells `observer` about one caught panic produced while settling claims inside a guard.
pub(super) fn tell_guard_caught(observer: &Held<std::sync::Arc<dyn Observer>>, caught: Caught) {
  let call = caught.call;
  let panicked = CallbackPanic::caught(call, caught.into_payload());
  if let Some(observer) = observer.get() {
    tell(&**observer, &Event::CallbackPanicked(panicked));
  }
}

/// Hands `guard` to a thread of `R`'s blocking pool, which drops it. Where that door panics, the
/// refused job lets the guard go here, and `observer` is told once, as [`CallbackKind::Waker`]. The
/// panic's payload is let go in place, and never kept for a later guard: the door that would take
/// it is the one that failed.
pub(crate) fn drop_on_the_pool<R: RuntimeLite, V: Send + 'static>(
  guard: V,
  observer: &dyn Observer,
) {
  // The closure owns the guard alone; the runtime's own code runs inside.
  if let Err(payload) = catch_unwind(AssertUnwindSafe(move || {
    R::spawn_blocking(move || drop(guard)).detach();
  })) {
    let panicked = CallbackPanic::caught(CallbackKind::Waker, payload);
    tell(observer, &Event::CallbackPanicked(panicked));
  }
}

/// What the supervisor's driver hands to `R::spawn_blocking` so that no caller destructor runs on
/// the supervisor's task, but that of a clone of the downstream that rested with a member, or was
/// the driver's or the flusher's own: see [`Reach`].
///
/// Its `Drop` settles every unserved claim and late lend; then it lets every downstream clone go,
/// before any other value of a caller's; then origins, parked replies, the rest of what the driver's
/// acts let go, untaken build errors, caught panic payloads, the build factory, and what the team's
/// producers share — each under a catch of its own, telling the observer any panic — and lets the
/// observer go last.
pub(crate) struct Guard<G: Claim, D, E = (), B = ()> {
  letting: Letting<G, D>,
  build_errors: Vec<BuildFailure<E>>,
  build: Option<std::sync::Arc<B>>,
  last: Option<Box<dyn Any + Send>>,
  pub(super) observer: Held<std::sync::Arc<dyn Observer>>,
}

impl<G: Claim, D, E, B> Guard<G, D, E, B> {
  /// Builds a guard over everything one driver step or finish let go of.
  pub(crate) fn new(
    letting: Letting<G, D>,
    build_errors: Vec<BuildFailure<E>>,
    build: Option<std::sync::Arc<B>>,
    observer: std::sync::Arc<dyn Observer>,
  ) -> Self {
    Self {
      letting,
      build_errors,
      build,
      last: None,
      observer: Held::new(observer),
    }
  }

  /// Attaches what the team's producers share, to be dropped on the blocking thread at finish.
  pub(crate) fn with_last(mut self, last: Box<dyn Any + Send>) -> Self {
    self.last = Some(last);
    self
  }
}

#[cfg(test)]
impl<G: Claim, D> Guard<G, D> {
  /// Builds a guard over `letting` alone, with no build errors, or build factory.
  pub(crate) fn from_letting(
    letting: Letting<G, D>,
    observer: std::sync::Arc<dyn Observer>,
  ) -> Self {
    Self::new(letting, Vec::new(), None, observer)
  }
}

impl<G: Claim, D, E, B> Drop for Guard<G, D, E, B> {
  /// Never unwinds: every claim left is settled; then every downstream clone goes, before any other
  /// value of a caller's; then the rest, each under a catch of its own; the observer goes last. The
  /// stop's report was made before, so what is settled here is counted for nobody.
  fn drop(&mut self) {
    let mut caught = Vec::new();
    self.letting.settle(&Tally::new(), &mut caught);
    for item in caught {
      tell_guard_caught(&self.observer, item);
    }
    for clone in self.letting.clones.drain(..) {
      drop_telling(clone, &self.observer);
    }
    for origin in self.letting.origins.drain(..) {
      drop_telling(origin, &self.observer);
    }
    for reply in self.letting.replies.drain(..) {
      let mut caught = Vec::new();
      reply.drop_catching(&mut caught);
      for item in caught {
        tell_guard_caught(&self.observer, item);
      }
    }
    for spent in self.letting.rest.drain(..) {
      spend_telling(spent, &self.observer);
    }
    for error in self.build_errors.drain(..) {
      drop_telling(error, &self.observer);
    }
    for payload in self.letting.payloads.drain(..) {
      drop_telling(payload, &self.observer);
    }
    if let Some(build) = self.build.take() {
      drop_telling(build, &self.observer);
    }
    if let Some(last) = self.last.take() {
      drop_telling(last, &self.observer);
    }
    if let Some(observer) = self.observer.take() {
      discard(observer);
    }
  }
}

/// What the flusher's task hands to `R::spawn_blocking` so spent origins, what a stream's items
/// held besides, and caught panic payloads are dropped off the runtime's async workers.
pub(crate) struct FlusherDropGuard<Origin> {
  origins: Vec<Origin>,
  rest: Vec<Spent>,
  payloads: Vec<Box<dyn Any + Send>>,
  observer: Held<std::sync::Arc<dyn Observer>>,
}

impl<Origin> FlusherDropGuard<Origin> {
  /// Builds a guard over spent `origins`, the `rest` that a stream's items held, and caught
  /// `payloads`.
  pub(crate) fn new(
    origins: Vec<Origin>,
    rest: Vec<Spent>,
    payloads: Vec<Box<dyn Any + Send>>,
    observer: std::sync::Arc<dyn Observer>,
  ) -> Self {
    Self {
      origins,
      rest,
      payloads,
      observer: Held::new(observer),
    }
  }
}

impl<Origin> Drop for FlusherDropGuard<Origin> {
  fn drop(&mut self) {
    for origin in self.origins.drain(..) {
      drop_telling(origin, &self.observer);
    }
    for spent in self.rest.drain(..) {
      spend_telling(spent, &self.observer);
    }
    for payload in self.payloads.drain(..) {
      drop_telling(payload, &self.observer);
    }
    if let Some(observer) = self.observer.take() {
      discard(observer);
    }
  }
}

/// What the driver of a team whose ways are `W` reaches of one generation.
pub(super) type WayReach<W, D> = Reach<<W as Ways>::Cells, <W as Ways>::Claim, D>;
pub(super) type TaskHandle<R> = <<R as RuntimeLite>::Spawner as AsyncSpawner>::JoinHandle<()>;
/// What the supervisor answers the launch: its refusal holds a build's error, which is held, so
/// that a launch whose future was dropped lets it go under a catch.
pub(crate) type LaunchReply<E> = Result<(), Held<Unstaffed<E>>>;
/// Failure returned by [`DriverMode::spawn`].
pub(crate) enum SpawnError {
  /// OS thread spawn failure (or a NUL byte in the thread label).
  Io(std::io::Error),
  /// Runtime task submission panicked; the payload is retained for disposal off the supervisor.
  Panicked {
    error: std::io::Error,
    payload: Box<dyn Any + Send>,
  },
}

/// Result of starting one generation in a [`DriverMode`].
pub(super) type Spawned<W, D, R> = Result<(WayReach<W, D>, Option<TaskHandle<R>>), SpawnError>;

/// The supervisor driver's list of armed timers (at most `2w + 3` entries).
#[derive(Debug, Default)]
pub(crate) struct Timers {
  armed: Vec<(Timer, Moment, u64)>,
  seq: u64,
}

impl Timers {
  pub(crate) fn new() -> Self {
    Self::default()
  }

  /// Arms `timer` for `at`, replacing any prior arming of the same timer.
  pub(crate) fn arm(&mut self, timer: Timer, at: Moment) {
    self.armed.retain(|&(armed, ..)| armed != timer);
    self.seq = self.seq.saturating_add(1);
    self.armed.push((timer, at, self.seq));
  }

  pub(crate) fn disarm(&mut self, timer: Timer) {
    self.armed.retain(|&(armed, ..)| armed != timer);
  }

  /// Takes the earliest armed timer whose moment has arrived (`moment <= now`).
  pub(crate) fn next_due(&mut self, now: Moment) -> Option<(Timer, Moment)> {
    let best = self
      .armed
      .iter()
      .enumerate()
      .filter(|&(_, &(_, moment, _))| moment <= now)
      .min_by_key(|&(_, &(_, moment, seq))| (moment, seq))
      .map(|(index, _)| index)?;
    let (timer, moment, _) = self.armed.swap_remove(best);
    Some((timer, moment))
  }

  /// Computes the runtime instant for the earliest armed timer via checked arithmetic from
  /// `launch`. Returns `None` if no timer is armed or if the earliest moment overflows the
  /// runtime's instant representation.
  pub(crate) fn deadline<Inst: agnostic_lite::time::Instant>(&self, launch: Inst) -> Option<Inst> {
    let earliest = self.armed.iter().map(|&(_, moment, _)| moment).min()?;
    launch.checked_add(Duration::from_nanos(earliest.as_nanos()))
  }
}

/// What the supervisor task holds of its team beside its driver: what ends the team where the
/// runtime drops that task unpolled or mid-run. It is made BEFORE `R::spawn`, and moved into the
/// task with the driver, as a [`FramedDriver`], whose drop runs these acts in its own order, with
/// the driver's: this has no drop of its own. `active` holds until a finish, or that drop, has done
/// them.
pub(crate) struct FrameGuard<E, R: RuntimeLite> {
  pub(crate) active: bool,
  pub(crate) services: Arc<ServiceCell>,
  pub(crate) record: Arc<Record>,
  pub(crate) stops: Vec<Option<Arc<Words>>>,
  pub(crate) member_handles: Vec<Option<(Generation, TaskHandle<R>)>>,
  pub(crate) flusher_handle: Option<TaskHandle<R>>,
  pub(crate) shutdown_tx: Option<oneshot::Sender<ShutdownReport>>,
  pub(crate) launch_tx: Option<oneshot::Sender<LaunchReply<E>>>,
  pub(crate) launch_slots: Vec<Arc<LaunchSlot<E>>>,
}

impl<E, R: RuntimeLite> FrameGuard<E, R> {
  /// Raises every live member's stop signal, collecting any waker panics in `caught`.
  pub(super) fn raise_stops(&mut self, caught: &mut Vec<Caught>) {
    for words in self.stops.iter().flatten() {
      words.stop().raise(caught);
    }
  }

  /// Closes the launch oneshot, marks the team stopped and detached, and answers any pending
  /// shutdown waiter; only then aborts the remaining task handles, since a runtime whose `abort`
  /// drops a parked future at once runs that task's destructors here. Records any caught waker
  /// panics in `caught`. Never unwinds.
  pub(super) fn finish_cancelled_into(&mut self, caught: &mut Vec<Caught>) {
    if let Some(tx) = self.launch_tx.take()
      && let Err(payload) = catch_unwind(AssertUnwindSafe(move || drop(tx)))
    {
      caught.push(Caught::new(CallbackKind::Waker, payload));
    }
    let detached = self.record.mark_stopped_and_detached();
    if let Some(tx) = self.shutdown_tx.take() {
      let report = self.record.report(detached);
      if let Err(payload) = catch_unwind(AssertUnwindSafe(move || {
        let _ = tx.send(report);
      })) {
        caught.push(Caught::new(CallbackKind::Waker, payload));
      }
    }
    for (_, handle) in self.member_handles.drain(..).flatten() {
      if let Err(payload) = catch_unwind(AssertUnwindSafe(move || handle.abort())) {
        caught.push(Caught::new(CallbackKind::Waker, payload));
      }
    }
    if let Some(handle) = self.flusher_handle.take()
      && let Err(payload) = catch_unwind(AssertUnwindSafe(move || handle.abort()))
    {
      caught.push(Caught::new(CallbackKind::Waker, payload));
    }
  }
}
