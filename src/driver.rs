//! The team's supervisor driver: steps the supervisor state machine, manages member
//! generations and the flusher task, and coordinates graceful and aborting shutdowns.

use core::{
  any::Any, convert::Infallible, future::pending, marker::PhantomData, mem,
  panic::AssertUnwindSafe, pin::pin, time::Duration,
};
use std::{collections::VecDeque, panic::catch_unwind};

use agnostic_lite::{
  JoinHandle as _, RuntimeLite,
  time::{AsyncSleep as _, Instant as _},
};
use fairlane::Moment;
use futures_channel::mpsc::{UnboundedReceiver, UnboundedSender};
use packvec::Utf8Bytes;

mod letting;
mod mode;
mod reach;

pub(crate) use letting::{
  FlusherDropGuard, FrameGuard, Guard, Letting, SpawnError, Timers, drop_on_the_pool,
};
pub(crate) use mode::{DriverMode, TaskMode, ThreadMode};
#[cfg(test)]
pub(crate) use reach::Reach;
#[cfg(all(test, not(loom)))]
use reach::sample;
pub(crate) use reach::{Enlisted, OnDriver, Reclaimed, TeamWords, Words};

use letting::{TaskHandle, WayReach, tell_guard_caught};
use reach::OnDrop;

#[cfg(feature = "replay")]
use crate::replay::{Launch, Tape};
use crate::{
  Activity, BuildFailure, CallbackKind, CallbackPanic, Claim, Defect, Downstream, Event,
  LaunchFailure, Loss, Member, MemberFailure, MemberIndex, MemberState, Observer, Phase,
  Reassignment, Stopping, TeamOptions, Unanswered, Unstaffed,
  catch::{Caught, discard, dispose, let_go, wake_caught},
  cell::LateMarks,
  claim::LateLends,
  event::tell_keeping,
  fact::Fact,
  flusher::{self, Flusher},
  heartbeat::Standing,
  held::{Held, release},
  park::{self, Pinned, Raced},
  quarantine::Quarantine,
  record::{PublishedMember, Record},
  requests::ServiceCell,
  supervisor::{Action, Change, Input, MemberKind, Supervisor, Timer},
  sync::{Arc, Mutex, lock},
  ways::{Ends, Ways},
};

/// Sends `fact`, the end fact of a member's or of a flusher's, through `facts`, under a catch: the
/// send wakes the supervisor's receiver, whose waker is its runtime's. A wake that panics comes
/// after the fact is queued, so the fact is never sent again; what the wake panicked with is let go
/// inline, as a held value's drop lets go of its payload. A supervisor that is gone hands the fact
/// back, and it is let go here: it holds nothing of a caller's.
pub(crate) fn send_end(facts: &Held<UnboundedSender<Fact>>, fact: Fact) {
  if let Some(facts) = facts.get() {
    // The closure sends the crate's own fact alone; the wake that may panic runs inside the send.
    let sent = catch_unwind(AssertUnwindSafe(|| {
      let sent = facts.unbounded_send(fact);
      #[cfg(all(test, not(loom)))]
      tests::after_an_end_fact_is_queued();
      drop(sent);
    }));
    if let Err(payload) = sent {
      release(payload);
    }
  }
}

/// Active generation slot held by [`Driver`] for one member index.
struct DriverPlace<W: Ways, D> {
  reach: WayReach<W, D>,
  enlisted: bool,
  closed: bool,
}

/// Cumulative per-member counters maintained across generations for published snapshots.
#[derive(Default)]
struct MemberTotals {
  prior_turns: u64,
  prior_items: u64,
  losses: u64,
  last_loss: Option<Loss>,
  samples_total: u64,
  samples_working: u64,
  launch_timed_out: Option<Duration>,
}

pub(crate) struct DriverConfig<R: RuntimeLite, M: DriverMode<W>, W: Ways, D> {
  pub(crate) launch: R::Instant,
  pub(crate) team_options: TeamOptions,
  pub(crate) supervisor: Supervisor,
  pub(crate) initial_actions: Vec<Action>,
  pub(crate) facts_tx: UnboundedSender<Fact>,
  pub(crate) facts_rx: UnboundedReceiver<Fact>,
  pub(crate) way: W,
  pub(crate) quarantine: Arc<Quarantine>,
  pub(crate) record: Arc<Record>,
  pub(crate) late: Arc<LateMarks<<W::Claim as Claim>::Origin>>,
  pub(crate) lends: Arc<LateLends<W::Claim>>,
  pub(crate) flusher: Arc<Flusher<D>>,
  pub(crate) services: Arc<ServiceCell>,
  pub(crate) driver_clone: D,
  pub(crate) build: std::sync::Arc<M::Build>,
  pub(crate) observer: std::sync::Arc<dyn Observer>,
  #[cfg(all(feature = "test-util", not(loom)))]
  pub(crate) stepper: Option<std::sync::Arc<crate::stepper::Core>>,
  #[cfg(feature = "replay")]
  pub(crate) tape: Option<Tape>,
  pub(crate) mode: PhantomData<fn() -> M>,
}

pub(crate) type DriverFrame<M, W, R> = FrameGuard<<M as DriverMode<W>>::Error, R>;

/// The supervisor task's one value: its [`FrameGuard`] and its [`Driver`], whose drop ends the team
/// where the runtime drops that task unpolled or mid-run.
pub(crate) struct FramedDriver<R: RuntimeLite, M: DriverMode<W>, W: Ways, D> {
  pub(crate) frame: DriverFrame<M, W, R>,
  pub(crate) driver: Driver<R, M, W, D>,
}

impl<R: RuntimeLite, M: DriverMode<W>, W: Ways, D> Drop for FramedDriver<R, M, W, D> {
  /// Never unwinds. It closes the services, whose handles go as handles on a team's input do;
  /// closes the team's ways, recording `Stopped(Aborting)` where no refusal stands; raises every
  /// member's stop signal; closes every generation's cells, which releases every parked reserve;
  /// abandons the ways; closes the shared cells; answers the launch and the shutdown; and aborts the
  /// tasks that are left. Only then does it let any caller's value go: first the places, whose
  /// resting claims read `Dropped`, and then the rest through [`Guard`]. It sets no fence, and
  /// settles no claim in flight, nor one that is queued in a team's channel.
  fn drop(&mut self) {
    if !self.frame.active {
      return;
    }
    self.frame.active = false;
    // The services' handles go first, where their tokens are owed: each may run its own team's
    // observer's destructor before what follows is woken or answered.
    self.frame.services.close();
    self.driver.services.close();
    let mut caught = Vec::new();
    self.driver.close_way(&mut caught);
    self.frame.raise_stops(&mut caught);
    self.driver.close_places(&mut caught);
    self.driver.abandon(&mut caught);
    self.driver.close_shared_cells(&mut caught);
    for slot in &self.frame.launch_slots {
      if let Some(error) = slot.close_and_take() {
        self.driver.untaken_errors.push(error);
      }
    }
    self.frame.finish_cancelled_into(&mut caught);
    self.driver.drop_collected(caught);
  }
}

/// Maximum consecutive flusher spawns performed inside one driver poll before deferring further
/// replacement attempts to a later wake or sample tick.
const MAX_FLUSHER_REPLACES_PER_POLL: usize = 2;

/// Polls `future`, returning its output alongside whether it returned `Poll::Pending` at least
/// once.
async fn track_yield<F: core::future::Future>(future: F) -> (F::Output, bool) {
  let mut future = pin!(future);
  let mut yielded = false;
  let output = core::future::poll_fn(|cx| match future.as_mut().poll(cx) {
    core::task::Poll::Ready(out) => core::task::Poll::Ready(out),
    core::task::Poll::Pending => {
      yielded = true;
      core::task::Poll::Pending
    }
  })
  .await;
  (output, yielded)
}

/// Yields once to the runtime so cancellation and other tasks can run between retries.
async fn yield_once() {
  let mut yielded = false;
  core::future::poll_fn(|cx| {
    if yielded {
      core::task::Poll::Ready(())
    } else {
      yielded = true;
      // The closure wakes the runtime's own waker; a panic leaves no crate state half written.
      if let Err(payload) = catch_unwind(AssertUnwindSafe(|| cx.waker().wake_by_ref())) {
        dispose(payload);
      }
      core::task::Poll::Pending
    }
  })
  .await;
}

/// A team's supervisor driver task, running on `R`, over the team's ways `W`.
pub(crate) struct Driver<R: RuntimeLite, M: DriverMode<W>, W: Ways, D> {
  launch: R::Instant,
  team_options: TeamOptions,
  supervisor: Supervisor,
  initial_actions: Vec<Action>,
  timers: Timers,
  facts_tx: Held<UnboundedSender<Fact>>,
  facts_rx: Held<UnboundedReceiver<Fact>>,
  /// The team's ways, until the team ends.
  way: Option<W>,
  quarantine: Arc<Quarantine>,
  record: Arc<Record>,
  late: Arc<LateMarks<<W::Claim as Claim>::Origin>>,
  lends: Arc<LateLends<W::Claim>>,
  flusher: Arc<Flusher<D>>,
  services: Arc<ServiceCell>,
  flusher_generation: Option<u64>,
  flusher_ended: bool,
  flusher_flushed: bool,
  flusher_replaces_in_poll: usize,
  flusher_spawn_deferred: bool,
  driver_clone: Option<D>,
  build: Option<std::sync::Arc<M::Build>>,
  observer: Option<std::sync::Arc<dyn Observer>>,
  places: Vec<Option<DriverPlace<W, D>>>,
  totals: Vec<MemberTotals>,
  pending_enlist: VecDeque<Member>,
  owed_fences: VecDeque<Member>,
  immediate_inputs: VecDeque<Input>,
  letting: Letting<W::Claim, D>,
  untaken_errors: Vec<BuildFailure<M::Error>>,
  finished: bool,
  #[cfg(all(feature = "test-util", not(loom)))]
  stepper: Option<std::sync::Arc<crate::stepper::Core>>,
  #[cfg(feature = "replay")]
  tape: Option<Tape>,
  _mode: PhantomData<fn() -> M>,
}

impl<R: RuntimeLite, M: DriverMode<W>, W: Ways, D> Driver<R, M, W, D> {
  /// Closes the team's ways, so that whatever is sent from now on is refused. What a waker
  /// panicked with goes to the lists.
  fn close_way(&mut self, caught: &mut Vec<Caught>) {
    let Some(way) = self.way.as_ref() else {
      return;
    };
    let mut payloads = Vec::new();
    way.close(
      &mut payloads,
      &mut OnDrop {
        record: &self.record,
        lends: &self.lends,
        letting: &mut self.letting,
        caught,
      },
    );
    self.letting.payloads.append(&mut payloads);
  }

  /// Abandons the team's ways: the team goes with no finish.
  fn abandon(&mut self, caught: &mut Vec<Caught>) {
    if let Some(way) = self.way.as_ref() {
      way.abandon(&mut OnDrop {
        record: &self.record,
        lends: &self.lends,
        letting: &mut self.letting,
        caught,
      });
    }
  }

  /// Closes the cells of every generation that is still open, through [`Reach::close_cells`]. The
  /// places stay: one may hold the last of its generation's claims, whose drop settles what rests
  /// there and lets its origins go, and a teardown answers its callers before that.
  fn close_places(&mut self, caught: &mut Vec<Caught>) {
    let Some(way) = self.way.as_ref() else {
      return;
    };
    for place in self.places.iter_mut().flatten() {
      if !place.closed {
        place.reach.close_cells(way, &mut self.letting, caught);
        place.closed = true;
      }
    }
  }

  /// Closes the shared flusher, late-marks, and late-lends cells into `self.letting` without
  /// running caller destructors yet, placing the flusher clone ahead of other clones. The late
  /// lends that are left are settled here: a reply waits for no destructor.
  fn close_shared_cells(&mut self, caught: &mut Vec<Caught>) {
    if let Some(clone) = self.flusher.cell().close() {
      self.letting.clones.insert(0, clone);
    }
    self.letting.leave_marks(self.late.close());
    self.letting.lends.extend(self.lends.close());
    self.letting.settle(&self.record.tally, caught);
  }

  /// Lets the places go, whose last claims are settled where they rest; then destroys all collected
  /// caller values in [`Guard`]'s order (reporting panics to the observer when still present), then
  /// drops what the team's producers share, and the facts' channel, under catches.
  fn drop_collected(&mut self, caught: Vec<Caught>) {
    self.places.clear();
    let last = self.way.take().map(|way| {
      let Ends { channel, last } = way.end();
      self.letting.spend(channel);
      last
    });
    if let Some(clone) = self.driver_clone.take() {
      self.letting.clones.push(clone);
    }
    if let Some(observer) = self.observer.take() {
      for item in caught {
        let call = item.call;
        let payload = item.into_payload();
        let panicked = CallbackPanic::read(call, &*payload);
        self.letting.payloads.push(payload);
        tell_keeping(
          &*observer,
          &Event::CallbackPanicked(panicked),
          &mut self.letting.payloads,
        );
      }
      let guard = Guard::new(
        mem::take(&mut self.letting),
        mem::take(&mut self.untaken_errors),
        self.build.take(),
        observer,
      );
      drop(guard);
    } else {
      for item in caught {
        dispose(item.into_payload());
      }
      drop(mem::take(&mut self.letting));
      self.untaken_errors.drain(..).for_each(discard);
      if let Some(build) = self.build.take() {
        discard(build);
      }
    }
    if let Some(last) = last {
      discard(last);
    }
    if let Some(facts) = self.facts_tx.take() {
      discard(facts);
    }
    if let Some(facts) = self.facts_rx.take() {
      discard(facts);
    }
  }
}

impl<R: RuntimeLite, M: DriverMode<W>, W: Ways, D> Drop for Driver<R, M, W, D> {
  /// Never unwinds: if the supervisor's future is dropped unpolled or cancelled mid-run, every
  /// caller-owned value is let go in `Guard`'s order (downstream clones first, observer last),
  /// each under a catch of its own.
  fn drop(&mut self) {
    if self.finished {
      return;
    }
    // Handles on other teams' inputs, which go first here too.
    self.services.close();
    let mut caught = Vec::new();
    self.close_places(&mut caught);
    self.abandon(&mut caught);
    self.close_shared_cells(&mut caught);
    self.drop_collected(caught);
  }
}

impl<R, M, W, D> Driver<R, M, W, D>
where
  R: RuntimeLite,
  M: DriverMode<W>,
  W: Ways,
  D: Downstream<<W::Claim as Claim>::Origin, M::Output>,
{
  pub(crate) fn new(config: DriverConfig<R, M, W, D>) -> Self {
    #[cfg(feature = "replay")]
    if let Some(tape) = &config.tape {
      tape.launched(Launch::of(config.supervisor.taped()));
    }
    let width = config.supervisor.width();
    let places = (0..width).map(|_| None).collect();
    let totals = (0..width).map(|_| MemberTotals::default()).collect();
    Self {
      launch: config.launch,
      team_options: config.team_options,
      supervisor: config.supervisor,
      initial_actions: config.initial_actions,
      timers: Timers::new(),
      facts_tx: Held::new(config.facts_tx),
      facts_rx: Held::new(config.facts_rx),
      way: Some(config.way),
      quarantine: config.quarantine,
      record: config.record,
      late: config.late,
      lends: config.lends,
      flusher: config.flusher,
      services: config.services,
      flusher_generation: None,
      flusher_ended: true,
      flusher_flushed: false,
      flusher_replaces_in_poll: 0,
      flusher_spawn_deferred: false,
      driver_clone: Some(config.driver_clone),
      build: Some(config.build),
      observer: Some(config.observer),
      places,
      totals,
      pending_enlist: VecDeque::new(),
      owed_fences: VecDeque::new(),
      immediate_inputs: VecDeque::new(),
      letting: Letting::default(),
      untaken_errors: Vec::new(),
      finished: false,
      #[cfg(all(feature = "test-util", not(loom)))]
      stepper: config.stepper,
      #[cfg(feature = "replay")]
      tape: config.tape,
      _mode: config.mode,
    }
  }

  /// Reads the team's monotonic clock (nanoseconds since launch) once.
  fn now(&self) -> Moment {
    let elapsed =
      <R::Instant as agnostic_lite::time::Instant>::now().saturating_duration_since(self.launch);
    Moment::from_nanos(u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX))
  }

  /// Tells `event` to the team's observer, keeping any panic payloads for the guard.
  fn tell_event(&mut self, event: &Event) {
    if let Some(observer) = self.observer.as_ref() {
      tell_keeping(&**observer, event, &mut self.letting.payloads);
    }
  }

  /// Tells each caught panic to the observer, keeping its payload for the guard.
  fn tell_caught(&mut self, caught: Vec<Caught>) {
    for item in caught {
      let call = item.call;
      let payload = item.into_payload();
      let panicked = CallbackPanic::read(call, &*payload);
      self.letting.payloads.push(payload);
      self.tell_event(&Event::CallbackPanicked(panicked));
    }
  }

  /// Hands everything let go so far to a blocking task, ended by `detach()`.
  fn hand_over(&mut self) {
    if self.letting.is_empty() && self.untaken_errors.is_empty() {
      return;
    }
    let Some(observer) = self.observer.as_ref() else {
      return;
    };
    let guard = Guard::new(
      mem::take(&mut self.letting),
      mem::take(&mut self.untaken_errors),
      None::<std::sync::Arc<M::Build>>,
      std::sync::Arc::clone(observer),
    );
    drop_on_the_pool::<R, _>(guard, &**observer);
  }

  /// Tells a panic of one of the runtime's doors, or of a wake that a reply made, as a `Waker`'s,
  /// and keeps its payload for the guard.
  fn tell_runtime(&mut self, payload: Box<dyn Any + Send>) {
    self.tell_caught(vec![Caught::new(CallbackKind::Waker, payload)]);
  }

  /// Sets the runtime's timer to `instant`: the one that stands is reset; and where none does, or
  /// its reset panicked, one is made. Answers whether a timer is set.
  ///
  /// A timer is another party's code: each call of it is made under a catch, and what one panicked
  /// with is told. One that cannot be made is not asked for again and again: its caller decides.
  fn set_timer(&mut self, timer: &mut Pinned<'_, R::Sleep>, instant: R::Instant) -> bool {
    if let Some(standing) = timer.future() {
      // The closure resets the pinned timer alone: one that unwinds is let go below, whole or not.
      let Err(payload) = catch_unwind(AssertUnwindSafe(|| standing.reset(instant))) else {
        return true;
      };
      self.tell_runtime(payload);
      self.let_timer_go(timer);
    }
    // The closure makes a timer, and touches nothing of the crate's.
    match catch_unwind(AssertUnwindSafe(|| R::sleep_until(instant))) {
      Ok(fresh) => {
        timer.fill(fresh);
        true
      }
      Err(payload) => {
        self.tell_runtime(payload);
        false
      }
    }
  }

  /// Lets the runtime's timer go, where one stands, under a catch; what its drop panicked with is
  /// told.
  fn let_timer_go(&mut self, timer: &mut Pinned<'_, R::Sleep>) {
    let mut left = Vec::new();
    timer.let_go_into(&mut left);
    for payload in left.into_iter().filter_map(Held::into_inner) {
      self.tell_runtime(payload);
    }
  }

  /// The runtime sets no timer: nobody is left to time a stall, a rebuild, a deadline or a grace.
  /// The team stops as at an aborting stop that gives no grace, and one that aborts already ends its
  /// grace, whether a timer was armed for it or not. So the team is finished, whatever its phase.
  fn stop_untimed(&mut self, frame: &mut DriverFrame<M, W, R>) {
    let now = self.now();
    let stop = Input::Stop {
      stopping: Stopping::Aborting,
      limit: None,
      grace: None,
    };
    self.feed(now, stop, frame);
    self.feed(now, Input::Fired(Timer::Grace), frame);
  }

  /// Writes the current supervisor state into the record's published snapshot rows, in place: the
  /// rows were allocated once, at the launch.
  fn publish(&self, now: Moment) {
    self.record.publish(|published| {
      published.phase = self.supervisor.phase();
      published.stall_timeout = self.supervisor.stall_timeout();
      published.build_timeout = self.supervisor.build_timeout();
      published.detached = self.supervisor.detached();
      published.members.clear();
      published
        .members
        .extend((0..self.supervisor.width()).map(|at| self.row(at, now)));
    });
  }

  /// The published row of the member at `at`.
  fn row(&self, at: usize, now: Moment) -> PublishedMember {
    let index = MemberIndex::new(u32::try_from(at).unwrap_or(0));
    let totals = &self.totals[at];
    let (cur_turns, cur_items) = self.places[at].as_ref().map_or((0, 0), |place| {
      (place.reach.words().turns(), place.reach.words().items())
    });
    let busy_share = if totals.samples_total == 0 {
      0.0
    } else {
      totals.samples_working as f64 / totals.samples_total as f64
    };
    PublishedMember {
      state: self.supervisor.state(index),
      built: self.supervisor.is_built(index),
      generation: self.supervisor.generation(index),
      turns: totals.prior_turns.saturating_add(cur_turns),
      items: totals.prior_items.saturating_add(cur_items),
      losses: totals.losses,
      consecutive_losses: self.supervisor.consecutive_losses(index),
      in_hand: self.supervisor.in_hand(index),
      activity: self.supervisor.activity(index),
      since: self.supervisor.since(index, now),
      turn_for: self.supervisor.turn_for(index),
      busy_share,
      last_loss: totals.last_loss.clone(),
      woken_for: self.supervisor.woken_for(index, now),
      in_poll_for: self.supervisor.in_poll_for(index, now),
    }
  }

  /// Runs the supervisor driver task to completion, with `frame` held ahead of `driver` in the
  /// future's state.
  pub(crate) async fn run_framed(mut framed: FramedDriver<R, M, W, D>) {
    framed.driver.run(&mut framed.frame).await;
  }

  async fn run(&mut self, frame: &mut DriverFrame<M, W, R>) {
    let initial = mem::take(&mut self.initial_actions);
    self.run_actions(Moment::from_nanos(0), initial, frame);
    self.drain_owed_and_immediate(Moment::from_nanos(0), frame);
    if !self.finished {
      self.publish(Moment::from_nanos(0));
      self.hand_over();
    }

    let timer = pin!(None::<R::Sleep>);
    let mut timer = Pinned::new(timer);
    let mut timer_at: Option<R::Instant> = None;
    // Whether the runtime sets a timer when it is asked: once it does not, facts alone end the team.
    let mut is_timed = true;
    // Whether a poll that panicked ended the last race.
    let mut panicked = false;

    while !self.finished {
      if self.flusher_spawn_deferred && self.timers.deadline(self.launch).is_none() {
        yield_once().await;
        self.flusher_replaces_in_poll = 0;
        self.flusher_spawn_deferred = false;
        self.spawn_flusher(frame);
        if !self.finished {
          self.hand_over();
        }
      }
      let deadline = self.timers.deadline(self.launch).filter(|_| is_timed);
      if let Some(instant) = deadline
        && timer_at != Some(instant)
      {
        is_timed = self.set_timer(&mut timer, instant);
        if !is_timed {
          self.stop_untimed(frame);
          continue;
        }
        timer_at = Some(instant);
      }
      let Some(facts_rx) = self.facts_rx.get_mut() else {
        break;
      };
      let (raced, yielded) = if deadline.is_some()
        && let Some(sleep) = timer.future()
      {
        track_yield(park::race(facts_rx.recv(), sleep)).await
      } else {
        track_yield(park::race(facts_rx.recv(), pending::<R::Instant>())).await
      };
      if yielded {
        self.flusher_replaces_in_poll = 0;
      }

      for left in raced.left {
        if let Some(payload) = left.into_inner() {
          self.tell_runtime(payload);
        }
      }

      let panicked_before = mem::replace(&mut panicked, raced.raced.is_err());
      let now = self.now();
      match raced.raced {
        Ok(Raced::First(Ok(fact))) => {
          self.note_fact(&fact, frame);
          self.feed(now, Input::Fact(fact), frame);
          self.drain_facts(now, frame);
          self.fire_due(now, frame);
        }
        Ok(Raced::First(Err(_))) => {
          self.fire_due(now, frame);
          if !is_timed || self.timers.deadline(self.launch).is_none() {
            break;
          }
        }
        Ok(Raced::Second(_)) => {
          timer_at = None;
          self.drain_facts(now, frame);
          self.fire_due(now, frame);
        }
        Err(payload) => {
          timer_at = None;
          if let Some(payload) = payload.into_inner() {
            self.tell_runtime(payload);
          }
          // The timer may be what panicked: it is not polled again, and the next race has another.
          self.let_timer_go(&mut timer);
          if panicked_before && !yielded {
            // This race had that other one, and ended at its first poll: nothing can be waited for.
            is_timed = false;
            self.stop_untimed(frame);
          } else {
            self.drain_facts(now, frame);
            self.fire_due(now, frame);
          }
        }
      }

      if !self.finished {
        self.hand_over();
      }
    }
  }

  /// Notes flusher end/flush facts and detaches task handles on member end facts before handing
  /// them to the supervisor.
  fn note_fact(&mut self, fact: &Fact, frame: &mut DriverFrame<M, W, R>) {
    match *fact {
      Fact::Flushed(generation) => {
        if self.flusher_generation == Some(generation) {
          self.flusher_ended = true;
          self.flusher_flushed = true;
        }
      }
      Fact::FlusherEnded(generation) => {
        if self.flusher_generation == Some(generation) {
          self.flusher_ended = true;
        }
      }
      Fact::Unbuilt(member, _)
      | Fact::Lost { member, .. }
      | Fact::Crashed(member)
      | Fact::Late(member)
      | Fact::Exited { member, .. } => self.detach_member_handle(member, frame),
      Fact::Built(_) | Fact::Recovered { .. } => {}
    }
  }

  /// Ends `member`'s task handle by `detach()`, if it is still the standing handle for that slot.
  fn detach_member_handle(&mut self, member: Member, frame: &mut DriverFrame<M, W, R>) {
    let at = member.index().get() as usize;
    if let Some(slot) = frame.member_handles.get_mut(at)
      && slot
        .as_ref()
        .is_some_and(|(generation, _)| *generation == member.generation())
      && let Some((_, handle)) = slot.take()
      && let Err(payload) = catch_unwind(AssertUnwindSafe(move || handle.detach()))
    {
      self.tell_runtime(payload);
    }
  }

  /// Aborts the task behind `handle`, under a catch. A runtime whose `abort` drops a parked future
  /// at once runs that task's destructors here, on the supervisor's task.
  fn abort(&mut self, handle: TaskHandle<R>) {
    // The closure owns the handle alone; the runtime's own code runs inside.
    if let Err(payload) = catch_unwind(AssertUnwindSafe(move || handle.abort())) {
      self.tell_runtime(payload);
    }
  }

  /// Ends `member`'s task by `abort()`, if its handle is still the standing one for that slot.
  fn cancel_member(&mut self, member: Member, frame: &mut DriverFrame<M, W, R>) {
    let at = member.index().get() as usize;
    if let Some(slot) = frame.member_handles.get_mut(at)
      && slot
        .as_ref()
        .is_some_and(|(generation, _)| *generation == member.generation())
      && let Some((_, handle)) = slot.take()
    {
      self.abort(handle);
    }
  }

  /// Drains all facts currently queued in `facts_rx`, oldest first, before any timer.
  fn drain_facts(&mut self, now: Moment, frame: &mut DriverFrame<M, W, R>) {
    while !self.finished {
      let Some(facts_rx) = self.facts_rx.get_mut() else {
        break;
      };
      match facts_rx.try_recv() {
        Ok(fact) => {
          self.note_fact(&fact, frame);
          self.feed(now, Input::Fact(fact), frame);
        }
        Err(_) => break,
      }
    }
  }

  /// Fires every armed timer whose moment has arrived (`moment <= now`), earliest first.
  fn fire_due(&mut self, now: Moment, frame: &mut DriverFrame<M, W, R>) {
    while !self.finished {
      let Some((timer, moment)) = self.timers.next_due(now) else {
        break;
      };
      let fired_at = now.max(moment);
      match timer {
        Timer::Sample => self.run_sample(fired_at, frame),
        Timer::Rebuild(_) | Timer::BuildTimeout(_) | Timer::Deadline | Timer::Grace => {
          self.feed(fired_at, Input::Fired(timer), frame);
        }
      }
    }
  }

  /// Runs one complete sample tick at `now`: `Fired(Sample)`, then `Stop`, then each live
  /// `Changed`, then `Sampled`.
  fn run_sample(&mut self, now: Moment, frame: &mut DriverFrame<M, W, R>) {
    self.feed(now, Input::Fired(Timer::Sample), frame);
    if self.finished {
      return;
    }
    if let Some(raised) = self.record.stop.take() {
      self.feed(
        now,
        Input::Stop {
          stopping: raised.stopping,
          limit: raised.limit,
          grace: raised.grace,
        },
        frame,
      );
      if self.finished {
        return;
      }
    }
    let changes: Vec<Change> = self.record.changes.take().collect();
    for change in changes {
      self.feed(now, Input::Changed(change), frame);
      if self.finished {
        return;
      }
    }
    if self.flusher_spawn_deferred {
      self.flusher_replaces_in_poll = 0;
      self.flusher_spawn_deferred = false;
      self.spawn_flusher(frame);
    }
    let input = self.take_sample();
    self.feed(now, input, frame);
  }

  /// Retries the flusher's first clone if needed, samples every live member, and builds
  /// `Input::Sampled`.
  fn take_sample(&mut self) -> Input {
    let mut caught = Vec::new();
    let filled = self.driver_clone.as_ref().is_some_and(|driver| {
      flusher::first_clone(&self.flusher, &self.record, || driver.clone(), &mut caught)
    });
    if filled {
      self.enlist_pending();
    }
    let downstream_faults = u32::try_from(self.record.faults()).unwrap_or(u32::MAX);
    let width = self.supervisor.width();
    let mut members = Vec::with_capacity(width);
    for at in 0..width {
      let index = MemberIndex::new(u32::try_from(at).unwrap_or(0));
      let generation = self.supervisor.generation(index);
      if !matches!(
        self.supervisor.state(index),
        MemberState::Serving | MemberState::Leaving
      ) {
        continue;
      }
      let Some(place) = self.places[at].as_ref() else {
        continue;
      };
      if place.reach.member().generation() != generation {
        continue;
      }
      let turns = place.reach.words().works();
      let Some(way) = self.way.as_ref() else {
        continue;
      };
      let sampled = place.reach.sample(
        way,
        turns,
        D::clone,
        &self.late,
        &mut OnDriver::<_, _, M::Output>::new(
          self.driver_clone.as_mut(),
          TeamWords {
            flusher: self.flusher.waker(),
            record: &self.record,
            lends: &self.lends,
          },
          &mut self.letting,
          &mut caught,
        ),
      );
      self.totals[at].samples_total = self.totals[at].samples_total.saturating_add(1);
      if sampled.heartbeat.activity == Activity::Working {
        self.totals[at].samples_working = self.totals[at].samples_working.saturating_add(1);
      }
      members.push(sampled);
    }
    self.tell_caught(caught);
    let flusher = if self.flusher_ended {
      None
    } else {
      self.flusher.sampled()
    };
    Input::Sampled {
      members,
      flusher,
      downstream_faults,
    }
  }

  /// The supervisor's answer to `input`; where the team was handed a tape, `input` is written to
  /// it first.
  fn decide(&mut self, now: Moment, input: Input) -> Vec<Action> {
    #[cfg(feature = "replay")]
    if let Some(tape) = &self.tape {
      tape.heard(now, &input);
    }
    self.supervisor.handle(now, input)
  }

  /// Feeds one input to the supervisor, runs all resulting actions, drains any owed `Fenced` and
  /// immediate inputs in order, and publishes the updated snapshot rows.
  fn feed(&mut self, now: Moment, input: Input, frame: &mut DriverFrame<M, W, R>) {
    if self.finished {
      return;
    }
    let actions = self.decide(now, input);
    self.run_actions(now, actions, frame);
    self.drain_owed_and_immediate(now, frame);
    if !self.finished {
      self.publish(now);
    }
  }

  /// Runs every owed `Fenced` first, then any immediate input produced by an action (such as a
  /// failed spawn), before returning to the next fact or timer.
  fn drain_owed_and_immediate(&mut self, now: Moment, frame: &mut DriverFrame<M, W, R>) {
    while !self.finished {
      if let Some(member) = self.owed_fences.pop_front() {
        let actions = self.decide(now, Input::Fenced(member));
        self.run_actions(now, actions, frame);
        continue;
      }
      if let Some(input) = self.immediate_inputs.pop_front() {
        let actions = self.decide(now, input);
        self.run_actions(now, actions, frame);
        continue;
      }
      break;
    }
  }

  /// Runs each action returned by the supervisor, in order, but for the cancels, which run last:
  /// an `abort` may run a member's destructors at once, and what the other actions settle, tell and
  /// wake does not wait for them. A finish aborts every task that is left itself, once it has
  /// answered.
  fn run_actions(&mut self, now: Moment, actions: Vec<Action>, frame: &mut DriverFrame<M, W, R>) {
    let mut cancels = Vec::new();
    for action in actions {
      if let Action::Cancel(member) = action {
        cancels.push(member);
        continue;
      }
      self.act(now, action, frame);
      if self.finished {
        break;
      }
    }
    for member in cancels {
      self.cancel_member(member, frame);
    }
  }

  fn spawn(&mut self, member: Member, frame: &mut DriverFrame<M, W, R>) {
    let at = member.index().get() as usize;
    if at >= self.places.len() {
      return;
    }
    if let Some(old) = self.places[at].take() {
      self.totals[at].prior_turns = self.totals[at]
        .prior_turns
        .saturating_add(old.reach.words().turns());
      self.totals[at].prior_items = self.totals[at]
        .prior_items
        .saturating_add(old.reach.words().items());
    }

    let (Some(way), Some(build), Some(observer), Some(facts)) = (
      self.way.as_ref(),
      self.build.as_ref().cloned(),
      self.observer.as_ref().cloned(),
      self.facts_tx.get().cloned(),
    ) else {
      if let Some(slot) = frame.stops.get_mut(at) {
        *slot = None;
      }
      return;
    };
    let launch_error = if member.generation().is_first() {
      frame.launch_slots.get(at).cloned()
    } else {
      None
    };

    let spawned = M::spawn::<R, D>(
      member,
      &self.team_options,
      way,
      Arc::clone(&self.services),
      Arc::clone(&self.quarantine),
      self.flusher.waker().clone(),
      Arc::clone(&self.late),
      Arc::clone(&self.lends),
      Arc::clone(&self.record),
      facts,
      observer,
      build,
      launch_error,
      #[cfg(all(feature = "test-util", not(loom)))]
      self.stepper.as_ref(),
    );

    match spawned {
      Ok((reach, handle)) => {
        if let Some(slot) = frame.stops.get_mut(at) {
          *slot = Some(Arc::clone(reach.words()));
        }
        self.places[at] = Some(DriverPlace {
          reach,
          enlisted: false,
          closed: false,
        });
        if let Some(handle) = handle
          && let Some(slot) = frame.member_handles.get_mut(at)
          && let Some((_, previous)) = slot.replace((member.generation(), handle))
        {
          self.abort(previous);
        }
      }
      Err(SpawnError::Io(error)) => {
        if let Some(slot) = frame.stops.get_mut(at) {
          *slot = None;
        }
        self.record_spawn_failure(member, error, frame);
      }
      Err(SpawnError::Panicked { error, payload }) => {
        if let Some(slot) = frame.stops.get_mut(at) {
          *slot = None;
        }
        self.letting.payloads.push(payload);
        self.record_spawn_failure(member, error, frame);
      }
    }
  }

  /// Stores a spawn `io::Error` into the launch slot (for generation 0) and queues the immediate
  /// failure input for the supervisor (`Input::Unspawned` for threads; `Input::Fact(Fact::Crashed)`
  /// for tasks, whose supervisor state machine treats `Unspawned` as thread-only).
  fn record_spawn_failure(
    &mut self,
    member: Member,
    error: std::io::Error,
    frame: &mut DriverFrame<M, W, R>,
  ) {
    let reason = Utf8Bytes::from(error.to_string());
    let at = member.index().get() as usize;
    if member.generation().is_first()
      && let Some(slot) = frame.launch_slots.get(at)
      && let Some(returned) = slot.put(BuildFailure::Thread(error))
    {
      self.untaken_errors.push(returned);
    }
    let input = match M::kind() {
      MemberKind::Thread => Input::Unspawned { member, reason },
      MemberKind::Task => Input::Fact(Fact::Crashed(member)),
    };
    self.immediate_inputs.push_back(input);
  }

  /// Defers enlistment while the flusher's cell holds no clone yet; otherwise enlists `member`.
  fn enlist(&mut self, member: Member) {
    if self.flusher.cell().is_never_filled() {
      if !self.pending_enlist.contains(&member) {
        self.pending_enlist.push_back(member);
      }
      return;
    }
    self.enlist_now(member);
  }

  /// Retries every deferred enlistment once the flusher holds its first clone.
  fn enlist_pending(&mut self) {
    while let Some(member) = self.pending_enlist.pop_front() {
      if self.flusher.cell().is_never_filled() {
        self.pending_enlist.push_front(member);
        break;
      }
      self.enlist_now(member);
    }
  }

  /// Enlists `member` over a clone of the driver's downstream, made under a catch.
  fn enlist_now(&mut self, member: Member) {
    let at = member.index().get() as usize;
    let Some(place) = self.places.get_mut(at).and_then(Option::as_mut) else {
      return;
    };
    if place.reach.member() != member || place.closed || place.enlisted {
      return;
    }
    let (Some(driver), Some(way)) = (self.driver_clone.as_ref(), self.way.as_ref()) else {
      return;
    };
    let mut caught = Vec::new();
    // The closure clones the caller's downstream alone; no crate state is mutated.
    match catch_unwind(AssertUnwindSafe(|| driver.clone())) {
      Ok(clone) => {
        let enlisted = place.reach.enlist(
          way,
          self.flusher.cell(),
          clone,
          &mut OnDriver::<_, _, M::Output>::new(
            self.driver_clone.as_mut(),
            TeamWords {
              flusher: self.flusher.waker(),
              record: &self.record,
              lends: &self.lends,
            },
            &mut self.letting,
            &mut caught,
          ),
        );
        if matches!(enlisted, Enlisted::Done) {
          place.enlisted = true;
        }
      }
      Err(payload) => {
        caught.push(Caught::new(CallbackKind::Clone, payload));
        place.reach.enlist_failed(way, &self.record, &mut caught);
      }
    }
    self.tell_caught(caught);
  }

  fn reclaim(&mut self, member: Member, outcome: Option<Unanswered<Infallible>>) {
    let at = member.index().get() as usize;
    let Some(place) = self.places.get_mut(at).and_then(Option::as_mut) else {
      return;
    };
    if place.reach.member() != member {
      return;
    }
    let (Some(driver), Some(way)) = (self.driver_clone.as_mut(), self.way.as_ref()) else {
      return;
    };
    let mut caught = Vec::new();
    let Reclaimed { defect, reassigned } = place.reach.reclaim(
      way,
      outcome,
      &mut OnDriver::<_, _, M::Output>::new(
        Some(driver),
        TeamWords {
          flusher: self.flusher.waker(),
          record: &self.record,
          lends: &self.lends,
        },
        &mut self.letting,
        &mut caught,
      ),
    );
    place.closed = true;
    self.pending_enlist.retain(|&pending| pending != member);
    self.tell_caught(caught);
    if let Some(what) = defect {
      self.tell_event(&Event::Defect(Defect::new(what)));
    }
    self.tell_reassigned(reassigned);
  }

  /// Tells what became of a member's streams, where one was handed off or displaced.
  fn tell_reassigned(&mut self, reassigned: Option<Reassignment>) {
    if let Some(reassigned) = reassigned
      && (reassigned.handed_off() > 0 || reassigned.displaced() > 0)
    {
      self.tell_event(&Event::Reassigned(reassigned));
    }
  }

  /// Passes on what `member`'s waits had parked through [`Reach::pass_on`].
  fn pass_on(&mut self, member: Member, standing: Standing) {
    let at = member.index().get() as usize;
    let Some(place) = self.places.get(at).and_then(Option::as_ref) else {
      return;
    };
    if place.reach.member() != member {
      return;
    }
    let (Some(driver), Some(way)) = (self.driver_clone.as_mut(), self.way.as_ref()) else {
      return;
    };
    let mut caught = Vec::new();
    let reassigned = place.reach.pass_on(
      way,
      standing,
      D::clone,
      &mut OnDriver::<_, _, M::Output>::new(
        Some(driver),
        TeamWords {
          flusher: self.flusher.waker(),
          record: &self.record,
          lends: &self.lends,
        },
        &mut self.letting,
        &mut caught,
      ),
    );
    self.tell_caught(caught);
    self.tell_reassigned(reassigned);
  }

  /// Raises the flusher's flag, taking a fresh clone first if `last` and the cell was never filled.
  fn flush(&mut self, last: bool) {
    let mut caught = Vec::new();
    if last {
      if let Some(driver) = self.driver_clone.as_ref() {
        flusher::last_flush(&self.flusher, &self.record, || driver.clone(), &mut caught);
      } else {
        self.flusher.flush(true, &mut caught);
      }
    } else {
      self.flusher.flush(false, &mut caught);
    }
    self.tell_caught(caught);
  }

  /// Advances the flusher generation, fills its first clone if needed, aborts any prior flusher
  /// handle, and spawns the new flusher task on `R`.
  fn spawn_flusher(&mut self, frame: &mut DriverFrame<M, W, R>) {
    if self.flusher_replaces_in_poll >= MAX_FLUSHER_REPLACES_PER_POLL {
      self.flusher_spawn_deferred = true;
      return;
    }
    self.flusher_replaces_in_poll += 1;
    self.flusher_spawn_deferred = false;
    let mut caught = Vec::new();
    // The supervisor counts the flusher's generations too. The two counts agree only while at most
    // one spawn is put off: a second road that puts one off needs a generation in the action.
    let generation = self.flusher.advance(&mut caught);
    let filled = self.driver_clone.as_ref().is_some_and(|driver| {
      flusher::first_clone(&self.flusher, &self.record, || driver.clone(), &mut caught)
    });
    self.tell_caught(caught);
    if filled {
      self.enlist_pending();
    }
    let Some(generation) = generation else {
      return;
    };
    self.flusher_generation = Some(generation);
    self.flusher_ended = false;
    self.flusher_flushed = false;
    if let Some(previous) = frame.flusher_handle.take() {
      self.abort(previous);
    }

    let (Some(facts), Some(observer)) = (self.facts_tx.get().cloned(), self.observer.as_ref())
    else {
      return;
    };
    match flusher::spawn_task::<R, W::Claim, M::Output, D>(
      Arc::clone(&self.flusher),
      generation,
      Arc::clone(&self.late),
      Arc::clone(&self.lends),
      Arc::clone(&self.record),
      facts,
      observer,
    ) {
      Ok(handle) => frame.flusher_handle = Some(handle),
      Err(payload) => {
        self.tell_runtime(payload);
        self.flusher_ended = true;
      }
    }
  }

  /// Runs `act` of the team's ways, over a runner that tells on the driver's own clone; then tells
  /// what a caller's code panicked with.
  fn on_way(&mut self, act: impl FnOnce(&W, &mut OnDriver<'_, W::Claim, D, M::Output>)) {
    let mut caught = Vec::new();
    if let Some(way) = self.way.as_ref() {
      act(
        way,
        &mut OnDriver::new(
          self.driver_clone.as_mut(),
          TeamWords {
            flusher: self.flusher.waker(),
            record: &self.record,
            lends: &self.lends,
          },
          &mut self.letting,
          &mut caught,
        ),
      );
    }
    self.tell_caught(caught);
  }

  /// Nothing more comes in through the team's ways.
  fn close(&mut self) {
    let mut payloads = Vec::new();
    self.on_way(|way, acts| way.close(&mut payloads, acts));
    self.letting.payloads.append(&mut payloads);
  }

  /// Sweeps whatever is still queued: each item is settled with `outcome`, and its `settled` mark is
  /// told on the driver's own clone.
  fn sweep(&mut self, outcome: &Unanswered<Infallible>) {
    self.on_way(|way, acts| {
      way.sweep(outcome, acts);
      wake_caught(acts.team.flusher, acts.caught);
    });
  }

  /// Resolves the launch as staffed after publishing the running snapshot rows, moving any stray
  /// launch errors to the guard.
  fn staff(&mut self, now: Moment, frame: &mut DriverFrame<M, W, R>) {
    for slot in &frame.launch_slots {
      if let Some(error) = slot.close_and_take() {
        self.untaken_errors.push(error);
      }
    }
    self.publish(now);
    if let Some(tx) = frame.launch_tx.take()
      && let Err(payload) = catch_unwind(AssertUnwindSafe(move || {
        let _ = tx.send(Ok(()));
      }))
    {
      self.tell_runtime(payload);
    }
  }

  /// Resolves the launch as refused for `index`, closing the service cell before delivering the
  /// refusal, and keeping its typed failure while handing all other members' untaken launch errors
  /// (and any rejected send's error) to the guard.
  fn unstaff(&mut self, index: MemberIndex, frame: &mut DriverFrame<M, W, R>) {
    // Handles on other teams' inputs: they go before the refusal is delivered, so that whoever
    // reads it finds those teams' ends of input raised.
    self.services.close();
    let at = index.get() as usize;
    let failure = if let Some(limit) = self
      .totals
      .get_mut(at)
      .and_then(|totals| totals.launch_timed_out.take())
    {
      if let Some(slot) = frame.launch_slots.get(at)
        && let Some(error) = slot.close_and_take()
      {
        self.untaken_errors.push(error);
      }
      BuildFailure::TimedOut(limit)
    } else if let Some(error) = frame
      .launch_slots
      .get(at)
      .and_then(|slot| slot.close_and_take())
    {
      error
    } else {
      BuildFailure::Thread(std::io::Error::other("member did not build during launch"))
    };
    for (pos, slot) in frame.launch_slots.iter().enumerate() {
      if pos != at
        && let Some(error) = slot.close_and_take()
      {
        self.untaken_errors.push(error);
      }
    }
    if let Some(tx) = frame.launch_tx.take() {
      let unstaffed = Unstaffed::new(LaunchFailure::Member(MemberFailure::new(index, failure)));
      match catch_unwind(AssertUnwindSafe(move || tx.send(Err(Held::new(unstaffed))))) {
        Ok(Ok(())) | Ok(Err(Ok(()))) => {}
        Ok(Err(Err(returned))) => {
          if let Some(LaunchFailure::Member(member_failure)) =
            returned.into_inner().map(Unstaffed::into_cause)
          {
            self.untaken_errors.push(member_failure.into_cause());
          }
        }
        Err(payload) => {
          self.tell_runtime(payload);
        }
      }
    } else {
      self.untaken_errors.push(failure);
    }
  }

  /// Finishes the team: closes remaining state, releases member and flusher handles, ends the team's
  /// ways, tells `Stopped`, answers `shutdown`, lets the downstream's clones go,
  /// disarms the frame guard, and hands every other caller value (the observer last) to
  /// `R::spawn_blocking`.
  fn finish(&mut self, now: Moment, detached: usize, frame: &mut DriverFrame<M, W, R>) {
    // Handles on other teams' inputs, which go before anything else of this team's, its stop's
    // report included: a chain of teams that waits for its ends of input moves on.
    self.services.close();
    let mut caught = Vec::new();
    self.close_places(&mut caught);

    self.letting.leave_marks(self.late.close());
    // Settled here, with every other claim that the driver settles: a reply waits for no thread of
    // the blocking pool, and for no destructor that a guard runs there.
    self.letting.lends.extend(self.lends.close());
    self.letting.settle(&self.record.tally, &mut caught);
    self.tell_caught(caught);
    if let Some(clone) = self.driver_clone.take() {
      self.letting.clones.push(clone);
    }
    if let Some(clone) = self.flusher.cell().close() {
      self.letting.clones.push(clone);
    }
    for slot in &frame.launch_slots {
      if let Some(error) = slot.close_and_take() {
        self.untaken_errors.push(error);
      }
    }
    if let Some(tx) = frame.launch_tx.take()
      && let Err(payload) = catch_unwind(AssertUnwindSafe(move || drop(tx)))
    {
      self.tell_runtime(payload);
    }
    self.pending_enlist.clear();
    self.owed_fences.clear();
    self.immediate_inputs.clear();
    frame.stops.clear();

    let last = self.way.take().map(|way| {
      let Ends { channel, last } = way.end();
      // Each half goes under a catch of its own.
      drop(channel);
      last
    });
    if let Some(facts) = self.facts_tx.take() {
      discard(facts);
    }
    if let Some(facts) = self.facts_rx.take() {
      discard(facts);
    }

    let report = self.record.report(detached);
    self.tell_event(&Event::Stopped(report.clone()));
    self.publish(now);
    if let Some(tx) = frame.shutdown_tx.take()
      && let Err(payload) = catch_unwind(AssertUnwindSafe(move || {
        let _ = tx.send(report);
      }))
    {
      self.tell_runtime(payload);
    }
    // The report is out. The clones of the downstream go first, here, so that the node below sees
    // its producer's end, and whatever they hold of another team's goes back, with no wait for a
    // thread.
    let mut caught = Vec::new();
    for clone in mem::take(&mut self.letting.clones) {
      let_go(clone, CallbackKind::Drop, &mut caught);
    }
    self.tell_caught(caught);
    // A runtime whose `abort` drops a parked future at once runs that task's destructors here.
    for (_, handle) in mem::take(&mut frame.member_handles).into_iter().flatten() {
      self.abort(handle);
    }
    if let Some(handle) = frame.flusher_handle.take() {
      if self.flusher_flushed {
        if let Err(payload) = catch_unwind(AssertUnwindSafe(move || handle.detach())) {
          self.tell_runtime(payload);
        }
      } else {
        self.abort(handle);
      }
    }
    self.flusher_spawn_deferred = false;
    frame.active = false;
    self.finished = true;

    if let Some(observer) = self.observer.take() {
      let mut guard = Guard::new(
        mem::take(&mut self.letting),
        mem::take(&mut self.untaken_errors),
        self.build.take(),
        observer,
      );
      if let Some(last) = last {
        guard = guard.with_last(last);
      }
      // The guard holds the last of the observer. It is shared with its job, so that a panic of the
      // runtime's here is told through it where that job never took it.
      let guard = Arc::new(Mutex::new(Some(guard)));
      let job = Arc::clone(&guard);
      if let Err(payload) = catch_unwind(AssertUnwindSafe(move || {
        R::spawn_blocking(move || {
          // Taken out first: nothing of a caller's is dropped under the lock.
          let guard = lock(&job).take();
          drop(guard);
        })
        .detach();
      })) {
        let left = lock(&guard).take();
        match left {
          Some(guard) => {
            tell_guard_caught(&guard.observer, Caught::new(CallbackKind::Waker, payload));
          }
          None => dispose(payload),
        }
      }
    }
  }

  fn act(&mut self, now: Moment, action: Action, frame: &mut DriverFrame<M, W, R>) {
    match action {
      Action::Spawn(member) => self.spawn(member, frame),
      Action::Enlist(member) => self.enlist(member),
      Action::Arm(timer, at) => self.timers.arm(timer, at),
      Action::Disarm(timer) => self.timers.disarm(timer),
      Action::Fence { member, from } => {
        let at = member.index().get() as usize;
        if let Some(place) = self.places.get(at).and_then(Option::as_ref)
          && place.reach.member() == member
          && place.reach.fence(from)
        {
          if self.supervisor.phase() == Phase::Launching
            && member.generation().is_first()
            && let Some(totals) = self.totals.get_mut(at)
          {
            let limit = self.supervisor.build_limit(member.index());
            totals.launch_timed_out = Some(limit);
          }
          self.owed_fences.push_back(member);
        }
      }
      Action::Reclaim { member, outcome } => self.reclaim(member, outcome),
      Action::PassOn { member, standing } => self.pass_on(member, standing),
      Action::Flush { last } => self.flush(last),
      Action::SpawnFlusher => self.spawn_flusher(frame),
      Action::Cancel(member) => self.cancel_member(member, frame),
      Action::Signal(member) => {
        let at = member.index().get() as usize;
        if let Some(place) = self.places.get(at).and_then(Option::as_ref)
          && place.reach.member() == member
        {
          let mut caught = Vec::new();
          place.reach.signal(&mut caught);
          self.tell_caught(caught);
        }
      }
      Action::Refuse(outcome) => self.record.refuse(outcome),
      Action::Close => self.close(),
      Action::Sweep(outcome) => self.sweep(&outcome),
      Action::Tell(event) => {
        if let Event::Lost(ref report) = event {
          let at = report.loss().member().index().get() as usize;
          if let Some(totals) = self.totals.get_mut(at) {
            totals.losses = totals.losses.saturating_add(1);
            totals.last_loss = Some(report.loss().clone());
          }
        }
        self.tell_event(&event);
      }
      Action::Staff => self.staff(now, frame),
      Action::Unstaff(index) => self.unstaff(index, frame),
      Action::Finish { detached } => self.finish(now, detached, frame),
    }
  }
}

#[cfg(all(test, not(loom)))]
pub(crate) mod tests;
