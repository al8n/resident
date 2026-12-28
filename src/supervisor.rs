#![allow(dead_code, reason = "supervisor state machine driven by the driver")]
//! A team's supervisor: the pure machine that is told what happened to the team's members, and
//! answers what its driver does.

use core::{convert::Infallible, mem, num::NonZeroUsize, time::Duration};

use fairlane::Moment;
use packvec::Utf8Bytes;

use crate::{
  Activity, Built, Death, DeathCause, Defect, Displacement, Event, Generation, Limit, Loss,
  LossKind, LossReport, Member, MemberIndex, MemberState, Phase, Retirement, RetirementCause,
  Stall, Stopping, TeamOptions, Tier, Tiered, Unanswered, Unbuilt, Watch,
  driver::Fact,
  heartbeat::{Reading, Run, Sample, Seen, Standing},
  ledger::Stage,
};

use record::{Departed, Record};

/// What a `Defect` says where the flusher ended with no stated end.
pub(crate) const FLUSHER_ENDED: &str = "the flusher's guard was dropped, and no end was stated";

/// What a `Defect` says where the flusher must be replaced, and every generation is spent. The team
/// cannot flush again, so it stops.
pub(crate) const FLUSHERS_SPENT: &str =
  "every flusher generation is spent: the flusher is not replaced, and the team stops";

/// Whether a team's members are threads or tasks: a fence, and a stop that cannot wait for a
/// member, differ by it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum MemberKind {
  /// Resident threads.
  Thread,
  /// Tasks of a runtime.
  Task,
}

/// What a supervisor is told: a member's or the flusher's fact, or one of the driver's own.
#[derive(Debug)]
pub(crate) enum Input {
  /// A fact of a member's, or of the flusher's.
  Fact(Fact),
  /// The system gave no thread: its error, as text.
  Unspawned { member: Member, reason: Utf8Bytes },
  /// What one sample read: each member's words; the flusher's generation, with its run word; and
  /// the count of consecutive panics in the downstream's own code.
  Sampled {
    members: Vec<Sample>,
    flusher: Option<(u64, Run)>,
    downstream_faults: u32,
  },
  /// The driver's swap of a member's heartbeat won.
  Fenced(Member),
  /// A timer went off.
  Fired(Timer),
  /// The stop's flag, as one sample read it. `limit`: a graceful stop's deadline, or none; an
  /// aborting stop's grace, where `None` reads as no grace at all. `grace`: the one that begins at
  /// a graceful stop's deadline, read the same way.
  Stop {
    stopping: Stopping,
    limit: Option<Duration>,
    grace: Option<Duration>,
  },
  /// A live number changed.
  Changed(Change),
}

impl From<Fact> for Input {
  fn from(fact: Fact) -> Self {
    Self::Fact(fact)
  }
}

/// One live number that changed. A limit's `None` takes its live word away.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Change {
  /// The restart limit.
  RestartLimit(u32),
  /// The first wait before a rebuild.
  Backoff(Duration),
  /// The longest wait before a rebuild.
  MaxBackoff(Duration),
  /// The stall notice, or none.
  StallNotice(Option<Duration>),
  /// The stall timeout's live word.
  StallTimeout(Option<Limit>),
  /// The build timeout's live word.
  BuildTimeout(Option<Limit>),
}

/// One of the supervisor's timers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Timer {
  /// A member's backoff is over.
  Rebuild(MemberIndex),
  /// Read every member's words.
  Sample,
  /// A graceful stop's deadline.
  Deadline,
  /// An aborting stop's grace.
  Grace,
  /// One build's limit is over: it names the generation that is building.
  BuildTimeout(Member),
}

impl Timer {
  /// Where the timer comes in a list of them: `Sample`, `Deadline`, `Grace`, then each `Rebuild`
  /// and each `BuildTimeout`, by index.
  const fn order(self) -> (u8, u32) {
    match self {
      Self::Sample => (0, 0),
      Self::Deadline => (1, 0),
      Self::Grace => (2, 0),
      Self::Rebuild(index) => (3, index.get()),
      Self::BuildTimeout(member) => (4, member.index().get()),
    }
  }
}

/// What a supervisor answers: a verb, for its driver to do, in order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Action {
  /// Start a thread or a task that builds this generation.
  Spawn(Member),
  /// Fill a built generation's cells: from then on it takes work.
  Enlist(Member),
  /// Set one timer, to go off at that moment. It is answered only for a moment that the clock can
  /// read.
  Arm(Timer, Moment),
  /// Drop one timer.
  Disarm(Timer),
  /// Swap `from` for `from` with the mark; where it wins, feed `Fenced`.
  Fence { member: Member, from: Reading },
  /// Close every cell of one generation. `outcome` settles what its claims hold, and closes them.
  /// `None`: the generation was never enlisted, and its cells are closed empty.
  Reclaim {
    member: Member,
    outcome: Option<Unanswered<Infallible>>,
  },
  /// Pass on what one generation's waits had parked: it is no fence.
  PassOn { member: Member, standing: Standing },
  /// Raise the flusher's flag; with `last`, its next flush is its last.
  Flush { last: bool },
  /// Start the team's flusher, one generation on.
  SpawnFlusher,
  /// Abort a task member's handle.
  Cancel(Member),
  /// Raise a member's stop signal.
  Signal(Member),
  /// What every producer answers from now on: `Stranded`, or `Stopped`.
  Refuse(Unanswered<Infallible>),
  /// Close the team's channels.
  Close,
  /// Settle everything still queued, and everything that rests in a window, so.
  Sweep(Unanswered<Infallible>),
  /// Hand one event to the observer.
  Tell(Event),
  /// The launch stands: the constructor answers its team.
  Staff,
  /// The launch is refused: the constructor answers `Unstaffed`, naming this member.
  Unstaff(MemberIndex),
  /// The stop is over: the threads left behind. After an aborting stop it waits for no last flush,
  /// and for no flusher: a `settled` mark that has not been told when it closes the flusher's cell
  /// stays untold. [`LateMarks`](crate::cell::LateMarks) says which marks those are, and what the
  /// node below reads of their items.
  Finish { detached: usize },
}

/// A team's supervisor: told what happened, it answers what its driver does, in order. It holds
/// no cell, calls nothing and reads no clock: the same moments and inputs give the same actions.
#[derive(Debug)]
pub(crate) struct Supervisor {
  label: Utf8Bytes,
  kind: MemberKind,
  phase: Phase,
  /// Whether the team still builds: no build has panicked.
  builds: bool,
  numbers: Numbers,
  members: Vec<Record>,
  /// The timers that are armed, each with its moment.
  armed: Vec<(Timer, Moment)>,
  /// The grace that begins at the deadline that is armed, where `None` reads as no grace at all.
  /// `earlier_deadline` alone writes it, beside that deadline.
  deadline_grace: Option<Duration>,
  flusher: Flusher,
  /// Whether the last flush was asked for.
  last_flush: bool,
  /// The threads told `Detached`.
  detached: usize,
  /// What each `Fence` of the last answer proved: the next input is its `Fenced`, or drops it.
  proofs: Vec<Proof>,
  /// One place for each member, where a sample puts the first reading that names it: kept from
  /// one sample to the next, so that a sample allocates nothing once the first has.
  samples: Vec<Option<Sample>>,
  /// Set when the team aborts because its downstream panicked as many times in a row as the
  /// restart limit: every abort refusal and settlement then reads `Stranded` with this death.
  downstream_death: Option<Death>,
}

/// The team's live numbers, each limit as its tiers wrote it.
#[derive(Debug, Clone)]
pub(crate) struct Numbers {
  pub(crate) restart_limit: u32,
  pub(crate) backoff: Duration,
  pub(crate) max_backoff: Duration,
  pub(crate) stall_notice: Option<Duration>,
  pub(crate) stall_timeout: Tiered<Limit>,
  pub(crate) build_timeout: Tiered<Limit>,
  pub(crate) sample_period: Duration,
}

impl Numbers {
  /// The two timeouts in force, each with its tier.
  const fn watch(&self) -> Watch {
    Watch::new(
      self.stall_timeout.effective(),
      self.build_timeout.effective(),
    )
  }
}

/// What the supervisor keeps of the flusher.
#[derive(Debug, Clone, Default)]
struct Flusher {
  /// The generation that runs; `None` before the first.
  generation: Option<u64>,
  /// How many were spawned: the next one's generation.
  spawned: u64,
  /// Whether the last generation, `u64::MAX`, was spawned: no flusher is spawned after it.
  spent: bool,
  /// Its count of polls, as last sampled.
  polls: Option<u64>,
  /// When a sample first read that count woken, and outside a poll.
  woken: Option<Moment>,
}

impl Supervisor {
  /// A team of `width` members, launched at `now`, with what the launch answers.
  pub(crate) fn launch(
    team: &TeamOptions,
    width: NonZeroUsize,
    members: MemberKind,
    now: Moment,
  ) -> (Self, Vec<Action>) {
    let numbers = Numbers {
      restart_limit: team.restart_limit(),
      backoff: team.backoff(),
      max_backoff: team.max_backoff(),
      stall_notice: team.stall_notice(),
      stall_timeout: team.stall_timeout().clone(),
      build_timeout: team.build_timeout().clone(),
      sample_period: team.sample_period(),
    };
    Self::over(team.label().clone(), numbers, width, members, now)
  }

  /// A team of `width` members, over `label` and `numbers`, launched at `now`, with what the
  /// launch answers.
  pub(crate) fn over(
    label: Utf8Bytes,
    numbers: Numbers,
    width: NonZeroUsize,
    members: MemberKind,
    now: Moment,
  ) -> (Self, Vec<Action>) {
    let records = (0..width.get())
      .map(|index| Record::new(MemberIndex::new(index as u32), now))
      .collect();
    let mut supervisor = Self {
      label,
      kind: members,
      phase: Phase::Launching,
      builds: true,
      numbers,
      members: records,
      armed: Vec::new(),
      deadline_grace: None,
      flusher: Flusher::default(),
      last_flush: false,
      detached: 0,
      proofs: Vec::new(),
      samples: Vec::new(),
      downstream_death: None,
    };
    let mut actions = vec![Action::Tell(Event::Watched(supervisor.numbers.watch()))];
    for at in 0..width.get() {
      let member = supervisor.members[at].member();
      actions.push(Action::Spawn(member));
      supervisor.arm_build_timeout(now, member, &mut actions);
    }
    if let Some(sample) = later(now, supervisor.numbers.sample_period) {
      supervisor.arm(Timer::Sample, sample, &mut actions);
    }
    (supervisor, actions)
  }

  /// Takes `input` in at `now`, and answers what it calls for, in order. An input that nothing
  /// takes is dropped: it changes nothing, and answers nothing. After every input, the members'
  /// states are read, and a stop that has nobody left to wait for acts.
  pub(crate) fn handle(&mut self, now: Moment, input: Input) -> Vec<Action> {
    let mut actions = Vec::new();
    if self.phase == Phase::Stopped {
      return actions;
    }
    // A proof lives to the next input: where that is its `Fenced`, the fence takes effect.
    let proofs = mem::take(&mut self.proofs);
    match input {
      Input::Fact(fact) => self.fact(now, fact, &mut actions),
      Input::Unspawned { member, reason } => self.unspawned(now, member, reason, &mut actions),
      Input::Sampled {
        members,
        flusher,
        downstream_faults,
      } => {
        if !self.downstream_died(now, downstream_faults, &mut actions) {
          self.sampled(now, &members, &mut actions);
          if let Some((generation, run)) = flusher {
            self.flusher_sampled(now, generation, run, &mut actions);
          }
        }
      }
      Input::Fenced(member) => self.fenced(now, member, proofs, &mut actions),
      Input::Fired(timer) => {
        // A grace whose end the clock cannot read armed no timer. The driver fires it all the same
        // once the runtime sets none, and it is over then as any other.
        if self.take_timer(timer) || timer == Timer::Grace {
          self.fired(now, timer, &mut actions);
        }
      }
      Input::Stop {
        stopping,
        limit,
        grace,
      } => self.stop(now, stopping, limit, grace, &mut actions),
      Input::Changed(change) => self.changed(change, &mut actions),
    }
    self.after_stop(&mut actions);
    actions
  }

  /// The team's phase.
  pub(crate) const fn phase(&self) -> Phase {
    self.phase
  }

  /// `member`'s state.
  pub(crate) fn state(&self, member: MemberIndex) -> MemberState {
    self.members[member.get() as usize].state()
  }

  /// `member`'s generation: the last one spawned.
  pub(crate) fn generation(&self, member: MemberIndex) -> Generation {
    self.members[member.get() as usize].generation
  }

  /// `member`'s consecutive losses.
  pub(crate) fn consecutive_losses(&self, member: MemberIndex) -> u32 {
    self.members[member.get() as usize].losses.total()
  }

  /// A fact of a member's, or of the flusher's.
  fn fact(&mut self, now: Moment, fact: Fact, actions: &mut Vec<Action>) {
    // A fenced generation's end, whatever its kind. Any other fact of it is dropped. A `Lost` read
    // so still explains the loss it names.
    if let Some((member, end)) = ending(&fact)
      && let Some(at) = self.current(member)
      && matches!(
        self.members[at].state(),
        MemberState::Cancelling | MemberState::OutOfService
      )
    {
      // `Late` is a thread's own return from out of service. A task's, or one from another state,
      // is dropped.
      if end == End::Late
        && (self.kind != MemberKind::Thread
          || self.members[at].state() != MemberState::OutOfService)
      {
        return;
      }
      // What the end fact explains, and a build's own text, which a build that answered `Never` or
      // panicked retires with.
      let fact = match fact {
        Fact::Lost { explains, .. } => EndFact {
          end,
          explains,
          reason: Utf8Bytes::new(),
        },
        Fact::Unbuilt(_, Ok(Unbuilt::Later(reason) | Unbuilt::Never(reason)) | Err(reason)) => {
          EndFact {
            end,
            explains: None,
            reason,
          }
        }
        Fact::Built(_)
        | Fact::Crashed(_)
        | Fact::Recovered { .. }
        | Fact::Late(_)
        | Fact::Exited { .. }
        | Fact::Flushed(_)
        | Fact::FlusherEnded(_) => EndFact::bare(end),
      };
      self.fenced_end(now, at, fact, actions);
      return;
    }
    match fact {
      Fact::Built(member) => self.built(now, member, actions),
      Fact::Unbuilt(member, unbuilt) => self.unbuilt(now, member, unbuilt, actions),
      Fact::Lost {
        member,
        kind,
        turn,
        left,
        explains,
        reason,
        ..
      } => {
        // A member that handled the loss of its own state.
        let Some(at) = self.current(member) else {
          return;
        };
        if !matches!(
          self.members[at].state(),
          MemberState::Serving | MemberState::Leaving
        ) {
          return;
        }
        let loss = Loss::new(self.label.clone(), member, kind, left, reason);
        let departed = self.reclaim(at, Some(displaced(&loss)), actions);
        self.lose(now, departed, loss, Some(turn.stage()), explains, actions);
      }
      Fact::Crashed(member) => self.crashed(now, member, actions),
      Fact::Recovered { member, stage } => {
        // That stage's count is 0, and is from this generation.
        if let Some(at) = self.current(member)
          && self.members[at].state() == MemberState::Serving
        {
          self.members[at].losses.clear(stage, member.generation());
        }
      }
      Fact::Exited { member, .. } => self.exited(member, actions),
      // The last flush of the flusher that runs has returned, and the stop is over. One of a
      // flusher that was replaced is dropped.
      Fact::Flushed(generation) => {
        if self.flusher.generation == Some(generation)
          && self.last_flush
          && matches!(self.phase, Phase::Graceful | Phase::Dead)
        {
          self.finish(actions);
        }
      }
      Fact::FlusherEnded(generation) => self.flusher_ended(now, generation, actions),
      Fact::Late(_) => {}
    }
  }

  /// A build stands, or a report of it at the launch.
  fn built(&mut self, now: Moment, member: Member, actions: &mut Vec<Action>) {
    let Some(at) = self.building(member) else {
      return;
    };
    match self.phase {
      Phase::Launching => {
        if self.members[at].built.is_none() {
          self.disarm(Timer::BuildTimeout(member), actions);
          self.members[at].built = Some(now);
          self.launched(actions);
        }
      }
      Phase::Running => {
        self.disarm(Timer::BuildTimeout(member), actions);
        self.members[at].stay(MemberState::Serving);
        actions.push(Action::Enlist(member));
        let took = now.saturating_since(self.members[at].spawned);
        actions.push(Action::Tell(Event::Built(Built::new(member, took))));
      }
      // A stop has begun: a state that stands then is enlisted by nobody, and its end follows.
      Phase::Graceful | Phase::Aborting | Phase::Dead | Phase::Stopped => {}
    }
  }

  /// A build gave no state, or a report of it at the launch.
  fn unbuilt(
    &mut self,
    now: Moment,
    member: Member,
    unbuilt: Result<Unbuilt<Utf8Bytes>, Utf8Bytes>,
    actions: &mut Vec<Action>,
  ) {
    let Some(at) = self.building(member) else {
      return;
    };
    if self.phase == Phase::Launching {
      if self.members[at].built.is_none() {
        self.report_failed(at, actions);
      }
      return;
    }
    let departed = self.reclaim(at, None, actions);
    self.disarm(Timer::BuildTimeout(member), actions);
    match unbuilt {
      Ok(Unbuilt::Later(reason)) => {
        let loss = Loss::new(self.label.clone(), member, LossKind::Unbuilt, 0, reason);
        self.lose(now, departed, loss, None, None, actions);
      }
      Ok(Unbuilt::Never(reason)) => {
        self.retire(at, Some(departed), RetirementCause::Never(reason), actions);
      }
      Err(message) => {
        self.builds = false;
        self.retire(
          at,
          Some(departed),
          RetirementCause::Panicked(message),
          actions,
        );
        self.poison(actions);
      }
    }
  }

  /// The system gave no thread, or a report of it at the launch. Only a thread member is given one:
  /// a task's is dropped.
  fn unspawned(
    &mut self,
    now: Moment,
    member: Member,
    reason: Utf8Bytes,
    actions: &mut Vec<Action>,
  ) {
    if self.kind != MemberKind::Thread {
      return;
    }
    let Some(at) = self.building(member) else {
      return;
    };
    if self.phase == Phase::Launching {
      if self.members[at].built.is_none() {
        self.report_failed(at, actions);
      }
      return;
    }
    let departed = self.reclaim(at, None, actions);
    self.disarm(Timer::BuildTimeout(member), actions);
    let loss = Loss::new(self.label.clone(), member, LossKind::Unspawned, 0, reason);
    self.lose(now, departed, loss, None, None, actions);
  }

  /// A member is gone, and stated no end, or a report of it at the launch.
  fn crashed(&mut self, now: Moment, member: Member, actions: &mut Vec<Action>) {
    let Some(at) = self.current(member) else {
      return;
    };
    let state = self.members[at].state();
    match state {
      MemberState::Building if self.phase == Phase::Launching => self.report_failed(at, actions),
      MemberState::Building => {
        let departed = self.reclaim(at, None, actions);
        self.disarm(Timer::BuildTimeout(member), actions);
        let loss = Loss::new(
          self.label.clone(),
          member,
          LossKind::Crashed,
          0,
          Utf8Bytes::new(),
        );
        self.lose(now, departed, loss, None, None, actions);
      }
      MemberState::Serving | MemberState::Leaving => {
        let in_hand = self.members[at].in_hand;
        let loss = Loss::new(
          self.label.clone(),
          member,
          LossKind::Crashed,
          in_hand,
          Utf8Bytes::new(),
        );
        let departed = self.reclaim(at, Some(displaced(&loss)), actions);
        self.lose(now, departed, loss, None, None, actions);
      }
      MemberState::Backoff
      | MemberState::Cancelling
      | MemberState::OutOfService
      | MemberState::Retired
      | MemberState::Exited
      | MemberState::Detached => {}
    }
  }

  /// A loss of the generation whose reclaim was answered first, `departed`, told and counted, and
  /// the member judged by it.
  fn lose(
    &mut self,
    now: Moment,
    departed: Departed,
    loss: Loss,
    stage: Option<Stage>,
    explains: Option<Member>,
    actions: &mut Vec<Action>,
  ) {
    let at = departed.at();
    let generation = self.members[at].generation;
    let forgiven = self.members[at].losses.is_forgiven(generation);
    let counted = self.phase == Phase::Running && explains.is_none() && !forgiven;
    if counted {
      self.members[at].losses.add(stage);
    }
    if let Some(lost) = explains {
      self.explain(lost);
    }
    let count = self.members[at].losses.total();
    actions.push(Action::Tell(Event::Lost(LossReport::new(loss, count, now))));
    let limit = counted.then_some(self.numbers.restart_limit);
    self.after_loss(now, at, Some(departed), limit, actions);
  }

  /// A suspect blamed alone explains the loss of `lost`. Outside `Running` it moves no count, as no
  /// loss does there.
  ///
  /// A loss that was counted leaves the count: one of a generation the supervisor has done with,
  /// and one that a fence told and counted (a build's, or a task's stall), once. A loss that is not
  /// told yet is forgiven: its generation is in service, builds, or was fenced in a thread's stall,
  /// which tells its loss only at the late return. A loss that was told is never forgiven.
  fn explain(&mut self, lost: Member) {
    if self.phase != Phase::Running {
      return;
    }
    let Some(record) = self.members.get_mut(lost.index().get() as usize) else {
      return;
    };
    if record.state() == MemberState::Retired {
      return;
    }
    let generation = lost.generation();
    if generation < record.generation || (generation == record.generation && record.done) {
      record.losses.explain(generation);
    } else if generation == record.generation {
      match record.judged.as_mut() {
        Some(judged) if judged.untold.is_none() => {
          if judged.counted.take().is_some() {
            record.losses.explain(generation);
          }
        }
        Some(_) | None => record.losses.forgive(generation),
      }
    }
  }

  /// The team builds no more, so a member that waits for its rebuild has nobody coming. Each one,
  /// lowest index first, has its rebuild disarmed and retires, and the team is judged after each.
  /// `rebuild` keeps the same check, as a guard.
  fn poison(&mut self, actions: &mut Vec<Action>) {
    let waiting: Vec<usize> = (0..self.members.len())
      .filter(|&at| self.members[at].state() == MemberState::Backoff)
      .collect();
    for at in waiting {
      self.disarm(Timer::Rebuild(self.members[at].index), actions);
      self.retire(at, None, RetirementCause::Poisoned, actions);
    }
  }

  /// After a loss, the member leaves, retires, or waits for its rebuild. `departed` is the proof of
  /// the reclaim that the loss came with; a fenced generation's end comes with none, since its
  /// fence answered it. `limit` is the restart limit in force where the loss was counted, and
  /// `None` where it is not counted: the member retires where its consecutive losses, as they then
  /// stand, reach that limit, and a limit changed since the count moves nothing. Outside
  /// `Running`, in a stop or in a team that is dead, it leaves, and nothing is armed.
  fn after_loss(
    &mut self,
    now: Moment,
    at: usize,
    departed: Option<Departed>,
    limit: Option<u32>,
    actions: &mut Vec<Action>,
  ) {
    if self.phase != Phase::Running {
      self.land_or_stay(at, departed, MemberState::Exited);
      return;
    }
    let total = self.members[at].losses.total();
    if !self.builds {
      self.retire(at, departed, RetirementCause::Poisoned, actions);
    } else if limit.is_some_and(|limit| total >= limit) {
      self.retire(at, departed, RetirementCause::RestartLimit, actions);
    } else {
      self.land_or_stay(at, departed, MemberState::Backoff);
      let wait = delay(total, self.numbers.backoff, self.numbers.max_backoff);
      let index = self.members[at].index;
      // A rebuild whose moment the clock cannot read is not armed: on this clock the backoff does
      // not end, and a stop, or a build's panic, ends it instead.
      if let Some(due) = later(now, wait) {
        self.arm(Timer::Rebuild(index), due, actions);
      }
    }
  }

  /// The member at `at` will not be built again: `Tell(Retired)`, then the team is judged.
  /// `departed` is the proof of the reclaim that its retirement came with, where it came with one.
  fn retire(
    &mut self,
    at: usize,
    departed: Option<Departed>,
    cause: RetirementCause,
    actions: &mut Vec<Action>,
  ) {
    self.land_or_stay(at, departed, MemberState::Retired);
    let member = self.members[at].member();
    let retirement = Retirement::new(member, cause);
    actions.push(Action::Tell(Event::Retired(retirement.clone())));
    self.died(member, DeathCause::Retired(retirement), actions);
  }

  /// Where `member` was the last in service, and none is coming, the team is dead.
  fn died(&mut self, member: Member, cause: DeathCause, actions: &mut Vec<Action>) {
    if self.phase != Phase::Running {
      return;
    }
    let serves = |record: &Record| {
      matches!(
        record.state(),
        MemberState::Serving
          | MemberState::Building
          | MemberState::Backoff
          | MemberState::Cancelling
      )
    };
    if self.members.iter().any(serves) {
      return;
    }
    self.phase = Phase::Dead;
    let death = Death::new(member, cause);
    let stranded = Unanswered::Stranded(death.clone());
    actions.push(Action::Refuse(stranded.clone()));
    actions.push(Action::Close);
    actions.push(Action::Sweep(stranded));
    actions.push(Action::Tell(Event::Died(death)));
  }

  /// A timer that was armed went off, or the grace is ended with none armed.
  fn fired(&mut self, now: Moment, timer: Timer, actions: &mut Vec<Action>) {
    match timer {
      // Where the clock cannot read the next sample's moment, the team samples no more.
      Timer::Sample => {
        if let Some(sample) = later(now, self.numbers.sample_period) {
          self.arm(Timer::Sample, sample, actions);
        }
      }
      Timer::Rebuild(index) => self.rebuild(now, index, actions),
      Timer::Deadline => match self.phase {
        // The graceful stop becomes an aborting one, with the grace its deadline was given.
        Phase::Graceful => self.abort(now, self.deadline_grace, actions),
        // The deadline fires before the last flush has returned.
        Phase::Dead => self.finish(actions),
        Phase::Launching | Phase::Running | Phase::Aborting | Phase::Stopped => {}
      },
      Timer::Grace => {
        if self.phase == Phase::Aborting {
          self.grace_over(actions);
        }
      }
      // The build's limit fences the word that build started with.
      Timer::BuildTimeout(member) => {
        if let Some(at) = self.building(member) {
          let took = now.saturating_since(self.members[at].spawned);
          self.proofs.push(Proof {
            member,
            heartbeat: Reading::BUILD,
            standing: Standing::Running,
            in_hand: 0,
            silence: took,
            busy: took,
            limit: self.members[at].build_limit,
            build: true,
          });
          actions.push(Action::Fence {
            member,
            from: Reading::BUILD,
          });
        }
      }
    }
  }

  /// A member's backoff is over, and it is built one generation on.
  fn rebuild(&mut self, now: Moment, index: MemberIndex, actions: &mut Vec<Action>) {
    let at = index.get() as usize;
    if self.phase != Phase::Running
      || self
        .members
        .get(at)
        .is_none_or(|record| record.state() != MemberState::Backoff)
    {
      return;
    }
    if !self.builds {
      self.retire(at, None, RetirementCause::Poisoned, actions);
      return;
    }
    // A generation is never named twice: a member whose generations are spent is not built again.
    let Some(next) = self.members[at].generation.get().checked_add(1) else {
      self.retire(at, None, RetirementCause::RestartLimit, actions);
      return;
    };
    self.members[at].rebuild(Generation::new(next), now);
    let member = self.members[at].member();
    actions.push(Action::Spawn(member));
    self.arm_build_timeout(now, member, actions);
  }

  /// What one sample read of each member, walked by index: the check for a task that never yields,
  /// of each one cancelled, and the stall watch of each one in service. The first reading that
  /// names a member is the one read. A reading that names no member of the team is dropped, and so
  /// is a sample of a member in any other state.
  fn sampled(&mut self, now: Moment, members: &[Sample], actions: &mut Vec<Action>) {
    self.samples.clear();
    self.samples.resize(self.members.len(), None);
    for sample in members {
      if let Some(place) = self.samples.get_mut(sample.member.index().get() as usize)
        && place.is_none()
      {
        *place = Some(*sample);
      }
    }
    for at in 0..self.members.len() {
      // The check for a task that never yields reads the clock, and no word of the member's: it is
      // looked at whether or not this sample names the member.
      if self.members[at].state() == MemberState::Cancelling {
        self.never_yields(now, at, actions);
        continue;
      }
      let Some(sample) = self.samples[at] else {
        continue;
      };
      if self.current(sample.member) != Some(at) {
        continue;
      }
      match self.members[at].state() {
        MemberState::Serving | MemberState::Leaving => self.watch(now, at, &sample, actions),
        MemberState::Building
        | MemberState::Backoff
        | MemberState::Cancelling
        | MemberState::OutOfService
        | MemberState::Retired
        | MemberState::Exited
        | MemberState::Detached => {}
      }
    }
  }

  /// One sample of the member at `at`, which is `Serving` or `Leaving`: the notices, the pass-on of
  /// what its waits had parked, then one fence at most: by a call's silence under `Working`, and by
  /// a wake's or a poll's under a wait's word.
  fn watch(&mut self, now: Moment, at: usize, sample: &Sample, actions: &mut Vec<Action>) {
    let member = sample.member;
    let period = self.numbers.sample_period;
    let mut watching = self.members[at].watch;
    // A sample of another generation starts every measure again.
    if watching
      .seen
      .is_none_or(|seen| seen.generation != member.generation())
    {
      watching = Watching::default();
    }
    // Whether a sample before this one read this heartbeat too: one sample never fences.
    let seen_before = watching
      .seen
      .is_some_and(|seen| seen.heartbeat == sample.heartbeat);
    let seen = match watching.seen {
      Some(seen) if seen_before => seen,
      _ => {
        watching.told_call = false;
        watching.told_in_poll = false;
        Seen {
          generation: member.generation(),
          heartbeat: sample.heartbeat,
          at: now,
        }
      }
    };
    watching.seen = Some(seen);
    let run = sample.run;
    let before = watching.run;
    let same = before.is_some_and(|before| before.polls == run.polls);
    let working = sample.heartbeat.activity == Activity::Working;
    // Under a wait's word the notice measures a wake on one heartbeat, as the fence does: a new
    // heartbeat starts that notice again, as it starts the others.
    if !working && !seen_before {
      watching.told_woken = false;
    }
    let (woken, woken_anew) = since(watching.woken, run.woken && !run.in_poll, same, now);
    watching.woken = woken;
    if woken_anew {
      watching.told_woken = false;
    }
    let (in_poll, in_poll_anew) = since(watching.in_poll, run.in_poll, same, now);
    watching.in_poll = in_poll;
    if in_poll_anew {
      watching.told_in_poll = false;
    }
    // A door's wait parked in one of the cells, by the cells' own word, while the member stands
    // inside a poll, or parked under `Working`: nobody attends to it, which is the unattended wait
    // of the pass-on below.
    let unattended = sample.parked && (run.in_poll || (working && !run.woken));
    let (waiting, waiting_anew) = since(watching.waiting, unattended, same, now);
    watching.waiting = waiting;
    watching.run = Some(run);
    // A sample that reads `Working` credits its turn the time since this generation's sample
    // before it, and a sample period at most; a generation's first sample, a period.
    let credit = watching
      .sampled
      .map_or(period, |last| now.saturating_since(last).min(period));
    watching.sampled = Some(now);
    if watching.turns != Some(sample.turns) {
      watching.turns = Some(sample.turns);
      watching.busy = Duration::ZERO;
      watching.told_turn = false;
    }
    if working {
      watching.busy = watching.busy.saturating_add(credit);
    }

    let busy = watching.busy;
    let call = working.then(|| now.saturating_since(seen.at));
    // A wake is measured from its mark: under a call, from the mark alone; under a wait's word, on
    // one heartbeat as well, once a sample before this one read it, as the fence measures it.
    let starved = if working {
      watching.woken.map(|first| now.saturating_since(first))
    } else {
      watching
        .woken
        .filter(|_| seen_before)
        .map(|first| now.saturating_since(first.max(seen.at)))
    };
    let stood = if working {
      None
    } else {
      watching
        .in_poll
        .map(|first| now.saturating_since(first.max(seen.at)))
    };
    let in_hand = sample.in_hand;

    // A notice for a silence, and one for a turn's working time.
    if let Some(notice) = self.numbers.stall_notice {
      // The highest-ranked silence that has reached the notice: one woken and not run, then a
      // poll's, then a call's. One below the notice hides none ranked after it. Each needs a sample
      // before this one that read the same: one sample never proves a silence.
      let silence = [
        (Measure::Woken, starved.filter(|_| !woken_anew)),
        (
          Measure::InPoll,
          stood.filter(|_| !in_poll_anew && seen_before),
        ),
        (Measure::Call, call.filter(|_| seen_before)),
      ]
      .into_iter()
      .find_map(|(measure, silence)| {
        silence
          .filter(|&silence| silence >= notice)
          .map(|silence| (measure, silence))
      });
      if let Some((measure, silence)) = silence
        && !watching.told(measure)
      {
        watching.tell(measure);
        let stall = measure.stall(member, silence, busy, in_hand);
        actions.push(Action::Tell(Event::Slow(stall)));
      }
      if working && busy >= notice && !watching.told_turn {
        watching.told_turn = true;
        let stall = Stall::busy(member, call.unwrap_or(Duration::ZERO), busy, in_hand);
        actions.push(Action::Tell(Event::Slow(stall)));
      }
    }

    // What this generation's waits had parked is passed on, where two samples a whole period apart,
    // a sample before this one among them, read one count of polls: (a) woken and not run, under
    // any heartbeat, once for that count; or (b) an unattended wait, on one heartbeat as well. Case
    // (b) starts its measure again at each pass, and spends nothing of case (a)'s; the two never
    // hold at one sample, since (b) refuses a member woken outside a poll.
    let a_period = |first: Option<Moment>, before: bool| {
      before && first.is_some_and(|first| now.saturating_since(first) >= period)
    };
    if a_period(watching.woken, !woken_anew) && watching.passed_on != Some(run.polls) {
      watching.passed_on = Some(run.polls);
      actions.push(Action::PassOn {
        member,
        standing: Standing::Woken,
      });
    } else if a_period(
      watching.waiting.map(|first| first.max(seen.at)),
      !waiting_anew && seen_before,
    ) {
      watching.waiting = None;
      let standing = if run.in_poll {
        Standing::InPoll
      } else {
        Standing::Parked
      };
      actions.push(Action::PassOn { member, standing });
    }
    self.members[at].watch = watching;
    self.members[at].in_hand = in_hand;

    // One fence at most, where the stall timeout is a time, and only where a sample before this one
    // read the same heartbeat, and, for a wake or a poll under a wait's word, the same run word:
    // one sample never fences. None in an aborting stop: what a member still holds when the grace
    // ends is settled `Stopped(Aborting)` there.
    let Limit::After(limit) = self.numbers.stall_timeout.effective().value() else {
      return;
    };
    if !seen_before || self.phase == Phase::Aborting {
      return;
    }
    let one_heartbeat =
      |first: Option<Moment>| first.map(|first| now.saturating_since(first.max(seen.at)));
    let proof = if working {
      // The call's silence decides, and is the silence its stall reports, whatever the proof's
      // last period read; where that read the member woken and not run, the stall is starved.
      // Where it stood through that period is read from the measures that span it: woken and not
      // run, or inside one poll, held from a sample a whole period back to this one. A mark that
      // two samples nearer than a period read held for less, and the period reads `Parked`, as
      // mixed marks do; `blame` reads `Running` as `Parked`.
      call.filter(|&silence| silence >= limit).map(|silence| {
        let between = before.map_or(Standing::Running, |before| Standing::between(before, run));
        let standing = match between {
          Standing::Woken if a_period(watching.woken, !woken_anew) => Standing::Woken,
          Standing::InPoll if a_period(watching.in_poll, !in_poll_anew) => Standing::InPoll,
          Standing::Woken | Standing::InPoll | Standing::Parked => Standing::Parked,
          Standing::Running => Standing::Running,
        };
        (standing, silence)
      })
    } else if let Some(silence) =
      one_heartbeat(watching.woken).filter(|&silence| !woken_anew && silence >= limit)
    {
      // Under a wait's word the standing is the measure's own, which the limit proved from two
      // samples on one count of polls and one heartbeat; no sample period is asked of it.
      Some((Standing::Woken, silence))
    } else {
      one_heartbeat(watching.in_poll)
        .filter(|&silence| !in_poll_anew && silence >= limit)
        .map(|silence| (Standing::InPoll, silence))
    };
    if let Some((standing, silence)) = proof {
      self.proofs.push(Proof {
        member,
        heartbeat: sample.heartbeat,
        standing,
        in_hand,
        silence,
        busy,
        limit,
        build: false,
      });
      actions.push(Action::Fence {
        member,
        from: sample.heartbeat,
      });
    }
  }

  /// A task that was fenced and cancelled, and whose future is still there once its limit has
  /// passed again, never yields. It goes out of service, and the team is judged. At the launch
  /// nothing is told: the launch is refused instead, and `unstaffed` takes it.
  fn never_yields(&mut self, now: Moment, at: usize, actions: &mut Vec<Action>) {
    if self.phase == Phase::Launching {
      return;
    }
    let Some(judged) = &self.members[at].judged else {
      return;
    };
    if now.saturating_since(judged.at) < judged.limit {
      return;
    }
    let stall = judged.stall.clone();
    let member = self.members[at].member();
    self.members[at].stay(MemberState::OutOfService);
    actions.push(Action::Tell(Event::OutOfService(stall.clone())));
    self.died(member, DeathCause::OutOfService(stall), actions);
  }

  /// A `Fenced`: the driver's swap won. Where a proof of the last answer asked for it, a build's
  /// fence or a stall's takes effect, and the other proofs wait for their own `Fenced`. A `Fenced`
  /// that no proof asked for is dropped, with every proof.
  fn fenced(
    &mut self,
    now: Moment,
    member: Member,
    mut proofs: Vec<Proof>,
    actions: &mut Vec<Action>,
  ) {
    let Some(position) = proofs.iter().position(|proof| proof.member == member) else {
      return;
    };
    let proof = proofs.remove(position);
    self.proofs = proofs;
    let Some(at) = self.current(member) else {
      return;
    };
    match self.members[at].state() {
      MemberState::Building if proof.build => self.build_fenced(now, at, &proof, actions),
      MemberState::Serving | MemberState::Leaving if !proof.build => {
        self.stall_fenced(now, at, &proof, actions);
      }
      MemberState::Building
      | MemberState::Serving
      | MemberState::Leaving
      | MemberState::Backoff
      | MemberState::Cancelling
      | MemberState::OutOfService
      | MemberState::Retired
      | MemberState::Exited
      | MemberState::Detached => {}
    }
  }

  /// A build fenced at its limit. Its generation never stood, and its reclaim has nothing to
  /// settle. At the launch it is a report, not built; at a rebuild, a loss in no stage, told and
  /// counted now.
  fn build_fenced(&mut self, now: Moment, at: usize, proof: &Proof, actions: &mut Vec<Action>) {
    let member = proof.member;
    let stall = proof.stall();
    let launching = self.phase == Phase::Launching;
    let departed = self.reclaim(at, None, actions);
    // Its end is still to come: `fenced_end` takes it.
    self.members[at].done = false;
    if self.kind == MemberKind::Task {
      actions.push(Action::Cancel(member));
    }
    let counted = if launching {
      None
    } else {
      self.count_fenced(at, None)
    };
    if !launching {
      let loss = Loss::new(
        self.label.clone(),
        member,
        LossKind::BuildTimedOut,
        0,
        Utf8Bytes::new(),
      );
      let count = self.members[at].losses.total();
      actions.push(Action::Tell(Event::Lost(LossReport::new(loss, count, now))));
    }
    self.members[at].judged = Some(Judged {
      stage: None,
      untold: None,
      counted,
      limit: proof.limit,
      at: now,
      stall: stall.clone(),
      build: proof.build,
    });
    match self.kind {
      MemberKind::Task => self.members[at].land(departed, MemberState::Cancelling),
      MemberKind::Thread => {
        self.members[at].land(departed, MemberState::OutOfService);
        if !launching {
          actions.push(Action::Tell(Event::OutOfService(stall.clone())));
          self.died(member, DeathCause::OutOfService(stall), actions);
        }
      }
    }
    if launching {
      self.launched(actions);
    }
  }

  /// A member fenced at its stall timeout. Its claims settle by whom the fence blames. A task is
  /// cancelled, and its loss told and counted now; a thread goes out of service, and its loss is
  /// told and counted at its late return, as the `Loss` its claims were settled with. Either leaves
  /// a stop at its fence: no stop waits for it, and the stop's state is read after the input.
  fn stall_fenced(&mut self, now: Moment, at: usize, proof: &Proof, actions: &mut Vec<Action>) {
    let member = proof.member;
    let (kind, stage, blames) = blame(proof.heartbeat, proof.standing);
    let loss = Loss::new(
      self.label.clone(),
      member,
      kind,
      proof.in_hand,
      Utf8Bytes::new(),
    );
    let outcome = if blames && proof.in_hand == 1 {
      Unanswered::Blamed(loss.clone())
    } else {
      displaced(&loss)
    };
    let stall = proof.stall();
    let departed = self.reclaim(at, Some(outcome), actions);
    // Its end is still to come: `fenced_end` takes it.
    self.members[at].done = false;
    match self.kind {
      MemberKind::Task => {
        actions.push(Action::Cancel(member));
        let counted = self.count_fenced(at, stage);
        let count = self.members[at].losses.total();
        actions.push(Action::Tell(Event::Lost(LossReport::new(loss, count, now))));
        self.members[at].land(departed, MemberState::Cancelling);
        self.members[at].judged = Some(Judged {
          stage,
          untold: None,
          counted,
          limit: proof.limit,
          at: now,
          stall,
          build: proof.build,
        });
      }
      MemberKind::Thread => {
        actions.push(Action::Tell(Event::OutOfService(stall.clone())));
        self.members[at].land(departed, MemberState::OutOfService);
        self.members[at].judged = Some(Judged {
          stage,
          untold: Some(loss),
          counted: None,
          limit: proof.limit,
          at: now,
          stall: stall.clone(),
          build: proof.build,
        });
        self.died(member, DeathCause::OutOfService(stall), actions);
      }
    }
  }

  /// A fence that tells its member's loss counts it in that step, on `stage`: in `Running` alone,
  /// and not where that generation's loss was forgiven, which spends the mark. Where it counts, it
  /// answers the restart limit then in force, which `after_loss` judges the member by at the
  /// generation's end; `None` where it counts nothing.
  fn count_fenced(&mut self, at: usize, stage: Option<Stage>) -> Option<u32> {
    let generation = self.members[at].generation;
    let counted = self.phase == Phase::Running && !self.members[at].losses.is_forgiven(generation);
    if counted {
      self.members[at].losses.add(stage);
    }
    counted.then_some(self.numbers.restart_limit)
  }

  /// The end of a generation that a fence took out, which an end fact of another kind reaches too.
  /// It is one rule for every kind of end fact: the fact's own kind, its text and what it says it
  /// held are not told.
  ///
  /// Where the fence told the loss (a build's, or a task's stall), it counted it too: the end adds
  /// nothing, and tells nothing. Where the end fact explains another loss, this loss is excepted
  /// from the count, as a loss that explains another is: the fence's count leaves again.
  ///
  /// Where the fence told none (a thread's stall), the end tells the `Loss` that the fence settled
  /// the claims with, in every phase, with the count as it then stands. In `Running` that loss is
  /// counted first, on the stage the fence kept, unless the fact explains another loss, or the
  /// loss was forgiven.
  ///
  /// The explanation of a loss follows the count, where the fact explains one. The member is
  /// judged last: it reads whether this generation's loss is still counted, by the restart limit
  /// in force where it was counted. A fenced build that answered `Never`, or panicked, retires as
  /// an unfenced one does, in every phase but the launch, which `unstaffed` takes; its reclaim and
  /// its loss were the fence's, and are not answered again. Such an end of a generation fenced in
  /// service is no build's outcome, and goes on to that judgment.
  fn fenced_end(&mut self, now: Moment, at: usize, fact: EndFact, actions: &mut Vec<Action>) {
    let EndFact {
      end,
      explains,
      reason,
    } = fact;
    let Some(Judged {
      stage,
      untold,
      counted: fenced,
      build,
      ..
    }) = self.members[at].judged.clone()
    else {
      return;
    };
    let generation = self.members[at].generation;
    self.members[at].done = true;
    let running = self.phase == Phase::Running;
    let limit = match untold {
      Some(loss) => {
        let forgiven = self.members[at].losses.is_forgiven(generation);
        let counts = running && explains.is_none() && !forgiven;
        if counts {
          self.members[at].losses.add(stage);
        }
        if let Some(lost) = explains {
          self.explain(lost);
        }
        let count = self.members[at].losses.total();
        actions.push(Action::Tell(Event::Lost(LossReport::new(loss, count, now))));
        counts.then_some(self.numbers.restart_limit)
      }
      None => {
        // A loss that explains another is not counted, so the fence's count is taken out before
        // the loss the fact names is explained. Each takes one loss out through
        // `ConsecutiveLosses::explain`, the one door, so the two commute.
        let excepted = running && explains.is_some() && fenced.is_some();
        if excepted {
          self.members[at].losses.explain(generation);
        }
        if let Some(lost) = explains {
          self.explain(lost);
        }
        fenced.filter(|_| !excepted)
      }
    };
    let build = build && self.phase != Phase::Launching;
    match end {
      End::Never if build => self.retire(at, None, RetirementCause::Never(reason), actions),
      End::Panicked if build => {
        self.builds = false;
        self.retire(at, None, RetirementCause::Panicked(reason), actions);
        self.poison(actions);
      }
      End::Late | End::Never | End::Panicked | End::Other => {
        self.after_loss(now, at, None, limit, actions);
      }
    }
  }

  /// A member ended as it was told, in a stop: its generation is reclaimed, and it leaves.
  fn exited(&mut self, member: Member, actions: &mut Vec<Action>) {
    let Some(at) = self.current(member) else {
      return;
    };
    let stopping = match self.phase {
      Phase::Graceful => Stopping::Graceful,
      Phase::Aborting => Stopping::Aborting,
      Phase::Launching | Phase::Running | Phase::Dead | Phase::Stopped => return,
    };
    let outcome = match self.members[at].state() {
      MemberState::Serving | MemberState::Leaving => Some(match self.phase {
        Phase::Aborting => self.abort_outcome(),
        _ => Unanswered::Stopped(stopping),
      }),
      MemberState::Building => None,
      MemberState::Backoff
      | MemberState::Cancelling
      | MemberState::OutOfService
      | MemberState::Retired
      | MemberState::Exited
      | MemberState::Detached => return,
    };
    let departed = self.reclaim(at, outcome, actions);
    self.members[at].land(departed, MemberState::Exited);
  }

  /// The stop's flag, as one sample read it.
  fn stop(
    &mut self,
    now: Moment,
    stopping: Stopping,
    limit: Option<Duration>,
    grace: Option<Duration>,
    actions: &mut Vec<Action>,
  ) {
    match (self.phase, stopping) {
      (Phase::Launching, _) => self.launch_stopped(actions),
      (Phase::Running, Stopping::Graceful) => self.graceful(now, limit, grace, actions),
      (Phase::Running | Phase::Graceful, Stopping::Aborting) => self.abort(now, limit, actions),
      (Phase::Graceful, Stopping::Graceful) => self.earlier_deadline(now, limit, grace, actions),
      // A dead team asks for its last flush, and keeps the stop's deadline.
      (Phase::Dead, Stopping::Graceful) => {
        if !self.last_flush {
          self.last_flush = true;
          actions.push(Action::Flush { last: true });
        }
        self.earlier_deadline(now, limit, grace, actions);
      }
      (Phase::Dead, Stopping::Aborting) => self.finish(actions),
      // A stop under way, or over, answers nothing more.
      (Phase::Aborting | Phase::Stopped, _) => {}
    }
  }

  /// A graceful stop. Each member in service leaves once it reads the end of its work.
  fn graceful(
    &mut self,
    now: Moment,
    deadline: Option<Duration>,
    grace: Option<Duration>,
    actions: &mut Vec<Action>,
  ) {
    self.phase = Phase::Graceful;
    actions.push(Action::Refuse(Unanswered::Stopped(Stopping::Graceful)));
    actions.push(Action::Close);
    self.earlier_deadline(now, deadline, grace, actions);
    self.leave(false, actions);
  }

  /// An aborting stop. What is queued is let go, every member is signalled, and the grace begins;
  /// where there is none, it is over at once. It waits for no fenced member: where nobody leaves or
  /// builds, the grace ends once this input is taken. A grace whose end the clock cannot read arms
  /// no timer, and is not over at once: `after_stop` ends it, once nobody leaves or builds, or its
  /// driver does, which fires it where the runtime sets no timer.
  ///
  /// It asks for no last flush, and its `Finish` waits for no flusher: a `settled` mark that has
  /// not been told when the finish closes the flusher's cell stays untold.
  /// [`LateMarks`](crate::cell::LateMarks) says which marks those are, and what the node below
  /// reads of their items.
  ///
  /// Where the downstream's death asks for it, `Died` is told once the refusal, the close and the
  /// sweep are done.
  fn abort(&mut self, now: Moment, grace: Option<Duration>, actions: &mut Vec<Action>) {
    self.phase = Phase::Aborting;
    let stopped = self.abort_outcome();
    actions.push(Action::Refuse(stopped.clone()));
    actions.push(Action::Close);
    actions.push(Action::Sweep(stopped));
    // The words that a death announces are written by now, as at every other death.
    if let Some(death) = &self.downstream_death {
      actions.push(Action::Tell(Event::Died(death.clone())));
    }
    self.leave(true, actions);
    match grace {
      Some(grace) => {
        if let Some(end) = later(now, grace) {
          self.arm(Timer::Grace, end, actions);
        }
      }
      None => self.grace_over(actions),
    }
  }

  /// What a stop does to each member, by index: one in service leaves, and is signalled where the
  /// stop aborts; one that builds is signalled, and its build's limit disarmed, since nothing is
  /// judged at a stop; one in backoff has its rebuild disarmed, and ends; one fenced, which may
  /// still run, is signalled where the stop aborts.
  fn leave(&mut self, aborting: bool, actions: &mut Vec<Action>) {
    for at in 0..self.members.len() {
      let member = self.members[at].member();
      let state = self.members[at].state();
      match state {
        MemberState::Serving | MemberState::Leaving => {
          self.members[at].stay(MemberState::Leaving);
          if aborting {
            actions.push(Action::Signal(member));
          }
        }
        MemberState::Building => {
          actions.push(Action::Signal(member));
          self.disarm(Timer::BuildTimeout(member), actions);
        }
        MemberState::Backoff => {
          self.disarm(Timer::Rebuild(member.index()), actions);
          self.members[at].stay(MemberState::Exited);
        }
        MemberState::Cancelling | MemberState::OutOfService => {
          if aborting {
            actions.push(Action::Signal(member));
          }
        }
        MemberState::Retired | MemberState::Exited | MemberState::Detached => {}
      }
    }
  }

  /// A graceful stop's deadline is armed where none is, or where this one is earlier, and the grace
  /// that begins at it is kept beside it. Of two at one moment, the shorter grace is kept. A
  /// deadline whose moment the clock cannot read is none.
  fn earlier_deadline(
    &mut self,
    now: Moment,
    deadline: Option<Duration>,
    grace: Option<Duration>,
    actions: &mut Vec<Action>,
  ) {
    let Some(at) = deadline.and_then(|deadline| later(now, deadline)) else {
      return;
    };
    let armed = self
      .armed
      .iter()
      .find(|(timer, _)| *timer == Timer::Deadline)
      .map(|&(_, armed)| armed);
    // No grace is the shortest: `None` is less than any.
    if armed.is_some_and(|armed| (armed, self.deadline_grace) <= (at, grace)) {
      return;
    }
    self.deadline_grace = grace;
    if armed != Some(at) {
      self.arm(Timer::Deadline, at, actions);
    }
  }

  /// The grace is over. Each member still there is reclaimed, and is cancelled, or, a thread, left
  /// behind.
  fn grace_over(&mut self, actions: &mut Vec<Action>) {
    for at in 0..self.members.len() {
      let outcome = match self.members[at].state() {
        MemberState::Serving | MemberState::Leaving => Some(self.abort_outcome()),
        MemberState::Building => None,
        MemberState::Backoff
        | MemberState::Cancelling
        | MemberState::OutOfService
        | MemberState::Retired
        | MemberState::Exited
        | MemberState::Detached => continue,
      };
      let departed = self.reclaim(at, outcome, actions);
      self.cancel_or_detach(departed, actions);
    }
    self.finish(actions);
  }

  /// A member whose stop is over while it still runs, and whose reclaim was answered: a task is
  /// cancelled, and a thread is left behind, and counted.
  fn cancel_or_detach(&mut self, departed: Departed, actions: &mut Vec<Action>) {
    let at = departed.at();
    let member = self.members[at].member();
    match self.kind {
      MemberKind::Task => {
        actions.push(Action::Cancel(member));
        self.members[at].land(departed, MemberState::Exited);
      }
      MemberKind::Thread => {
        actions.push(Action::Tell(Event::Detached(member)));
        self.detached = self.detached.saturating_add(1);
        self.members[at].land(departed, MemberState::Detached);
      }
    }
  }

  /// Read from the members' states after every input: what a stop does once nobody is left that it
  /// waits for. A graceful stop sweeps, and asks for its last flush, once no member is `Leaving`,
  /// and so none can read the queue's end. An aborting stop's grace is over early once no member is
  /// `Leaving` or `Building`. A fenced member is awaited by neither: its claims were settled, and
  /// its cells closed, at its fence. In `Aborting` nothing takes a member out of those two states
  /// but its own end or the grace, so a sample, a stale fact or a timer never ends the grace early.
  fn after_stop(&mut self, actions: &mut Vec<Action>) {
    let leaving = self
      .members
      .iter()
      .any(|record| record.state() == MemberState::Leaving);
    let building = self
      .members
      .iter()
      .any(|record| record.state() == MemberState::Building);
    match self.phase {
      Phase::Graceful if !self.last_flush && !leaving => {
        self.last_flush = true;
        actions.push(Action::Sweep(Unanswered::Stopped(Stopping::Graceful)));
        actions.push(Action::Flush { last: true });
      }
      Phase::Aborting if !leaving && !building => self.grace_over(actions),
      Phase::Launching
      | Phase::Running
      | Phase::Graceful
      | Phase::Aborting
      | Phase::Dead
      | Phase::Stopped => {}
    }
  }

  /// The flusher ended, and stated no end. It is replaced, and the new one is asked for the last
  /// flush where it was asked: an end is never read as the last flush done, since only a round that
  /// answers `Flushed` has drained what was owed. A graceful stop waits for that flush up to its
  /// deadline, as for any. Where every generation is spent, it is not replaced, and the team stops.
  fn flusher_ended(&mut self, now: Moment, generation: u64, actions: &mut Vec<Action>) {
    if self.flusher.generation != Some(generation) {
      return;
    }
    let defect = Action::Tell(Event::Defect(Defect::new(FLUSHER_ENDED)));
    match self.phase {
      Phase::Running | Phase::Graceful | Phase::Dead => {
        if self.spawn_flusher(actions) {
          actions.push(Action::Flush {
            last: self.last_flush,
          });
          actions.push(defect);
        } else {
          actions.push(defect);
          self.flushers_spent(now, actions);
        }
      }
      Phase::Launching | Phase::Aborting | Phase::Stopped => {}
    }
  }

  /// A flusher that stands woken and not run, on one count of its polls, for a whole sample period
  /// is replaced. Where every generation is spent, the team stops.
  fn flusher_sampled(&mut self, now: Moment, generation: u64, run: Run, actions: &mut Vec<Action>) {
    if self.flusher.generation != Some(generation)
      || !matches!(self.phase, Phase::Running | Phase::Graceful | Phase::Dead)
    {
      return;
    }
    if self.flusher.polls != Some(run.polls) {
      self.flusher.polls = Some(run.polls);
      self.flusher.woken = None;
    }
    if !run.woken || run.in_poll {
      self.flusher.woken = None;
      return;
    }
    match self.flusher.woken {
      None => self.flusher.woken = Some(now),
      Some(since) if now.saturating_since(since) >= self.numbers.sample_period => {
        if self.spawn_flusher(actions) {
          actions.push(Action::Flush {
            last: self.last_flush,
          });
        } else {
          self.flushers_spent(now, actions);
        }
      }
      Some(_) => {}
    }
  }

  /// The flusher must be replaced, and every generation is spent: the team can flush no more, so
  /// it stops at once. It tells why, then ends as an aborting stop with no grace ends; a dead team
  /// finishes.
  fn flushers_spent(&mut self, now: Moment, actions: &mut Vec<Action>) {
    actions.push(Action::Tell(Event::Defect(Defect::new(FLUSHERS_SPENT))));
    match self.phase {
      Phase::Running | Phase::Graceful => self.abort(now, None, actions),
      Phase::Dead => self.finish(actions),
      Phase::Launching | Phase::Aborting | Phase::Stopped => {}
    }
  }

  /// A live number changed. It is kept, and read at its next use; a moved timeout is watched
  /// again.
  fn changed(&mut self, change: Change, actions: &mut Vec<Action>) {
    let watched = self.numbers.watch();
    match change {
      Change::RestartLimit(limit) => self.numbers.restart_limit = limit,
      Change::Backoff(backoff) => self.numbers.backoff = backoff,
      Change::MaxBackoff(max_backoff) => self.numbers.max_backoff = max_backoff,
      Change::StallNotice(notice) => self.numbers.stall_notice = notice,
      Change::StallTimeout(limit) => {
        self.numbers.stall_timeout = live(self.numbers.stall_timeout.clone(), limit);
      }
      Change::BuildTimeout(limit) => {
        self.numbers.build_timeout = live(self.numbers.build_timeout.clone(), limit);
      }
    }
    let watch = self.numbers.watch();
    if watch != watched {
      actions.push(Action::Tell(Event::Watched(watch)));
    }
  }

  /// A report at the launch that a build gave no state: its reclaim, and its timer disarmed.
  /// Nothing is told, and nothing is counted: the launch is refused instead.
  fn report_failed(&mut self, at: usize, actions: &mut Vec<Action>) {
    let member = self.members[at].member();
    let departed = self.reclaim(at, None, actions);
    self.disarm(Timer::BuildTimeout(member), actions);
    self.members[at].land(departed, MemberState::Exited);
    self.members[at].built = None;
    self.launched(actions);
  }

  /// Once every member has reported, the launch stands, or is refused.
  fn launched(&mut self, actions: &mut Vec<Action>) {
    let reported =
      |record: &Record| record.built.is_some() || record.state() != MemberState::Building;
    if !self.members.iter().all(reported) {
      return;
    }
    if self.members.iter().all(|record| record.built.is_some()) {
      self.staffed(actions);
    } else {
      self.unstaffed(actions);
    }
  }

  /// Every member is built.
  fn staffed(&mut self, actions: &mut Vec<Action>) {
    actions.extend(
      self
        .members
        .iter()
        .map(|record| Action::Enlist(record.member())),
    );
    self.spawn_flusher(actions);
    for record in &mut self.members {
      record.stay(MemberState::Serving);
      let took = record.built.map_or(Duration::ZERO, |built| {
        built.saturating_since(record.spawned)
      });
      actions.push(Action::Tell(Event::Built(Built::new(
        record.member(),
        took,
      ))));
    }
    actions.push(Action::Staff);
    self.phase = Phase::Running;
  }

  /// One member or more is not built.
  fn unstaffed(&mut self, actions: &mut Vec<Action>) {
    let failed = self
      .members
      .iter()
      .find(|record| record.built.is_none())
      .map(|record| record.index);
    let built: Vec<usize> = (0..self.members.len())
      .filter(|&at| self.members[at].built.is_some())
      .collect();
    for at in built {
      let departed = self.reclaim(at, None, actions);
      actions.push(Action::Signal(self.members[at].member()));
      self.members[at].land(departed, MemberState::Exited);
    }
    for at in 0..self.members.len() {
      self.fenced_at_the_launch(at, actions);
    }
    if let Some(failed) = failed {
      actions.push(Action::Unstaff(failed));
    }
    self.finish(actions);
  }

  /// A stop in `Launching`, where the constructor's future was dropped. Each member that still
  /// runs is signalled, by index: one that builds is reclaimed first, and one fenced in its build
  /// has its cells closed already.
  fn launch_stopped(&mut self, actions: &mut Vec<Action>) {
    for at in 0..self.members.len() {
      let member = self.members[at].member();
      match self.members[at].state() {
        MemberState::Building => {
          let unreported = self.members[at].built.is_none();
          let departed = self.reclaim(at, None, actions);
          actions.push(Action::Signal(member));
          if unreported {
            self.cancel_or_detach(departed, actions);
          } else {
            self.members[at].land(departed, MemberState::Exited);
          }
        }
        MemberState::Cancelling | MemberState::OutOfService => {
          actions.push(Action::Signal(member));
          self.fenced_at_the_launch(at, actions);
        }
        MemberState::Serving
        | MemberState::Backoff
        | MemberState::Retired
        | MemberState::Leaving
        | MemberState::Exited
        | MemberState::Detached => {}
      }
    }
    self.finish(actions);
  }

  /// The member at `at`, fenced in its build at the launch. A thread is left behind, and told
  /// `Detached`, which nothing told it before; a task was cancelled at its fence, and is `Exited`.
  fn fenced_at_the_launch(&mut self, at: usize, actions: &mut Vec<Action>) {
    match self.members[at].state() {
      MemberState::OutOfService => {
        actions.push(Action::Tell(Event::Detached(self.members[at].member())));
        self.detached = self.detached.saturating_add(1);
        self.members[at].stay(MemberState::Detached);
      }
      MemberState::Cancelling => self.members[at].stay(MemberState::Exited),
      MemberState::Building
      | MemberState::Serving
      | MemberState::Backoff
      | MemberState::Retired
      | MemberState::Leaving
      | MemberState::Exited
      | MemberState::Detached => {}
    }
  }

  /// `Finish`, last. A member still building is reclaimed before it, and is cancelled, or, a
  /// thread, left behind: no member reads `Building` in a team that stopped. Every timer still
  /// armed is disarmed, and nothing is answered after it.
  fn finish(&mut self, actions: &mut Vec<Action>) {
    let building: Vec<usize> = (0..self.members.len())
      .filter(|&at| self.members[at].state() == MemberState::Building)
      .collect();
    for at in building {
      let departed = self.reclaim(at, None, actions);
      self.cancel_or_detach(departed, actions);
    }
    let mut armed: Vec<Timer> = self.armed.drain(..).map(|(timer, _)| timer).collect();
    armed.sort_by_key(|timer| timer.order());
    actions.extend(armed.into_iter().map(Action::Disarm));
    actions.push(Action::Finish {
      detached: self.detached,
    });
    self.phase = Phase::Stopped;
  }

  /// Starts the team's flusher, one generation on, and answers whether it did. Where every
  /// generation is spent, none is started: a generation is never named twice.
  fn spawn_flusher(&mut self, actions: &mut Vec<Action>) -> bool {
    if self.flusher.spent {
      return false;
    }
    let generation = self.flusher.spawned;
    match generation.checked_add(1) {
      Some(next) => self.flusher.spawned = next,
      None => self.flusher.spent = true,
    }
    self.flusher.generation = Some(generation);
    self.flusher.polls = None;
    self.flusher.woken = None;
    actions.push(Action::SpawnFlusher);
    true
  }

  /// Closes every cell of the generation at `at`, which leaves `Building`, `Serving` or
  /// `Leaving`: the reclaim every departure has. The supervisor has done with that generation, and
  /// the proof it answers is what the state it leaves for is written with.
  fn reclaim(
    &mut self,
    at: usize,
    outcome: Option<Unanswered<Infallible>>,
    actions: &mut Vec<Action>,
  ) -> Departed {
    self.members[at].depart(outcome, actions)
  }

  /// Writes `state` for the member at `at`: with the proof of its reclaim where one is handed in,
  /// and as a state of the kind it has otherwise.
  fn land_or_stay(&mut self, at: usize, departed: Option<Departed>, state: MemberState) {
    match departed {
      Some(departed) => self.members[at].land(departed, state),
      None => self.members[at].stay(state),
    }
  }

  /// Arms the build's limit for `member`, where the build timeout is a time and the clock can read
  /// its moment, and keeps that limit as the one the build is fenced at. A limit past the clock's
  /// last moment arms nothing: by the team's clock the build is never past it.
  fn arm_build_timeout(&mut self, now: Moment, member: Member, actions: &mut Vec<Action>) {
    let at = member.index().get() as usize;
    match self.numbers.build_timeout.effective().value() {
      Limit::After(limit) => {
        self.members[at].build_limit = limit;
        if let Some(due) = later(now, limit) {
          self.arm(Timer::BuildTimeout(member), due, actions);
        }
      }
      Limit::Unlimited => self.members[at].build_limit = Duration::MAX,
    }
  }

  /// Arms `timer` to go off at `at`.
  fn arm(&mut self, timer: Timer, at: Moment, actions: &mut Vec<Action>) {
    match self.armed.iter_mut().find(|(armed, _)| *armed == timer) {
      Some(entry) => entry.1 = at,
      None => self.armed.push((timer, at)),
    }
    actions.push(Action::Arm(timer, at));
  }

  /// Disarms `timer`, where it is still armed.
  fn disarm(&mut self, timer: Timer, actions: &mut Vec<Action>) {
    if self.take_timer(timer) {
      actions.push(Action::Disarm(timer));
    }
  }

  /// Takes `timer` out of the armed ones: whether it was armed.
  fn take_timer(&mut self, timer: Timer) -> bool {
    match self.armed.iter().position(|(armed, _)| *armed == timer) {
      Some(position) => {
        self.armed.remove(position);
        true
      }
      None => false,
    }
  }

  /// Where `member` is the generation its member is at, and the supervisor has not done with it.
  fn current(&self, member: Member) -> Option<usize> {
    let at = member.index().get() as usize;
    let record = self.members.get(at)?;
    (record.generation == member.generation() && !record.done).then_some(at)
  }

  /// Where `member` is current, and building.
  fn building(&self, member: Member) -> Option<usize> {
    self
      .current(member)
      .filter(|&at| self.members[at].state() == MemberState::Building)
  }
}

/// One generation's measures of silence: what the samples of the generation a member is at have
/// read. A sample of another generation starts all of it again.
#[derive(Debug, Clone, Copy, Default)]
struct Watching {
  /// The last heartbeat sampled, and when it was first seen.
  seen: Option<Seen>,
  /// The run word of the sample before.
  run: Option<Run>,
  /// When the sample before was taken: a sample that reads `Working` credits its turn the time
  /// since, and a sample period at most.
  sampled: Option<Moment>,
  /// When a sample first read this count of polls woken, and outside a poll.
  woken: Option<Moment>,
  /// When a sample first read it inside a poll.
  in_poll: Option<Moment>,
  /// When a sample first read a door's wait parked in one of its cells while it stood inside a
  /// poll, or parked under `Working`: an unattended wait. Its pass starts it again.
  waiting: Option<Moment>,
  /// The count of polls of the last pass for a wake: woken and not run.
  passed_on: Option<u64>,
  /// The count of turns and `finish`es last sampled.
  turns: Option<u64>,
  /// How long its turn, or its `finish`, has worked since that count moved: what the samples that
  /// read `Working` credited it, each the time since the sample before, and a sample period at most.
  busy: Duration,
  /// Whether the notice of a call's silence was told.
  told_call: bool,
  /// Whether the notice of a silence woken and not run was told.
  told_woken: bool,
  /// Whether the notice of a poll's silence was told.
  told_in_poll: bool,
  /// Whether the notice of this turn's working time, or this `finish`'s, was told.
  told_turn: bool,
}

impl Watching {
  /// Whether the notice was told for `measure`.
  const fn told(&self, measure: Measure) -> bool {
    match measure {
      Measure::Call => self.told_call,
      Measure::Woken => self.told_woken,
      Measure::InPoll => self.told_in_poll,
    }
  }

  /// The notice is told for `measure`.
  const fn tell(&mut self, measure: Measure) {
    match measure {
      Measure::Call => self.told_call = true,
      Measure::Woken => self.told_woken = true,
      Measure::InPoll => self.told_in_poll = true,
    }
  }
}

/// Which of the three silences a measure is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Measure {
  /// A call's own.
  Call,
  /// A member's that is woken, and not run.
  Woken,
  /// A poll's that does not return, under a wait's word.
  InPoll,
}

impl Measure {
  /// The `Stall` of this silence.
  const fn stall(self, member: Member, silence: Duration, busy: Duration, in_hand: usize) -> Stall {
    match self {
      Self::Call => Stall::in_call(member, silence, busy, in_hand),
      Self::Woken => Stall::starved(member, silence, busy, in_hand),
      Self::InPoll => Stall::in_poll(member, silence, busy, in_hand),
    }
  }
}

/// What a fence proved: the heartbeat it is set on, where the run word stood, what the claims
/// held, the silence it reports, and the limit it was fenced at. It lives from its `Fence` to the
/// next input.
#[derive(Debug, Clone, Copy)]
struct Proof {
  member: Member,
  heartbeat: Reading,
  standing: Standing,
  in_hand: usize,
  silence: Duration,
  busy: Duration,
  /// The limit it was fenced at: the stall timeout, or the build timeout its build was spawned
  /// with.
  limit: Duration,
  /// Whether it is a build's limit, and not a stall.
  build: bool,
}

impl Proof {
  /// What `Tell(OutOfService)` says of the member: chosen as the stall notice chooses.
  const fn stall(&self) -> Stall {
    let measure = match (self.standing, self.heartbeat.activity) {
      (Standing::Woken, _) => Measure::Woken,
      (Standing::InPoll, Activity::Idle | Activity::Emitting | Activity::Requesting) => {
        Measure::InPoll
      }
      (Standing::InPoll, Activity::Working) | (Standing::Parked | Standing::Running, _) => {
        Measure::Call
      }
    };
    measure.stall(self.member, self.silence, self.busy, self.in_hand)
  }
}

/// What a fence that won decided, kept until its generation's end.
#[derive(Debug, Clone)]
struct Judged {
  /// The stage its loss is counted on: at the fence where the fence told it, and at the end where
  /// it did not.
  stage: Option<Stage>,
  /// The loss that the generation's end tells: what its claims were settled with, where the
  /// fence told none (a thread's stall). `None` where the fence told its loss itself (a build's, or
  /// a task's stall), and at the launch, where no loss is told.
  untold: Option<Loss>,
  /// Where the fence counted its loss, and that count stands still: the restart limit in force at
  /// that count, which the member is judged by at the generation's end. `None` where the fence
  /// counted nothing, or that count left again.
  counted: Option<u32>,
  /// The limit the member was fenced at: a cancelled task that is still there once it has passed
  /// again never yields.
  limit: Duration,
  /// When it was fenced.
  at: Moment,
  /// What `Tell(OutOfService)` says of it.
  stall: Stall,
  /// Whether it was a build fenced at its limit: only a build's own outcome retires its member.
  build: bool,
}

/// How a fenced generation ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum End {
  /// A thread returned late.
  Late,
  /// Its build answered `Unbuilt::Never`: it is not built again.
  Never,
  /// Its build panicked: the team builds no more.
  Panicked,
  /// It ended, and stated no end; or an end fact of another kind, read as its end: a `Lost`, an
  /// `Exited`, or a build that answered `Unbuilt::Later`.
  Other,
}

/// An end fact of a fenced generation, as its end reads it: its kind, the loss it explains, and a
/// build's own text, which a build's `Never` or panic puts in a `RetirementCause`.
#[derive(Debug)]
struct EndFact {
  end: End,
  explains: Option<Member>,
  reason: Utf8Bytes,
}

impl EndFact {
  /// An end that brought nothing but its kind.
  fn bare(end: End) -> Self {
    Self {
      end,
      explains: None,
      reason: Utf8Bytes::new(),
    }
  }
}

/// The member and the kind of an end fact: what a fenced generation's end can be. A build's
/// outcome is kept.
fn ending(fact: &Fact) -> Option<(Member, End)> {
  match *fact {
    Fact::Late(member) => Some((member, End::Late)),
    Fact::Unbuilt(member, Ok(Unbuilt::Never(_))) => Some((member, End::Never)),
    Fact::Unbuilt(member, Err(_)) => Some((member, End::Panicked)),
    Fact::Crashed(member)
    | Fact::Lost { member, .. }
    | Fact::Unbuilt(member, Ok(Unbuilt::Later(_)))
    | Fact::Exited { member, .. } => Some((member, End::Other)),
    Fact::Built(_) | Fact::Recovered { .. } | Fact::Flushed(_) | Fact::FlusherEnded(_) => None,
  }
}

/// Whom a fence blames, by the heartbeat it was set on and where the run word stood through the
/// proof's last period: the loss's kind, the stage it is counted on, and whether a lone item in
/// hand is blamed.
pub(crate) const fn blame(
  heartbeat: Reading,
  standing: Standing,
) -> (LossKind, Option<Stage>, bool) {
  match (heartbeat.activity, standing) {
    (_, Standing::Woken) => (LossKind::Starved, None, false),
    (Activity::Working, Standing::InPoll) if heartbeat.call => {
      (LossKind::Stalled, heartbeat.stage, true)
    }
    (Activity::Working, Standing::Parked | Standing::Running) if heartbeat.call => {
      if heartbeat.door {
        (LossKind::Stalled, None, false)
      } else {
        (LossKind::Stalled, heartbeat.stage, true)
      }
    }
    (Activity::Working, Standing::InPoll | Standing::Parked | Standing::Running) => {
      (LossKind::Stalled, heartbeat.stage, false)
    }
    (Activity::Idle | Activity::Emitting | Activity::Requesting, _) => {
      (LossKind::Stalled, None, false)
    }
  }
}

/// A measure that runs while `holds`, on one count of polls: kept where it ran already, started
/// at `now` where it did not, and none where it does not hold. It answers whether it was not kept:
/// a notice told for it is then told again once it runs long enough.
fn since(first: Option<Moment>, holds: bool, same: bool, now: Moment) -> (Option<Moment>, bool) {
  let kept = holds && same && first.is_some();
  let next = if kept {
    first
  } else if holds {
    Some(now)
  } else {
    None
  };
  (next, !kept)
}

/// `tiered`, with `limit` as its live word; `None` takes the live word away.
fn live(tiered: Tiered<Limit>, limit: Option<Limit>) -> Tiered<Limit> {
  match limit {
    Some(limit) => tiered.with(Tier::Live, limit),
    None => tiered.without_live(),
  }
}

/// The outcome that a generation's own loss gives what its claims hold.
fn displaced(loss: &Loss) -> Unanswered<Infallible> {
  Unanswered::Displaced(Displacement::Lost(loss.clone()))
}

/// The moment `by` after `now`, where the clock can read it: none where `by` is more nanoseconds
/// than a `u64` holds, or where the sum passes the clock's last moment. No timer is armed for a
/// moment that the clock cannot read: by the team's clock the limit it would end never comes.
fn later(now: Moment, by: Duration) -> Option<Moment> {
  let nanos = u64::try_from(by.as_nanos()).ok()?;
  now.as_nanos().checked_add(nanos).map(Moment::from_nanos)
}

/// A member's losses in a row: one count for each stage, one for the losses in no stage, the
/// generation each stage's count is from, and a loss forgiven before its own fact came.
#[derive(Debug, Clone)]
pub(crate) struct ConsecutiveLosses {
  /// The losses counted on each stage since it last returned `Ok`, at the stage's slot.
  stages: [u32; 3],
  /// The losses counted in no stage since any stage last returned `Ok`.
  outside: u32,
  /// The generation each stage's count is from: the one whose `Ok` last cleared it.
  since: [Generation; 3],
  /// The generation whose loss is forgiven: a suspect explained it before its own fact came.
  forgiven: Option<Generation>,
}

impl ConsecutiveLosses {
  /// No loss yet.
  pub(crate) const fn new() -> Self {
    Self {
      stages: [0; 3],
      outside: 0,
      since: [Generation::new(0); 3],
      forgiven: None,
    }
  }

  /// One more loss, on `stage`; `None`, in no stage.
  pub(crate) fn add(&mut self, stage: Option<Stage>) {
    match stage {
      Some(stage) => {
        let count = &mut self.stages[stage.slot()];
        *count = count.saturating_add(1);
      }
      None => self.outside = self.outside.saturating_add(1),
    }
  }

  /// `stage` returned `Ok` in `generation`. That stage's count is 0, and is from that generation;
  /// the count of the losses in no stage is 0 too.
  pub(crate) fn clear(&mut self, stage: Stage, generation: Generation) {
    self.stages[stage.slot()] = 0;
    self.since[stage.slot()] = generation;
    self.outside = 0;
  }

  /// The member's consecutive losses: its largest stage count, plus its losses in no stage.
  pub(crate) fn total(&self) -> u32 {
    let largest = self.stages.into_iter().max().unwrap_or(0);
    largest.saturating_add(self.outside)
  }

  /// The loss of the generation `lost` was explained, and leaves its member's count: the count for
  /// `work` goes down by one, and where that count is zero the count of the losses in no stage
  /// does. Neither moves where a fresh `Ok` of a later generation has cleared them since: only a
  /// pooled member explains a loss, and its one stage's `Ok` clears both.
  pub(crate) fn explain(&mut self, lost: Generation) {
    let work = Stage::Work.slot();
    if lost < self.since[work] {
      return;
    }
    if self.stages[work] > 0 {
      self.stages[work] -= 1;
    } else {
      self.outside = self.outside.saturating_sub(1);
    }
  }

  /// The loss of `generation` is forgiven, before its own fact came.
  pub(crate) fn forgive(&mut self, generation: Generation) {
    self.forgiven = Some(generation);
  }

  /// Whether the loss of `generation` is forgiven. It spends the mark, where the mark names that
  /// generation.
  pub(crate) fn is_forgiven(&mut self, generation: Generation) -> bool {
    if self.forgiven == Some(generation) {
      self.forgiven = None;
      true
    } else {
      false
    }
  }
}

/// The wait before a rebuild: nothing for a count of 0 or 1; from 2 on, `backoff × 2^(count − 2)`,
/// and never more than `max_backoff`. It saturates.
pub(crate) fn delay(consecutive_losses: u32, backoff: Duration, max_backoff: Duration) -> Duration {
  let Some(mut doublings) = consecutive_losses.checked_sub(2) else {
    return Duration::ZERO;
  };
  // In steps of 31 doublings at most, which a `u32` holds, until the maximum is reached.
  let mut wait = backoff;
  while doublings > 0 && !wait.is_zero() && wait < max_backoff {
    let step = doublings.min(31);
    wait = wait.saturating_mul(1_u32 << step);
    doublings -= step;
  }
  wait.min(max_backoff)
}

impl Supervisor {
  /// Outcome used for abort refusals and settlements: `Stranded` with the downstream death if the
  /// team ended on consecutive downstream panics, and `Stopped(Aborting)` otherwise.
  fn abort_outcome(&self) -> Unanswered<Infallible> {
    match &self.downstream_death {
      Some(death) => Unanswered::Stranded(death.clone()),
      None => Unanswered::Stopped(Stopping::Aborting),
    }
  }

  /// Checks whether consecutive downstream panics reached the restart limit in `Running` or
  /// `Graceful`, ending the team with `DeathCause::Downstream` and an immediate abort.
  fn downstream_died(
    &mut self,
    now: Moment,
    downstream_faults: u32,
    actions: &mut Vec<Action>,
  ) -> bool {
    if !matches!(self.phase, Phase::Running | Phase::Graceful)
      || downstream_faults == 0
      || downstream_faults < self.numbers.restart_limit
    {
      return false;
    }
    let death = Death::new(self.members[0].member(), DeathCause::Downstream);
    self.downstream_death = Some(death);
    self.abort(now, None, actions);
    true
  }

  pub(crate) fn width(&self) -> usize {
    self.members.len()
  }

  /// The supervisor's own parts, for recording a launch in a replay tape.
  #[cfg(feature = "replay")]
  pub(crate) fn taped(&self) -> (&Utf8Bytes, MemberKind, &Numbers, usize) {
    (&self.label, self.kind, &self.numbers, self.members.len())
  }

  /// Current effective stall timeout and its tier.
  pub(crate) fn stall_timeout(&self) -> crate::Effective<Limit> {
    self.numbers.stall_timeout.effective()
  }

  /// Current effective build timeout and its tier.
  pub(crate) fn build_timeout(&self) -> crate::Effective<Limit> {
    self.numbers.build_timeout.effective()
  }

  /// Number of threads told `Detached`.
  pub(crate) const fn detached(&self) -> usize {
    self.detached
  }

  /// Build timeout in effect when `member`'s current generation was spawned.
  pub(crate) fn build_limit(&self, member: MemberIndex) -> Duration {
    self.members[member.get() as usize].build_limit
  }

  /// Whether `member` has reported its first build standing during launch.
  pub(crate) fn is_built(&self, member: MemberIndex) -> bool {
    self.members[member.get() as usize].built.is_some()
  }

  /// Number of claims `member` held at its last sample.
  pub(crate) fn in_hand(&self, member: MemberIndex) -> usize {
    self.members[member.get() as usize].in_hand
  }

  /// Current activity of `member` as last sampled (`Working` while building).
  pub(crate) fn activity(&self, member: MemberIndex) -> Activity {
    let record = &self.members[member.get() as usize];
    if record.state() == MemberState::Building {
      return Activity::Working;
    }
    match record.watch.seen {
      Some(seen) if seen.generation == record.generation => seen.heartbeat.activity,
      _ => Activity::Idle,
    }
  }

  /// How long `member` has stood in its current activity (from build start while building).
  pub(crate) fn since(&self, member: MemberIndex, now: Moment) -> Duration {
    let record = &self.members[member.get() as usize];
    if record.state() == MemberState::Building {
      return now.saturating_since(record.spawned);
    }
    match record.watch.seen {
      Some(seen) if seen.generation == record.generation => now.saturating_since(seen.at),
      _ => Duration::ZERO,
    }
  }

  /// How long `member`'s current turn, or its `finish`, has worked, as last sampled.
  pub(crate) fn turn_for(&self, member: MemberIndex) -> Duration {
    let record = &self.members[member.get() as usize];
    if record.state() == MemberState::Building {
      return Duration::ZERO;
    }
    match record.watch.seen {
      Some(seen) if seen.generation == record.generation => record.watch.busy,
      _ => Duration::ZERO,
    }
  }

  /// How long `member` has stood woken and outside a poll, as last sampled.
  pub(crate) fn woken_for(&self, member: MemberIndex, now: Moment) -> Option<Duration> {
    let record = &self.members[member.get() as usize];
    if record.state() == MemberState::Building {
      return None;
    }
    match record.watch.seen {
      Some(seen) if seen.generation == record.generation => {
        record.watch.woken.map(|first| now.saturating_since(first))
      }
      _ => None,
    }
  }

  /// How long `member` has stood inside one poll, as last sampled.
  pub(crate) fn in_poll_for(&self, member: MemberIndex, now: Moment) -> Option<Duration> {
    let record = &self.members[member.get() as usize];
    if record.state() == MemberState::Building {
      return None;
    }
    match record.watch.seen {
      Some(seen) if seen.generation == record.generation => record
        .watch
        .in_poll
        .map(|first| now.saturating_since(first)),
      _ => None,
    }
  }
}

mod record;

#[cfg(test)]
mod tests;
