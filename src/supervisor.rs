#![allow(dead_code, reason = "driven from part 1e")]
//! A team's supervisor: the pure machine that is told what happened to the team's members, and
//! answers what its driver does.

use core::{convert::Infallible, num::NonZeroUsize, time::Duration};

use fairlane::Moment;
use smol_bytes::Utf8Bytes;

use crate::{
  Built, Death, DeathCause, Defect, Displacement, Event, Generation, Limit, Loss, LossKind,
  LossReport, Member, MemberIndex, MemberState, Phase, Retirement, RetirementCause, Stopping,
  TeamOptions, Tier, Tiered, Unanswered, Unbuilt, Watch,
  driver::Fact,
  heartbeat::{Reading, Run, Sample, Standing},
  ledger::Stage,
};

/// What a `Defect` says where the flusher ended with no stated end: rows F1 and F2.
pub(crate) const FLUSHER_ENDED: &str = "the flusher's guard was dropped, and no end was stated";

/// Whether a team's members are threads or tasks: rows B2 and B3, S10 and S12 differ by it.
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
  /// What one sample read: each member's words; and the flusher's generation, with its run word.
  Sampled {
    members: Vec<Sample>,
    flusher: Option<(u64, Run)>,
  },
  /// The driver's swap of a member's heartbeat won.
  Fenced(Member),
  /// A timer went off.
  Fired(Timer),
  /// The stop's flag, as one sample read it. `limit`: a graceful stop's deadline, or none; an
  /// aborting stop's grace, where `None` reads as no grace at all.
  Stop {
    stopping: Stopping,
    limit: Option<Duration>,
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
  /// Set one timer, to go off at that moment.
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
  /// The stop is over: the streams whose hook ran, and the threads left behind.
  Finish { finished: usize, detached: usize },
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
  flusher: Flusher,
  /// Whether the last flush was asked for.
  last_flush: bool,
  /// The streams finished by every `Exited` taken.
  finished: usize,
  /// The threads told `Detached`.
  detached: usize,
}

/// The team's live numbers, each limit as its tiers wrote it.
#[derive(Debug, Clone)]
struct Numbers {
  restart_limit: u32,
  backoff: Duration,
  max_backoff: Duration,
  stall_notice: Option<Duration>,
  stall_timeout: Tiered<Limit>,
  build_timeout: Tiered<Limit>,
  sample_period: Duration,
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

/// What the supervisor keeps of one member.
#[derive(Debug, Clone)]
struct Record {
  index: MemberIndex,
  state: MemberState,
  generation: Generation,
  /// Whether the supervisor has done with this generation: it has taken its end.
  done: bool,
  losses: ConsecutiveLosses,
  /// When this generation's build began.
  spawned: Moment,
  /// At the launch: when this generation reported that its state stands.
  built: Option<Moment>,
  /// What the last sample of this generation read in its claims; 0 where none was read.
  in_hand: usize,
}

impl Record {
  /// The member, at its generation.
  const fn member(&self) -> Member {
    Member::new(self.index, self.generation)
  }
}

/// What the supervisor keeps of the flusher.
#[derive(Debug, Clone, Default)]
struct Flusher {
  /// The generation that runs; `None` before the first.
  generation: Option<u64>,
  /// How many were spawned: the next one's generation.
  spawned: u64,
  /// Its count of polls, as last sampled.
  polls: Option<u64>,
  /// When a sample first read that count woken, and outside a poll.
  woken: Option<Moment>,
}

impl Supervisor {
  /// Row L1: a team of `width` members, launched at `now`, with what the launch answers.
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
    let records = (0..width.get())
      .map(|index| Record {
        index: MemberIndex::new(index as u32),
        state: MemberState::Building,
        generation: Generation::new(0),
        done: false,
        losses: ConsecutiveLosses::new(),
        spawned: now,
        built: None,
        in_hand: 0,
      })
      .collect();
    let mut supervisor = Self {
      label: team.label().clone(),
      kind: members,
      phase: Phase::Launching,
      builds: true,
      numbers,
      members: records,
      armed: Vec::new(),
      flusher: Flusher::default(),
      last_flush: false,
      finished: 0,
      detached: 0,
    };
    let mut actions = vec![Action::Tell(Event::Watched(supervisor.numbers.watch()))];
    for at in 0..width.get() {
      let member = supervisor.members[at].member();
      actions.push(Action::Spawn(member));
      supervisor.arm_build_timeout(now, member, &mut actions);
    }
    let sample = later(now, supervisor.numbers.sample_period);
    supervisor.arm(Timer::Sample, sample, &mut actions);
    (supervisor, actions)
  }

  /// Takes `input` in at `now`, and answers what it calls for, in order. An input that no row
  /// takes is dropped: it changes nothing, and answers nothing.
  pub(crate) fn handle(&mut self, now: Moment, input: Input) -> Vec<Action> {
    let mut actions = Vec::new();
    if self.phase == Phase::Stopped {
      return actions;
    }
    match input {
      Input::Fact(fact) => self.fact(now, fact, &mut actions),
      Input::Unspawned { member, reason } => self.unspawned(now, member, reason, &mut actions),
      Input::Sampled { members, flusher } => {
        self.sampled(&members);
        if let Some((generation, run)) = flusher {
          self.flusher_sampled(now, generation, run, &mut actions);
        }
      }
      Input::Fenced(_) => {}
      Input::Fired(timer) => {
        if self.take_timer(timer) {
          self.fired(now, timer, &mut actions);
        }
      }
      Input::Stop { stopping, limit } => self.stop(now, stopping, limit, &mut actions),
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
    self.members[member.get() as usize].state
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
        // Rows S5 and T7: a member that handled the loss of its own state.
        let Some(at) = self.current(member) else {
          return;
        };
        if !matches!(
          self.members[at].state,
          MemberState::Serving | MemberState::Leaving
        ) {
          return;
        }
        let loss = Loss::new(self.label.clone(), member, kind, left, reason);
        self.reclaim(at, Some(displaced(&loss)), actions);
        self.lose(now, at, loss, Some(turn.stage()), explains, actions);
      }
      Fact::Crashed(member) => self.crashed(now, member, actions),
      Fact::Recovered { member, stage } => {
        // Row S14: that stage's count is 0, and is from this generation.
        if let Some(at) = self.current(member)
          && self.members[at].state == MemberState::Serving
        {
          self.members[at].losses.clear(stage, member.generation());
        }
      }
      Fact::Exited {
        member, finished, ..
      } => self.exited(member, finished, actions),
      // Row T11: the last flush has returned, and the stop is over.
      Fact::Flushed => {
        if self.last_flush && matches!(self.phase, Phase::Graceful | Phase::Dead) {
          self.finish(actions);
        }
      }
      Fact::FlusherEnded(generation) => self.flusher_ended(generation, actions),
      Fact::Late(_) => {}
    }
  }

  /// A build stands: row S1, or a report at the launch.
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
        self.members[at].state = MemberState::Serving;
        actions.push(Action::Enlist(member));
        let took = now.saturating_since(self.members[at].spawned);
        actions.push(Action::Tell(Event::Built(Built::new(member, took))));
      }
      // A stop has begun: a state that stands then is enlisted by nobody, and its end follows.
      Phase::Graceful | Phase::Aborting | Phase::Dead | Phase::Stopped => {}
    }
  }

  /// A build gave no state: rows S2, S3 and S4, or a report at the launch.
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
    self.reclaim(at, None, actions);
    self.disarm(Timer::BuildTimeout(member), actions);
    match unbuilt {
      Ok(Unbuilt::Later(reason)) => {
        let loss = Loss::new(self.label.clone(), member, LossKind::Unbuilt, 0, reason);
        self.lose(now, at, loss, None, None, actions);
      }
      Ok(Unbuilt::Never(reason)) => self.retire(at, RetirementCause::Never(reason), actions),
      Err(message) => {
        self.builds = false;
        self.retire(at, RetirementCause::Panicked(message), actions);
        self.poison(actions);
      }
    }
  }

  /// The system gave no thread: row S2b, or a report at the launch.
  fn unspawned(
    &mut self,
    now: Moment,
    member: Member,
    reason: Utf8Bytes,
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
    self.reclaim(at, None, actions);
    self.disarm(Timer::BuildTimeout(member), actions);
    let loss = Loss::new(self.label.clone(), member, LossKind::Unspawned, 0, reason);
    self.lose(now, at, loss, None, None, actions);
  }

  /// A member is gone, and stated no end: rows S2c, S6 and T7, or a report at the launch.
  fn crashed(&mut self, now: Moment, member: Member, actions: &mut Vec<Action>) {
    let Some(at) = self.current(member) else {
      return;
    };
    let state = self.members[at].state;
    match state {
      MemberState::Building if self.phase == Phase::Launching => self.report_failed(at, actions),
      MemberState::Building => {
        self.reclaim(at, None, actions);
        self.disarm(Timer::BuildTimeout(member), actions);
        let loss = Loss::new(
          self.label.clone(),
          member,
          LossKind::Crashed,
          0,
          Utf8Bytes::new(),
        );
        self.lose(now, at, loss, None, None, actions);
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
        self.reclaim(at, Some(displaced(&loss)), actions);
        self.lose(now, at, loss, None, None, actions);
      }
      MemberState::Backoff
      | MemberState::Cancelling
      | MemberState::OutOfService
      | MemberState::Retired
      | MemberState::Exited
      | MemberState::Detached => {}
    }
  }

  /// A loss of the generation at `at`, told and counted: rows S5, S5a and S7. Its reclaim was
  /// answered first.
  fn lose(
    &mut self,
    now: Moment,
    at: usize,
    loss: Loss,
    stage: Option<Stage>,
    explains: Option<Member>,
    actions: &mut Vec<Action>,
  ) {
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
    self.after_loss(now, at, counted, actions);
  }

  /// Row S5a: a suspect blamed alone explains the loss of `lost`.
  fn explain(&mut self, lost: Member) {
    let Some(record) = self.members.get_mut(lost.index().get() as usize) else {
      return;
    };
    if record.state == MemberState::Retired {
      return;
    }
    if lost.generation() < record.generation
      || (lost.generation() == record.generation && record.done)
    {
      record.losses.explain(lost.generation());
    } else if lost.generation() == record.generation {
      record.losses.forgive(lost.generation());
    }
  }

  /// Row S4's second half: the team builds no more, so a member that waits for its rebuild has
  /// nobody coming. Each one, lowest index first, has its rebuild disarmed and retires, and row D1
  /// judges the team after each. Row S8 keeps the same check, as a guard.
  fn poison(&mut self, actions: &mut Vec<Action>) {
    let waiting: Vec<usize> = (0..self.members.len())
      .filter(|&at| self.members[at].state == MemberState::Backoff)
      .collect();
    for at in waiting {
      self.disarm(Timer::Rebuild(self.members[at].index), actions);
      self.retire(at, RetirementCause::Poisoned, actions);
    }
  }

  /// Row S7: after a loss, the member leaves, retires, or waits for its rebuild. Outside
  /// `Running`, in a stop or in a team that is dead, it leaves, and nothing is armed.
  fn after_loss(&mut self, now: Moment, at: usize, counted: bool, actions: &mut Vec<Action>) {
    if self.phase != Phase::Running {
      self.members[at].state = MemberState::Exited;
      return;
    }
    let total = self.members[at].losses.total();
    if !self.builds {
      self.retire(at, RetirementCause::Poisoned, actions);
    } else if counted && total >= self.numbers.restart_limit {
      self.retire(at, RetirementCause::RestartLimit, actions);
    } else {
      self.members[at].state = MemberState::Backoff;
      let wait = delay(total, self.numbers.backoff, self.numbers.max_backoff);
      let index = self.members[at].index;
      self.arm(Timer::Rebuild(index), later(now, wait), actions);
    }
  }

  /// The member at `at` will not be built again: `Tell(Retired)`, then row D1.
  fn retire(&mut self, at: usize, cause: RetirementCause, actions: &mut Vec<Action>) {
    self.members[at].state = MemberState::Retired;
    let member = self.members[at].member();
    let retirement = Retirement::new(member, cause);
    actions.push(Action::Tell(Event::Retired(retirement.clone())));
    self.died(member, DeathCause::Retired(retirement), actions);
  }

  /// Row D1: where `member` was the last in service, and none is coming, the team is dead.
  fn died(&mut self, member: Member, cause: DeathCause, actions: &mut Vec<Action>) {
    if self.phase != Phase::Running {
      return;
    }
    let serves = |record: &Record| {
      matches!(
        record.state,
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

  /// A timer that was armed went off.
  fn fired(&mut self, now: Moment, timer: Timer, actions: &mut Vec<Action>) {
    match timer {
      Timer::Sample => {
        let sample = later(now, self.numbers.sample_period);
        self.arm(Timer::Sample, sample, actions);
      }
      Timer::Rebuild(index) => self.rebuild(now, index, actions),
      Timer::Deadline => match self.phase {
        // Row T4: the graceful stop becomes an aborting one, with no grace left.
        Phase::Graceful => self.abort(now, None, actions),
        // Row T8: the deadline fires before the last flush has returned.
        Phase::Dead => self.finish(actions),
        Phase::Launching | Phase::Running | Phase::Aborting | Phase::Stopped => {}
      },
      Timer::Grace => {
        if self.phase == Phase::Aborting {
          self.grace_over(actions);
        }
      }
      Timer::BuildTimeout(_) => {}
    }
  }

  /// Row S8: a member's backoff is over, and it is built one generation on.
  fn rebuild(&mut self, now: Moment, index: MemberIndex, actions: &mut Vec<Action>) {
    let at = index.get() as usize;
    if self.phase != Phase::Running
      || self
        .members
        .get(at)
        .is_none_or(|record| record.state != MemberState::Backoff)
    {
      return;
    }
    if !self.builds {
      self.retire(at, RetirementCause::Poisoned, actions);
      return;
    }
    let record = &mut self.members[at];
    record.generation = Generation::new(record.generation.get().saturating_add(1));
    record.done = false;
    record.state = MemberState::Building;
    record.spawned = now;
    record.built = None;
    record.in_hand = 0;
    let member = record.member();
    actions.push(Action::Spawn(member));
    self.arm_build_timeout(now, member, actions);
  }

  /// What one sample read of each member.
  fn sampled(&mut self, members: &[Sample]) {
    for sample in members {
      if let Some(at) = self.current(sample.member) {
        self.members[at].in_hand = sample.in_hand;
      }
    }
  }

  /// A member ended as it was told, in a stop: its generation is reclaimed, and it leaves.
  fn exited(&mut self, member: Member, finished: usize, actions: &mut Vec<Action>) {
    let Some(at) = self.current(member) else {
      return;
    };
    let stopping = match self.phase {
      Phase::Graceful => Stopping::Graceful,
      Phase::Aborting => Stopping::Aborting,
      Phase::Launching | Phase::Running | Phase::Dead | Phase::Stopped => return,
    };
    let outcome = match self.members[at].state {
      MemberState::Serving | MemberState::Leaving => Some(Unanswered::Stopped(stopping)),
      MemberState::Building => None,
      MemberState::Backoff
      | MemberState::Cancelling
      | MemberState::OutOfService
      | MemberState::Retired
      | MemberState::Exited
      | MemberState::Detached => return,
    };
    self.reclaim(at, outcome, actions);
    self.members[at].state = MemberState::Exited;
    self.finished = self.finished.saturating_add(finished);
  }

  /// The stop's flag, as one sample read it.
  fn stop(
    &mut self,
    now: Moment,
    stopping: Stopping,
    limit: Option<Duration>,
    actions: &mut Vec<Action>,
  ) {
    match (self.phase, stopping) {
      (Phase::Launching, _) => self.launch_stopped(actions),
      (Phase::Running, Stopping::Graceful) => self.graceful(now, limit, actions),
      (Phase::Running | Phase::Graceful, Stopping::Aborting) => self.abort(now, limit, actions),
      (Phase::Graceful, Stopping::Graceful) => self.earlier_deadline(now, limit, actions),
      // Row T8: a dead team asks for its last flush, and keeps the stop's deadline.
      (Phase::Dead, Stopping::Graceful) => {
        if !self.last_flush {
          self.last_flush = true;
          actions.push(Action::Flush { last: true });
        }
        self.earlier_deadline(now, limit, actions);
      }
      (Phase::Dead, Stopping::Aborting) => self.finish(actions),
      // Rows T9 and T10: a stop under way, or over, answers nothing more.
      (Phase::Aborting | Phase::Stopped, _) => {}
    }
  }

  /// Row T1: a graceful stop. Each member in service leaves once it reads the end of its work.
  fn graceful(&mut self, now: Moment, deadline: Option<Duration>, actions: &mut Vec<Action>) {
    self.phase = Phase::Graceful;
    actions.push(Action::Refuse(Unanswered::Stopped(Stopping::Graceful)));
    actions.push(Action::Close);
    if let Some(deadline) = deadline {
      self.arm(Timer::Deadline, later(now, deadline), actions);
    }
    self.leave(false, actions);
  }

  /// Row T5: an aborting stop. What is queued is let go, every member is signalled, and the grace
  /// begins; where there is none, it is over at once (row T6).
  fn abort(&mut self, now: Moment, grace: Option<Duration>, actions: &mut Vec<Action>) {
    self.phase = Phase::Aborting;
    let stopped = Unanswered::Stopped(Stopping::Aborting);
    actions.push(Action::Refuse(stopped.clone()));
    actions.push(Action::Close);
    actions.push(Action::Sweep(stopped));
    self.leave(true, actions);
    match grace {
      Some(grace) => self.arm(Timer::Grace, later(now, grace), actions),
      None => self.grace_over(actions),
    }
  }

  /// What a stop does to each member: one in service leaves, and is signalled where the stop
  /// aborts; one that builds is signalled, and its build's limit disarmed, since nothing is judged
  /// at a stop; one in backoff has its rebuild disarmed, and ends.
  fn leave(&mut self, aborting: bool, actions: &mut Vec<Action>) {
    for at in 0..self.members.len() {
      let member = self.members[at].member();
      let state = self.members[at].state;
      match state {
        MemberState::Serving | MemberState::Leaving => {
          self.members[at].state = MemberState::Leaving;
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
          self.members[at].state = MemberState::Exited;
        }
        MemberState::Cancelling
        | MemberState::OutOfService
        | MemberState::Retired
        | MemberState::Exited
        | MemberState::Detached => {}
      }
    }
  }

  /// Row T10: a graceful stop's deadline is armed where none is, or where this one is earlier.
  fn earlier_deadline(
    &mut self,
    now: Moment,
    deadline: Option<Duration>,
    actions: &mut Vec<Action>,
  ) {
    let Some(deadline) = deadline else {
      return;
    };
    let at = later(now, deadline);
    let armed = self
      .armed
      .iter()
      .find(|(timer, _)| *timer == Timer::Deadline)
      .map(|&(_, armed)| armed);
    if armed.is_none_or(|armed| at < armed) {
      self.arm(Timer::Deadline, at, actions);
    }
  }

  /// Row T6: the grace is over. Each member still there is reclaimed, and is cancelled, or, a
  /// thread, left behind.
  fn grace_over(&mut self, actions: &mut Vec<Action>) {
    for at in 0..self.members.len() {
      let outcome = match self.members[at].state {
        MemberState::Serving | MemberState::Leaving => {
          Some(Unanswered::Stopped(Stopping::Aborting))
        }
        MemberState::Building => None,
        MemberState::Backoff
        | MemberState::Cancelling
        | MemberState::OutOfService
        | MemberState::Retired
        | MemberState::Exited
        | MemberState::Detached => continue,
      };
      self.reclaim(at, outcome, actions);
      self.cancel_or_detach(at, actions);
    }
    self.finish(actions);
  }

  /// A member whose stop is over while it still runs: a task is cancelled, and a thread is left
  /// behind, and counted.
  fn cancel_or_detach(&mut self, at: usize, actions: &mut Vec<Action>) {
    let member = self.members[at].member();
    match self.kind {
      MemberKind::Task => {
        actions.push(Action::Cancel(member));
        self.members[at].state = MemberState::Exited;
      }
      MemberKind::Thread => {
        actions.push(Action::Tell(Event::Detached(member)));
        self.detached = self.detached.saturating_add(1);
        self.members[at].state = MemberState::Detached;
      }
    }
  }

  /// Rows T2 and T3, and row T6 where nobody is left: what a stop does once its members are gone.
  fn after_stop(&mut self, actions: &mut Vec<Action>) {
    let holds = |states: &[MemberState]| {
      self
        .members
        .iter()
        .any(|record| states.contains(&record.state))
    };
    let reading = holds(&[MemberState::Leaving, MemberState::Cancelling]);
    let there = holds(&[
      MemberState::Leaving,
      MemberState::Building,
      MemberState::Cancelling,
    ]);
    match self.phase {
      Phase::Graceful if !self.last_flush && !reading => {
        self.last_flush = true;
        actions.push(Action::Sweep(Unanswered::Stopped(Stopping::Graceful)));
        actions.push(Action::Flush { last: true });
      }
      Phase::Aborting if !there => self.grace_over(actions),
      Phase::Launching
      | Phase::Running
      | Phase::Graceful
      | Phase::Aborting
      | Phase::Dead
      | Phase::Stopped => {}
    }
  }

  /// Rows F1 and F2: the flusher ended, and stated no end.
  fn flusher_ended(&mut self, generation: u64, actions: &mut Vec<Action>) {
    if self.flusher.generation != Some(generation) {
      return;
    }
    let defect = Action::Tell(Event::Defect(Defect::new(FLUSHER_ENDED)));
    match self.phase {
      Phase::Running | Phase::Graceful | Phase::Dead if !self.last_flush => {
        self.spawn_flusher(actions);
        actions.push(Action::Flush { last: false });
        actions.push(defect);
      }
      // That end is read as `Flushed`.
      Phase::Graceful | Phase::Dead => {
        actions.push(defect);
        self.finish(actions);
      }
      Phase::Launching | Phase::Running | Phase::Aborting | Phase::Stopped => {}
    }
  }

  /// Row F3: a flusher that stands woken and not run, on one count of its polls, for a whole
  /// sample period is replaced.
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
        self.spawn_flusher(actions);
        actions.push(Action::Flush {
          last: self.last_flush,
        });
      }
      Some(_) => {}
    }
  }

  /// Row S15: a live number changed. It is kept, and read at its next use; a moved timeout is
  /// watched again.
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
    self.reclaim(at, None, actions);
    self.disarm(Timer::BuildTimeout(member), actions);
    self.members[at].state = MemberState::Exited;
    self.members[at].built = None;
    self.launched(actions);
  }

  /// Rows L2 and L3: once every member has reported, the launch stands, or is refused.
  fn launched(&mut self, actions: &mut Vec<Action>) {
    let reported =
      |record: &Record| record.built.is_some() || record.state != MemberState::Building;
    if !self.members.iter().all(reported) {
      return;
    }
    if self.members.iter().all(|record| record.built.is_some()) {
      self.staffed(actions);
    } else {
      self.unstaffed(actions);
    }
  }

  /// Row L2: every member is built.
  fn staffed(&mut self, actions: &mut Vec<Action>) {
    actions.extend(
      self
        .members
        .iter()
        .map(|record| Action::Enlist(record.member())),
    );
    self.spawn_flusher(actions);
    for record in &mut self.members {
      record.state = MemberState::Serving;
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

  /// Row L3: one member or more is not built.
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
      self.reclaim(at, None, actions);
      actions.push(Action::Signal(self.members[at].member()));
      self.members[at].state = MemberState::Exited;
    }
    if let Some(failed) = failed {
      actions.push(Action::Unstaff(failed));
    }
    self.finish(actions);
  }

  /// Row L4: a stop in `Launching`, where the constructor's future was dropped.
  fn launch_stopped(&mut self, actions: &mut Vec<Action>) {
    let building: Vec<usize> = (0..self.members.len())
      .filter(|&at| self.members[at].state == MemberState::Building)
      .collect();
    for at in building {
      let member = self.members[at].member();
      let unreported = self.members[at].built.is_none();
      self.reclaim(at, None, actions);
      actions.push(Action::Signal(member));
      if unreported {
        self.cancel_or_detach(at, actions);
      } else {
        self.members[at].state = MemberState::Exited;
      }
    }
    self.finish(actions);
  }

  /// `Finish`, last. A member still building is reclaimed before it, and is cancelled, or, a
  /// thread, left behind: no member reads `Building` in a team that stopped. Every timer still
  /// armed is disarmed, and nothing is answered after it.
  fn finish(&mut self, actions: &mut Vec<Action>) {
    let building: Vec<usize> = (0..self.members.len())
      .filter(|&at| self.members[at].state == MemberState::Building)
      .collect();
    for at in building {
      self.reclaim(at, None, actions);
      self.cancel_or_detach(at, actions);
    }
    let mut armed: Vec<Timer> = self.armed.drain(..).map(|(timer, _)| timer).collect();
    armed.sort_by_key(|timer| timer.order());
    actions.extend(armed.into_iter().map(Action::Disarm));
    actions.push(Action::Finish {
      finished: self.finished,
      detached: self.detached,
    });
    self.phase = Phase::Stopped;
  }

  /// Starts the team's flusher, one generation on.
  fn spawn_flusher(&mut self, actions: &mut Vec<Action>) {
    self.flusher.generation = Some(self.flusher.spawned);
    self.flusher.spawned = self.flusher.spawned.saturating_add(1);
    self.flusher.polls = None;
    self.flusher.woken = None;
    actions.push(Action::SpawnFlusher);
  }

  /// Closes every cell of the generation at `at`, which leaves `Building`, `Serving` or
  /// `Leaving`: the reclaim every departure has. The supervisor has done with that generation.
  fn reclaim(
    &mut self,
    at: usize,
    outcome: Option<Unanswered<Infallible>>,
    actions: &mut Vec<Action>,
  ) {
    let record = &mut self.members[at];
    record.done = true;
    actions.push(Action::Reclaim {
      member: record.member(),
      outcome,
    });
  }

  /// Arms the build's limit for `member`, where the build timeout is a time.
  fn arm_build_timeout(&mut self, now: Moment, member: Member, actions: &mut Vec<Action>) {
    if let Limit::After(limit) = self.numbers.build_timeout.effective().value() {
      self.arm(Timer::BuildTimeout(member), later(now, limit), actions);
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
      .filter(|&at| self.members[at].state == MemberState::Building)
  }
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

/// The moment `by` after `now`, saturating.
fn later(now: Moment, by: Duration) -> Moment {
  let nanos = u64::try_from(by.as_nanos()).unwrap_or(u64::MAX);
  Moment::from_nanos(now.as_nanos().saturating_add(nanos))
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

  /// Rule r2: one more loss, on `stage`; `None`, in no stage.
  pub(crate) fn add(&mut self, stage: Option<Stage>) {
    match stage {
      Some(stage) => {
        let count = &mut self.stages[stage.slot()];
        *count = count.saturating_add(1);
      }
      None => self.outside = self.outside.saturating_add(1),
    }
  }

  /// Rule r1: `stage` returned `Ok` in `generation`. That stage's count is 0, and is from that
  /// generation; the count of the losses in no stage is 0 too.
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

  /// Rule r4: the loss of the generation `lost` was explained. It leaves the count for `work`,
  /// where it is still in it: where that count is above zero, and is from `lost` or an earlier
  /// generation. A fresh `Ok` of a later generation has taken it out already.
  pub(crate) fn explain(&mut self, lost: Generation) {
    let work = Stage::Work.slot();
    if lost >= self.since[work] && self.stages[work] > 0 {
      self.stages[work] -= 1;
    }
  }

  /// Row S5a's second line: the loss of `generation` is forgiven, before its own fact came.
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
  let Some(doublings) = consecutive_losses.checked_sub(2) else {
    return Duration::ZERO;
  };
  backoff
    .saturating_mul(1_u32 << doublings.min(31))
    .min(max_backoff)
}

#[cfg(test)]
mod tests;
