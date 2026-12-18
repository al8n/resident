#![allow(
  dead_code,
  reason = "the tests' own team: a door that only a later law calls is still theirs"
)]
//! One pooled team, whole, on one thread: the supervisor, a ledger for each built state, the real
//! channel, the cells and the hands, scripted bodies and builds, and an order of who moves next.
//! It starts no thread, parks nothing, and reads no clock: time is a number that its law moves.
//!
//! Every actor moves one step at a time, and a step is never interrupted. One round of
//! [`settle`](Sim::settle) moves the driver until it has nothing left; then each member, by its
//! index, until it cannot move; then the flusher, the guard, and each producer. The audit reads
//! the team after every step.

mod audit;
mod freeze;
mod member;
mod plan;
mod run;
mod stand;

use core::{
  any::Any,
  mem,
  panic::AssertUnwindSafe,
  task::{Context, Poll},
  time::Duration,
};
use std::{
  collections::{BTreeMap, BTreeSet, VecDeque},
  panic::catch_unwind,
  sync::Arc,
  task::Waker,
};

use fairlane::{Elapsed, FirstOf, Moment, PassLimit, Quota, Receiver, Sender};
use smol_bytes::Utf8Bytes;

use self::{
  freeze::{Clauses, Note},
  member::{At, Ctx, Gen},
  plan::{BuildAct, DropAct, Gate, HookAct, Plan},
  stand::{FlusherFlag, FlusherWaker, Heard, SimClock},
};
use crate::{
  CallbackKind, CallbackPanic, Downstream, Event, Fate, Member, MemberIndex, MemberState, Outcome,
  Parent, Priority, ShutdownReport, Stopping, Unanswered,
  cell::{LateMarks, Owed},
  claim::{Claims, Guarded, LateLends, let_go},
  driver::{Counted, Fact, Raised, Record},
  event::tell,
  fixtures::{Below, Edge, LABEL, Log, Stub, Ticket, fingerprint},
  heartbeat::Standing,
  member::{Caught, Hands, Shares},
  pooled::{self, Band, Banded, Envelope, Resolved},
  quarantine::Quarantine,
  supervisor::{Action, Input, Supervisor, Timer},
  team::Finished,
};

/// An output: its item's id, and its number among that item's outputs.
type Out = (u64, u64);

/// A message of the team's channel.
type Message = Banded<crate::fixtures::Item, Ticket, Priority>;

/// The channel's policy: `fairlane`'s default pair, over the `Sim`'s clock.
type Policy = FirstOf<PassLimit<Band<Priority>>, Elapsed<Band<Priority>, SimClock>>;

/// The team's sender.
type SimSender = Sender<Message, Band<Priority>, Policy>;

/// The team's receiver.
type SimReceiverEnd = Receiver<Message, Band<Priority>, Policy>;

/// A generation's receiver cell.
type SimReceiver = crate::cell::ReceiverCell<Message, Band<Priority>, Policy>;

/// A generation's hands.
type SimHands = Hands<crate::fixtures::Item, Ticket, Edge<Out>, Out>;

/// One link of a sample: after its timer's answer, the stop's flag, and then every member's words.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Link {
  Stop,
  Sampled,
}

/// What the driver lets go of in one answer, for the guard to drop: every clone first, then the
/// rest, then each task it cancelled while it was parked.
#[derive(Default)]
struct Letting {
  clones: Vec<Edge<Out>>,
  rest: Vec<Box<dyn Any>>,
  tasks: Vec<usize>,
}

impl Letting {
  fn is_empty(&self) -> bool {
    self.clones.is_empty() && self.rest.is_empty() && self.tasks.is_empty()
  }
}

/// The flusher: a flag, whether its next flush is its last, its generation, and its own clone of
/// the downstream.
struct Flusher {
  flag: Arc<FlusherFlag>,
  waker: Waker,
  last: bool,
  generation: Option<u64>,
  clone: Option<Edge<Out>>,
  /// Whether its last flush returned.
  ended: bool,
}

/// One pooled team on one thread.
struct Sim {
  plan: Plan,
  now: Moment,
  clock: SimClock,
  log: Log,
  below: Below<Out>,
  resolved: Resolved<Priority>,
  quota: Quota<Band<Priority>>,
  supervisor: Option<Supervisor>,
  tx: Option<SimSender>,
  rx: Option<SimReceiverEnd>,
  /// The driver's own clone of the downstream.
  driver: Option<Edge<Out>>,
  quarantine: Arc<Quarantine>,
  /// The team's late marks.
  late: Arc<LateMarks<u64>>,
  /// The team's late lends.
  lends: Arc<LateLends<Ticket>>,
  heard: Heard,
  events: Vec<(Moment, Event)>,
  // The driver.
  answer: VecDeque<Action>,
  chain: VecDeque<Link>,
  owed: VecDeque<Member>,
  inputs: VecDeque<Input>,
  facts: VecDeque<Fact>,
  due: Option<Timer>,
  letting: Letting,
  armed: Vec<(Timer, Moment, u64)>,
  arming: u64,
  /// The team's record: its stop's flag, and its count of the downstream's panics.
  record: Arc<Record>,
  /// The `Sim`'s token of the team's input, until the input ends.
  input: Option<Counted>,
  refused: bool,
  staffed: bool,
  done: bool,
  // The other actors.
  gens: Vec<Gen>,
  flusher: Flusher,
  guard: VecDeque<Letting>,
  gates: BTreeSet<Gate>,
  finished: Finished,
  hooks: usize,
  faulted: BTreeSet<u64>,
  // The tickets.
  stubs: BTreeMap<u64, Arc<Stub>>,
  unsent: BTreeSet<u64>,
  unsettled: BTreeSet<u64>,
  workers: BTreeMap<u64, Member>,
  withdrawn: BTreeSet<u64>,
  // What the audit reads, and what a law names as left out.
  steps: u64,
  marks_read: usize,
  marked: BTreeMap<u64, audit::Marked>,
  left_out: BTreeSet<u64>,
  clones_out: usize,
  fenced: bool,
  aborted: bool,
  stop_at: Option<u64>,
  last_settled_at: u64,
  told_at_finish: Option<usize>,
  /// Whether each `Lost` fact the driver took explains another loss, in order.
  explained: Vec<bool>,
  // The freeze law.
  /// The clauses read at every rest, where a law reads them.
  clauses: Option<Clauses>,
  /// What names the run in what a failing reading says.
  label: String,
  /// The member, and the count of its steps after the launch's `Staff`, after which its
  /// generation is frozen.
  freeze_after: Option<(MemberIndex, u64)>,
  /// Each member's count of steps after the launch's `Staff`.
  place_steps: BTreeMap<MemberIndex, u64>,
  /// Each step of each member's place, where a law traces them.
  places: Option<BTreeMap<MemberIndex, Vec<Note>>>,
  /// The moment of the sample that read the stop.
  stop_read_at: Option<Moment>,
  /// The moment the finish was answered.
  finished_at: Option<Moment>,
  /// The producers of a seeded run.
  producers: Vec<run::Producer>,
}

impl Sim {
  /// A team of `plan`'s, not launched yet.
  fn new(plan: Plan) -> Self {
    let log = Log::default();
    let below = Below::new(plan.room, &log);
    let driver = below.edge();
    let resolved = plan.resolved();
    let quota = resolved.quota();
    let clock = SimClock::default();
    let policy = FirstOf::new(
      PassLimit::default(),
      Elapsed::with_clock(fairlane::DEFAULT_MAX_WAIT, clock.clone()),
    );
    let (tx, rx) = fairlane::channel_with(resolved.bands().clone(), policy)
      .expect("a resolved team's channel is made");
    let quarantine = Arc::new(Quarantine::new(resolved.team().quarantine()));
    let (record, input) = Record::new();
    let flag = Arc::new(FlusherFlag::default());
    let flusher = Flusher {
      waker: FlusherWaker::waker(&flag),
      flag,
      last: false,
      generation: None,
      clone: None,
      ended: false,
    };
    Self {
      plan,
      now: Moment::from_nanos(0),
      clock,
      log,
      below,
      resolved,
      quota,
      supervisor: None,
      tx: Some(tx),
      rx: Some(rx),
      driver: Some(driver),
      quarantine,
      late: Arc::new(LateMarks::new()),
      lends: Arc::new(LateLends::new()),
      heard: Heard::default(),
      events: Vec::new(),
      answer: VecDeque::new(),
      chain: VecDeque::new(),
      owed: VecDeque::new(),
      inputs: VecDeque::new(),
      facts: VecDeque::new(),
      due: None,
      letting: Letting::default(),
      armed: Vec::new(),
      arming: 0,
      record,
      input: Some(input),
      refused: false,
      staffed: false,
      done: false,
      gens: Vec::new(),
      flusher,
      guard: VecDeque::new(),
      gates: BTreeSet::new(),
      finished: Finished::new(),
      hooks: 0,
      faulted: BTreeSet::new(),
      stubs: BTreeMap::new(),
      unsent: BTreeSet::new(),
      unsettled: BTreeSet::new(),
      workers: BTreeMap::new(),
      withdrawn: BTreeSet::new(),
      steps: 0,
      marks_read: 0,
      marked: BTreeMap::new(),
      left_out: BTreeSet::new(),
      clones_out: 0,
      fenced: false,
      aborted: false,
      stop_at: None,
      last_settled_at: 0,
      told_at_finish: None,
      explained: Vec::new(),
      clauses: None,
      label: String::new(),
      freeze_after: None,
      place_steps: BTreeMap::new(),
      places: None,
      stop_read_at: None,
      finished_at: None,
      producers: Vec::new(),
    }
  }

  /// The launch's answer is run, and the team settles.
  fn launch(&mut self) {
    self.start();
    self.settle();
  }

  /// The launch's answer waits for the driver; nobody has moved yet.
  fn start(&mut self) {
    let width = self.resolved.width();
    let (supervisor, actions) =
      Supervisor::launch(self.resolved.team(), width, self.plan.kind, self.now);
    self.supervisor = Some(supervisor);
    self.answer.extend(actions);
  }

  /// A producer commits the item `id` to `lane`, through a permit; its ticket's id is `id`.
  /// Nobody else moves. A send that the team refuses hands its claim back, unsent.
  ///
  /// # Panics
  ///
  /// Before the launch's `Staff`: a caller has no team to send into until then.
  fn send(&mut self, lane: Priority, id: u64) -> u64 {
    assert!(
      self.staffed,
      "a send before the launch's `Staff` is a defect of its test"
    );
    let (ticket, stub) = Ticket::new(id, &self.log);
    if self.plan.withdrawn(id) {
      stub.let_go();
      self.withdrawn.insert(id);
    }
    self.stubs.insert(id, stub);
    let tx = self.tx.as_ref().filter(|_| !self.refused);
    let Some(tx) = tx else {
      // Its claim goes back to its producer, unsettled.
      self.unsent.insert(id);
      return id;
    };
    let permit = tx
      .try_reserve(Band::Work(lane))
      .expect("a law sends into a lane that has room");
    let envelope = Envelope::new(self.plan.item(id), ticket);
    assert!(
      pooled::send(permit, envelope).is_ok(),
      "a permit of a caller's lane sends"
    );
    self.unsettled.insert(id);
    self.note_commits();
    id
  }

  /// The item `id`'s caller lets go of it.
  fn let_go(&mut self, id: u64) {
    self.stubs[&id].let_go();
    self.withdrawn.insert(id);
  }

  /// Rounds, until a whole round moves nothing.
  fn settle(&mut self) {
    let mut budget: u32 = 1_000_000;
    loop {
      let mut moved = false;
      while self.driver_step() {
        moved = true;
        self.audit("the driver");
      }
      let mut order: Vec<usize> = (0..self.gens.len()).collect();
      order.sort_by_key(|&g| {
        let member = self.gens[g].member;
        (member.index(), member.generation())
      });
      for g in order {
        while self.can_move(g) {
          self.member_step(g);
          moved = true;
          self.audit("a member");
        }
      }
      while self.flusher_step() {
        moved = true;
        self.audit("the flusher");
      }
      while self.guard_step() {
        moved = true;
        self.audit("the guard");
      }
      for p in 0..self.producers.len() {
        while self.producer_step(p) {
          moved = true;
          self.audit("a producer");
        }
      }
      if !moved {
        self.read_clauses();
        return;
      }
      budget -= 1;
      assert!(budget > 0, "the team never comes to rest");
    }
  }

  /// Settles; then fires every timer that is armed for a moment up to `to`, the earliest first,
  /// setting `now` to each timer's own moment and settling after each; then sets `now` to `to`.
  fn advance(&mut self, to: Duration) {
    let to = moment(to);
    assert!(to >= self.now, "time goes forward");
    self.settle();
    while !self.done
      && let Some((timer, at)) = self.next_timer(to)
    {
      self.armed.retain(|&(armed, ..)| armed != timer);
      self.set_now(at.max(self.now));
      self.due = Some(timer);
      self.settle();
    }
    self.set_now(to);
  }

  /// The members whose woken mark is set, and that are outside a poll.
  fn woken(&self) -> Vec<MemberIndex> {
    self
      .gens
      .iter()
      .filter(|generation| !generation.ended && generation.is_woken())
      .map(|generation| generation.member.index())
      .collect()
  }

  /// Member `index`'s generation is never moved again, from its next place to stop on.
  fn freeze(&mut self, index: MemberIndex) {
    let g = self.current(index);
    let now = self.now;
    let generation = &mut self.gens[g];
    generation.freeze_asked = true;
    if !generation.frozen && generation.at_a_stop() {
      generation.freeze_now(now);
    }
  }

  /// Member `index` is not moved until it is released.
  fn hold(&mut self, index: MemberIndex) {
    let g = self.current(index);
    self.gens[g].held = true;
  }

  /// Member `index` moves again.
  fn release(&mut self, index: MemberIndex) {
    let g = self.current(index);
    self.gens[g].held = false;
  }

  /// Moves member `index` alone until its next step is `at`.
  ///
  /// # Panics
  ///
  /// Where the member parks, or ends, first.
  fn run_to(&mut self, index: MemberIndex, at: At) {
    let g = self.current(index);
    while !self.gens[g].is_at(at) {
      let was_parked = self.gens[g].is_parked();
      assert!(
        self.can_move(g),
        "member {index} cannot move before it comes to {at:?}"
      );
      self.member_step(g);
      self.audit("a member");
      assert!(
        was_parked || !self.gens[g].is_parked(),
        "member {index} parked before it came to {at:?}"
      );
    }
  }

  /// Member `index`'s generation's claims.
  fn claims(&self, index: MemberIndex) -> &Claims<Ticket> {
    &self.gens[self.current(index)].claims
  }

  /// Member `index`'s generation's downstream cell.
  fn downstream(&self, index: MemberIndex) -> &crate::cell::DownstreamCell<Edge<Out>, u64> {
    &self.gens[self.current(index)].downstream
  }

  /// Raises the stop's flag. Two stops raised before one sample merge in it: an abort over a
  /// graceful stop, the shortest grace, the earliest deadline.
  fn stop(&mut self, stopping: Stopping, limit: Option<Duration>) {
    self.record.stop.raise(Raised { stopping, limit });
    self.stop_at.get_or_insert(self.steps);
  }

  /// The input ends: a graceful stop, with no deadline. The first end lets the `Sim`'s token of
  /// input go, the last one, whose drop raises it; a later end raises it again by hand.
  fn end_input(&mut self) {
    match self.input.take() {
      Some(last) => {
        drop(last);
        self.stop_at.get_or_insert(self.steps);
      }
      None => self.stop(Stopping::Graceful, None),
    }
  }

  /// Opens `gate`: whatever waits on it goes on.
  fn open(&mut self, gate: Gate) {
    self.gates.insert(gate);
    for generation in &self.gens {
      if generation.awaits(gate) {
        generation.wake();
      }
    }
  }

  /// The node below.
  const fn below(&self) -> &Below<Out> {
    &self.below
  }

  /// What ticket `id` was settled with, or nothing yet.
  fn outcome(&self, id: u64) -> Option<Result<u64, Unanswered<&'static str>>> {
    self.stubs[&id].outcome()
  }

  /// The member whose hands settled ticket `id`, where a member's did.
  fn worker(&self, id: u64) -> Option<Member> {
    self.workers.get(&id).copied()
  }

  /// Ticket `id`'s claim is out of every place, in the law's own hands: it is settled by nobody.
  fn leave_out(&mut self, id: u64) {
    self.left_out.insert(id);
  }

  /// One clone of the downstream is out of every place, in the law's own hands.
  fn leave_out_a_clone(&mut self) {
    self.clones_out += 1;
  }

  /// Member `index`'s hook does `act`, from now on.
  fn set_hook(&mut self, index: MemberIndex, act: HookAct) {
    self.plan.set_hook(index.get(), act);
  }

  /// The drop of `member`'s state does `act`, from now on.
  fn set_drop(&mut self, member: Member, act: DropAct) {
    self
      .plan
      .set_drop(member.index().get(), member.generation().get(), act);
  }

  /// Every event told, in order, each with the moment it was told at.
  fn events(&self) -> &[(Moment, Event)] {
    &self.events
  }

  /// Member `index`'s state, as the supervisor reads it.
  fn state(&self, index: MemberIndex) -> MemberState {
    self
      .supervisor
      .as_ref()
      .expect("the team was launched")
      .state(index)
  }

  /// Whether each `Lost` fact that the driver took explains another loss, in order.
  fn explained(&self) -> &[bool] {
    &self.explained
  }

  /// How many facts were sent, and not taken.
  fn facts_waiting(&self) -> usize {
    self.facts.len()
  }

  /// The generation of member `index` that makes its place's `count`-th step after the launch's
  /// `Staff` is frozen once it has made it, at its next place to stop on.
  fn freeze_after(&mut self, index: MemberIndex, count: u64) {
    self.freeze_after = Some((index, count));
  }

  /// Each step of each member's place is traced.
  fn trace_places(&mut self) {
    self.places = Some(BTreeMap::new());
  }

  /// The steps of member `index`'s place, as they were traced.
  fn places(&self, index: MemberIndex) -> &[Note] {
    self
      .places
      .as_ref()
      .and_then(|places| places.get(&index))
      .map(Vec::as_slice)
      .unwrap_or_default()
  }

  /// Whether the team has finished.
  const fn is_done(&self) -> bool {
    self.done
  }

  /// The moment each frozen member's freeze took effect.
  fn frozen_moments(&self) -> Vec<Moment> {
    self
      .gens
      .iter()
      .filter_map(|generation| generation.frozen_at)
      .collect()
  }

  /// The moment of the sample that read the stop, where one did.
  const fn stop_read_at(&self) -> Option<Moment> {
    self.stop_read_at
  }

  /// The moment now.
  const fn now(&self) -> Moment {
    self.now
  }

  // The driver.

  /// One step of the driver: one action of the answer it works through; or, with none left, one
  /// input. Nothing is taken after the finish.
  fn driver_step(&mut self) -> bool {
    if self.done {
      return false;
    }
    if let Some(action) = self.answer.pop_front() {
      self.act(action);
      if self.answer.is_empty() {
        self.hand_over();
      }
      self.steps += 1;
      self.settled_by(None);
      return true;
    }
    let Some(input) = self.next_input() else {
      return false;
    };
    let supervisor = self
      .supervisor
      .as_mut()
      .expect("the team was launched before its driver moves");
    let actions = supervisor.handle(self.now, input);
    self.answer.extend(actions);
    self.steps += 1;
    true
  }

  /// The next input: the rest of a sample; then a `Fenced` that is owed; then an input of the
  /// driver's own; then the oldest fact; then the timer that time reached.
  fn next_input(&mut self) -> Option<Input> {
    while let Some(link) = self.chain.pop_front() {
      match link {
        Link::Stop => {
          if let Some(Raised { stopping, limit }) = self.record.stop.take() {
            self.stop_read_at.get_or_insert(self.now);
            return Some(Input::Stop { stopping, limit });
          }
        }
        Link::Sampled => return Some(self.sampled()),
      }
    }
    if let Some(member) = self.owed.pop_front() {
      return Some(Input::Fenced(member));
    }
    if let Some(input) = self.inputs.pop_front() {
      return Some(input);
    }
    if let Some(fact) = self.facts.pop_front() {
      if let Fact::Lost { explains, .. } = &fact {
        self.explained.push(explains.is_some());
      }
      return Some(Input::Fact(fact));
    }
    let timer = self.due.take()?;
    if timer == Timer::Sample {
      self.chain.extend([Link::Stop, Link::Sampled]);
    }
    Some(Input::Fired(timer))
  }

  /// What one sample reads: every member in service, by that generation's words; and the
  /// flusher's generation, with its run word.
  fn sampled(&self) -> Input {
    let supervisor = self
      .supervisor
      .as_ref()
      .expect("the team was launched before it is sampled");
    let members = self
      .gens
      .iter()
      .filter(|generation| {
        let index = generation.member.index();
        supervisor.generation(index) == generation.member.generation()
          && matches!(
            supervisor.state(index),
            MemberState::Serving | MemberState::Leaving
          )
      })
      .map(Gen::sample)
      .collect();
    let flusher = self
      .flusher
      .generation
      .filter(|_| !self.flusher.ended)
      .map(|generation| (generation, self.flusher.flag.run.read()));
    Input::Sampled { members, flusher }
  }

  /// Runs one action of the supervisor's.
  fn act(&mut self, action: Action) {
    match action {
      Action::Spawn(member) => self.spawn(member),
      Action::Enlist(member) => self.enlist(member),
      Action::Arm(timer, at) => {
        self.armed.retain(|&(armed, ..)| armed != timer);
        self.arming += 1;
        self.armed.push((timer, at, self.arming));
      }
      Action::Disarm(timer) => self.armed.retain(|&(armed, ..)| armed != timer),
      Action::Fence { member, from } => {
        if let Some(g) = self.find(member)
          && self.gens[g].heartbeat.fence(from)
        {
          self.owed.push_back(member);
          self.fenced = true;
        }
      }
      Action::Reclaim { member, outcome } => self.reclaim(member, outcome),
      Action::PassOn { member, standing } => self.pass_on(member, standing),
      Action::Flush { last } => {
        self.flusher.last |= last;
        self.flusher.flag.raise();
      }
      Action::SpawnFlusher => {
        self.flusher.generation = Some(
          self
            .flusher
            .generation
            .map_or(0, |generation| generation + 1),
        );
        self.flusher.ended = false;
        let clone = self.driver.as_ref().cloned();
        if let Some(old) = mem::replace(&mut self.flusher.clone, clone) {
          self.letting.clones.push(old);
        }
      }
      Action::Cancel(member) => {
        if let Some(g) = self.find(member) {
          let generation = &mut self.gens[g];
          generation.cancelled = true;
          if generation.is_parked() && !generation.frozen && !generation.ended {
            self.letting.tasks.push(g);
          }
        }
      }
      Action::Signal(member) => {
        if let Some(g) = self.find(member) {
          self.gens[g].raise_stop();
        }
      }
      Action::Refuse(outcome) => {
        self.refused = true;
        if outcome == Unanswered::Stopped(Stopping::Aborting) {
          self.aborted = true;
        }
      }
      Action::Close => {
        if let Some(tx) = &self.tx {
          tx.close();
        }
      }
      Action::Sweep(outcome) => self.sweep(&outcome),
      Action::Tell(event) => self.tell(event),
      Action::Staff => self.staffed = true,
      Action::Unstaff(_) => {}
      Action::Finish { detached } => self.finish(detached),
    }
  }

  /// A generation's claims and its two cells, empty; its words; and its hands, over a sender of
  /// its own. A build that the system gives no thread is told as `Unspawned` in its place.
  fn spawn(&mut self, member: Member) {
    if self.plan.build_of(member) == BuildAct::NoThread {
      self.inputs.push_back(Input::Unspawned {
        member,
        reason: Utf8Bytes::from_static("the system gave no thread"),
      });
      return;
    }
    let claims = Arc::new(Claims::new());
    let downstream = Arc::new(crate::cell::DownstreamCell::new());
    let tx = self.tx.as_ref().expect("a spawn comes before the finish");
    let shares = Shares {
      claims: Arc::clone(&claims),
      downstream: Arc::clone(&downstream),
      quarantine: Arc::clone(&self.quarantine),
      suspects: Box::new(tx.clone()),
      flusher: self.flusher.waker.clone(),
      late: Arc::clone(&self.late),
      lends: Arc::clone(&self.lends),
      record: Arc::clone(&self.record),
      fingerprint,
    };
    let hands = Hands::new(member, Utf8Bytes::from_static(LABEL), shares);
    self
      .gens
      .push(Gen::new(member, self.plan.kind, hands, claims, downstream));
  }

  /// Fills both cells: a clone of its own receiver, first; and a clone of the driver's own clone of
  /// the downstream, last, whose fill wakes the member that waits for it.
  fn enlist(&mut self, member: Member) {
    let Some(g) = self.find(member) else {
      return;
    };
    let clone = self.driver.as_ref().cloned();
    let receiver = self.rx.as_ref().cloned();
    let mut caught = Vec::new();
    let generation = &mut self.gens[g];
    if let Some(receiver) = receiver
      && let Err(receiver) = generation.receiver.fill(receiver)
    {
      self.letting.rest.push(Box::new(receiver));
    }
    if let Some(clone) = clone
      && let Err(clone) = generation.downstream.fill(clone, &mut caught)
    {
      self.letting.clones.push(clone);
    }
    generation.enlisted = true;
    self.tell_caught(caught);
  }

  /// Closes every cell of one generation, in this order: its claims, each that the close answers
  /// settled with `outcome`, and its `settled` mark told on the driver's own clone; its receiver
  /// cell; its downstream cell, whose clone goes to the guard. Then raises the flusher's flag.
  fn reclaim(&mut self, member: Member, outcome: Option<Unanswered<core::convert::Infallible>>) {
    let Some(g) = self.find(member) else {
      return;
    };
    let mut caught = Vec::new();
    let claims = Arc::clone(&self.gens[g].claims);
    let mut owed = Vec::new();
    match outcome {
      Some(outcome) => {
        for claim in claims.close(outcome.clone(), &mut owed) {
          self.settle_and_mark(claim, Outcome::Unanswered(outcome.cast()), &mut caught);
        }
      }
      None => {
        for claim in claims.close(Unanswered::Dropped, &mut owed) {
          self.letting.rest.push(Box::new(claim));
        }
      }
    }
    // A mark that a member's settle left owed in its place is told on the driver's own clone.
    for owed in owed {
      self.tell_owed(owed, &mut caught);
    }
    let generation = &mut self.gens[g];
    generation.receiver.close(&mut caught);
    if let Some(clone) = generation.downstream.close(&mut caught).rested {
      self.letting.clones.push(clone);
    }
    generation.closed = true;
    self.flusher.flag.raise();
    self.tell_caught(caught);
  }

  /// Passes on what one generation's waits had parked: its parked wait for work, for `Woken`; and,
  /// for every standing, a clone with a door's wait parked in it, for a fresh one. Each cell that
  /// lets a wait go wakes the member through the waker that wait was parked with: a member that
  /// parked again since the sample polls once more, and finds its cell at rest.
  fn pass_on(&mut self, member: Member, standing: Standing) {
    let Some(g) = self.find(member) else {
      return;
    };
    let mut caught = Vec::new();
    let woken = standing == Standing::Woken;
    if woken && let Some(rx) = &self.rx {
      self.gens[g].receiver.pass_on(rx.clone(), &mut caught);
    }
    let mut changed = false;
    if self.gens[g].downstream.is_parked()
      && let Some(fresh) = self.driver.as_ref().cloned()
    {
      match self.gens[g].downstream.pass_on(fresh, &mut caught) {
        Ok(old) => {
          self.letting.clones.push(old);
          changed = true;
        }
        Err(fresh) => self.letting.clones.push(fresh),
      }
    }
    if woken || changed {
      self.flusher.flag.raise();
    }
    self.tell_caught(caught);
  }

  /// Takes everything that is queued, with the driver's own receiver and a quota that admits every
  /// band, until nothing comes: each claim is told its first place where it has none, in the
  /// caller's lane it was sent in; settled with `outcome`; and its `settled` mark told. The payload
  /// goes to the guard. Then raises the flusher's flag.
  fn sweep(&mut self, outcome: &Unanswered<core::convert::Infallible>) {
    let mut swept = Vec::new();
    if let Some(rx) = &self.rx {
      loop {
        let mut batch = Vec::new();
        match rx.try_recv_many(&mut batch, Quota::up_to(64)) {
          Ok(0) | Err(_) => break,
          Ok(_) => swept.append(&mut batch),
        }
      }
    }
    let mut caught = Vec::new();
    for received in swept {
      let ordinal = received.ordinal();
      let (envelope, lane) = match received.into_item() {
        Banded::Work(lane, envelope) => (envelope, Some(lane)),
        Banded::Suspect(envelope) => (envelope, None),
        Banded::Wake => continue,
      };
      let (item, mut claim, origin) = envelope.open();
      if let Some(lane) = lane {
        claim.receive(lane, ordinal);
      }
      self.settle_and_mark(claim, Outcome::Unanswered(outcome.cast()), &mut caught);
      let_go(origin, CallbackKind::Drop, &mut caught);
      self.letting.rest.push(Box::new(item));
    }
    self.flusher.flag.raise();
    self.tell_caught(caught);
  }

  /// Settles `claim`, and then tells its `settled` mark on the driver's own clone, each under a
  /// catch.
  fn settle_and_mark(
    &mut self,
    claim: Guarded<Ticket>,
    outcome: Outcome<u64, &'static str>,
    caught: &mut Vec<Caught>,
  ) {
    let fate = Fate::of(outcome.kind());
    let (origin, first) = claim.settle_for_mark(outcome, caught);
    self.tell_owed(
      Owed {
        origin,
        first: first.unwrap_or_default(),
        fate,
      },
      caught,
    );
  }

  /// Tells `owed` on the driver's own clone, and lets its origin go.
  fn tell_owed(&mut self, owed: Owed<u64>, caught: &mut Vec<Caught>) {
    let Owed {
      origin,
      first,
      fate,
    } = owed;
    if let Some(clone) = self.driver.as_mut() {
      let parent = Parent::filed(&origin, first);
      if let Err(payload) = catch_unwind(AssertUnwindSafe(|| clone.settled(parent, fate))) {
        caught.push(Caught::new(CallbackKind::Mark, payload));
      }
    }
    let_go(origin, CallbackKind::Drop, caught);
  }

  /// The stop is over: every cell is closed; the team's late lends are closed, and what waits in
  /// them goes to the guard, which settles each with its outcome; the driver's own clone and the
  /// flusher's go to the guard; its sender and its receiver go; and `Stopped` is told.
  fn finish(&mut self, detached: usize) {
    for generation in &self.gens {
      assert!(
        generation.closed,
        "the finish finds {:?}'s cells open",
        generation.member
      );
    }
    let lends = self.lends.close();
    if !lends.is_empty() {
      self.letting.rest.push(Box::new(lends));
    }
    if let Some(clone) = self.driver.take() {
      self.letting.clones.push(clone);
    }
    if let Some(clone) = self.flusher.clone.take() {
      self.letting.clones.push(clone);
    }
    self.tx = None;
    self.rx = None;
    let report = ShutdownReport::new(self.finished.read(), detached);
    self.tell(Event::Stopped(report));
    self.done = true;
    self.finished_at = Some(self.now);
    self.told_at_finish = Some(self.events.len());
  }

  /// What this answer let go of goes to the guard.
  fn hand_over(&mut self) {
    let letting = mem::take(&mut self.letting);
    if !letting.is_empty() {
      self.guard.push_back(letting);
    }
  }

  /// Tells `event` to the observer, through the crate's own door, at `now`.
  fn tell(&mut self, event: Event) {
    tell(&self.heard, &event);
    let now = self.now;
    self
      .events
      .extend(self.heard.take().into_iter().map(|event| (now, event)));
  }

  /// Tells each caught panic, with the name of its call.
  fn tell_caught(&mut self, caught: Vec<Caught>) {
    for caught in caught {
      let call = caught.call;
      self.tell(Event::CallbackPanicked(CallbackPanic::caught(
        call,
        caught.into_payload(),
      )));
    }
  }

  // The other actors.

  /// Whether generation `g` can make a step; a freeze that was asked for takes effect at its next
  /// place to stop on.
  fn can_move(&mut self, g: usize) -> bool {
    let now = self.now;
    let generation = &mut self.gens[g];
    if generation.freeze_asked && !generation.frozen && generation.at_a_stop() {
      generation.freeze_now(now);
    }
    generation.can_move(&self.gates)
  }

  /// One step of generation `g`.
  fn member_step(&mut self, g: usize) {
    let ended = self.gens[g].ended;
    let mut told = Vec::new();
    {
      let mut ctx = Ctx {
        plan: &self.plan,
        gates: &self.gates,
        quota: &self.quota,
        facts: &mut self.facts,
        told: &mut told,
        finished: &self.finished,
        hooks: &mut self.hooks,
        faulted: &mut self.faulted,
      };
      self.gens[g].step(&mut ctx);
    }
    for event in told {
      self.tell(event);
    }
    self.steps += 1;
    self.settled_by(Some(self.gens[g].member));
    if self.staffed {
      self.count_place_step(g, ended);
    }
  }

  /// Counts a step of generation `g`'s place, which `ended` read before it; traces it, where a
  /// law traces places; and asks for the generation's freeze, where the law's rule names that
  /// count.
  fn count_place_step(&mut self, g: usize, ended: bool) {
    let now = self.now;
    let generation = &mut self.gens[g];
    let index = generation.member.index();
    let count = self.place_steps.entry(index).or_insert(0);
    *count += 1;
    let count = *count;
    if let Some(places) = self.places.as_mut() {
      places.entry(index).or_default().push(Note {
        generation: generation.member.generation(),
        ends: !ended && generation.ended,
        stop_after: generation.at_a_stop(),
      });
    }
    if self.freeze_after == Some((index, count)) && !generation.ended {
      generation.freeze_asked = true;
      if generation.at_a_stop() {
        generation.freeze_now(now);
      }
    }
  }

  /// One step of the flusher: its flag is cleared; with its clone, each claim that waits in the
  /// team's late lends is settled, and its `settled` mark told on that clone; and the clone is
  /// polled once, under a catch. `Ready`, or a panic: where the flush was the last, `Flushed` is
  /// sent.
  fn flusher_step(&mut self) -> bool {
    let flusher = &mut self.flusher;
    if flusher.ended || flusher.generation.is_none() || !flusher.flag.take() {
      return false;
    }
    if let Some(clone) = flusher.clone.as_mut() {
      let (mut told, mut caught) = (Vec::new(), Vec::new());
      self
        .lends
        .settle_into(&mut Vec::new(), &mut told, &mut caught);
      for Owed {
        origin,
        first,
        fate,
      } in told
      {
        let parent = Parent::filed(&origin, first);
        if let Err(payload) = catch_unwind(AssertUnwindSafe(|| clone.settled(parent, fate))) {
          caught.push(Caught::new(CallbackKind::Mark, payload));
        }
        let_go(origin, CallbackKind::Drop, &mut caught);
      }
      self.tell_caught(caught);
    }
    let flusher = &mut self.flusher;
    flusher.flag.run.enter();
    let waker = flusher.waker.clone();
    let polled = match flusher.clone.as_mut() {
      Some(clone) => catch_unwind(AssertUnwindSafe(|| {
        clone.poll_flush(&mut Context::from_waker(&waker))
      })),
      None => Ok(Poll::Ready(())),
    };
    flusher.flag.run.leave();
    let ready = match polled {
      Ok(poll) => poll.is_ready(),
      Err(payload) => {
        let panicked = CallbackPanic::caught(CallbackKind::PollFlush, payload);
        self.tell(Event::CallbackPanicked(panicked));
        true
      }
    };
    if ready
      && self.flusher.last
      && let Some(generation) = self.flusher.generation
    {
      self.facts.push_back(Fact::Flushed(generation));
      self.flusher.ended = true;
    }
    self.steps += 1;
    self.settled_by(None);
    true
  }

  /// One step of the guard: it drops one batch of what the driver let go, every clone first,
  /// then the rest, each under a catch; then each task it was handed.
  fn guard_step(&mut self) -> bool {
    let Some(letting) = self.guard.pop_front() else {
      return false;
    };
    let mut caught = Vec::new();
    for clone in letting.clones {
      let_go(clone, CallbackKind::Drop, &mut caught);
    }
    for thing in letting.rest {
      let_go(thing, CallbackKind::Drop, &mut caught);
    }
    self.tell_caught(caught);
    for g in letting.tasks {
      let mut told = Vec::new();
      {
        let mut ctx = Ctx {
          plan: &self.plan,
          gates: &self.gates,
          quota: &self.quota,
          facts: &mut self.facts,
          told: &mut told,
          finished: &self.finished,
          hooks: &mut self.hooks,
          faulted: &mut self.faulted,
        };
        let generation = &mut self.gens[g];
        // A task that a poll reached since its cancel was dropped at that poll's end.
        if !generation.ended {
          generation.drop_task(&mut ctx);
        }
      }
      for event in told {
        self.tell(event);
      }
    }
    self.steps += 1;
    self.settled_by(None);
    true
  }

  /// Notes who settled each ticket that a step settled: the member that made the step, or nobody.
  fn settled_by(&mut self, worker: Option<Member>) {
    let settled: Vec<u64> = self
      .unsettled
      .iter()
      .copied()
      .filter(|id| !self.stubs[id].outcomes().is_empty())
      .collect();
    for id in settled {
      self.unsettled.remove(&id);
      self.last_settled_at = self.steps;
      if let Some(worker) = worker {
        self.workers.insert(id, worker);
      }
    }
  }

  // Time, and the generations.

  /// The earliest timer that is armed for a moment up to `to`: of one moment, the first armed.
  fn next_timer(&self, to: Moment) -> Option<(Timer, Moment)> {
    self
      .armed
      .iter()
      .filter(|&&(_, at, _)| at <= to)
      .min_by_key(|&&(_, at, arming)| (at, arming))
      .map(|&(timer, at, _)| (timer, at))
  }

  fn set_now(&mut self, now: Moment) {
    self.note_commits();
    self.now = now;
    self.clock.set(now);
  }

  /// Where `member`'s generation is kept.
  fn find(&self, member: Member) -> Option<usize> {
    self
      .gens
      .iter()
      .position(|generation| generation.member == member)
  }

  /// Where member `index`'s last generation is kept.
  fn current(&self, index: MemberIndex) -> usize {
    self
      .gens
      .iter()
      .rposition(|generation| generation.member.index() == index)
      .expect("a member that a law names was spawned")
  }
}

/// `at` since the start, as a moment of the `Sim`'s.
fn moment(at: Duration) -> Moment {
  Moment::from_nanos(u64::try_from(at.as_nanos()).expect("a law's moment fits in nanoseconds"))
}

#[cfg(test)]
mod tests;
