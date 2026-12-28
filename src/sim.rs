#![allow(
  dead_code,
  reason = "the tests' own team: not every test configuration calls every helper"
)]
//! One team (pooled, keyed, or pipelined), whole, on one thread: the supervisor, the real member
//! loop machine and door steps, the real channel, words, cells, flusher, driver acts and hands,
//! scripted bodies and builds, and an order of who moves next. It starts no thread, parks nothing,
//! and reads no clock: time is a number that its law moves.
//!
//! Every actor moves one step at a time, and a step is never interrupted. One round of
//! [`settle`](Sim::settle) moves the driver until it has nothing left; then each member, by its
//! index, until it cannot move; then the flusher, the guard, and each producer. The audit reads
//! the team after every step.

mod audit;
mod field;
mod freeze;
mod keyed;
mod member;
mod pipelined;
mod plan;
mod run;
mod service;
mod stand;

use core::{mem, panic::AssertUnwindSafe, task::Waker, time::Duration};
use std::{
  collections::{BTreeMap, BTreeSet, VecDeque},
  panic::catch_unwind,
  sync::{Arc, Weak},
};

use fairlane::{Elapsed, FirstOf, Lane, Moment, PassLimit, Receiver, Sender};
use packvec::Utf8Bytes;

use self::{
  field::{
    Field, HeldPermit, KeyedField, KeyedSimTable, PoolField, PrepEvent, SimBetween, Trace,
    TraceDrop, WindowField,
  },
  freeze::{Clauses, Note},
  member::{At, Ctx, Gen},
  plan::{BuildAct, DropAct, Gate, HookAct, Plan},
  service::SimService,
  stand::{Heard, SimClock},
};
use crate::{
  CallbackKind, CallbackPanic, DeathCause, Defect, Downstream, EmitError, Event, Fate, Member,
  MemberIndex, MemberState, Outcome, OutcomeKind, Parent, Priority, Refused, RequestError,
  Returned, Stopping, TryRefused, Unanswered,
  cell::{LateMarks, Owed},
  claim::{Claims, LateLends, Lend, let_go, wake_caught},
  driver::{self, Counted, Enlisted, Fact, OnDriver, Raised, Reclaimed, Record, TeamWords},
  event::tell,
  fixtures::{Below, Edge, Filing, Item, Log, Outlet, Stub, Ticket},
  flusher::{self, Flusher, Round, RoundLists},
  heartbeat::{Reading, Standing},
  intake::Intake,
  keyed::{Mobility, intake::KeyedSeed},
  member::Caught,
  pooled::{Band, Banded, Resolved},
  quarantine::Quarantine,
  reorder::{Reorder, lane::Lanes},
  requests::{ServiceCell, ServiceCellBuilder},
  streams::StreamId,
  supervisor::{Action, Input, Supervisor, Timer},
  team::Tally,
  ways::{Pool, Ways},
};

/// An output: its item's id, and its number among that item's outputs.
type Out = (u64, u64);

/// A message of the team's channel.
type Message = Banded<Item, Ticket, Priority>;

/// The channel's policy: `fairlane`'s default pair, over the `Sim`'s clock.
type Policy = FirstOf<PassLimit<Band<Priority>>, Elapsed<Band<Priority>, SimClock>>;

/// The team's sender.
type SimSender = Sender<Message, Band<Priority>, Policy>;

/// The team's receiver.
type SimReceiverEnd = Receiver<Message, Band<Priority>, Policy>;

/// A generation's receiver cell.
type SimReceiver = crate::cell::ReceiverCell<Message, Band<Priority>, Policy>;

type SimLetting = driver::Letting<Ticket, Outlet<Out>>;

/// The ways of the `Sim`'s driver.
type SimWay = Pool<Item, Ticket, Priority, Policy>;

/// One link of a sample: after its timer's answer, the stop's flag, and then every member's words.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Link {
  Stop,
  Sampled,
}

/// What the driver lets go of in one answer, for the guard to drop: the driver's typed lists, and
/// tasks cancelled while parked.
#[derive(Default)]
struct GuardBatch {
  letting: SimLetting,
  tasks: Vec<usize>,
}

impl GuardBatch {
  fn is_empty(&self) -> bool {
    self.letting.is_empty() && self.tasks.is_empty()
  }
}

/// Outcome recorded for one simulated request door.
pub(super) type SimRequestReply = Result<u64, RequestError<&'static str, &'static str>>;

/// One team on one thread, parameterized by its [`Field`] (`PoolField` by default).
struct Sim<F: Field = PoolField> {
  plan: Plan,
  now: Moment,
  clock: SimClock,
  log: Log,
  below: Below<Out>,
  /// Before an order: what its clones share, and what the node below was told.
  ordered: Option<Weak<Lanes<Edge<Out>, u64, Out>>>,
  below_log: Log,
  /// How far the audit has read `below_log`, and the lowest ordinal of each lane that may still
  /// speak there.
  below_read: usize,
  below_next: BTreeMap<usize, u64>,
  resolved: Resolved<Priority>,
  supervisor: Option<Supervisor>,
  /// The team-kind field (channel or stream table + producer).
  field: F,
  /// The driver's ways, moved out of `field`.
  way: Option<F::Way>,
  /// The driver's own clone of the downstream.
  driver: Option<Outlet<Out>>,
  quarantine: Arc<Quarantine>,
  late: Arc<LateMarks<u64>>,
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
  letting: GuardBatch,
  armed: Vec<(Timer, Moment, u64)>,
  arming: u64,
  /// Members whose `Enlist` arrived while the flusher's cell held no clone yet.
  pending_enlist: VecDeque<Member>,
  /// The team's record: its stop's flag, and its count of the downstream's panics.
  record: Arc<Record>,
  /// The `Sim`'s token of the team's input, until the input ends.
  input: Option<Counted>,
  refused: bool,
  staffed: bool,
  done: bool,
  // The other actors.
  gens: Vec<Gen<F>>,
  flusher: Flusher<Outlet<Out>>,
  services: Arc<ServiceCell>,
  service: Option<SimService>,
  flusher_lists: RoundLists<Ticket>,
  flusher_ended: bool,
  flusher_last_clone_panicked: bool,
  guard: VecDeque<GuardBatch>,
  gates: BTreeSet<Gate>,
  hooks: usize,
  /// What each tail's `emit` answered, in order, with the member whose hook asked.
  tail_replies: Vec<(Member, Result<(), EmitError<Out>>)>,
  faulted: BTreeSet<u64>,
  emit_replies: BTreeMap<u64, Vec<Result<(), EmitError<Out>>>>,
  answer_replies: BTreeMap<u64, Vec<Result<(), u64>>>,
  request_replies: BTreeMap<u64, Vec<SimRequestReply>>,
  given_up_reads: BTreeMap<u64, Vec<bool>>,
  withdrawn_reads: BTreeMap<u64, Vec<bool>>,
  prepare_callers: BTreeMap<u64, Vec<Member>>,
  advance_made: BTreeMap<u64, Result<u64, &'static str>>,
  // The tickets.
  stubs: BTreeMap<u64, Arc<Stub>>,
  lanes: BTreeMap<u64, usize>,
  unsent: BTreeSet<u64>,
  unsettled: BTreeSet<u64>,
  workers: BTreeMap<u64, Member>,
  withdrawn: BTreeSet<u64>,
  refusals: BTreeMap<u64, Refused>,
  // What the audit reads, and what a law names as left out.
  steps: u64,
  log_read: usize,
  marked: BTreeMap<u64, audit::Marked>,
  ended_streams: BTreeMap<StreamId, (Fate, Filing)>,
  left_out: BTreeSet<u64>,
  /// Tickets whose `settled` mark is legitimately untold on one of the named untold roads.
  untold_marks: BTreeSet<u64>,
  /// Items whose stream's `Ended` mark was closed in the late marks at finish under
  /// `aborted || flusher_last_clone_panicked`.
  untold_fates: BTreeSet<u64>,
  clones_out: usize,
  fenced: bool,
  reclaimed_by_hook: bool,
  aborted: bool,
  stop_at: Option<u64>,
  last_settled_at: u64,
  told_at_finish: Option<usize>,
  /// How many tickets had read each outcome as the stop's report was made.
  read_at_finish: [usize; OutcomeKind::COUNT],
  /// How many hooks had returned then.
  hooks_at_finish: usize,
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

impl Sim<PoolField> {
  /// A pooled team of `plan`'s, not launched yet.
  fn new(plan: Plan) -> Self {
    let clock = SimClock::default();
    let resolved = plan.resolved();
    let quarantine = Arc::new(Quarantine::new(resolved.team().quarantine()));
    let (record, input) = Record::new();
    let flusher = Flusher::new();
    let late = Arc::new(LateMarks::new());
    let lends = Arc::new(LateLends::new());
    let heard = Heard::default();
    let field = PoolField::new(
      &resolved,
      &clock,
      Arc::clone(&record),
      Arc::clone(&quarantine),
    );
    Self::with_field(
      plan, resolved, clock, quarantine, record, input, flusher, late, lends, heard, field,
    )
  }

  /// Arms `below.on_send` to run a reclaim of `index`'s current generation with `outcome` while
  /// its clone is out inside `send`.
  fn reclaim_during_send(
    &mut self,
    index: MemberIndex,
    outcome: Unanswered<core::convert::Infallible>,
  ) {
    self.reclaimed_by_hook = true;
    let g = self.current(index);
    let downstream = Arc::clone(self.gens[g].reach.downstream());
    let claims = Arc::clone(self.gens[g].reach.claims());
    let receiver = Arc::clone(self.gens[g].reach.cells());
    let flusher = self.flusher.waker().clone();
    let record = Arc::clone(&self.record);
    let below = self.below.clone();
    self.below.on_send(move || {
      let mut caught = Vec::new();
      let closing = downstream.close(&mut caught);
      drop(closing.rested);
      let mut owed = Vec::new();
      for claim in claims.close(outcome.clone(), &mut owed) {
        let (mark, _) = claim.settle_for_mark(
          Outcome::Unanswered(outcome.cast()),
          &record.tally,
          true,
          &mut caught,
        );
        owed.push(mark);
      }
      let mut driver = below.edge();
      for item in owed {
        let item = if closing.in_flight == Some(item.at()) {
          match downstream.withhold(item) {
            Ok(()) => continue,
            Err(item) => item,
          }
        } else {
          item
        };
        let parent = Parent::filed(item.origin(), item.at(), None);
        if catch_unwind(AssertUnwindSafe(|| driver.settled(parent, item.fate()))).is_err() {
          record.faulted();
        }
      }
      drop(driver);
      receiver.close(&mut caught);
      wake_caught(&flusher, &mut caught);
    });
  }
}

impl<M: Mobility<Trace>> Sim<KeyedField<M>> {
  /// A keyed team of `plan`'s, not launched yet.
  fn keyed(plan: Plan) -> Self {
    let clock = SimClock::default();
    let resolved = plan.resolved();
    let quarantine = Arc::new(Quarantine::new(resolved.team().quarantine()));
    let (record, input) = Record::new();
    let flusher = Flusher::new();
    let late = Arc::new(LateMarks::new());
    let lends = Arc::new(LateLends::new());
    let heard = Heard::default();
    let field = KeyedField::<M>::new(
      &plan,
      &clock,
      Arc::clone(&record),
      Arc::clone(&quarantine),
      Arc::clone(&late),
      Arc::clone(&lends),
      flusher.waker().clone(),
      heard.clone(),
    );
    Self::with_field(
      plan, resolved, clock, quarantine, record, input, flusher, late, lends, heard, field,
    )
  }
}

impl<M: Mobility<Trace>> Sim<WindowField<M>> {
  /// A pipelined team of `plan`'s, not launched yet.
  fn pipelined(plan: Plan) -> Self {
    let clock = SimClock::default();
    let resolved = plan.resolved();
    let quarantine = Arc::new(Quarantine::new(resolved.team().quarantine()));
    let (record, input) = Record::new();
    let flusher = Flusher::new();
    let late = Arc::new(LateMarks::new());
    let lends = Arc::new(LateLends::new());
    let heard = Heard::default();
    let field = WindowField::<M>::new(
      &plan,
      &clock,
      Arc::clone(&record),
      Arc::clone(&quarantine),
      Arc::clone(&late),
      Arc::clone(&lends),
      flusher.waker().clone(),
      heard.clone(),
    );
    Self::with_field(
      plan, resolved, clock, quarantine, record, input, flusher, late, lends, heard, field,
    )
  }

  /// Recorded `Prepared` lifecycle events (`Made`, `Advanced`, `LetGo`) in order.
  fn prep_events(&self) -> Vec<PrepEvent> {
    self
      .field
      .prep_log
      .lock()
      .unwrap_or_else(std::sync::PoisonError::into_inner)
      .clone()
  }
}

impl<M, B, J> Sim<KeyedField<M, B, J>>
where
  M: Mobility<Trace>,
  B: SimBetween<M, J>,
  J: Intake<
      Item = Item,
      Claim = Ticket,
      Stream = Trace,
      Seed = KeyedSeed<u64, u64, Item, Ticket, Trace, M, typenum::U2, B>,
    >,
{
  /// Reserves capacity for item `id` on `lane` without sending it yet.
  #[expect(
    clippy::result_large_err,
    reason = "simulator returns the public TryRefused type directly"
  )]
  fn reserve(&mut self, lane: Priority, id: u64) -> Result<(), TryRefused> {
    assert!(
      self.staffed,
      "a reserve before the launch's `Staff` is a defect of its test"
    );
    let (ticket, stub) = Ticket::new(id, &self.log);
    if self.plan.withdrawn(id) {
      stub.let_go();
      self.withdrawn.insert(id);
    }
    self.stubs.insert(id, stub);
    self.lanes.insert(id, lane.index());
    self.unsent.insert(id);
    let (key, _, _) = self.plan.address_of(id);
    let address = KeyedField::<M, B, J>::address_for(&self.plan, id);
    let res = self.field.producer.try_reserve(&address, lane);
    self.drain_heard();
    match res {
      Ok(permit) => {
        let stream_id = permit
          .stream_id()
          .expect("a keyed permit carries its stream id");
        self.field.note_admitted(id, key, stream_id);
        self.field.held_permits.insert(
          id,
          HeldPermit {
            lane,
            permit,
            ticket,
            stream_id,
          },
        );
        self.steps += 1;
        self.audit("a producer");
        Ok(())
      }
      Err(err) => {
        self.steps += 1;
        self.audit("a producer");
        Err(err)
      }
    }
  }

  /// Drops an unsent reserved permit for `id`.
  fn drop_reserve(&mut self, id: u64) {
    let held = self
      .field
      .held_permits
      .remove(&id)
      .expect("drop_reserve names a held permit");
    drop(held.permit);
    drop(held.ticket);
    self.drain_heard();
    self.steps += 1;
    self.audit("a producer");
  }

  /// Sends item `id` through its held permit.
  #[expect(
    clippy::result_large_err,
    reason = "simulator returns the public Returned type directly"
  )]
  fn send_reserved(&mut self, id: u64) -> Result<(), Returned<Item, Ticket>> {
    let held = self
      .field
      .held_permits
      .remove(&id)
      .expect("send_reserved names a held permit");
    let _ = held.lane;
    let item = self.plan.item(id);
    let res = held.permit.send(item, held.ticket);
    self.drain_heard();
    if res.is_ok() {
      self.unsent.remove(&id);
      self.unsettled.insert(id);
      self.field.note_committed(id, held.stream_id);
      self.note_commits();
    }
    self.steps += 1;
    self.audit("a producer");
    res
  }

  /// Gives up `key`'s newest stream under `scope`.
  fn give_up(&mut self, key: u64, scope: Option<u64>) -> bool {
    let mut address = crate::keyed::Address::new(key);
    if let Some(scope) = scope {
      address = address.under(scope);
    }
    let found = self.field.producer.give_up(&address);
    self.drain_heard();
    self.steps += 1;
    self.audit("a producer");
    found
  }

  /// Releases every scope matching `covered`.
  fn release_scopes(&mut self, covered: impl FnMut(&u64) -> bool) -> usize {
    let count = self.field.producer.release(covered);
    self.drain_heard();
    self.steps += 1;
    self.audit("a producer");
    count
  }

  /// Late marks list, for verifying `counted_in`'s hold in laws.
  const fn late(&self) -> &Arc<LateMarks<u64>> {
    &self.late
  }

  /// The shipped stream table.
  const fn table(&self) -> &Arc<KeyedSimTable<M, B>> {
    &self.field.table
  }

  /// Current open stream count reported by the producer.
  fn open_streams(&self) -> usize {
    self.field.producer.open_streams()
  }

  /// All dropped stream traces recorded so far.
  fn trace_drops(&self) -> Vec<TraceDrop> {
    self
      .field
      .trace_log
      .lock()
      .unwrap_or_else(std::sync::PoisonError::into_inner)
      .drops
      .clone()
  }

  /// The `(item_id, is_last, trace_id, member)` records seen by the body for `stream`.
  fn seen_by_stream(&self, stream: StreamId) -> Vec<(u64, bool, u64, Member)> {
    self
      .field
      .trace_log
      .lock()
      .unwrap_or_else(std::sync::PoisonError::into_inner)
      .seen_by_stream
      .get(&stream.get())
      .cloned()
      .unwrap_or_default()
  }

  /// The stream id that item `id` joined, if admitted.
  fn stream_of(&self, id: u64) -> Option<StreamId> {
    self.field.item_stream(id)
  }

  /// The `(Fate, Filing)` told by `Downstream::ended` for `stream`, if told.
  fn ended_fate(&self, stream: StreamId) -> Option<(Fate, Filing)> {
    self.ended_streams.get(&stream).copied()
  }

  /// Snapshot of all entries logged by the simulated downstream and tickets so far.
  fn log_entries(&self) -> Vec<crate::fixtures::Entry> {
    self.log.entries()
  }
}

impl<F: Field> Sim<F> {
  #[allow(
    clippy::too_many_arguments,
    reason = "internal constructor shared by PoolField, KeyedField, and WindowField"
  )]
  fn with_field(
    plan: Plan,
    resolved: Resolved<Priority>,
    clock: SimClock,
    quarantine: Arc<Quarantine>,
    record: Arc<Record>,
    input: Counted,
    flusher: Flusher<Outlet<Out>>,
    late: Arc<LateMarks<u64>>,
    lends: Arc<LateLends<Ticket>>,
    heard: Heard,
    mut field: F,
  ) -> Self {
    let log = Log::default();
    // Before an order, the node below keeps a log of its own: `log` is what the team told.
    let below_log = if plan.ordered.is_some() {
      Log::default()
    } else {
      log.clone()
    };
    let below = Below::new(plan.room, &below_log);
    let (driver, lanes) = match plan.ordered {
      None => (Outlet::Plain(below.edge()), None),
      Some(window) => {
        let ordered = Reorder::new(window, below.edge()).with_panic_limit(plan.panic_limit);
        let lanes = ordered.lanes();
        (Outlet::Ordered(ordered, log.clone()), Some(lanes))
      }
    };
    let way = field.way();
    let (service, services) = match plan.service_capacity {
      Some(capacity) => {
        let (svc, handle) = SimService::new(capacity, clock.clone());
        let mut builder = ServiceCellBuilder::new();
        let _ = builder.insert::<service::SimSvc>(handle);
        (Some(svc), Arc::new(builder.build()))
      }
      None => (None, Arc::new(ServiceCell::empty())),
    };
    Self {
      plan,
      now: Moment::from_nanos(0),
      clock,
      log,
      below,
      ordered: lanes,
      below_log,
      below_read: 0,
      below_next: BTreeMap::new(),
      resolved,
      supervisor: None,
      field,
      way: Some(way),
      driver: Some(driver),
      quarantine,
      late,
      lends,
      heard,
      events: Vec::new(),
      answer: VecDeque::new(),
      chain: VecDeque::new(),
      owed: VecDeque::new(),
      inputs: VecDeque::new(),
      facts: VecDeque::new(),
      due: None,
      letting: GuardBatch::default(),
      armed: Vec::new(),
      arming: 0,
      pending_enlist: VecDeque::new(),
      record,
      input: Some(input),
      refused: false,
      staffed: false,
      done: false,
      gens: Vec::new(),
      flusher,
      services,
      service,
      flusher_lists: RoundLists::new(),
      flusher_ended: false,
      flusher_last_clone_panicked: false,
      guard: VecDeque::new(),
      gates: BTreeSet::new(),
      hooks: 0,
      tail_replies: Vec::new(),
      faulted: BTreeSet::new(),
      emit_replies: BTreeMap::new(),
      answer_replies: BTreeMap::new(),
      request_replies: BTreeMap::new(),
      given_up_reads: BTreeMap::new(),
      withdrawn_reads: BTreeMap::new(),
      prepare_callers: BTreeMap::new(),
      advance_made: BTreeMap::new(),
      stubs: BTreeMap::new(),
      lanes: BTreeMap::new(),
      unsent: BTreeSet::new(),
      unsettled: BTreeSet::new(),
      workers: BTreeMap::new(),
      withdrawn: BTreeSet::new(),
      refusals: BTreeMap::new(),
      steps: 0,
      log_read: 0,
      marked: BTreeMap::new(),
      ended_streams: BTreeMap::new(),
      left_out: BTreeSet::new(),
      untold_marks: BTreeSet::new(),
      untold_fates: BTreeSet::new(),
      clones_out: 0,
      fenced: false,
      reclaimed_by_hook: false,
      aborted: false,
      stop_at: None,
      last_settled_at: 0,
      told_at_finish: None,
      read_at_finish: [0; OutcomeKind::COUNT],
      hooks_at_finish: 0,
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

  /// Drains any events emitted directly to `self.heard` (e.g., from a producer thread).
  fn drain_heard(&mut self) {
    let now = self.now;
    self
      .events
      .extend(self.heard.take().into_iter().map(|event| (now, event)));
  }

  /// The refusal returned when sending `id`, if it was refused at send/reserve.
  fn refusal(&self, id: u64) -> Option<&Refused> {
    self.refusals.get(&id)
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
    self.lanes.insert(id, lane.index());
    let item = self.plan.item(id);
    let sent = self.field.send(&self.plan, lane, item, ticket);
    self.drain_heard();
    match sent {
      Ok(()) => {
        self.unsettled.insert(id);
        self.note_commits();
      }
      Err(returned) => {
        let (_item, _claim, refused) = returned.into_parts();
        self.unsent.insert(id);
        self.refusals.insert(id, refused);
      }
    }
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
        while self.step_any_producer(p) {
          moved = true;
          self.audit("a producer");
        }
      }
      while self.service_step() {
        moved = true;
        self.audit("the service");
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

  /// Runs one complete try of a spinning door (`At::SpinEmit` or `At::SpinAnswer`) on a held
  /// member, leaving it held again.
  fn step_spin_try(&mut self, index: MemberIndex, at: At) {
    let g = self.current(index);
    self.gens[g].held = false;
    let mut steps = 0_u32;
    loop {
      if !self.can_move(g) {
        break;
      }
      self.member_step(g);
      self.audit("a member");
      steps += 1;
      if self.gens[g].ended || self.gens[g].is_at(at) {
        break;
      }
      assert!(steps < 64, "spin try did not complete on member {index}");
    }
    self.gens[g].held = true;
  }

  /// Member `index`'s generation's claims.
  fn claims(&self, index: MemberIndex) -> &Claims<Ticket> {
    self.gens[self.current(index)].claims()
  }

  /// Member `index`'s generation's downstream cell.
  fn downstream(&self, index: MemberIndex) -> &crate::cell::DownstreamCell<Outlet<Out>, u64> {
    self.gens[self.current(index)].downstream()
  }

  fn heartbeat(&self, index: MemberIndex) -> Reading {
    self.gens[self.current(index)].heartbeat()
  }

  /// Whether member `index`'s current generation has been enlisted.
  fn is_enlisted(&self, index: MemberIndex) -> bool {
    self.gens[self.current(index)].enlisted
  }

  /// The team's current consecutive downstream panic count.
  fn record_faults(&self) -> usize {
    self.record.faults()
  }

  /// The `emit` replies recorded for item `id`, in order.
  fn emit_replies(&self, id: u64) -> &[Result<(), EmitError<Out>>] {
    self
      .emit_replies
      .get(&id)
      .map(Vec::as_slice)
      .unwrap_or_default()
  }

  /// The `answer` replies recorded for item `id`, in order.
  fn answer_replies(&self, id: u64) -> &[Result<(), u64>] {
    self
      .answer_replies
      .get(&id)
      .map(Vec::as_slice)
      .unwrap_or_default()
  }

  /// The `request` replies recorded for item `id`, in order.
  fn request_replies(&self, id: u64) -> &[Result<u64, RequestError<&'static str, &'static str>>] {
    self
      .request_replies
      .get(&id)
      .map(Vec::as_slice)
      .unwrap_or_default()
  }

  fn service(&self) -> Option<&SimService> {
    self.service.as_ref()
  }

  fn service_mut(&mut self) -> Option<&mut SimService> {
    self.service.as_mut()
  }

  /// One step of the simulated service beside the team, if it has a queued request to serve.
  fn service_step(&mut self) -> bool {
    if self.service.as_mut().is_some_and(SimService::serve_one) {
      self.steps += 1;
      true
    } else {
      false
    }
  }

  /// The `is_given_up` readings recorded for item `id`, in order.
  fn given_up_reads(&self, id: u64) -> &[bool] {
    self
      .given_up_reads
      .get(&id)
      .map(Vec::as_slice)
      .unwrap_or_default()
  }

  /// What each tail's `emit` answered, in order, with the member whose hook asked.
  fn tail_replies(&self) -> &[(Member, Result<(), EmitError<Out>>)] {
    &self.tail_replies
  }

  /// Raises the stop's flag. Two stops raised before one sample merge in it: an abort over a
  /// graceful stop, the shortest grace, the earliest deadline.
  fn stop(&mut self, stopping: Stopping, limit: Option<Duration>) {
    self.raise(Raised {
      stopping,
      limit,
      grace: None,
    });
  }

  /// Raises a graceful stop whose deadline comes after `deadline`, with `grace`.
  fn stop_by(&mut self, deadline: Duration, grace: Duration) {
    self.raise(Raised {
      stopping: Stopping::Graceful,
      limit: Some(deadline),
      grace: Some(grace),
    });
  }

  fn raise(&mut self, raised: Raised) {
    self.record.stop.raise(raised);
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

  /// Marks `gate` open without waking any member waiting on it.
  fn open_quietly(&mut self, gate: Gate) {
    self.gates.insert(gate);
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
    let before_lends = self.lends.claims_waiting();
    if let Some(action) = self.answer.pop_front() {
      self.act(action);
      if self.answer.is_empty() {
        self.hand_over();
      }
      self.steps += 1;
      self.settled_by(None);
      assert!(
        self.lends.claims_waiting() <= before_lends,
        "a driver step must not leave more late lends waiting than before ({before_lends} -> {})",
        self.lends.claims_waiting()
      );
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
    assert!(
      self.lends.claims_waiting() <= before_lends,
      "a driver step must not leave more late lends waiting than before ({before_lends} -> {})",
      self.lends.claims_waiting()
    );
    true
  }

  /// The next input: the rest of a sample; then a `Fenced` that is owed; then an input of the
  /// driver's own; then the oldest fact; then the timer that time reached.
  fn next_input(&mut self) -> Option<Input> {
    while let Some(link) = self.chain.pop_front() {
      match link {
        Link::Stop => {
          if let Some(raised) = self.record.stop.take() {
            self.stop_read_at.get_or_insert(self.now);
            return Some(Input::Stop {
              stopping: raised.stopping,
              limit: raised.limit,
              grace: raised.grace,
            });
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

  /// What one sample reads: retries the flusher's first clone where its cell was never filled
  /// (enlisting waiting members once filled), samples every member in service through
  /// [`Reach::sample`] (refilling vacated cells), and reads the flusher's run word.
  fn sampled(&mut self) -> Input {
    let mut caught = Vec::new();
    let filled = self.driver.as_ref().is_some_and(|driver| {
      flusher::first_clone(&self.flusher, &self.record, || driver.clone(), &mut caught)
    });
    if filled {
      self.enlist_pending();
    }
    let downstream_faults = u32::try_from(self.record.faults()).unwrap_or(u32::MAX);
    let live: Vec<usize> = {
      let supervisor = self
        .supervisor
        .as_ref()
        .expect("the team was launched before it is sampled");
      (0..self.gens.len())
        .filter(|&g| {
          let member = self.gens[g].member;
          let index = member.index();
          supervisor.generation(index) == member.generation()
            && matches!(
              supervisor.state(index),
              MemberState::Serving | MemberState::Leaving
            )
        })
        .collect()
    };
    let mut members = Vec::with_capacity(live.len());
    for g in live {
      let turns = self.gens[g].reach.words().works();
      let Some(way) = self.way.as_ref() else {
        continue;
      };
      let sample = self.gens[g].reach.sample(
        way,
        turns,
        Outlet::clone,
        &self.late,
        &mut OnDriver::<_, _, Out>::new(
          self.driver.as_mut(),
          TeamWords {
            flusher: self.flusher.waker(),
            record: &self.record,
            lends: &self.lends,
          },
          &mut self.letting.letting,
          &mut caught,
        ),
      );
      members.push(sample);
    }
    self.tell_caught(caught);
    self.hand_over();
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
          && self.gens[g].reach.fence(from)
        {
          self.owed.push_back(member);
          self.fenced = true;
        }
      }
      Action::Reclaim { member, outcome } => self.reclaim(member, outcome),
      Action::PassOn { member, standing } => self.pass_on(member, standing),
      Action::Flush { last } => {
        let mut caught = Vec::new();
        if last {
          let was_never = self.flusher.cell().is_never_filled();
          if let Some(driver) = self.driver.as_ref() {
            flusher::last_flush(&self.flusher, &self.record, || driver.clone(), &mut caught);
          } else {
            self.flusher.flush(true, &mut caught);
          }
          if was_never && self.flusher.cell().is_never_filled() {
            self.flusher_last_clone_panicked = true;
          }
        } else {
          self.flusher.flush(false, &mut caught);
        }
        self.tell_caught(caught);
      }
      Action::SpawnFlusher => {
        let mut caught = Vec::new();
        if self.flusher.advance(&mut caught).is_some() {
          self.flusher_ended = false;
        }
        let filled = self.driver.as_ref().is_some_and(|driver| {
          flusher::first_clone(&self.flusher, &self.record, || driver.clone(), &mut caught)
        });
        if filled {
          self.enlist_pending();
        }
        self.tell_caught(caught);
      }
      Action::Cancel(member) => {
        if let Some(g) = self.find(member) {
          let generation = &mut self.gens[g];
          generation.cancelled = true;
          if generation.is_parked() && !generation.frozen && !generation.ended {
            // The real driver aborts at once, with the cancels last in their list; here the guard
            // drops the task, one step later.
            self.letting.tasks.push(g);
          }
        }
      }
      Action::Signal(member) => {
        if let Some(g) = self.find(member) {
          let mut caught = Vec::new();
          self.gens[g].reach.signal(&mut caught);
          self.tell_caught(caught);
        }
      }
      Action::Refuse(outcome) => {
        self.record.refuse(outcome.clone());
        self.refused = true;
        if outcome == Unanswered::Stopped(Stopping::Aborting)
          || matches!(
            &outcome,
            Unanswered::Stranded(death) if *death.cause() == DeathCause::Downstream
          )
        {
          self.aborted = true;
        }
      }
      Action::Close => {
        let mut caught = Vec::new();
        let mut payloads = Vec::new();
        if let Some(way) = self.way.as_ref() {
          way.close(
            &mut payloads,
            &mut OnDriver::<_, _, Out>::new(
              self.driver.as_mut(),
              TeamWords {
                flusher: self.flusher.waker(),
                record: &self.record,
                lends: &self.lends,
              },
              &mut self.letting.letting,
              &mut caught,
            ),
          );
        }
        self.letting.letting.payloads.extend(payloads);
        self.tell_caught(caught);
      }
      Action::Sweep(outcome) => self.sweep(&outcome),
      Action::Tell(event) => self.tell(event),
      Action::Staff => self.staffed = true,
      Action::Unstaff(_) => {}
      Action::Finish { detached } => self.finish(detached),
    }
  }

  /// A generation's real [`Reach`] and [`Loop`]. A build that the system gives no thread is told
  /// as `Unspawned` in its place.
  fn spawn(&mut self, member: Member) {
    if self.plan.build_of(member) == BuildAct::NoThread {
      self.inputs.push_back(Input::Unspawned {
        member,
        reason: Utf8Bytes::from_static("the system gave no thread"),
      });
      return;
    }
    let way = self.way.as_ref().expect("a spawn comes before the finish");
    self.gens.push(Gen::new(
      member,
      self.plan.kind,
      way,
      self.flusher.waker().clone(),
      &self.quarantine,
      &self.late,
      &self.lends,
      &self.record,
      &self.services,
    ));
  }

  /// Defers enlistment while the flusher's cell holds no clone yet; otherwise enlists `member`
  /// through [`Reach::enlist`].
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
    let Some(g) = self.find(member) else {
      return;
    };
    if self.gens[g].closed || self.gens[g].enlisted {
      return;
    }
    let (Some(driver), Some(way)) = (self.driver.as_ref(), self.way.as_ref()) else {
      return;
    };
    let mut caught = Vec::new();
    match catch_unwind(AssertUnwindSafe(|| driver.clone())) {
      Ok(clone) => {
        let enlisted = self.gens[g].reach.enlist(
          way,
          self.flusher.cell(),
          clone,
          &mut OnDriver::<_, _, Out>::new(
            self.driver.as_mut(),
            TeamWords {
              flusher: self.flusher.waker(),
              record: &self.record,
              lends: &self.lends,
            },
            &mut self.letting.letting,
            &mut caught,
          ),
        );
        if matches!(enlisted, Enlisted::Done) {
          self.gens[g].enlisted = true;
        }
      }
      Err(payload) => {
        caught.push(Caught::new(CallbackKind::Clone, payload));
        self.gens[g]
          .reach
          .enlist_failed(way, &self.record, &mut caught);
      }
    }
    self.tell_caught(caught);
  }

  fn reclaim(&mut self, member: Member, outcome: Option<Unanswered<core::convert::Infallible>>) {
    let Some(g) = self.find(member) else {
      return;
    };
    let (Some(driver), Some(way)) = (self.driver.as_mut(), self.way.as_ref()) else {
      return;
    };
    let mut caught = Vec::new();
    let team = TeamWords {
      flusher: self.flusher.waker(),
      record: &self.record,
      lends: &self.lends,
    };
    let Reclaimed { defect, reassigned } = self.gens[g].reach.reclaim(
      way,
      outcome,
      &mut OnDriver::<_, _, Out>::new(Some(driver), team, &mut self.letting.letting, &mut caught),
    );
    self.gens[g].closed = true;
    self.tell_caught(caught);
    if let Some(text) = defect {
      self.tell(Event::Defect(Defect::new(text)));
    }
    if let Some(reassigned) = reassigned
      && (reassigned.handed_off() > 0 || reassigned.displaced() > 0)
    {
      self.tell(Event::Reassigned(reassigned));
    }
  }

  /// Passes on what one generation's waits had parked through [`Reach::pass_on`].
  fn pass_on(&mut self, member: Member, standing: Standing) {
    let Some(g) = self.find(member) else {
      return;
    };
    let (Some(way), Some(driver)) = (self.way.as_ref(), self.driver.as_mut()) else {
      return;
    };
    let mut caught = Vec::new();
    let team = TeamWords {
      flusher: self.flusher.waker(),
      record: &self.record,
      lends: &self.lends,
    };
    let reassigned = self.gens[g].reach.pass_on(
      way,
      standing,
      Outlet::clone,
      &mut OnDriver::<_, _, Out>::new(Some(driver), team, &mut self.letting.letting, &mut caught),
    );
    self.tell_caught(caught);
    if let Some(reassigned) = reassigned
      && (reassigned.handed_off() > 0 || reassigned.displaced() > 0)
    {
      self.tell(Event::Reassigned(reassigned));
    }
  }

  /// Takes everything queued and settles each claim, through the driver's ways.
  fn sweep(&mut self, outcome: &Unanswered<core::convert::Infallible>) {
    let mut caught = Vec::new();
    if let Some(way) = self.way.as_ref() {
      way.sweep(
        outcome,
        &mut OnDriver::<_, _, Out>::new(
          self.driver.as_mut(),
          TeamWords {
            flusher: self.flusher.waker(),
            record: &self.record,
            lends: &self.lends,
          },
          &mut self.letting.letting,
          &mut caught,
        ),
      );
    }
    wake_caught(self.flusher.waker(), &mut caught);
    self.tell_caught(caught);
  }

  /// The stop is over: every cell is closed; the late marks and late lends are closed, and those
  /// lends settled; sender and receiver go; `Stopped` is told; and the driver's own clone and the
  /// flusher's are let go.
  fn finish(&mut self, detached: usize) {
    self.services.close();
    for generation in &self.gens {
      assert!(
        generation.closed,
        "the finish finds {:?}'s cells open",
        generation.member
      );
      assert!(
        generation.reach.request().is_closed(),
        "the finish finds {:?}'s request cell open",
        generation.member
      );
      if let Some(origin) = generation.downstream().withheld_origin() {
        self.untold_marks.insert(origin);
      }
    }
    let left_marks = self.late.close();
    if self.aborted || self.flusher_last_clone_panicked {
      for owed in &left_marks {
        match owed {
          Owed::Settled { origin, .. } => {
            self.untold_marks.insert(*origin);
          }
          Owed::Ended(ending) => {
            self.untold_fates.insert(ending.origin);
          }
        }
      }
    }
    self.letting.letting.leave_marks(left_marks);
    let lends = self.lends.close();
    self.letting.letting.lends.extend(lends);
    let mut caught = Vec::new();
    self.letting.letting.settle(&self.record.tally, &mut caught);
    self.tell_caught(caught);
    if let Some(clone) = self.driver.take() {
      self.letting.letting.clones.push(clone);
    }
    if let Some(clone) = self.flusher.cell().close() {
      self.letting.letting.clones.push(clone);
    }
    self.pending_enlist.clear();
    self.way = None;
    self.field.finish();
    self.read_at_finish = self.outcomes_so_far();
    self.hooks_at_finish = self.hooks;
    let report = self.record.report(detached);
    self.tell(Event::Stopped(report));
    let mut caught = Vec::new();
    for clone in mem::take(&mut self.letting.letting.clones) {
      let_go(clone, CallbackKind::Drop, &mut caught);
    }
    self.tell_caught(caught);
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

  /// How many times `prepare` was entered for item `id`.
  fn prepare_calls(&self, id: u64) -> usize {
    self.prepare_callers.get(&id).map_or(0, Vec::len)
  }

  /// Members that entered `prepare` for item `id`, in call order.
  fn prepare_callers(&self, id: u64) -> &[Member] {
    self
      .prepare_callers
      .get(&id)
      .map(Vec::as_slice)
      .unwrap_or_default()
  }

  /// Member `index`'s latest spawned generation.
  fn current_member(&self, index: MemberIndex) -> Member {
    self.gens[self.current(index)].member
  }

  /// Steps member `index`'s current generation once, if it can move, and audits.
  fn step_member(&mut self, index: MemberIndex) -> bool {
    let g = self.current(index);
    if !self.can_move(g) {
      return false;
    }
    self.member_step(g);
    self.audit("a member");
    true
  }

  /// What `advance` was handed (`Ok(id)` or `Err(fault)`) for item `id`, if advanced.
  fn advance_made(&self, id: u64) -> Option<Result<u64, &'static str>> {
    self.advance_made.get(&id).copied()
  }

  /// Readings of `is_withdrawn` recorded for item `id`, in order.
  fn withdrawn_reads(&self, id: u64) -> &[bool] {
    self
      .withdrawn_reads
      .get(&id)
      .map(Vec::as_slice)
      .unwrap_or_default()
  }

  /// One step of generation `g`.
  fn member_step(&mut self, g: usize) {
    let ended = self.gens[g].ended;
    let before_lends = self.lends.claims_waiting();
    let before_after = self.gens[g].after_handed();
    let was_closed = self.gens[g].claims().is_closed();
    let mut told = Vec::new();
    let trace_log = self.field.trace_log().cloned();
    {
      let mut ctx = Ctx {
        plan: &self.plan,
        gates: &self.gates,
        below: &self.below,
        trace_log: trace_log.as_ref(),
        facts: &mut self.facts,
        told: &mut told,
        hooks: &mut self.hooks,
        tail_replies: &mut self.tail_replies,
        faulted: &mut self.faulted,
        emit_replies: &mut self.emit_replies,
        answer_replies: &mut self.answer_replies,
        request_replies: &mut self.request_replies,
        given_up_reads: &mut self.given_up_reads,
        withdrawn_reads: &mut self.withdrawn_reads,
        prepare_callers: &mut self.prepare_callers,
        advance_made: &mut self.advance_made,
      };
      self.gens[g].step(&mut self.field, &mut ctx);
    }
    let after_lends = self.lends.claims_waiting();
    let added_after = self.gens[g].after_handed().saturating_sub(before_after);
    if !was_closed
      && !self.gens[g].claims().is_closed()
      && !self.gens[g].reach.heartbeat().is_fenced()
      && !self.gens[g].cancelled
    {
      assert!(
        after_lends <= before_lends + added_after,
        "a member step added late lends beyond Hands::after ({before_lends} + {added_after} < \
         {after_lends})"
      );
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

  /// One step of the flusher through [`flusher::round`].
  fn flusher_step(&mut self) -> bool {
    if self.flusher_ended {
      return false;
    }
    let Some(generation) = self.flusher.cell().standing() else {
      return false;
    };
    if !self.flusher.words().is_raised() {
      return false;
    }
    let own = self
      .flusher
      .words()
      .attend(generation, Waker::noop())
      .ok()
      .flatten();
    if let Some(own) = &own {
      own.enter();
    }
    let mut caught = Vec::new();
    let result = flusher::round::<Ticket, Out, _>(
      &self.flusher,
      generation,
      &self.late,
      &self.lends,
      &self.record,
      &mut self.flusher_lists,
      &mut caught,
    );
    if let Some(own) = &own {
      own.leave();
    }
    self.tell_caught(caught);
    let mut batch = GuardBatch::default();
    batch.letting.origins.append(self.flusher_lists.spent());
    batch.letting.rest.append(self.flusher_lists.rest());
    if !batch.is_empty() {
      self.guard.push_back(batch);
    }
    match result {
      Round::Rest => {}
      Round::Ended => {
        self.flusher_ended = true;
      }
      Round::Flushed => {
        self.facts.push_back(Fact::Flushed(generation));
        self.flusher_ended = true;
      }
    }
    self.steps += 1;
    self.settled_by(None);
    true
  }

  /// One step of the guard: it drops one batch of what the driver or flusher let go, every clone
  /// first, then origins, claims, late lends, payloads, the rest that an act let go, a sweep's
  /// payloads among it, and cancelled tasks. The real guard settles its claims and late lends
  /// before all of them, which this order does not show: a law of that order reads the real guard.
  fn guard_step(&mut self) -> bool {
    let Some(mut batch) = self.guard.pop_front() else {
      return false;
    };
    let mut caught = Vec::new();
    for clone in batch.letting.clones.drain(..) {
      let_go(clone, CallbackKind::Drop, &mut caught);
    }
    for origin in batch.letting.origins.drain(..) {
      let_go(origin, CallbackKind::Drop, &mut caught);
    }
    for claim in batch.letting.claims.drain(..) {
      let_go(claim, CallbackKind::Drop, &mut caught);
    }
    for lend in batch.letting.lends.drain(..) {
      match lend {
        Lend::Claim(unlent) => {
          // The report was made, as the guard's own claims are settled: counted for nobody.
          if let Some((owed, after, rest)) = unlent.settle(&Tally::new(), &mut caught) {
            owed.let_go(&mut caught);
            after.let_go(&mut caught);
            rest.let_go(&mut caught);
          }
        }
        Lend::Spent(spent) => spent.let_go(&mut caught),
      }
    }
    for reply in batch.letting.replies.drain(..) {
      reply.drop_catching(&mut caught);
    }
    for payload in batch.letting.payloads.drain(..) {
      let_go(payload, CallbackKind::Drop, &mut caught);
    }
    for spent in batch.letting.rest.drain(..) {
      spent.let_go(&mut caught);
    }
    self.tell_caught(caught);
    for g in batch.tasks {
      let mut told = Vec::new();
      {
        let mut ctx = Ctx {
          plan: &self.plan,
          gates: &self.gates,
          below: &self.below,
          trace_log: self.field.trace_log(),
          facts: &mut self.facts,
          told: &mut told,
          hooks: &mut self.hooks,
          tail_replies: &mut self.tail_replies,
          faulted: &mut self.faulted,
          emit_replies: &mut self.emit_replies,
          answer_replies: &mut self.answer_replies,
          request_replies: &mut self.request_replies,
          given_up_reads: &mut self.given_up_reads,
          withdrawn_reads: &mut self.withdrawn_reads,
          prepare_callers: &mut self.prepare_callers,
          advance_made: &mut self.advance_made,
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
  /// Tickets settled after `Finish` have their `settled` mark legitimately untold (aborting stop
  /// late lends or a late member returning after the team's last flush).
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
      if self.done {
        self.untold_marks.insert(id);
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
