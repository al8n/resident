//! Team-kind fields for [`Sim`](super::Sim): [`PoolField`] for pooled teams and
//! [`KeyedField`] for keyed teams over the shipped [`StreamTable`] and [`keyed::Producer`].

use core::{cell::RefCell, marker::PhantomData, num::NonZeroUsize, time::Duration};
use std::{
  collections::{BTreeMap, BTreeSet},
  sync::{Arc, Mutex, PoisonError},
  task::Waker,
};

use fairlane::{Elapsed, FirstOf, Lane as _, Moment, PassLimit, Receiver, Sender};
use hybrid_array::Array;
use typenum::U2;

use super::{
  Message, Policy, SimWay,
  audit::Here,
  member::{Ctx, Gen},
  plan::{DropAct, Gate, Plan},
  stand::{Heard, SimClock},
};
use crate::{
  Member, MemberState, OwnedPermit, Priority, Returned,
  cell::LateMarks,
  claim::LateLends,
  driver::Record,
  fixtures::{Item, Ticket, fingerprint},
  intake::Intake,
  keyed::{
    Address, Mobility, Pull,
    intake::{KeyedIntake, RestedAs},
    producer::{Checks, Producer},
    ways::Keyed,
  },
  lists::Row,
  policy::TeamPolicy,
  pooled::{self, Band, Caps, Envelope, Inlet, Resolved},
  quarantine::Quarantine,
  streams::{MobilityKind, StreamId},
  supervisor::Supervisor,
  table::{Shape, Stream, StreamTable},
  ways::{Pool, Ways},
};

/// One dropped [`Trace`] recorded by a keyed simulator run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct TraceDrop {
  pub(super) trace_id: u64,
  pub(super) key: u64,
  pub(super) stream_id: Option<u64>,
  pub(super) maker: Member,
  pub(super) seen: Vec<(u64, bool)>,
}

/// Shared log of stream-state creations, item observations, and drops for a keyed `Sim`.
#[derive(Debug, Default)]
pub(super) struct TraceLog {
  next_trace_id: u64,
  /// `stream_id.get() -> key` for every stream opened in this run.
  pub(super) stream_keys: BTreeMap<u64, u64>,
  /// `item_id -> stream_id` for every item admitted to a stream.
  pub(super) item_streams: BTreeMap<u64, StreamId>,
  /// `stream_id.get() -> committed item ids in commit order`.
  pub(super) committed: BTreeMap<u64, Vec<u64>>,
  /// `stream_id.get() -> (item_id, is_last, trace_id, maker)` seen by the body.
  pub(super) seen_by_stream: BTreeMap<u64, Vec<(u64, bool, u64, Member)>>,
  /// Stream states that have been dropped, in drop order.
  pub(super) drops: Vec<TraceDrop>,
}

impl TraceLog {
  fn next_id(&mut self) -> u64 {
    let id = self.next_trace_id;
    self.next_trace_id += 1;
    id
  }
}

/// Scoped context active while a keyed member steps so [`Trace::default`] knows its member, key,
/// stream, drop act, and shared log.
struct TraceContext {
  member: Member,
  key: u64,
  stream_id: Option<u64>,
  default_panics: bool,
  drop_act: DropAct,
  log: Arc<Mutex<TraceLog>>,
}

thread_local! {
  static TRACE_CTX: RefCell<Option<TraceContext>> = const { RefCell::new(None) };
}

pub(super) struct TraceCtxGuard(Option<TraceContext>);

impl Drop for TraceCtxGuard {
  fn drop(&mut self) {
    TRACE_CTX.with(|cell| {
      *cell.borrow_mut() = self.0.take();
    });
  }
}

fn enter_trace_context(ctx: TraceContext) -> TraceCtxGuard {
  let prev = TRACE_CTX.with(|cell| cell.borrow_mut().replace(ctx));
  TraceCtxGuard(prev)
}

/// A keyed stream's state in the simulator: who made it, the items it saw, and its drop in the log.
pub(super) struct Trace {
  trace_id: u64,
  key: u64,
  stream_id: Option<u64>,
  maker: Member,
  seen: Vec<(u64, bool)>,
  drop_act: DropAct,
  log: Arc<Mutex<TraceLog>>,
}

impl Default for Trace {
  fn default() -> Self {
    let ctx = TRACE_CTX.with(|cell| {
      cell
        .borrow()
        .as_ref()
        .map(|ctx| {
          (
            ctx.member,
            ctx.key,
            ctx.stream_id,
            ctx.default_panics,
            ctx.drop_act,
            Arc::clone(&ctx.log),
          )
        })
        .expect("Trace::default runs inside a keyed simulator step")
    });
    let (member, key, stream_id, default_panics, drop_act, log) = ctx;
    if default_panics {
      panic!("a stream's Default that panics");
    }
    let trace_id = log.lock().unwrap_or_else(PoisonError::into_inner).next_id();
    Self {
      trace_id,
      key,
      stream_id,
      maker: member,
      seen: Vec::new(),
      drop_act,
      log,
    }
  }
}

impl Drop for Trace {
  fn drop(&mut self) {
    self
      .log
      .lock()
      .unwrap_or_else(PoisonError::into_inner)
      .drops
      .push(TraceDrop {
        trace_id: self.trace_id,
        key: self.key,
        stream_id: self.stream_id,
        maker: self.maker,
        seen: self.seen.clone(),
      });
    if self.drop_act == DropAct::Panic && !std::thread::panicking() {
      panic!("a stream state's drop that panics");
    }
  }
}

/// The team-kind abstraction powering [`Sim<F>`](super::Sim).
pub(super) trait Field: Sized + 'static {
  /// The shipped [`Ways`] implementation driven by the simulator's driver.
  type Way: Ways<Item = Item, Claim = Ticket>;
  /// Whether items belong to keyed streams.
  const STREAMS: bool;

  /// Takes the driver's [`Ways`] handle once at team launch.
  fn way(&mut self) -> Self::Way;

  /// Sends one item synchronously into the team, or hands it back with the refusal.
  #[expect(
    clippy::result_large_err,
    reason = "simulator returns the public Returned type directly"
  )]
  fn send(
    &mut self,
    plan: &Plan,
    lane: Priority,
    item: Item,
    ticket: Ticket,
  ) -> Result<(), Returned<Item, Ticket>>;

  /// Total items currently queued inside the channel / open streams.
  fn queued(&self) -> usize;

  /// Field-specific invariants checked after every step.
  fn audit(&mut self, here: &Here<'_>);

  /// Releases sender/receiver handles at `Finish`.
  fn finish(&mut self) {}

  /// How many popped/received items rest in `intake`, not yet lent.
  fn taken(intake: &<Self::Way as Ways>::Intake) -> usize;

  /// Enters any field-specific thread-local state for one member step (for keyed `Trace::default`).
  fn enter_step_ctx(
    _member: Member,
    _intake: &<Self::Way as Ways>::Intake,
    _first_item: Option<&Item>,
    _ctx: &Ctx<'_>,
  ) -> Option<TraceCtxGuard> {
    None
  }

  /// Records that `member` started a call over `items` with `stream` and `last`.
  fn record_call(
    _member: Member,
    _stream: &mut <<Self::Way as Ways>::Intake as Intake>::Stream,
    _items: &[Item],
    _last: bool,
    _ctx: &Ctx<'_>,
  ) {
  }

  /// If `intake` is about to drop a closed stream state whose drop act is `Stall(gate)`, returns
  /// that gate.
  fn stream_drop_stall(_intake: &<Self::Way as Ways>::Intake, _ctx: &Ctx<'_>) -> Option<Gate> {
    None
  }

  /// Field-specific invariants that also inspect live generations and the supervisor.
  fn audit_with_sim(
    &mut self,
    _gens: &[Gen<Self>],
    _supervisor: Option<&Supervisor>,
    _answer_empty: bool,
    _plan: &Plan,
    _here: &Here<'_>,
  ) {
  }

  /// Field-specific gauge bounds checked after every step.
  fn audit_gauges(
    &self,
    _plan: &Plan,
    _resolved: &Resolved<Priority>,
    _gens: &[Gen<Self>],
    _here: &Here<'_>,
  ) {
  }

  /// Shared trace log for keyed fields (`None` for pooled fields).
  fn trace_log(&self) -> Option<&Arc<Mutex<TraceLog>>> {
    None
  }

  /// The stream id an item was admitted to (`None` for pooled teams or refused openings).
  fn item_stream(&self, _id: u64) -> Option<StreamId> {
    None
  }

  /// Records commit moments for the freeze law where tracked.
  fn note_commits(&mut self, _now: Moment) {}

  /// Checks whether any queued item has waited past `bound` beside a free member.
  fn read_items(&self, _now: Moment, _free: bool, _bound: Duration, _label: &str) {}

  /// Steps one waiting producer if it can move.
  fn step_producer(
    &mut self,
    producer: &mut super::run::Producer,
    plan: &Plan,
    refused: bool,
  ) -> super::run::Door;

  /// Reserves a permit for `id` on `lane` and stores it until `drop_held` (no-op on pooled).
  fn reserve_held(&mut self, _plan: &Plan, _lane: Priority, _id: u64, _ticket: Ticket) {}

  /// Drops any held permit for `id` (no-op on pooled).
  fn drop_held(&mut self, _id: u64) {}

  /// Gives up `key`'s newest stream under `scope` (no-op on pooled).
  fn give_up_key(&mut self, _key: u64, _scope: Option<u64>) {}

  /// Releases every stream covered by `scope` (no-op on pooled).
  fn release_scope(&mut self, _scope: u64) {}

  /// Drops all remaining held permits (no-op on pooled).
  fn drop_all_held(&mut self) {}
}

/// The bands that carry tickets in a pooled team.
const TICKETS: [Band<Priority>; 3] = [
  Band::Suspect,
  Band::Work(Priority::Interactive),
  Band::Work(Priority::Batch),
];

/// Pooled field over one shared multi-lane `fairlane` channel.
pub(super) struct PoolField {
  way: Option<SimWay>,
  pub(super) tx: Option<Sender<Message, Band<Priority>, Policy>>,
  pub(super) rx: Option<Receiver<Message, Band<Priority>, Policy>>,
  record: Arc<Record>,
  commits: Option<[Vec<Moment>; 3]>,
}

impl PoolField {
  pub(super) fn new(
    resolved: &Resolved<Priority>,
    clock: &SimClock,
    record: Arc<Record>,
    quarantine: Arc<Quarantine>,
  ) -> Self {
    let caps = Arc::new(Caps::new(resolved));
    let policy = FirstOf::new(
      PassLimit::default(),
      Elapsed::with_clock(fairlane::DEFAULT_MAX_WAIT, clock.clone()),
    );
    let (tx, rx) = fairlane::channel_with(resolved.bands().clone(), policy)
      .expect("a resolved team's channel is made");
    let inlet = Inlet::new(
      tx.clone(),
      Arc::clone(&record),
      quarantine,
      |_| None,
      Arc::new(()),
    );
    let way = Pool::new(
      tx.clone(),
      rx.clone(),
      caps,
      Arc::new(inlet),
      Arc::clone(&record),
    );
    Self {
      way: Some(way),
      tx: Some(tx),
      rx: Some(rx),
      record,
      commits: None,
    }
  }

  pub(super) fn enable_commit_tracking(&mut self) {
    self.commits = Some(Default::default());
  }
}

impl Field for PoolField {
  type Way = SimWay;
  const STREAMS: bool = false;

  fn way(&mut self) -> Self::Way {
    self.way.take().expect("PoolField::way is taken once")
  }

  fn send(
    &mut self,
    _plan: &Plan,
    lane: Priority,
    item: Item,
    ticket: Ticket,
  ) -> Result<(), Returned<Item, Ticket>> {
    if self.record.is_refusing() {
      let refused = self.record.refusal().map_or(
        crate::Refused::Stopped(crate::Stopping::Aborting),
        crate::Refused::of,
      );
      return Err(Returned {
        item,
        claim: ticket,
        refused,
      });
    }
    let Some(tx) = self.tx.as_ref() else {
      return Err(Returned {
        item,
        claim: ticket,
        refused: crate::Refused::Stopped(crate::Stopping::Aborting),
      });
    };
    let permit = tx
      .try_reserve(Band::Work(lane))
      .expect("a law sends into a lane that has room");
    let envelope = Envelope::new(item, ticket);
    assert!(
      pooled::send(permit, envelope).is_ok(),
      "a permit of a caller's lane sends"
    );
    Ok(())
  }

  fn queued(&self) -> usize {
    let Some(rx) = self.rx.as_ref() else {
      return 0;
    };
    let snapshot = rx.snapshot();
    TICKETS.iter().map(|&band| snapshot.queued(band)).sum()
  }

  fn audit(&mut self, _here: &Here<'_>) {}

  fn finish(&mut self) {
    self.tx = None;
    self.rx = None;
  }

  fn taken(intake: &<Self::Way as Ways>::Intake) -> usize {
    intake.taken()
  }

  fn audit_gauges(
    &self,
    plan: &Plan,
    resolved: &Resolved<Priority>,
    gens: &[Gen<Self>],
    here: &Here<'_>,
  ) {
    let lanes = [Priority::Interactive, Priority::Batch];
    let cap = lanes
      .iter()
      .map(|&lane| resolved.batch(lane).get())
      .max()
      .unwrap_or(1);
    let ceiling = lanes
      .iter()
      .map(|&lane| resolved.batch_ceiling(lane).get())
      .max()
      .unwrap_or(1);
    if let Some(rx) = self.rx.as_ref() {
      let snapshot = rx.snapshot();
      for lane in lanes {
        assert!(
          snapshot.queued(Band::Work(lane)) <= plan.capacity,
          "the lane {lane:?} is within its capacity, {here}"
        );
      }
      assert!(
        snapshot.queued(Band::Suspect) <= plan.width * ceiling,
        "the suspects are within their bound, {here}"
      );
    }
    for generation in gens {
      assert!(
        generation.claims().in_hand() + generation.taken() <= cap,
        "{:?} holds no more than a batch, {here}",
        generation.member
      );
    }
  }

  fn note_commits(&mut self, now: Moment) {
    let (Some(commits), Some(rx)) = (self.commits.as_mut(), self.rx.as_ref()) else {
      return;
    };
    let snapshot = rx.snapshot();
    for (band_commits, band) in commits.iter_mut().zip(TICKETS) {
      let committed =
        usize::try_from(snapshot.committed(band)).expect("a count of commits fits in memory");
      band_commits.resize(committed.max(band_commits.len()), now);
    }
  }

  fn read_items(&self, now: Moment, free: bool, bound: Duration, label: &str) {
    if !free {
      return;
    }
    let (Some(commits), Some(rx)) = (self.commits.as_ref(), self.rx.as_ref()) else {
      return;
    };
    let snapshot = rx.snapshot();
    for (band_commits, band) in commits.iter().zip(TICKETS) {
      if snapshot.queued(band) == 0 {
        continue;
      }
      let oldest =
        usize::try_from(snapshot.received(band)).expect("a count of receives fits in memory");
      if let Some(&at) = band_commits.get(oldest) {
        assert!(
          now.saturating_since(at) <= bound,
          "an item queued at {at:?} still waits beside a free member at {now:?}, in {label}"
        );
      }
    }
  }

  fn step_producer(
    &mut self,
    producer: &mut super::run::Producer,
    plan: &Plan,
    refused: bool,
  ) -> super::run::Door {
    let tx = self.tx.as_ref().filter(|_| !refused);
    producer.step_pooled(tx, plan)
  }
}

/// Type alias for the keyed simulator's shipped stream table.
pub(super) type KeyedSimTable<M> =
  StreamTable<u64, u64, Item, Ticket, RestedAs<Ticket, Trace, M>, U2>;

/// Type alias for the keyed simulator's shipped ways.
pub(super) type KeyedSimWay<M> = Keyed<u64, u64, Item, Ticket, Trace, M, U2>;

/// Type alias for the keyed simulator's shipped producer.
pub(super) type KeyedSimProducer = Producer<u64, u64, Item, Ticket, Priority, Pull>;

/// One reserved permit held by a keyed simulator party until sent or dropped.
pub(super) struct HeldPermit {
  pub(super) lane: Priority,
  pub(super) permit: OwnedPermit<Item, Ticket, Priority>,
  pub(super) ticket: Ticket,
  pub(super) stream_id: StreamId,
}

/// Keyed field over the shipped [`StreamTable`] and [`keyed::Producer`].
pub(super) struct KeyedField<M: Mobility<Trace>> {
  way: Option<KeyedSimWay<M>>,
  pub(super) table: Arc<KeyedSimTable<M>>,
  pub(super) producer: KeyedSimProducer,
  pub(super) trace_log: Arc<Mutex<TraceLog>>,
  pub(super) held_permits: BTreeMap<u64, HeldPermit>,
  unassigned_moments: BTreeMap<crate::lists::Ticket, Moment>,
  was_ended: bool,
  _mobility: PhantomData<fn() -> M>,
}

impl<M: Mobility<Trace>> KeyedField<M> {
  pub(super) fn new(
    plan: &Plan,
    clock: &SimClock,
    record: Arc<Record>,
    quarantine: Arc<Quarantine>,
    late: Arc<LateMarks<u64>>,
    lends: Arc<LateLends<Ticket>>,
    flusher: Waker,
    heard: Heard,
  ) -> Self {
    let at_least_one = |n: usize| NonZeroUsize::new(n).expect("a count of at least one");
    let width = at_least_one(plan.width);
    let depth_nz = at_least_one(plan.depth);
    let max_streams = plan.max_streams.map(at_least_one);
    let express: Array<bool, U2> = Array::from_fn(|index| {
      Priority::from_index(index)
        .expect("Priority covers 0..2")
        .is_express()
    });
    let policy = TeamPolicy::new(
      clock.team_clock(),
      |_: Row<U2>| Some(fairlane::DEFAULT_PASS_LIMIT),
      |_: Row<U2>| Some(fairlane::DEFAULT_MAX_WAIT),
    );
    let mobility = if M::PINS {
      MobilityKind::Pinned
    } else {
      MobilityKind::Movable
    };
    let table = StreamTable::<u64, u64, Item, Ticket, RestedAs<Ticket, Trace, M>, U2>::new(
      Shape {
        mobility,
        width,
        max_streams,
        depth: Array([depth_nz, depth_nz]),
        policy: policy.clone(),
        express,
        plan: (),
      },
      late,
      lends,
      flusher,
    );
    let unopened = plan.unopened_keys();
    if !unopened.is_empty() {
      table.refuse_open_when(move |key| unopened.contains(key));
    }
    let observer: Arc<dyn crate::Observer> = Arc::new(heard);
    let checks = Arc::new(Checks::new(
      Arc::clone(&record),
      quarantine,
      fingerprint,
      observer,
    ));
    // Give the producer a detached input token so `Sim::end_input` controls the team's real token
    // while keeping `self.producer` alive for post-stop refusals, give-ups, and releases.
    let (_, detached_token) = Record::new();
    let producer = Producer::new(checks, Arc::clone(&table), Pull, policy, detached_token);
    let way = Keyed::<u64, u64, Item, Ticket, Trace, M, U2>::new(Arc::clone(&table), record);
    Self {
      way: Some(way),
      table,
      producer,
      trace_log: Arc::new(Mutex::new(TraceLog::default())),
      held_permits: BTreeMap::new(),
      unassigned_moments: BTreeMap::new(),
      was_ended: false,
      _mobility: PhantomData,
    }
  }

  /// Builds the [`Address`] configured in `plan` for `id`.
  pub(super) fn address_for(plan: &Plan, id: u64) -> Address<u64, u64> {
    let (key, scope, ends) = plan.address_of(id);
    let mut address = Address::new(key);
    if let Some(scope) = scope {
      address = address.under(scope);
    }
    if ends {
      address = address.ending();
    }
    address
  }

  /// Records the stream id and key for an admitted item.
  pub(super) fn note_admitted(&self, id: u64, key: u64, stream_id: StreamId) {
    let mut log = self
      .trace_log
      .lock()
      .unwrap_or_else(PoisonError::into_inner);
    log.stream_keys.entry(stream_id.get()).or_insert(key);
    log.item_streams.insert(id, stream_id);
  }

  /// Records that `id` was committed to `stream_id`.
  pub(super) fn note_committed(&self, id: u64, stream_id: StreamId) {
    let mut log = self
      .trace_log
      .lock()
      .unwrap_or_else(PoisonError::into_inner);
    log.committed.entry(stream_id.get()).or_default().push(id);
  }
}

impl<M: Mobility<Trace>> Field for KeyedField<M> {
  type Way = KeyedSimWay<M>;
  const STREAMS: bool = true;

  fn way(&mut self) -> Self::Way {
    self.way.take().expect("KeyedField::way is taken once")
  }

  fn send(
    &mut self,
    plan: &Plan,
    lane: Priority,
    item: Item,
    ticket: Ticket,
  ) -> Result<(), Returned<Item, Ticket>> {
    let (key, _, _) = plan.address_of(item.id);
    let address = Self::address_for(plan, item.id);
    let permit = match self.producer.try_reserve(&address, lane) {
      Ok(permit) => permit,
      Err(crate::TryRefused::Refused(refused)) => {
        return Err(Returned {
          item,
          claim: ticket,
          refused,
        });
      }
      Err(crate::TryRefused::Full) => {
        panic!("a law sends into a stream queue that has room");
      }
    };
    let stream_id = permit
      .stream_id()
      .expect("a keyed permit carries its stream id");
    self.note_admitted(item.id, key, stream_id);
    let id = item.id;
    let res = permit.send(item, ticket);
    if res.is_ok() {
      self.note_committed(id, stream_id);
    }
    res
  }

  fn queued(&self) -> usize {
    self.table.queued_items()
  }

  fn audit(&mut self, here: &Here<'_>) {
    self.table.audit();
    let _ = here;
  }

  fn taken(intake: &KeyedIntake<u64, u64, Item, Ticket, Trace, M, U2>) -> usize {
    intake.taken()
  }

  fn enter_step_ctx(
    member: Member,
    intake: &KeyedIntake<u64, u64, Item, Ticket, Trace, M, U2>,
    first_item: Option<&Item>,
    ctx: &Ctx<'_>,
  ) -> Option<TraceCtxGuard> {
    let trace_log = ctx.trace_log?;
    let stream_id = intake.current_stream().map(StreamId::get);
    let key = first_item
      .map(|item| ctx.plan.address_of(item.id).0)
      .or_else(|| {
        stream_id.and_then(|sid| {
          trace_log
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .stream_keys
            .get(&sid)
            .copied()
        })
      })
      .unwrap_or(0);
    let trace_ctx = TraceContext {
      member,
      key,
      stream_id,
      default_panics: ctx.plan.default_panics_for(key),
      drop_act: ctx.plan.stream_drop_of(key),
      log: Arc::clone(trace_log),
    };
    Some(enter_trace_context(trace_ctx))
  }

  fn record_call(member: Member, stream: &mut Trace, items: &[Item], last: bool, ctx: &Ctx<'_>) {
    assert_eq!(items.len(), 1, "a keyed turn lends one item at a time");
    let id = items[0].id;
    let (_, _, expected_last) = ctx.plan.address_of(id);
    assert_eq!(
      last, expected_last,
      "item {id}'s `is_last` must match its address's ending flag"
    );
    stream.seen.push((id, last));
    if let Some(stream_id) = stream.stream_id
      && let Some(trace_log) = ctx.trace_log
    {
      trace_log
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .seen_by_stream
        .entry(stream_id)
        .or_default()
        .push((id, last, stream.trace_id, member));
    }
  }

  fn stream_drop_stall(
    intake: &KeyedIntake<u64, u64, Item, Ticket, Trace, M, U2>,
    ctx: &Ctx<'_>,
  ) -> Option<Gate> {
    if !intake.is_current_closed_with_state() {
      return None;
    }
    let stream_id = intake.current_stream()?.get();
    let trace_log = ctx.trace_log?;
    let key = trace_log
      .lock()
      .unwrap_or_else(PoisonError::into_inner)
      .stream_keys
      .get(&stream_id)
      .copied()?;
    match ctx.plan.stream_drop_of(key) {
      DropAct::Stall(gate) => Some(gate),
      DropAct::Returns | DropAct::Panic => None,
    }
  }

  fn audit_with_sim(
    &mut self,
    gens: &[Gen<Self>],
    supervisor: Option<&Supervisor>,
    answer_empty: bool,
    plan: &Plan,
    here: &Here<'_>,
  ) {
    let extra: Vec<Stream<Item, Ticket, RestedAs<Ticket, Trace, M>, U2>> = gens
      .iter()
      .filter_map(|generation| generation.intake().current_handle())
      .collect();
    let context = format!("{here}");
    self
      .table
      .lists_audit(&extra, &mut self.was_ended, &context);

    let log = self
      .trace_log
      .lock()
      .unwrap_or_else(PoisonError::into_inner);

    // No two members in service hold states of one key.
    if let Some(supervisor) = supervisor
      && answer_empty
    {
      let mut key_owners: BTreeMap<u64, Member> = BTreeMap::new();
      for generation in gens {
        let index = generation.member.index();
        let in_service = supervisor.generation(index) == generation.member.generation()
          && matches!(
            supervisor.state(index),
            MemberState::Serving | MemberState::Leaving
          );
        if !in_service {
          continue;
        }
        for stream_id in generation.intake().held_stream_ids() {
          if let Some(&key) = log.stream_keys.get(&stream_id) {
            if let Some(&owner) = key_owners.get(&key) {
              assert_eq!(
                owner, generation.member,
                "two members in service ({owner:?} and {:?}) hold states of key {key}, {here}",
                generation.member
              );
            }
            key_owners.insert(key, generation.member);
          }
        }
      }
    }

    // A body saw its stream's items in the order they were committed, and `is_last` for the last
    // alone.
    for (&stream_id, seen) in &log.seen_by_stream {
      let committed = log
        .committed
        .get(&stream_id)
        .map(Vec::as_slice)
        .unwrap_or_default();
      assert!(
        seen.len() <= committed.len(),
        "stream {stream_id} saw more items ({}) than were committed ({}), {here}",
        seen.len(),
        committed.len()
      );
      for (idx, &(id, is_last, _, _)) in seen.iter().enumerate() {
        assert_eq!(
          committed[idx], id,
          "stream {stream_id} saw item {id} out of commit order (expected {}), {here}",
          committed[idx]
        );
        let (_, _, expected_last) = plan.address_of(id);
        assert_eq!(
          is_last, expected_last,
          "stream {stream_id} item {id} read is_last={is_last}, expected {expected_last}, {here}"
        );
        if is_last {
          assert_eq!(
            idx + 1,
            seen.len(),
            "stream {stream_id} saw items after its last item {id}, {here}"
          );
        }
      }
    }
  }

  fn audit_gauges(
    &self,
    _plan: &Plan,
    _resolved: &Resolved<Priority>,
    gens: &[Gen<Self>],
    here: &Here<'_>,
  ) {
    if let Some(most) = self.table.max_streams() {
      let open = self.table.readings().open;
      assert!(
        open <= most.get(),
        "open streams ({open}) exceeded max_streams ({}), {here}",
        most.get()
      );
    }
    for generation in gens {
      assert!(
        generation.claims().in_hand() + generation.taken() <= 1,
        "keyed member {:?} holds more than one item, {here}",
        generation.member
      );
    }
  }

  fn trace_log(&self) -> Option<&Arc<Mutex<TraceLog>>> {
    Some(&self.trace_log)
  }

  fn item_stream(&self, id: u64) -> Option<StreamId> {
    self
      .trace_log
      .lock()
      .unwrap_or_else(PoisonError::into_inner)
      .item_streams
      .get(&id)
      .copied()
  }

  fn note_commits(&mut self, now: Moment) {
    let current = self.table.lists.unassigned();
    self
      .unassigned_moments
      .retain(|ticket, _| current.contains(ticket));
    for ticket in current {
      self.unassigned_moments.entry(ticket).or_insert(now);
    }
  }

  fn read_items(&self, now: Moment, free: bool, bound: Duration, label: &str) {
    if !free {
      return;
    }
    for (&ticket, &since) in &self.unassigned_moments {
      assert!(
        now.saturating_since(since) <= bound,
        "an unassigned listing {ticket:?} queued since {since:?} still waits beside a free member \
         at {now:?}, in {label}"
      );
    }
  }

  fn step_producer(
    &mut self,
    producer: &mut super::run::Producer,
    plan: &Plan,
    refused: bool,
  ) -> super::run::Door {
    if refused {
      return super::run::Door::HandedBack;
    }
    let id = producer.id();
    let lane = producer.lane();
    let (key, _, _) = plan.address_of(id);
    let address = Self::address_for(plan, id);
    let outcome = producer.step_keyed(&self.producer, &address, lane, plan);
    if let super::run::KeyedStep::Sent(stream_id) = outcome {
      self.note_admitted(id, key, stream_id);
      self.note_committed(id, stream_id);
      super::run::Door::Sent
    } else if matches!(outcome, super::run::KeyedStep::Waits) {
      super::run::Door::Waits
    } else {
      super::run::Door::HandedBack
    }
  }

  fn reserve_held(&mut self, plan: &Plan, lane: Priority, id: u64, ticket: Ticket) {
    let (key, _, _) = plan.address_of(id);
    let address = Self::address_for(plan, id);
    if let Ok(permit) = self.producer.try_reserve(&address, lane) {
      let stream_id = permit
        .stream_id()
        .expect("a keyed permit carries its stream id");
      self.note_admitted(id, key, stream_id);
      self.held_permits.insert(
        id,
        HeldPermit {
          lane,
          permit,
          ticket,
          stream_id,
        },
      );
    } else {
      drop(ticket);
    }
  }

  fn drop_held(&mut self, id: u64) {
    if let Some(held) = self.held_permits.remove(&id) {
      drop(held.permit);
      drop(held.ticket);
    }
  }

  fn give_up_key(&mut self, key: u64, scope: Option<u64>) {
    let mut address = Address::new(key);
    if let Some(scope) = scope {
      address = address.under(scope);
    }
    let _ = self.producer.give_up(&address);
  }

  fn release_scope(&mut self, scope: u64) {
    let _ = self.producer.release(|&s| s == scope);
  }

  fn drop_all_held(&mut self) {
    let held = core::mem::take(&mut self.held_permits);
    for (_, entry) in held {
      drop(entry.permit);
      drop(entry.ticket);
    }
  }
}

/// Returns a map from `StreamId` to every item id admitted to that stream.
pub(super) fn stream_items_map(log: &TraceLog) -> BTreeMap<StreamId, BTreeSet<u64>> {
  let mut by_stream: BTreeMap<StreamId, BTreeSet<u64>> = BTreeMap::new();
  for (&item_id, &stream_id) in &log.item_streams {
    by_stream.entry(stream_id).or_default().insert(item_id);
  }
  by_stream
}
