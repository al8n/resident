use core::{
  cell::{Cell, RefCell},
  fmt,
  hash::Hasher,
};
use std::{
  collections::{BTreeSet, VecDeque},
  rc::Rc,
};

use packvec::Utf8Bytes;
use proptest::prelude::*;

use super::{
  Dropper::{Anyone, Nobody},
  *,
};
use crate::{
  Displacement::{
    Capped, Ended, GivenUp, Lost, Quarantined, Released, Superseded, Unopened, Withdrawn,
  },
  Loss, LossKind, Stopping,
  claim::message,
};

const K: u64 = 1;
const Q: u64 = 2;
const R: u64 = 3;
const U: u64 = 4;
const V: u64 = 5;

const B1: u64 = 1;
const B2: u64 = 2;
const B3: u64 = 3;

/// A scope later than the others, which a table of `Fussy` ones remembers as released.
const GONE: u64 = 9;

const S0: StreamId = StreamId(0);
const S1: StreamId = StreamId(1);
const S2: StreamId = StreamId(2);
const S3: StreamId = StreamId(3);
const S4: StreamId = StreamId(4);

const M0: Member = member(0, 0);
const M1: Member = member(1, 0);

const fn member(index: u32, generation: u64) -> Member {
  Member::new(MemberIndex::new(index), Generation::new(generation))
}

fn width(members: usize) -> NonZeroUsize {
  NonZeroUsize::new(members).expect("a team has a member")
}

/// One loss of member 0's state.
fn loss() -> Loss {
  Loss::new(
    Utf8Bytes::from("decode"),
    M0,
    LossKind::Panicked,
    1,
    Utf8Bytes::from("oops"),
  )
}

/// One door of the port, as a probe's log names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Call {
  Admit,
  Seal(Option<Seal>),
  IsDrained,
  HasStarted,
  Close,
  SetMember(Option<Member>),
  HandOff(Member),
  IsReady,
}

/// What a probe holds: one stream's cells, as plain cells.
#[derive(Debug)]
struct Plain {
  /// What the opening told the opener.
  opening: Opening,
  /// What is pending: the reserves admitted, less what the test lowered.
  pending: Cell<usize>,
  /// Whether an item was committed.
  started: Cell<bool>,
  /// Whether it reads ready.
  ready: Cell<bool>,
  /// Whether its state is out with its member.
  out: Cell<bool>,
  /// The seal it was last told.
  seal: Cell<Option<Seal>>,
  /// The member it was last told; its opening's, at first.
  member: Cell<Option<Member>>,
  /// Whether it was closed.
  closed: Cell<bool>,
  /// The port's calls, in order, since the test last read them.
  log: RefCell<Vec<Call>>,
}

/// The tests' `Cells`: one stream's plain cells, shared by the table and by the test, which plays
/// the driver's half with no lock. Two probes are equal where they were opened under one id.
#[derive(Clone)]
struct Probe(Rc<Plain>);

impl Probe {
  /// The cells of the stream that `opening` opens: nothing pending, and its opening's member.
  fn new(opening: Opening) -> Self {
    Self(Rc::new(Plain {
      opening,
      pending: Cell::new(0),
      started: Cell::new(false),
      ready: Cell::new(false),
      out: Cell::new(false),
      seal: Cell::new(None),
      member: Cell::new(opening.member),
      closed: Cell::new(false),
      log: RefCell::new(Vec::new()),
    }))
  }

  /// A probe equal to the one opened as `id`: what a law writes for that stream's queue.
  fn of(id: StreamId) -> Self {
    Self::new(Opening {
      id,
      waits: false,
      member: None,
    })
  }

  /// What its opening told the opener.
  fn opening(&self) -> Opening {
    self.0.opening
  }

  /// What is pending.
  fn pending(&self) -> usize {
    self.0.pending.get()
  }

  /// The seal its cells were last told.
  fn told_seal(&self) -> Option<Seal> {
    self.0.seal.get()
  }

  /// The member its cells were last told.
  fn told_member(&self) -> Option<Member> {
    self.0.member.get()
  }

  /// Whether its cells were closed.
  fn is_closed(&self) -> bool {
    self.0.closed.get()
  }

  /// The port's calls since the last reading, in order.
  fn calls(&self) -> Vec<Call> {
    self.0.log.take()
  }

  /// The driver lowers its count, with no lock: a reserve was dropped, or an item settled.
  fn lower(&self) {
    self.0.pending.set(self.0.pending.get() - 1);
  }

  /// An item of the stream is committed.
  fn commit(&self) {
    self.0.started.set(true);
  }

  /// The stream reads ready, or idle.
  fn set_ready(&self, ready: bool) {
    self.0.ready.set(ready);
  }

  /// Its state is out with its member, or at rest.
  fn set_out(&self, out: bool) {
    self.0.out.set(out);
  }

  fn record(&self, call: Call) {
    self.0.log.borrow_mut().push(call);
  }
}

impl Cells for Probe {
  fn admit(&self, _: &Locked) {
    self.record(Call::Admit);
    self.0.pending.set(self.0.pending.get() + 1);
  }

  fn seal(&self, _: &Locked, seal: Option<Seal>) {
    self.record(Call::Seal(seal));
    self.0.seal.set(seal);
  }

  fn is_drained(&self, _: &Locked) -> bool {
    self.record(Call::IsDrained);
    self.0.pending.get() == 0
  }

  fn has_started(&self, _: &Locked) -> bool {
    self.record(Call::HasStarted);
    self.0.started.get()
  }

  fn close(&self, _: &Locked) {
    self.record(Call::Close);
    self.0.closed.set(true);
  }

  fn set_member(&self, _: &Locked, member: Option<Member>) {
    self.record(Call::SetMember(member));
    self.0.member.set(member);
  }

  fn hand_off(&self, _: &Locked, from: Member) -> bool {
    self.record(Call::HandOff(from));
    let at_rest = !self.0.out.get();
    if at_rest {
      self.0.member.set(None);
    }
    at_rest
  }

  fn is_ready(&self, _: &Locked) -> bool {
    self.record(Call::IsReady);
    self.0.ready.get()
  }
}

impl PartialEq for Probe {
  fn eq(&self, other: &Self) -> bool {
    self.0.opening.id == other.0.opening.id
  }
}

impl Eq for Probe {}

impl fmt::Debug for Probe {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "S{}", self.0.opening.id.get())
  }
}

/// The tests' driver: a table of `u64` keys and scopes, the probes its opener made, by id, and a
/// count of the opener's calls. Each door is followed by the table's audit.
struct Table {
  streams: Streams<u64, u64, Probe>,
  probes: BTreeMap<StreamId, Probe>,
  /// How many times the opener was called.
  opener: usize,
  /// Whether the opener answers that a queue cannot be made.
  unopened: bool,
}

impl Table {
  /// A table of two members' places, where `enlisted` stand, whose streams keep their state as
  /// `mobility` says, with `max_streams` at most.
  fn with(mobility: MobilityKind, max_streams: Option<NonZeroUsize>, enlisted: &[Member]) -> Self {
    let mut streams = Streams::new(mobility, width(2), max_streams);
    for &member in enlisted {
      streams.enlisted(member);
    }
    streams.audit();
    Self {
      streams,
      probes: BTreeMap::new(),
      opener: 0,
      unopened: false,
    }
  }

  /// The table of most laws: two members, both enlisted; no most of streams; and streams whose
  /// state rests in their entries.
  fn new() -> Self {
    Self::with(MobilityKind::Movable, None, &[M0, M1])
  }

  /// The same table, which remembers the newest `most` scopes that its releases cover.
  fn remembering(self, most: usize) -> Self {
    Self {
      streams: self.streams.remembering(most),
      ..self
    }
  }

  /// A lookup of `key` under `scope`, of an item that ends its stream where `ends` says, with
  /// `placed` as a placer's answer.
  fn lookup(
    &mut self,
    key: u64,
    scope: Option<u64>,
    ends: bool,
    placed: Option<u32>,
  ) -> (Lookup<Probe>, Deferred<u64, u64, Probe>) {
    let unopened = self.unopened;
    let calls = &mut self.opener;
    let probes = &mut self.probes;
    let mut open = |opening: Opening| {
      *calls += 1;
      if unopened {
        return None;
      }
      let probe = Probe::new(opening);
      probes.insert(opening.id, probe.clone());
      Some(probe)
    };
    let hash = self.streams.hasher().hash_one(key);
    let answer = self.streams.lookup(
      &key,
      hash,
      scope.as_ref(),
      ends,
      placed.map(MemberIndex::new),
      &mut open,
    );
    self.streams.audit();
    answer
  }

  /// A lookup with no placer's answer, that leaves its driver no action.
  fn look(&mut self, key: u64, scope: Option<u64>, ends: bool) -> Lookup<Probe> {
    let (lookup, step) = self.lookup(key, scope, ends, None);
    quiet(step);
    lookup
  }

  /// A lookup of `key`, with no scope, whose placer named the member at `index`, and that leaves
  /// its driver no action.
  fn placed(&mut self, key: u64, index: u32) -> Lookup<Probe> {
    let (lookup, step) = self.lookup(key, None, false, Some(index));
    quiet(step);
    lookup
  }

  /// The driver lowers the stream's count, and tells the table that a reserve of it was dropped.
  fn dropped(&mut self, id: StreamId, ending: bool) -> Deferred<u64, u64, Probe> {
    self.probe(id).lower();
    let step = self.streams.dropped(id, ending);
    self.streams.audit();
    step
  }

  /// The driver lowers the stream's count, and tells the table that an item of it was settled.
  fn settled(&mut self, id: StreamId, last: bool, by: Option<Member>) -> Deferred<u64, u64, Probe> {
    self.probe(id).lower();
    let step = self.streams.settled(id, last, by);
    self.streams.audit();
    step
  }

  /// An item of the stream is settled where the driver tells the table nothing: its count is
  /// lowered.
  fn settle(&self, id: StreamId) {
    self.probe(id).lower();
  }

  /// An item of the stream is committed.
  fn commit(&self, id: StreamId) {
    self.probe(id).commit();
  }

  fn give_up(&mut self, key: u64, scope: Option<u64>) -> (bool, Deferred<u64, u64, Probe>) {
    let hash = self.streams.hasher().hash_one(key);
    let answer = self.streams.give_up(&key, hash, scope.as_ref());
    self.streams.audit();
    answer
  }

  fn interrupt(
    &mut self,
    id: StreamId,
    cause: Displacement,
    by: Option<Member>,
  ) -> Deferred<u64, u64, Probe> {
    let step = self.streams.interrupt(id, cause, by);
    self.streams.audit();
    step
  }

  /// A release of those of `scopes` that the table knows.
  fn release(&mut self, scopes: &[u64]) -> (usize, Deferred<u64, u64, Probe>) {
    let covered = self
      .streams
      .scopes()
      .covered(|scope| scopes.contains(scope));
    let answer = self.streams.release(&covered);
    self.streams.audit();
    answer
  }

  fn assign(&mut self, id: StreamId, member: Member) -> bool {
    let assigned = self.streams.assign(id, member);
    self.streams.audit();
    assigned
  }

  fn ended(&mut self, id: StreamId, by: Member) -> Deferred<u64, u64, Probe> {
    let step = self.streams.ended(id, by);
    self.streams.audit();
    step
  }

  fn left(
    &mut self,
    member: Member,
    hold: Option<Hold>,
    outcome: &Unanswered<Infallible>,
  ) -> (Reassignment, Deferred<u64, u64, Probe>) {
    let answer = self.streams.left(member, hold, outcome);
    self.streams.audit();
    answer
  }

  fn passed_over(
    &mut self,
    member: Member,
    hold: Option<Hold>,
  ) -> (Reassignment, Deferred<u64, u64, Probe>) {
    let answer = self.streams.passed_over(member, hold);
    self.streams.audit();
    answer
  }

  fn closing(&mut self, outcome: Unanswered<Infallible>) -> Vec<Probe> {
    let queues = self.streams.closing(outcome);
    self.streams.audit();
    queues
  }

  /// How many open streams are the member's at the place `index`.
  fn open_streams_of(&self, index: u32) -> Option<usize> {
    self.streams.open_streams_of(MemberIndex::new(index))
  }

  fn swept(&mut self, outcome: Unanswered<Infallible>) -> Deferred<u64, u64, Probe> {
    let step = self.streams.swept(outcome);
    self.streams.audit();
    step
  }

  /// The probe that the opener made for `id`.
  fn probe(&self, id: StreamId) -> &Probe {
    self
      .probes
      .get(&id)
      .unwrap_or_else(|| panic!("no stream was opened as {id:?}"))
  }
}

/// `key`'s hash, as `streams`' driver makes it before a door.
fn hash_of<Key, Scope>(streams: &Streams<Key, Scope, Probe>, key: &Key) -> u64
where
  Key: Hash + Eq + Clone,
  Scope: Ord + Clone,
{
  streams.hasher().hash_one(key)
}

/// Asserts that a step leaves its driver no action, and lets it go.
fn quiet<Key, Scope>(step: Deferred<Key, Scope, Probe>) {
  assert!(step.actions.is_empty(), "{:?}", step.actions);
}

fn opened(id: StreamId) -> Lookup<Probe> {
  Lookup::Opened {
    id,
    queue: Probe::of(id),
  }
}

fn existing(id: StreamId) -> Lookup<Probe> {
  Lookup::Existing {
    id,
    queue: Probe::of(id),
  }
}

fn refused(displacement: Displacement) -> Lookup<Probe> {
  Lookup::Refused(Unanswered::Displaced(displacement))
}

fn close(id: StreamId, displacement: Displacement, state: Dropper) -> Action<Probe> {
  closed(id, Unanswered::Displaced(displacement), state)
}

fn closed(id: StreamId, outcome: Unanswered<Infallible>, state: Dropper) -> Action<Probe> {
  Action::Close {
    queue: Probe::of(id),
    outcome,
    state,
  }
}

fn list(id: StreamId) -> Action<Probe> {
  Action::List(Probe::of(id))
}

/// What a lost member's reclaim settles with.
fn lost() -> Unanswered<Infallible> {
  Unanswered::Displaced(Lost(loss()))
}

fn promote(id: StreamId) -> Action<Probe> {
  Action::Promote(Probe::of(id))
}

fn list_ended(id: StreamId) -> Action<Probe> {
  Action::ListEnded(Probe::of(id))
}

/// A key, or a scope, that counts its drops: a number, and a count that the drop of each clone of
/// it raises.
#[derive(Debug, Clone)]
struct Tracked {
  number: u64,
  drops: Rc<Cell<usize>>,
}

impl PartialEq for Tracked {
  fn eq(&self, other: &Self) -> bool {
    self.number == other.number
  }
}

impl Eq for Tracked {}

impl PartialOrd for Tracked {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl Ord for Tracked {
  fn cmp(&self, other: &Self) -> Ordering {
    self.number.cmp(&other.number)
  }
}

impl Hash for Tracked {
  fn hash<H: Hasher>(&self, state: &mut H) {
    self.number.hash(state);
  }
}

impl Drop for Tracked {
  fn drop(&mut self) {
    self.drops.set(self.drops.get() + 1);
  }
}

/// A key that counts the calls of its `Hash`: a number, and a count that each call raises.
#[derive(Debug, Clone)]
struct Hashed {
  number: u64,
  hashes: Rc<Cell<usize>>,
}

impl PartialEq for Hashed {
  fn eq(&self, other: &Self) -> bool {
    self.number == other.number
  }
}

impl Eq for Hashed {}

impl Hash for Hashed {
  fn hash<H: Hasher>(&self, state: &mut H) {
    self.hashes.set(self.hashes.get() + 1);
    self.number.hash(state);
  }
}

/// What a law counts of its `Brittle` values: their drops, and those that ran while the thread was
/// unwinding.
#[derive(Default)]
struct Drops {
  dropped: Cell<usize>,
  unwinding: Cell<usize>,
}

/// A key, a scope, or a value that a predicate owns, whose drop panics, but never in a drop that an
/// unwind runs: a number, and the counts of its drops. It is compared, ordered and hashed by its
/// number, as a key and a scope are; a clone shares its counts.
#[derive(Clone)]
struct Brittle {
  number: u64,
  drops: Rc<Drops>,
}

impl Drop for Brittle {
  fn drop(&mut self) {
    self.drops.dropped.set(self.drops.dropped.get() + 1);
    if std::thread::panicking() {
      self.drops.unwinding.set(self.drops.unwinding.get() + 1);
    } else {
      panic!("a value whose drop panics");
    }
  }
}

impl PartialEq for Brittle {
  fn eq(&self, other: &Self) -> bool {
    self.number == other.number
  }
}

impl Eq for Brittle {}

impl PartialOrd for Brittle {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl Ord for Brittle {
  fn cmp(&self, other: &Self) -> Ordering {
    self.number.cmp(&other.number)
  }
}

impl Hash for Brittle {
  fn hash<H: Hasher>(&self, state: &mut H) {
    self.number.hash(state);
  }
}

/// A key, or a scope, whose comparison panics where either side is the number that a switch names:
/// it is disarmed while the switch names none. Its `Hash` writes nothing, so all keys have one
/// hash, and a search compares its key with each line until it finds it.
#[derive(Clone)]
struct Fussy {
  number: u64,
  against: Rc<Cell<Option<u64>>>,
}

impl Fussy {
  /// Both sides' numbers, where the switch names neither.
  fn sides(&self, other: &Self) -> (u64, u64) {
    let against = self.against.get();
    assert!(
      against != Some(self.number) && against != Some(other.number),
      "a comparison that panics"
    );
    (self.number, other.number)
  }
}

impl PartialEq for Fussy {
  fn eq(&self, other: &Self) -> bool {
    let (own, others) = self.sides(other);
    own == others
  }
}

impl Eq for Fussy {}

impl PartialOrd for Fussy {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl Ord for Fussy {
  fn cmp(&self, other: &Self) -> Ordering {
    let (own, others) = self.sides(other);
    own.cmp(&others)
  }
}

impl Hash for Fussy {
  fn hash<H: Hasher>(&self, _: &mut H) {}
}

/// A table of `Fussy` keys and scopes, and the switch of each. Its doors answer as text, for a law
/// to compare with its twin's.
struct Armed {
  streams: Streams<Fussy, Fussy, Probe>,
  keys: Rc<Cell<Option<u64>>>,
  scopes: Rc<Cell<Option<u64>>>,
}

impl Armed {
  /// K's stream under B2, worked by m0, on a line that has seen B1 too; Q's stream of no scope; and
  /// R's stream under B2. The table remembers the release of `GONE`, which no line has seen since.
  /// Both switches are disarmed.
  fn new() -> Self {
    let mut table = Self {
      streams: Streams::new(MobilityKind::Movable, width(2), None).remembering(4),
      keys: Rc::new(Cell::new(None)),
      scopes: Rc::new(Cell::new(None)),
    };
    table.streams.enlisted(M0);
    let gone = ReleasedScopes {
      most: 4,
      held: vec![(table.scope(GONE), 0)],
    };
    table.streams.released = gone;
    for (key, scope) in [(K, Some(B2)), (K, Some(B1)), (Q, None), (R, Some(B2))] {
      table.lookup(key, scope, false);
    }
    assert!(table.streams.assign(S0, M0));
    table
  }

  fn key(&self, number: u64) -> Fussy {
    Fussy {
      number,
      against: Rc::clone(&self.keys),
    }
  }

  fn scope(&self, number: u64) -> Fussy {
    Fussy {
      number,
      against: Rc::clone(&self.scopes),
    }
  }

  fn lookup(&mut self, key: u64, scope: Option<u64>, ends: bool) -> String {
    let (key, scope) = (self.key(key), scope.map(|scope| self.scope(scope)));
    let hash = hash_of(&self.streams, &key);
    let mut open = |opening: Opening| Some(Probe::new(opening));
    let (lookup, step) = self
      .streams
      .lookup(&key, hash, scope.as_ref(), ends, None, &mut open);
    as_text(lookup, step)
  }

  fn give_up(&mut self, key: u64, scope: Option<u64>) -> String {
    let (key, scope) = (self.key(key), scope.map(|scope| self.scope(scope)));
    let hash = hash_of(&self.streams, &key);
    let (found, step) = self.streams.give_up(&key, hash, scope.as_ref());
    as_text(found, step)
  }

  /// A release of B2, whose comparisons panic against `against` from the door on: what a release
  /// asks of `scopes` is asked before.
  fn release(&mut self, against: Option<u64>) -> String {
    let covered = self.streams.scopes().covered(|scope| scope.number == B2);
    self.scopes.set(against);
    let (ended, step) = self.streams.release(&covered);
    as_text(ended, step)
  }

  fn known(&self) -> String {
    let scopes = self.streams.scopes();
    let numbers: Vec<u64> = scopes.as_slice().iter().map(|scope| scope.number).collect();
    format!("{numbers:?}")
  }

  /// What each of a series of later doors answers.
  fn later(&mut self) -> Vec<String> {
    let mut answers = Vec::new();
    for (key, scope, ends) in [
      (K, Some(B2), false),
      (K, Some(B1), false),
      (V, None, false),
      (Q, None, true),
      (K, Some(B3), false),
    ] {
      answers.push(self.lookup(key, scope, ends));
      self.streams.audit();
    }
    answers.push(self.give_up(V, None));
    self.streams.audit();
    answers.push(self.known());
    answers.push(self.release(None));
    self.streams.audit();
    answers.push(self.known());
    answers.push(self.lookup(R, None, false));
    answers.push(as_text(
      "a sweep",
      self.streams.swept(Unanswered::Stopped(Stopping::Aborting)),
    ));
    answers
  }
}

/// A door's answer, its actions, and how much it removed, as text.
fn as_text<T: fmt::Debug>(answer: T, step: Deferred<Fussy, Fussy, Probe>) -> String {
  let removed = (
    step.removed.keys(),
    step.removed.scopes(),
    step.removed.queues(),
  );
  format!("{answer:?}, {:?}, {removed:?}", step.actions)
}

/// The `Brittle` value `number`, which `drops` counts.
fn brittle(number: u64, drops: &Rc<Drops>) -> Brittle {
  Brittle {
    number,
    drops: Rc::clone(drops),
  }
}

/// Drops `holder` whole, under a catch, and asserts that no panic left its drop, and that each of
/// the `values` it held, which `drops` counts, was dropped once, and none while the thread was
/// unwinding.
fn dropped_whole<T>(holder: T, drops: &Drops, values: usize) {
  let dropped = catch_unwind(AssertUnwindSafe(move || drop(holder)));
  assert!(dropped.is_ok(), "a panic left the holder's drop");
  assert_eq!(drops.dropped.get(), values);
  assert_eq!(drops.unwinding.get(), 0);
}

#[test]
fn k1_a_key_with_no_line_opens_its_first_stream() {
  let mut table = Table::new();
  assert_eq!(table.look(K, None, false), opened(S0));
  let opening = table.probe(S0).opening();
  assert!(!opening.waits);
  assert_eq!(opening.member, None);
  assert_eq!(table.probe(S0).calls(), [Call::Admit]);
  assert_eq!(table.probe(S0).pending(), 1);
  assert_eq!(table.streams.open_streams(), 1);
  assert_eq!(table.streams.tracked_keys(), 1);
  assert_eq!(table.streams.member(S0), None);
}

#[test]
fn k8_an_opening_for_an_ending_item_admits_it_and_then_seals_the_stream_last() {
  let mut table = Table::new();
  assert_eq!(table.look(K, None, true), opened(S0));
  assert_eq!(
    table.probe(S0).calls(),
    [Call::Admit, Call::Seal(Some(Seal::Last))]
  );
  assert_eq!(table.probe(S0).pending(), 1);
}

#[test]
fn k2_the_same_scope_joins_the_newest_stream_and_admits_once() {
  let mut table = Table::new();
  assert_eq!(table.look(K, None, false), opened(S0));
  assert_eq!(table.probe(S0).calls(), [Call::Admit]);
  assert_eq!(table.look(K, None, false), existing(S0));
  assert_eq!(table.probe(S0).calls(), [Call::Admit]);
  assert_eq!(table.look(K, None, true), existing(S0));
  assert_eq!(
    table.probe(S0).calls(),
    [Call::Admit, Call::Seal(Some(Seal::Last))]
  );
  assert_eq!(table.probe(S0).pending(), 3);
  assert_eq!(table.streams.open_streams(), 1);
}

#[test]
fn k2_a_stream_that_waits_in_its_line_takes_the_items_of_its_scope() {
  let mut table = Table::new();
  assert_eq!(table.look(K, None, true), opened(S0));
  assert_eq!(table.look(K, None, false), opened(S1));
  assert_eq!(table.look(K, None, false), existing(S1));
  assert_eq!(table.probe(S1).pending(), 2);
  assert_eq!(table.probe(S0).pending(), 1);
}

#[test]
fn k5_the_same_scope_behind_a_sealed_stream_opens_the_next_one_which_waits() {
  let mut table = Table::new();
  assert_eq!(table.look(K, None, true), opened(S0));
  assert!(!table.probe(S0).opening().waits);
  assert_eq!(table.look(K, None, false), opened(S1));
  assert!(table.probe(S1).opening().waits);
  assert_eq!(table.streams.open_streams(), 2);
  assert_eq!(table.streams.tracked_keys(), 1);
}

#[test]
fn k1_an_address_with_no_scope_is_the_same_as_the_lines_latest() {
  let mut table = Table::new();
  assert_eq!(table.look(K, Some(B1), false), opened(S0));
  assert_eq!(table.look(K, None, false), existing(S0));
  assert_eq!(table.probe(S0).pending(), 2);
}

#[test]
fn k3_a_scope_after_no_scope_is_later() {
  let mut table = Table::new();
  assert_eq!(table.look(K, None, false), opened(S0));
  table.commit(S0);
  assert!(table.assign(S0, M0));
  let (lookup, step) = table.lookup(K, Some(B1), false, None);
  assert_eq!(lookup, opened(S1));
  assert!(table.probe(S1).opening().waits);
  assert_eq!(step.actions, [close(S0, Superseded, Anyone)]);
}

#[test]
fn k3_a_later_scope_closes_the_newest_stream_with_no_seal() {
  let mut table = Table::new();
  assert_eq!(table.look(K, Some(B1), false), opened(S0));
  table.probe(S0).calls();
  let (lookup, step) = table.lookup(K, Some(B2), false, None);
  assert_eq!(lookup, opened(S1));
  // No member has had it, so nobody drops a state of it, and it leaves its line at once.
  assert_eq!(step.actions, [close(S0, Superseded, Nobody)]);
  assert!(!table.probe(S1).opening().waits);
  // The latest scope before it is handed back, and so is the scope of the stream that left.
  assert_eq!(step.removed.scopes(), 2);
  assert_eq!(table.probe(S0).calls(), [Call::Close]);
}

#[test]
fn a_later_scope_interrupts_the_newest_stream() {
  let mut table = Table::new();
  // B1's stream is worked by m0, with one item queued behind the one in its hands.
  assert_eq!(table.look(K, Some(B1), false), opened(S0));
  table.commit(S0);
  assert!(table.assign(S0, M0));
  table.probe(S0).set_out(true);
  assert_eq!(table.look(K, Some(B1), false), existing(S0));
  let (lookup, step) = table.lookup(K, Some(B2), false, None);
  assert_eq!(lookup, opened(S1));
  assert_eq!(step.actions, [close(S0, Superseded, Anyone)]);
  assert!(table.probe(S0).is_closed());
  // B2's stream waits until the state of B1's is dropped, and B1's leaves no tombstone.
  assert!(table.probe(S1).opening().waits);
  assert_eq!(table.streams.tombstones(), 0);
  assert_eq!(table.ended(S0, M0).actions, [promote(S1)]);
  assert_eq!(table.look(K, Some(B1), false), refused(Superseded));
}

#[test]
fn a_later_scope_leaves_a_stream_whose_last_item_is_on_its_way() {
  let mut table = Table::new();
  assert_eq!(table.look(K, Some(B1), true), opened(S0));
  table.probe(S0).calls();
  assert_eq!(table.look(K, Some(B2), false), opened(S1));
  assert!(table.probe(S1).opening().waits);
  assert!(table.probe(S0).calls().is_empty());
  assert_eq!(table.probe(S0).told_seal(), Some(Seal::Last));
}

#[test]
fn a_later_scope_interrupts_a_stream_that_cannot_end_whole() {
  let mut table = closing_with_one_pending();
  table.commit(S0);
  // B2's stream leaves, so S0 is its key's newest again.
  assert_eq!(table.dropped(S1, false).actions, [close(S1, Ended, Nobody)]);
  let (lookup, step) = table.lookup(K, Some(B3), false, None);
  assert_eq!(lookup, opened(S2));
  assert_eq!(step.actions, [close(S0, Superseded, Anyone)]);
  assert!(table.probe(S2).opening().waits);
  assert_eq!(table.ended(S0, M1).actions, [promote(S2)]);
}

#[test]
fn k3_a_later_scope_takes_out_a_tombstone_that_waits_for_nothing() {
  let mut table = Table::new();
  table.unopened = true;
  assert_eq!(table.look(K, Some(B1), false), refused(Unopened));
  table.unopened = false;
  assert_eq!(table.streams.tombstones(), 1);
  assert_eq!(table.look(K, Some(B2), false), opened(S1));
  assert!(!table.probe(S1).opening().waits);
  assert_eq!(table.streams.tombstones(), 0);
}

#[test]
fn k3_a_later_scope_on_a_line_with_no_entry_opens_its_first_stream() {
  let mut table = Table::new();
  table.unopened = true;
  assert_eq!(table.look(K, Some(B1), true), refused(Unopened));
  table.unopened = false;
  assert_eq!(table.streams.tombstones(), 0);
  // The line is kept: it has seen a scope.
  assert_eq!(table.streams.tracked_keys(), 1);
  assert_eq!(table.look(K, Some(B2), false), opened(S1));
  assert!(!table.probe(S1).opening().waits);
}

#[test]
fn k1_the_same_scope_on_a_line_with_no_entry_opens_its_first_stream() {
  let mut table = Table::new();
  table.unopened = true;
  assert_eq!(table.look(K, Some(B1), true), refused(Unopened));
  table.unopened = false;
  assert_eq!(table.look(K, Some(B1), false), opened(S1));
  assert!(!table.probe(S1).opening().waits);
}

#[test]
fn k1_an_ending_item_with_no_scope_refused_at_its_opening_leaves_no_line() {
  let mut table = Table::new();
  table.unopened = true;
  assert_eq!(table.look(K, None, true), refused(Unopened));
  assert_eq!(table.streams.tombstones(), 0);
  assert_eq!(table.streams.tracked_keys(), 0);
}

#[test]
fn k4_an_earlier_scope_is_refused_as_superseded() {
  let mut table = Table::new();
  assert_eq!(table.look(K, Some(B2), false), opened(S0));
  table.probe(S0).calls();
  assert_eq!(table.look(K, Some(B1), false), refused(Superseded));
  assert!(table.probe(S0).calls().is_empty());
  assert_eq!(table.probe(S0).pending(), 1);
  assert_eq!(table.streams.open_streams(), 1);
}

#[test]
fn k8_a_placers_answer_is_taken_for_a_member_that_stands() {
  let mut table = Table::new();
  assert_eq!(table.placed(K, 0), opened(S0));
  assert_eq!(table.probe(S0).opening().member, Some(M0));
  assert_eq!(table.probe(S0).told_member(), Some(M0));
  assert_eq!(table.streams.member(S0), Some(M0));
  assert_eq!(table.placed(Q, 1), opened(S1));
  assert_eq!(table.probe(S1).opening().member, Some(M1));
}

#[test]
fn k8_a_placers_answer_where_nobody_stands_is_no_answer() {
  let mut table = Table::with(MobilityKind::Movable, None, &[M0]);
  assert_eq!(table.placed(K, 1), opened(S0));
  assert_eq!(table.probe(S0).opening().member, None);
  assert_eq!(table.streams.member(S0), None);
  // An index past the width.
  assert_eq!(table.placed(Q, 2), opened(S1));
  assert_eq!(table.probe(S1).opening().member, None);
}

#[test]
fn k8_max_streams_lowered_beneath_the_streams_open_closes_none_and_refuses_the_next() {
  let mut table = Table::new();
  assert_eq!(table.look(K, None, false), opened(S0));
  assert_eq!(table.look(Q, None, false), opened(S1));
  table.streams.set_max_streams(NonZeroUsize::new(1));
  assert_eq!(table.streams.open_streams(), 2);
  assert_eq!(table.look(R, None, false), refused(Capped));
  assert_eq!(table.opener, 2);
  assert_eq!(table.streams.open_streams(), 2);
  assert_eq!(table.streams.tombstones(), 1);
}

#[test]
fn enlisted_drops_a_generation_where_another_stands_and_a_place_past_the_width() {
  let mut table = Table::with(MobilityKind::Movable, None, &[]);
  table.streams.enlisted(member(0, 1));
  table.streams.enlisted(member(0, 2));
  table.streams.enlisted(member(2, 0));
  table.streams.audit();
  assert_eq!(table.placed(K, 0), opened(S0));
  assert_eq!(table.probe(S0).opening().member, Some(member(0, 1)));
  assert_eq!(table.placed(Q, 2), opened(S1));
  assert_eq!(table.probe(S1).opening().member, None);
}

#[test]
fn p17_a_stream_whose_queue_cannot_be_made_is_refused_until_its_own_end() {
  let mut table = Table::new();
  table.unopened = true;
  assert_eq!(table.look(K, None, false), refused(Unopened));
  table.unopened = false;
  assert_eq!(table.streams.tombstones(), 1);
  assert_eq!(table.streams.open_streams(), 0);
  assert_eq!(table.look(K, None, false), refused(Unopened));
  assert_eq!(table.opener, 1);
  assert_eq!(table.look(K, None, true), refused(Unopened));
  assert_eq!(table.streams.tombstones(), 0);
  assert_eq!(table.look(K, None, false), opened(S1));
}

#[test]
fn p23_an_earlier_scopes_late_item_is_superseded() {
  let mut table = Table::new();
  assert_eq!(table.look(K, Some(B1), true), opened(S0));
  assert_eq!(table.look(K, Some(B2), false), opened(S1));
  assert_eq!(table.look(K, Some(B1), false), refused(Superseded));
  assert_eq!(table.probe(S0).pending(), 1);
  assert_eq!(table.probe(S1).pending(), 1);
}

#[test]
fn k9_and_k11_change_nothing_for_an_id_the_table_does_not_hold() {
  let mut table = Table::new();
  assert_eq!(table.look(K, None, false), opened(S0));
  let step = table.streams.dropped(S1, true);
  assert!(step.removed.is_empty());
  quiet(step);
  let step = table.streams.settled(S1, true, Some(M0));
  assert!(step.removed.is_empty());
  quiet(step);
  table.streams.audit();
  assert_eq!(table.streams.open_streams(), 1);
  assert_eq!(table.probe(S0).calls(), [Call::Admit]);
}

#[test]
fn k9_and_k11_change_nothing_for_an_entry_that_is_no_stream() {
  let mut table = Table::new();
  table.unopened = true;
  assert_eq!(table.look(K, None, false), refused(Unopened));
  let step = table.streams.dropped(S0, true);
  assert!(step.removed.is_empty());
  quiet(step);
  let step = table.streams.settled(S0, true, Some(M0));
  assert!(step.removed.is_empty());
  quiet(step);
  table.streams.audit();
  assert_eq!(table.streams.tombstones(), 1);
  assert_eq!(table.streams.tracked_keys(), 1);
}

#[test]
fn k9_a_dropped_reserve_that_would_not_have_ended_its_stream_moves_no_seal() {
  let mut table = Table::new();
  assert_eq!(table.look(K, None, false), opened(S0));
  table.commit(S0);
  assert_eq!(table.look(K, None, true), existing(S0));
  quiet(table.dropped(S0, false));
  assert_eq!(table.probe(S0).told_seal(), Some(Seal::Last));
  assert_eq!(table.look(K, None, false), opened(S1));
}

#[test]
fn a_give_up_interrupts_and_its_tombstone_stays() {
  let mut table = Table::new();
  assert_eq!(table.look(K, None, false), opened(S0));
  table.commit(S0);
  assert!(table.assign(S0, M0));
  assert_eq!(table.look(K, None, false), existing(S0));
  let (found, step) = table.give_up(K, None);
  assert!(found);
  assert_eq!(step.actions, [close(S0, GivenUp, Anyone)]);
  assert_eq!(table.streams.tombstones(), 1);
  // A later item of the stream is refused so, and a second give-up finds no stream.
  assert_eq!(table.look(K, None, false), refused(GivenUp));
  let (found, step) = table.give_up(K, None);
  assert!(!found);
  assert!(step.removed.is_empty());
  quiet(step);
  assert_eq!(table.streams.tombstones(), 1);
  // Its state's drop leaves the tombstone, and its own ending item takes the tombstone out.
  quiet(table.ended(S0, M1));
  assert_eq!(table.look(K, None, false), refused(GivenUp));
  assert_eq!(table.look(K, None, true), refused(GivenUp));
  assert_eq!(table.streams.tombstones(), 0);
  assert_eq!(table.streams.tracked_keys(), 0);
}

#[test]
fn a_give_up_reads_the_newest_entrys_own_scope() {
  let mut table = Table::new();
  assert_eq!(table.look(K, Some(B1), true), opened(S0));
  assert_eq!(table.look(K, Some(B2), false), opened(S1));
  // Neither a scope of no stream, nor the scope of a stream that is not the newest.
  for scope in [B3, B1] {
    let (found, step) = table.give_up(K, Some(scope));
    assert!(!found, "{scope}");
    assert!(step.removed.is_empty());
    quiet(step);
  }
  assert!(!table.probe(S0).is_closed());
  assert!(!table.probe(S1).is_closed());
  let (found, step) = table.give_up(K, Some(B2));
  assert!(found);
  assert_eq!(step.actions, [close(S1, GivenUp, Nobody)]);
}

#[test]
fn a_give_up_with_no_scope_takes_the_keys_newest_stream() {
  let mut table = Table::new();
  assert_eq!(table.look(K, Some(B1), true), opened(S0));
  assert_eq!(table.look(K, Some(B2), false), opened(S1));
  assert!(table.probe(S1).opening().waits);
  let (found, step) = table.give_up(K, None);
  assert!(found);
  assert_eq!(step.actions, [close(S1, GivenUp, Nobody)]);
  assert!(!table.probe(S0).is_closed());
  assert_eq!(table.look(K, Some(B2), false), refused(GivenUp));
}

#[test]
fn a_give_up_interrupts_a_stream_that_is_sealed() {
  let mut table = Table::new();
  assert_eq!(table.look(K, None, false), opened(S0));
  table.commit(S0);
  assert!(table.assign(S0, M0));
  assert_eq!(table.look(K, None, true), existing(S0));
  assert_eq!(table.probe(S0).told_seal(), Some(Seal::Last));
  assert_eq!(table.probe(S0).pending(), 2);
  let (found, step) = table.give_up(K, None);
  assert!(found);
  assert_eq!(step.actions, [close(S0, GivenUp, Anyone)]);
  // No later item of it can come, so none is refused for it: the next one opens a stream.
  assert_eq!(table.streams.tombstones(), 0);
  assert_eq!(table.look(K, None, false), opened(S1));
  assert!(table.probe(S1).opening().waits);
}

#[test]
fn a_give_up_changes_nothing_where_the_newest_entry_is_no_stream() {
  let mut table = Table::new();
  let unfound = |table: &mut Table, key| {
    let (found, step) = table.give_up(key, None);
    assert!(!found);
    assert!(step.removed.is_empty());
    quiet(step);
  };
  // A key with no line.
  unfound(&mut table, K);
  // An ended entry, which waits for its state's drop.
  assert_eq!(table.look(K, None, true), opened(S0));
  table.commit(S0);
  assert!(table.assign(S0, M0));
  assert_eq!(
    table.settled(S0, true, None).actions,
    [close(S0, Ended, Anyone)]
  );
  unfound(&mut table, K);
  assert_eq!(table.streams.entries[&S0].awaits(), Some(Awaits::Anyone));
  // A tombstone, which keeps its own cause.
  table.unopened = true;
  assert_eq!(table.look(Q, None, false), refused(Unopened));
  unfound(&mut table, Q);
  assert_eq!(table.look(Q, None, false), refused(Unopened));
  assert_eq!(table.streams.tombstones(), 1);
}

/// A table of one line, K's. Its first stream, S0, is B1's: m0 took it, one reserve of it is
/// pending, and its ending reserve is dropped once B2's stream, S1, waits behind it. So S0 is
/// sealed `Closing`, and waits for its reserve.
fn closing_with_one_pending() -> Table {
  let mut table = Table::new();
  assert_eq!(table.look(K, Some(B1), false), opened(S0));
  assert!(table.assign(S0, M0));
  assert_eq!(table.look(K, Some(B1), true), existing(S0));
  assert_eq!(table.look(K, Some(B2), false), opened(S1));
  quiet(table.dropped(S0, true));
  assert_eq!(table.probe(S0).told_seal(), Some(Seal::Closing));
  assert_eq!(table.probe(S0).pending(), 1);
  table
}

#[test]
fn k14_nobody_drops_the_state_of_a_stream_that_no_member_has_had() {
  let mut table = Table::new();
  assert_eq!(table.look(K, None, true), opened(S0));
  table.commit(S0);
  assert_eq!(
    table.settled(S0, true, None).actions,
    [close(S0, Ended, Nobody)]
  );
  assert!(table.probe(S0).is_closed());
  assert_eq!(table.streams.open_streams(), 0);
  assert_eq!(table.streams.tracked_keys(), 0);
}

#[test]
fn k14_nobody_drops_the_state_of_a_stream_that_never_started() {
  let mut table = closing_with_one_pending();
  assert_eq!(
    table.dropped(S0, false).actions,
    [close(S0, Ended, Nobody), promote(S1)]
  );
  assert_eq!(table.streams.open_streams(), 1);
}

#[test]
fn k14_a_stream_that_waits_in_its_line_and_ends_leaves_from_the_middle() {
  let mut table = Table::new();
  assert_eq!(table.look(K, None, true), opened(S0));
  let (lookup, step) = table.lookup(K, None, false, Some(0));
  quiet(step);
  assert_eq!(lookup, opened(S1));
  assert!(table.probe(S1).opening().waits);
  assert_eq!(table.probe(S1).opening().member, Some(M0));
  table.commit(S1);
  // It waits, and so was never open: nobody drops a state of it, and nothing is promoted.
  assert_eq!(
    table.settled(S1, true, Some(M0)).actions,
    [close(S1, Ended, Nobody)]
  );
  assert_eq!(table.streams.open_streams(), 1);
  assert_eq!(table.streams.tracked_keys(), 1);
}

#[test]
fn k14_a_pinned_streams_own_member_drops_its_state() {
  let mut table = Table::with(MobilityKind::Pinned, None, &[M0, M1]);
  assert_eq!(table.look(K, None, true), opened(S0));
  table.commit(S0);
  assert!(table.assign(S0, M0));
  assert_eq!(
    table.settled(S0, true, None).actions,
    [close(S0, Ended, Dropper::Member(M0))]
  );
  assert_eq!(table.probe(S0).told_member(), Some(M0));
  assert_eq!(table.streams.member(S0), Some(M0));
  assert_eq!(table.look(K, None, false), opened(S1));
  assert!(table.probe(S1).opening().waits);
  quiet(table.ended(S0, M1));
  assert_eq!(table.ended(S0, M0).actions, [promote(S1)]);
}

#[test]
fn k3_a_later_scope_ends_a_stream_that_holds_nothing() {
  let mut table = Table::new();
  assert_eq!(table.look(K, Some(B1), false), opened(S0));
  table.commit(S0);
  assert!(table.assign(S0, M0));
  table.settle(S0);
  let (lookup, step) = table.lookup(K, Some(B2), false, None);
  assert_eq!(lookup, opened(S1));
  assert_eq!(step.actions, [close(S0, Superseded, Anyone)]);
  assert!(table.probe(S1).opening().waits);
  assert_eq!(table.ended(S0, M1).actions, [promote(S1)]);
}

#[test]
fn k3_a_later_scope_leaves_an_ended_entry_as_it_is() {
  let mut table = Table::new();
  assert_eq!(table.look(K, Some(B1), true), opened(S0));
  table.commit(S0);
  assert!(table.assign(S0, M0));
  assert_eq!(
    table.settled(S0, true, None).actions,
    [close(S0, Ended, Anyone)]
  );
  table.probe(S0).calls();
  assert_eq!(table.look(K, Some(B2), false), opened(S1));
  assert!(table.probe(S1).opening().waits);
  assert!(table.probe(S0).calls().is_empty());
  assert_eq!(table.ended(S0, M0).actions, [promote(S1)]);
}

#[test]
fn assign_refuses_an_entry_that_is_no_stream() {
  let mut table = Table::new();
  table.unopened = true;
  assert_eq!(table.look(K, None, false), refused(Unopened));
  assert!(!table.assign(S0, M0));
  assert_eq!(table.streams.member(S0), None);
}

#[test]
fn assign_refuses_a_stream_that_waits_in_its_line() {
  let mut table = Table::new();
  assert_eq!(table.look(K, None, true), opened(S0));
  assert_eq!(table.look(K, None, false), opened(S1));
  assert!(!table.assign(S1, M0));
  assert_eq!(table.streams.member(S1), None);
  assert_eq!(table.probe(S1).calls(), [Call::Admit]);
}

#[test]
fn assign_refuses_a_stream_that_has_a_member() {
  let mut table = Table::new();
  assert_eq!(table.look(K, None, false), opened(S0));
  assert!(table.assign(S0, M0));
  assert_eq!(table.probe(S0).told_member(), Some(M0));
  assert!(!table.assign(S0, M1));
  assert_eq!(table.streams.member(S0), Some(M0));
  assert_eq!(table.probe(S0).told_member(), Some(M0));
}

#[test]
fn assign_refuses_a_generation_that_does_not_stand() {
  let mut table = Table::new();
  assert_eq!(table.look(K, None, false), opened(S0));
  assert!(!table.assign(S0, member(0, 1)));
  assert!(!table.assign(S0, member(2, 0)));
  assert_eq!(table.streams.member(S0), None);
  assert!(table.assign(S0, M1));
}

#[test]
fn ended_changes_nothing_for_another_member_or_for_a_stream() {
  let mut table = Table::new();
  assert_eq!(table.look(K, None, false), opened(S0));
  table.commit(S0);
  assert!(table.assign(S0, M0));
  assert_eq!(
    table.settled(S0, true, Some(M0)).actions,
    [close(S0, Ended, Dropper::Member(M0))]
  );
  let step = table.ended(S0, M1);
  assert!(step.removed.is_empty());
  quiet(step);
  assert_eq!(table.look(Q, None, false), opened(S1));
  let step = table.ended(S1, M0);
  assert!(step.removed.is_empty());
  quiet(step);
  assert_eq!(table.streams.tracked_keys(), 2);
  let step = table.ended(S0, M0);
  assert_eq!(step.removed.queues(), 1);
  quiet(step);
  assert_eq!(table.streams.tracked_keys(), 1);
}

#[test]
fn p8_a_keys_next_stream_waits_for_the_earlier_ones_end() {
  let mut table = Table::new();
  assert_eq!(table.look(K, None, false), opened(S0));
  assert!(!table.probe(S0).opening().waits);
  table.commit(S0);
  assert!(table.assign(S0, M0));
  assert_eq!(table.look(K, None, true), existing(S0));
  assert_eq!(table.probe(S0).told_seal(), Some(Seal::Last));
  assert_eq!(table.look(K, None, false), opened(S1));
  assert!(table.probe(S1).opening().waits);
  table.settle(S0);
  assert_eq!(
    table.settled(S0, true, Some(M0)).actions,
    [close(S0, Ended, Dropper::Member(M0))]
  );
  assert_eq!(table.ended(S0, M0).actions, [promote(S1)]);
}

#[test]
fn p8_an_item_sent_after_its_streams_last_is_never_worked() {
  let mut table = Table::new();
  assert_eq!(table.look(K, None, false), opened(S0));
  assert_eq!(table.look(K, None, false), existing(S0));
  assert_eq!(table.look(K, None, true), existing(S0));
  table.commit(S0);
  assert!(table.assign(S0, M0));
  table.settle(S0);
  assert_eq!(
    table.settled(S0, true, Some(M0)).actions,
    [close(S0, Ended, Dropper::Member(M0))]
  );
  assert_eq!(table.probe(S0).pending(), 1);
}

#[test]
fn p14_a_stream_that_never_started_leaves_nothing_behind() {
  let mut table = Table::new();
  assert_eq!(table.look(K, None, false), opened(S0));
  let step = table.dropped(S0, false);
  assert_eq!(step.actions, [close(S0, Ended, Nobody)]);
  assert_eq!(step.removed.keys(), 1);
  assert_eq!(table.streams.open_streams(), 0);
  assert_eq!(table.streams.tracked_keys(), 0);
}

#[test]
fn p15_a_dropped_ending_reserve_behind_a_later_stream_closes_its_own() {
  let mut table = Table::new();
  assert_eq!(table.look(K, None, false), opened(S0));
  table.commit(S0);
  assert!(table.assign(S0, M0));
  assert_eq!(table.look(K, None, true), existing(S0));
  assert_eq!(table.look(K, None, false), opened(S1));
  assert!(table.probe(S1).opening().waits);
  quiet(table.dropped(S0, true));
  assert_eq!(table.probe(S0).told_seal(), Some(Seal::Closing));
  assert_eq!(
    table.settled(S0, false, Some(M0)).actions,
    [close(S0, Ended, Dropper::Member(M0))]
  );
  assert_eq!(table.ended(S0, M0).actions, [promote(S1)]);
}

#[test]
fn p15_a_dropped_ending_reserve_of_the_newest_stream_withdraws_its_seal() {
  let mut table = Table::new();
  assert_eq!(table.look(K, None, false), opened(S0));
  table.commit(S0);
  assert_eq!(table.look(K, None, true), existing(S0));
  table.probe(S0).calls();
  quiet(table.dropped(S0, true));
  assert!(table.probe(S0).calls().contains(&Call::Seal(None)));
  assert_eq!(table.probe(S0).told_seal(), None);
  assert_eq!(table.look(K, None, true), existing(S0));
}

#[test]
fn p15_a_seal_ends_a_stream_that_holds_nothing() {
  let mut table = Table::new();
  assert_eq!(table.look(K, Some(B1), false), opened(S0));
  table.commit(S0);
  assert!(table.assign(S0, M0));
  assert_eq!(table.look(K, Some(B1), true), existing(S0));
  table.settle(S0);
  assert_eq!(table.look(K, Some(B2), false), opened(S1));
  table.probe(S0).calls();
  // Its ending item will not come, and nothing else of it is pending.
  let step = table.dropped(S0, true);
  assert_eq!(step.actions, [close(S0, Ended, Anyone)]);
  let calls = table.probe(S0).calls();
  let sealed = calls
    .iter()
    .position(|call| *call == Call::Seal(Some(Seal::Closing)));
  let read = calls.iter().position(|call| *call == Call::IsDrained);
  assert!(
    matches!((sealed, read), (Some(sealed), Some(read)) if sealed < read),
    "{calls:?}"
  );
  assert_eq!(table.streams.entries[&S0].awaits(), Some(Awaits::Anyone));
}

#[test]
fn p17_a_capped_stream_is_handed_no_item_until_its_own_end() {
  let mut table = Table::with(MobilityKind::Movable, NonZeroUsize::new(1), &[M0, M1]);
  assert_eq!(table.look(K, None, false), opened(S0));
  assert_eq!(table.look(Q, None, false), refused(Capped));
  assert_eq!(table.opener, 1);
  assert_eq!(table.streams.open_streams(), 1);
  assert_eq!(table.streams.tombstones(), 1);
  assert_eq!(table.dropped(S0, false).actions, [close(S0, Ended, Nobody)]);
  assert_eq!(table.streams.open_streams(), 0);
  assert_eq!(table.look(Q, None, false), refused(Capped));
  assert_eq!(table.look(Q, None, true), refused(Capped));
  assert_eq!(table.streams.tombstones(), 0);
  assert_eq!(table.look(Q, None, false), opened(S2));
}

#[test]
fn k8_an_ending_item_refused_at_its_opening_leaves_no_tombstone() {
  let mut table = Table::with(MobilityKind::Movable, NonZeroUsize::new(1), &[M0, M1]);
  assert_eq!(table.look(K, None, false), opened(S0));
  assert_eq!(table.look(Q, None, true), refused(Capped));
  assert_eq!(table.streams.tombstones(), 0);
  assert_eq!(table.streams.tracked_keys(), 1);
  assert_eq!(table.dropped(S0, false).actions, [close(S0, Ended, Nobody)]);
  assert_eq!(table.look(Q, None, true), opened(S1));
}

#[test]
fn p23_a_line_remembers_after_its_last_stream_has_left() {
  let mut table = Table::new();
  assert_eq!(table.look(K, Some(B1), true), opened(S0));
  assert_eq!(table.look(K, Some(B2), false), opened(S1));
  assert_eq!(
    table.dropped(S0, true).actions,
    [close(S0, Ended, Nobody), promote(S1)]
  );
  assert_eq!(table.dropped(S1, false).actions, [close(S1, Ended, Nobody)]);
  assert_eq!(table.streams.open_streams(), 0);
  assert_eq!(table.streams.tracked_keys(), 1);
  assert_eq!(table.look(K, Some(B1), false), refused(Superseded));
}

#[test]
fn p27_an_ended_stream_at_rest_is_dropped_by_whoever_is_free() {
  let mut table = Table::new();
  assert_eq!(table.look(K, None, true), opened(S0));
  table.commit(S0);
  assert!(table.assign(S0, M0));
  assert_eq!(
    table.settled(S0, true, None).actions,
    [close(S0, Ended, Anyone)]
  );
  assert_eq!(table.probe(S0).told_member(), None);
  assert_eq!(table.look(K, None, false), opened(S1));
  assert!(table.probe(S1).opening().waits);
  assert_eq!(table.ended(S0, M1).actions, [promote(S1)]);
}

#[test]
fn k19_a_row_hands_back_what_it_lets_go() {
  let drops = Rc::new(Cell::new(0));
  let tracked = |number| Tracked {
    number,
    drops: Rc::clone(&drops),
  };
  let (k, q, b1, b2) = (tracked(1), tracked(2), tracked(1), tracked(2));
  let mut streams: Streams<Tracked, Tracked, Probe> =
    Streams::new(MobilityKind::Movable, width(2), None);

  // A line that leaves hands back its key, and drops it only with the step.
  let (lookup, step) = streams.lookup(
    &k,
    hash_of(&streams, &k),
    None,
    false,
    None,
    &mut |opening: Opening| Some(Probe::new(opening)),
  );
  streams.audit();
  quiet(step);
  let Lookup::Opened { id, queue } = lookup else {
    panic!("the key's first item opens its stream");
  };
  queue.lower();
  let before = drops.get();
  let step = streams.dropped(id, false);
  streams.audit();
  assert_eq!(drops.get(), before);
  assert_eq!(step.removed.keys(), 1);
  drop(step);
  assert_eq!(drops.get(), before + 1);

  // So does a line's latest scope, where a later one replaces it.
  let (lookup, step) = streams.lookup(
    &q,
    hash_of(&streams, &q),
    Some(&b1),
    true,
    None,
    &mut |opening: Opening| Some(Probe::new(opening)),
  );
  streams.audit();
  quiet(step);
  assert!(matches!(lookup, Lookup::Opened { .. }));
  let before = drops.get();
  let (lookup, step) = streams.lookup(
    &q,
    hash_of(&streams, &q),
    Some(&b2),
    false,
    None,
    &mut |opening: Opening| Some(Probe::new(opening)),
  );
  streams.audit();
  assert!(matches!(lookup, Lookup::Opened { .. }));
  assert_eq!(drops.get(), before);
  assert_eq!(step.removed.scopes(), 1);
  quiet(step);
  assert_eq!(drops.get(), before + 1);
}

#[test]
fn k15_a_sealed_stream_with_no_state_ends_with_nobody_to_drop_one() {
  let mut table = Table::new();
  assert_eq!(table.look(K, None, true), opened(S0));
  assert_eq!(
    table.interrupt(S0, Withdrawn, None).actions,
    [close(S0, Withdrawn, Nobody)]
  );
  assert!(table.probe(S0).is_closed());
  assert_eq!(table.streams.open_streams(), 0);
  assert_eq!(table.streams.tombstones(), 0);
  assert_eq!(table.streams.tracked_keys(), 0);
}

#[test]
fn k15_a_sealed_stream_ends_and_waits_for_the_member_in_whose_turn_it_was() {
  let mut table = Table::new();
  assert_eq!(table.look(K, None, false), opened(S0));
  table.commit(S0);
  assert!(table.assign(S0, M0));
  assert_eq!(table.look(K, None, true), existing(S0));
  assert_eq!(
    table.interrupt(S0, Withdrawn, Some(M0)).actions,
    [close(S0, Withdrawn, Dropper::Member(M0))]
  );
  assert_eq!(table.streams.tombstones(), 0);
  assert_eq!(table.streams.member(S0), Some(M0));
  quiet(table.ended(S0, M1));
  quiet(table.ended(S0, M0));
  assert_eq!(table.streams.tracked_keys(), 0);
}

#[test]
fn k15_a_sealed_pinned_stream_ends_and_waits_for_its_own_member() {
  let mut table = Table::with(MobilityKind::Pinned, None, &[M0, M1]);
  assert_eq!(table.look(K, None, false), opened(S0));
  table.commit(S0);
  assert!(table.assign(S0, M0));
  assert_eq!(table.look(K, None, true), existing(S0));
  assert_eq!(
    table.interrupt(S0, Withdrawn, None).actions,
    [close(S0, Withdrawn, Dropper::Member(M0))]
  );
  assert_eq!(table.streams.member(S0), Some(M0));
  quiet(table.ended(S0, M0));
  assert_eq!(table.streams.tracked_keys(), 0);
}

#[test]
fn k15_a_sealed_stream_at_rest_ends_and_waits_for_whoever_is_free() {
  let mut table = Table::new();
  assert_eq!(table.look(K, None, false), opened(S0));
  table.commit(S0);
  assert!(table.assign(S0, M0));
  assert_eq!(table.look(K, None, true), existing(S0));
  assert_eq!(
    table.interrupt(S0, Withdrawn, None).actions,
    [close(S0, Withdrawn, Anyone)]
  );
  assert_eq!(table.probe(S0).told_member(), None);
  assert_eq!(table.streams.member(S0), None);
  quiet(table.ended(S0, M1));
  assert_eq!(table.streams.tracked_keys(), 0);
}

#[test]
fn k15_an_unsealed_stream_with_no_state_becomes_a_tombstone_that_waits_for_nothing() {
  let mut table = Table::new();
  assert_eq!(table.look(K, None, false), opened(S0));
  assert_eq!(
    table.interrupt(S0, Withdrawn, None).actions,
    [close(S0, Withdrawn, Nobody)]
  );
  assert_eq!(table.streams.open_streams(), 0);
  assert_eq!(table.streams.tombstones(), 1);
  assert_eq!(table.look(K, None, false), refused(Withdrawn));
  assert_eq!(table.probe(S0).pending(), 1);
  assert_eq!(table.look(K, None, true), refused(Withdrawn));
  assert_eq!(table.streams.tombstones(), 0);
  assert_eq!(table.streams.tracked_keys(), 0);
}

#[test]
fn k15_an_unsealed_pinned_stream_becomes_a_tombstone_that_waits_for_its_member() {
  let mut table = Table::with(MobilityKind::Pinned, None, &[M0, M1]);
  assert_eq!(table.look(K, None, false), opened(S0));
  table.commit(S0);
  assert!(table.assign(S0, M0));
  assert_eq!(
    table.interrupt(S0, Withdrawn, None).actions,
    [close(S0, Withdrawn, Dropper::Member(M0))]
  );
  assert_eq!(table.streams.tombstones(), 1);
  assert_eq!(table.streams.member(S0), Some(M0));
  // Its stream's own end comes before the drop: it waits on, as an ended entry.
  assert_eq!(table.look(K, None, true), refused(Withdrawn));
  assert_eq!(table.streams.tombstones(), 0);
  assert_eq!(table.streams.tracked_keys(), 1);
  assert_eq!(table.look(K, None, false), opened(S1));
  assert!(table.probe(S1).opening().waits);
  assert_eq!(table.ended(S0, M0).actions, [promote(S1)]);
}

#[test]
fn k18_a_state_that_could_not_be_made_interrupts_its_stream_as_unopened() {
  let mut table = Table::new();
  assert_eq!(table.look(K, None, false), opened(S0));
  table.commit(S0);
  assert!(table.assign(S0, M0));
  assert_eq!(
    table.interrupt(S0, Unopened, Some(M0)).actions,
    [close(S0, Unopened, Dropper::Member(M0))]
  );
  assert_eq!(table.look(K, None, false), refused(Unopened));
  // Its member finds no state to drop, and tells the table so: the tombstone waits no more, and
  // hands back the handle it kept.
  let step = table.ended(S0, M0);
  assert_eq!(step.removed.queues(), 1);
  quiet(step);
  assert_eq!(table.streams.tombstones(), 1);
  assert_eq!(table.streams.member(S0), None);
  assert_eq!(table.look(K, None, true), refused(Unopened));
  assert_eq!(table.streams.tombstones(), 0);
  assert_eq!(table.streams.tracked_keys(), 0);
}

#[test]
fn k15_changes_nothing_for_an_entry_that_is_no_stream() {
  let mut table = Table::new();
  table.unopened = true;
  assert_eq!(table.look(K, None, false), refused(Unopened));
  let step = table.interrupt(S0, Withdrawn, Some(M0));
  assert!(step.removed.is_empty());
  quiet(step);
  let step = table.interrupt(S1, Withdrawn, None);
  assert!(step.removed.is_empty());
  quiet(step);
  assert_eq!(table.look(K, None, false), refused(Unopened));
}

#[test]
fn scopes_answers_every_scope_the_table_knows_each_once_in_order() {
  let mut table = Table::new();
  assert_eq!(table.look(K, Some(B2), false), opened(S0));
  assert_eq!(table.look(Q, Some(B1), true), opened(S1));
  assert_eq!(table.look(Q, Some(B3), false), opened(S2));
  assert_eq!(table.look(K, Some(B1), false), refused(Superseded));
  assert_eq!(table.streams.scopes().as_slice(), [B1, B2, B3]);
}

#[test]
fn scopes_answers_a_scope_that_many_keys_have_seen_once() {
  let mut table = Table::new();
  for key in 1..=16 {
    for scope in [B1, B2, B3] {
      assert!(matches!(
        table.look(key, Some(scope), true),
        Lookup::Opened { .. }
      ));
    }
  }
  assert_eq!(table.streams.scopes().as_slice(), [B1, B2, B3]);
}

#[test]
fn scopes_remembered_in_descending_order_are_each_refused_and_kept_in_order() {
  const N: u64 = 64;
  let mut table = Table::new();
  // One stream open at scope N; then each scope below it, from N - 1 down to 0, is refused as
  // superseded, and remembered.
  assert_eq!(table.look(K, Some(N), false), opened(S0));
  for scope in (0..N).rev() {
    assert_eq!(table.look(K, Some(scope), false), refused(Superseded));
  }
  let all: Vec<u64> = (0..=N).collect();
  assert_eq!(table.streams.scopes().as_slice(), all);
  // A release of the even scopes below N forgets exactly those, hands each back, and ends no
  // stream.
  let even: Vec<u64> = (0..N).filter(|scope| scope.is_multiple_of(2)).collect();
  let (ended, step) = table.release(&even);
  assert_eq!(ended, 0);
  assert_eq!(step.removed.scopes(), even.len());
  quiet(step);
  let kept: Vec<u64> = (0..=N).filter(|scope| !even.contains(scope)).collect();
  assert_eq!(table.streams.scopes().as_slice(), kept);
  assert_eq!(table.streams.open_streams(), 1);
}

#[test]
fn a_scope_seen_again_is_neither_cloned_nor_dropped_in_its_door() {
  let drops = Rc::new(Cell::new(0));
  let tracked = |number| Tracked {
    number,
    drops: Rc::clone(&drops),
  };
  let (k, b1, b2) = (tracked(1), tracked(1), tracked(2));
  let mut streams: Streams<Tracked, Tracked, Probe> =
    Streams::new(MobilityKind::Movable, width(2), None);
  let mut open = |opening: Opening| Some(Probe::new(opening));

  // A stream opens under B2, and B1 comes after it: B1 is refused as superseded, and the line
  // remembers it.
  let (lookup, step) = streams.lookup(&k, hash_of(&streams, &k), Some(&b2), false, None, &mut open);
  streams.audit();
  assert!(matches!(lookup, Lookup::Opened { .. }));
  quiet(step);
  let (lookup, step) = streams.lookup(&k, hash_of(&streams, &k), Some(&b1), false, None, &mut open);
  streams.audit();
  assert_eq!(lookup, refused(Superseded));
  quiet(step);

  // B1 again: refused as before. The line holds it already, so its door clones none of it, drops
  // none, and hands none back.
  let before = drops.get();
  let (lookup, step) = streams.lookup(&k, hash_of(&streams, &k), Some(&b1), false, None, &mut open);
  streams.audit();
  assert_eq!(lookup, refused(Superseded));
  assert_eq!(drops.get(), before);
  assert_eq!(step.removed.scopes(), 0);
  quiet(step);
  assert_eq!(drops.get(), before);
}

/// One door of an armed table: it arms the table, and calls it.
type Door = fn(&mut Armed);

#[test]
fn a_comparison_that_panics_leaves_the_table_as_it_was() {
  // Each door, armed against one number for its own call alone.
  let doors: [(&str, Door); 12] = [
    ("a lookup of a new key", |table| {
      table.keys.set(Some(K));
      table.lookup(U, None, false);
    }),
    ("a lookup of the same scope", |table| {
      table.scopes.set(Some(B2));
      table.lookup(K, Some(B2), false);
    }),
    // The scope is later than the line's latest, and the search of what the line has seen panics.
    ("a lookup of a later scope", |table| {
      table.scopes.set(Some(B1));
      table.lookup(K, Some(B3), false);
    }),
    ("a lookup of an earlier scope", |table| {
      table.scopes.set(Some(B1));
      table.lookup(K, Some(0), false);
    }),
    ("a give-up, by its key", |table| {
      table.keys.set(Some(K));
      table.give_up(K, None);
    }),
    ("a give-up, by its scope", |table| {
      table.scopes.set(Some(B2));
      table.give_up(K, Some(B2));
    }),
    // No stream was opened under B1: only what K's line has seen compares with it.
    ("a release, at a scope that no stream has", |table| {
      table.release(Some(B1));
    }),
    ("a release, at a scope it covers", |table| {
      table.release(Some(B2));
    }),
    // No line, and no stream, knows this scope: only the released ones compare with it.
    (
      "a lookup of a key with no line, at a released scope",
      |table| {
        table.scopes.set(Some(GONE));
        table.lookup(U, Some(B3), false);
      },
    ),
    ("a lookup of a later scope, at a released scope", |table| {
      table.scopes.set(Some(GONE));
      table.lookup(K, Some(B3), false);
    }),
    ("a release, at a released scope", |table| {
      table.release(Some(GONE));
    }),
    ("a reading of the scopes", |table| {
      table.scopes.set(Some(B1));
      table.known();
    }),
  ];
  for (name, door) in doors {
    let (mut table, mut twin) = (Armed::new(), Armed::new());
    let unwound = catch_unwind(AssertUnwindSafe(|| door(&mut table)));
    table.keys.set(None);
    table.scopes.set(None);
    assert!(unwound.is_err(), "{name} compares nothing");
    table.streams.audit();
    assert_eq!(table.later(), twin.later(), "after {name}");
  }
}

#[test]
fn a_lookup_hashes_nothing() {
  // Enough keys that the table of lines grows, and is compacted, as they come and go.
  const KEYS: u64 = 32;
  let hashes = Rc::new(Cell::new(0));
  let key = |number| Hashed {
    number,
    hashes: Rc::clone(&hashes),
  };
  let read = |door: &str| assert_eq!(hashes.get(), 0, "{door} hashed a key");
  let mut streams: Streams<Hashed, u64, Probe> =
    Streams::new(MobilityKind::Movable, width(2), None);
  streams.enlisted(M0);
  let mut open = |opening: Opening| Some(Probe::new(opening));

  // A line rests under the hash that its door is given: here, the key's number.
  let mut queues = Vec::new();
  for number in 0..KEYS {
    let (lookup, step) = streams.lookup(&key(number), number, Some(&B2), false, None, &mut open);
    quiet(step);
    read("an opening");
    let Lookup::Opened { id, queue } = lookup else {
      panic!("a key's first item opens its stream");
    };
    queues.push((id, queue));
  }
  let (k, q) = (key(0), key(1));
  let (lookup, step) = streams.lookup(&k, 0, Some(&B2), false, None, &mut open);
  assert_eq!(lookup, existing(S0));
  quiet(step);
  let (lookup, step) = streams.lookup(&k, 0, Some(&B1), false, None, &mut open);
  assert_eq!(lookup, refused(Superseded));
  quiet(step);
  let (lookup, _) = streams.lookup(&q, 1, Some(&B3), true, None, &mut open);
  assert!(matches!(lookup, Lookup::Opened { .. }));
  read("a lookup");
  let (found, _) = streams.give_up(&k, 0, Some(&B2));
  assert!(found);
  read("a give-up");

  assert!(streams.assign(S2, M0));
  drop(streams.settled(S2, true, Some(M0)));
  drop(streams.ended(S2, M0));
  drop(streams.interrupt(S3, Withdrawn, None));
  drop(streams.passed_over(M0, None));
  drop(streams.left(M0, None, &lost()));
  read("a door that names a stream or a member");
  for (id, queue) in &queues {
    queue.lower();
    drop(streams.dropped(*id, false));
  }
  drop(streams.release(&streams.scopes().covered(|_| true)));
  read("a door that takes lines out");
  drop(streams.closing(Unanswered::Stopped(Stopping::Graceful)));
  drop(streams.swept(Unanswered::Stopped(Stopping::Aborting)));
  read("a sweep");
}

#[test]
fn covered_lets_every_clone_go_outside_its_predicates_unwind() {
  let (scope_drops, held_drops) = (Rc::new(Drops::default()), Rc::new(Drops::default()));
  let brittle = |number| Brittle {
    number,
    drops: Rc::clone(&scope_drops),
  };
  let scopes = Scopes(vec![brittle(1), brittle(2), brittle(3)]);
  // The predicate owns a value whose drop panics too. It covers 1, passes 2 by, and panics at 3.
  let held = Brittle {
    number: 0,
    drops: Rc::clone(&held_drops),
  };
  let covered = catch_unwind(AssertUnwindSafe(move || {
    scopes.covered(move |scope: &Brittle| {
      // Name the whole value, so the closure captures it and not only its `number` field.
      let held = &held;
      assert_eq!(held.number, 0);
      match scope.number {
        1 => true,
        2 => false,
        _ => panic!("a predicate that panics"),
      }
    })
  }));
  let Err(payload) = covered else {
    panic!("the predicate's panic goes on");
  };
  // The panic that goes on is the predicate's. Each clone, and the predicate's value, was let go
  // once, and none inside an unwind.
  assert_eq!(message(&*payload).as_str(), "a predicate that panics");
  assert_eq!(scope_drops.dropped.get(), 3);
  assert_eq!(held_drops.dropped.get(), 1);
  assert_eq!(
    (scope_drops.unwinding.get(), held_drops.unwinding.get()),
    (0, 0)
  );
}

#[test]
fn covered_lets_each_clone_it_does_not_cover_go_under_a_catch() {
  let (scope_drops, held_drops) = (Rc::new(Drops::default()), Rc::new(Drops::default()));
  let brittle = |number| Brittle {
    number,
    drops: Rc::clone(&scope_drops),
  };
  let scopes = Scopes(vec![brittle(1), brittle(2), brittle(3)]);
  // The predicate owns a value whose drop panics too. It covers 1 and 3, and passes 2 by.
  let held = Brittle {
    number: 0,
    drops: Rc::clone(&held_drops),
  };
  let covered = catch_unwind(AssertUnwindSafe(move || {
    scopes.covered(move |scope: &Brittle| {
      // Name the whole value, so the closure captures it and not only its `number` field.
      let held = &held;
      assert_eq!(held.number, 0);
      scope.number != 2
    })
  }));
  let Ok(covered) = covered else {
    panic!("a drop's panic left `covered`");
  };
  let numbers: Vec<u64> = covered.0.iter().map(|scope| scope.number).collect();
  assert_eq!(numbers, [1, 3]);
  // The clone it passed by, and the predicate's value, were let go once, outside any unwind.
  assert_eq!(scope_drops.dropped.get(), 1);
  assert_eq!(held_drops.dropped.get(), 1);
  assert_eq!(
    (scope_drops.unwinding.get(), held_drops.unwinding.get()),
    (0, 0)
  );
  // The covered clones are the caller's to let go.
  drop(covered);
  assert_eq!(scope_drops.dropped.get(), 3);
}

#[test]
fn scopes_lets_each_scope_go_under_a_catch_of_its_own() {
  let drops = Rc::new(Drops::default());
  let scopes = Scopes((1..=3).map(|number| brittle(number, &drops)).collect());
  dropped_whole(scopes, &drops, 3);
}

#[test]
fn covered_lets_each_scope_go_under_a_catch_of_its_own() {
  let drops = Rc::new(Drops::default());
  let covered = Covered((1..=3).map(|number| brittle(number, &drops)).collect());
  dropped_whole(covered, &drops, 3);
}

#[test]
fn removed_lets_each_key_and_scope_go_under_a_catch_of_its_own() {
  let drops = Rc::new(Drops::default());
  let removed: Removed<Brittle, Brittle, Probe> = Removed {
    keys: vec![brittle(K, &drops)],
    scopes: vec![brittle(B1, &drops), brittle(B2, &drops)],
    queues: vec![Probe::of(S0)],
  };
  dropped_whole(removed, &drops, 3);
}

#[test]
fn removed_lets_each_value_go_into_a_list() {
  let drops = Rc::new(Drops::default());
  let removed: Removed<Brittle, Brittle, Brittle> = Removed {
    keys: vec![brittle(K, &drops), brittle(Q, &drops)],
    scopes: vec![brittle(B1, &drops), brittle(B2, &drops)],
    queues: vec![brittle(0, &drops)],
  };
  let mut caught = Vec::new();
  removed.let_go(&mut caught);
  assert_eq!(caught.len(), 5);
  assert!(
    caught
      .iter()
      .all(|caught| caught.call == CallbackKind::Drop)
  );
  assert_eq!((drops.dropped.get(), drops.unwinding.get()), (5, 0));
}

#[test]
fn removed_hands_its_handles_over_once() {
  let mut removed: Removed<u64, u64, Probe> = Removed {
    keys: vec![K],
    scopes: vec![B1],
    queues: vec![Probe::of(S0), Probe::of(S1)],
  };
  assert_eq!(removed.take_queues(), [Probe::of(S0), Probe::of(S1)]);
  assert_eq!(removed.queues(), 0);
  assert!(removed.take_queues().is_empty());
  assert_eq!((removed.keys(), removed.scopes()), (1, 1));
}

#[test]
fn a_table_lets_each_key_and_scope_go_under_a_catch_of_its_own() {
  let drops = Rc::new(Drops::default());
  let mut streams = Streams::<Brittle, Brittle, Probe>::new(MobilityKind::Movable, width(2), None);
  // One line, whose latest scope is the one scope it has seen, and one entry of that scope: what
  // an opening under a scope leaves. Each holds a clone of its own.
  let key = brittle(K, &drops);
  let hash = streams.hasher.hash_one(&key);
  streams.lines.insert_unique(
    hash,
    Line {
      hash,
      key,
      first: Some(S0),
      last: Some(S0),
      latest: Some(brittle(B1, &drops)),
      released: false,
      seen: BTreeSet::from([brittle(B1, &drops)]),
      epoch: Some(0),
    },
    |line| line.hash,
  );
  let record = Record {
    hash,
    scope: Some(brittle(B1, &drops)),
    member: None,
    had_member: false,
    epoch: Some(0),
    prev: None,
    next: None,
    kind: Kind::Stream {
      queue: Probe::of(S0),
      seal: None,
    },
  };
  streams.entries.insert(S0, record);
  streams.open = 1;
  // And one scope that was released.
  streams.released = ReleasedScopes {
    most: 1,
    held: vec![(brittle(B2, &drops), 0)],
  };
  dropped_whole(streams, &drops, 5);
}

#[test]
fn k16_a_release_counts_what_it_ends_and_leaves_an_ended_entry_as_it_is() {
  let mut table = Table::new();
  assert_eq!(table.look(K, Some(B1), true), opened(S0));
  table.commit(S0);
  assert!(table.assign(S0, M0));
  assert_eq!(
    table.settled(S0, true, None).actions,
    [close(S0, Ended, Anyone)]
  );
  assert_eq!(table.look(Q, Some(B1), false), opened(S1));
  let (ended, step) = table.release(&[B1]);
  assert_eq!(ended, 1);
  assert_eq!(step.actions, [close(S1, Released, Nobody)]);
  assert_eq!(table.streams.tracked_keys(), 1);
  quiet(table.ended(S0, M1));
  assert_eq!(table.streams.tracked_keys(), 0);
}

#[test]
fn k16_a_release_takes_out_a_covered_tombstone_and_does_not_count_it() {
  let mut table = Table::new();
  table.unopened = true;
  assert_eq!(table.look(K, Some(B1), false), refused(Unopened));
  let (ended, step) = table.release(&[B1]);
  assert_eq!(ended, 0);
  quiet(step);
  assert_eq!(table.streams.tombstones(), 0);
  assert_eq!(table.streams.tracked_keys(), 0);
}

#[test]
fn k16_a_stream_opened_under_no_scope_is_covered_by_no_release() {
  let mut table = Table::new();
  assert_eq!(table.look(K, None, false), opened(S0));
  assert_eq!(table.look(Q, Some(B1), false), opened(S1));
  let (ended, step) = table.release(&[B1]);
  assert_eq!(ended, 1);
  assert_eq!(step.actions, [close(S1, Released, Nobody)]);
  assert_eq!(table.streams.open_streams(), 1);
  assert_eq!(table.probe(S0).told_seal(), None);
  assert!(!table.probe(S0).is_closed());
}

#[test]
fn k7_the_released_latest_scope_is_refused_and_changes_nothing() {
  let mut table = Table::new();
  assert_eq!(table.look(K, Some(B1), true), opened(S0));
  assert_eq!(table.look(K, Some(B2), false), opened(S1));
  let (ended, step) = table.release(&[B2]);
  assert_eq!(ended, 1);
  assert_eq!(step.actions, [close(S1, Released, Nobody)]);
  assert_eq!(table.look(K, Some(B2), false), refused(Released));
  // An address with no scope is the same as the latest.
  assert_eq!(table.look(K, None, false), refused(Released));
  assert_eq!(table.opener, 2);
  assert_eq!(table.probe(S0).pending(), 1);
  assert_eq!(table.streams.tombstones(), 0);
}

#[test]
fn k7_a_release_ends_a_stream_whose_address_named_no_scope() {
  // One stream at most. K's line remembers B1 after B1's stream has left.
  let mut table = Table::with(MobilityKind::Movable, NonZeroUsize::new(1), &[M0, M1]);
  assert_eq!(table.look(K, Some(B1), false), opened(S0));
  assert_eq!(table.dropped(S0, false).actions, [close(S0, Ended, Nobody)]);
  // A stream with no scope opens on that line, and one ordinary item of it is settled.
  assert_eq!(table.look(K, None, false), opened(S1));
  table.commit(S1);
  assert!(table.assign(S1, M0));
  quiet(table.settled(S1, false, Some(M0)));
  // It is B1's, the latest scope that K has seen: B1's release ends it.
  let (ended, step) = table.release(&[B1]);
  assert_eq!(ended, 1);
  assert_eq!(step.actions, [close(S1, Released, Anyone)]);
  assert_eq!(table.streams.open_streams(), 0);
  // A later item is refused, and changes nothing, whether it ends its stream or not.
  for (scope, ends) in [
    (None, false),
    (Some(B1), false),
    (Some(B1), true),
    (None, true),
  ] {
    assert_eq!(table.look(K, scope, ends), refused(Released));
  }
  assert_eq!(table.streams.entries[&S1].awaits(), Some(Awaits::Anyone));
  // Its slot is let go: another key opens a stream.
  assert_eq!(table.look(Q, None, false), opened(S2));
}

#[test]
fn k7_a_release_takes_out_a_tombstone_whose_address_named_no_scope() {
  // One stream at most. B1's stream is sealed `Last`, and an item of no scope behind it finds the
  // cap: it leaves a tombstone, of B1 too.
  let mut table = Table::with(MobilityKind::Movable, NonZeroUsize::new(1), &[M0, M1]);
  assert_eq!(table.look(K, Some(B1), true), opened(S0));
  assert_eq!(table.look(K, None, false), refused(Capped));
  // The release ends B1's stream, and takes the tombstone out, and their line with them.
  let (ended, step) = table.release(&[B1]);
  assert_eq!(ended, 1);
  assert_eq!(step.actions, [close(S0, Released, Nobody)]);
  assert_eq!(table.streams.tombstones(), 0);
  assert_eq!(table.streams.tracked_keys(), 0);
  assert_eq!(step.removed.keys(), 1);
  assert_eq!(table.look(K, None, false), opened(S2));

  // Its twin: a stream whose address named no scope holds one item, and is interrupted in its
  // member's turn, on a line that remembers B1: its tombstone waits for that member to drop its
  // state.
  let mut table = Table::with(MobilityKind::Movable, NonZeroUsize::new(1), &[M0, M1]);
  assert_eq!(table.look(K, Some(B1), false), opened(S0));
  assert_eq!(table.dropped(S0, false).actions, [close(S0, Ended, Nobody)]);
  assert_eq!(table.look(K, None, false), opened(S1));
  table.commit(S1);
  assert!(table.assign(S1, M0));
  assert_eq!(
    table.interrupt(S1, Withdrawn, Some(M0)).actions,
    [close(S1, Withdrawn, Dropper::Member(M0))]
  );
  // The release ends it, and counts no stream: it is a tombstone no more, and waits for its state's
  // drop as an ended entry, in its line.
  let (ended, step) = table.release(&[B1]);
  assert_eq!(ended, 0);
  quiet(step);
  assert_eq!(table.streams.tombstones(), 0);
  assert_eq!(table.streams.tracked_keys(), 1);
  assert_eq!(table.look(K, None, true), refused(Released));
  // Once that drop is told, the entry leaves, and the line with it.
  quiet(table.ended(S1, M0));
  assert_eq!(table.streams.tracked_keys(), 0);
}

#[test]
fn p8_a_refused_item_interrupts_its_stream() {
  let mut table = Table::new();
  assert_eq!(table.look(K, None, false), opened(S0));
  table.commit(S0);
  assert!(table.assign(S0, M0));
  assert_eq!(table.look(K, None, false), existing(S0));
  assert_eq!(
    table.interrupt(S0, Withdrawn, Some(M0)).actions,
    [close(S0, Withdrawn, Dropper::Member(M0))]
  );
  assert_eq!(table.streams.open_streams(), 0);
  assert_eq!(table.streams.tombstones(), 1);
  assert_eq!(table.look(K, None, false), refused(Withdrawn));
  assert_eq!(table.probe(S0).pending(), 2);
  quiet(table.ended(S0, M0));
  assert_eq!(table.look(K, None, false), refused(Withdrawn));
  assert_eq!(table.look(K, None, true), refused(Withdrawn));
  assert_eq!(table.streams.tombstones(), 0);
  assert_eq!(table.streams.tracked_keys(), 0);
  assert_eq!(table.look(K, None, false), opened(S1));
}

#[test]
fn p14_a_released_stream_leaves_its_line_once_its_state_is_dropped() {
  let mut table = Table::new();
  assert_eq!(table.look(K, Some(B1), false), opened(S0));
  table.commit(S0);
  assert!(table.assign(S0, M0));
  assert_eq!(table.look(K, Some(B1), true), existing(S0));
  assert_eq!(table.look(K, Some(B2), false), opened(S1));
  assert!(table.probe(S1).opening().waits);
  assert_eq!(table.probe(S0).told_seal(), Some(Seal::Last));
  assert_eq!(table.streams.scopes().as_slice(), [B1, B2]);
  let (ended, step) = table.release(&[B1]);
  assert_eq!(ended, 1);
  assert_eq!(step.actions, [close(S0, Released, Anyone)]);
  assert_eq!(table.probe(S0).told_member(), None);
  assert_eq!(table.look(K, Some(B1), false), refused(Superseded));
  assert_eq!(table.ended(S0, M1).actions, [promote(S1)]);
}

#[test]
fn p23_a_release_forgets_the_scopes_it_covers_and_no_others() {
  let mut table = Table::new();
  assert_eq!(table.look(K, Some(B1), true), opened(S0));
  assert_eq!(table.look(K, Some(B2), false), opened(S1));
  assert_eq!(
    table.dropped(S0, true).actions,
    [close(S0, Ended, Nobody), promote(S1)]
  );
  assert_eq!(table.dropped(S1, false).actions, [close(S1, Ended, Nobody)]);
  let (ended, step) = table.release(&[B2]);
  assert_eq!(ended, 0);
  quiet(step);
  assert_eq!(table.streams.tracked_keys(), 1);
  assert_eq!(table.look(K, Some(B1), false), refused(Superseded));
  let (ended, step) = table.release(&[B1]);
  assert_eq!(ended, 0);
  assert_eq!(step.removed.keys(), 1);
  quiet(step);
  assert_eq!(table.streams.tracked_keys(), 0);
}

#[test]
fn a_release_leaves_many_ended_entries_pending_and_forgets_their_scope() {
  const KEYS: u64 = 8;
  let mut table = Table::new();
  for key in 0..KEYS {
    let id = StreamId(key);
    assert_eq!(table.look(key, Some(B1), true), opened(id));
    table.commit(id);
    assert!(table.assign(id, M0));
    assert_eq!(
      table.settled(id, true, None).actions,
      [close(id, Ended, Anyone)]
    );
  }
  let (ended, step) = table.release(&[B1]);
  assert_eq!(ended, 0);
  quiet(step);
  // Each ended entry stays, and waits for its dropper.
  assert_eq!(table.streams.entries.len(), KEYS as usize);
  assert_eq!(table.streams.tracked_keys(), KEYS as usize);
  // Each line has forgotten the scope.
  assert!(table.streams.scopes().0.is_empty());
  for key in 0..KEYS {
    let step = table.ended(StreamId(key), M1);
    quiet(step);
  }
  assert_eq!(table.streams.entries.len(), 0);
  assert_eq!(table.streams.tracked_keys(), 0);
}

#[test]
fn a_release_in_one_pass_hands_back_what_left_and_marks_what_stays() {
  let mut table = Table::new();
  // K's line has seen B1 alone, and holds no entry: it leaves.
  assert_eq!(table.look(K, Some(B1), true), opened(S0));
  assert_eq!(
    table.settled(S0, true, None).actions,
    [close(S0, Ended, Nobody)]
  );
  // Q's line has seen B1 and B2, its latest is B2: it forgets B1, and stays.
  assert_eq!(table.look(Q, Some(B1), true), opened(S1));
  assert_eq!(
    table.settled(S1, true, None).actions,
    [close(S1, Ended, Nobody)]
  );
  assert_eq!(table.look(Q, Some(B2), true), opened(S2));
  assert_eq!(
    table.settled(S2, true, None).actions,
    [close(S2, Ended, Nobody)]
  );
  // R's line has seen B2 and B3, its latest is B3: it forgets B3, and is released.
  assert_eq!(table.look(R, Some(B2), true), opened(S3));
  assert_eq!(
    table.settled(S3, true, None).actions,
    [close(S3, Ended, Nobody)]
  );
  assert_eq!(table.look(R, Some(B3), true), opened(S4));
  assert_eq!(
    table.settled(S4, true, None).actions,
    [close(S4, Ended, Nobody)]
  );
  assert_eq!(table.streams.tracked_keys(), 3);

  let (ended, step) = table.release(&[B1, B3]);
  assert_eq!(ended, 0);
  assert!(step.actions.is_empty());
  // The one line that left hands back its key; the scopes come as a multiset: what each line
  // forgot, and the latest scope of the line that left. The order of the table is not pinned.
  assert_eq!(step.removed.keys, [K]);
  let mut scopes = step.removed.scopes.to_vec();
  scopes.sort_unstable();
  assert_eq!(scopes, [B1, B1, B1, B3]);
  drop(step);

  assert_eq!(table.streams.tracked_keys(), 2);
  let lines: BTreeMap<u64, (BTreeSet<u64>, bool)> = table
    .streams
    .lines
    .iter()
    .map(|line| (line.key, (line.seen.clone(), line.released)))
    .collect();
  assert_eq!(
    lines,
    BTreeMap::from([
      (Q, (BTreeSet::from([B2]), false)),
      (R, (BTreeSet::from([B2]), true)),
    ])
  );
  assert_eq!(table.look(R, Some(B3), false), refused(Released));
  assert_eq!(table.look(Q, Some(B1), false), refused(Superseded));
  assert_eq!(table.look(Q, Some(B2), false), opened(StreamId(5)));
}

/// The ids of `key`'s line, first to newest, as the walk from its first by each record's next
/// meets them; none where the key has no line. The walk fails once it has taken more steps than
/// the table has entries, as the audit's does.
fn line_order(table: &Table, key: u64) -> Vec<StreamId> {
  let streams = &table.streams;
  let mut order = Vec::new();
  let mut at = streams
    .lines
    .iter()
    .find(|line| line.key == key)
    .and_then(|line| line.first);
  while let Some(id) = at {
    assert!(
      order.len() < streams.entries.len(),
      "the walk of {key}'s line takes more steps than the table has entries"
    );
    order.push(id);
    at = streams.entries.get(&id).and_then(|record| record.next);
  }
  order
}

/// What the table of lines holds: its lines, and its capacity.
fn line_table(table: &Table) -> (usize, usize) {
  (table.streams.lines.len(), table.streams.lines.capacity())
}

/// What the table of lines may allocate, in bytes, where it holds `held` lines: what hashbrown
/// allocates for a table sized for the larger of `LINES_FLOOR` and `SLACK` times them. The table
/// is measured by its allocation, and not by its capacity: a capacity counts the growth that a
/// table has left, which an erase lowers with no bucket freed.
fn lines_bound(held: usize) -> usize {
  hashbrown::HashTable::<Line<u64, u64>>::with_capacity(LINES_FLOOR.max(SLACK * held))
    .allocation_size()
}

/// Asserts that the table of lines allocates no more than `lines_bound` of the lines it holds.
fn lines_within(table: &Table) {
  let held = table.streams.tracked_keys();
  let allocated = table.streams.lines_allocation();
  assert!(
    allocated <= lines_bound(held),
    "a table of {held} lines allocates {allocated} bytes, past {}",
    lines_bound(held)
  );
}

#[test]
fn a_release_behind_a_long_line_closes_each_covered_stream_in_order() {
  const STREAMS: u64 = 64;
  let mut table = Table::new();
  // One key's line: `STREAMS` single-item streams under B1, and as many under B2 behind them, each
  // waiting behind the one before it.
  for (ids, scope) in [(0..STREAMS, B1), (STREAMS..2 * STREAMS, B2)] {
    for id in ids {
      assert_eq!(table.look(K, Some(scope), true), opened(StreamId(id)));
    }
  }
  let (ended, step) = table.release(&[B2]);
  assert_eq!(ended, STREAMS as usize);
  // Each B2 stream ends, in the order of the ids. Each waited in its line when the door began, so
  // nobody drops a state of it; and B1's first stream is still first, so nothing is promoted.
  let closes: Vec<Action<Probe>> = (STREAMS..2 * STREAMS)
    .map(|id| close(StreamId(id), Released, Nobody))
    .collect();
  assert_eq!(step.actions, closes);
  drop(step);
  // The line holds B1's streams, in order, the first of them first. It remembers B1 alone, and
  // refuses B2 from then on.
  let prefix: Vec<StreamId> = (0..STREAMS).map(StreamId).collect();
  assert_eq!(line_order(&table, K), prefix);
  assert_eq!(table.streams.fronts(), [S0]);
  assert_eq!(table.streams.open_streams(), STREAMS as usize);
  assert_eq!(table.streams.tombstones(), 0);
  assert_eq!(table.streams.tracked_keys(), 1);
  assert_eq!(table.streams.scopes().as_slice(), [B1]);
  for id in 0..2 * STREAMS {
    assert_eq!(
      table.probe(StreamId(id)).is_closed(),
      id >= STREAMS,
      "S{id}"
    );
  }
  assert_eq!(table.look(K, Some(B2), false), refused(Released));
  assert_eq!(table.look(K, Some(B1), false), refused(Superseded));
}

#[test]
fn a_release_takes_each_covered_entry_out_where_it_stands() {
  let mut table = Table::new();
  // One key's line of single-item streams, each under a scope of its own. The release covers those of
  // S0, S2 and S4.
  for (id, scope) in (0..).zip(1..=5) {
    assert_eq!(table.look(K, Some(scope), true), opened(StreamId(id)));
  }
  let (ended, step) = table.release(&[1, 3, 5]);
  assert_eq!(ended, 3);
  // S0 is first, and leaves from the front, so S1 is promoted. S2 and S4 waited behind S1 when the
  // door began, and leave from where they stand: nothing else is promoted.
  assert_eq!(
    step.actions,
    [
      close(S0, Released, Nobody),
      promote(S1),
      close(S2, Released, Nobody),
      close(S4, Released, Nobody)
    ]
  );
  drop(step);
  assert_eq!(line_order(&table, K), [S1, S3]);
  assert_eq!(table.streams.fronts(), [S1]);
  assert_eq!(table.streams.open_streams(), 2);
  // The line refuses its latest scope, and so an address of none, from then on.
  assert_eq!(table.look(K, None, false), refused(Released));
}

#[test]
fn a_departure_behind_a_long_line_closes_each_of_its_streams_in_order() {
  const STREAMS: u64 = 64;
  // The team's streams rest with their members. One key's line: `STREAMS` single-item streams
  // placed on m1, and as many placed on m0 behind them.
  let mut table = Table::with(MobilityKind::Pinned, None, &[M0, M1]);
  for (ids, index) in [(0..STREAMS, 1), (STREAMS..2 * STREAMS, 0)] {
    for id in ids {
      let (lookup, step) = table.lookup(K, None, true, Some(index));
      quiet(step);
      assert_eq!(lookup, opened(StreamId(id)));
    }
  }
  // m0 leaves with nothing in its hands. Each of its streams waited in its line when the door
  // began, so nobody drops a state of it; each is sealed, so none leaves a tombstone; and m1's
  // first stream is still first, so nothing is promoted.
  let (moved, step) = table.left(M0, None, &lost());
  assert_eq!(moved, Reassignment::new(M0, 0, STREAMS as usize));
  let closes: Vec<Action<Probe>> = (STREAMS..2 * STREAMS)
    .map(|id| closed(StreamId(id), lost(), Nobody))
    .collect();
  assert_eq!(step.actions, closes);
  drop(step);
  let prefix: Vec<StreamId> = (0..STREAMS).map(StreamId).collect();
  assert_eq!(line_order(&table, K), prefix);
  assert_eq!(table.streams.fronts(), [S0]);
  assert_eq!(table.streams.open_streams(), STREAMS as usize);
  assert_eq!(table.streams.tombstones(), 0);
  assert_eq!(table.streams.member(S0), Some(M1));

  // Where m0's streams stand among m1's, its first stream leaves from the front, and m1's behind it
  // is promoted; the others leave from where they stand.
  let mut table = Table::with(MobilityKind::Pinned, None, &[M0, M1]);
  for (id, index) in (0..).zip([0, 1, 0, 1, 0]) {
    let (lookup, step) = table.lookup(K, None, true, Some(index));
    quiet(step);
    assert_eq!(lookup, opened(StreamId(id)));
  }
  let (moved, step) = table.left(M0, None, &lost());
  assert_eq!(moved, Reassignment::new(M0, 0, 3));
  assert_eq!(
    step.actions,
    [
      closed(S0, lost(), Nobody),
      promote(S1),
      closed(S2, lost(), Nobody),
      closed(S4, lost(), Nobody)
    ]
  );
  drop(step);
  assert_eq!(line_order(&table, K), [S1, S3]);
  assert_eq!(table.streams.fronts(), [S1]);
}

#[test]
fn an_entry_leaves_a_long_line_from_where_it_stands() {
  const STREAMS: u64 = 64;
  let mut table = Table::new();
  // One key's line of `STREAMS` single-item streams, each waiting behind the one before it.
  for id in 0..STREAMS {
    assert_eq!(table.look(K, None, true), opened(StreamId(id)));
  }
  let newest = StreamId(STREAMS - 1);
  let middle = StreamId(STREAMS / 2);
  // The newest stream's ending reserve is dropped: the item sent again would join it, so its seal
  // is withdrawn; and it holds nothing, and never started, so it leaves from the back.
  assert_eq!(
    table.dropped(newest, true).actions,
    [close(newest, Ended, Nobody)]
  );
  assert_eq!(table.probe(newest).told_seal(), None);
  // A stream in the middle is not its key's newest: it is sealed `Closing`, and leaves from where
  // it stands, with nothing promoted.
  assert_eq!(
    table.dropped(middle, true).actions,
    [close(middle, Ended, Nobody)]
  );
  assert_eq!(table.probe(middle).told_seal(), Some(Seal::Closing));
  // The first leaves from the front, and the next is promoted.
  assert_eq!(
    table.dropped(S0, true).actions,
    [close(S0, Ended, Nobody), promote(S1)]
  );
  let rest: Vec<StreamId> = (1..STREAMS - 1)
    .filter(|&id| id != STREAMS / 2)
    .map(StreamId)
    .collect();
  assert_eq!(line_order(&table, K), rest);
  assert_eq!(table.streams.fronts(), [S1]);
  assert_eq!(table.streams.open_streams(), STREAMS as usize - 3);
}

#[test]
fn cancelling_the_middle_of_a_long_line_keeps_both_ends_in_order() {
  const N: u64 = 32;
  let mut table = Table::new();
  // One key's line of 3N single-item streams under B1, each waiting behind the one before it.
  for id in 0..3 * N {
    assert_eq!(table.look(K, Some(B1), true), opened(StreamId(id)));
  }
  // The middle N are cancelled: each one's ending reserve is dropped, and it holds nothing, so it
  // leaves from where it stands. None of them was first, so nothing is promoted.
  for id in N..2 * N {
    let id = StreamId(id);
    assert_eq!(table.dropped(id, true).actions, [close(id, Ended, Nobody)]);
  }
  // Both ends stand in order: the first N, the first of them still first, and the last N.
  let rest: Vec<StreamId> = (0..N).chain(2 * N..3 * N).map(StreamId).collect();
  assert_eq!(line_order(&table, K), rest);
  assert_eq!(table.streams.fronts(), [S0]);
  // A release of B1 ends them as on a line that never held the middle: each leaves from the
  // front in turn, and the one behind it is promoted.
  let (ended, step) = table.release(&[B1]);
  assert_eq!(ended, rest.len());
  let mut actions = Vec::new();
  for (at, &id) in rest.iter().enumerate() {
    actions.push(close(id, Released, Nobody));
    if let Some(&next) = rest.get(at + 1) {
      actions.push(promote(next));
    }
  }
  assert_eq!(step.actions, actions);
  // Where the middle stood, the promotion of stream 2N follows the close of stream N - 1.
  let spliced = [
    close(StreamId(N - 1), Released, Nobody),
    promote(StreamId(2 * N)),
  ];
  assert!(step.actions.windows(2).any(|pair| pair == spliced));
  drop(step);
  assert_eq!(table.streams.tracked_keys(), 0);
}

#[test]
fn a_promoted_stream_is_its_lines_first() {
  let mut table = Table::new();
  // One key's line of three single-item streams, each waiting behind the one before it.
  for id in [S0, S1, S2] {
    assert_eq!(table.look(K, None, true), opened(id));
  }
  // The first leaves from the front, and the next is promoted.
  assert_eq!(
    table.dropped(S0, true).actions,
    [close(S0, Ended, Nobody), promote(S1)]
  );
  // The promoted stream is its line's first: a member takes it, and the one behind it still
  // waits.
  assert!(table.assign(S1, M0));
  assert!(!table.assign(S2, M1));
  assert_eq!(table.streams.member(S2), None);
}

#[test]
fn one_stream_at_a_time_reuses_a_kept_line_and_the_tables_buckets() {
  const STREAMS: u64 = 100;

  // One key under one scope that is never released: its line outlives each stream, one stream at
  // a time. The line empties as each stream leaves, and takes the next as its first: that one does
  // not wait, and the table still tracks the one key.
  let mut table = Table::new();
  assert_eq!(table.look(K, Some(B1), true), opened(S0));
  assert_eq!(
    table.settled(S0, true, None).actions,
    [close(S0, Ended, Nobody)]
  );
  assert_eq!(table.streams.tracked_keys(), 1);
  for next in 1..STREAMS {
    let id = StreamId(next);
    assert_eq!(table.look(K, Some(B1), true), opened(id));
    assert!(!table.probe(id).opening().waits);
    assert_eq!(table.streams.tracked_keys(), 1);
    assert_eq!(
      table.settled(id, true, None).actions,
      [close(id, Ended, Nobody)]
    );
  }
  assert_eq!(table.streams.tracked_keys(), 1);

  // A lone key with no scope: its line comes with its stream and leaves with it, and the table of
  // lines keeps its buffer between them.
  let mut table = Table::new();
  assert_eq!(table.look(K, None, true), opened(S0));
  assert_eq!(
    table.settled(S0, true, None).actions,
    [close(S0, Ended, Nobody)]
  );
  assert_eq!(table.streams.tracked_keys(), 0);
  let (held, kept) = line_table(&table);
  assert_eq!(held, 0);
  assert!(kept > 0, "the table gave back its buffer of lines");
  for next in 1..STREAMS {
    let id = StreamId(next);
    assert_eq!(table.look(K, None, true), opened(id));
    assert_eq!(line_table(&table), (1, kept));
    assert_eq!(
      table.settled(id, true, None).actions,
      [close(id, Ended, Nobody)]
    );
    assert_eq!(line_table(&table), (0, kept));
  }
}

#[test]
fn the_table_gives_back_its_buffer_of_lines_as_its_lines_leave() {
  const KEYS: u64 = 64;
  // A burst of keys, each with one stream of no scope: each line leaves with its stream.
  let mut table = Table::new();
  for key in 0..KEYS {
    assert_eq!(table.look(key, None, true), opened(StreamId(key)));
  }
  assert_eq!(table.streams.tracked_keys(), KEYS as usize);
  for key in 0..KEYS {
    let id = StreamId(key);
    assert_eq!(
      table.settled(id, true, None).actions,
      [close(id, Ended, Nobody)]
    );
    lines_within(&table);
  }
  assert_eq!(table.streams.tracked_keys(), 0);

  // A burst of keys whose lines their scope keeps once their streams have left: a release of that
  // scope lets them all go at once.
  for key in 0..KEYS {
    let id = StreamId(KEYS + key);
    assert_eq!(table.look(key, Some(B1), true), opened(id));
    assert_eq!(
      table.settled(id, true, None).actions,
      [close(id, Ended, Nobody)]
    );
  }
  assert_eq!(table.streams.tracked_keys(), KEYS as usize);
  let (_, step) = table.release(&[B1]);
  assert_eq!(step.removed.keys(), KEYS as usize);
  drop(step);
  lines_within(&table);

  // A sweep lets every line go.
  for key in 0..KEYS {
    assert_eq!(
      table.look(key, None, false),
      opened(StreamId(2 * KEYS + key))
    );
  }
  drop(table.swept(Unanswered::Stopped(Stopping::Aborting)));
  lines_within(&table);
}

#[test]
fn a_release_from_a_full_table_gives_its_buckets_back() {
  // Enough keys that the table is past its floor, and the last of them fills it to its capacity
  // exactly. The table is then judged by what it allocates, and not by its capacity: an erase that
  // leaves a tombstone lowers the growth the table has left with no bucket freed, so a capacity
  // read after a release can fall below what the quarter rule asks, while the buckets stay. Whether
  // an erase leaves a tombstone depends on the width of hashbrown's groups and on the hashes, so no
  // plant breaks this law: it would stand red only where the hashes so fall.
  const LEAST: usize = 100;
  const KEPT: u64 = 3;
  let mut table = Table::new();
  let mut key = 0;
  loop {
    // The first few keys are kept by a scope that the release leaves alone.
    let scope = if key < KEPT { B2 } else { B1 };
    assert_eq!(table.look(key, Some(scope), true), opened(StreamId(key)));
    key += 1;
    let (held, capacity) = line_table(&table);
    if held >= LEAST && held == capacity {
      break;
    }
  }
  lines_within(&table);
  let (ended, step) = table.release(&[B1]);
  assert_eq!(ended, key as usize - KEPT as usize);
  assert_eq!(step.removed.keys(), key as usize - KEPT as usize);
  drop(step);
  assert_eq!(table.streams.tracked_keys(), KEPT as usize);
  lines_within(&table);
  assert_eq!(table.streams.lines_allocation(), lines_bound(0));
}

#[test]
fn a_sweep_gives_the_table_of_lines_back() {
  const KEYS: u64 = 64;
  let mut table = Table::new();
  for key in 0..KEYS {
    assert_eq!(table.look(key, None, false), opened(StreamId(key)));
  }
  assert_eq!(table.streams.tracked_keys(), KEYS as usize);
  assert!(
    table.streams.lines_allocation() > 0,
    "the table holds its lines"
  );
  drop(table.swept(Unanswered::Stopped(Stopping::Aborting)));
  assert_eq!(table.streams.tracked_keys(), 0);
  assert_eq!(
    table.streams.lines_allocation(),
    0,
    "a swept table holds no allocation"
  );
  // Each door after the sweep returns at once, and allocates nothing.
  assert_eq!(
    table.look(0, None, false),
    Lookup::Refused(Unanswered::Stopped(Stopping::Aborting))
  );
  assert_eq!(table.streams.lines_allocation(), 0);
}

#[test]
fn p23_a_refused_scope_is_remembered() {
  let mut table = Table::new();
  assert_eq!(table.look(K, Some(B1), true), opened(S0));
  assert_eq!(table.look(K, Some(B3), false), opened(S1));
  assert_eq!(table.look(K, Some(B2), false), refused(Superseded));
  assert_eq!(
    table.dropped(S0, true).actions,
    [close(S0, Ended, Nobody), promote(S1)]
  );
  assert_eq!(table.dropped(S1, false).actions, [close(S1, Ended, Nobody)]);
  let (ended, step) = table.release(&[B1, B3]);
  assert_eq!(ended, 0);
  quiet(step);
  assert_eq!(table.streams.tracked_keys(), 1);
  assert_eq!(table.look(K, Some(B2), false), refused(Superseded));
  let (ended, step) = table.release(&[B2]);
  assert_eq!(ended, 0);
  quiet(step);
  assert_eq!(table.streams.tracked_keys(), 0);
}

#[test]
fn p23_a_released_scopes_late_item_is_refused() {
  let mut table = Table::new();
  assert_eq!(table.look(K, Some(B1), true), opened(S0));
  assert_eq!(table.look(K, Some(B2), false), opened(S1));
  let (ended, step) = table.release(&[B2]);
  assert_eq!(ended, 1);
  assert_eq!(step.actions, [close(S1, Released, Nobody)]);
  assert_eq!(table.look(K, Some(B2), false), refused(Released));
}

#[test]
fn k15_a_tombstone_that_waits_for_its_state_does_not_leave_its_line() {
  let mut table = Table::new();
  assert_eq!(table.look(K, Some(B1), false), opened(S0));
  table.commit(S0);
  assert!(table.assign(S0, M0));
  assert_eq!(table.look(K, Some(B1), false), existing(S0));
  assert_eq!(
    table.interrupt(S0, Quarantined(loss()), None).actions,
    [close(S0, Quarantined(loss()), Anyone)]
  );
  assert_eq!(table.streams.tombstones(), 1);
  assert_eq!(table.look(K, Some(B2), false), opened(S1));
  assert!(table.probe(S1).opening().waits);
  assert_eq!(table.streams.tombstones(), 0);
  assert_eq!(table.ended(S0, M0).actions, [promote(S1)]);
}

/// Drives one key's line through `draws`: each is a release of the scopes of 1 to 4 that its mask
/// names, or a lookup under one of them, whose reserve is dropped at once, so that no stream
/// outlives its step. The model is three values: the scopes seen and not released, the latest,
/// and whether a release has covered the latest. Where no scope is left that is not released, the
/// line is gone, and the model forgets the latest and its word too.
fn p23_drive(draws: &[(u8, u64, u8)]) {
  let mut table = Table::new();
  let mut seen = BTreeSet::new();
  let mut latest: Option<u64> = None;
  let mut covered = false;
  for &(kind, scope, mask) in draws {
    if kind == 0 {
      let scopes: Vec<u64> = (1..=4)
        .filter(|&named| (mask >> (named - 1)) & 1 == 1)
        .collect();
      let (ended, step) = table.release(&scopes);
      assert_eq!(ended, 0);
      quiet(step);
      seen.retain(|known| !scopes.contains(known));
      if latest.is_some_and(|latest| scopes.contains(&latest)) {
        covered = true;
      }
    } else {
      let (lookup, step) = table.lookup(K, Some(scope), false, None);
      quiet(step);
      match latest {
        Some(latest) if scope < latest => {
          assert_eq!(lookup, refused(Superseded), "{scope} under {latest}");
          seen.insert(scope);
        }
        Some(latest) if scope == latest && covered => {
          assert_eq!(lookup, refused(Released), "{scope}, released");
        }
        _ => {
          let Lookup::Opened { id, .. } = lookup else {
            panic!("{scope} after {latest:?} opens no stream");
          };
          assert_eq!(table.dropped(id, false).actions, [close(id, Ended, Nobody)]);
          if latest.is_none_or(|latest| scope > latest) {
            latest = Some(scope);
            covered = false;
          }
          seen.insert(scope);
        }
      }
    }
    if seen.is_empty() {
      latest = None;
      covered = false;
    }
    assert_eq!(
      table.streams.tracked_keys(),
      usize::from(!seen.is_empty()),
      "{seen:?}"
    );
  }
}

proptest! {
  /// A line remembers each scope it has seen until a release covers that scope, and keeps its
  /// latest while it remembers any: over random lookups and releases of one key's scopes.
  #[test]
  #[cfg_attr(miri, ignore)]
  fn p23_holds_over_random_addresses_and_releases(
    draws in proptest::collection::vec((0_u8..3, 1_u64..=4, 0_u8..16), 64),
  ) {
    p23_drive(&draws);
  }
}

/// Uses `scope` under `key`, whose stream leaves unsent, and releases it: the line leaves with the
/// last scope that it has seen.
fn used_and_released(table: &mut Table, key: u64, scope: u64) {
  let Lookup::Opened { id, .. } = table.look(key, Some(scope), false) else {
    panic!("{scope} opens no stream of {key}");
  };
  assert_eq!(table.dropped(id, false).actions, [close(id, Ended, Nobody)]);
  let (ended, step) = table.release(&[scope]);
  assert_eq!(ended, 0);
  quiet(step);
}

#[test]
fn a_released_scope_is_refused_where_its_key_has_no_line() {
  let mut table = Table::new().remembering(2);
  used_and_released(&mut table, K, B1);
  assert_eq!(table.streams.tracked_keys(), 0);
  // For its own key, and for one that never used it; an item that ends its stream too.
  for (key, ends) in [(K, false), (K, true), (Q, false), (Q, true)] {
    assert_eq!(table.look(key, Some(B1), ends), refused(Released));
  }
  assert_eq!(table.opener, 1);
  assert_eq!(table.streams.tracked_keys(), 0);
  // Another scope, and none, open a stream as before.
  assert_eq!(table.look(K, Some(B2), false), opened(S1));
  assert_eq!(table.look(Q, None, false), opened(S2));
}

#[test]
fn a_released_scope_is_refused_where_its_keys_latest_is_earlier() {
  let mut table = Table::new().remembering(2);
  assert_eq!(table.look(K, Some(B1), false), opened(S0));
  used_and_released(&mut table, Q, B2);
  // K's line cannot tell that B2 is over. K's stream under B1 is not superseded by it.
  assert_eq!(table.look(K, Some(B2), false), refused(Released));
  assert_eq!(table.look(K, Some(B2), true), refused(Released));
  assert!(!table.probe(S0).is_closed());
  assert_eq!(table.look(K, Some(B1), false), existing(S0));
  // An earlier scope reads superseded, released or not.
  let (lookup, step) = table.lookup(K, Some(B3), false, None);
  assert_eq!(lookup, opened(S2));
  assert_eq!(step.actions, [close(S0, Superseded, Nobody)]);
  drop(step);
  assert_eq!(table.look(K, Some(B2), false), refused(Superseded));
}

#[test]
fn the_scope_that_was_released_first_is_forgotten_first() {
  // Released in three releases, in an order that is not the scopes' own.
  let mut table = Table::new().remembering(2);
  for scope in [B2, B3, B1] {
    used_and_released(&mut table, K, scope);
  }
  assert_eq!(table.look(Q, Some(B3), false), refused(Released));
  assert_eq!(table.look(Q, Some(B1), false), refused(Released));
  assert!(matches!(
    table.look(Q, Some(B2), false),
    Lookup::Opened { .. }
  ));

  // Released in one release, which counts them in the scopes' order.
  let mut table = Table::new().remembering(2);
  for scope in [B1, B2, B3] {
    quiet(table.lookup(K, Some(scope), true, None).1);
  }
  let (ended, step) = table.release(&[B1, B2, B3]);
  assert_eq!(ended, 3);
  drop(step);
  assert_eq!(table.look(Q, Some(B2), false), refused(Released));
  assert_eq!(table.look(Q, Some(B3), false), refused(Released));
  assert!(matches!(
    table.look(Q, Some(B1), false),
    Lookup::Opened { .. }
  ));
}

#[test]
fn a_scope_released_again_keeps_its_place() {
  let mut table = Table::new().remembering(2);
  assert_eq!(table.look(K, Some(B1), false), opened(S0));
  assert_eq!(table.dropped(S0, false).actions, [close(S0, Ended, Nobody)]);
  // Two callers release B1: the second read the table's scopes before the first released it.
  let scopes = table.streams.scopes();
  let again = scopes.covered(|scope| *scope == B1);
  let (_, step) = table.release(&[B1]);
  quiet(step);
  used_and_released(&mut table, Q, B2);
  let (ended, step) = table.streams.release(&again);
  assert_eq!(ended, 0);
  quiet(step);
  table.streams.audit();
  assert_eq!(table.look(K, Some(B1), false), refused(Released));
  // B1 is still the oldest: the next scope takes its place.
  used_and_released(&mut table, R, B3);
  assert_eq!(table.look(K, Some(B2), false), refused(Released));
  assert!(matches!(
    table.look(K, Some(B1), false),
    Lookup::Opened { .. }
  ));
}

#[test]
fn a_late_item_of_a_released_scope_keeps_no_line() {
  let mut table = Table::new().remembering(2);
  assert_eq!(table.look(K, Some(B1), true), opened(S0));
  assert_eq!(table.look(K, Some(B2), false), opened(S1));
  // Each scope is released once, and an item of the first comes between the two.
  let (ended, step) = table.release(&[B1]);
  assert_eq!(ended, 1);
  drop(step);
  assert_eq!(table.look(K, Some(B1), false), refused(Superseded));
  assert_eq!(table.streams.scopes().as_slice(), [B2]);
  let (ended, step) = table.release(&[B2]);
  assert_eq!(ended, 1);
  drop(step);
  assert_eq!(table.streams.tracked_keys(), 0);
}

#[test]
fn a_sweep_hands_back_the_released_scopes_it_remembers() {
  let mut table = Table::new().remembering(2);
  used_and_released(&mut table, K, B1);
  used_and_released(&mut table, K, B2);
  let step = table.swept(Unanswered::Stopped(Stopping::Aborting));
  assert_eq!(step.removed.scopes(), 2);
  assert!(step.actions.is_empty());
}

#[test]
fn k17_a_member_that_left_with_an_item_and_no_state_leaves_a_movable_stream_to_whoever_is_free() {
  let mut table = Table::new();
  assert_eq!(table.look(K, None, false), opened(S0));
  table.commit(S0);
  assert!(table.assign(S0, M0));
  assert_eq!(table.look(K, None, true), existing(S0));
  let (moved, step) = table.left(M0, Some(Hold::Item(S0)), &lost());
  assert_eq!(moved, Reassignment::new(M0, 0, 1));
  assert_eq!(step.actions, [close(S0, Lost(loss()), Anyone)]);
  assert_eq!(table.probe(S0).told_member(), None);
  quiet(table.ended(S0, M1));
  assert_eq!(table.streams.tracked_keys(), 0);
}

#[test]
fn k17_a_member_that_left_with_an_item_and_no_state_takes_its_pinned_streams_state_along() {
  let mut table = Table::with(MobilityKind::Pinned, None, &[M0, M1]);
  assert_eq!(table.look(K, None, false), opened(S0));
  table.commit(S0);
  assert!(table.assign(S0, M0));
  let (moved, step) = table.left(M0, Some(Hold::Item(S0)), &lost());
  assert_eq!(moved, Reassignment::new(M0, 0, 1));
  assert_eq!(step.actions, [close(S0, Lost(loss()), Nobody)]);
  assert_eq!(table.streams.tombstones(), 1);
  assert_eq!(table.streams.member(S0), None);
  assert_eq!(table.look(K, None, false), refused(Lost(loss())));
}

#[test]
fn k17_an_entry_that_waits_for_a_pinned_member_that_left_waits_no_more() {
  // Where the team's streams rest with their members, a state that an entry waits for rests with
  // its member, and goes with it.
  let mut table = Table::with(MobilityKind::Pinned, None, &[M0, M1]);
  // An ended stream that waits for m0 to drop its state.
  assert_eq!(table.look(K, None, false), opened(S0));
  table.commit(S0);
  assert!(table.assign(S0, M0));
  assert_eq!(table.look(K, None, true), existing(S0));
  assert_eq!(table.look(K, None, false), opened(S1));
  table.settle(S0);
  assert_eq!(
    table.settled(S0, true, Some(M0)).actions,
    [close(S0, Ended, Dropper::Member(M0))]
  );
  // A tombstone that waits so.
  assert_eq!(table.look(Q, None, false), opened(S2));
  table.commit(S2);
  assert!(table.assign(S2, M0));
  assert_eq!(
    table.interrupt(S2, Withdrawn, Some(M0)).actions,
    [close(S2, Withdrawn, Dropper::Member(M0))]
  );
  let (moved, step) = table.left(M0, None, &lost());
  assert_eq!(moved, Reassignment::new(M0, 0, 0));
  assert_eq!(step.actions, [promote(S1)]);
  assert_eq!(step.removed.queues(), 2);
  assert_eq!(table.streams.tombstones(), 1);
  assert_eq!(table.streams.member(S2), None);
  assert_eq!(table.look(Q, None, false), refused(Withdrawn));
}

#[test]
fn k17_a_stops_outcome_leaves_no_tombstone() {
  let stopped = Unanswered::Stopped(Stopping::Graceful);
  let mut table = Table::new();
  assert_eq!(table.look(K, None, false), opened(S0));
  table.commit(S0);
  assert!(table.assign(S0, M0));
  let (moved, step) = table.left(M0, Some(Hold::State(S0)), &stopped);
  assert_eq!(moved, Reassignment::new(M0, 0, 1));
  assert_eq!(step.actions, [closed(S0, stopped.clone(), Nobody)]);
  assert_eq!(table.streams.tombstones(), 0);
  assert_eq!(table.streams.tracked_keys(), 0);

  // A pinned stream that is not in the member's hands is dealt with so too.
  let mut table = Table::with(MobilityKind::Pinned, None, &[M0, M1]);
  assert_eq!(table.look(K, None, false), opened(S0));
  table.commit(S0);
  assert!(table.assign(S0, M0));
  let (moved, step) = table.left(M0, None, &stopped);
  assert_eq!(moved, Reassignment::new(M0, 0, 1));
  assert_eq!(step.actions, [closed(S0, stopped, Nobody)]);
  assert_eq!(table.streams.tombstones(), 0);
  assert_eq!(table.streams.tracked_keys(), 0);
}

#[test]
fn k17_a_member_that_never_stood_moves_nothing_and_raises_its_places_floor() {
  let mut table = Table::new();
  assert_eq!(table.look(K, None, false), opened(S0));
  table.commit(S0);
  assert!(table.assign(S0, M0));
  let (moved, step) = table.left(member(0, 1), Some(Hold::State(S0)), &lost());
  assert_eq!(moved, Reassignment::new(member(0, 1), 0, 0));
  assert!(step.removed.is_empty());
  quiet(step);
  assert_eq!(table.streams.member(S0), Some(M0));
  assert_eq!(
    table.probe(S0).calls(),
    [Call::Admit, Call::SetMember(Some(M0))]
  );
  // Generation 0 still stood, and leaves now; generation 1 is below its place's floor.
  let (moved, step) = table.left(M0, None, &lost());
  assert_eq!(moved, Reassignment::new(M0, 1, 0));
  quiet(step);
  table.streams.enlisted(member(0, 1));
  table.streams.enlisted(member(0, 2));
  table.streams.audit();
  assert!(!table.assign(S0, member(0, 1)));
  assert!(table.assign(S0, member(0, 2)));
}

#[test]
fn enlisted_drops_a_generation_below_its_places_floor() {
  let mut table = Table::new();
  let (moved, step) = table.left(M0, None, &lost());
  assert_eq!(moved, Reassignment::new(M0, 0, 0));
  quiet(step);
  table.streams.enlisted(M0);
  table.streams.audit();
  assert_eq!(table.placed(K, 0), opened(S0));
  assert_eq!(table.probe(S0).opening().member, None);
  table.streams.enlisted(member(0, 1));
  table.streams.audit();
  assert_eq!(table.placed(Q, 0), opened(S1));
  assert_eq!(table.probe(S1).opening().member, Some(member(0, 1)));
}

#[test]
fn p27_a_sealed_stream_lent_to_a_member_that_left_leaves_at_once() {
  let mut table = Table::new();
  assert_eq!(table.look(K, None, false), opened(S0));
  table.commit(S0);
  assert!(table.assign(S0, M0));
  assert_eq!(table.look(K, None, true), existing(S0));
  assert_eq!(table.look(K, None, false), opened(S1));
  assert!(table.probe(S1).opening().waits);
  table.settle(S0);
  let (moved, step) = table.left(M0, Some(Hold::State(S0)), &Unanswered::Blamed(loss()));
  assert_eq!(moved, Reassignment::new(M0, 0, 1));
  assert_eq!(step.actions, [close(S0, Lost(loss()), Nobody), promote(S1)]);
}

#[test]
fn p27_a_pinned_stream_of_a_member_lost_in_another_turn_leaves_at_once() {
  let mut table = Table::with(MobilityKind::Pinned, None, &[M0, M1]);
  assert_eq!(table.look(K, None, false), opened(S0));
  table.commit(S0);
  assert!(table.assign(S0, M0));
  assert_eq!(table.look(K, None, true), existing(S0));
  assert_eq!(table.look(K, None, false), opened(S1));
  assert_eq!(table.look(Q, None, false), opened(S2));
  table.commit(S2);
  assert!(table.assign(S2, M0));
  let (moved, step) = table.left(M0, Some(Hold::State(S2)), &Unanswered::Blamed(loss()));
  assert_eq!(moved, Reassignment::new(M0, 0, 2));
  assert_eq!(
    step.actions,
    [
      close(S0, Lost(loss()), Nobody),
      promote(S1),
      close(S2, Lost(loss()), Nobody)
    ]
  );
  assert_eq!(table.look(Q, None, false), refused(Lost(loss())));
}

/// Three streams of m0's, each committed: S1 reads ready, and S2 does not.
fn three_of_m0s() -> Table {
  let mut table = Table::new();
  for (key, id) in [(K, S0), (Q, S1), (R, S2)] {
    assert_eq!(table.look(key, None, false), opened(id));
    table.commit(id);
    assert!(table.assign(id, M0));
  }
  table.probe(S1).set_ready(true);
  table
}

#[test]
fn p9_a_member_that_left_hands_its_resting_streams_off() {
  let mut table = three_of_m0s();
  let (moved, step) = table.left(M0, Some(Hold::State(S0)), &lost());
  assert_eq!(moved, Reassignment::new(M0, 2, 1));
  assert_eq!(step.actions, [close(S0, Lost(loss()), Nobody), list(S1)]);
  assert_eq!(table.streams.member(S1), None);
  assert_eq!(table.streams.member(S2), None);
  assert!(!table.assign(S1, M0));
  assert!(table.assign(S1, M1));
}

#[test]
fn p13_a_stream_that_is_handed_off_is_told_that_it_has_no_member() {
  let mut table = three_of_m0s();
  table.probe(S1).calls();
  let (moved, step) = table.left(M0, Some(Hold::State(S0)), &lost());
  assert_eq!(moved, Reassignment::new(M0, 2, 1));
  assert_eq!(step.actions.len(), 2);
  assert_eq!(table.probe(S1).told_member(), None);
  assert_eq!(table.probe(S2).told_member(), None);
  let calls = table.probe(S1).calls();
  let told = calls.iter().position(|call| *call == Call::SetMember(None));
  let read = calls.iter().position(|call| *call == Call::IsReady);
  assert!(
    matches!((told, read), (Some(told), Some(read)) if told < read),
    "{calls:?}"
  );
}

/// Four streams of m0's, each committed: S0 and S1 read ready, S2 does not, and S3's state is out
/// with m0.
fn four_of_m0s() -> Table {
  let mut table = Table::new();
  for (key, id) in [(K, S0), (Q, S1), (R, S2), (U, S3)] {
    assert_eq!(table.look(key, None, false), opened(id));
    table.commit(id);
    assert!(table.assign(id, M0));
  }
  table.probe(S0).set_ready(true);
  table.probe(S1).set_ready(true);
  table.probe(S3).set_out(true);
  table
}

#[test]
fn p9_a_pass_hands_a_starved_members_streams_off() {
  let mut table = four_of_m0s();
  let (moved, step) = table.passed_over(M0, Some(Hold::State(S3)));
  assert_eq!(moved, Reassignment::new(M0, 3, 0));
  assert_eq!(step.actions, [list(S0), list(S1)]);
  assert_eq!(table.streams.member(S0), None);
  // Nothing is repeated.
  let (moved, step) = table.passed_over(M0, Some(Hold::State(S3)));
  assert_eq!(moved, Reassignment::new(M0, 0, 0));
  quiet(step);
}

#[test]
fn p9_a_pass_hands_off_an_idle_stream_too() {
  let mut table = four_of_m0s();
  let (moved, step) = table.passed_over(M0, Some(Hold::State(S3)));
  assert_eq!(moved, Reassignment::new(M0, 3, 0));
  assert_eq!(table.streams.member(S2), None);
  assert_eq!(table.probe(S2).told_member(), None);
  assert!(!step.actions.contains(&list(S2)));
}

#[test]
fn p9_a_pass_lists_every_ready_stream_that_it_hands_off() {
  let mut table = four_of_m0s();
  table.probe(S3).calls();
  let (moved, step) = table.passed_over(M0, Some(Hold::State(S3)));
  assert_eq!(moved, Reassignment::new(M0, 3, 0));
  assert_eq!(step.actions, [list(S0), list(S1)]);
  assert_eq!(table.streams.member(S3), Some(M0));
  assert!(table.probe(S3).calls().is_empty());
}

/// One stream of m0's, S0, committed, which reads ready, in a team whose streams rest as
/// `mobility` says.
fn one_of_m0s(mobility: MobilityKind) -> Table {
  let mut table = Table::with(mobility, None, &[M0, M1]);
  assert_eq!(table.look(K, None, false), opened(S0));
  table.commit(S0);
  assert!(table.assign(S0, M0));
  table.probe(S0).set_ready(true);
  table.probe(S0).calls();
  table
}

#[test]
fn k21_clears_a_streams_member_before_it_reads_its_readiness() {
  let mut table = one_of_m0s(MobilityKind::Movable);
  let (moved, step) = table.passed_over(M0, None);
  assert_eq!(moved, Reassignment::new(M0, 1, 0));
  assert_eq!(step.actions, [list(S0)]);
  assert_eq!(table.probe(S0).calls(), [Call::HandOff(M0), Call::IsReady]);
}

#[test]
fn k21_leaves_a_stream_whose_state_is_out() {
  let mut table = one_of_m0s(MobilityKind::Movable);
  table.probe(S0).set_out(true);
  let (moved, step) = table.passed_over(M0, None);
  assert_eq!(moved, Reassignment::new(M0, 0, 0));
  quiet(step);
  assert_eq!(table.streams.member(S0), Some(M0));
  assert_eq!(table.probe(S0).calls(), [Call::HandOff(M0)]);
}

#[test]
fn k21_leaves_a_pinned_stream() {
  let mut table = one_of_m0s(MobilityKind::Pinned);
  let (moved, step) = table.passed_over(M0, None);
  assert_eq!(moved, Reassignment::new(M0, 0, 0));
  quiet(step);
  assert!(table.probe(S0).calls().is_empty());
  assert_eq!(table.streams.member(S0), Some(M0));
}

#[test]
fn k21_changes_nothing_for_a_member_that_does_not_stand() {
  let mut table = one_of_m0s(MobilityKind::Movable);
  let (moved, step) = table.passed_over(member(0, 1), None);
  assert_eq!(moved, Reassignment::new(member(0, 1), 0, 0));
  quiet(step);
  assert!(table.probe(S0).calls().is_empty());
  assert_eq!(table.streams.member(S0), Some(M0));
  // Nor is the generation that stands marked: a placer's answer for it is still taken.
  assert_eq!(table.placed(Q, 0), opened(S1));
  assert_eq!(table.probe(S1).opening().member, Some(M0));
}

#[test]
fn k8_a_placement_on_a_member_that_was_passed_over_falls_back_to_pull() {
  let mut table = Table::new();
  assert_eq!(table.placed(K, 0), opened(S0));
  assert_eq!(table.probe(S0).opening().member, Some(M0));
  let (moved, step) = table.passed_over(M0, None);
  assert_eq!(moved, Reassignment::new(M0, 1, 0));
  quiet(step);
  assert_eq!(table.placed(Q, 0), opened(S1));
  assert_eq!(table.probe(S1).opening().member, None);
  // Taking a stream clears the mark.
  assert!(table.assign(S1, M0));
  assert_eq!(table.placed(R, 0), opened(S2));
  assert_eq!(table.probe(S2).opening().member, Some(M0));
  let (moved, step) = table.left(M0, None, &lost());
  assert_eq!(moved, Reassignment::new(M0, 2, 0));
  quiet(step);
  assert_eq!(table.placed(U, 0), opened(S3));
  assert_eq!(table.probe(S3).opening().member, None);
  // A generation built after it starts with no mark.
  table.streams.enlisted(member(0, 1));
  table.streams.audit();
  assert_eq!(table.placed(V, 0), opened(S4));
  assert_eq!(table.probe(S4).opening().member, Some(member(0, 1)));
}

#[test]
fn k20_a_sweep_interrupts_every_stream_and_promotes_nothing() {
  let stopped = Unanswered::Stopped(Stopping::Aborting);
  let mut table = Table::new();
  assert_eq!(table.look(K, None, false), opened(S0));
  table.commit(S0);
  assert!(table.assign(S0, M0));
  assert_eq!(table.look(K, None, true), existing(S0));
  assert_eq!(table.look(K, None, false), opened(S1));
  assert_eq!(table.look(Q, None, true), opened(S2));
  table.commit(S2);
  assert!(table.assign(S2, M0));
  assert_eq!(
    table.settled(S2, true, None).actions,
    [close(S2, Ended, Anyone)]
  );
  let step = table.swept(stopped.clone());
  assert_eq!(
    step.actions,
    [
      closed(S0, stopped.clone(), Dropper::Sweep),
      closed(S1, stopped.clone(), Dropper::Sweep),
      closed(S2, stopped.clone(), Dropper::Sweep)
    ]
  );
  assert_eq!(table.streams.open_streams(), 0);
  assert_eq!(table.streams.tracked_keys(), 0);
  assert_eq!(table.look(K, None, false), Lookup::Refused(stopped.clone()));
  let (found, step) = table.give_up(K, None);
  assert!(!found);
  quiet(step);
  assert!(!table.assign(S1, M0));
  quiet(table.settled(S0, true, None));
  quiet(table.ended(S2, M0));
  quiet(table.swept(stopped));
}

#[test]
fn closing_refuses_every_lookup_and_answers_every_open_stream() {
  let graceful = Unanswered::Stopped(Stopping::Graceful);
  let aborting = Unanswered::Stopped(Stopping::Aborting);
  let mut table = Table::new();
  // K's stream is worked by m0; R's has ended, and waits for its state's drop; Q's holds a reserve
  // alone; and U's was placed on m1, and waits for none.
  assert_eq!(table.look(K, None, false), opened(S0));
  table.commit(S0);
  assert!(table.assign(S0, M0));
  assert_eq!(table.look(K, None, true), existing(S0));
  assert_eq!(table.look(R, None, true), opened(S1));
  table.commit(S1);
  assert!(table.assign(S1, M1));
  assert_eq!(
    table.settled(S1, true, None).actions,
    [close(S1, Ended, Anyone)]
  );
  assert_eq!(table.look(Q, None, false), opened(S2));
  assert_eq!(table.placed(U, 1), opened(S3));
  table.commit(S3);

  let open = [Probe::of(S0), Probe::of(S2), Probe::of(S3)];
  assert_eq!(table.closing(graceful.clone()), open);
  // The first outcome stands, for a key that has a stream and for one that has none.
  assert_eq!(table.closing(aborting.clone()), open);
  for (key, ends) in [(Q, false), (Q, true), (V, false)] {
    assert_eq!(
      table.look(key, None, ends),
      Lookup::Refused(graceful.clone())
    );
  }
  assert_eq!(table.opener, 4);
  assert_eq!(table.probe(S2).pending(), 1);

  // Every other door answers as before.
  table.settle(S0);
  assert_eq!(
    table.settled(S0, true, Some(M0)).actions,
    [close(S0, Ended, Dropper::Member(M0))]
  );
  quiet(table.ended(S0, M0));
  quiet(table.ended(S1, M0));
  assert_eq!(table.dropped(S2, false).actions, [close(S2, Ended, Nobody)]);
  let (moved, step) = table.left(M1, None, &lost());
  assert_eq!(moved, Reassignment::new(M1, 1, 0));
  quiet(step);
  assert_eq!(table.streams.queues(), [Probe::of(S3)]);

  // The sweep's outcome comes before the closing's, and a later closing changes nothing.
  assert_eq!(
    table.swept(aborting.clone()).actions,
    [closed(S3, aborting.clone(), Dropper::Sweep)]
  );
  assert!(table.closing(graceful).is_empty());
  assert_eq!(table.look(K, None, false), Lookup::Refused(aborting));
}

#[test]
fn a_places_count_is_its_members_open_streams() {
  // The audit counts again after each door.
  let mut table = Table::new();
  let [first, second] = [0, 1].map(MemberIndex::new);
  assert_eq!(table.streams.standing(), [first, second]);
  assert_eq!(table.open_streams_of(0), Some(0));
  // An index past the width, where nobody stands.
  assert_eq!(table.open_streams_of(2), None);

  // One stream placed on m0, and one that m0 takes.
  assert_eq!(table.placed(K, 0), opened(S0));
  assert_eq!(table.open_streams_of(0), Some(1));
  assert_eq!(table.look(Q, None, true), opened(S1));
  table.commit(S1);
  assert!(table.assign(S1, M0));
  assert_eq!(table.open_streams_of(0), Some(2));
  assert_eq!(table.open_streams_of(1), Some(0));

  // An ended stream is not open, though its state is still to be dropped.
  assert_eq!(
    table.settled(S1, true, Some(M0)).actions,
    [close(S1, Ended, Dropper::Member(M0))]
  );
  assert_eq!(table.open_streams_of(0), Some(1));
  // A stream that leaves at once is not open either.
  assert_eq!(table.placed(R, 0), opened(S2));
  assert_eq!(table.open_streams_of(0), Some(2));
  assert_eq!(table.dropped(S2, false).actions, [close(S2, Ended, Nobody)]);
  assert_eq!(table.open_streams_of(0), Some(1));

  // A pass hands S0 off, and m1 takes it.
  let (moved, step) = table.passed_over(M0, None);
  assert_eq!(moved, Reassignment::new(M0, 1, 0));
  quiet(step);
  assert_eq!(table.open_streams_of(0), Some(0));
  assert!(table.assign(S0, M1));
  assert_eq!(table.open_streams_of(1), Some(1));

  // m1 leaves, and the next generation at its place starts with none.
  let (moved, step) = table.left(M1, None, &lost());
  assert_eq!(moved, Reassignment::new(M1, 1, 0));
  quiet(step);
  assert_eq!(table.open_streams_of(1), None);
  assert_eq!(table.streams.standing(), [first]);
  table.streams.enlisted(member(1, 1));
  table.streams.audit();
  assert_eq!(table.open_streams_of(1), Some(0));
  assert_eq!(table.streams.standing(), [first, second]);

  // A sweep leaves no stream open.
  assert!(table.assign(S0, M0));
  drop(table.swept(Unanswered::Stopped(Stopping::Aborting)));
  assert_eq!(table.open_streams_of(0), Some(0));
}

#[test]
fn k20_a_swept_table_refuses_every_lookup_with_its_outcome_and_changes_nothing() {
  let stopped = Unanswered::Stopped(Stopping::Graceful);
  let mut table = Table::new();
  table.unopened = true;
  assert_eq!(table.look(K, Some(B1), false), refused(Unopened));
  table.unopened = false;
  assert_eq!(table.look(Q, Some(B1), false), opened(S1));
  let step = table.swept(stopped.clone());
  // The tombstone waits for no drop, and keeps no handle: there is nothing of it to collect.
  assert_eq!(step.actions, [closed(S1, stopped.clone(), Dropper::Sweep)]);
  assert_eq!(step.removed.keys(), 2);
  assert!(table.probe(S1).is_closed());
  assert_eq!(table.streams.tombstones(), 0);
  assert_eq!(table.look(R, None, false), Lookup::Refused(stopped.clone()));
  assert_eq!(table.opener, 2);
  quiet(table.dropped(S1, false));
  quiet(table.interrupt(S1, Withdrawn, None));
  let (ended, step) = table.release(&[B1]);
  assert_eq!(ended, 0);
  quiet(step);
  let (moved, step) = table.left(M0, None, &lost());
  assert_eq!(moved, Reassignment::new(M0, 0, 0));
  quiet(step);
  let (moved, step) = table.passed_over(M1, None);
  assert_eq!(moved, Reassignment::new(M1, 0, 0));
  quiet(step);
  assert!(table.streams.scopes().as_slice().is_empty());
  assert!(table.streams.stands(M0));
  table.streams.set_max_streams(NonZeroUsize::new(1));
  assert_eq!(table.streams.max_streams, None);
}

/// One step of the table's property, drawn as three numbers: its kind, a selector, and a number.
type Draw = (u8, u8, u64);

/// What the property's driver holds of one stream: the reserves it took, each with whether it
/// ends the stream; and the items it committed and has not seen settled, in order, each with
/// whether it is the stream's last.
#[derive(Debug, Default)]
struct Held {
  reserves: Vec<bool>,
  items: VecDeque<bool>,
}

/// The `number`th of `ids`, counted round; none where there is none.
fn pick(ids: Vec<StreamId>, number: u64) -> Option<StreamId> {
  if ids.is_empty() {
    return None;
  }
  ids.get((number % ids.len() as u64) as usize).copied()
}

/// The property's driver: a table and its twin, fed the same doors over probes of their own; what
/// it holds of each stream; and what it has seen.
struct Drive {
  table: Table,
  twin: Table,
  held: BTreeMap<StreamId, Held>,
  /// At each place, the generation that stands there, or that stood there last.
  generations: [u64; 2],
  /// The streams announced as open: by an opening that did not wait, or by a promotion.
  announced: BTreeSet<StreamId>,
  /// The streams whose queue a door collected, other than a sweep.
  collected: BTreeSet<StreamId>,
  /// The ended streams listed for whoever is free to drop their state.
  listed_ended: BTreeSet<StreamId>,
  /// The scopes whose release the table remembers, the oldest first: [`REMEMBERED`] at most.
  released: VecDeque<u64>,
  /// The first closing's outcome, once the table is closing.
  closing: Option<Unanswered<Infallible>>,
  /// The sweep's outcome, once the table is swept.
  swept: Option<Unanswered<Infallible>>,
}

/// How many released scopes the property's tables remember: fewer than the three it draws.
const REMEMBERED: usize = 2;

impl Drive {
  fn new(mobility: MobilityKind) -> Self {
    Self {
      table: Table::with(mobility, None, &[M0, M1]).remembering(REMEMBERED),
      twin: Table::with(mobility, None, &[M0, M1]).remembering(REMEMBERED),
      held: BTreeMap::new(),
      generations: [0; 2],
      announced: BTreeSet::new(),
      collected: BTreeSet::new(),
      listed_ended: BTreeSet::new(),
      released: VecDeque::new(),
      closing: None,
      swept: None,
    }
  }

  /// Both tables' probes of `id`: the driver's half that takes no lock acts on both.
  fn probes(&self, id: StreamId) -> [&Probe; 2] {
    [self.table.probe(id), self.twin.probe(id)]
  }

  /// The member at the place that `selector` names: the generation that stands there, or that
  /// stood there last.
  fn member_at(&self, selector: u8) -> Member {
    let index = selector % 2;
    member(u32::from(index), self.generations[usize::from(index)])
  }

  /// The streams of which the driver holds an item, where `items` says so, or a reserve.
  fn holding(&self, items: bool) -> Vec<StreamId> {
    self
      .held
      .iter()
      .filter(|(_, held)| {
        if items {
          !held.items.is_empty()
        } else {
          !held.reserves.is_empty()
        }
      })
      .map(|(&id, _)| id)
      .collect()
  }

  /// What `member` has of a stream in its hands: nothing; the state of one of its own streams; or
  /// an item of one.
  fn hold(&self, member: Member, selector: u8, number: u64) -> Option<Hold> {
    let own = self
      .table
      .streams
      .entries
      .iter()
      .filter(|(_, record)| record.member == Some(member))
      .map(|(&id, _)| id)
      .collect();
    let id = pick(own, number)?;
    match selector % 3 {
      0 => None,
      1 => Some(Hold::State(id)),
      _ => Some(Hold::Item(id)),
    }
  }

  /// Reads one door's steps from the two tables: they are the same; a door after the sweep leaves
  /// nothing; and what the actions announce, and collect, is kept.
  fn step(
    &mut self,
    step: &Deferred<u64, u64, Probe>,
    twin: &Deferred<u64, u64, Probe>,
    sweep: bool,
  ) {
    assert_eq!(step.actions, twin.actions);
    assert_eq!(
      (
        step.removed.keys(),
        step.removed.scopes(),
        step.removed.queues()
      ),
      (
        twin.removed.keys(),
        twin.removed.scopes(),
        twin.removed.queues()
      )
    );
    if self.swept.is_some() {
      assert!(
        step.actions.is_empty() && step.removed.is_empty(),
        "a door after the sweep: {:?}",
        step.actions
      );
    }
    for action in &step.actions {
      match action {
        Action::Promote(queue) => {
          self.announced.insert(queue.opening().id);
        }
        Action::Close { queue, .. } => {
          let id = queue.opening().id;
          if !sweep {
            assert!(
              self.collected.insert(id),
              "{id:?}'s queue is collected twice"
            );
          }
          // What its queue held is settled with it.
          if let Some(held) = self.held.get_mut(&id) {
            held.items.clear();
          }
        }
        Action::List(_) => {}
        Action::ListEnded(cells) => {
          // Its queue was collected by an earlier `Close`, and it is listed so once.
          let id = cells.opening().id;
          assert!(
            self.collected.contains(&id),
            "{id:?} is listed as ended before its queue was collected"
          );
          assert!(
            self.listed_ended.insert(id),
            "{id:?} is listed as ended twice"
          );
        }
      }
    }
  }

  fn lookup(&mut self, selector: u8, number: u64) {
    let key = u64::from(selector % 3) + 1;
    let scope = Some(u64::from(selector / 3 % 4)).filter(|&scope| scope > 0);
    let ends = number.is_multiple_of(4);
    let placed = Some((number / 4 % 5) as u32).filter(|&index| index < 3);
    let unopened = (number / 32).is_multiple_of(8);
    let before = self.table.streams.open_streams();
    let most = self.table.streams.max_streams;
    let next = self.table.streams.next;
    let calls = self.table.opener;
    let counts: Vec<(StreamId, usize)> = self
      .table
      .probes
      .iter()
      .map(|(&id, probe)| (id, probe.pending()))
      .collect();
    self.table.unopened = unopened;
    self.twin.unopened = unopened;
    let (lookup, step) = self.table.lookup(key, scope, ends, placed);
    let (twin_lookup, twin) = self.twin.lookup(key, scope, ends, placed);
    assert_eq!(lookup, twin_lookup);
    self.step(&step, &twin, false);
    // An id is spent exactly where the opener is called, or where an entry takes it.
    let called = self.table.opener - calls;
    assert!(called <= 1, "the opener was called {called} times");
    let entered =
      next.is_some_and(|count| self.table.streams.entries.contains_key(&StreamId(count)));
    let spent = if called == 1 || entered {
      next.and_then(|count| count.checked_add(1))
    } else {
      next
    };
    assert_eq!(self.table.streams.next, spent, "the next id");
    if let Some(outcome) = self.swept.as_ref().or(self.closing.as_ref()) {
      assert_eq!(lookup, Lookup::Refused(outcome.clone()));
    } else if scope.is_some_and(|scope| self.released.contains(&scope)) {
      // Whatever the key: superseded where the key has seen a later scope, and released otherwise.
      assert!(
        lookup == refused(Released) || lookup == refused(Superseded),
        "{scope:?} is released, and an item of it is {lookup:?}"
      );
    }
    // The queues that the door collected before its opening: a later scope interrupts its key's
    // newest stream first, unless that stream is sealed `Last`. Each is one stream fewer that holds
    // a queue.
    let collected = step
      .actions
      .iter()
      .filter(|action| matches!(action, Action::Close { .. }))
      .count();
    let added = usize::from(matches!(lookup, Lookup::Opened { .. }));
    assert_eq!(
      self.table.streams.open_streams() + collected,
      before + added,
      "the streams that hold a queue"
    );
    let joined = match lookup {
      Lookup::Existing { id, .. } => Some(id),
      Lookup::Opened { id, .. } => {
        // No stream opens where as many as `max_streams` hold a queue when it opens.
        let holding = before - collected;
        assert!(
          most.is_none_or(|most| holding < most.get()),
          "{id:?} opened beside {holding} streams"
        );
        assert_eq!(self.table.probe(id).pending(), 1);
        if !self.table.probe(id).opening().waits {
          self.announced.insert(id);
        }
        Some(id)
      }
      Lookup::Refused(_) => None,
    };
    // A reserve is counted on its own stream, and on no other.
    for (id, count) in counts {
      assert_eq!(
        self.table.probe(id).pending(),
        count + usize::from(joined == Some(id)),
        "{id:?}'s count"
      );
    }
    if let Some(id) = joined {
      self.held.entry(id).or_default().reserves.push(ends);
    }
  }

  /// An item is committed on a stream that the driver holds a reserve of. Where its queue was
  /// closed meanwhile, the reserve is dropped unsent instead.
  fn commit(&mut self, number: u64) {
    let Some(id) = pick(self.holding(false), number) else {
      return;
    };
    if self.table.probe(id).is_closed() {
      self.drop_reserve(id);
      return;
    }
    let held = self.held.entry(id).or_default();
    let ends = held.reserves.pop().unwrap_or(false);
    held.items.push_back(ends);
    for probe in self.probes(id) {
      probe.commit();
      probe.set_ready(true);
    }
  }

  /// A reserve that the driver holds is dropped unsent.
  fn drop_one(&mut self, number: u64) {
    if let Some(id) = pick(self.holding(false), number) {
      self.drop_reserve(id);
    }
  }

  /// A reserve of `id` is dropped unsent: its count is lowered, and the table is told.
  fn drop_reserve(&mut self, id: StreamId) {
    let Some(ends) = self.held.get_mut(&id).and_then(|held| held.reserves.pop()) else {
      return;
    };
    let step = self.table.dropped(id, ends);
    let twin = self.twin.dropped(id, ends);
    self.step(&step, &twin, false);
  }

  /// An item of a stream is settled, in its member's turn or in nobody's: its count is lowered,
  /// and the table is told.
  fn settle(&mut self, selector: u8, number: u64) {
    let Some(id) = pick(self.holding(true), number) else {
      return;
    };
    let Some(last) = self
      .held
      .get_mut(&id)
      .and_then(|held| held.items.pop_front())
    else {
      return;
    };
    if self.held.get(&id).is_some_and(|held| held.items.is_empty()) {
      for probe in self.probes(id) {
        probe.set_ready(false);
      }
    }
    let by = if selector.is_multiple_of(2) {
      self.table.streams.member(id)
    } else {
      None
    };
    let step = self.table.settled(id, last, by);
    let twin = self.twin.settled(id, last, by);
    self.step(&step, &twin, false);
  }

  fn give_up(&mut self, selector: u8) {
    let key = u64::from(selector % 3) + 1;
    let scope = Some(u64::from(selector / 3 % 4)).filter(|&scope| scope > 0);
    let (found, step) = self.table.give_up(key, scope);
    let (twin_found, twin) = self.twin.give_up(key, scope);
    assert_eq!(found, twin_found);
    assert!(self.swept.is_none() || !found);
    self.step(&step, &twin, false);
  }

  fn release(&mut self, selector: u8) {
    let scopes: Vec<u64> = (1..=3)
      .filter(|&scope| (selector >> (scope - 1)) & 1 == 1)
      .collect();
    // A release covers what the table knows; a scope that is released again keeps its place.
    let known = self.table.streams.scopes();
    for scope in known
      .as_slice()
      .iter()
      .filter(|&scope| scopes.contains(scope))
    {
      if !self.released.contains(scope) {
        self.released.push_back(*scope);
      }
    }
    while self.released.len() > REMEMBERED {
      self.released.pop_front();
    }
    let (ended, step) = self.table.release(&scopes);
    let (twin_ended, twin) = self.twin.release(&scopes);
    assert_eq!(ended, twin_ended);
    assert!(self.swept.is_none() || ended == 0);
    self.step(&step, &twin, false);
  }

  fn interrupt(&mut self, selector: u8, number: u64) {
    let id = StreamId(number % 32);
    let cause = match selector % 3 {
      0 => Withdrawn,
      1 => Quarantined(loss()),
      _ => Unopened,
    };
    let by = if (selector / 3).is_multiple_of(2) {
      self.table.streams.member(id)
    } else {
      None
    };
    let step = self.table.interrupt(id, cause.clone(), by);
    let twin = self.twin.interrupt(id, cause, by);
    self.step(&step, &twin, false);
  }

  fn ended(&mut self, selector: u8, number: u64) {
    let id = StreamId(number % 32);
    let by = self.member_at(selector);
    let step = self.table.ended(id, by);
    let twin = self.twin.ended(id, by);
    self.step(&step, &twin, false);
  }

  fn assign(&mut self, selector: u8, number: u64) {
    let id = StreamId(number % 32);
    let current = self.member_at(selector);
    let member = if selector / 2 % 3 == 2 {
      member(current.index().get(), current.generation().get() + 1)
    } else {
      current
    };
    let had = self.table.streams.member(id);
    let stood = self.table.streams.stands(member);
    let assigned = self.table.assign(id, member);
    assert_eq!(assigned, self.twin.assign(id, member));
    // A stream is taken only where it had no member, and only by a member that stands.
    assert!(
      !assigned || (had.is_none() && stood),
      "{id:?} was assigned to {member:?}"
    );
    assert!(self.swept.is_none() || !assigned);
  }

  /// The next generation of a member's place is enlisted: it stands where the one before it left.
  fn enlisted(&mut self, selector: u8) {
    let index = selector % 2;
    let next = member(u32::from(index), self.generations[usize::from(index)] + 1);
    for table in [&mut self.table, &mut self.twin] {
      table.streams.enlisted(next);
      table.streams.audit();
    }
    let stands = self.table.streams.stands(next);
    assert_eq!(stands, self.twin.streams.stands(next));
    if stands {
      self.generations[usize::from(index)] += 1;
    }
  }

  fn left(&mut self, selector: u8, number: u64) {
    let member = self.member_at(selector);
    let hold = self.hold(member, selector / 2, number);
    let outcome = match selector / 8 % 3 {
      0 => lost(),
      1 => Unanswered::Blamed(loss()),
      _ => Unanswered::Stopped(Stopping::Graceful),
    };
    let (moved, step) = self.table.left(member, hold, &outcome);
    let (twin_moved, twin) = self.twin.left(member, hold, &outcome);
    assert_eq!(moved, twin_moved);
    if self.swept.is_some() {
      assert_eq!(moved, Reassignment::new(member, 0, 0));
    }
    self.step(&step, &twin, false);
  }

  fn passed_over(&mut self, selector: u8, number: u64) {
    let member = self.member_at(selector);
    let hold = self.hold(member, selector / 2, number);
    let (moved, step) = self.table.passed_over(member, hold);
    let (twin_moved, twin) = self.twin.passed_over(member, hold);
    assert_eq!(moved, twin_moved);
    if self.swept.is_some() {
      assert_eq!(moved, Reassignment::new(member, 0, 0));
    }
    self.step(&step, &twin, false);
  }

  fn max_streams(&mut self, number: u64) {
    let most = NonZeroUsize::new((number % 4) as usize);
    self.table.streams.set_max_streams(most);
    self.twin.streams.set_max_streams(most);
  }

  /// A stream's state is taken out by its member, or checked back in.
  fn rest(&mut self, selector: u8, number: u64) {
    if let Some(id) = pick(self.table.probes.keys().copied().collect(), number) {
      for probe in self.probes(id) {
        probe.set_out(selector.is_multiple_of(2));
      }
    }
  }

  /// A graceful stop: every open stream's handle is answered, in the order of the ids.
  fn closing(&mut self, selector: u8) {
    let outcome = Unanswered::Stopped(if selector.is_multiple_of(2) {
      Stopping::Graceful
    } else {
      Stopping::Aborting
    });
    let queues = self.table.closing(outcome.clone());
    assert_eq!(queues, self.twin.closing(outcome.clone()));
    let ids: Vec<StreamId> = queues.iter().map(|queue| queue.opening().id).collect();
    let open: Vec<StreamId> = self
      .table
      .streams
      .entries
      .iter()
      .filter(|(_, record)| matches!(record.kind, Kind::Stream { .. }))
      .map(|(&id, _)| id)
      .collect();
    assert_eq!(ids, open);
    if self.swept.is_none() {
      self.closing.get_or_insert(outcome);
    }
  }

  fn sweep(&mut self) {
    let outcome = Unanswered::Stopped(Stopping::Aborting);
    let step = self.table.swept(outcome.clone());
    let twin = self.twin.swept(outcome.clone());
    self.step(&step, &twin, true);
    assert_eq!(
      (
        self.table.streams.open_streams(),
        self.table.streams.tombstones(),
        self.table.streams.tracked_keys()
      ),
      (0, 0, 0)
    );
    self.swept.get_or_insert(outcome);
  }

  /// Reads what holds after every step: each entry's cells were told the member that the table
  /// keeps for it; and the first entry of each line, where it is a stream, was announced as open.
  fn read(&self) {
    for table in [&self.table, &self.twin] {
      for (id, probe) in &table.probes {
        if table.streams.entries.contains_key(id) {
          assert_eq!(
            probe.told_member(),
            table.streams.member(*id),
            "{id:?}'s member"
          );
        }
      }
    }
    let fronts = self.table.streams.fronts();
    for id in &fronts {
      assert!(
        self.announced.contains(id),
        "{id:?} is first in its line, and was never announced"
      );
    }
    assert_eq!(fronts, self.twin.streams.fronts());
  }
}

/// Drives a table of `mobility`, and its twin, through `draws`, and reads the laws after each.
fn drive(mobility: MobilityKind, draws: &[Draw]) {
  let mut drive = Drive::new(mobility);
  for &(kind, selector, number) in draws {
    match kind {
      0..=7 => drive.lookup(selector, number),
      8..=10 => drive.commit(number),
      11..=12 => drive.drop_one(number),
      13..=15 => drive.settle(selector, number),
      16 => drive.give_up(selector),
      17 => drive.release(selector),
      18 => drive.interrupt(selector, number),
      19 => drive.ended(selector, number),
      20..=21 => drive.assign(selector, number),
      22 => drive.enlisted(selector),
      23 => drive.left(selector, number),
      24 => drive.passed_over(selector, number),
      25 => drive.max_streams(number),
      26 => drive.rest(selector, number),
      // A graceful stop, now and then.
      27 if number.is_multiple_of(7) => drive.closing(selector),
      27 => {}
      _ => {
        // A sweep, now and then.
        if number.is_multiple_of(5) {
          drive.sweep();
        }
      }
    }
    drive.read();
  }
}

proptest! {
  /// The table is total, and its invariants hold after every door, over random sequences of 80
  /// steps: on a team whose streams rest in their entries, and on one whose streams rest with
  /// their members.
  #[test]
  #[cfg_attr(miri, ignore)]
  fn the_table_is_total_and_its_invariants_hold(
    draws in proptest::collection::vec((0_u8..29, any::<u8>(), any::<u64>()), 80),
  ) {
    drive(MobilityKind::Movable, &draws);
    drive(MobilityKind::Pinned, &draws);
  }
}

#[test]
fn k9_a_dropped_ending_reserve_never_reopens_an_overtaken_scope() {
  // A scoped stream, and one with no scope, which any scope is later than.
  for (first, later) in [(Some(B1), Some(B2)), (None, Some(B1))] {
    let mut table = Table::new();
    assert_eq!(table.look(K, first, false), opened(S0));
    table.commit(S0);
    assert!(table.assign(S0, M0));
    assert_eq!(table.look(K, first, true), existing(S0));
    assert_eq!(table.look(K, later, false), opened(S1));
    assert_eq!(table.dropped(S1, false).actions, [close(S1, Ended, Nobody)]);
    // S0 is its key's newest now; a later scope has come all the same.
    quiet(table.dropped(S0, true));
    assert_eq!(table.probe(S0).told_seal(), Some(Seal::Closing));
    assert_eq!(table.look(K, later, false), opened(S2));
    assert!(table.probe(S2).opening().waits);
    assert_eq!(
      table.settled(S0, false, Some(M0)).actions,
      [close(S0, Ended, Dropper::Member(M0))]
    );
  }

  // A stream with no scope, opened behind another entry of a line that has seen a scope, and
  // after which no later scope came: its item sent again joins it.
  let mut table = Table::new();
  assert_eq!(table.look(K, Some(B1), false), opened(S0));
  assert_eq!(table.look(K, Some(B1), true), existing(S0));
  assert_eq!(table.look(K, None, false), opened(S1));
  assert!(table.probe(S1).opening().waits);
  assert_eq!(table.look(K, None, true), existing(S1));
  quiet(table.dropped(S1, true));
  assert_eq!(table.probe(S1).told_seal(), None);
  assert_eq!(table.look(K, None, true), existing(S1));
}

#[test]
fn k9_a_dropped_ending_reserve_changes_nothing_once_its_scope_is_released() {
  // One stream at most. K's line remembers B1 after B1's stream has left.
  let mut table = Table::with(MobilityKind::Movable, NonZeroUsize::new(1), &[M0, M1]);
  assert_eq!(table.look(K, Some(B1), false), opened(S0));
  assert_eq!(table.dropped(S0, false).actions, [close(S0, Ended, Nobody)]);
  assert_eq!(table.streams.tracked_keys(), 1);
  // A stream with no scope opens on that line, and one ordinary item of it is settled.
  assert_eq!(table.look(K, None, false), opened(S1));
  table.commit(S1);
  assert!(table.assign(S1, M0));
  quiet(table.settled(S1, false, Some(M0)));
  // Its last item is reserved, and seals it `Last`.
  assert_eq!(table.look(K, None, true), existing(S1));
  // B1 is released: S1 is B1's, the latest scope that K had seen, and ends with its last item still
  // on its way.
  let (ended, step) = table.release(&[B1]);
  assert_eq!(ended, 1);
  assert_eq!(step.actions, [close(S1, Released, Anyone)]);
  assert_eq!(table.streams.open_streams(), 0);
  // The reserve is dropped: the stream has ended already, and its seal is not withdrawn.
  quiet(table.dropped(S1, true));
  assert_eq!(table.probe(S1).told_seal(), Some(Seal::Last));
  // The item sent again is refused, and an unrelated key opens its stream.
  assert_eq!(table.look(K, None, true), refused(Released));
  assert_eq!(table.look(Q, None, false), opened(S2));
}

#[test]
fn k13_reads_the_count_before_whether_the_stream_started() {
  let mut table = Table::new();
  assert_eq!(table.look(K, None, false), opened(S0));
  table.probe(S0).calls();
  assert_eq!(table.dropped(S0, false).actions, [close(S0, Ended, Nobody)]);
  assert_eq!(
    table.probe(S0).calls(),
    [Call::IsDrained, Call::HasStarted, Call::Close]
  );
}

#[test]
fn k17_a_state_in_the_hands_of_the_member_that_left_is_dropped_by_nobody() {
  let mut table = Table::new();
  assert_eq!(table.look(K, None, false), opened(S0));
  table.commit(S0);
  assert!(table.assign(S0, M1));
  // The driver read S0's state as out in m0's hands, whoever the table records as its member.
  let (moved, step) = table.left(M0, Some(Hold::State(S0)), &lost());
  assert_eq!(moved, Reassignment::new(M0, 0, 1));
  assert_eq!(step.actions, [close(S0, Lost(loss()), Nobody)]);
  assert_eq!(table.streams.tombstones(), 1);
  assert_eq!(table.streams.member(S0), None);
  assert_eq!(table.probe(S0).told_member(), None);
}

#[test]
fn lookup_calls_its_opener_only_to_open_and_drops_none_of_it() {
  let drops = Rc::new(Cell::new(0));
  let owned = Tracked {
    number: 9,
    drops: Rc::clone(&drops),
  };
  let calls = Rc::new(Cell::new(0));
  let refuse = Rc::new(Cell::new(false));
  // An opener that owns a value which counts its drops, and reads it at each call.
  let mut open = {
    let (calls, refuse) = (Rc::clone(&calls), Rc::clone(&refuse));
    move |opening: Opening| {
      // Name the whole value, so the closure captures it and not only its `number` field.
      let owned = &owned;
      assert_eq!(owned.number, 9);
      calls.set(calls.get() + 1);
      (!refuse.get()).then(|| Probe::new(opening))
    }
  };
  let mut streams: Streams<u64, u64, Probe> =
    Streams::new(MobilityKind::Movable, width(2), NonZeroUsize::new(1));

  // Called: a stream opens.
  let (lookup, step) = streams.lookup(&K, hash_of(&streams, &K), None, false, None, &mut open);
  streams.audit();
  assert_eq!(lookup, opened(S0));
  quiet(step);
  assert_eq!((calls.get(), drops.get()), (1, 0));

  // Not called: the item joins its stream.
  let (lookup, step) = streams.lookup(&K, hash_of(&streams, &K), None, false, None, &mut open);
  streams.audit();
  assert_eq!(lookup, existing(S0));
  quiet(step);
  assert_eq!((calls.get(), drops.get()), (1, 0));

  // Not called: as many streams as the most hold a queue.
  let (lookup, step) = streams.lookup(&Q, hash_of(&streams, &Q), None, false, None, &mut open);
  streams.audit();
  assert_eq!(lookup, refused(Capped));
  quiet(step);
  assert_eq!((calls.get(), drops.get()), (1, 0));

  // Called, and it cannot make a queue: the opening is refused.
  streams.set_max_streams(None);
  refuse.set(true);
  let (lookup, step) = streams.lookup(&R, hash_of(&streams, &R), None, false, None, &mut open);
  streams.audit();
  assert_eq!(lookup, refused(Unopened));
  quiet(step);
  assert_eq!((calls.get(), drops.get()), (2, 0));

  // What the opener holds is its caller's to drop.
  drop(open);
  assert_eq!(drops.get(), 1);
}

#[test]
fn a_place_whose_generations_are_spent_enlists_none() {
  let mut table = Table::new();
  let last = member(0, u64::MAX);
  let (moved, step) = table.left(M0, None, &lost());
  assert_eq!(moved, Reassignment::new(M0, 0, 0));
  quiet(step);
  table.streams.enlisted(last);
  table.streams.audit();
  assert!(table.streams.stands(last));
  let (moved, step) = table.left(last, None, &lost());
  assert_eq!(moved, Reassignment::new(last, 0, 0));
  quiet(step);
  // No generation comes after the last: the place stays spent.
  table.streams.enlisted(last);
  table.streams.enlisted(M0);
  table.streams.audit();
  assert!(!table.streams.stands(last));
  assert!(!table.streams.stands(M0));
  assert_eq!(table.placed(K, 0), opened(S0));
  assert_eq!(table.probe(S0).opening().member, None);
}

#[test]
fn a_wide_team_allocates_no_roster_up_front() {
  let mut streams: Streams<u64, u64, Probe> =
    Streams::new(MobilityKind::Movable, width(u32::MAX as usize), None);
  let last = member(u32::MAX - 1, 0);
  streams.enlisted(last);
  assert!(streams.stands(last));
  // An index past the width names no place.
  let past = member(u32::MAX, 0);
  streams.enlisted(past);
  assert!(!streams.stands(past));
  let (moved, step) = streams.left(last, None, &lost());
  assert_eq!(moved, Reassignment::new(last, 0, 0));
  quiet(step);
  streams.enlisted(last);
  assert!(!streams.stands(last));
  let next = member(u32::MAX - 1, 1);
  streams.enlisted(next);
  assert!(streams.stands(next));
  streams.audit();
}

#[test]
fn k8_a_later_scope_at_the_cap_opens_where_it_ended_its_predecessor() {
  // The later scope interrupts the key's newest stream, and its queue is collected, before the
  // opening reads the cap: where that stream is drained, and leaves at once.
  let mut table = Table::with(MobilityKind::Movable, NonZeroUsize::new(1), &[M0, M1]);
  assert_eq!(table.look(K, Some(B1), false), opened(S0));
  table.commit(S0);
  table.settle(S0);
  let (lookup, step) = table.lookup(K, Some(B2), false, None);
  assert_eq!(lookup, opened(S1));
  assert_eq!(step.actions, [close(S0, Superseded, Nobody)]);
  assert!(!table.probe(S1).opening().waits);
  assert_eq!(table.streams.open_streams(), 1);

  // And where it still holds a pending item, and waits for its state's drop.
  let mut table = Table::with(MobilityKind::Movable, NonZeroUsize::new(1), &[M0, M1]);
  assert_eq!(table.look(K, Some(B1), false), opened(S0));
  table.commit(S0);
  assert!(table.assign(S0, M0));
  let (lookup, step) = table.lookup(K, Some(B2), false, None);
  assert_eq!(lookup, opened(S1));
  assert_eq!(step.actions, [close(S0, Superseded, Anyone)]);
  assert!(table.probe(S1).opening().waits);
  assert_eq!(table.streams.open_streams(), 1);

  // Where the newest's last item is on its way, it stays: the later scope is refused at the cap,
  // and the opener is not called.
  let mut table = Table::with(MobilityKind::Movable, NonZeroUsize::new(1), &[M0, M1]);
  assert_eq!(table.look(K, Some(B1), true), opened(S0));
  let (lookup, step) = table.lookup(K, Some(B2), false, None);
  assert_eq!(lookup, refused(Capped));
  quiet(step);
  assert_eq!(table.opener, 1);
  assert_eq!(table.probe(S0).told_seal(), Some(Seal::Last));
  assert!(!table.probe(S0).is_closed());
  assert_eq!(table.streams.open_streams(), 1);
}

#[test]
fn a_generation_below_its_places_floor_takes_no_work() {
  // A later generation of m0's place left: the floor is past m0, which still stands.
  let mut table = Table::new();
  let (moved, step) = table.left(member(0, 1), None, &lost());
  assert_eq!(moved, Reassignment::new(member(0, 1), 0, 0));
  quiet(step);
  assert!(table.streams.stands(M0));
  // A placement on m0's place names nobody, and an assignment does not take m0.
  assert_eq!(table.placed(K, 0), opened(S0));
  assert_eq!(table.probe(S0).opening().member, None);
  assert!(!table.assign(S0, M0));
  assert!(table.assign(S0, M1));

  // The last generation that m0's place can number left: the place is spent, and m0, which still
  // stands there, takes no work either.
  let mut table = Table::new();
  let last = member(0, u64::MAX);
  let (moved, step) = table.left(last, None, &lost());
  assert_eq!(moved, Reassignment::new(last, 0, 0));
  quiet(step);
  assert!(table.streams.stands(M0));
  assert_eq!(table.placed(K, 0), opened(S0));
  assert_eq!(table.probe(S0).opening().member, None);
  assert!(!table.assign(S0, M0));
  assert!(table.assign(S0, M1));
}

#[test]
fn k13_an_interrupted_stream_with_a_reserve_out_is_not_judged_never_started() {
  // A reserve is still out, and nothing is committed yet: the count is read first, and does not
  // read drained, so whether the stream started is not read at all.
  let mut table = Table::new();
  assert_eq!(table.look(K, None, false), opened(S0));
  assert!(table.assign(S0, M0));
  table.probe(S0).calls();
  let step = table.interrupt(S0, Withdrawn, Some(M0));
  assert_eq!(step.actions, [close(S0, Withdrawn, Dropper::Member(M0))]);
  assert_eq!(table.probe(S0).calls(), [Call::Close, Call::IsDrained]);

  // Its only reserve was dropped, and its driver has lowered the count: drained, and never
  // started, it holds no state, and nobody drops one.
  let mut table = Table::new();
  assert_eq!(table.look(K, None, false), opened(S0));
  assert!(table.assign(S0, M0));
  table.settle(S0);
  table.probe(S0).calls();
  let step = table.interrupt(S0, Withdrawn, Some(M0));
  assert_eq!(step.actions, [close(S0, Withdrawn, Nobody)]);
  assert_eq!(
    table.probe(S0).calls(),
    [
      Call::Close,
      Call::IsDrained,
      Call::HasStarted,
      Call::SetMember(None)
    ]
  );
}

#[test]
fn k16_a_release_judges_a_waiting_stream_as_it_stood_at_the_door() {
  // One key's line, each stream under a scope of its own: S0, which no member has had; S1,
  // waiting behind it, placed on a member that keeps its streams, with a reserve out; and S2.
  let mut table = Table::with(MobilityKind::Pinned, None, &[M0, M1]);
  assert_eq!(table.look(K, Some(B1), true), opened(S0));
  let (lookup, step) = table.lookup(K, Some(B2), true, Some(0));
  assert_eq!(lookup, opened(S1));
  quiet(step);
  assert!(table.probe(S1).opening().waits);
  assert_eq!(table.probe(S1).opening().member, Some(M0));
  assert_eq!(table.look(K, Some(B3), false), opened(S2));
  // The walk takes S0 out first, which brings S1 to the front: S1 still never ran, and holds no
  // state, and S2 is promoted in the same step.
  let (ended, step) = table.release(&[B1, B2]);
  assert_eq!(ended, 2);
  assert_eq!(
    step.actions,
    [
      close(S0, Released, Nobody),
      promote(S1),
      close(S1, Released, Nobody),
      promote(S2)
    ]
  );
  assert!(
    table
      .streams
      .entries
      .values()
      .all(|record| record.awaits().is_none())
  );
  assert_eq!(table.streams.open_streams(), 1);
}

#[test]
fn k17_a_departure_judges_a_waiting_stream_as_it_stood_at_the_door() {
  // The team's streams rest with their members. S0 ended, and waits for m0 to drop its state; S1
  // waits behind it, placed on m1, with a reserve out. m0's hands are read as holding an item of
  // S1.
  let mut table = Table::with(MobilityKind::Pinned, None, &[M0, M1]);
  assert_eq!(table.look(K, None, false), opened(S0));
  table.commit(S0);
  assert!(table.assign(S0, M0));
  assert_eq!(
    table.settled(S0, true, Some(M0)).actions,
    [close(S0, Ended, Dropper::Member(M0))]
  );
  let (lookup, step) = table.lookup(K, None, false, Some(1));
  assert_eq!(lookup, opened(S1));
  quiet(step);
  assert!(table.probe(S1).opening().waits);
  // The walk lets S0 go first, which brings S1 to the front: S1 still never ran, and nobody
  // drops a state of it.
  let (moved, step) = table.left(M0, Some(Hold::Item(S1)), &lost());
  assert_eq!(moved, Reassignment::new(M0, 0, 1));
  assert_eq!(step.actions, [promote(S1), close(S1, Lost(loss()), Nobody)]);
  assert_eq!(table.streams.member(S1), None);
  assert_eq!(table.streams.tombstones(), 1);
}

#[test]
fn k17_a_departure_leaves_a_state_at_rest_for_anyone_to_drop() {
  // S0's state rests in its cells, its ending item came, and S1 waits behind it. m0 refuses that
  // item before it takes the state: S0 has ended, and waits for m0 to drop its state.
  fn refused_at_rest() -> Table {
    let mut table = Table::new();
    assert_eq!(table.look(K, None, false), opened(S0));
    table.commit(S0);
    assert!(table.assign(S0, M0));
    assert_eq!(table.look(K, None, true), existing(S0));
    assert_eq!(table.look(K, None, false), opened(S1));
    assert_eq!(
      table.interrupt(S0, Withdrawn, Some(M0)).actions,
      [close(S0, Withdrawn, Dropper::Member(M0))]
    );
    table
  }

  // m0 leaves with an item of S0 in its hands, and not its state: the state still rests in S0's
  // cells, S0 waits for whoever is free to drop it, and its driver is told so. S1 is not promoted
  // before that drop.
  let mut table = refused_at_rest();
  let (moved, step) = table.left(M0, Some(Hold::Item(S0)), &lost());
  assert_eq!(moved, Reassignment::new(M0, 0, 0));
  assert_eq!(step.actions, [list_ended(S0)]);
  assert_eq!(table.streams.entries[&S0].awaits(), Some(Awaits::Anyone));
  assert_eq!(table.streams.member(S0), None);
  assert_eq!(table.probe(S0).told_member(), None);
  assert_eq!(table.ended(S0, M1).actions, [promote(S1)]);

  // Its hands held the state: the state went with m0, S0 leaves at once, and S1 is promoted.
  let mut table = refused_at_rest();
  let (moved, step) = table.left(M0, Some(Hold::State(S0)), &lost());
  assert_eq!(moved, Reassignment::new(M0, 0, 0));
  assert_eq!(step.actions, [promote(S1)]);

  // A tombstone that waits for m0 waits so for whoever is free, too.
  let mut table = Table::new();
  assert_eq!(table.look(K, None, false), opened(S0));
  table.commit(S0);
  assert!(table.assign(S0, M0));
  assert_eq!(
    table.interrupt(S0, Withdrawn, Some(M0)).actions,
    [close(S0, Withdrawn, Dropper::Member(M0))]
  );
  let (moved, step) = table.left(M0, Some(Hold::Item(S0)), &lost());
  assert_eq!(moved, Reassignment::new(M0, 0, 0));
  assert_eq!(step.actions, [list_ended(S0)]);
  assert_eq!(table.streams.entries[&S0].awaits(), Some(Awaits::Anyone));
  assert_eq!(table.streams.member(S0), None);
  quiet(table.ended(S0, M1));
  assert_eq!(table.streams.entries[&S0].awaits(), None);
  assert_eq!(table.streams.tombstones(), 1);
}

/// S0's state rests in its cells. Its ending item came, S1 waits behind it, and its last item was
/// settled in m0's turn before m0 took the state: S0 has ended, and waits for m0 to drop it.
fn ended_in_m0s_turn() -> Table {
  let mut table = Table::new();
  assert_eq!(table.look(K, None, false), opened(S0));
  table.commit(S0);
  assert!(table.assign(S0, M0));
  assert_eq!(table.look(K, None, true), existing(S0));
  assert_eq!(table.look(K, None, false), opened(S1));
  table.settle(S0);
  assert_eq!(
    table.settled(S0, true, Some(M0)).actions,
    [close(S0, Ended, Dropper::Member(M0))]
  );
  table
}

#[test]
fn k17_a_departure_that_leaves_an_ended_state_for_anyone_lists_it_once() {
  // Q's stream S2 ends so too, in m0's turn, with no stream behind it.
  let mut table = ended_in_m0s_turn();
  assert_eq!(table.look(Q, None, false), opened(S2));
  table.commit(S2);
  assert!(table.assign(S2, M0));
  assert_eq!(table.look(Q, None, true), existing(S2));
  table.settle(S2);
  assert_eq!(
    table.settled(S2, true, Some(M0)).actions,
    [close(S2, Ended, Dropper::Member(M0))]
  );
  // m0 leaves with nothing in its hands: each state still rests in its stream's cells. The
  // departure lists each ended stream once, with its own cells, and answers nothing else: no
  // queue is closed again, and nothing is promoted.
  let (moved, step) = table.left(M0, None, &lost());
  assert_eq!(moved, Reassignment::new(M0, 0, 0));
  assert_eq!(step.actions, [list_ended(S0), list_ended(S2)]);
  assert!(step.removed.is_empty());
}

#[test]
fn k17_an_ended_stream_listed_for_anyone_leaves_its_line_once_its_drop_is_told() {
  let mut table = ended_in_m0s_turn();
  let (_, step) = table.left(M0, None, &lost());
  assert_eq!(step.actions, [list_ended(S0)]);
  // S0 stays first in its line, and waits for whoever is free; S1 is not promoted.
  assert_eq!(table.streams.entries[&S0].awaits(), Some(Awaits::Anyone));
  assert_eq!(table.streams.member(S0), None);
  assert_eq!(table.probe(S0).told_member(), None);
  assert!(table.streams.fronts().is_empty());
  // A free member drops the state, and tells it: S0 leaves its line, its cells are handed back,
  // and S1 is promoted. No queue is closed again.
  let step = table.ended(S0, M1);
  assert_eq!(step.actions, [promote(S1)]);
  assert_eq!(step.removed.queues(), 1);
  assert!(!table.streams.entries.contains_key(&S0));
  assert_eq!(table.streams.fronts(), [S1]);
}

#[test]
fn k17_a_tombstone_that_waits_for_the_member_that_left_is_listed_for_anyone() {
  // S0's state rests in its cells, and S0 is withdrawn in m0's turn with no seal: a tombstone that
  // waits for m0 to drop its state.
  let mut table = Table::new();
  assert_eq!(table.look(K, None, false), opened(S0));
  table.commit(S0);
  assert!(table.assign(S0, M0));
  assert_eq!(
    table.interrupt(S0, Withdrawn, Some(M0)).actions,
    [close(S0, Withdrawn, Dropper::Member(M0))]
  );
  // m0 leaves with nothing in its hands: the tombstone is listed once, as an ended stream is, and
  // waits for whoever is free.
  let (moved, step) = table.left(M0, None, &lost());
  assert_eq!(moved, Reassignment::new(M0, 0, 0));
  assert_eq!(step.actions, [list_ended(S0)]);
  assert_eq!(table.streams.entries[&S0].awaits(), Some(Awaits::Anyone));
  assert_eq!(table.streams.member(S0), None);
  // A free member drops the state, and tells it: the tombstone hands its cells back, closes
  // nothing, and refuses its stream's later items until the stream's own end.
  let step = table.ended(S0, M1);
  assert!(step.actions.is_empty(), "{:?}", step.actions);
  assert_eq!(step.removed.queues(), 1);
  assert_eq!(table.streams.tombstones(), 1);
  assert_eq!(table.look(K, None, false), refused(Withdrawn));
  assert_eq!(table.look(K, None, true), refused(Withdrawn));
  assert_eq!(table.streams.tombstones(), 0);
  assert_eq!(table.streams.tracked_keys(), 0);
}
