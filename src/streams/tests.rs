use core::{
  cell::{Cell, RefCell},
  fmt,
};
use std::rc::Rc;

use super::*;
use crate::Displacement::{Capped, Superseded, Unopened};

const K: u64 = 1;
const Q: u64 = 2;
const R: u64 = 3;

const B1: u64 = 1;
const B2: u64 = 2;

const S0: StreamId = StreamId(0);
const S1: StreamId = StreamId(1);

const M0: Member = member(0, 0);
const M1: Member = member(1, 0);

const fn member(index: u32, generation: u64) -> Member {
  Member::new(MemberIndex::new(index), Generation::new(generation))
}

fn width(members: usize) -> NonZeroUsize {
  NonZeroUsize::new(members).expect("a team has a member")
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

  /// The port's calls since the last reading, in order.
  fn calls(&self) -> Vec<Call> {
    self.0.log.take()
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
    let opener = &mut self.opener;
    let probes = &mut self.probes;
    let answer = self.streams.lookup(
      &key,
      scope.as_ref(),
      ends,
      placed.map(MemberIndex::new),
      |opening| {
        *opener += 1;
        if unopened {
          return None;
        }
        let probe = Probe::new(opening);
        probes.insert(opening.id, probe.clone());
        Some(probe)
      },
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

  /// The probe that the opener made for `id`.
  fn probe(&self, id: StreamId) -> &Probe {
    self
      .probes
      .get(&id)
      .unwrap_or_else(|| panic!("no stream was opened as {id:?}"))
  }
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
  assert_eq!(table.look(K, Some(B1), false), opened(S1));
  assert!(table.probe(S1).opening().waits);
  assert_eq!(table.probe(S0).told_seal(), Some(Seal::Closing));
}

#[test]
fn k3_a_later_scope_seals_the_newest_stream_and_checks_it() {
  let mut table = Table::new();
  assert_eq!(table.look(K, Some(B1), false), opened(S0));
  table.probe(S0).calls();
  let (lookup, step) = table.lookup(K, Some(B2), false, None);
  assert_eq!(lookup, opened(S1));
  assert!(table.probe(S1).opening().waits);
  // The latest scope before it is handed back.
  assert_eq!(step.removed.scopes(), 1);
  quiet(step);
  assert_eq!(
    table.probe(S0).calls(),
    [Call::Seal(Some(Seal::Closing)), Call::IsDrained]
  );
}

#[test]
fn k3_a_later_scope_leaves_a_sealed_stream_as_it_is() {
  let mut table = Table::new();
  assert_eq!(table.look(K, Some(B1), true), opened(S0));
  table.probe(S0).calls();
  assert_eq!(table.look(K, Some(B2), false), opened(S1));
  assert!(table.probe(S1).opening().waits);
  assert!(table.probe(S0).calls().is_empty());
  assert_eq!(table.probe(S0).told_seal(), Some(Seal::Last));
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
  assert_eq!(table.look(K, Some(B1), false), opened(S0));
  assert_eq!(table.look(K, Some(B2), false), opened(S1));
  assert_eq!(table.look(K, Some(B1), false), refused(Superseded));
  assert_eq!(table.probe(S0).pending(), 1);
  assert_eq!(table.probe(S1).pending(), 1);
}
