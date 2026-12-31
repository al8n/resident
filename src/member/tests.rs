use core::{
  any::Any,
  cell::RefCell,
  convert::Infallible,
  future::poll_fn,
  mem,
  num::NonZeroUsize,
  panic::AssertUnwindSafe,
  pin::pin,
  task::{Context, Poll, Waker},
  time::Duration,
};
use std::{
  panic::catch_unwind,
  sync::{
    Arc, Mutex, PoisonError,
    atomic::{AtomicBool, AtomicUsize, Ordering},
  },
  task::Wake,
};

use fairlane::{DefaultPolicy, Lane, Moment, Sender};
use packvec::Utf8Bytes;

use super::*;
use crate::{
  Activity, AlreadySettled, AsyncBuild, AsyncTurn, AsyncWork, CallbackKind, Claim, Defect,
  Displacement, Downstream, DownstreamClosed, EmitError, Event, Fate, Fault, Fingerprint, Limit,
  Loss, LossKind, LossReport, Observer, Outcome, OutcomeKind, Parent, Phase, Priority, Stopping,
  TeamOptions, Unanswered, Unbuilt, Width,
  after::{After, Position},
  body::Works,
  catch::{Caught, discard, dispose, message},
  cell::{DownstreamCell, LateMarks, Owed, ReceiverCell, Taken},
  claim::{Claims, Guarded, LateLends, Lend},
  driver::Words,
  envelope::Envelope,
  fact::{Fact, Stage, TurnKind},
  fixtures::{
    self, Below, Counter, CountsSettled, DropsWith, Edge, Entry, Filing, Item, LABEL, Log, Resent,
    Rx, Settling, Stub, Ticket, Tx, Watched, fingerprint, fingerprints_read,
  },
  heartbeat::{Beat, Heartbeat, Reading, Standing},
  held::Held,
  intake::{PooledIntake, PooledSeed, open_batch},
  ledger::{Action, Input, Ledger, LostBatch},
  park::{MemberWaker, rest},
  pooled::{self, Band, Banded, Batch, Caps, Resolved, Suspects, Unsent},
  quarantine::Quarantine,
  record::Record,
  requests::ServiceCell,
  stop::StopSignal,
  supervisor::{self, MemberKind, Supervisor},
  sync::lock,
  team::Tally,
  work::{Doors, Emit},
};

/// A law's hooks, each with the instant it runs at.
type Hooks = Vec<(Hook, Box<dyn FnOnce()>)>;

std::thread_local! {
  /// A law's hooks, each of which a member's settled mark runs once, at its own instant.
  static HOOKS: core::cell::RefCell<Hooks> = const { core::cell::RefCell::new(Vec::new()) };
}

/// An instant of a member's settled mark, where a law may run a hook.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Hook {
  /// The claim is settled, and its mark is owed in its place: no clone is out yet.
  AfterTheSettlement,
  /// The member's clone is out, for the act that names the item, and its mark is not taken yet.
  WithTheCloneOut,
  /// A door's spent waker is about to be let go: its drop is another party's code.
  WhileTheSpentWakerGoes,
}

/// Runs the law's hook for `at`, where one was set on this thread.
pub(super) fn hook(at: Hook) {
  let hook = HOOKS.with(|hooks| {
    let mut hooks = hooks.borrow_mut();
    let found = hooks.iter().position(|(when, _)| *when == at)?;
    Some(hooks.remove(found).1)
  });
  if let Some(hook) = hook {
    hook();
  }
}

/// Sets a hook for `at` on this thread.
fn set_hook(at: Hook, hook: impl FnOnce() + 'static) {
  HOOKS.with(|hooks| hooks.borrow_mut().push((at, Box::new(hook))));
}

#[test]
fn a_member_index_displays_as_its_number() {
  assert_eq!(MemberIndex::new(2).to_string(), "2");
}

#[test]
fn generation_zero_is_the_launch() {
  assert!(Generation::new(0).is_first());
  assert!(!Generation::new(1).is_first());
  assert_eq!(Generation::new(3).get(), 3);
}

#[test]
fn a_member_reads_its_place_and_its_generation() {
  let member = Member::new(MemberIndex::new(2), Generation::new(1));
  assert_eq!(member.index(), MemberIndex::new(2));
  assert_eq!(member.generation(), Generation::new(1));
}

/// The batch lane's index, in the caller's vocabulary: where the tests' items are sent.
fn batch_lane() -> usize {
  Priority::Batch.index()
}

/// What `input` calls for, appended to a list of its own.
fn handle(ledger: &mut Ledger, input: Input) -> Vec<Action> {
  let mut actions = Vec::new();
  ledger.handle(input, &mut actions);
  actions
}

/// The names of the calls that `caught` holds, in order.
fn calls(caught: &[Caught]) -> Vec<CallbackKind> {
  caught.iter().map(|caught| caught.call).collect()
}

/// Per-generation door plumbing for tests.
struct DoorPlumbing {
  heartbeat: Arc<Heartbeat>,
  beat: Beat,
  stop: StopSignal,
  closed: [bool; 2],
  vacated: AtomicBool,
  dropped: AtomicBool,
  request: crate::requests::GenRequestCell,
  services: crate::requests::ServiceCell,
  request_dropped: AtomicBool,
}

impl DoorPlumbing {
  fn new() -> Self {
    Self {
      heartbeat: Arc::new(Heartbeat::new()),
      beat: Beat::new(),
      stop: StopSignal::new(Waker::noop().clone()),
      closed: [false; 2],
      vacated: AtomicBool::new(false),
      dropped: AtomicBool::new(false),
      request: crate::requests::GenRequestCell::new(),
      services: crate::requests::ServiceCell::empty(),
      request_dropped: AtomicBool::new(false),
    }
  }

  fn state(&mut self) -> DoorState<'_> {
    DoorState {
      heartbeat: &self.heartbeat,
      beat: &self.beat,
      stop: &self.stop,
      closed: &mut self.closed,
      vacated: &self.vacated,
      dropped: &self.dropped,
      request: &self.request,
      services: &self.services,
      request_dropped: &self.request_dropped,
    }
  }
}

/// A fresh turn of the items `ids`, received at the batch lane's ordinals 0, 1, … and lent by
/// hand: its ledger, told that the turn began; its claims; what each item is filed under; and what
/// each ticket's test reads of it.
struct ByHand {
  ledger: Ledger,
  claims: Claims<Ticket>,
  filed: Vec<Filed<u64>>,
  stubs: Vec<Arc<Stub>>,
  late: LateMarks<u64>,
  record: Arc<Record>,
  doors: DoorPlumbing,
}

fn by_hand_in(items: &[(Priority, u64)], log: &Log) -> ByHand {
  let mut ledger = Ledger::new(Member::new(MemberIndex::new(0), Generation::new(0)));
  let began = handle(
    &mut ledger,
    Input::Began {
      kind: TurnKind::Fresh,
      second: false,
      entries: vec![None; items.len()],
    },
  );
  assert_eq!(began, [Action::Lend]);
  let mut guards = Vec::new();
  let mut filed = Vec::new();
  let mut stubs = Vec::new();
  let mut ordinals = [0_u64; 2];
  for &(lane, id) in items {
    let lane_index = lane.index();
    let ordinal = ordinals[lane_index];
    ordinals[lane_index] += 1;
    let (ticket, stub) = Ticket::new(id, log);
    let (mut guard, origin) = Guarded::with_copy(ticket);
    guard.receive(lane, ordinal);
    guards.push(guard);
    filed.push(Filed {
      origin,
      first: Position::in_lane(lane_index, ordinal),
      by: None,
    });
    stubs.push(stub);
  }
  let claims = Claims::new();
  assert!(claims.lend(&mut guards).is_none());
  claims.compact();
  ByHand {
    ledger,
    claims,
    filed,
    stubs,
    late: LateMarks::new(),
    record: record(),
    doors: DoorPlumbing::new(),
  }
}

fn by_hand(ids: &[u64], log: &Log) -> ByHand {
  let items: Vec<(Priority, u64)> = ids.iter().map(|&id| (Priority::Batch, id)).collect();
  by_hand_in(&items, log)
}

/// The doors of `turn`, over `cell`, raising `flusher`.
fn doors_of<'t>(
  turn: &'t mut ByHand,
  cell: &'t DownstreamCell<Edge<u64>, u64>,
  flusher: &'t Waker,
) -> MemberDoors<'t, Ticket, Edge<u64>> {
  MemberDoors::new(
    &mut turn.ledger,
    &turn.claims,
    Downward {
      cell,
      late: &turn.late,
      flusher,
      record: &turn.record,
      by: None,
    },
    &turn.filed,
    turn.doors.state(),
  )
}

/// A downstream cell, filled with an edge of `below`.
fn filled(below: &Below<u64>) -> DownstreamCell<Edge<u64>, u64> {
  let cell = DownstreamCell::new();
  assert!(cell.fill(below.edge(), &mut Vec::new()).is_ok());
  cell
}

/// What the item `id` at the batch lane's ordinal `ordinal` is filed under.
fn filing(id: u64, ordinal: u64) -> Filing {
  Filing {
    origin: id,
    lane: batch_lane(),
    ordinal,
  }
}

/// What the item `id` at `lane`'s ordinal `ordinal` is filed under.
fn filing_in(id: u64, lane: Priority, ordinal: u64) -> Filing {
  Filing {
    origin: id,
    lane: lane.index(),
    ordinal,
  }
}

#[test]
fn p30_a_pending_emit_rests_its_clone_in_its_cell() {
  let log = Log::default();
  let below = Below::new(0, &log);
  let mut turn = by_hand(&[7], &log);
  let cell = filled(&below);
  let mut doors = doors_of(&mut turn, &cell, Waker::noop());
  let mut emit = Emit::new(0, 70);
  let cx = &mut Context::from_waker(Waker::noop());

  assert!(doors.poll_emit(cx, &mut emit).is_pending());
  assert_eq!(below.permits(), 1);
  assert!(cell.is_parked());

  let clone = cell.close(&mut Vec::new()).rested;
  assert!(clone.is_some());
  drop(clone);
  assert_eq!(below.clones(), 0);
  assert_eq!(below.permits(), 0);

  match doors.poll_emit(cx, &mut emit) {
    Poll::Ready(Err(EmitError::GivenUp(output))) => assert_eq!(output, 70),
    other => panic!("a closed cell hands the output back: {other:?}"),
  }
  assert!(below.sent().is_empty());
}

#[test]
fn an_answer_tells_settled_and_polls_the_flush_once() {
  let log = Log::default();
  let below = Below::new(8, &log);
  let mut turn = by_hand(&[7], &log);
  let stub = Arc::clone(&turn.stubs[0]);
  let cell = filled(&below);
  let (raised, flusher) = Counter::waker();
  let mut doors = doors_of(&mut turn, &cell, &flusher);
  let doors: &mut dyn Doors<u64, u64> = &mut doors;

  assert!(doors.answer(0, 7).is_ok());
  assert_eq!(stub.outcome(), Some(Ok(7)));
  let settled = (Mark::Settled(Fate::Whole), filing(7, 0));
  assert_eq!(below.marks().last(), Some(&settled));
  let flushes = below.flushes();
  assert_eq!(flushes.len(), 1);
  #[cfg(not(miri))]
  assert!(flushes[0].will_wake(&flusher));
  let before = raised.wakes();
  flushes[0].wake_by_ref();
  assert_eq!(raised.wakes(), before + 1);

  // An answer that is handed back tells nothing, and polls nothing.
  let again = doors.answer(0, 8).map_err(AlreadySettled::into_inner);
  assert_eq!(again, Err(8));
  assert_eq!(below.marks(), [settled]);
  assert_eq!(below.flushes().len(), 1);
}

#[test]
fn an_emit_is_refused_at_once_where_it_cannot_send() {
  let cx = &mut Context::from_waker(Waker::noop());

  // The item was answered: nothing else is touched.
  let log = Log::default();
  let below = Below::new(8, &log);
  let mut turn = by_hand(&[7], &log);
  let cell = filled(&below);
  let mut doors = doors_of(&mut turn, &cell, Waker::noop());
  let doors: &mut dyn Doors<u64, u64> = &mut doors;
  assert!(doors.answer(0, 7).is_ok());
  let flushes = below.flushes().len();
  assert!(matches!(
    doors.poll_emit(cx, &mut Emit::new(0, 70)),
    Poll::Ready(Err(EmitError::Answered(70)))
  ));
  assert_eq!(below.permits(), 0);
  assert_eq!(below.flushes().len(), flushes);

  // The cell is closed: the generation was reclaimed.
  let log = Log::default();
  let below = Below::new(8, &log);
  let mut turn = by_hand(&[7], &log);
  let cell = filled(&below);
  drop(cell.close(&mut Vec::new()));
  let mut doors = doors_of(&mut turn, &cell, Waker::noop());
  assert!(matches!(
    doors.poll_emit(cx, &mut Emit::new(0, 70)),
    Poll::Ready(Err(EmitError::GivenUp(70)))
  ));
  assert!(below.sent().is_empty());

  // The node below is closed: the clone goes back to its cell, with no wait in it.
  let log = Log::default();
  let below = Below::new(8, &log);
  let mut turn = by_hand(&[7], &log);
  let cell = filled(&below);
  below.close();
  let mut doors = doors_of(&mut turn, &cell, Waker::noop());
  assert!(matches!(
    doors.poll_emit(cx, &mut Emit::new(0, 70)),
    Poll::Ready(Err(EmitError::Closed(70)))
  ));
  assert!(!cell.is_parked());
  assert!(cell.close(&mut Vec::new()).rested.is_some());
}

#[test]
fn an_emit_sends_in_the_poll_that_finds_room() {
  let log = Log::default();
  let below = Below::new(1, &log);
  let mut turn = by_hand(&[7, 8], &log);
  let cell = filled(&below);
  let (_, flusher) = Counter::waker();
  {
    let mut doors = doors_of(&mut turn, &cell, &flusher);
    let cx = &mut Context::from_waker(Waker::noop());
    assert!(matches!(
      doors.poll_emit(cx, &mut Emit::new(0, 70)),
      Poll::Ready(Ok(()))
    ));
  }
  assert_eq!(below.sent(), [(filing(7, 0), 70)]);
  assert_eq!(log.entries(), [Entry::Sent(filing(7, 0)), Entry::Flush]);
  assert!(!cell.is_parked());

  // The ledger was told: at a loss, the item that emitted is displaced, and the other is asked
  // again.
  let lost = handle(&mut turn.ledger, Input::Panicked);
  assert_eq!(
    lost[..2],
    [
      Action::Settle(0, OutcomeKind::Displaced),
      Action::Isolate(1)
    ]
  );
}

#[test]
fn a_mark_that_panics_is_caught_and_its_clone_comes_back() {
  let log = Log::default();
  let below = Below::new(8, &log);
  let mut turn = by_hand(&[7], &log);
  let stub = Arc::clone(&turn.stubs[0]);
  let cell = filled(&below);
  below.panic_next_mark();
  let mut doors = doors_of(&mut turn, &cell, Waker::noop());
  assert!(Doors::<u64, u64>::answer(&mut doors, 0, 7).is_ok());
  assert_eq!(calls(&doors.caught()), [CallbackKind::Mark]);
  assert_eq!(stub.outcome(), Some(Ok(7)));
  assert!(below.marks().is_empty());
  // The clone is back in its cell, with no waker, as it came out.
  assert_eq!(below.clones(), 1);
  assert!(matches!(cell.take(None), Taken::Held((_, None))));
}

#[test]
fn a_flush_that_panics_ends_its_poll() {
  let log = Log::default();
  let below = Below::new(8, &log);
  let mut turn = by_hand(&[7], &log);
  let cell = filled(&below);
  below.panic_next_flush();
  let mut doors = doors_of(&mut turn, &cell, Waker::noop());
  let cx = &mut Context::from_waker(Waker::noop());
  assert!(matches!(
    doors.poll_emit(cx, &mut Emit::new(0, 70)),
    Poll::Ready(Ok(()))
  ));
  assert_eq!(calls(&doors.caught()), [CallbackKind::PollFlush]);
  assert_eq!(below.sent(), [(filing(7, 0), 70)]);
  assert!(!cell.is_parked());
  assert!(cell.close(&mut Vec::new()).rested.is_some());
}

#[test]
fn a_flush_that_waits_keeps_its_emit_pending() {
  let log = Log::default();
  let below = Below::new(8, &log);
  let mut turn = by_hand(&[7], &log);
  let cell = filled(&below);
  below.hold_flushes();
  let mut doors = doors_of(&mut turn, &cell, Waker::noop());
  let (wakes, waker) = Counter::waker();
  let cx = &mut Context::from_waker(&waker);
  let mut emit = Emit::new(0, 70);

  // The output is sent in the first poll; its flush waits, and so does the door.
  assert!(doors.poll_emit(cx, &mut emit).is_pending());
  assert_eq!(below.sent(), [(filing(7, 0), 70)]);
  assert!(!cell.is_parked());

  // Once the node below lets its flushes go on, the door's next poll flushes again, and sends
  // nothing more.
  below.flushable();
  assert_eq!(wakes.wakes(), 1);
  assert!(matches!(
    doors.poll_emit(cx, &mut emit),
    Poll::Ready(Ok(()))
  ));
  assert_eq!(
    log.entries(),
    [Entry::Sent(filing(7, 0)), Entry::Flush, Entry::Flush]
  );
  for flush in below.flushes() {
    #[cfg(not(miri))]
    assert!(flush.will_wake(&waker));
    let before = wakes.wakes();
    flush.wake_by_ref();
    assert_eq!(wakes.wakes(), before + 1);
  }
}

#[test]
fn a_door_whose_clone_meets_a_closed_cell_answers_stopping_with_its_output() {
  let log = Log::default();
  let below = Below::new(0, &log);
  let mut turn = by_hand(&[7], &log);
  let cell = Arc::new(filled(&below));
  // A reclaim closes the cell while the door's clone is out, inside its `poll_ready`.
  let closing = Arc::clone(&cell);
  below.on_pending_ready(move || {
    assert!(
      closing.close(&mut Vec::new()).rested.is_none(),
      "the clone is out"
    )
  });
  let mut doors = doors_of(&mut turn, &cell, Waker::noop());
  let cx = &mut Context::from_waker(Waker::noop());
  assert_eq!(below.clones(), 1);

  match doors.poll_emit(cx, &mut Emit::new(0, 70)) {
    Poll::Ready(Err(EmitError::GivenUp(output))) => assert_eq!(output, 70),
    other => panic!("a door whose clone met a closed cell hands its output back: {other:?}"),
  }
  // The clone was let go once, with the wait its `poll_ready` parked, and nothing was caught.
  assert_eq!(below.clones(), 0);
  assert_eq!(below.permits(), 0);
  assert!(doors.caught().is_empty());
  assert!(below.sent().is_empty());
}

#[test]
fn a_flush_whose_clone_meets_a_closed_cell_answers_ok() {
  let log = Log::default();
  let below = Below::new(8, &log);
  let mut turn = by_hand(&[7], &log);
  let cell = Arc::new(filled(&below));
  below.hold_flushes();
  // A reclaim closes the cell while the door's clone is out, inside the flush after its send.
  let closing = Arc::clone(&cell);
  below.on_pending_flush(move || {
    assert!(
      closing.close(&mut Vec::new()).rested.is_none(),
      "the clone is out"
    )
  });
  let mut doors = doors_of(&mut turn, &cell, Waker::noop());
  let cx = &mut Context::from_waker(Waker::noop());

  // The output is sent: the door answers as one whose cell was closed before its flush.
  assert!(matches!(
    doors.poll_emit(cx, &mut Emit::new(0, 70)),
    Poll::Ready(Ok(()))
  ));
  assert_eq!(below.sent(), [(filing(7, 0), 70)]);
  assert_eq!(below.clones(), 0);
  assert!(doors.caught().is_empty());
}

#[test]
fn a_doors_flush_after_its_send_keeps_the_word_its_clone_came_out_with() {
  let log = Log::default();
  let below = Below::new(1, &log);
  let mut turn = by_hand(&[7, 8], &log);
  let cell = filled(&below);
  below.hold_flushes();
  let mut doors = doors_of(&mut turn, &cell, Waker::noop());
  let cx = &mut Context::from_waker(Waker::noop());

  // The first door sends, takes the one unit below, and waits for its flush.
  let mut first = Emit::new(0, 70);
  assert!(Doors::<u64, u64>::poll_emit(&mut doors, cx, &mut first).is_pending());
  assert!(!cell.is_parked());
  // The second finds no room, and parks its wait in the clone.
  let mut second = Emit::new(1, 80);
  assert!(Doors::<u64, u64>::poll_emit(&mut doors, cx, &mut second).is_pending());
  assert!(cell.is_parked());

  // The first door's next poll flushes again. A flush lets no wait go: the clone goes back as one
  // that the second door's wait is pending in.
  assert!(Doors::<u64, u64>::poll_emit(&mut doors, cx, &mut first).is_pending());
  assert!(cell.is_parked());
  assert_eq!(below.sent(), [(filing(7, 0), 70)]);
}

#[test]
fn a_cell_closed_inside_a_send_that_panics_lets_its_clone_go_outside_the_unwind() {
  let log = Log::default();
  let below = Below::new(8, &log);
  let mut turn = by_hand(&[7], &log);
  let stub = Arc::clone(&turn.stubs[0]);
  let record = Arc::clone(&turn.record);
  let cell = Arc::new(filled(&below));
  // A reclaim closes the cell while the door's clone is out, inside its `send`, which then takes
  // the output in and panics. The clone's drop panics too.
  let closing = Arc::clone(&cell);
  below.on_send(move || {
    assert!(
      closing.close(&mut Vec::new()).rested.is_none(),
      "the clone is out"
    )
  });
  below.panic_next_send();
  below.shatter_edges();
  let cx = &mut Context::from_waker(Waker::noop());
  let caught = {
    let mut doors = doors_of(&mut turn, &cell, Waker::noop());
    assert!(matches!(
      Doors::<u64, u64>::poll_emit(&mut doors, cx, &mut Emit::new(0, 70)),
      Poll::Ready(Ok(()))
    ));
    doors.caught()
  };
  // Both panics were caught, the clone went outside any unwind, and the item was given up.
  assert_eq!(calls(&caught), [CallbackKind::Send, CallbackKind::Drop]);
  assert_eq!(message(caught[0].payload()).as_str(), "a send that panics");
  assert_eq!(below.dropped_unwinding(), 0);
  assert_eq!(below.clones(), 0);
  assert_eq!(below.sent(), [(filing(7, 0), 70)]);
  assert_eq!(record.faults(), 1);
  assert_eq!(
    stub.outcome(),
    Some(Err(Unanswered::Displaced(Displacement::Undelivered)))
  );
  assert_eq!(
    owed(&turn.late),
    [(
      7,
      Position::in_lane(batch_lane(), 0),
      Fate::GivenUp(OutcomeKind::Displaced)
    )]
  );
}

/// An output that counts its drops, and whose drop panics where its test says so, but never in a
/// drop that an unwind runs.
struct Fragile {
  drops: Arc<AtomicUsize>,
  panics: bool,
}

impl Drop for Fragile {
  fn drop(&mut self) {
    self.drops.fetch_add(1, Ordering::SeqCst);
    if self.panics && !std::thread::panicking() {
      panic!("an output whose drop panics");
    }
  }
}

/// What a door's poll unwound with, as text: a poll that returned fails the law.
fn unwound<R>(poll: impl FnOnce() -> R) -> Utf8Bytes {
  match catch_unwind(AssertUnwindSafe(poll)) {
    Ok(_) => panic!("the downstream's own panic goes on to the body"),
    Err(payload) => {
      let said = message(&*payload);
      dispose(payload);
      said
    }
  }
}

#[test]
fn a_poll_ready_that_panics_goes_on_once_its_output_is_let_go() {
  let log = Log::default();
  let below = Below::<Fragile>::new(8, &log);
  let mut turn = by_hand(&[7], &log);
  let stub = Arc::clone(&turn.stubs[0]);
  let record = Arc::clone(&turn.record);
  let cell = DownstreamCell::new();
  assert!(cell.fill(below.edge(), &mut Vec::new()).is_ok());
  let drops = Arc::new(AtomicUsize::new(0));
  let output = Fragile {
    drops: Arc::clone(&drops),
    panics: true,
  };
  let mut emit = Emit::new(0, output);
  let cx = &mut Context::from_waker(Waker::noop());
  below.panic_next_ready();
  let (polled, caught) = {
    let mut doors = MemberDoors::new(
      &mut turn.ledger,
      &turn.claims,
      Downward {
        cell: &cell,
        late: &turn.late,
        flusher: Waker::noop(),
        record: &turn.record,
        by: None,
      },
      &turn.filed,
      turn.doors.state(),
    );
    let polled = Doors::<Fragile, u64>::poll_emit(&mut doors, cx, &mut emit);
    (polled, doors.caught())
  };
  let Poll::Ready(Err(EmitError::GivenUp(returned))) = polled else {
    panic!("a poll_ready panic gives the item up and hands the output back");
  };
  assert_eq!(calls(&caught), [CallbackKind::PollReady]);
  assert_eq!(
    message(caught[0].payload()).as_str(),
    "a poll_ready that panics"
  );
  assert!(emit.output.is_none());
  assert_eq!(drops.load(Ordering::SeqCst), 0);
  discard(returned);
  assert_eq!(drops.load(Ordering::SeqCst), 1);
  // The clone was let go, the cell reads vacated, the count moved, and the item was given up.
  assert!(cell.is_vacated());
  assert!(!cell.is_parked());
  assert_eq!(below.clones(), 0);
  assert_eq!(record.faults(), 1);
  assert!(turn.doors.vacated.load(Ordering::Relaxed));
  assert_eq!(
    stub.outcome(),
    Some(Err(Unanswered::Displaced(Displacement::Undelivered)))
  );
  assert_eq!(
    owed(&turn.late),
    [(
      7,
      Position::in_lane(batch_lane(), 0),
      Fate::GivenUp(OutcomeKind::Displaced)
    )]
  );
}

#[test]
fn a_downstream_clone_that_panics_goes_on_once_the_output_is_let_go() {
  let log = Log::default();
  let below = Below::<Fragile>::new(0, &log);
  let mut turn = by_hand(&[7], &log);
  let stub = Arc::clone(&turn.stubs[0]);
  let record = Arc::clone(&turn.record);
  let cell = DownstreamCell::new();
  assert!(cell.fill(below.edge(), &mut Vec::new()).is_ok());
  let drops = Arc::new(AtomicUsize::new(0));
  let cx = &mut Context::from_waker(Waker::noop());
  let (polled, caught) = {
    let mut doors = MemberDoors::new(
      &mut turn.ledger,
      &turn.claims,
      Downward {
        cell: &cell,
        late: &turn.late,
        flusher: Waker::noop(),
        record: &turn.record,
        by: None,
      },
      &turn.filed,
      turn.doors.state(),
    );
    // An earlier door, with no room below, leaves its wait in the clone.
    let earlier = Fragile {
      drops: Arc::clone(&drops),
      panics: false,
    };
    let mut earlier = Emit::new(0, earlier);
    assert!(Doors::<Fragile, u64>::poll_emit(&mut doors, cx, &mut earlier).is_pending());
    assert!(cell.is_parked());

    // The next door's first poll changes that clone for a fresh one, and the clone panics.
    below.panic_next_clone();
    let next = Fragile {
      drops: Arc::clone(&drops),
      panics: true,
    };
    let mut next = Emit::new(0, next);
    let polled = Doors::<Fragile, u64>::poll_emit(&mut doors, cx, &mut next);
    assert!(next.output.is_none());
    (polled, doors.caught())
  };
  let Poll::Ready(Err(EmitError::GivenUp(returned))) = polled else {
    panic!("a clone panic gives the item up and hands the output back");
  };
  assert_eq!(calls(&caught), [CallbackKind::Clone]);
  assert_eq!(
    message(caught[0].payload()).as_str(),
    "a clone of the downstream that panics"
  );
  // Dropping `earlier` above dropped its Fragile (panics = false); `returned` is still live.
  assert_eq!(drops.load(Ordering::SeqCst), 1);
  discard(returned);
  assert_eq!(drops.load(Ordering::SeqCst), 2);
  // The clone that held the earlier wait was let go, the cell reads vacated, and the item was
  // given up.
  assert!(cell.is_vacated());
  assert!(!cell.is_parked());
  assert_eq!(below.clones(), 0);
  assert_eq!(below.permits(), 0);
  assert_eq!(record.faults(), 1);
  assert!(turn.doors.vacated.load(Ordering::Relaxed));
  assert_eq!(
    stub.outcome(),
    Some(Err(Unanswered::Displaced(Displacement::Undelivered)))
  );
  assert_eq!(
    owed(&turn.late),
    [(
      7,
      Position::in_lane(batch_lane(), 0),
      Fate::GivenUp(OutcomeKind::Displaced)
    )]
  );
}

/// What the test of an emit let go while it waits counts of its output: the output's drops, and
/// those that ran while the thread was unwinding.
#[derive(Default)]
struct Shards {
  dropped: AtomicUsize,
  dropped_unwinding: AtomicUsize,
}

/// An output whose drop panics, but never in a drop that an unwind runs.
struct Shattering(Arc<Shards>);

impl Drop for Shattering {
  fn drop(&mut self) {
    self.0.dropped.fetch_add(1, Ordering::SeqCst);
    if std::thread::panicking() {
      self.0.dropped_unwinding.fetch_add(1, Ordering::SeqCst);
    } else {
      panic!("an output whose drop panics");
    }
  }
}

#[test]
fn an_emit_let_go_while_it_waits_lets_its_output_go_under_a_catch() {
  let log = Log::default();
  let below = Below::<Shattering>::new(0, &log);
  let mut turn = by_hand(&[7], &log);
  let cell = DownstreamCell::new();
  assert!(cell.fill(below.edge(), &mut Vec::new()).is_ok());
  let shards = Arc::new(Shards::default());
  let mut emit = Emit::new(0, Shattering(Arc::clone(&shards)));
  let mut doors = MemberDoors::new(
    &mut turn.ledger,
    &turn.claims,
    Downward {
      cell: &cell,
      late: &turn.late,
      flusher: Waker::noop(),
      record: &turn.record,
      by: None,
    },
    &turn.filed,
    turn.doors.state(),
  );
  let cx = &mut Context::from_waker(Waker::noop());

  // No room below: the door waits, with its output back in the emit, unsent.
  assert!(Doors::<Shattering, u64>::poll_emit(&mut doors, cx, &mut emit).is_pending());
  assert!(emit.output.is_some());

  // The body lets the door go. The output's drop panics, and the panic stays inside the emit's.
  let dropped = catch_unwind(AssertUnwindSafe(move || drop(emit)));
  assert!(dropped.is_ok());
  assert_eq!(shards.dropped.load(Ordering::SeqCst), 1);
  assert_eq!(shards.dropped_unwinding.load(Ordering::SeqCst), 0);
}

/// Member 0's first state: whose hands the laws below hold.
const fn member() -> Member {
  Member::new(MemberIndex::new(0), Generation::new(0))
}

/// A loss of member 0's first state, of the tests' team.
fn loss(kind: LossKind, in_hand: usize, reason: &str) -> Loss {
  Loss::new(
    Utf8Bytes::from(LABEL),
    member(),
    kind,
    in_hand,
    Utf8Bytes::copy_from_str(reason),
  )
}

/// A displaced outcome, by `loss`.
fn displaced(loss: &Loss) -> Option<Result<u64, Unanswered<&'static str>>> {
  Some(Err(Unanswered::Displaced(Displacement::Lost(loss.clone()))))
}

/// The hands the laws below hold: of a team of the tests', whose node below takes numbers.
type BenchHands = Hands<Item, Ticket, Edge<u64>, u64>;

/// What the laws of the hands stand on: their log, the node below, the team's channel, and what the
/// hands share with their member and their team.
struct Bench {
  log: Log,
  below: Below<u64>,
  resolved: Resolved<Priority>,
  tx: Tx,
  rx: Rx,
  claims: Arc<Claims<Ticket>>,
  cell: Arc<DownstreamCell<Edge<u64>, u64>>,
  quarantine: Arc<Quarantine>,
  suspects: Resent<Item>,
  flusher: Waker,
  raised: Arc<Counter>,
  late: Arc<LateMarks<u64>>,
  lends: Arc<LateLends<Ticket>>,
  record: Arc<Record>,
  doors: DoorPlumbing,
}

impl Bench {
  /// A bench whose node below has eight units of room, and whose suspects lane keeps what it is
  /// sent; or, with `Some(full)`, hands it back so.
  fn new(refusal: Option<bool>) -> Self {
    Self::with_room(8, refusal)
  }

  /// A bench as [`new`](Self::new) makes it, whose node below has `room` units of room.
  fn with_room(room: usize, refusal: Option<bool>) -> Self {
    let log = Log::default();
    let below = Below::new(room, &log);
    let resolved = fixtures::resolved(1, 4);
    let (tx, rx) = fixtures::channel(&resolved);
    let cell = Arc::new(DownstreamCell::new());
    assert!(cell.fill(below.edge(), &mut Vec::new()).is_ok());
    let suspects = match refusal {
      None => Resent::keeping(&log),
      Some(full) => Resent::refusing(full, &log),
    };
    let (raised, flusher) = Counter::waker();
    Self {
      log,
      below,
      resolved,
      tx,
      rx,
      claims: Arc::new(Claims::new()),
      cell,
      quarantine: Arc::new(Quarantine::new(8)),
      suspects,
      flusher,
      raised,
      late: Arc::new(LateMarks::new()),
      lends: Arc::new(LateLends::new()),
      record: record(),
      doors: DoorPlumbing::new(),
    }
  }

  /// Sends `items` through the batch lane, and answers each ticket's stub.
  fn send(&self, items: &[Item]) -> Vec<Arc<Stub>> {
    items
      .iter()
      .map(|&item| {
        let (ticket, stub) = Ticket::new(item.id, &self.log);
        let permit = self
          .tx
          .try_reserve(Band::Work(Priority::Batch))
          .expect("the batch lane has room");
        assert!(pooled::send(permit, Envelope::new(item, ticket)).is_ok());
        stub
      })
      .collect()
  }

  /// What one take of a member's brings.
  fn take(&self) -> Batch<Item, Ticket, Priority> {
    let mut batch = Vec::new();
    assert!(
      self
        .rx
        .try_recv_many(&mut batch, self.resolved.quota())
        .is_ok()
    );
    batch
  }

  /// The hands of member 0's first state, over this bench's shares.
  fn hands(&self) -> BenchHands {
    let shares = Shares {
      claims: Arc::clone(&self.claims),
      downstream: Arc::clone(&self.cell),
      request: Arc::new(crate::requests::GenRequestCell::new()),
      services: Arc::new(crate::requests::ServiceCell::empty()),
      quarantine: Arc::clone(&self.quarantine),
      suspects: Box::new(self.suspects.clone()),
      flusher: self.flusher.clone(),
      late: Arc::clone(&self.late),
      lends: Arc::clone(&self.lends),
      record: Arc::clone(&self.record),
      fingerprint,
    };
    Hands::new(member(), Utf8Bytes::from(LABEL), shares)
  }

  /// A turn by hand: `items` are sent and taken, lent, and begun, and the hands run to the call.
  /// Answers the hands, and each ticket's stub.
  fn turn(&self, items: &[Item]) -> (BenchHands, Vec<Arc<Stub>>) {
    let stubs = self.send(items);
    let mut batch = self.take();
    let mut hands = self.hands();
    assert_eq!(hands.lend(|into| open_batch(&mut batch, into)), Lent::Turn);
    hands.begin();
    loop {
      match hands.run(&self.doors.heartbeat, &self.doors.beat) {
        Ran::More => {}
        Ran::Call => break,
        ran => panic!("a turn whose entries were lent comes to its call: {ran:?}"),
      }
    }
    (hands, stubs)
  }

  /// The marks the node below was told, in order.
  fn marks(&self) -> Vec<(Mark, Filing)> {
    self.below.marks()
  }
}

/// Runs `hands` until its turn is done, or its member exits. Answers each run, by name, and the
/// fact it sealed, where it sealed one.
fn finish<I, G: Claim, D: Downstream<G::Origin, O>, O>(
  hands: &mut Hands<I, G, D, O>,
) -> (Vec<&'static str>, Option<Fact>)
where
  G::Fault: fmt::Display,
{
  let heartbeat = Heartbeat::new();
  let beat = Beat::new();
  let mut ran = Vec::new();
  let mut fact = None;
  loop {
    match hands.run(&heartbeat, &beat) {
      Ran::More => ran.push("More"),
      Ran::DropState => ran.push("DropState"),
      Ran::Report(unsealed) => {
        ran.push("Report");
        fact = Some(unsealed.seal());
      }
      Ran::Exit => {
        ran.push("Exit");
        return (ran, fact);
      }
      Ran::Done => {
        ran.push("Done");
        return (ran, fact);
      }
      Ran::Call => panic!("no second call comes in one turn"),
      Ran::Rest { .. } => panic!("no item of these turns rests"),
      Ran::Fenced => panic!("a non-fenced turn does not meet the fence"),
    }
  }
}

/// A payload of a panic that says nothing.
fn silent() -> Ended<&'static str> {
  Ended::panicked(Box::new(()))
}

#[test]
fn p12_an_item_that_emitted_is_displaced_at_a_loss() {
  let mut bench = Bench::new(None);
  let (mut hands, stubs) = bench.turn(&[Item::new(1), Item::new(2)]);
  let emitted = hands.with_doors(bench.doors.state(), |_, doors| {
    doors.poll_emit(
      &mut Context::from_waker(Waker::noop()),
      &mut Emit::new(0, 10_u64),
    )
  });
  assert!(matches!(emitted, Poll::Ready(Ok(()))));
  hands.conclude(silent());
  let (ran, fact) = finish(&mut hands);

  let lost = loss(LossKind::Panicked, 2, "");
  assert_eq!(stubs[0].outcome(), displaced(&lost));
  let displaced_fate = Fate::GivenUp(OutcomeKind::Displaced);
  assert!(
    bench
      .marks()
      .contains(&(Mark::Settled(displaced_fate), filing(1, 0)))
  );
  let resent = bench.suspects.take();
  assert_eq!(resent.len(), 1);
  assert_eq!(stubs[1].outcome(), None);
  assert!(bench.marks().contains(&(Mark::Requeued, filing(2, 1))));
  assert_eq!(ran, ["More", "More", "DropState", "Report", "Exit"]);
  assert!(matches!(
    fact,
    Some(Fact::Lost {
      kind: LossKind::Panicked,
      turn: TurnKind::Fresh,
      left: 2,
      blamed: false,
      ..
    })
  ));

  // The suspect is the second item's: its guard is the one that was first received there.
  let (item, guard, origin) = resent
    .into_iter()
    .next()
    .expect("one suspect was sent")
    .open();
  assert_eq!(
    (item.id, origin, guard.first()),
    (2, 2, Some(Position::in_lane(batch_lane(), 1)))
  );
  let _ = guard.into_claim(&mut Vec::new());
}

#[test]
fn the_claims_are_lent_before_any_code_of_a_callers_runs() {
  let bench = Bench::new(None);
  let stubs = bench.send(&[Item::new(1), Item::new(2), Item::new(3)]);
  let mut batch = bench.take();
  let mut hands = bench.hands();
  assert_eq!(hands.lend(|into| open_batch(&mut batch, into)), Lent::Turn);
  assert_eq!(bench.claims.in_hand(), 3);

  // A reclaim's close finds every claim lent, and settles each.
  let lost = loss(LossKind::Stalled, 3, "");
  let outcome: Unanswered<Infallible> = Unanswered::Displaced(Displacement::Lost(lost.clone()));
  let closed = bench.claims.close(outcome.clone(), &mut Vec::new());
  assert_eq!(closed.len(), 3);
  for claim in closed {
    claim.settle(
      Outcome::Unanswered(outcome.cast()),
      &Tally::new(),
      &mut Vec::new(),
    );
  }
  for stub in &stubs {
    assert_eq!(stub.outcome(), displaced(&lost));
    assert_eq!(stub.readings(), 0);
    assert_eq!(stub.origins(), 1);
  }
}

#[test]
fn a_lost_batch_is_asked_again_alone_each_under_its_first_place() {
  let bench = Bench::new(None);
  let (mut hands, stubs) = bench.turn(&[Item::new(1), Item::new(2), Item::new(3)]);
  hands.conclude(silent());
  let (_, fact) = finish(&mut hands);

  let begun = (0..3).map(|at| (Mark::Begun, filing(at + 1, at)));
  let requeued = (0..3).map(|at| (Mark::Requeued, filing(at + 1, at)));
  assert_eq!(bench.marks(), begun.chain(requeued).collect::<Vec<_>>());
  // Each `requeued` stands before its own item's envelope.
  let asked_again: Vec<Entry> = bench
    .log
    .entries()
    .into_iter()
    .filter(|entry| matches!(entry, Entry::Mark(Mark::Requeued, _) | Entry::Envelope))
    .collect();
  let expected: Vec<Entry> = (0..3)
    .flat_map(|at| {
      [
        Entry::Mark(Mark::Requeued, filing(at + 1, at)),
        Entry::Envelope,
      ]
    })
    .collect();
  assert_eq!(asked_again, expected);

  let resent = bench.suspects.take();
  assert_eq!(resent.len(), 3);
  let lost = resent[0]
    .batch()
    .cloned()
    .expect("a suspect carries its lost batch");
  assert_eq!(lost.member(), member());
  for ((ordinal, id), envelope) in (0..).zip(1..).zip(resent) {
    let batch = envelope.batch().expect("a suspect carries its lost batch");
    assert!(Arc::ptr_eq(batch, &lost));
    let (item, guard, origin) = envelope.open();
    assert_eq!(
      (item.id, origin, guard.first()),
      (id, id, Some(Position::in_lane(batch_lane(), ordinal)))
    );
    let _ = guard.into_claim(&mut Vec::new());
  }
  assert!(stubs.iter().all(|stub| stub.outcome().is_none()));
  assert!(matches!(
    fact,
    Some(Fact::Lost {
      left: 3,
      blamed: false,
      ..
    })
  ));
}

#[test]
fn an_isolate_into_a_closed_channel_reads_displaced() {
  for full in [false, true] {
    let bench = Bench::new(Some(full));
    let (mut hands, stubs) = bench.turn(&[Item::new(1), Item::new(2)]);
    hands.conclude(silent());
    let (ran, _) = finish(&mut hands);
    assert_eq!(ran, ["More", "More", "DropState", "Report", "Exit"]);

    let lost = loss(LossKind::Panicked, 2, "");
    for stub in &stubs {
      assert_eq!(stub.outcome(), displaced(&lost));
    }
    assert_eq!(
      bench.marks(),
      [
        (Mark::Begun, filing(1, 0)),
        (Mark::Begun, filing(2, 1)),
        (Mark::Requeued, filing(1, 0)),
        (
          Mark::Settled(Fate::GivenUp(OutcomeKind::Displaced)),
          filing(1, 0)
        ),
        (Mark::Requeued, filing(2, 1)),
        (
          Mark::Settled(Fate::GivenUp(OutcomeKind::Displaced)),
          filing(2, 1)
        ),
      ]
    );
    assert_eq!(
      bench.log.entries(),
      [
        Entry::Mark(Mark::Begun, filing(1, 0)),
        Entry::Mark(Mark::Begun, filing(2, 1)),
        Entry::Mark(Mark::Requeued, filing(1, 0)),
        Entry::Settled(1, OutcomeKind::Displaced),
        Entry::Mark(
          Mark::Settled(Fate::GivenUp(OutcomeKind::Displaced)),
          filing(1, 0)
        ),
        Entry::Mark(Mark::Requeued, filing(2, 1)),
        Entry::Settled(2, OutcomeKind::Displaced),
        Entry::Mark(
          Mark::Settled(Fate::GivenUp(OutcomeKind::Displaced)),
          filing(2, 1)
        ),
      ]
    );
    let defects = hands.defects();
    if full {
      let defect = Defect::new(SUSPECTS_FULL);
      assert_eq!(defects, [defect.clone(), defect]);
    } else {
      assert!(defects.is_empty());
    }
    assert!(hands.caught().is_empty());
  }
}

#[test]
fn a_members_own_loss_is_the_one_its_supervisor_tells() {
  let mut bench = Bench::new(None);
  let (mut hands, stubs) = bench.turn(&[Item::new(1), Item::new(2), Item::new(3)]);
  let called = hands.with_doors(bench.doors.state(), |_, doors| {
    let answered = Doors::<u64, u64>::answer(doors, 0, 1);
    let emitted = doors.poll_emit(
      &mut Context::from_waker(Waker::noop()),
      &mut Emit::new(1, 20_u64),
    );
    (answered.is_ok(), matches!(emitted, Poll::Ready(Ok(()))))
  });
  assert_eq!(called, (true, true));
  hands.conclude(Ended::panicked(Box::new("boom")));
  let (_, fact) = finish(&mut hands);

  let Some(Err(Unanswered::Displaced(Displacement::Lost(lost)))) = stubs[1].outcome() else {
    panic!("the item that emitted is displaced by its member's loss");
  };
  assert_eq!(lost, loss(LossKind::Panicked, 2, "boom"));

  // The sealed fact, fed to a supervisor of that team, whose member serves.
  let team = TeamOptions::new(
    LABEL,
    Width::Fixed(NonZeroUsize::MIN),
    Limit::After(Duration::from_secs(60)),
    Limit::Unlimited,
  );
  let (mut watch, _) = Supervisor::launch(
    &team,
    NonZeroUsize::MIN,
    MemberKind::Thread,
    Moment::from_nanos(0),
  );
  watch.handle(
    Moment::from_nanos(1_000_000_000),
    supervisor::Input::Fact(Fact::Built(member())),
  );
  assert_eq!(watch.phase(), Phase::Running);
  let fact = fact.expect("a lost turn reports its loss");
  let mut told = Vec::new();
  for action in watch.handle(
    Moment::from_nanos(2_000_000_000),
    supervisor::Input::Fact(fact),
  ) {
    if let supervisor::Action::Tell(Event::Lost(report)) = action {
      told.push(report.loss().clone());
    }
  }
  assert_eq!(told, [lost]);
}

/// A fault whose `Display` panics.
struct Unwritable;

impl fmt::Display for Unwritable {
  fn fmt(&self, _: &mut fmt::Formatter<'_>) -> fmt::Result {
    panic!("a fault whose `Display` panics")
  }
}

/// Each outcome a `Declares` was settled with: its name, and the loss that displaced it.
type Settled = Arc<std::sync::Mutex<Vec<(OutcomeKind, Option<Loss>)>>>;

/// A claim whose fault is `Unwritable`, and which keeps each outcome it is settled with.
struct Declares(Settled);

impl Claim for Declares {
  type Answer = u64;
  type Fault = Unwritable;
  type Origin = u64;

  fn origin(&self) -> u64 {
    1
  }

  fn settle(self, outcome: Outcome<u64, Unwritable>) {
    let displaced = match &outcome {
      Outcome::Unanswered(Unanswered::Displaced(Displacement::Lost(loss))) => Some(loss.clone()),
      Outcome::Answered(_) | Outcome::Unanswered(_) => None,
    };
    self
      .0
      .lock()
      .unwrap_or_else(std::sync::PoisonError::into_inner)
      .push((outcome.kind(), displaced));
  }
}

/// The sender of a team whose claims are `Declares`.
type DeclaresTx = fairlane::Sender<Banded<Item, Declares, Priority>, Band<Priority>>;

/// The receiver of a team whose claims are `Declares`.
type DeclaresRx = fairlane::Receiver<Banded<Item, Declares, Priority>, Band<Priority>>;

#[test]
fn a_fatal_fault_whose_display_panics_is_lost_as_declared() {
  let log = Log::default();
  let below = Below::<u64>::new(8, &log);
  let resolved = fixtures::resolved(1, 4);
  let (tx, rx): (DeclaresTx, DeclaresRx) =
    fairlane::channel(resolved.bands().clone()).expect("a resolved team's channel is made");
  let settled = Settled::default();
  let permit = tx
    .try_reserve(Band::Work(Priority::Batch))
    .expect("the batch lane has room");
  let envelope = Envelope::new(Item::new(1), Declares(Arc::clone(&settled)));
  assert!(pooled::send(permit, envelope).is_ok());
  let mut batch = Vec::new();
  assert_eq!(rx.try_recv_many(&mut batch, resolved.quota()), Ok(1));
  // Closed once the item is taken: the item that the loss asks again is handed back.
  assert!(tx.close());
  let cell = Arc::new(DownstreamCell::new());
  assert!(cell.fill(below.edge(), &mut Vec::new()).is_ok());
  let shares = Shares {
    claims: Arc::new(Claims::new()),
    downstream: cell,
    request: Arc::new(crate::requests::GenRequestCell::new()),
    services: Arc::new(crate::requests::ServiceCell::empty()),
    quarantine: Arc::new(Quarantine::new(8)),
    suspects: Box::new(tx.clone()),
    flusher: Waker::noop().clone(),
    late: Arc::new(LateMarks::new()),
    lends: Arc::new(LateLends::new()),
    record: record(),
    fingerprint,
  };
  let mut hands: Hands<Item, Declares, Edge<u64>, u64> =
    Hands::new(member(), Utf8Bytes::from(LABEL), shares);
  let heartbeat = Heartbeat::new();
  let beat = Beat::new();
  assert_eq!(hands.lend(|into| open_batch(&mut batch, into)), Lent::Turn);
  hands.begin();
  assert!(matches!(hands.run(&heartbeat, &beat), Ran::Call));

  let concluded = catch_unwind(AssertUnwindSafe(|| {
    hands.conclude(Ended::returned(Err(Fault::Fatal(Unwritable))));
  }));
  assert!(
    concluded.is_ok(),
    "a fault's `Display` that panics does not unwind the conclusion"
  );
  let caught = hands.caught();
  assert_eq!(calls(&caught), [CallbackKind::Display]);
  assert_eq!(
    message(caught[0].payload()).as_str(),
    "a fault whose `Display` panics"
  );

  // The declared loss goes on: the item is asked again, comes back, and is displaced by its
  // member's own loss, which says what was said of the fault.
  let (ran, fact) = finish(&mut hands);
  assert_eq!(ran, ["More", "DropState", "Report", "Exit"]);
  let lost = loss(LossKind::Declared, 1, FAULT_UNWRITTEN);
  assert_eq!(
    *settled
      .lock()
      .unwrap_or_else(std::sync::PoisonError::into_inner),
    [(OutcomeKind::Displaced, Some(lost))]
  );
  match fact {
    Some(Fact::Lost {
      kind: LossKind::Declared,
      left: 1,
      reason,
      ..
    }) => assert_eq!(reason.as_str(), FAULT_UNWRITTEN),
    fact => panic!("a declared loss is reported: {fact:?}"),
  }
}

#[test]
fn a_wake_token_is_let_go_at_the_lend() {
  let bench = Bench::new(None);
  assert!(bench.tx.try_send(Band::Wake, Banded::Wake).is_ok());
  let mut batch = bench.take();
  assert_eq!(batch.len(), 1);
  let mut hands = bench.hands();
  assert_eq!(
    hands.lend(|into| open_batch(&mut batch, into)),
    Lent::Nothing
  );
  assert!(batch.is_empty());
  assert_eq!(bench.claims.in_hand(), 0);
  assert!(bench.marks().is_empty());
  assert!(hands.caught().is_empty());
}

#[test]
fn a_withdrawn_entry_is_refused_before_the_lend() {
  // An entry beside it is lent.
  let bench = Bench::new(None);
  let stubs = bench.send(&[Item::new(1), Item::new(2)]);
  stubs[0].let_go();
  let mut batch = bench.take();
  let mut hands = bench.hands();
  assert_eq!(hands.lend(|into| open_batch(&mut batch, into)), Lent::Turn);
  hands.begin();
  assert!(matches!(
    hands.run(&bench.doors.heartbeat, &bench.doors.beat),
    Ran::More
  ));
  assert!(matches!(
    hands.run(&bench.doors.heartbeat, &bench.doors.beat),
    Ran::Call
  ));
  assert_eq!(stubs[0].outcome(), Some(Err(Unanswered::Withdrawn)));
  assert_eq!(
    bench.log.entries()[1..],
    [
      Entry::Mark(
        Mark::Settled(Fate::GivenUp(OutcomeKind::Withdrawn)),
        filing(1, 0)
      ),
      Entry::Flush,
      Entry::Mark(Mark::Begun, filing(2, 1)),
    ]
  );
  let flushes = bench.below.flushes();
  assert_eq!(flushes.len(), 1);
  #[cfg(not(miri))]
  assert!(flushes[0].will_wake(&bench.flusher));
  let before = bench.raised.wakes();
  flushes[0].wake_by_ref();
  assert_eq!(bench.raised.wakes(), before + 1);

  // None is: no lend comes, and the flush is polled before the turn's end.
  let bench = Bench::new(None);
  let stubs = bench.send(&[Item::new(1)]);
  stubs[0].let_go();
  let mut batch = bench.take();
  let mut hands = bench.hands();
  assert_eq!(hands.lend(|into| open_batch(&mut batch, into)), Lent::Turn);
  hands.begin();
  assert!(matches!(
    hands.run(&bench.doors.heartbeat, &bench.doors.beat),
    Ran::More
  ));
  assert!(matches!(
    hands.run(&bench.doors.heartbeat, &bench.doors.beat),
    Ran::Done
  ));
  assert_eq!(stubs[0].outcome(), Some(Err(Unanswered::Withdrawn)));
  assert_eq!(
    bench.marks(),
    [(
      Mark::Settled(Fate::GivenUp(OutcomeKind::Withdrawn)),
      filing(1, 0)
    )]
  );
  assert_eq!(bench.below.flushes().len(), 1);
}

#[test]
fn a_quarantined_entry_is_refused_with_the_loss_that_blamed_it() {
  let bench = Bench::new(None);
  let blamed = Loss::new(
    Utf8Bytes::from(LABEL),
    Member::new(MemberIndex::new(1), Generation::new(0)),
    LossKind::Panicked,
    1,
    Utf8Bytes::from("earlier"),
  );
  bench
    .quarantine
    .add(Fingerprint::new([5; 32]), blamed.clone());
  let stubs = bench.send(&[Item::new(1).with_fingerprint(5)]);
  let mut batch = bench.take();
  let mut hands = bench.hands();
  assert_eq!(hands.lend(|into| open_batch(&mut batch, into)), Lent::Turn);
  hands.begin();
  assert!(matches!(
    hands.run(&bench.doors.heartbeat, &bench.doors.beat),
    Ran::More
  ));
  assert!(matches!(
    hands.run(&bench.doors.heartbeat, &bench.doors.beat),
    Ran::Done
  ));
  assert_eq!(
    stubs[0].outcome(),
    Some(Err(Unanswered::Quarantined(blamed)))
  );
}

#[test]
fn a_batch_of_withdrawn_and_quarantined_entries_settles_each_with_its_own_outcome_in_order() {
  let bench = Bench::new(None);
  let first = loss(LossKind::Panicked, 1, "first");
  let second = loss(LossKind::Declared, 2, "second");
  bench
    .quarantine
    .add(Fingerprint::new([5; 32]), first.clone());
  bench
    .quarantine
    .add(Fingerprint::new([6; 32]), second.clone());
  // Two entries of one quarantined content, one of another, and a withdrawn entry between them
  // whose content is quarantined too: its caller's letting go is what stands against it.
  let stubs = bench.send(&[
    Item::new(1).with_fingerprint(5),
    Item::new(2).with_fingerprint(5),
    Item::new(3).with_fingerprint(6),
    Item::new(4).with_fingerprint(5),
  ]);
  stubs[1].let_go();
  let mut batch = bench.take();
  let mut hands = bench.hands();
  assert_eq!(hands.lend(|into| open_batch(&mut batch, into)), Lent::Turn);
  hands.begin();
  for _ in 0..4 {
    assert!(matches!(
      hands.run(&bench.doors.heartbeat, &bench.doors.beat),
      Ran::More
    ));
  }
  assert!(matches!(
    hands.run(&bench.doors.heartbeat, &bench.doors.beat),
    Ran::Done
  ));
  assert_eq!(
    stubs[0].outcome(),
    Some(Err(Unanswered::Quarantined(first.clone())))
  );
  assert_eq!(stubs[1].outcome(), Some(Err(Unanswered::Withdrawn)));
  assert_eq!(
    stubs[2].outcome(),
    Some(Err(Unanswered::Quarantined(second)))
  );
  assert_eq!(
    stubs[3].outcome(),
    Some(Err(Unanswered::Quarantined(first)))
  );
  // The order of the refusals is in the log: each entry was settled in its place in the batch.
  let settled: Vec<_> = bench
    .marks()
    .into_iter()
    .filter(|(mark, _)| matches!(mark, Mark::Settled(_)))
    .collect();
  let quarantined = Mark::Settled(Fate::GivenUp(OutcomeKind::Quarantined));
  let withdrawn = Mark::Settled(Fate::GivenUp(OutcomeKind::Withdrawn));
  assert_eq!(
    settled,
    [
      (quarantined, filing(1, 0)),
      (withdrawn, filing(2, 1)),
      (quarantined, filing(3, 2)),
      (quarantined, filing(4, 3)),
    ]
  );
}

#[test]
fn a_suspect_blamed_alone_explains_its_batch_once() {
  let bench = Bench::new(None);
  let lost = Arc::new(LostBatch::new(Member::new(
    MemberIndex::new(1),
    Generation::new(0),
  )));
  let mut stubs = Vec::new();
  for (ordinal, id) in (0..).zip([1, 2]) {
    let (ticket, stub) = Ticket::new(id, &bench.log);
    let (mut guard, origin) = Guarded::with_copy(ticket);
    guard.receive(Priority::Batch, ordinal);
    let suspect = Envelope::suspect(Item::new(id), guard, origin, Arc::clone(&lost));
    assert!(pooled::resend(&bench.tx, suspect).is_ok());
    stubs.push(stub);
  }

  let mut explains = Vec::new();
  for _ in 0..2 {
    let mut batch = bench.take();
    let mut hands = bench.hands();
    assert_eq!(hands.lend(|into| open_batch(&mut batch, into)), Lent::Turn);
    hands.begin();
    assert!(matches!(
      hands.run(&bench.doors.heartbeat, &bench.doors.beat),
      Ran::Call
    ));
    hands.conclude(silent());
    let (ran, fact) = finish(&mut hands);
    assert_eq!(ran, ["More", "More", "DropState", "More", "Report", "Exit"]);
    match fact {
      Some(Fact::Lost {
        turn: TurnKind::Suspect,
        blamed: true,
        explains: explained,
        ..
      }) => explains.push(explained),
      fact => panic!("a suspect blamed alone reports its loss: {fact:?}"),
    }
  }
  assert_eq!(explains, [Some(lost.member()), None]);
  let blamed = loss(LossKind::Panicked, 1, "");
  for stub in &stubs {
    assert_eq!(
      stub.outcome(),
      Some(Err(Unanswered::Blamed(blamed.clone())))
    );
  }
}

/// The `Lost` fact of member 0's first state, at a panic in a suspect's turn.
fn suspects_loss(blamed: bool, explains: Option<Member>) -> Fact {
  Fact::Lost {
    member: member(),
    kind: LossKind::Panicked,
    turn: TurnKind::Suspect,
    left: 1,
    blamed,
    explains,
    reason: Utf8Bytes::new(),
  }
}

#[test]
fn a_suspect_settled_first_by_its_supervisor_leaves_the_explanation_to_one_that_is_blamed() {
  let bench = Bench::new(None);
  let lost = Arc::new(LostBatch::new(Member::new(
    MemberIndex::new(1),
    Generation::new(0),
  )));
  let mut stubs = Vec::new();
  for (ordinal, id) in (0..).zip([1, 2]) {
    let (ticket, stub) = Ticket::new(id, &bench.log);
    let (mut guard, origin) = Guarded::with_copy(ticket);
    guard.receive(Priority::Batch, ordinal);
    let suspect = Envelope::suspect(Item::new(id), guard, origin, Arc::clone(&lost));
    assert!(pooled::resend(&bench.tx, suspect).is_ok());
    stubs.push(stub);
  }

  // The first suspect's state panics. Before its member settles the item `Blamed`, the reclaim at
  // an abort's grace settles the claim `Stopped`.
  let mut batch = bench.take();
  let mut hands = bench.hands();
  let heartbeat = Heartbeat::new();
  let beat = Beat::new();
  assert_eq!(hands.lend(|into| open_batch(&mut batch, into)), Lent::Turn);
  hands.begin();
  assert!(matches!(hands.run(&heartbeat, &beat), Ran::Call));
  hands.conclude(silent());
  // The first action reads the item's fingerprint, with its claim at rest.
  assert!(matches!(
    hands.run(&bench.doors.heartbeat, &bench.doors.beat),
    Ran::More
  ));
  let aborting: Unanswered<Infallible> = Unanswered::Stopped(Stopping::Aborting);
  for claim in bench.claims.close(aborting.clone(), &mut Vec::new()) {
    claim.settle(
      Outcome::Unanswered(aborting.cast()),
      &Tally::new(),
      &mut Vec::new(),
    );
  }
  let (ran, first) = finish(&mut hands);
  assert_eq!(ran, ["More", "DropState", "More", "Report", "Exit"]);
  // That member blamed nothing, and its fact explains nothing.
  assert_eq!(first, Some(suspects_loss(false, None)));
  assert_eq!(
    stubs[0].outcome(),
    Some(Err(Unanswered::Stopped(Stopping::Aborting)))
  );

  // The second suspect's member, a state with claims of its own, blames its item, and its fact
  // explains the batch's loss.
  let shares = Shares {
    claims: Arc::new(Claims::new()),
    downstream: Arc::clone(&bench.cell),
    request: Arc::new(crate::requests::GenRequestCell::new()),
    services: Arc::new(crate::requests::ServiceCell::empty()),
    quarantine: Arc::clone(&bench.quarantine),
    suspects: Box::new(bench.suspects.clone()),
    flusher: bench.flusher.clone(),
    late: Arc::new(LateMarks::new()),
    lends: Arc::new(LateLends::new()),
    record: record(),
    fingerprint,
  };
  let mut hands: BenchHands = Hands::new(member(), Utf8Bytes::from(LABEL), shares);
  let mut batch = bench.take();
  let heartbeat = Heartbeat::new();
  let beat = Beat::new();
  assert_eq!(hands.lend(|into| open_batch(&mut batch, into)), Lent::Turn);
  hands.begin();
  assert!(matches!(hands.run(&heartbeat, &beat), Ran::Call));
  hands.conclude(silent());
  let (ran, second) = finish(&mut hands);
  assert_eq!(ran, ["More", "More", "DropState", "More", "Report", "Exit"]);
  assert_eq!(second, Some(suspects_loss(true, Some(lost.member()))));
  assert_eq!(
    stubs[1].outcome(),
    Some(Err(Unanswered::Blamed(loss(LossKind::Panicked, 1, ""))))
  );
}

#[test]
fn a_blamed_item_is_quarantined_by_its_fingerprint() {
  let bench = Bench::new(None);
  let (mut hands, stubs) = bench.turn(&[Item::new(1).with_fingerprint(9)]);
  hands.conclude(silent());
  let (ran, _) = finish(&mut hands);
  assert_eq!(ran, ["More", "More", "DropState", "Report", "Exit"]);
  let blamed = loss(LossKind::Panicked, 1, "");
  assert_eq!(
    stubs[0].outcome(),
    Some(Err(Unanswered::Blamed(blamed.clone())))
  );
  assert_eq!(
    bench.quarantine.blamed(&Fingerprint::new([9; 32])),
    Some(blamed)
  );
}

#[test]
fn a_blame_whose_claim_was_settled_first_quarantines_nothing() {
  let bench = Bench::new(None);
  let (mut hands, stubs) = bench.turn(&[Item::new(1).with_fingerprint(9)]);
  hands.conclude(silent());
  // The first action reads the blamed item's fingerprint, with its claim at rest.
  assert!(matches!(
    hands.run(&bench.doors.heartbeat, &bench.doors.beat),
    Ran::More
  ));
  // A fence's reclaim settles that claim before the member's own settle comes.
  let stalled = loss(LossKind::Stalled, 1, "");
  let outcome: Unanswered<Infallible> = Unanswered::Displaced(Displacement::Lost(stalled.clone()));
  for claim in bench.claims.close(outcome.clone(), &mut Vec::new()) {
    claim.settle(
      Outcome::Unanswered(outcome.cast()),
      &Tally::new(),
      &mut Vec::new(),
    );
  }
  let (ran, _) = finish(&mut hands);
  assert_eq!(ran, ["More", "DropState", "Report", "Exit"]);
  assert_eq!(stubs[0].outcome(), displaced(&stalled));
  assert!(bench.quarantine.is_empty());
}

#[test]
fn a_blame_from_the_team_quarantines_its_item_before_it_is_told() {
  let blamed = loss(LossKind::Stalled, 1, "");
  let outcome: Unanswered<Infallible> = Unanswered::Blamed(blamed.clone());
  for out in [false, true] {
    let bench = Bench::new(None);
    let (_hands, stubs) = bench.turn(&[Item::new(1).with_fingerprint(9)]);
    let found = Arc::new(Mutex::new(Vec::new()));
    stubs[0].in_settle({
      let (quarantine, found) = (Arc::clone(&bench.quarantine), Arc::clone(&found));
      move || {
        let known = quarantine.blamed(&Fingerprint::new([9; 32]));
        found.lock().unwrap().push(known);
      }
    });
    // The driver's reclaim of a member whose call has stood for too long.
    let reclaim = || {
      for claim in bench.claims.close(outcome.clone(), &mut Vec::new()) {
        claim.settle(
          Outcome::Unanswered(outcome.cast()),
          &Tally::new(),
          &mut Vec::new(),
        );
      }
    };
    if out {
      // Its claim is out with its member, for its own `is_withdrawn`, and comes back behind it.
      let owe = |owed: Owed<u64>, after: After<u64>, caught: &mut Vec<Caught>| {
        owed.let_go(caught);
        after.let_go(caught);
      };
      let read = bench
        .claims
        .read(0, &Tally::new(), &mut Vec::new(), owe, |_| reclaim());
      assert!(read.is_some());
    } else {
      reclaim();
    }
    assert_eq!(
      stubs[0].outcome(),
      Some(Err(Unanswered::Blamed(blamed.clone()))),
      "out: {out}"
    );
    assert_eq!(*found.lock().unwrap(), [Some(blamed.clone())], "out: {out}");
  }
}

/// An item's fingerprint is read once, before the call of its first turn, and goes with its claim:
/// whoever blames the item reads it there, and so does its second turn, alone. A team whose
/// quarantine remembers nothing reads none.
#[test]
fn an_items_fingerprint_is_read_once() {
  let bench = Bench::new(None);
  let before = fingerprints_read();
  let read = || fingerprints_read() - before;
  let (first, second) = (
    Item::new(1).with_fingerprint(7),
    Item::new(2).with_fingerprint(9),
  );
  let (mut hands, stubs) = bench.turn(&[first, second]);
  assert_eq!(
    read(),
    2,
    "each is read, before the call, with nothing in quarantine"
  );
  // The call panics: each of the two is turned alone, and the second one panics again.
  hands.conclude(silent());
  let _ = finish(&mut hands);
  assert_eq!(read(), 2);
  let suspects = bench.suspects.take();
  assert_eq!(suspects.len(), 2);
  for (suspect, stub) in suspects.into_iter().zip(&stubs) {
    assert!(pooled::resend(&bench.tx, suspect).is_ok());
    let mut batch = bench.take();
    let mut hands = bench.hands();
    assert_eq!(hands.lend(|into| open_batch(&mut batch, into)), Lent::Turn);
    hands.begin();
    while matches!(
      hands.run(&bench.doors.heartbeat, &bench.doors.beat),
      Ran::More
    ) {}
    let blamed = Arc::ptr_eq(stub, &stubs[1]);
    hands.conclude(if blamed {
      silent()
    } else {
      Ended::returned(Ok(()))
    });
    let _ = finish(&mut hands);
    assert!(hands.caught().is_empty());
  }
  assert_eq!(read(), 2);
  assert!(matches!(
    stubs[1].outcome(),
    Some(Err(Unanswered::Blamed(_)))
  ));
  let print = |item: &Item| item.fingerprint.expect("it has one");
  assert!(bench.quarantine.blamed(&print(&second)).is_some());
  assert!(bench.quarantine.blamed(&print(&first)).is_none());

  // A team that remembers no blamed content asks for none.
  let bench = Bench {
    quarantine: Arc::new(Quarantine::new(0)),
    ..Bench::new(None)
  };
  let before = fingerprints_read();
  let (mut hands, stubs) = bench.turn(&[first]);
  hands.conclude(silent());
  let _ = finish(&mut hands);
  assert!(matches!(
    stubs[0].outcome(),
    Some(Err(Unanswered::Blamed(_)))
  ));
  assert_eq!(fingerprints_read(), before);
}

#[test]
fn a_fingerprint_that_panics_reads_as_none() {
  let bench = Bench::new(None);
  bench
    .quarantine
    .add(Fingerprint::new([3; 32]), loss(LossKind::Panicked, 1, ""));
  let (mut hands, stubs) = bench.turn(&[Item::new(1).whose_fingerprint_panics()]);
  // The reading before the lend panicked: the item was lent, as one with no fingerprint.
  assert_eq!(calls(&hands.caught()), [CallbackKind::Fingerprint]);
  hands.conclude(silent());
  let _ = finish(&mut hands);
  // It is read once: its blame read nothing more, and quarantined nothing.
  assert!(hands.caught().is_empty());
  assert_eq!(bench.quarantine.len(), 1);
  assert!(matches!(
    stubs[0].outcome(),
    Some(Err(Unanswered::Blamed(_)))
  ));
}

#[test]
fn a_lend_into_closed_claims_hands_them_to_the_team_unsettled() {
  let bench = Bench::new(None);
  let stubs = bench.send(&[Item::new(1), Item::new(2)]);
  let mut batch = bench.take();
  // A reclaim closes the downstream cell first, and the claims after it.
  let closing = bench.cell.close(&mut Vec::new());
  assert!(closing.rested.is_some());
  drop(closing);
  assert!(
    bench
      .claims
      .close(Unanswered::Stopped(Stopping::Aborting), &mut Vec::new())
      .is_empty()
  );
  let mut hands = bench.hands();
  assert_eq!(
    hands.lend(|into| open_batch(&mut batch, into)),
    Lent::Closed
  );
  // No claim of the reclaimed generation is made of the batch: each waits, unsettled, in the
  // team's late lends, and the flusher is raised once. No mark is owed, and none told below.
  for stub in &stubs {
    assert_eq!(stub.outcome(), None);
  }
  assert_eq!(bench.lends.waiting(), 2);
  assert_eq!(bench.raised.wakes(), 1);
  assert!(owed(&bench.late).is_empty());
  assert!(bench.marks().is_empty());
  assert!(hands.caught().is_empty());

  // The flusher settles each with the outcome that closed the claims, and owes its mark to the
  // round that holds its clone.
  let (mut told, mut caught) = (Vec::new(), Vec::new());
  while let Some(Lend::Claim(unlent)) = bench.lends.next() {
    let settled = unlent.settle(&Tally::new(), &mut caught);
    told.extend(settled.map(|(owed, ..)| owed));
  }
  for stub in &stubs {
    assert_eq!(
      stub.outcome(),
      Some(Err(Unanswered::Stopped(Stopping::Aborting)))
    );
  }
  let stopped = Fate::GivenUp(OutcomeKind::Stopped);
  assert_eq!(
    told
      .iter()
      .map(|owed| (*owed.origin(), owed.at(), owed.fate()))
      .collect::<Vec<_>>(),
    [
      (1, Position::in_lane(batch_lane(), 0), stopped),
      (2, Position::in_lane(batch_lane(), 1), stopped)
    ]
  );
  assert!(caught.is_empty());
}

/// A suspects lane that hands back what it is sent, counts its drops, and whose drop panics, but
/// never in a drop that an unwind runs.
struct Shaky(Arc<AtomicUsize>);

impl Suspects<Item, Ticket> for Shaky {
  fn resend(&self, envelope: Envelope<Item, Ticket>) -> Result<(), Unsent<Item, Ticket>> {
    Err(Unsent {
      envelope,
      full: false,
    })
  }
}

impl Drop for Shaky {
  fn drop(&mut self) {
    self.0.fetch_add(1, Ordering::SeqCst);
    if !std::thread::panicking() {
      panic!("a sender whose drop panics");
    }
  }
}

#[test]
fn hands_that_are_let_go_let_their_members_sender_go_under_a_catch() {
  let bench = Bench::new(None);
  let drops = Arc::new(AtomicUsize::new(0));
  let shares = Shares {
    claims: Arc::clone(&bench.claims),
    downstream: Arc::clone(&bench.cell),
    request: Arc::new(crate::requests::GenRequestCell::new()),
    services: Arc::new(crate::requests::ServiceCell::empty()),
    quarantine: Arc::clone(&bench.quarantine),
    suspects: Box::new(Shaky(Arc::clone(&drops))),
    flusher: bench.flusher.clone(),
    late: Arc::new(LateMarks::new()),
    lends: Arc::new(LateLends::new()),
    record: record(),
    fingerprint,
  };
  let hands: BenchHands = Hands::new(member(), Utf8Bytes::from(LABEL), shares);
  assert!(catch_unwind(AssertUnwindSafe(move || drop(hands))).is_ok());
  assert_eq!(drops.load(Ordering::SeqCst), 1);
}

#[test]
fn a_send_that_takes_its_output_in_and_panics_counts_it_as_sent() {
  // Part 1: unfenced `poll_emit` catches the panic, vacates the cell, gives item 0 up, and answers
  // `Ok` because `send` took the output.
  let mut bench = Bench::new(None);
  let (mut hands, stubs) = bench.turn(&[Item::new(1), Item::new(2)]);
  bench.below.panic_next_send();
  let cx = &mut Context::from_waker(Waker::noop());
  let polled = hands.with_doors(bench.doors.state(), |_, doors| {
    doors.poll_emit(cx, &mut Emit::new(0, 10_u64))
  });
  assert!(matches!(polled, Poll::Ready(Ok(()))));
  assert_eq!(bench.below.sent(), [(filing(1, 0), 10)]);
  assert!(bench.cell.is_vacated());
  assert!(!bench.cell.is_parked());
  assert_eq!(bench.below.clones(), 0);
  assert_eq!(bench.record.faults(), 1);
  let caught = hands.caught();
  assert_eq!(calls(&caught), [CallbackKind::Send]);
  assert_eq!(message(caught[0].payload()).as_str(), "a send that panics");
  assert_eq!(
    stubs[0].outcome(),
    Some(Err(Unanswered::Displaced(Displacement::Undelivered)))
  );
  assert_eq!(
    owed(&bench.late),
    [(
      1,
      Position::in_lane(batch_lane(), 0),
      Fate::GivenUp(OutcomeKind::Displaced)
    )]
  );
  // Later doors for item 0 see it given up; its answer is refused.
  let second = hands.with_doors(bench.doors.state(), |_, doors| {
    let given_up = Doors::<u64, u64>::is_given_up(doors, 0);
    let emitted = doors.poll_emit(cx, &mut Emit::new(0, 11_u64));
    let answered = Doors::<u64, u64>::answer(doors, 0, 1).map_err(AlreadySettled::into_inner);
    (given_up, emitted, answered)
  });
  assert!(second.0);
  assert!(matches!(second.1, Poll::Ready(Err(EmitError::GivenUp(11)))));
  assert_eq!(second.2, Err(1));

  // Part 2: fenced right after `send` panics, before `GiveUpPanicked` runs, the ledger still
  // recorded that item 0 emitted: at a loss it is displaced and never asked again, while item 1 is
  // isolated.
  let log = Log::default();
  let below = Below::new(8, &log);
  let mut turn = by_hand(&[1, 2], &log);
  let cell = filled(&below);
  below.panic_next_send();
  let mut emit = Emit::new(0, 10_u64);
  {
    let mut doors = doors_of(&mut turn, &cell, Waker::noop());
    // Step 1: write `Emitting`.
    assert!(matches!(doors.emit_step(cx, &mut emit), Stepped::Go));
    // Step 2: poll `send`, which panics, records `Emitted(0)` and vacates the cell.
    assert!(matches!(doors.emit_step(cx, &mut emit), Stepped::Go));
  }
  assert!(turn.doors.heartbeat.fence(turn.doors.heartbeat.read()));
  {
    let mut doors = doors_of(&mut turn, &cell, Waker::noop());
    // Step 3: `PanickedWrite` meets the fence and ends without taking the claim.
    assert!(matches!(
      doors.emit_step(cx, &mut emit),
      Stepped::Done(Ok(()))
    ));
  }
  let lost = handle(&mut turn.ledger, Input::Panicked);
  assert_eq!(
    lost[..2],
    [
      Action::Settle(0, OutcomeKind::Displaced),
      Action::Isolate(1)
    ]
  );
}

#[test]
fn a_clone_parked_at_the_turns_flush_is_changed_at_the_next_items_first_door() {
  let mut bench = Bench::with_room(0, None);
  let cx = &mut Context::from_waker(Waker::noop());

  // The first item's door finds no room below, and parks its wait in the clone; the body lets the
  // door go while it is pending, and returns.
  let (mut hands, stubs) = bench.turn(&[Item::new(1)]);
  let polled = hands.with_doors(bench.doors.state(), |_, doors| {
    doors.poll_emit(cx, &mut Emit::new(0, 10_u64))
  });
  assert!(polled.is_pending());
  assert!(bench.cell.is_parked());
  hands.conclude(Ended::returned(Ok(())));
  let (ran, _) = finish(&mut hands);
  assert_eq!(ran, ["More", "Done"]);
  assert_eq!(stubs[0].outcome(), Some(Err(Unanswered::Forgotten)));
  // The turn's flush lets no wait go: the clone comes back as one that a wait may be pending in.
  assert!(hands.poll_flush(cx).is_ready());
  assert!(bench.cell.is_parked());

  // The next item's first door changes that clone for a fresh one, and lets the old one go with
  // its wait: only the fresh clone is polled for the next item.
  let stubs = bench.send(&[Item::new(2)]);
  let mut batch = bench.take();
  let heartbeat = Heartbeat::new();
  let beat = Beat::new();
  assert_eq!(hands.lend(|into| open_batch(&mut batch, into)), Lent::Turn);
  hands.begin();
  assert!(matches!(hands.run(&heartbeat, &beat), Ran::Call));
  let polled = hands.with_doors(bench.doors.state(), |_, doors| {
    doors.poll_emit(cx, &mut Emit::new(0, 20_u64))
  });
  assert!(polled.is_pending());
  assert_eq!(
    bench.below.readies(),
    [(1, filing(1, 0)), (2, filing(2, 1))]
  );
  assert_eq!(bench.below.clones(), 1);
  assert!(hands.caught().is_empty());
  assert_eq!(stubs[0].outcome(), None);
}

/// What the test of a label held through an owner of the caller's counts: the owner's drops, and
/// those that ran while the thread was unwinding.
#[derive(Default)]
struct Owners {
  dropped: AtomicUsize,
  dropped_unwinding: AtomicUsize,
}

/// The owner of a label's text, whose drop panics, but never in a drop that an unwind runs.
struct Owner(Arc<Owners>);

impl AsRef<str> for Owner {
  fn as_ref(&self) -> &str {
    LABEL
  }
}

impl Drop for Owner {
  fn drop(&mut self) {
    self.0.dropped.fetch_add(1, Ordering::SeqCst);
    if std::thread::panicking() {
      self.0.dropped_unwinding.fetch_add(1, Ordering::SeqCst);
    } else {
      panic!("a label's owner whose drop panics");
    }
  }
}

/// A label that panics where its text is read, and counts its drop.
struct Unreadable(Arc<Owners>);

impl AsRef<str> for Unreadable {
  fn as_ref(&self) -> &str {
    panic!("a label that panics where it is read")
  }
}

impl Drop for Unreadable {
  fn drop(&mut self) {
    self.0.dropped.fetch_add(1, Ordering::SeqCst);
    if std::thread::panicking() {
      self.0.dropped_unwinding.fetch_add(1, Ordering::SeqCst);
    }
  }
}

/// The panic of a label's reading reaches the caller, and the label is let go outside it: a label
/// whose drop panics too does not end the process.
#[test]
fn a_label_that_panics_where_it_is_read_is_let_go_before_its_panic_goes_on() {
  let owners = Arc::new(Owners::default());
  let label = Unreadable(Arc::clone(&owners));
  let made = catch_unwind(AssertUnwindSafe(move || {
    TeamOptions::new(
      label,
      Width::Fixed(NonZeroUsize::MIN),
      Limit::Unlimited,
      Limit::Unlimited,
    )
  }));
  let Err(payload) = made else {
    panic!("the label's panic reaches its caller");
  };
  assert_eq!(
    crate::catch::message(&*payload).as_str(),
    "a label that panics where it is read"
  );
  assert_eq!(owners.dropped.load(Ordering::SeqCst), 1);
  assert_eq!(owners.dropped_unwinding.load(Ordering::SeqCst), 0);
}

#[test]
fn a_label_held_through_a_callers_owner_is_let_go_where_the_team_takes_it() {
  let owners = Arc::new(Owners::default());
  let label = Utf8Bytes::from_owner(Owner(Arc::clone(&owners)));
  let made = catch_unwind(AssertUnwindSafe(move || {
    TeamOptions::new(
      label,
      Width::Fixed(NonZeroUsize::MIN),
      Limit::After(Duration::from_secs(60)),
      Limit::Unlimited,
    )
  }));
  let Ok(team) = made else {
    panic!("a panic of the label's owner is let go with the label");
  };
  // The caller's handle was let go where the team took it, once, and its panic with it.
  assert_eq!(owners.dropped.load(Ordering::SeqCst), 1);
  assert_eq!(team.label().as_str(), LABEL);

  // The hands, the supervisor and a report of a loss each hold the team's own copy.
  let bench = Bench::new(None);
  let shares = Shares {
    claims: Arc::clone(&bench.claims),
    downstream: Arc::clone(&bench.cell),
    request: Arc::new(crate::requests::GenRequestCell::new()),
    services: Arc::new(crate::requests::ServiceCell::empty()),
    quarantine: Arc::clone(&bench.quarantine),
    suspects: Box::new(bench.suspects.clone()),
    flusher: bench.flusher.clone(),
    late: Arc::new(LateMarks::new()),
    lends: Arc::new(LateLends::new()),
    record: record(),
    fingerprint,
  };
  let hands: BenchHands = Hands::new(member(), team.label().clone(), shares);
  let launched = Supervisor::launch(
    &team,
    NonZeroUsize::MIN,
    MemberKind::Thread,
    Moment::from_nanos(0),
  );
  let lost = Loss::new(
    team.label().clone(),
    member(),
    LossKind::Panicked,
    1,
    Utf8Bytes::new(),
  );
  let report = Event::Lost(LossReport::new(lost, 1, Moment::from_nanos(0)));
  let dropped = catch_unwind(AssertUnwindSafe(move || {
    drop(team);
    drop(hands);
    drop(launched);
    drop(report);
  }));
  assert!(dropped.is_ok());
  assert_eq!(owners.dropped.load(Ordering::SeqCst), 1);
  assert_eq!(owners.dropped_unwinding.load(Ordering::SeqCst), 0);
}

/// What the test of a `Fraying` waker counts: its drops, and those that ran while the thread was
/// unwinding.
#[derive(Default)]
struct Frays {
  dropped: AtomicUsize,
  dropped_unwinding: AtomicUsize,
}

/// A waker whose drop panics, but never in a drop that an unwind runs.
struct Fraying(Arc<Frays>);

#[allow(
  clippy::manual_noop_waker,
  reason = "the waker is made for its drop, and is never woken"
)]
impl Wake for Fraying {
  fn wake(self: Arc<Self>) {}
}

impl Drop for Fraying {
  fn drop(&mut self) {
    self.0.dropped.fetch_add(1, Ordering::SeqCst);
    if std::thread::panicking() {
      self.0.dropped_unwinding.fetch_add(1, Ordering::SeqCst);
    } else {
      panic!("a waker whose drop panics");
    }
  }
}

#[test]
fn hands_that_are_let_go_let_their_flushers_waker_go_under_a_catch() {
  let bench = Bench::new(None);
  let frays = Arc::new(Frays::default());
  let shares = Shares {
    claims: Arc::clone(&bench.claims),
    downstream: Arc::clone(&bench.cell),
    request: Arc::new(crate::requests::GenRequestCell::new()),
    services: Arc::new(crate::requests::ServiceCell::empty()),
    quarantine: Arc::clone(&bench.quarantine),
    suspects: Box::new(bench.suspects.clone()),
    flusher: Waker::from(Arc::new(Fraying(Arc::clone(&frays)))),
    late: Arc::new(LateMarks::new()),
    lends: Arc::new(LateLends::new()),
    record: record(),
    fingerprint,
  };
  let hands: BenchHands = Hands::new(member(), Utf8Bytes::from(LABEL), shares);
  assert!(catch_unwind(AssertUnwindSafe(move || drop(hands))).is_ok());
  assert_eq!(frays.dropped.load(Ordering::SeqCst), 1);
  assert_eq!(frays.dropped_unwinding.load(Ordering::SeqCst), 0);
}

#[test]
fn shares_that_never_reach_their_hands_let_their_sender_and_waker_go_under_a_catch() {
  let bench = Bench::new(None);
  let drops = Arc::new(AtomicUsize::new(0));
  let frays = Arc::new(Frays::default());
  let shares: Shares<Item, Ticket, Edge<u64>> = Shares {
    claims: Arc::clone(&bench.claims),
    downstream: Arc::clone(&bench.cell),
    request: Arc::new(crate::requests::GenRequestCell::new()),
    services: Arc::new(crate::requests::ServiceCell::empty()),
    quarantine: Arc::clone(&bench.quarantine),
    suspects: Box::new(Shaky(Arc::clone(&drops))),
    flusher: Waker::from(Arc::new(Fraying(Arc::clone(&frays)))),
    late: Arc::new(LateMarks::new()),
    lends: Arc::new(LateLends::new()),
    record: record(),
    fingerprint,
  };
  assert!(catch_unwind(AssertUnwindSafe(move || drop(shares))).is_ok());
  assert_eq!(drops.load(Ordering::SeqCst), 1);
  assert_eq!(frays.dropped.load(Ordering::SeqCst), 1);
  assert_eq!(frays.dropped_unwinding.load(Ordering::SeqCst), 0);
}

/// What a `Nested` claim's test says of it, and reads of it: whether its caller let go, and what
/// its reading read of its sibling's.
#[derive(Default)]
struct Nest {
  withdrawn: AtomicBool,
  sibling: Mutex<Option<bool>>,
}

/// A claim whose `is_withdrawn` first reads its sibling's withdrawal, where it has one, through the
/// doors that its own reading came through.
struct Nested {
  sibling: Option<usize>,
  nest: Arc<Nest>,
}

impl Claim for Nested {
  type Answer = u64;
  type Fault = &'static str;
  type Origin = u64;

  fn origin(&self) -> u64 {
    0
  }

  fn is_withdrawn(&self) -> bool {
    if let Some(sibling) = self.sibling {
      let read = NESTED.with(|doors| {
        let doors = doors.borrow();
        let doors = doors
          .as_ref()
          .expect("a claim is read through the doors that its law set");
        Doors::<u64, u64>::is_withdrawn(doors, sibling)
      });
      *self
        .nest
        .sibling
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some(read);
    }
    self.nest.withdrawn.load(Ordering::SeqCst)
  }

  fn settle(self, _: Outcome<u64, &'static str>) {}
}

/// The doors that `Nested` claims are read through.
type NestedDoors = MemberDoors<'static, Nested, Edge<u64>>;

thread_local! {
  /// The doors that this thread's `Nested` claims are read through, while their law reads them.
  static NESTED: RefCell<Option<NestedDoors>> = const { RefCell::new(None) };
}

/// The doors that `Nested` claims were read through, once their law is done, with all that they
/// borrow: a static keeps it reachable, and so no leak is reported of it.
static KEPT: Mutex<Vec<NestedDoors>> = Mutex::new(Vec::new());

#[test]
fn a_claim_that_reads_its_siblings_withdrawal_through_the_same_doors_is_answered() {
  let first = Arc::new(Nest::default());
  let second = Arc::new(Nest::default());
  first.withdrawn.store(true, Ordering::SeqCst);
  second.withdrawn.store(true, Ordering::SeqCst);
  // A claim's own code reaches the doors through a thread-local, which holds nothing that a call
  // can outlive: so what the doors borrow is leaked, and kept in a static once the law is done.
  let claims: &'static Claims<Nested> = Box::leak(Box::new(Claims::new()));
  let mut guards = vec![
    Guarded::new(Nested {
      sibling: Some(1),
      nest: Arc::clone(&first),
    }),
    Guarded::new(Nested {
      sibling: None,
      nest: Arc::clone(&second),
    }),
  ];
  assert!(claims.lend(&mut guards).is_none());
  let ledger: &'static mut Ledger = Box::leak(Box::new(Ledger::new(member())));
  let cell: &'static DownstreamCell<Edge<u64>, u64> = Box::leak(Box::new(DownstreamCell::new()));
  let late: &'static LateMarks<u64> = Box::leak(Box::new(LateMarks::new()));
  let (record, input) = Record::new();
  drop(input);
  let record: &'static Record = Box::leak(Box::new(
    Arc::into_inner(record).expect("the record has no other handle once its token is let go"),
  ));
  let plumbing: &'static mut DoorPlumbing = Box::leak(Box::new(DoorPlumbing::new()));
  let doors: NestedDoors = MemberDoors::new(
    ledger,
    claims,
    Downward {
      cell,
      late,
      flusher: Waker::noop(),
      record,
      by: None,
    },
    &[],
    plumbing.state(),
  );
  NESTED.with(|slot| *slot.borrow_mut() = Some(doors));

  // The first claim's reading reads the second's, through the same doors, from inside its own.
  let read = NESTED.with(|slot| {
    let slot = slot.borrow();
    let doors = slot.as_ref().expect("the law set the doors");
    Doors::<u64, u64>::is_withdrawn(doors, 0)
  });
  let mut doors = NESTED
    .with(|slot| slot.borrow_mut().take())
    .expect("the law set the doors");
  // Both readings answered, and nothing was caught.
  assert!(read);
  assert_eq!(
    *first.sibling.lock().unwrap_or_else(PoisonError::into_inner),
    Some(true)
  );
  assert!(doors.caught().is_empty());
  KEPT
    .lock()
    .unwrap_or_else(PoisonError::into_inner)
    .push(doors);
}

#[test]
fn r7_an_exit_guard_sends_what_it_was_told() {
  let member = Member::new(MemberIndex::new(0), Generation::new(0));
  let (facts, mut heard) = futures_channel::mpsc::unbounded();
  let words = Arc::new(crate::driver::Words::new(Waker::noop().clone()));
  let guard = |kind| ExitGuard::new(facts.clone(), member, kind, Arc::clone(&words));

  let mut stated = guard(MemberKind::Thread);
  stated.stated(Fact::Late(member));
  drop(stated);
  let mut quiet = guard(MemberKind::Task);
  quiet.quiet();
  drop(quiet);
  let mut crashed = guard(MemberKind::Task);
  crashed.crashed();
  drop(crashed);
  // Untold, with no mark: a task's guard sends nothing, and a thread's sends `Crashed`.
  drop(guard(MemberKind::Task));
  drop(guard(MemberKind::Thread));
  // Untold, with the mark: a task's guard sends `Crashed`.
  assert!(words.heartbeat().fence(crate::heartbeat::Reading::BUILD));
  drop(guard(MemberKind::Task));

  let mut sent = Vec::new();
  while let Ok(fact) = heard.try_recv() {
    sent.push(fact);
  }
  assert_eq!(
    sent,
    [
      Fact::Late(member),
      Fact::Crashed(member),
      Fact::Crashed(member),
      Fact::Crashed(member),
    ]
  );

  // A guard whose supervisor is gone lets its fact go.
  drop(heard);
  let mut late = guard(MemberKind::Thread);
  late.stated(Fact::Late(member));
  drop(late);
}

/// A team's record, whose first token of input is let go at once.
fn record() -> Arc<Record> {
  let (record, _input) = Record::new();
  record
}

/// What each owed mark names: its origin, its first place, and its fate.
fn owed(late: &LateMarks<u64>) -> Vec<(u64, Position, Fate)> {
  let mut owed = Vec::new();
  late.drain(&mut owed);
  owed
    .iter()
    .map(|owed| (*owed.origin(), owed.at(), owed.fate()))
    .collect()
}

#[test]
fn a_settled_mark_that_finds_no_clone_is_owed_to_the_team() {
  let log = Log::default();
  let below = Below::new(8, &log);
  let mut turn = by_hand(&[7], &log);
  let stub = Arc::clone(&turn.stubs[0]);
  let cell = filled(&below);
  // A reclaim's first close: the claims are still open.
  assert!(cell.close(&mut Vec::new()).rested.is_some());
  let (raised, flusher) = Counter::waker();
  let mut doors = doors_of(&mut turn, &cell, &flusher);

  assert!(Doors::<u64, u64>::answer(&mut doors, 0, 7).is_ok());
  drop(doors);
  assert_eq!(stub.outcome(), Some(Ok(7)));
  assert!(below.marks().is_empty());
  assert_eq!(raised.wakes(), 1);
  assert_eq!(
    owed(&turn.late),
    [(7, Position::in_lane(batch_lane(), 0), Fate::Whole)]
  );
}

#[test]
fn a_mark_left_for_the_act_in_flight_comes_back_with_its_clone_and_is_owed() {
  let log = Log::default();
  let below = Below::new(0, &log);
  let ByHand {
    mut ledger,
    claims,
    filed,
    late,
    record,
    mut doors,
    ..
  } = by_hand(&[7], &log);
  let first = filed[0].first;
  let claims = Arc::new(claims);
  let cell = Arc::new(filled(&below));
  // A reclaim closes the cell while the door's clone is out, inside its `poll_ready`, closes the
  // claims, and leaves that item's mark for the act in flight.
  let closing = Arc::clone(&cell);
  let closing_claims = Arc::clone(&claims);
  below.on_pending_ready(move || {
    let closed = closing.close(&mut Vec::new());
    assert_eq!(
      closed.in_flight,
      Some(first),
      "the close names the door's item"
    );
    let stopped: Unanswered<Infallible> = Unanswered::Stopped(Stopping::Aborting);
    for claim in closing_claims.close(stopped.clone(), &mut Vec::new()) {
      let (owed, _) = claim.settle_for_mark(
        Outcome::Unanswered(stopped.cast()),
        &Tally::new(),
        true,
        &mut Vec::new(),
      );
      assert_eq!(owed.fate(), Fate::GivenUp(OutcomeKind::Stopped));
      assert!(closing.withhold(owed).is_ok());
    }
  });
  let (raised, flusher) = Counter::waker();
  let mut doors = MemberDoors::new(
    &mut ledger,
    &claims,
    Downward {
      cell: &cell,
      late: &late,
      flusher: &flusher,
      record: &record,
      by: None,
    },
    &filed,
    doors.state(),
  );
  let cx = &mut Context::from_waker(Waker::noop());

  match doors.poll_emit(cx, &mut Emit::new(0, 70)) {
    Poll::Ready(Err(EmitError::GivenUp(70))) => {}
    other => panic!("a door whose clone met a closed cell hands its output back: {other:?}"),
  }
  drop(doors);
  // The mark came back with the clone, after the act, and is owed to the team.
  assert_eq!(raised.wakes(), 1);
  assert_eq!(
    owed(&late),
    [(7, first, Fate::GivenUp(OutcomeKind::Stopped))]
  );
  assert_eq!(below.clones(), 0);
}

#[test]
fn a_lend_into_closed_claims_after_the_finish_settles_with_no_mark() {
  let bench = Bench::new(None);
  let stubs = bench.send(&[Item::new(1), Item::new(2)]);
  let mut batch = bench.take();
  let mut hands = bench.hands();
  // A reclaim closed the cell, and then the claims, before the take was lent; and the team has
  // finished since: its late lends are closed.
  assert!(bench.cell.close(&mut Vec::new()).rested.is_some());
  assert!(
    bench
      .claims
      .close(Unanswered::Stopped(Stopping::Aborting), &mut Vec::new())
      .is_empty()
  );
  assert!(bench.lends.close().is_empty());

  // Each claim is settled at the lend, with the outcome that closed the claims, after the finish:
  // no mark is owed, and the flusher is not raised.
  assert_eq!(
    hands.lend(|into| open_batch(&mut batch, into)),
    Lent::Closed
  );
  let aborted = Some(Err(Unanswered::Stopped(Stopping::Aborting)));
  for stub in &stubs {
    assert_eq!(stub.outcome(), aborted);
  }
  assert!(bench.marks().is_empty());
  assert_eq!(bench.raised.wakes(), 0);
  assert!(owed(&bench.late).is_empty());
  assert_eq!(bench.lends.waiting(), 0);
}

/// The deterministic history of a receive that is out of its cell when its generation is
/// reclaimed: the receive is held before its dequeue while the driver reclaims the generation, and
/// a producer then commits `X`; the receive takes `X`; the lend comes after the team's last drain,
/// or, with `lend_first`, before it. Answers `X`'s stub, the round's answer, and the bench.
fn a_receive_out_of_its_cell_at_its_reclaim(
  lend_first: bool,
) -> (Arc<Stub>, crate::flusher::Round, Bench) {
  let bench = Bench::new(None);
  let receivers = Arc::new(crate::cell::ReceiverCell::new());
  assert!(receivers.fill(bench.rx.clone()).is_ok());
  let (ticket, stub) = Ticket::new(9, &bench.log);
  let (cell, claims, closing, tx) = (
    Arc::clone(&bench.cell),
    Arc::clone(&bench.claims),
    Arc::clone(&receivers),
    bench.tx.clone(),
  );
  crate::cell::tests::before_the_next_dequeue(move || {
    // The reclaim, whole: the downstream cell, the claims, then the receiver cell.
    drop(cell.close(&mut Vec::new()));
    let stalled = Unanswered::Displaced(Displacement::Lost(loss(LossKind::Stalled, 0, "")));
    assert!(claims.close(stalled, &mut Vec::new()).is_empty());
    closing.close(&mut Vec::new());
    // A producer commits `X` after the reclaim.
    let permit = tx
      .try_reserve(Band::Work(Priority::Batch))
      .expect("the batch lane has room");
    assert!(pooled::send(permit, Envelope::new(Item::new(9), ticket)).is_ok());
  });
  let mut batch = Vec::new();
  let took = receivers.poll_take(
    &mut Context::from_waker(Waker::noop()),
    &mut batch,
    &bench.resolved.quota(),
    0,
    &mut Vec::new(),
  );
  // The receive took `X` after the reclaim, and its cell, closed, let its receiver go.
  assert_eq!(took, Poll::Ready(crate::cell::Took::Work));
  assert_eq!(batch.len(), 1);

  let flusher = crate::flusher::Flusher::new();
  let generation = flusher
    .advance(&mut Vec::new())
    .expect("a first generation");
  assert!(flusher.cell().fill(bench.below.edge()).is_ok());
  let mut hands = bench.hands();
  if lend_first {
    assert_eq!(
      hands.lend(|into| open_batch(&mut batch, into)),
      Lent::Closed
    );
  }
  // The team's last drain.
  flusher.flush(true, &mut Vec::new());
  let (mut lists, mut caught) = (crate::flusher::RoundLists::new(), Vec::new());
  let round = crate::flusher::round::<Ticket, u64, _>(
    &flusher,
    generation,
    &bench.late,
    &bench.lends,
    &bench.record,
    &mut lists,
    &mut caught,
  );
  if !lend_first {
    assert_eq!(
      hands.lend(|into| open_batch(&mut batch, into)),
      Lent::Closed
    );
  }
  drop(hands);
  (stub, round, bench)
}

#[test]
fn a_batch_taken_after_its_reclaim_is_no_claim_of_the_reclaimed_generation() {
  let displaced = |outcome: Option<Result<u64, Unanswered<&'static str>>>| {
    matches!(
      outcome,
      Some(Err(Unanswered::Displaced(Displacement::Lost(_))))
    )
  };

  // The lend comes after the last drain: `X` is no claim of the reclaimed generation's. It waits
  // unsettled for the team's finish, and no `settled` mark of it is owed anywhere; the finish
  // closes the late lends, and `X` is settled where what waited is let go, after the finish.
  let (stub, round, bench) = a_receive_out_of_its_cell_at_its_reclaim(false);
  assert_eq!(round, crate::flusher::Round::Flushed);
  assert_eq!(stub.outcome(), None, "the reclaimed generation settled `X`");
  assert!(owed(&bench.late).is_empty());
  assert_eq!(bench.lends.waiting(), 1);
  let left = bench.lends.close();
  assert_eq!(stub.outcome(), None);
  drop(left);
  assert!(displaced(stub.outcome()), "{:?}", stub.outcome());
  assert!(bench.marks().is_empty());

  // The lend comes before the last drain: that round settles `X`, and tells its mark, before it
  // answers that the last flush is done.
  let (stub, round, bench) = a_receive_out_of_its_cell_at_its_reclaim(true);
  assert_eq!(round, crate::flusher::Round::Flushed);
  assert!(displaced(stub.outcome()), "{:?}", stub.outcome());
  assert_eq!(
    bench.marks(),
    [(
      Mark::Settled(Fate::GivenUp(OutcomeKind::Displaced)),
      Filing {
        origin: 9,
        lane: batch_lane(),
        ordinal: 0
      }
    )]
  );
  assert!(owed(&bench.late).is_empty());
  assert_eq!(bench.lends.waiting(), 0);
}

#[test]
fn the_doors_count_the_downstreams_panics_in_a_row() {
  let log = Log::default();
  let below = Below::new(8, &log);
  let mut turn = by_hand(&[7, 8], &log);
  let record = Arc::clone(&turn.record);
  let cell = filled(&below);
  let mut doors = doors_of(&mut turn, &cell, Waker::noop());
  let cx = &mut Context::from_waker(Waker::noop());

  // A mark that panics, and the flush after it: two panics in a row.
  below.panic_next_mark();
  below.panic_next_flush();
  assert!(Doors::<u64, u64>::answer(&mut doors, 0, 7).is_ok());
  assert_eq!(
    calls(&doors.caught()),
    [CallbackKind::Mark, CallbackKind::PollFlush]
  );
  assert_eq!(record.faults(), 2);

  // A send that returns ends the row.
  assert!(matches!(
    doors.poll_emit(cx, &mut Emit::new(1, 80)),
    Poll::Ready(Ok(()))
  ));
  assert_eq!(record.faults(), 0);
}

#[test]
fn an_item_is_asked_again_only_where_requeued_was_told() {
  // A loss with two items left, and the cell closed: neither is sent again, and both claims rest.
  let bench = Bench::new(None);
  let (mut hands, stubs) = bench.turn(&[Item::new(1), Item::new(2)]);
  assert!(bench.cell.close(&mut Vec::new()).rested.is_some());
  hands.conclude(silent());
  let _ = finish(&mut hands);
  assert!(bench.suspects.take().is_empty());
  assert!(bench.claims.holds(0) && bench.claims.holds(1));
  assert!(stubs.iter().all(|stub| stub.outcome().is_none()));
  assert!(bench.marks().iter().all(|(mark, _)| *mark == Mark::Begun));
  // The test's own close settles them.
  let stopped = Unanswered::Stopped(Stopping::Aborting);
  let closed = bench.claims.close(stopped.clone(), &mut Vec::new());
  assert_eq!(closed.len(), 2);
  for claim in closed {
    claim.settle(
      Outcome::Unanswered(stopped.clone().cast()),
      &Tally::new(),
      &mut Vec::new(),
    );
  }
  for stub in &stubs {
    assert_eq!(stub.outcome(), Some(Err(stopped.clone().cast())));
  }

  // The same with the cell vacated: each reads `Displaced`, and its `settled` is owed.
  let bench = Bench::new(None);
  let (mut hands, stubs) = bench.turn(&[Item::new(1), Item::new(2)]);
  let Taken::Held((clone, _)) = bench.cell.take(None) else {
    panic!("the clone rests in its cell");
  };
  drop(clone);
  assert!(bench.cell.vacate(&LateMarks::new()).is_ok());
  hands.conclude(silent());
  let _ = finish(&mut hands);
  assert!(bench.suspects.take().is_empty());
  for stub in &stubs {
    assert!(matches!(
      stub.outcome(),
      Some(Err(Unanswered::Displaced(Displacement::Lost(_))))
    ));
  }
  let displaced = Fate::GivenUp(OutcomeKind::Displaced);
  assert_eq!(
    owed(&bench.late),
    [
      (1, Position::in_lane(batch_lane(), 0), displaced),
      (2, Position::in_lane(batch_lane(), 1), displaced)
    ]
  );
  assert!(bench.marks().iter().all(|(mark, _)| *mark == Mark::Begun));
}

/// A clone whose drop is the team's last drain: it drains the late marks, keeps what it found, and
/// closes them.
struct LastDrain {
  late: Arc<LateMarks<u64>>,
  found: Arc<Mutex<Vec<u64>>>,
}

impl Drop for LastDrain {
  fn drop(&mut self) {
    let mut drained = Vec::new();
    self.late.drain(&mut drained);
    let mut found = self.found.lock().unwrap_or_else(PoisonError::into_inner);
    found.extend(drained.iter().map(|owed| *owed.origin()));
    found.extend(self.late.close().iter().map(|owed| *owed.origin()));
  }
}

#[test]
fn a_withheld_mark_is_late_before_its_clone_is_let_go() {
  let late = Arc::new(LateMarks::new());
  let found = Arc::new(Mutex::new(Vec::new()));
  let cell = DownstreamCell::<LastDrain, u64>::new();
  let clone = LastDrain {
    late: Arc::clone(&late),
    found: Arc::clone(&found),
  };
  assert!(cell.fill(clone, &mut Vec::new()).is_ok());
  let record = record();
  let way = Downward {
    cell: &cell,
    late: &late,
    flusher: Waker::noop(),
    record: &record,
    by: None,
  };
  let x = Position::in_lane(batch_lane(), 7);
  let Taken::Held(out) = Out::of(way, Some(x)) else {
    panic!("the clone rests in its cell");
  };
  // The reclaim lands while the act is in flight: X's mark waits in the closed cell.
  let mut caught = Vec::new();
  assert_eq!(cell.close(&mut caught).in_flight, Some(x));
  let owed = Owed::settled(70, x, Fate::GivenUp(OutcomeKind::Stopped));
  assert!(cell.withhold(owed).is_ok());

  // The act ends: the mark joins the late marks before the clone is let go, and so the last drain,
  // which the clone's own drop runs, finds it.
  assert!(!out.put(&mut caught));
  assert_eq!(*found.lock().unwrap_or_else(PoisonError::into_inner), [70]);
  assert!(caught.is_empty());
}

/// The road of an untold mark that an aborting stop adds. M's clone panics inside a send, and is
/// let go: its cell reads vacated, and the flusher's round after it is its last. An aborting stop
/// with a grace signals M; M answers Y, whose `settled` finds no clone, and goes to the team's
/// late marks. M exits, and its fact is answered with its reclaim, the grace's end and `Finish`,
/// together; the driver runs that answer before the flusher's task runs again.
#[test]
fn an_aborting_stops_finish_leaves_a_late_mark_untold() {
  let y = 1;
  let at = |seconds: u64| Moment::from_nanos(seconds * 1_000_000_000);
  let mut bench = Bench::new(None);
  // The team's flusher holds its first clone, and the member raises it through its waker.
  let flusher = crate::flusher::Flusher::new();
  let generation = flusher
    .advance(&mut Vec::new())
    .expect("a first generation");
  assert!(flusher.cell().fill(bench.below.edge()).is_ok());
  bench.flusher = flusher.waker().clone();
  let (mut hands, stubs) = bench.turn(&[Item::new(y)]);
  // M's clone panics inside a send: it is let go, and the cell reads vacated.
  let Taken::Held((clone, _)) = bench.cell.take(None) else {
    panic!("the member's clone rests in its cell");
  };
  drop(clone);
  assert!(bench.cell.vacate(&bench.late).is_ok());
  // The flusher's round after it is its last: it tells nothing.
  let (mut lists, mut caught) = (crate::flusher::RoundLists::new(), Vec::new());
  let round = crate::flusher::round::<Ticket, u64, _>(
    &flusher,
    generation,
    &bench.late,
    &bench.lends,
    &bench.record,
    &mut lists,
    &mut caught,
  );
  assert_eq!(round, crate::flusher::Round::Rest);
  assert!(lists.spent().is_empty() && caught.is_empty());

  // The team's machine, whose member serves, stops with a grace: nothing is queued, M is
  // signalled, and no last flush is asked.
  let team = TeamOptions::new(
    LABEL,
    Width::Fixed(NonZeroUsize::MIN),
    Limit::After(Duration::from_secs(60)),
    Limit::Unlimited,
  );
  let (mut watch, _) = Supervisor::launch(&team, NonZeroUsize::MIN, MemberKind::Thread, at(0));
  watch.handle(at(1), supervisor::Input::Fact(Fact::Built(member())));
  assert_eq!(watch.phase(), Phase::Running);
  let stopped = Unanswered::Stopped(Stopping::Aborting);
  assert_eq!(
    watch.handle(
      at(2),
      supervisor::Input::Stop {
        stopping: Stopping::Aborting,
        limit: Some(Duration::from_secs(5)),
        grace: None,
      }
    ),
    [
      supervisor::Action::Refuse(stopped.clone()),
      supervisor::Action::Close,
      supervisor::Action::Sweep(stopped.clone()),
      supervisor::Action::Signal(member()),
      supervisor::Action::Arm(supervisor::Timer::Grace, at(7)),
    ]
  );

  // M answers Y: its `settled` finds no clone, joins the team's late marks, and raises the flusher.
  let answered = hands.with_doors(bench.doors.state(), |_, doors| {
    Doors::<u64, u64>::answer(doors, 0, y)
  });
  assert!(answered.is_ok());
  assert!(flusher.words().is_raised());
  hands.conclude(Ended::returned(Ok(())));
  let _ = finish(&mut hands);
  drop(hands);

  // M exits: its reclaim, the grace's end and `Finish` are one answer, with no last flush.
  assert_eq!(
    watch.handle(
      at(3),
      supervisor::Input::Fact(Fact::Exited {
        member: member(),
        stopping: Stopping::Aborting,
      })
    ),
    [
      supervisor::Action::Reclaim {
        member: member(),
        outcome: Some(stopped),
      },
      supervisor::Action::Disarm(supervisor::Timer::Sample),
      supervisor::Action::Disarm(supervisor::Timer::Grace),
      supervisor::Action::Finish { detached: 0 },
    ]
  );
  // The driver runs it before the flusher's task runs again. The reclaim finds Y settled, and tells
  // nothing; the finish closes the flusher's cell, the team's late lends and its late marks: Y's
  // mark is left there, told by nobody.
  let reclaimed = reclaim(&bench.cell, &bench.claims);
  assert_eq!((reclaimed.found, reclaimed.told.len()), (0, 0));
  let last_clone = flusher.cell().close();
  assert!(last_clone.is_some());
  assert!(bench.lends.close().is_empty());
  let left: Vec<(u64, Fate)> = bench
    .late
    .close()
    .iter()
    .map(|owed| (*owed.origin(), owed.fate()))
    .collect();
  assert_eq!(left, [(y, Fate::Whole)]);
  assert!(flusher.words().is_raised(), "no round ran after Y's settle");

  // Y reads `Answered`. The node below has Y's `begun`, and no `settled`: once the last clone goes,
  // it sees its producer end, and its producer-end accounting shows Y begun and never settled.
  assert_eq!(stubs[0].outcome(), Some(Ok(y)));
  assert_eq!(
    bench
      .marks()
      .iter()
      .map(|(mark, _)| *mark)
      .collect::<Vec<_>>(),
    [Mark::Begun]
  );
  assert!(!bench.below.ended());
  drop(last_clone);
  assert!(bench.below.ended());
}

#[test]
fn a_reclaim_during_the_first_flush_after_a_send_tells_the_mark_at_once() {
  let log = Log::default();
  let below = Below::new(1, &log);
  let mut turn = by_hand(&[7], &log);
  let cell = Arc::new(filled(&below));
  let in_flight = Arc::new(Mutex::new(None));
  below.hold_flushes();
  {
    let cell = Arc::clone(&cell);
    let in_flight = Arc::clone(&in_flight);
    // The reclaim lands while the flush that follows X's send waits below.
    below.on_pending_flush(move || {
      let closing = cell.close(&mut Vec::new());
      *in_flight.lock().unwrap_or_else(PoisonError::into_inner) = Some(closing.in_flight);
    });
  }
  let mut doors = doors_of(&mut turn, &cell, Waker::noop());
  let cx = &mut Context::from_waker(Waker::noop());

  // The cell was closed during the flush: the door answers, as a flush that finds its cell closed.
  assert!(matches!(
    doors.poll_emit(cx, &mut Emit::new(0, 70)),
    Poll::Ready(Ok(()))
  ));
  assert_eq!(below.sent(), [(filing(7, 0), 70)]);
  // The close named no act in flight: the reclaim tells X's mark at once, and withholds nothing.
  assert_eq!(
    *in_flight.lock().unwrap_or_else(PoisonError::into_inner),
    Some(None)
  );
}

/// What the tests' reclaim found and did.
#[derive(Debug, PartialEq, Eq)]
struct Reclaimed {
  /// The first place that the act in flight named.
  in_flight: Option<Position>,
  /// How many marks the close found owed in their places.
  found: usize,
  /// The marks told at once, as their origins.
  told: Vec<u64>,
}

/// The tests' reclaim, of the aborting stop's: the cell is closed first, then the claims. Each mark
/// that the close found owed in its place, or settled, is left in the cell for the act in flight
/// that names its item, and else told at once.
fn reclaim(cell: &DownstreamCell<Edge<u64>, u64>, claims: &Claims<Ticket>) -> Reclaimed {
  let mut caught = Vec::new();
  let closing = cell.close(&mut caught);
  drop(closing.rested);
  let stopped: Unanswered<Infallible> = Unanswered::Stopped(Stopping::Aborting);
  let mut owed = Vec::new();
  let rested = claims.close(stopped.clone(), &mut owed);
  let found = owed.len();
  for claim in rested {
    let (mark, _) = claim.settle_for_mark(
      Outcome::Unanswered(stopped.cast()),
      &Tally::new(),
      true,
      &mut caught,
    );
    owed.push(mark);
  }
  let mut told = Vec::new();
  for owed in owed {
    if closing.in_flight == Some(owed.at()) {
      if let Err(owed) = cell.withhold(owed) {
        told.push(*owed.origin());
      }
    } else {
      told.push(*owed.origin());
    }
  }
  assert!(caught.is_empty());
  Reclaimed {
    in_flight: closing.in_flight,
    found,
    told,
  }
}

#[test]
fn a_reclaim_right_after_a_settlement_tells_its_mark_at_once() {
  let log = Log::default();
  let below = Below::new(1, &log);
  let ByHand {
    mut ledger,
    claims,
    filed,
    stubs,
    late,
    record,
    mut doors,
  } = by_hand(&[7], &log);
  let claims = Arc::new(claims);
  let cell = Arc::new(filled(&below));
  let told = Arc::new(Mutex::new(None));
  {
    let (cell, claims, told) = (Arc::clone(&cell), Arc::clone(&claims), Arc::clone(&told));
    set_hook(Hook::AfterTheSettlement, move || {
      let reclaimed = reclaim(&cell, &claims);
      *told.lock().unwrap_or_else(PoisonError::into_inner) = Some(reclaimed);
    });
  }
  let mut doors = MemberDoors::new(
    &mut ledger,
    &claims,
    Downward {
      cell: &cell,
      late: &late,
      flusher: Waker::noop(),
      record: &record,
      by: None,
    },
    &filed,
    doors.state(),
  );

  // The answer settled X; the reclaim that lands next finds X's mark in its place, and tells it at
  // once: the member finds it gone, and tells nothing, on its clone or to the late marks.
  assert!(Doors::<u64, u64>::answer(&mut doors, 0, 7).is_ok());
  drop(doors);
  assert_eq!(stubs[0].outcome(), Some(Ok(7)));
  assert_eq!(
    *told.lock().unwrap_or_else(PoisonError::into_inner),
    Some(Reclaimed {
      in_flight: None,
      found: 1,
      told: vec![7],
    })
  );
  assert!(below.marks().is_empty());
  assert!(owed(&late).is_empty());
}

#[test]
fn a_reclaim_with_the_clone_out_leaves_the_mark_for_its_act() {
  let log = Log::default();
  let below = Below::new(1, &log);
  let ByHand {
    mut ledger,
    claims,
    filed,
    stubs,
    late,
    record,
    mut doors,
  } = by_hand(&[7], &log);
  let first = filed[0].first;
  let claims = Arc::new(claims);
  let cell = Arc::new(filled(&below));
  let told = Arc::new(Mutex::new(None));
  {
    let (cell, claims, told) = (Arc::clone(&cell), Arc::clone(&claims), Arc::clone(&told));
    set_hook(Hook::WithTheCloneOut, move || {
      let reclaimed = reclaim(&cell, &claims);
      *told.lock().unwrap_or_else(PoisonError::into_inner) = Some(reclaimed);
    });
  }
  let (raised, flusher) = Counter::waker();
  let mut doors = MemberDoors::new(
    &mut ledger,
    &claims,
    Downward {
      cell: &cell,
      late: &late,
      flusher: &flusher,
      record: &record,
      by: None,
    },
    &filed,
    doors.state(),
  );

  // The reclaim found X's act in flight, and X's mark still in its place: the mark waited in the
  // cell for that act, and joined the late marks as the clone came back. The member told nothing.
  assert!(Doors::<u64, u64>::answer(&mut doors, 0, 7).is_ok());
  drop(doors);
  assert_eq!(stubs[0].outcome(), Some(Ok(7)));
  assert_eq!(
    *told.lock().unwrap_or_else(PoisonError::into_inner),
    Some(Reclaimed {
      in_flight: Some(first),
      found: 1,
      told: Vec::new(),
    })
  );
  assert!(below.marks().is_empty());
  assert_eq!(owed(&late), [(7, first, Fate::Whole)]);
  assert_eq!(raised.wakes(), 1);
}

#[test]
fn a_waker_clone_that_panics_keeps_the_doors_parked_wait() {
  let log = Log::default();
  let below = Below::<Fragile>::new(0, &log);
  let mut turn = by_hand(&[7], &log);
  let stub = Arc::clone(&turn.stubs[0]);
  let cell = DownstreamCell::new();
  assert!(cell.fill(below.edge(), &mut Vec::new()).is_ok());
  let drops = Arc::new(AtomicUsize::new(0));
  let output = Fragile {
    drops: Arc::clone(&drops),
    panics: true,
  };
  let mut emit = Emit::new(0, output);
  let mut doors = MemberDoors::new(
    &mut turn.ledger,
    &turn.claims,
    Downward {
      cell: &cell,
      late: &turn.late,
      flusher: Waker::noop(),
      record: &turn.record,
      by: None,
    },
    &turn.filed,
    turn.doors.state(),
  );
  let (_, first) = Counter::waker();

  // The first poll waits for room below: its wait is parked in the clone.
  assert!(
    Doors::<Fragile, u64>::poll_emit(&mut doors, &mut Context::from_waker(&first), &mut emit)
      .is_pending()
  );
  assert!(cell.is_parked());

  // The next poll comes with another waker, whose clone panics. The panic goes on to the body; the
  // clone goes back with the wait it held; the item was given up, as one whose output did not go
  // below; and the output, which was not sent, was let go before the unwind, its own panic caught.
  let (_, second) = Counter::waker();
  crate::cell::tests::panic_at_the_next_clone();
  let said = unwound(|| {
    Doors::<Fragile, u64>::poll_emit(&mut doors, &mut Context::from_waker(&second), &mut emit)
  });
  assert_eq!(said.as_str(), "a waker's clone that panics");
  assert!(cell.is_parked());
  assert_eq!(below.clones(), 1);
  assert_eq!(drops.load(Ordering::SeqCst), 1);
  assert!(emit.output.is_none());
  assert_eq!(calls(&doors.caught()), [CallbackKind::Drop]);
  assert_eq!(
    stub.outcome(),
    Some(Err(Unanswered::Displaced(Displacement::Undelivered)))
  );
  let given_up = Fate::GivenUp(OutcomeKind::Displaced);
  assert_eq!(below.marks(), [(Mark::Settled(given_up), filing(7, 0))]);
}

#[test]
fn a_flushs_panic_is_counted_before_a_send_that_its_clones_drop_leads_to() {
  let log = Log::default();
  let below = Below::new(2, &log);
  let mut first = by_hand(&[7], &log);
  let mut second = by_hand(&[8], &log);
  second.record = Arc::clone(&first.record);
  let record = Arc::clone(&first.record);
  let cell = Arc::new(filled(&below));
  let cell_of_the_second = filled(&below);
  // The first member's flush finds its cell closed by a reclaim, and then panics.
  below.panic_next_flush();
  {
    let cell = Arc::clone(&cell);
    below.on_flush(move || {
      assert!(cell.close(&mut Vec::new()).rested.is_none());
    });
  }
  // Its clone, let go to its closed cell, leads to the second member's send, which returns.
  below.on_edge_drop(move || {
    let mut second = second;
    let mut doors = doors_of(&mut second, &cell_of_the_second, Waker::noop());
    let sent = doors.poll_emit(
      &mut Context::from_waker(Waker::noop()),
      &mut Emit::new(0, 80),
    );
    assert!(matches!(sent, Poll::Ready(Ok(()))));
  });
  let mut doors = doors_of(&mut first, &cell, Waker::noop());
  let (_, waker) = Counter::waker();
  assert!(matches!(
    doors.poll_emit(&mut Context::from_waker(&waker), &mut Emit::new(0, 70)),
    Poll::Ready(Ok(()))
  ));
  assert_eq!(calls(&doors.caught()), [CallbackKind::PollFlush]);
  drop(doors);
  assert_eq!(below.sent(), [(filing(7, 0), 70), (filing(8, 0), 80)]);
  // The flush's panic was counted first, and the send after it cleared the count.
  assert_eq!(record.faults(), 0);
}

/// A door whose node below refuses it, as `refuse` has it refuse, while a reclaim, and then the
/// team's last drain, land inside the drop of the waker that the refused door spent. Answers what
/// the reclaim found and told, and the origins that the drain found.
fn a_reclaim_inside_a_refusals_spent_waker(refuse: fn(&Below<u64>)) -> (Reclaimed, Vec<u64>) {
  let log = Log::default();
  let below = Below::new(1, &log);
  let ByHand {
    mut ledger,
    claims,
    filed,
    record,
    mut doors,
    ..
  } = by_hand(&[7], &log);
  let claims = Arc::new(claims);
  let late = Arc::new(LateMarks::new());
  let cell = Arc::new(filled(&below));
  let seen = Arc::new(Mutex::new(None));
  {
    let (cell, claims, late, seen) = (
      Arc::clone(&cell),
      Arc::clone(&claims),
      Arc::clone(&late),
      Arc::clone(&seen),
    );
    set_hook(Hook::WhileTheSpentWakerGoes, move || {
      let reclaimed = reclaim(&cell, &claims);
      let mut drained = Vec::new();
      late.drain(&mut drained);
      drained.extend(late.close());
      let drained: Vec<u64> = drained.into_iter().map(|owed| *owed.origin()).collect();
      *seen.lock().unwrap_or_else(PoisonError::into_inner) = Some((reclaimed, drained));
    });
  }
  refuse(&below);
  let mut doors = MemberDoors::new(
    &mut ledger,
    &claims,
    Downward {
      cell: &cell,
      late: &late,
      flusher: Waker::noop(),
      record: &record,
      by: None,
    },
    &filed,
    doors.state(),
  );
  let (_, waker) = Counter::waker();
  let polled = doors.poll_emit(&mut Context::from_waker(&waker), &mut Emit::new(0, 70));
  assert!(matches!(polled, Poll::Ready(Err(EmitError::Closed(70)))));
  drop(doors);
  assert!(below.sent().is_empty());
  let seen = seen.lock().unwrap_or_else(PoisonError::into_inner).take();
  seen.expect("the refused door spent the waker it attended with")
}

#[test]
fn a_reclaim_while_a_refused_readys_spent_waker_goes_tells_its_mark_at_once() {
  // The node below is closed: its `poll_ready` refuses. The act ended before the spent waker
  // went, so the reclaim named no act in flight, and told the mark at once.
  let (reclaimed, drained) = a_reclaim_inside_a_refusals_spent_waker(Below::close);
  assert_eq!(
    reclaimed,
    Reclaimed {
      in_flight: None,
      found: 0,
      told: vec![7],
    }
  );
  assert!(drained.is_empty());
}

#[test]
fn a_reclaim_while_a_refused_sends_spent_waker_goes_tells_its_mark_at_once() {
  // The node below hands the output back from its `send`. The act ended before the spent waker
  // went, so the reclaim named no act in flight, and told the mark at once.
  let (reclaimed, drained) = a_reclaim_inside_a_refusals_spent_waker(Below::refuse_next_send);
  assert_eq!(
    reclaimed,
    Reclaimed {
      in_flight: None,
      found: 0,
      told: vec![7],
    }
  );
  assert!(drained.is_empty());
}

#[test]
fn a_reclaim_while_a_sends_spent_waker_goes_tells_its_mark_at_once() {
  let log = Log::default();
  let below = Below::new(1, &log);
  let ByHand {
    mut ledger,
    claims,
    filed,
    stubs,
    record,
    mut doors,
    ..
  } = by_hand(&[7], &log);
  let claims = Arc::new(claims);
  let late = Arc::new(LateMarks::new());
  let cell = Arc::new(filled(&below));
  let seen = Arc::new(Mutex::new(None));
  {
    let (cell, claims, late, seen) = (
      Arc::clone(&cell),
      Arc::clone(&claims),
      Arc::clone(&late),
      Arc::clone(&seen),
    );
    // The reclaim, and then the team's last drain, land while the spent waker's drop runs.
    set_hook(Hook::WhileTheSpentWakerGoes, move || {
      let reclaimed = reclaim(&cell, &claims);
      let mut drained = Vec::new();
      late.drain(&mut drained);
      drained.extend(late.close());
      let drained: Vec<u64> = drained.into_iter().map(|owed| *owed.origin()).collect();
      *seen.lock().unwrap_or_else(PoisonError::into_inner) = Some((reclaimed, drained));
    });
  }
  let mut doors = MemberDoors::new(
    &mut ledger,
    &claims,
    Downward {
      cell: &cell,
      late: &late,
      flusher: Waker::noop(),
      record: &record,
      by: None,
    },
    &filed,
    doors.state(),
  );
  let (_, waker) = Counter::waker();
  // A flush of the clone after the reclaim would panic, and move the team's count.
  below.panic_next_flush();

  // The output is sent; its act ended before the spent waker went, so the reclaim named no act
  // in flight, and told X's mark at once: nothing was left for the last drain to miss.
  assert!(matches!(
    doors.poll_emit(&mut Context::from_waker(&waker), &mut Emit::new(0, 70)),
    Poll::Ready(Ok(()))
  ));
  drop(doors);
  assert_eq!(below.sent(), [(filing(7, 0), 70)]);
  // The door's flush found the cell closed: the clone was called no more after the reclaim.
  assert!(below.flushes().is_empty());
  assert_eq!(record.faults(), 0);
  assert_eq!(
    *seen.lock().unwrap_or_else(PoisonError::into_inner),
    Some((
      Reclaimed {
        in_flight: None,
        found: 0,
        told: vec![7],
      },
      Vec::new()
    ))
  );
  assert_eq!(
    stubs[0].outcome(),
    Some(Err(Unanswered::Stopped(Stopping::Aborting)))
  );
}

#[test]
fn a_caught_waker_clone_panic_gives_its_item_up() {
  let log = Log::default();
  let below = Below::new(0, &log);
  let mut turn = by_hand(&[7], &log);
  let stub = Arc::clone(&turn.stubs[0]);
  let cell = filled(&below);
  let mut doors = doors_of(&mut turn, &cell, Waker::noop());
  let mut emit = Emit::new(0, 70);
  let (_, first) = Counter::waker();
  assert!(
    doors
      .poll_emit(&mut Context::from_waker(&first), &mut emit)
      .is_pending()
  );

  // The next poll's waker clone panics, and the body catches that panic, and answers the item:
  // the team gave it up first, as an item whose output did not go below.
  let (_, second) = Counter::waker();
  crate::cell::tests::panic_at_the_next_clone();
  let said = unwound(|| doors.poll_emit(&mut Context::from_waker(&second), &mut emit));
  assert_eq!(said.as_str(), "a waker's clone that panics");
  let answered = Doors::<u64, u64>::answer(&mut doors, 0, 7).map_err(AlreadySettled::into_inner);
  assert_eq!(answered, Err(7));
  drop(doors);
  assert_eq!(
    stub.outcome(),
    Some(Err(Unanswered::Displaced(Displacement::Undelivered)))
  );
  assert!(below.sent().is_empty());
  let given_up = Fate::GivenUp(OutcomeKind::Displaced);
  assert_eq!(below.marks(), [(Mark::Settled(given_up), filing(7, 0))]);
}

#[test]
fn an_exit_guards_end_fact_whose_wake_panics_is_sent_once() {
  let member = Member::new(MemberIndex::new(0), Generation::new(0));
  let words = Arc::new(crate::driver::Words::new(Waker::noop().clone()));
  for unwinding in [false, true] {
    let (facts, mut heard) = futures_channel::mpsc::unbounded();
    let mut guard = ExitGuard::new(facts, member, MemberKind::Thread, Arc::clone(&words));
    guard.stated(Fact::Late(member));
    // The guard goes, as it goes at a member's end, or inside an unwind: the wake that follows its
    // queued fact panics, and nothing leaves the guard's drop.
    crate::driver::tests::panic_after_the_next_end_fact();
    let dropped = std::panic::catch_unwind(AssertUnwindSafe(move || {
      let _guard = guard;
      if unwinding {
        panic!("a member's own unwind");
      }
    }));
    assert_eq!(dropped.is_err(), unwinding);
    // The fact was queued once, and is not sent again.
    let mut sent = Vec::new();
    while let Ok(fact) = heard.try_recv() {
      sent.push(fact);
    }
    assert_eq!(sent, [Fact::Late(member)]);
  }
}

#[test]
fn a_reclaim_inside_a_changed_clones_drop_ends_the_door_before_its_poll() {
  let mut bench = Bench::with_room(0, None);
  let cx = &mut Context::from_waker(Waker::noop());
  // The first item's door parks its wait in the clone, and the body lets the door go.
  let (mut hands, _) = bench.turn(&[Item::new(1)]);
  let polled = hands.with_doors(bench.doors.state(), |_, doors| {
    doors.poll_emit(cx, &mut Emit::new(0, 10_u64))
  });
  assert!(polled.is_pending());
  hands.conclude(Ended::returned(Ok(())));
  let _ = finish(&mut hands);

  // The next item's first door changes that clone for a fresh one. The reclaim lands inside the
  // old clone's drop; a `poll_ready` after it would panic, and move the team's count.
  let stubs = bench.send(&[Item::new(2)]);
  let mut batch = bench.take();
  let heartbeat = Heartbeat::new();
  let beat = Beat::new();
  assert_eq!(hands.lend(|into| open_batch(&mut batch, into)), Lent::Turn);
  hands.begin();
  assert!(matches!(hands.run(&heartbeat, &beat), Ran::Call));
  let (cell, claims) = (Arc::clone(&bench.cell), Arc::clone(&bench.claims));
  bench.below.on_edge_drop(move || {
    let _ = reclaim(&cell, &claims);
  });
  bench.below.panic_next_ready();
  let polled = hands.with_doors(bench.doors.state(), |_, doors| {
    doors.poll_emit(cx, &mut Emit::new(0, 20_u64))
  });

  // The door calls the downstream no more: it hands its output back, and nothing panicked below.
  assert!(matches!(polled, Poll::Ready(Err(EmitError::GivenUp(20)))));
  assert_eq!(bench.record.faults(), 0);
  assert_eq!(
    stubs[0].outcome(),
    Some(Err(Unanswered::Stopped(Stopping::Aborting)))
  );
  // The reclaim left its mark for the act in flight, which ended without a call below.
  let late: Vec<(u64, Fate)> = owed(&bench.late)
    .into_iter()
    .map(|(origin, _, fate)| (origin, fate))
    .collect();
  assert_eq!(late, [(2, Fate::GivenUp(OutcomeKind::Stopped))]);
  assert!(bench.below.sent().is_empty());
}

#[test]
fn a_reclaim_inside_a_ready_poll_ready_sends_nothing() {
  let log = Log::default();
  let below = Below::new(8, &log);
  let ByHand {
    mut ledger,
    claims,
    filed,
    stubs,
    record,
    mut doors,
    ..
  } = by_hand(&[7], &log);
  let claims = Arc::new(claims);
  let late = Arc::new(LateMarks::new());
  let cell = Arc::new(filled(&below));
  {
    // The reclaim lands inside the door's `poll_ready`, which answers `Ready` all the same.
    let (cell, claims) = (Arc::clone(&cell), Arc::clone(&claims));
    below.on_ready(move || {
      let _ = reclaim(&cell, &claims);
    });
  }
  let mut doors = MemberDoors::new(
    &mut ledger,
    &claims,
    Downward {
      cell: &cell,
      late: &late,
      flusher: Waker::noop(),
      record: &record,
      by: None,
    },
    &filed,
    doors.state(),
  );
  let polled = doors.poll_emit(
    &mut Context::from_waker(Waker::noop()),
    &mut Emit::new(0, 70),
  );
  drop(doors);

  // The door calls the downstream no more: its output is handed back, and nothing went below.
  assert!(matches!(polled, Poll::Ready(Err(EmitError::GivenUp(70)))));
  assert!(below.sent().is_empty());
  assert_eq!(
    stubs[0].outcome(),
    Some(Err(Unanswered::Stopped(Stopping::Aborting)))
  );
  // The reclaim left X's mark for the act in flight, which ended with no call below.
  let late: Vec<(u64, Fate)> = owed(&late)
    .into_iter()
    .map(|(origin, _, fate)| (origin, fate))
    .collect();
  assert_eq!(late, [(7, Fate::GivenUp(OutcomeKind::Stopped))]);
}

/// A fault whose drop panics, but never in a drop that an unwind runs.
struct Breaks;

impl Drop for Breaks {
  fn drop(&mut self) {
    if !std::thread::panicking() {
      panic!("a fault whose drop panics");
    }
  }
}

#[test]
fn an_end_dropped_with_its_returned_fault_unwinds_nothing() {
  for ended in [
    Ended::returned(Err(Fault::Recoverable(Breaks))),
    Ended::returned(Err(Fault::Fatal(Breaks))),
  ] {
    let dropped = std::panic::catch_unwind(AssertUnwindSafe(move || drop(ended)));
    assert!(dropped.is_ok(), "an end's drop unwinds");
  }
}

/// The parts of doors over the item `7`, by hand, whose node below has room, and whose flushes
/// stay pending until a law lets them go.
struct HeldFlushes {
  below: Below<u64>,
  ledger: Ledger,
  claims: Arc<Claims<Ticket>>,
  cell: Arc<DownstreamCell<Edge<u64>, u64>>,
  filed: Vec<Filed<u64>>,
  late: Arc<LateMarks<u64>>,
  record: Arc<Record>,
  doors: DoorPlumbing,
}

impl HeldFlushes {
  fn new(log: &Log) -> Self {
    let below = Below::new(8, log);
    let ByHand {
      ledger,
      claims,
      filed,
      record,
      doors,
      ..
    } = by_hand(&[7], log);
    let cell = Arc::new(filled(&below));
    below.hold_flushes();
    Self {
      below,
      ledger,
      claims: Arc::new(claims),
      cell,
      filed,
      late: Arc::new(LateMarks::new()),
      record,
      doors,
    }
  }
}

#[test]
fn a_close_after_the_put_of_a_pending_flush_after_a_send_wakes_its_door() {
  let log = Log::default();
  let HeldFlushes {
    below,
    mut ledger,
    claims,
    cell,
    filed,
    late,
    record,
    mut doors,
  } = HeldFlushes::new(&log);
  let (wakes, waker) = Counter::waker();
  let mut emit = Emit::new(0, 70);
  let mut doors = MemberDoors::new(
    &mut ledger,
    &claims,
    Downward {
      cell: &cell,
      late: &late,
      flusher: Waker::noop(),
      record: &record,
      by: None,
    },
    &filed,
    doors.state(),
  );
  // The send went below, and the door parks on its flush: the clone is back in its cell.
  assert!(
    doors
      .poll_emit(&mut Context::from_waker(&waker), &mut emit)
      .is_pending()
  );
  assert_eq!(below.sent().len(), 1);
  // The reclaim lands right after that put, and nothing below wakes the door: the close does.
  let _ = reclaim(&cell, &claims);
  assert_eq!(wakes.wakes(), 1, "the close wakes the flush's waiter");
  // Its next poll finds the cell closed: the emit is done.
  assert!(matches!(
    doors.poll_emit(&mut Context::from_waker(&waker), &mut emit),
    Poll::Ready(Ok(()))
  ));
  assert_eq!(wakes.wakes(), 1);
}

#[test]
fn a_close_after_the_put_of_a_pending_turn_flush_wakes_its_member() {
  let bench = Bench::new(None);
  let (mut hands, _) = bench.turn(&[Item::new(1)]);
  hands.conclude(Ended::returned(Ok(())));
  let _ = finish(&mut hands);
  bench.below.hold_flushes();
  // The member parks on the turn's flush, with a waker that is not its generation's own.
  let (wakes, waker) = Counter::waker();
  let cx = &mut Context::from_waker(&waker);
  assert!(hands.poll_flush(cx).is_pending());
  // The reclaim lands right after that put, and nothing below wakes the member: the close does.
  let _ = reclaim(&bench.cell, &bench.claims);
  assert_eq!(wakes.wakes(), 1, "the close wakes the turn flush's waiter");
  // Its next poll finds the cell closed: the flush is done.
  assert!(hands.poll_flush(cx).is_ready());
  assert_eq!(wakes.wakes(), 1);
}

#[test]
fn a_close_before_the_put_of_a_pending_flush_after_a_send_ends_the_emit() {
  let log = Log::default();
  let HeldFlushes {
    below,
    mut ledger,
    claims,
    cell,
    filed,
    late,
    record,
    mut doors,
  } = HeldFlushes::new(&log);
  {
    let (cell, claims) = (Arc::clone(&cell), Arc::clone(&claims));
    below.on_pending_flush(move || {
      let _ = reclaim(&cell, &claims);
    });
  }
  let (wakes, waker) = Counter::waker();
  let mut doors = MemberDoors::new(
    &mut ledger,
    &claims,
    Downward {
      cell: &cell,
      late: &late,
      flusher: Waker::noop(),
      record: &record,
      by: None,
    },
    &filed,
    doors.state(),
  );
  // The reclaim lands inside the flush, before the put: the put finds the cell closed, and the
  // door answers at once, and parks on nothing.
  assert!(matches!(
    doors.poll_emit(&mut Context::from_waker(&waker), &mut Emit::new(0, 70)),
    Poll::Ready(Ok(()))
  ));
  assert_eq!(below.sent().len(), 1);
  assert_eq!(wakes.wakes(), 0);
}

#[test]
fn a_close_before_the_put_of_a_pending_turn_flush_ends_it() {
  let bench = Bench::new(None);
  let (mut hands, _) = bench.turn(&[Item::new(1)]);
  hands.conclude(Ended::returned(Ok(())));
  let _ = finish(&mut hands);
  bench.below.hold_flushes();
  {
    let (cell, claims) = (Arc::clone(&bench.cell), Arc::clone(&bench.claims));
    bench.below.on_pending_flush(move || {
      let _ = reclaim(&cell, &claims);
    });
  }
  // The reclaim lands inside the flush, before the put: the flush is done, and parks on nothing.
  let (wakes, waker) = Counter::waker();
  assert!(
    hands
      .poll_flush(&mut Context::from_waker(&waker))
      .is_ready()
  );
  assert_eq!(wakes.wakes(), 0);
}

#[test]
fn a_pending_flush_whose_wakers_clone_panics_reads_as_done() {
  let bench = Bench::new(None);
  let (mut hands, _) = bench.turn(&[Item::new(1)]);
  hands.conclude(Ended::returned(Ok(())));
  let _ = finish(&mut hands);
  let _ = hands.caught();
  bench.below.hold_flushes();
  let (wakes, waker) = Counter::waker();
  // The waker of the pending flush cannot rest in the cell: the member parks on nothing, and the
  // flush reads as done, with the clone's panic kept.
  crate::cell::tests::panic_at_the_next_clone();
  assert!(
    hands
      .poll_flush(&mut Context::from_waker(&waker))
      .is_ready()
  );
  assert_eq!(calls(&hands.caught()), [CallbackKind::Waker]);
  // The next pending flush leaves its waker there, for a close to wake.
  assert!(
    hands
      .poll_flush(&mut Context::from_waker(&waker))
      .is_pending()
  );
  let _ = reclaim(&bench.cell, &bench.claims);
  assert_eq!(wakes.wakes(), 1);
}

// `will_wake` compares two wakers by their data and the address of their vtable, which Miri does
// not keep the same from one clone to the next: the two laws below read that comparison, and run
// natively.
#[test]
#[cfg_attr(miri, ignore)]
fn a_door_that_waits_on_its_flush_again_with_the_same_waker_clones_nothing() {
  let log = Log::default();
  let HeldFlushes {
    below,
    mut ledger,
    claims,
    cell,
    filed,
    late,
    record,
    mut doors,
  } = HeldFlushes::new(&log);
  let (wakes, waker) = Counter::waker();
  let cx = &mut Context::from_waker(&waker);
  let mut emit = Emit::new(0, 70);
  let mut doors = MemberDoors::new(
    &mut ledger,
    &claims,
    Downward {
      cell: &cell,
      late: &late,
      flusher: Waker::noop(),
      record: &record,
      by: None,
    },
    &filed,
    doors.state(),
  );
  // The send went below, and the door parks on its flush, with its waker left in the cell.
  assert!(doors.poll_emit(cx, &mut emit).is_pending());
  // Its next poll waits again, with the same waker: the waiter in the cell stays, and no waker is
  // cloned, so a clone that would panic is never made.
  crate::cell::tests::panic_at_the_next_clone();
  assert!(doors.poll_emit(cx, &mut emit).is_pending());
  assert!(
    crate::cell::tests::disarm_the_next_clone(),
    "no waker was cloned"
  );
  assert!(doors.caught().is_empty());
  assert_eq!(below.sent().len(), 1);
  // A close wakes the waiter that stayed.
  let _ = reclaim(&cell, &claims);
  assert_eq!(wakes.wakes(), 1);
}

#[test]
#[cfg_attr(miri, ignore)]
fn a_turn_flush_that_waits_again_with_the_same_waker_clones_nothing() {
  let bench = Bench::new(None);
  let (mut hands, _) = bench.turn(&[Item::new(1)]);
  hands.conclude(Ended::returned(Ok(())));
  let _ = finish(&mut hands);
  let _ = hands.caught();
  bench.below.hold_flushes();
  let (wakes, waker) = Counter::waker();
  let cx = &mut Context::from_waker(&waker);
  assert!(hands.poll_flush(cx).is_pending());
  // The flush waits again, with the same waker: the waiter in the cell stays, and no waker is
  // cloned, so a clone that would panic is never made.
  crate::cell::tests::panic_at_the_next_clone();
  assert!(hands.poll_flush(cx).is_pending());
  assert!(
    crate::cell::tests::disarm_the_next_clone(),
    "no waker was cloned"
  );
  assert!(hands.caught().is_empty());
  // A poll with another waker clones that one, which takes the old one's place: a close wakes it
  // alone.
  let (others, other) = Counter::waker();
  assert!(
    hands
      .poll_flush(&mut Context::from_waker(&other))
      .is_pending()
  );
  let _ = reclaim(&bench.cell, &bench.claims);
  assert_eq!((wakes.wakes(), others.wakes()), (0, 1));
}

#[test]
fn a_returned_act_raises_the_flusher_before_its_wakers_drop() {
  let log = Log::default();
  // No room below: the door's `poll_ready` parks its wait in the clone.
  let below = Below::new(0, &log);
  let ByHand {
    mut ledger,
    claims,
    filed,
    stubs,
    record,
    mut doors,
    ..
  } = by_hand(&[7], &log);
  let first = filed[0].first;
  let claims = Arc::new(claims);
  let late = Arc::new(LateMarks::new());
  let cell = Arc::new(filled(&below));
  {
    let (cell, claims, late) = (Arc::clone(&cell), Arc::clone(&claims), Arc::clone(&late));
    set_hook(Hook::WithTheCloneOut, move || {
      // The reclaim lands while the settled mark's act has the clone out: the mark waits in the
      // cell for that act. The flusher takes the reclaim's wake, and drains an empty list.
      let reclaimed = reclaim(&cell, &claims);
      assert_eq!((reclaimed.in_flight, reclaimed.found), (Some(first), 1));
      let mut drained = Vec::new();
      late.drain(&mut drained);
      assert!(drained.is_empty());
    });
  }
  let (raised, flusher) = Counter::waker();
  // How often the flusher was raised when the door's waker went.
  let seen = Arc::new(AtomicUsize::new(usize::MAX));
  let mut doors = MemberDoors::new(
    &mut ledger,
    &claims,
    Downward {
      cell: &cell,
      late: &late,
      flusher: &flusher,
      record: &record,
      by: None,
    },
    &filed,
    doors.state(),
  );
  {
    let (raised, seen) = (Arc::clone(&raised), Arc::clone(&seen));
    let waker = DropsWith::waker(move || seen.store(raised.wakes(), Ordering::SeqCst));
    let mut emit = Emit::new(0, 70);
    assert!(
      Doors::<u64, u64>::poll_emit(&mut doors, &mut Context::from_waker(&waker), &mut emit)
        .is_pending()
    );
    assert!(cell.is_parked());
  }
  // The body lets the door go, and answers the item: the cell keeps the last copy of the door's
  // waker, and the clone comes back with it from the settled mark's act, to a closed cell. The
  // mark joins the late marks there, and the flusher is raised before that waker goes.
  assert!(Doors::<u64, u64>::answer(&mut doors, 0, 7).is_ok());
  drop(doors);
  assert_eq!(raised.wakes(), 1);
  assert_eq!(
    seen.load(Ordering::SeqCst),
    1,
    "the flusher was raised before the waker's drop"
  );
  // The mark waits in the late marks, once, and they stay open: the next round tells it once.
  assert!(below.marks().is_empty());
  let mut drained = Vec::new();
  late.drain(&mut drained);
  let mut clone = below.edge();
  for owed in &drained {
    clone.settled(Parent::filed(owed.origin(), owed.at(), None), owed.fate());
  }
  assert_eq!(below.marks(), [(Mark::Settled(Fate::Whole), filing(7, 0))]);
  assert_eq!(stubs[0].outcome(), Some(Ok(7)));
}

#[test]
fn emit_step_writes_emitting_before_poll_and_working_after() {
  let log = Log::default();
  let below = Below::new(8, &log);
  let mut turn = by_hand(&[7], &log);
  let cell = filled(&below);
  let cx = &mut Context::from_waker(Waker::noop());
  let mut emit = Emit::new(0, 70);
  let start = turn.doors.heartbeat.read().count;
  {
    let mut doors = doors_of(&mut turn, &cell, Waker::noop());
    // Step 1: writes `Emitting` (door=true) before touching the downstream.
    assert!(matches!(doors.emit_step(cx, &mut emit), Stepped::Go));
    assert!(below.sent().is_empty());
  }
  let mid = turn.doors.heartbeat.read();
  assert_eq!(mid.activity, Activity::Emitting);
  assert_eq!(mid.stage, Some(crate::fact::Stage::Work));
  assert!(mid.call);
  assert!(mid.door);
  assert_eq!(mid.count, start + 1);
  {
    let mut doors = doors_of(&mut turn, &cell, Waker::noop());
    // Step 2: polls the downstream (send + flush).
    assert!(matches!(doors.emit_step(cx, &mut emit), Stepped::Go));
    assert_eq!(below.sent(), [(filing(7, 0), 70)]);
    // Step 3: writes `Working` (door=false) and finishes `Ok`.
    assert!(matches!(
      doors.emit_step(cx, &mut emit),
      Stepped::Done(Ok(()))
    ));
  }
  let end = turn.doors.heartbeat.read();
  assert_eq!(end.activity, Activity::Working);
  assert!(end.call);
  assert!(!end.door);
  assert_eq!(end.count, start + 2);
}

#[test]
fn a_refused_door_writes_no_heartbeat_and_tells_answered_from_given_up() {
  let log = Log::default();
  let below = Below::new(8, &log);
  let mut turn = by_hand(&[7, 8], &log);
  let cell = filled(&below);
  let cx = &mut Context::from_waker(Waker::noop());
  {
    let mut doors = doors_of(&mut turn, &cell, Waker::noop());
    assert!(Doors::<u64, u64>::answer(&mut doors, 0, 7).is_ok());
    assert!(Doors::<u64, u64>::is_answered(&doors, 0));
    assert!(!Doors::<u64, u64>::is_given_up(&doors, 0));
  }
  // Supervisor settles item 1, leaving ledger un-answered for it.
  let claim = turn.claims.take(1).expect("item 1 still held");
  claim.settle(
    Outcome::Unanswered(Unanswered::Stopped(Stopping::Aborting)),
    &Tally::new(),
    &mut Vec::new(),
  );
  let before = turn.doors.heartbeat.read().count;
  {
    let mut doors = doors_of(&mut turn, &cell, Waker::noop());
    assert!(Doors::<u64, u64>::is_answered(&doors, 1));
    assert!(Doors::<u64, u64>::is_given_up(&doors, 1));
    assert!(matches!(
      doors.emit_step(cx, &mut Emit::new(0, 70)),
      Stepped::Done(Err(EmitError::Answered(70)))
    ));
    assert!(matches!(
      doors.emit_step(cx, &mut Emit::new(1, 80)),
      Stepped::Done(Err(EmitError::GivenUp(80)))
    ));
    assert_eq!(
      Doors::<u64, u64>::answer(&mut doors, 0, 99).map_err(AlreadySettled::into_inner),
      Err(99)
    );
  }
  assert_eq!(turn.doors.heartbeat.read().count, before);
}

#[test]
fn a_fenced_member_takes_no_claim_and_sends_nothing() {
  let log = Log::default();
  let below = Below::new(8, &log);
  let mut turn = by_hand(&[7], &log);
  let cell = filled(&below);
  let cx = &mut Context::from_waker(Waker::noop());
  assert!(turn.doors.heartbeat.fence(turn.doors.heartbeat.read()));
  {
    let mut doors = doors_of(&mut turn, &cell, Waker::noop());
    assert!(Doors::<u64, u64>::is_stopping(&doors));
    assert_eq!(
      Doors::<u64, u64>::answer(&mut doors, 0, 7).map_err(AlreadySettled::into_inner),
      Err(7)
    );
    assert!(matches!(
      doors.emit_step(cx, &mut Emit::new(0, 70)),
      Stepped::Done(Err(EmitError::GivenUp(70)))
    ));
  }
  assert!(turn.claims.holds(0));
  assert!(below.sent().is_empty());

  // Output already sent, flush pending, then fenced before the next flush poll: answers `Ok`.
  let log = Log::default();
  let below = Below::new(8, &log);
  below.hold_flushes();
  let mut turn = by_hand(&[7], &log);
  let cell = filled(&below);
  let mut emit = Emit::new(0, 70);
  {
    let mut doors = doors_of(&mut turn, &cell, Waker::noop());
    assert!(doors.poll_emit(cx, &mut emit).is_pending());
  }
  assert!(turn.doors.heartbeat.fence(turn.doors.heartbeat.read()));
  {
    let mut doors = doors_of(&mut turn, &cell, Waker::noop());
    assert!(matches!(
      doors.emit_step(cx, &mut emit),
      Stepped::Done(Ok(()))
    ));
  }
  assert!(turn.claims.holds(0));
}

#[test]
fn a_fenced_members_doors_agree_on_what_became_of_an_item() {
  let log = Log::default();
  let below = Below::new(8, &log);
  let cx = &mut Context::from_waker(Waker::noop());
  /// A door check invoked against a fenced member's doors.
  type DoorRefusal = fn(&mut MemberDoors<'_, Ticket, Edge<u64>>, &mut Context<'_>);
  // What the body was told, by each door that refuses at the fence.
  let refusals: [DoorRefusal; 2] = [
    |doors, cx| {
      assert!(matches!(
        doors.emit_step(cx, &mut Emit::new(1, 80)),
        Stepped::Done(Err(EmitError::GivenUp(80)))
      ));
    },
    |doors, _| {
      let answered = Doors::<u64, u64>::answer(doors, 1, 8);
      assert_eq!(answered.map_err(AlreadySettled::into_inner), Err(8));
    },
  ];
  for refused in refusals {
    let mut turn = by_hand(&[7, 8], &log);
    let cell = filled(&below);
    {
      let mut doors = doors_of(&mut turn, &cell, Waker::noop());
      assert!(Doors::<u64, u64>::answer(&mut doors, 0, 7).is_ok());
      assert!(!Doors::<u64, u64>::is_answered(&doors, 1));
      assert!(!Doors::<u64, u64>::is_given_up(&doors, 1));
    }
    let heartbeat = &turn.doors.heartbeat;
    assert!(heartbeat.fence(heartbeat.read()));
    let mut doors = doors_of(&mut turn, &cell, Waker::noop());
    refused(&mut doors, cx);
    // The team's own reclaim has not come yet: the claim still rests here.
    assert!(Doors::<u64, u64>::is_answered(&doors, 1));
    assert!(Doors::<u64, u64>::is_given_up(&doors, 1));
    // One that was answered before the fence stays answered.
    assert!(Doors::<u64, u64>::is_answered(&doors, 0));
    assert!(!Doors::<u64, u64>::is_given_up(&doors, 0));
    drop(doors);
    assert!(turn.claims.holds(1));
  }
}

/// An item that reads as settled reads as withdrawn no more, whatever its caller said: that holds
/// from the fence on, while the claim still rests with the member.
#[test]
fn a_fenced_members_door_reads_no_withdrawal() {
  let log = Log::default();
  let below = Below::new(8, &log);
  // The fence stands as the claim is read, or comes while it answers.
  for in_reading in [false, true] {
    let mut turn = by_hand(&[7], &log);
    let cell = filled(&below);
    let stub = Arc::clone(&turn.stubs[0]);
    let heartbeat = Arc::clone(&turn.doors.heartbeat);
    let doors = doors_of(&mut turn, &cell, Waker::noop());
    stub.let_go();
    assert!(Doors::<u64, u64>::is_withdrawn(&doors, 0));
    // What the fence answers is read below: a panic inside the reading would be caught.
    let fence = move || {
      let _ = heartbeat.fence(heartbeat.read());
    };
    if in_reading {
      stub.in_reading(fence);
    } else {
      fence();
    }
    assert!(
      !Doors::<u64, u64>::is_withdrawn(&doors, 0),
      "in_reading: {in_reading}"
    );
    assert!(Doors::<u64, u64>::is_answered(&doors, 0));
    drop(doors);
    assert!(turn.claims.holds(0));
  }
}

#[test]
fn change_parked_clone_replaces_a_dropped_doors_clone_under_emitting() {
  let log = Log::default();
  let below = Below::new(0, &log);
  let mut turn = by_hand(&[7], &log);
  let cell = filled(&below);
  let cx = &mut Context::from_waker(Waker::noop());
  {
    let mut doors = doors_of(&mut turn, &cell, Waker::noop());
    let mut emit = Emit::new(0, 70);
    assert!(doors.poll_emit(cx, &mut emit).is_pending());
    assert!(cell.is_parked());
    Doors::<u64, u64>::door_dropped(&doors);
  }
  let way = Downward {
    cell: &cell,
    late: &turn.late,
    flusher: Waker::noop(),
    record: &turn.record,
    by: None,
  };
  let mut caught = Vec::new();
  assert_eq!(
    change_parked_clone(
      way,
      &turn.doors.heartbeat,
      &turn.doors.beat,
      &turn.doors.dropped,
      &turn.doors.vacated,
      (Activity::Working, false),
      &mut caught,
    ),
    Ok(())
  );
  assert!(caught.is_empty());
  assert!(!cell.is_parked());
  assert_eq!(below.permits(), 0);
  assert_eq!(below.clones(), 1);
  let reading = turn.doors.heartbeat.read();
  assert_eq!(reading.activity, Activity::Working);
  assert!(!reading.door);
}

#[test]
fn change_parked_clone_that_panics_vacates_the_cell_without_giving_up_an_item() {
  let log = Log::default();
  let below = Below::new(0, &log);
  let mut turn = by_hand(&[7], &log);
  let stub = Arc::clone(&turn.stubs[0]);
  let cell = filled(&below);
  let cx = &mut Context::from_waker(Waker::noop());
  {
    let mut doors = doors_of(&mut turn, &cell, Waker::noop());
    let mut emit = Emit::new(0, 70);
    assert!(doors.poll_emit(cx, &mut emit).is_pending());
    assert!(cell.is_parked());
    Doors::<u64, u64>::door_dropped(&doors);
  }
  below.panic_next_clone();
  let way = Downward {
    cell: &cell,
    late: &turn.late,
    flusher: Waker::noop(),
    record: &turn.record,
    by: None,
  };
  let mut caught = Vec::new();
  assert_eq!(
    change_parked_clone(
      way,
      &turn.doors.heartbeat,
      &turn.doors.beat,
      &turn.doors.dropped,
      &turn.doors.vacated,
      (Activity::Working, false),
      &mut caught,
    ),
    Ok(())
  );
  assert_eq!(calls(&caught), [CallbackKind::Clone]);
  assert!(cell.is_vacated());
  assert!(!cell.is_parked());
  assert_eq!(below.clones(), 0);
  assert_eq!(below.permits(), 0);
  assert_eq!(turn.record.faults(), 1);
  assert!(turn.doors.vacated.load(Ordering::Relaxed));
  // No item was in a door: item 0 stays unsettled.
  assert!(turn.claims.holds(0));
  assert_eq!(stub.outcome(), None);
  let reading = turn.doors.heartbeat.read();
  assert_eq!(reading.activity, Activity::Working);
  assert!(!reading.door);
}

#[test]
fn a_closed_downstream_gives_each_item_up_and_later_tries_are_silent() {
  let log = Log::default();
  let below = Below::new(8, &log);
  let mut turn = by_hand(&[7, 8], &log);
  let stubs = [Arc::clone(&turn.stubs[0]), Arc::clone(&turn.stubs[1])];
  let cell = filled(&below);
  below.close();
  let cx = &mut Context::from_waker(Waker::noop());

  // First item sees `Closed` from the downstream and is given up as `Displaced(Undelivered)`.
  {
    let mut doors = doors_of(&mut turn, &cell, Waker::noop());
    assert!(matches!(
      doors.poll_emit(cx, &mut Emit::new(0, 70)),
      Poll::Ready(Err(EmitError::Closed(70)))
    ));
    assert!(Doors::<u64, u64>::is_given_up(&doors, 0));
    assert_eq!(
      Doors::<u64, u64>::answer(&mut doors, 0, 7).map_err(AlreadySettled::into_inner),
      Err(7)
    );
  }
  assert_eq!(
    stubs[0].outcome(),
    Some(Err(Unanswered::Displaced(Displacement::Undelivered)))
  );

  // Second item hits the kept refusal (no downstream poll), writes `Working`, gives up item 1, and
  // answers `Closed`. A second try for item 1 answers `GivenUp` with no heartbeat write.
  let before_second_item = turn.doors.heartbeat.read().count;
  {
    let mut doors = doors_of(&mut turn, &cell, Waker::noop());
    assert!(matches!(
      doors.poll_emit(cx, &mut Emit::new(1, 80)),
      Poll::Ready(Err(EmitError::Closed(80)))
    ));
  }
  let after_first_try = turn.doors.heartbeat.read().count;
  assert_eq!(after_first_try, before_second_item + 3);
  assert_eq!(
    stubs[1].outcome(),
    Some(Err(Unanswered::Displaced(Displacement::Undelivered)))
  );
  {
    let mut doors = doors_of(&mut turn, &cell, Waker::noop());
    assert!(matches!(
      doors.emit_step(cx, &mut Emit::new(1, 81)),
      Stepped::Done(Err(EmitError::GivenUp(81)))
    ));
  }
  assert_eq!(turn.doors.heartbeat.read().count, after_first_try);
}

#[test]
fn a_raised_stop_gives_up_an_unsent_output_and_keeps_a_sent_one() {
  // Pending `poll_ready` beside a raised stop: writes `Working`, gives up `Stopped(Aborting)`,
  // answers `Stopping(output)`, and refuses a later `answer`.
  let log = Log::default();
  let below = Below::new(0, &log);
  let mut turn = by_hand(&[7], &log);
  let stub = Arc::clone(&turn.stubs[0]);
  let cell = filled(&below);
  turn.doors.stop.raise(&mut Vec::new());
  let cx = &mut Context::from_waker(Waker::noop());
  {
    let mut doors = doors_of(&mut turn, &cell, Waker::noop());
    assert!(matches!(
      doors.poll_emit(cx, &mut Emit::new(0, 70)),
      Poll::Ready(Err(EmitError::Stopping(70)))
    ));
    assert!(Doors::<u64, u64>::is_given_up(&doors, 0));
    assert_eq!(
      Doors::<u64, u64>::answer(&mut doors, 0, 7).map_err(AlreadySettled::into_inner),
      Err(7)
    );
  }
  assert_eq!(
    stub.outcome(),
    Some(Err(Unanswered::Stopped(Stopping::Aborting)))
  );
  let reading = turn.doors.heartbeat.read();
  assert_eq!(reading.activity, Activity::Working);
  assert!(!reading.door);

  // Output already sent, flush pending, cell still open, stop raised: writes `Working`, answers
  // `Ok(())`, and the item stands for the body to answer.
  let log = Log::default();
  let below = Below::new(8, &log);
  below.hold_flushes();
  let mut turn = by_hand(&[7], &log);
  let stub = Arc::clone(&turn.stubs[0]);
  let cell = filled(&below);
  turn.doors.stop.raise(&mut Vec::new());
  {
    let mut doors = doors_of(&mut turn, &cell, Waker::noop());
    assert!(matches!(
      doors.poll_emit(cx, &mut Emit::new(0, 70)),
      Poll::Ready(Ok(()))
    ));
    assert!(!Doors::<u64, u64>::is_given_up(&doors, 0));
    assert!(Doors::<u64, u64>::answer(&mut doors, 0, 7).is_ok());
  }
  assert_eq!(stub.outcome(), Some(Ok(7)));
  assert_eq!(below.sent(), [(filing(7, 0), 70)]);
}

#[test]
fn a_closed_cell_gives_up_its_item_whether_the_output_left_or_not() {
  let cx = &mut Context::from_waker(Waker::noop());

  // Unsent output at a closed cell with claims still open and stop raised: `Stopped(Aborting)` and
  // `GivenUp(output)`.
  let log = Log::default();
  let below = Below::new(8, &log);
  let mut turn = by_hand(&[7], &log);
  let stub = Arc::clone(&turn.stubs[0]);
  let cell = filled(&below);
  drop(cell.close(&mut Vec::new()));
  turn.doors.stop.raise(&mut Vec::new());
  {
    let mut doors = doors_of(&mut turn, &cell, Waker::noop());
    assert!(matches!(
      doors.poll_emit(cx, &mut Emit::new(0, 70)),
      Poll::Ready(Err(EmitError::GivenUp(70)))
    ));
    assert!(Doors::<u64, u64>::is_given_up(&doors, 0));
    assert_eq!(
      Doors::<u64, u64>::answer(&mut doors, 0, 7).map_err(AlreadySettled::into_inner),
      Err(7)
    );
  }
  assert_eq!(
    stub.outcome(),
    Some(Err(Unanswered::Stopped(Stopping::Aborting)))
  );
  assert_eq!(
    owed(&turn.late),
    [(
      7,
      Position::in_lane(batch_lane(), 0),
      Fate::GivenUp(OutcomeKind::Stopped)
    )]
  );

  // Output already sent, flush pending, cell closed while claims are still open and stop raised:
  // answers `Ok(())`, gives the item up as `Stopped(Aborting)`, and refuses a later `answer`.
  let log = Log::default();
  let below = Below::new(8, &log);
  below.hold_flushes();
  let mut turn = by_hand(&[7], &log);
  let stub = Arc::clone(&turn.stubs[0]);
  let cell = filled(&below);
  let mut emit = Emit::new(0, 70);
  {
    let mut doors = doors_of(&mut turn, &cell, Waker::noop());
    assert!(doors.poll_emit(cx, &mut emit).is_pending());
  }
  drop(cell.close(&mut Vec::new()));
  turn.doors.stop.raise(&mut Vec::new());
  {
    let mut doors = doors_of(&mut turn, &cell, Waker::noop());
    assert!(matches!(
      doors.poll_emit(cx, &mut emit),
      Poll::Ready(Ok(()))
    ));
    assert!(Doors::<u64, u64>::is_given_up(&doors, 0));
    assert_eq!(
      Doors::<u64, u64>::answer(&mut doors, 0, 7).map_err(AlreadySettled::into_inner),
      Err(7)
    );
  }
  assert_eq!(
    stub.outcome(),
    Some(Err(Unanswered::Stopped(Stopping::Aborting)))
  );
  assert_eq!(
    owed(&turn.late),
    [(
      7,
      Position::in_lane(batch_lane(), 0),
      Fate::GivenUp(OutcomeKind::Stopped)
    )]
  );
}

#[test]
fn a_vacated_cell_parks_until_filled_or_closed() {
  // Vacated -> parks -> filled wakes -> next poll sends.
  let log = Log::default();
  let below = Below::new(8, &log);
  let mut turn = by_hand(&[7], &log);
  let cell = filled(&below);
  let Taken::Held((clone, _)) = cell.take(None) else {
    panic!("clone rests in cell");
  };
  drop(clone);
  assert!(cell.vacate(&turn.late).is_ok());
  let (wakes, waker) = Counter::waker();
  let cx = &mut Context::from_waker(&waker);
  let mut emit = Emit::new(0, 70);
  {
    let mut doors = doors_of(&mut turn, &cell, Waker::noop());
    assert!(doors.poll_emit(cx, &mut emit).is_pending());
  }
  assert!(cell.fill(below.edge(), &mut Vec::new()).is_ok());
  assert_eq!(wakes.wakes(), 1);
  {
    let mut doors = doors_of(&mut turn, &cell, Waker::noop());
    assert!(matches!(
      doors.poll_emit(cx, &mut emit),
      Poll::Ready(Ok(()))
    ));
  }
  assert_eq!(below.sent(), [(filing(7, 0), 70)]);

  // Vacated -> closed while waiting -> gives up `Displaced(Undelivered)` and answers `GivenUp`.
  let log = Log::default();
  let below = Below::new(8, &log);
  let mut turn = by_hand(&[7], &log);
  let stub = Arc::clone(&turn.stubs[0]);
  let cell = filled(&below);
  let Taken::Held((clone, _)) = cell.take(None) else {
    panic!("clone rests in cell");
  };
  drop(clone);
  assert!(cell.vacate(&turn.late).is_ok());
  let (wakes, waker) = Counter::waker();
  let cx = &mut Context::from_waker(&waker);
  let mut emit = Emit::new(0, 70);
  {
    let mut doors = doors_of(&mut turn, &cell, Waker::noop());
    assert!(doors.poll_emit(cx, &mut emit).is_pending());
  }
  drop(cell.close(&mut Vec::new()));
  assert_eq!(wakes.wakes(), 1);
  {
    let mut doors = doors_of(&mut turn, &cell, Waker::noop());
    assert!(matches!(
      doors.poll_emit(cx, &mut emit),
      Poll::Ready(Err(EmitError::GivenUp(70)))
    ));
    assert!(Doors::<u64, u64>::is_given_up(&doors, 0));
  }
  assert_eq!(
    stub.outcome(),
    Some(Err(Unanswered::Displaced(Displacement::Undelivered)))
  );
}

#[test]
fn member_loop_steps_build_enlist_turn_and_graceful_exit() {
  let bench = Bench::new(None);
  let words = Arc::new(crate::driver::Words::new(Waker::noop().clone()));
  let receiver = Arc::new(ReceiverCell::new());
  let caps = Arc::new(Caps::new(&bench.resolved));
  // Empty downstream cell until enlistment.
  let cell = Arc::new(DownstreamCell::new());
  let shares = Shares {
    claims: Arc::clone(&bench.claims),
    downstream: Arc::clone(&cell),
    request: Arc::new(crate::requests::GenRequestCell::new()),
    services: Arc::new(crate::requests::ServiceCell::empty()),
    quarantine: Arc::clone(&bench.quarantine),
    suspects: Box::new(bench.suspects.clone()),
    flusher: bench.flusher.clone(),
    late: Arc::clone(&bench.late),
    lends: Arc::clone(&bench.lends),
    record: Arc::clone(&bench.record),
    fingerprint,
  };
  let hands: BenchHands = Hands::new(member(), Utf8Bytes::from(LABEL), shares);
  let mut machine = Loop::<PooledIntake<_, _, _, _>, _, _>::new(
    member(),
    MemberKind::Task,
    Arc::clone(&words),
    Waker::noop().clone(),
    PooledSeed {
      receiver: Arc::clone(&receiver),
      caps,
    },
    hands,
  );
  fn assert_send<T: Send>(_: &T) {}
  assert_send(&machine);

  let mut out = Outbox::default();
  assert_eq!(machine.step(&mut out), Ask::Build);
  machine.built(BuildEnd::Built);
  assert_eq!(machine.step(&mut out), Ask::Go);
  // Sending `Built` asks a task to yield.
  assert_eq!(machine.step(&mut out), Ask::Yield);
  assert_eq!(out.facts, [Fact::Built(member())]);
  out.facts.clear();

  // Enlistment: parks while downstream cell is empty.
  assert_eq!(machine.step(&mut out), Ask::Go);
  assert_eq!(machine.step(&mut out), Ask::Park);

  // Fill receiver first, then downstream cell.
  assert!(receiver.fill(bench.rx.clone()).is_ok());
  assert!(cell.fill(bench.below.edge(), &mut Vec::new()).is_ok());
  let stubs = bench.send(&[Item::new(7)]);

  // Step through enlistment, take, lend, begin, before, call-begin -> Ask::Call.
  let mut asks = Vec::new();
  loop {
    let ask = machine.step(&mut out);
    asks.push(ask);
    if matches!(asks.last(), Some(Ask::Call)) {
      break;
    }
    assert!(asks.len() < 16, "loop did not reach Ask::Call: {asks:?}");
  }
  assert_eq!(machine.turns(), 1);
  {
    let mut lent = machine.lend().expect("call lends its doors");
    let cleanup = lent.cleanup();
    assert_send(&cleanup);
    assert_eq!(lent.items().len(), 1);
    assert!(Doors::<u64, u64>::answer(lent.doors(), 0, 7).is_ok());
  }
  machine.called(CallEnd::Ended(Ended::returned(Ok(()))));

  // Close the channel so the next take ends gracefully.
  assert!(bench.tx.close());
  let mut asked = Vec::new();
  let end = loop {
    match machine.step(&mut out) {
      Ask::Go | Ask::Yield => {}
      Ask::Finish => {
        asked.push("Finish");
        machine.finish_ended(FinishEnd::Returned);
      }
      Ask::DropState => {
        asked.push("DropState");
        machine.state_dropped();
      }
      Ask::End(end) => break end,
      other => panic!("unexpected ask at graceful end: {other:?}"),
    }
  };
  assert_eq!(asked, ["Finish", "DropState"]);
  assert_eq!(
    end,
    End::Stated(Fact::Exited {
      member: member(),
      stopping: Stopping::Graceful,
    })
  );
  assert_eq!(stubs[0].outcome(), Some(Ok(7)));
  assert!(out.caught.is_empty());
  assert!(out.defects.is_empty());
}

/// The loop of a pooled member whose claims are `G`s, over the node below `D`.
type Stepping<G, D> = Loop<PooledIntake<Item, G, Priority, DefaultPolicy<Band<Priority>>>, D, u64>;

/// A pooled sender carrying banded items for stepping tests.
type SteppingSender<G> = Sender<Banded<Item, G, Priority>, Band<Priority>>;

/// The loop of the member that holds `hands`, whose state is built, over a channel of its own; and
/// the end that sends into that.
fn stepping<G, D>(
  resolved: &Resolved<Priority>,
  hands: Hands<Item, G, D, u64>,
) -> (Stepping<G, D>, SteppingSender<G>)
where
  G: Claim<Fault = &'static str>,
  D: Downstream<G::Origin, u64>,
{
  let (tx, rx) = fairlane::channel(resolved.bands().clone()).expect("a team's channel is made");
  let receiver = Arc::new(ReceiverCell::new());
  assert!(receiver.fill(rx).is_ok());
  let mut machine = Loop::new(
    member(),
    MemberKind::Task,
    Arc::new(crate::driver::Words::new(Waker::noop().clone())),
    Waker::noop().clone(),
    PooledSeed {
      receiver,
      caps: Arc::new(Caps::new(resolved)),
    },
    hands,
  );
  assert_eq!(machine.step(&mut Outbox::default()), Ask::Build);
  machine.built(BuildEnd::Built);
  (machine, tx)
}

/// Steps `machine` until it parks. Its body answers each item that it is lent, with the item's id.
fn answers_until_it_parks<G, D>(machine: &mut Stepping<G, D>, out: &mut Outbox)
where
  G: Claim<Answer = u64, Fault = &'static str>,
  D: Downstream<G::Origin, u64>,
{
  loop {
    match machine.step(out) {
      Ask::Go | Ask::Yield => {}
      Ask::Park => return,
      Ask::Call => {
        let mut lent = machine.lend().expect("a call has its turn");
        for (at, item) in lent.items().iter().enumerate() {
          assert!(Doors::<u64, u64>::answer(lent.doors(), at, item.id).is_ok());
        }
        drop(lent);
        machine.called(CallEnd::Ended(Ended::returned(Ok(()))));
      }
      other => panic!("a member that goes on asks for nothing else: {other:?}"),
    }
  }
}

#[test]
fn a_tail_is_filed_under_the_last_item_worked() {
  // Of the second turn's three items, the last is withdrawn before the call.
  for (withdrawn, last) in [(None, 3), (Some(2), 2)] {
    let bench = Bench::new(None);
    let (mut machine, tx) = stepping(&bench.resolved, bench.hands());
    let mut stubs = Vec::new();
    for id in 1..=3 {
      let (ticket, stub) = Ticket::new(id, &bench.log);
      let room = tx
        .try_reserve(Band::Work(Priority::Batch))
        .expect("the batch lane has room");
      assert!(pooled::send(room, Envelope::new(Item::new(id), ticket)).is_ok());
      stubs.push(stub);
    }
    if let Some(at) = withdrawn {
      stubs[at].let_go();
    }
    answers_until_it_parks(&mut machine, &mut Outbox::default());

    let filed = machine.intake.last().expect("the turn worked an item");
    let parent = filed.parent();
    assert_eq!((*parent.origin(), parent.ordinal()), (last, last - 1));
  }
}

#[test]
fn a_recovery_keeps_what_its_last_item_was_filed_under() {
  /// A payload that notes its drop by its item's id.
  struct Noted {
    id: u64,
    dropped: Arc<Mutex<Vec<u64>>>,
  }

  impl Drop for Noted {
    fn drop(&mut self) {
      lock(&self.dropped).push(self.id);
    }
  }

  // First: no prior turn on this generation. Second: a recoverable fault already filed an older
  // item before the generation's first `Ok`.
  for had_older in [false, true] {
    let gen1 = Member::new(MemberIndex::new(0), Generation::new(1));
    let log = Log::default();
    let below = Below::new(8, &log);
    let resolved = fixtures::resolved(1, 4);
    let (tx, rx) = fairlane::channel(resolved.bands().clone()).expect("a team's channel is made");
    let cell = Arc::new(DownstreamCell::new());
    assert!(cell.fill(below.edge(), &mut Vec::new()).is_ok());
    let receiver = Arc::new(ReceiverCell::new());
    assert!(receiver.fill(rx).is_ok());
    let shares = Shares {
      claims: Arc::new(Claims::new()),
      downstream: cell,
      request: Arc::new(crate::requests::GenRequestCell::new()),
      services: Arc::new(ServiceCell::empty()),
      quarantine: Arc::new(Quarantine::new(8)),
      suspects: Box::new(Nowhere),
      flusher: Waker::noop().clone(),
      late: Arc::new(LateMarks::new()),
      lends: Arc::new(LateLends::new()),
      record: record(),
      fingerprint: |_| None,
    };
    let hands: Hands<Noted, Ticket, Edge<u64>, u64> =
      Hands::new(gen1, Utf8Bytes::from(LABEL), shares);
    let mut machine = Loop::<PooledIntake<_, _, _, _>, _, _>::new(
      gen1,
      MemberKind::Task,
      Arc::new(crate::driver::Words::new(Waker::noop().clone())),
      Waker::noop().clone(),
      PooledSeed {
        receiver,
        caps: Arc::new(Caps::new(&resolved)),
      },
      hands,
    );
    let mut out = Outbox::default();
    assert_eq!(machine.step(&mut out), Ask::Build);
    machine.built(BuildEnd::Built);
    assert_eq!(machine.step(&mut out), Ask::Go);
    assert_eq!(machine.step(&mut out), Ask::Yield);
    assert_eq!(out.facts, [Fact::Built(gen1)]);
    out.facts.clear();

    let dropped = Arc::new(Mutex::new(Vec::new()));
    let send = |id: u64| {
      let (ticket, _stub) = Ticket::new(id, &log);
      let room = tx
        .try_reserve(Band::Work(Priority::Batch))
        .expect("the batch lane has room");
      let item = Noted {
        id,
        dropped: Arc::clone(&dropped),
      };
      assert!(pooled::send(room, Envelope::new(item, ticket)).is_ok());
    };

    if had_older {
      send(1);
      loop {
        match machine.step(&mut out) {
          Ask::Go | Ask::Yield => {}
          Ask::Park => break,
          Ask::Call => {
            let lent = machine.lend().expect("a call has its turn");
            assert_eq!(lent.items().len(), 1);
            drop(lent);
            machine.called(CallEnd::Ended(Ended::returned(Err(Fault::Recoverable(
              "try again",
            )))));
          }
          other => panic!("a recoverable turn asks for nothing else: {other:?}"),
        }
      }
      assert!(out.facts.is_empty(), "a faulted turn recovers nothing");
      let older = machine
        .intake
        .last()
        .map(|filed| (*filed.parent().origin(), filed.parent().ordinal()));
      assert_eq!(older, Some((1, 0)));
      lock(&dropped).clear();
    }

    let (first, second, second_ordinal) = if had_older { (2, 3, 2) } else { (1, 2, 1) };
    send(first);
    send(second);

    let mut recovered = 0;
    let mut dropped_before_recovered = Vec::new();
    loop {
      match machine.step(&mut out) {
        Ask::Go => assert!(out.facts.is_empty()),
        Ask::Yield => {
          for fact in out.facts.drain(..) {
            assert_eq!(
              fact,
              Fact::Recovered {
                member: gen1,
                stage: crate::fact::Stage::Work,
              }
            );
            recovered += 1;
            dropped_before_recovered = lock(&dropped).clone();
          }
        }
        Ask::Park => {
          assert!(out.facts.is_empty());
          break;
        }
        Ask::Call => {
          let mut lent = machine.lend().expect("a call has its turn");
          assert_eq!(lent.items().len(), 2);
          for (at, item) in lent.items().iter().enumerate() {
            assert!(Doors::<u64, u64>::answer(lent.doors(), at, item.id).is_ok());
          }
          drop(lent);
          machine.called(CallEnd::Ended(Ended::returned(Ok(()))));
        }
        other => panic!("a recovery turn asks for nothing else: {other:?}"),
      }
    }

    assert_eq!(recovered, 1, "had_older={had_older}");
    assert_eq!(
      dropped_before_recovered,
      [first, second],
      "both payloads go before Recovered is told (had_older={had_older})"
    );
    let last = machine
      .intake
      .last()
      .map(|filed| (*filed.parent().origin(), filed.parent().ordinal()));
    assert_eq!(
      last,
      Some((second, second_ordinal)),
      "had_older={had_older}"
    );
    assert!(out.caught.is_empty());
    assert!(out.defects.is_empty());
  }
}

/// What the parties of a law did, by name, each to one item, in order.
type Did = Arc<Mutex<Vec<(&'static str, u64)>>>;

/// An origin that notes its drop, which panics where the law says so.
#[derive(Clone)]
struct Leaves {
  id: u64,
  did: Did,
  panics: Arc<AtomicBool>,
}

impl Drop for Leaves {
  fn drop(&mut self) {
    lock(&self.did).push(("gone", self.id));
    if self.panics.load(Ordering::SeqCst) {
      panic!("an origin whose drop panics");
    }
  }
}

/// A claim whose origin is a [`Leaves`].
struct Leaving {
  id: u64,
  did: Did,
  panics: Arc<AtomicBool>,
}

impl Claim for Leaving {
  type Answer = u64;
  type Fault = &'static str;
  type Origin = Leaves;

  fn origin(&self) -> Leaves {
    Leaves {
      id: self.id,
      did: Arc::clone(&self.did),
      panics: Arc::clone(&self.panics),
    }
  }

  fn settle(self, _: Outcome<u64, &'static str>) {}
}

/// A node below that notes each `settled` mark.
#[derive(Clone)]
struct Marked(Did);

impl Downstream<Leaves, u64> for Marked {
  fn poll_ready(
    &mut self,
    _: &mut Context<'_>,
    _: Parent<'_, Leaves>,
  ) -> Poll<Result<(), DownstreamClosed<()>>> {
    Poll::Ready(Ok(()))
  }

  fn send(&mut self, _: Parent<'_, Leaves>, _: u64) -> Result<(), DownstreamClosed<u64>> {
    Ok(())
  }

  fn settled(&mut self, parent: Parent<'_, Leaves>, _: Fate) {
    lock(&self.0).push(("settled", parent.origin().id));
  }
}

#[test]
fn a_replaced_origin_goes_after_the_marks() {
  let (did, panics) = (Did::default(), Arc::new(AtomicBool::new(false)));
  let resolved = fixtures::resolved(1, 1);
  let cell = Arc::new(DownstreamCell::new());
  assert!(cell.fill(Marked(Arc::clone(&did)), &mut Vec::new()).is_ok());
  let shares = Shares {
    claims: Arc::new(Claims::new()),
    downstream: cell,
    request: Arc::new(crate::requests::GenRequestCell::new()),
    services: Arc::new(crate::requests::ServiceCell::empty()),
    quarantine: Arc::new(Quarantine::new(8)),
    suspects: Box::new(Nowhere),
    flusher: Waker::noop().clone(),
    late: Arc::new(LateMarks::new()),
    lends: Arc::new(LateLends::new()),
    record: record(),
    fingerprint,
  };
  let (mut machine, tx) = stepping(
    &resolved,
    Hands::new(member(), Utf8Bytes::from(LABEL), shares),
  );
  let mut turn = |id| {
    let claim = Leaving {
      id,
      did: Arc::clone(&did),
      panics: if id == 1 {
        Arc::clone(&panics)
      } else {
        Arc::default()
      },
    };
    let room = tx
      .try_reserve(Band::Work(Priority::Batch))
      .expect("the batch lane has room");
    assert!(pooled::send(room, Envelope::new(Item::new(id), claim)).is_ok());
    let mut out = Outbox::default();
    let stepped = catch_unwind(AssertUnwindSafe(|| {
      answers_until_it_parks(&mut machine, &mut out);
    }));
    let caught: Vec<_> = out.caught.iter().map(|caught| caught.call).collect();
    (stepped.is_ok(), caught)
  };

  assert_eq!(turn(1), (true, Vec::new()));
  let one = lock(&did).len();
  // From here the member has the one copy of the first item's origin that is left.
  panics.store(true, Ordering::SeqCst);
  assert_eq!(
    turn(2),
    (true, vec![CallbackKind::Drop]),
    "its panic is caught where the second item's origin takes its place"
  );
  let did_then = lock(&did)[one..].to_vec();
  let at = |what| did_then.iter().position(|&did| did == what);
  assert!(at(("settled", 2)).is_some());
  assert!(
    at(("settled", 2)) < at(("gone", 1)),
    "it goes behind the turn's marks: {did_then:?}"
  );
  // The member goes on.
  assert_eq!(turn(3), (true, Vec::new()));
}

/// A member whose work has come to its end: its loop, parked behind one turn of the items `ids`, each
/// answered with its id, over `bench`; and a channel with nothing in it that no end sends into.
fn worked(bench: &Bench, ids: &[u64]) -> (Stepping<Ticket, Edge<u64>>, Vec<Arc<Stub>>) {
  let (mut machine, tx) = stepping(&bench.resolved, bench.hands());
  let stubs = ids
    .iter()
    .map(|&id| {
      let (ticket, stub) = Ticket::new(id, &bench.log);
      let room = tx
        .try_reserve(Band::Work(Priority::Batch))
        .expect("the batch lane has room");
      assert!(pooled::send(room, Envelope::new(Item::new(id), ticket)).is_ok());
      stub
    })
    .collect();
  answers_until_it_parks(&mut machine, &mut Outbox::default());
  drop(tx);
  (machine, stubs)
}

/// Steps `machine` until its hook is asked for, or to its end.
fn to_its_hook<G, D>(machine: &mut Stepping<G, D>, out: &mut Outbox) -> Ask
where
  G: Claim<Answer = u64, Fault = &'static str>,
  D: Downstream<G::Origin, u64>,
{
  loop {
    match machine.step(out) {
      Ask::Go | Ask::Yield => {}
      ask => return ask,
    }
  }
}

/// Steps `machine` to its end. `finish` is its body's hook, and `did` is told of it, and of the drop
/// of the body's state.
fn to_its_end<G, D>(
  machine: &mut Stepping<G, D>,
  out: &mut Outbox,
  mut finish: impl FnMut(&mut Stepping<G, D>) -> FinishEnd,
  mut did: impl FnMut(&'static str),
) -> End
where
  G: Claim<Answer = u64, Fault = &'static str>,
  D: Downstream<G::Origin, u64>,
{
  let mut hooks = 0;
  loop {
    match to_its_hook(machine, out) {
      Ask::Finish => {
        hooks += 1;
        assert_eq!(hooks, 1, "a member's hook comes once");
        did("Finish");
        let ended = finish(machine);
        machine.finish_ended(ended);
      }
      Ask::DropState => {
        did("DropState");
        machine.state_dropped();
      }
      Ask::End(end) => return end,
      other => panic!("a member whose work has ended asks for nothing else: {other:?}"),
    }
  }
}

/// One `emit` of `output` through the tail that `machine` lends, polled once.
fn emits_a_tail(
  machine: &mut Stepping<Ticket, Edge<u64>>,
  output: u64,
) -> Poll<Result<(), EmitError<u64>>> {
  let mut lent = machine.lend_tail().expect("a `finish` is lent its doors");
  let (_, doors) = lent.split();
  let mut emit = Emit::new(0, output);
  Doors::<u64, u64>::poll_emit(doors, &mut Context::from_waker(Waker::noop()), &mut emit)
}

#[test]
fn a_hook_comes_once_at_the_end_of_the_work() {
  for (ids, asked, finished) in [
    (&[1][..], &["Finish", "DropState"][..], 1),
    (&[], &["DropState"], 0),
  ] {
    let bench = Bench::new(None);
    let (mut machine, _stubs) = worked(&bench, ids);
    let mut did = Vec::new();
    let end = to_its_end(
      &mut machine,
      &mut Outbox::default(),
      |_| FinishEnd::Returned,
      |what| did.push(what),
    );
    assert_eq!(did, asked);
    assert_eq!(
      end,
      End::Stated(Fact::Exited {
        member: member(),
        stopping: Stopping::Graceful,
      })
    );
    assert_eq!(bench.record.finished.read(), finished);
  }
}

#[test]
fn a_tail_goes_below_after_its_last_item() {
  let bench = Bench::new(None);
  let (mut machine, _stubs) = worked(&bench, &[1, 2]);
  let mut answer = None;
  to_its_end(
    &mut machine,
    &mut Outbox::default(),
    |machine| {
      answer = Some(emits_a_tail(machine, 30));
      FinishEnd::Returned
    },
    |_| {},
  );
  assert!(matches!(answer, Some(Poll::Ready(Ok(())))), "{answer:?}");
  let below: Vec<_> = bench
    .log
    .entries()
    .into_iter()
    .filter(|entry| {
      matches!(
        entry,
        Entry::Mark(Mark::Settled(_), _) | Entry::Sent(_) | Entry::Tail(_)
      )
    })
    .collect();
  assert_eq!(
    below,
    [
      Entry::Mark(Mark::Settled(Fate::Whole), filing(1, 0)),
      Entry::Mark(Mark::Settled(Fate::Whole), filing(2, 1)),
      Entry::Tail(filing(2, 1)),
    ]
  );
  assert_eq!(bench.below.sent(), [(filing(2, 1), 30)]);
}

#[test]
fn a_refused_tail_comes_back() {
  type Break = fn(&Bench, &mut Stepping<Ticket, Edge<u64>>);
  let refusals: [(&str, usize, Break); 4] = [
    ("Closed", 1, |bench, _| bench.below.close()),
    ("Stopping", 0, |_, machine| {
      machine.words.stop().raise(&mut Vec::new());
    }),
    ("GivenUp", 1, |bench, _| {
      drop(bench.cell.close(&mut Vec::new()));
    }),
    ("GivenUp", 1, |bench, _| bench.below.panic_next_ready()),
  ];
  for (refusal, room, breaks) in refusals {
    let bench = Bench::with_room(room, None);
    let (mut machine, stubs) = worked(&bench, &[1]);
    assert_eq!(
      to_its_hook(&mut machine, &mut Outbox::default()),
      Ask::Finish
    );
    breaks(&bench, &mut machine);
    let marks = bench.marks();
    let (name, output) = match emits_a_tail(&mut machine, 30) {
      Poll::Ready(Err(EmitError::Answered(output))) => ("Answered", output),
      Poll::Ready(Err(EmitError::Stopping(output))) => ("Stopping", output),
      Poll::Ready(Err(EmitError::Closed(output))) => ("Closed", output),
      Poll::Ready(Err(EmitError::GivenUp(output))) => ("GivenUp", output),
      other => panic!("this tail does not go below: {other:?}"),
    };
    assert_eq!((name, output), (refusal, 30));
    assert_eq!(bench.marks(), marks, "no mark is told for a tail");
    assert_eq!(stubs[0].outcomes().len(), 1, "and no claim is settled");
    assert_eq!(bench.record.finished.read(), 0);
  }
}

#[test]
fn a_hook_that_panics_loses_its_state_and_blames_nobody() {
  let did = Did::default();
  let says = Arc::clone(&did);
  let payloads: [Box<dyn Any + Send>; 2] = [
    Box::new("the hook broke"),
    Box::new(DropsWith::new(move || lock(&says).push(("payload", 0)))),
  ];
  for (payload, reason) in payloads.into_iter().zip(["the hook broke", ""]) {
    lock(&did).clear();
    let bench = Bench::new(None);
    let (mut machine, stubs) = worked(&bench, &[1]);
    let mut payload = Some(payload);
    let end = to_its_end(
      &mut machine,
      &mut Outbox::default(),
      |_| FinishEnd::Panicked(Held::new(payload.take().expect("one hook"))),
      |what| lock(&did).push((what, 0)),
    );
    assert_eq!(
      end,
      End::Stated(Fact::Lost {
        member: member(),
        kind: LossKind::Panicked,
        turn: TurnKind::Fresh,
        left: 0,
        blamed: false,
        explains: None,
        reason: Utf8Bytes::from_static(reason),
      })
    );
    let names: Vec<_> = lock(&did).iter().map(|&(what, _)| what).collect();
    let expected: &[&str] = if reason.is_empty() {
      &["Finish", "DropState", "payload"]
    } else {
      &["Finish", "DropState"]
    };
    assert_eq!(names, expected);
    assert_eq!(bench.record.finished.read(), 0);
    assert_eq!(stubs[0].outcomes(), [Ok(1)]);
  }
}

#[test]
fn a_hook_back_at_the_fence_is_counted_by_nobody() {
  for (kind, fact) in [
    (MemberKind::Thread, Fact::Late(member())),
    (MemberKind::Task, Fact::Crashed(member())),
  ] {
    let bench = Bench::new(None);
    let (mut machine, _stubs) = worked(&bench, &[1]);
    machine.kind = kind;
    let end = to_its_end(
      &mut machine,
      &mut Outbox::default(),
      |machine| {
        let heartbeat = machine.words.heartbeat();
        let reading = heartbeat.read();
        assert!(reading.call, "a hook is the body's call");
        assert!(heartbeat.fence(reading));
        FinishEnd::Returned
      },
      |_| {},
    );
    assert_eq!(end, End::Stated(fact));
    assert_eq!(bench.record.finished.read(), 0);
  }
}

#[test]
fn a_stop_raised_at_the_end_of_the_work_gives_no_hook() {
  let bench = Bench::new(None);
  let (mut machine, _stubs) = worked(&bench, &[1]);
  let mut out = Outbox::default();
  while !matches!(machine.phase, super::Phase::TakePoll) {
    assert_eq!(machine.step(&mut out), Ask::Go);
  }
  // Its last write read the stop clear, and the take comes behind this.
  machine.words.stop().raise(&mut Vec::new());
  while !matches!(machine.phase, super::Phase::EndWrite) {
    assert_eq!(machine.step(&mut out), Ask::Go, "no hook is called");
  }
  assert!(
    machine.intake.last().is_none(),
    "what it was to be filed under went as a closed stream's does"
  );
  let end = to_its_end(
    &mut machine,
    &mut out,
    |_| FinishEnd::Returned,
    |what| assert_eq!(what, "DropState"),
  );
  assert_eq!(
    end,
    End::Stated(Fact::Exited {
      member: member(),
      stopping: Stopping::Aborting,
    })
  );
  assert_eq!(bench.record.finished.read(), 0);
}

#[test]
fn an_input_that_an_abort_ended_gives_no_hook() {
  let cause = crate::DeathCause::Downstream;
  for (refusal, hooks) in [
    (None, 1),
    (Some(Unanswered::Stopped(Stopping::Graceful)), 1),
    (Some(Unanswered::Stopped(Stopping::Aborting)), 0),
    (
      Some(Unanswered::Stranded(crate::Death::new(member(), cause))),
      0,
    ),
  ] {
    let bench = Bench::new(None);
    let (mut machine, _stubs) = worked(&bench, &[1]);
    // A stop refuses, and ends the input, before it raises its members' signals: one that waits
    // for its next item finds its input ended, and its signal clear.
    if let Some(refusal) = refusal.clone() {
      bench.record.refuse(refusal);
    }
    let mut begun = 0;
    to_its_end(
      &mut machine,
      &mut Outbox::default(),
      |_| FinishEnd::Returned,
      |what| begun += usize::from(what == "Finish"),
    );
    assert_eq!(begun, hooks, "{refusal:?}");
    assert_eq!(bench.record.finished.read(), hooks, "{refusal:?}");
  }
}

/// A loop of `kind` that has asked for its build.
fn building(bench: &Bench, kind: MemberKind) -> Stepping<Ticket, Edge<u64>> {
  let (tx, rx) = fixtures::channel(&bench.resolved);
  drop(tx);
  let receiver = Arc::new(ReceiverCell::new());
  assert!(receiver.fill(rx).is_ok());
  let mut machine = Loop::new(
    member(),
    kind,
    Arc::new(crate::driver::Words::new(Waker::noop().clone())),
    Waker::noop().clone(),
    PooledSeed {
      receiver,
      caps: Arc::new(Caps::new(&bench.resolved)),
    },
    bench.hands(),
  );
  assert_eq!(machine.step(&mut Outbox::default()), Ask::Build);
  machine
}

#[test]
fn a_build_that_fails_past_its_limit_says_how() {
  type Failed = Result<Unbuilt<Utf8Bytes>, Utf8Bytes>;
  let reason = || Utf8Bytes::from_static("no licence");
  let failed: [fn(Utf8Bytes) -> Failed; 3] = [
    |reason| Ok(Unbuilt::Later(reason)),
    |reason| Ok(Unbuilt::Never(reason)),
    Err,
  ];
  for kind in [MemberKind::Thread, MemberKind::Task] {
    for failed in failed {
      for fenced in [false, true] {
        let bench = Bench::new(None);
        let mut machine = building(&bench, kind);
        let heartbeat = machine.words.heartbeat();
        assert!(!fenced || heartbeat.fence(heartbeat.read()));
        machine.built(match failed(reason()) {
          Ok(unbuilt) => BuildEnd::Unbuilt(unbuilt),
          Err(message) => BuildEnd::Panicked(message),
        });
        let end = to_its_hook(&mut machine, &mut Outbox::default());
        assert_eq!(
          end,
          Ask::End(End::Stated(Fact::Unbuilt(member(), failed(reason())))),
          "{kind:?}, fenced {fenced}"
        );
      }
    }
  }
}

#[test]
fn a_state_built_past_its_limit_is_dropped_and_never_enlisted() {
  for (kind, fact) in [
    (MemberKind::Thread, Fact::Late(member())),
    (MemberKind::Task, Fact::Crashed(member())),
  ] {
    let bench = Bench::new(None);
    let mut machine = building(&bench, kind);
    let heartbeat = machine.words.heartbeat();
    assert!(heartbeat.fence(heartbeat.read()));
    machine.built(BuildEnd::Built);
    let mut out = Outbox::default();
    assert_eq!(to_its_hook(&mut machine, &mut out), Ask::DropState);
    machine.state_dropped();
    let end = to_its_hook(&mut machine, &mut out);
    assert_eq!(end, Ask::End(End::Stated(fact)), "{kind:?}");
    assert!(out.facts.is_empty(), "{:?}", out.facts);
  }
}

#[test]
fn member_loop_yields_after_recovered_and_at_takes_per_poll() {
  let resolved = fixtures::resolved(1, 1);
  let (tx, rx) = fixtures::channel(&resolved);
  let log = Log::default();
  let below = Below::new(64, &log);
  let cell = Arc::new(DownstreamCell::new());
  assert!(cell.fill(below.edge(), &mut Vec::new()).is_ok());
  let receiver = Arc::new(ReceiverCell::new());
  assert!(receiver.fill(rx).is_ok());
  let caps = Arc::new(Caps::new(&resolved));
  let gen1 = Member::new(MemberIndex::new(0), Generation::new(1));
  let words = Arc::new(crate::driver::Words::new(Waker::noop().clone()));
  let shares = Shares {
    claims: Arc::new(Claims::new()),
    downstream: Arc::clone(&cell),
    request: Arc::new(crate::requests::GenRequestCell::new()),
    services: Arc::new(crate::requests::ServiceCell::empty()),
    quarantine: Arc::new(Quarantine::new(8)),
    suspects: Box::new(Resent::keeping(&log)),
    flusher: Waker::noop().clone(),
    late: Arc::new(LateMarks::new()),
    lends: Arc::new(LateLends::new()),
    record: record(),
    fingerprint,
  };
  let hands: BenchHands = Hands::new(gen1, Utf8Bytes::from(LABEL), shares);
  let mut machine = Loop::<PooledIntake<_, _, _, _>, _, _>::new(
    gen1,
    MemberKind::Task,
    Arc::clone(&words),
    Waker::noop().clone(),
    PooledSeed {
      receiver: Arc::clone(&receiver),
      caps,
    },
    hands,
  );
  let mut out = Outbox::default();
  assert_eq!(machine.step(&mut out), Ask::Build);
  machine.built(BuildEnd::Built);
  assert_eq!(machine.step(&mut out), Ask::Go);
  assert_eq!(machine.step(&mut out), Ask::Yield);
  out.facts.clear();

  // Send one item at a time (batch cap 1 -> 1 item per take) so a small lane never overflows.
  let total = TAKES_PER_POLL + 2;
  let mut sent = 0_u64;
  let mut send_one = || {
    let id = sent;
    sent += 1;
    let (ticket, _) = Ticket::new(id, &log);
    let permit = tx
      .try_reserve(Band::Work(Priority::Batch))
      .expect("lane has room");
    assert!(pooled::send(permit, Envelope::new(Item::new(id), ticket)).is_ok());
  };
  send_one();

  let mut recovered_yields = 0;
  let mut budget_yields = 0;
  let mut calls = 0;
  while calls < total {
    match machine.step(&mut out) {
      Ask::Go => {}
      Ask::Yield => {
        if !out.facts.is_empty() {
          assert_eq!(
            out.facts,
            [Fact::Recovered {
              member: gen1,
              stage: crate::fact::Stage::Work,
            }]
          );
          out.facts.clear();
          recovered_yields += 1;
        } else {
          budget_yields += 1;
        }
      }
      Ask::Call => {
        calls += 1;
        {
          let mut lent = machine.lend().expect("call lends doors");
          assert!(Doors::<u64, u64>::answer(lent.doors(), 0, calls as u64).is_ok());
        }
        machine.called(CallEnd::Ended(Ended::returned(Ok(()))));
        if calls < total {
          send_one();
        }
      }
      other => panic!("unexpected ask: {other:?}"),
    }
  }
  assert_eq!(recovered_yields, 1);
  assert_eq!(budget_yields, 1);
}

#[test]
fn member_loop_waits_for_refill_after_vacate_and_crashes_when_closed_unmarked() {
  let bench = Bench::new(None);
  let words = Arc::new(crate::driver::Words::new(Waker::noop().clone()));
  let receiver = Arc::new(ReceiverCell::new());
  assert!(receiver.fill(bench.rx.clone()).is_ok());
  let caps = Arc::new(Caps::new(&bench.resolved));
  let mut machine = Loop::<PooledIntake<_, _, _, _>, _, _>::new(
    member(),
    MemberKind::Thread,
    Arc::clone(&words),
    Waker::noop().clone(),
    PooledSeed {
      receiver: Arc::clone(&receiver),
      caps,
    },
    bench.hands(),
  );
  let mut out = Outbox::default();
  assert_eq!(machine.step(&mut out), Ask::Build);
  machine.built(BuildEnd::Built);
  assert_eq!(machine.step(&mut out), Ask::Go);
  assert_eq!(machine.step(&mut out), Ask::Yield);
  out.facts.clear();

  let _stubs = bench.send(&[Item::new(1), Item::new(2)]);
  while machine.step(&mut out) != Ask::Call {}
  // Panic downstream send on item 1 -> vacates cell and sets `vacated` flag.
  bench.below.panic_next_send();
  {
    let mut lent = machine.lend().expect("call lends doors");
    let cx = &mut Context::from_waker(Waker::noop());
    assert!(matches!(
      lent.doors().poll_emit(cx, &mut Emit::new(0, 10)),
      Poll::Ready(Ok(()))
    ));
  }
  machine.called(CallEnd::Ended(Ended::returned(Ok(()))));

  // Before the next take, machine must wait in `EnlistPoll` and park because cell is vacated.
  let mut parked = false;
  for _ in 0..32 {
    match machine.step(&mut out) {
      Ask::Go | Ask::Yield => {}
      Ask::Park => {
        parked = true;
        break;
      }
      other => panic!("expected Park while vacated: {other:?}"),
    }
  }
  assert!(parked);
  assert!(bench.cell.is_vacated());

  // Close the cell with no fence and no stop (as failed refill does): machine drops state and ends
  // as a crash.
  drop(bench.cell.close(&mut Vec::new()));
  let mut dropped = false;
  let end = loop {
    match machine.step(&mut out) {
      Ask::Go | Ask::Yield => {}
      Ask::DropState => {
        dropped = true;
        machine.state_dropped();
      }
      Ask::End(end) => break end,
      other => panic!("unexpected ask after closed cell: {other:?}"),
    }
  };
  assert!(dropped);
  assert_eq!(end, End::Crash);
}

#[test]
fn a_fenced_pre_call_flush_lets_go_before_begun() {
  // Arm 1: mixed batch (one withdrawn, one live) fenced right before `lend_to_the_call`'s
  // pre-call flush -> lets go without compacting claims or telling `Mark::Begun`.
  {
    let bench = Bench::new(None);
    let words = Arc::new(crate::driver::Words::new(Waker::noop().clone()));
    let receiver = Arc::new(ReceiverCell::new());
    assert!(receiver.fill(bench.rx.clone()).is_ok());
    let caps = Arc::new(Caps::new(&bench.resolved));
    let mut machine = Loop::<PooledIntake<_, _, _, _>, _, _>::new(
      member(),
      MemberKind::Thread,
      Arc::clone(&words),
      Waker::noop().clone(),
      PooledSeed {
        receiver: Arc::clone(&receiver),
        caps,
      },
      bench.hands(),
    );
    let mut out = Outbox::default();
    assert_eq!(machine.step(&mut out), Ask::Build);
    machine.built(BuildEnd::Built);
    assert_eq!(machine.step(&mut out), Ask::Go);
    assert_eq!(machine.step(&mut out), Ask::Yield);
    out.facts.clear();

    let stubs = bench.send(&[Item::new(1), Item::new(2)]);
    stubs[0].let_go();

    // Advance into `Phase::Before`, then run one `Before` step (`Action::Refuse` on item 1).
    while !machine.is_at_before() {
      assert_eq!(machine.step(&mut out), Ask::Go);
    }
    assert_eq!(machine.step(&mut out), Ask::Go);
    assert!(machine.is_at_before());
    assert_eq!(stubs[0].outcome(), Some(Err(Unanswered::Withdrawn)));
    assert!(stubs[1].outcome().is_none());

    // Fence before `Action::Lend` runs `flush_once`, keeping the downstream cell open.
    assert!(words.heartbeat().fence(words.heartbeat().read()));

    let mut dropped = false;
    let end = loop {
      match machine.step(&mut out) {
        Ask::Go | Ask::Yield => {}
        Ask::DropState => {
          dropped = true;
          machine.state_dropped();
        }
        Ask::End(end) => break end,
        other => panic!("fenced pre-call flush must not call body: {other:?}"),
      }
    };
    assert!(dropped);
    assert_eq!(end, End::Stated(Fact::Late(member())));
    assert!(
      !bench
        .marks()
        .iter()
        .any(|(mark, _)| matches!(mark, Mark::Begun)),
      "no begun mark may follow a fenced pre-call flush: {:?}",
      bench.marks()
    );
    // Claim for item 2 remained at its original uncompacted slot (index 1).
    assert!(!bench.claims.holds(0));
    assert!(bench.claims.holds(1));
  }

  // Arm 2: all-refused batch fenced right before `Hands::done`'s flush -> lets go directly.
  {
    let bench = Bench::new(None);
    let words = Arc::new(crate::driver::Words::new(Waker::noop().clone()));
    let receiver = Arc::new(ReceiverCell::new());
    assert!(receiver.fill(bench.rx.clone()).is_ok());
    let caps = Arc::new(Caps::new(&bench.resolved));
    let mut machine = Loop::<PooledIntake<_, _, _, _>, _, _>::new(
      member(),
      MemberKind::Thread,
      Arc::clone(&words),
      Waker::noop().clone(),
      PooledSeed {
        receiver: Arc::clone(&receiver),
        caps,
      },
      bench.hands(),
    );
    let mut out = Outbox::default();
    assert_eq!(machine.step(&mut out), Ask::Build);
    machine.built(BuildEnd::Built);
    assert_eq!(machine.step(&mut out), Ask::Go);
    assert_eq!(machine.step(&mut out), Ask::Yield);
    out.facts.clear();

    let stubs = bench.send(&[Item::new(1)]);
    stubs[0].let_go();

    while !machine.is_at_before() {
      assert_eq!(machine.step(&mut out), Ask::Go);
    }
    // Runs `Action::Refuse(0, Withdrawn)`; next `Before` step runs `Hands::done`.
    assert_eq!(machine.step(&mut out), Ask::Go);
    assert!(machine.is_at_before());
    assert!(words.heartbeat().fence(words.heartbeat().read()));

    let mut dropped = false;
    let end = loop {
      match machine.step(&mut out) {
        Ask::Go | Ask::Yield => {}
        Ask::DropState => {
          dropped = true;
          machine.state_dropped();
        }
        Ask::End(end) => break end,
        other => panic!("fenced done flush must let go: {other:?}"),
      }
    };
    assert!(dropped);
    assert_eq!(end, End::Stated(Fact::Late(member())));
  }
}

#[test]
fn a_resumed_flush_into_a_closed_cell_gives_its_item_up() {
  for panic_flush in [false, true] {
    let log = Log::default();
    let below = Below::new(1, &log);
    below.hold_flushes();
    let mut turn = by_hand(&[7], &log);
    let stub = Arc::clone(&turn.stubs[0]);
    let cell = Arc::new(filled(&below));
    let mut doors = doors_of(&mut turn, &cell, Waker::noop());
    let mut emit = Emit::new(0, 70);
    let mut cx = Context::from_waker(Waker::noop());

    // First emit sends output 70 below and parks on Pending `poll_flush`.
    let parked = loop {
      match Doors::<u64, u64>::emit_step(&mut doors, &mut cx, &mut emit) {
        Stepped::Go => {}
        Stepped::Park => break true,
        Stepped::Done(reply) => panic!("expected Pending flush before close: {reply:?}"),
      }
    };
    assert!(parked);
    assert_eq!(below.sent().len(), 1);

    // Unblock flushes (or make the resumed flush panic), and close the cell during the resumed
    // `poll_flush` while the claim is still live.
    below.flushable();
    if panic_flush {
      below.panic_next_flush();
    }
    let cell_close = Arc::clone(&cell);
    below.on_flush(move || {
      drop(cell_close.close(&mut Vec::new()));
    });

    let reply = loop {
      match Doors::<u64, u64>::emit_step(&mut doors, &mut cx, &mut emit) {
        Stepped::Go => {}
        Stepped::Done(reply) => break reply,
        Stepped::Park => panic!("closed-cell resumed flush must not park"),
      }
    };
    assert!(reply.is_ok(), "already-sent output answers Ok");
    assert!(
      Doors::<u64, u64>::is_given_up(&doors, 0),
      "item must be given up when cell closes during resumed flush (panic_flush={panic_flush})"
    );
    assert!(
      Doors::<u64, u64>::answer(&mut doors, 0, 7).is_err(),
      "subsequent answer must be refused"
    );
    let caught = doors.caught();
    drop(doors);

    assert_eq!(
      stub.outcome(),
      Some(Err(Unanswered::Displaced(Displacement::Undelivered)))
    );
    let mut drained = Vec::new();
    turn.late.drain(&mut drained);
    assert_eq!(drained.len(), 1);
    assert_eq!(drained[0].fate(), Fate::GivenUp(OutcomeKind::Displaced));
    if panic_flush {
      assert_eq!(
        caught.iter().map(|c| c.call).collect::<Vec<_>>(),
        [CallbackKind::PollFlush]
      );
    } else {
      assert!(caught.is_empty());
    }
  }
}

#[test]
fn dropped_flush_and_refill_waits_clean_up_waiter_and_heartbeat() {
  // Arm 1: dropped pending flush wait detaches its waiter and restores `Working` with `door=false`.
  {
    let log = Log::default();
    let below = Below::new(1, &log);
    below.hold_flushes();
    let mut turn = by_hand(&[7], &log);
    let cell = filled(&below);
    let (_, waker) = Counter::waker();
    let mut doors = doors_of(&mut turn, &cell, Waker::noop());
    let mut emit = Emit::new(0, 70);
    let mut cx = Context::from_waker(&waker);
    while matches!(
      Doors::<u64, u64>::emit_step(&mut doors, &mut cx, &mut emit),
      Stepped::Go
    ) {}
    assert!(cell.has_waiter());
    assert!(!cell.is_parked());
    Doors::<u64, u64>::door_dropped(&doors);
    drop(doors);

    let way = Downward {
      cell: &cell,
      late: &turn.late,
      flusher: Waker::noop(),
      record: &turn.record,
      by: None,
    };
    let mut caught = Vec::new();
    assert!(
      change_parked_clone::<Edge<u64>, u64>(
        way,
        &turn.doors.heartbeat,
        &turn.doors.beat,
        &turn.doors.dropped,
        &turn.doors.vacated,
        (Activity::Working, false),
        &mut caught,
      )
      .is_ok()
    );
    assert!(caught.is_empty());
    assert!(!cell.has_waiter());
    let reading = turn.doors.heartbeat.read();
    assert_eq!(reading.activity, Activity::Working);
    assert!(!reading.door);
  }

  // Arm 2: dropped pending refill wait detaches its waiter and restores `Working` with
  // `door=false`.
  {
    let log = Log::default();
    let below = Below::new(1, &log);
    let mut turn = by_hand(&[7], &log);
    let cell = filled(&below);
    // Vacate the cell so `emit_step` enters `look_vacated` and parks a refill waiter.
    let Taken::Held((clone, _)) = cell.take(None) else {
      panic!("filled cell holds clone");
    };
    drop(clone);
    assert!(cell.vacate(&turn.late).is_ok());
    let (_, waker) = Counter::waker();
    let mut doors = doors_of(&mut turn, &cell, Waker::noop());
    let mut emit = Emit::new(0, 70);
    let mut cx = Context::from_waker(&waker);
    while matches!(
      Doors::<u64, u64>::emit_step(&mut doors, &mut cx, &mut emit),
      Stepped::Go
    ) {}
    assert!(cell.has_waiter());
    assert!(!cell.is_parked());
    Doors::<u64, u64>::door_dropped(&doors);
    drop(doors);

    let way = Downward {
      cell: &cell,
      late: &turn.late,
      flusher: Waker::noop(),
      record: &turn.record,
      by: None,
    };
    let mut caught = Vec::new();
    assert!(
      change_parked_clone::<Edge<u64>, u64>(
        way,
        &turn.doors.heartbeat,
        &turn.doors.beat,
        &turn.doors.dropped,
        &turn.doors.vacated,
        (Activity::Working, false),
        &mut caught,
      )
      .is_ok()
    );
    assert!(caught.is_empty());
    assert!(!cell.has_waiter());
    let reading = turn.doors.heartbeat.read();
    assert_eq!(reading.activity, Activity::Working);
    assert!(!reading.door);
  }

  // Arm 3: dropping an earlier door and parking a newer live flush door in the same poll
  // preserves the newer door's waiter and heartbeat.
  {
    let log = Log::default();
    let below = Below::new(2, &log);
    below.hold_flushes();
    let mut turn = by_hand(&[7, 8], &log);
    let cell = filled(&below);
    let (_, waker1) = Counter::waker();
    let (_, waker2) = Counter::waker();
    let mut doors = doors_of(&mut turn, &cell, Waker::noop());
    let mut emit1 = Emit::new(0, 70);
    let mut cx1 = Context::from_waker(&waker1);
    while matches!(
      Doors::<u64, u64>::emit_step(&mut doors, &mut cx1, &mut emit1),
      Stepped::Go
    ) {}
    Doors::<u64, u64>::door_dropped(&doors);
    let mut emit2 = Emit::new(1, 80);
    let mut cx2 = Context::from_waker(&waker2);
    while matches!(
      Doors::<u64, u64>::emit_step(&mut doors, &mut cx2, &mut emit2),
      Stepped::Go
    ) {}
    drop(doors);

    let way = Downward {
      cell: &cell,
      late: &turn.late,
      flusher: Waker::noop(),
      record: &turn.record,
      by: None,
    };
    let mut caught = Vec::new();
    assert!(
      change_parked_clone::<Edge<u64>, u64>(
        way,
        &turn.doors.heartbeat,
        &turn.doors.beat,
        &turn.doors.dropped,
        &turn.doors.vacated,
        (Activity::Working, false),
        &mut caught,
      )
      .is_ok()
    );
    assert!(caught.is_empty());
    assert!(cell.has_waiter(), "live flush waiter must stay parked");
    let reading = turn.doors.heartbeat.read();
    assert_eq!(reading.activity, Activity::Emitting);
    assert!(reading.door);
  }
}

/// A door that its body let go of, as the door's own drop says it.
struct GoneDoor<'a, 't>(&'a MemberDoors<'t, Ticket, Edge<u64>>);

impl Drop for GoneDoor<'_, '_> {
  fn drop(&mut self) {
    Doors::<u64, u64>::door_dropped(self.0);
  }
}

/// A runtime's waker that notes what a member's heartbeat reads in each wake, and then panics
/// where it is told to.
struct Notes {
  heartbeat: Arc<Heartbeat>,
  read: Mutex<Vec<(Activity, bool)>>,
  panics: bool,
}

impl Wake for Notes {
  fn wake(self: Arc<Self>) {
    let read = self.heartbeat.read();
    self.read.lock().unwrap().push((read.activity, read.door));
    assert!(!self.panics, "a runtime's waker that panics");
  }
}

/// What the wrapper of a call runs over `doors` once a poll of the body has answered.
fn end_of_poll(doors: &MemberDoors<'_, Ticket, Edge<u64>>) {
  let cleanup = Cleanup {
    heartbeat: doors.heartbeat,
    beat: doors.beat,
    way: doors.way,
    dropped: doors.dropped,
    vacated: doors.vacated,
    request: doors.request,
    request_dropped: doors.request_dropped,
  };
  let mut caught = Vec::new();
  assert!(cleanup.run(|item| caught.push(item)).is_ok());
  assert_eq!(calls(&caught), [], "nothing panics in this cleanup");
}

/// The output of an `emit` is below, or in what the team's clones share, and its flush moves on
/// what waits there. Once its body lets go of that door nobody polls it again: so the team's
/// flusher is called as the door goes, once, whatever the rest of that poll does, and however it
/// ends. A waker of the runtime's that hangs there blames no item: the call is made under
/// `Emitting`, with no door open.
#[test]
fn a_flush_that_its_body_let_go_of_is_the_flushers() {
  #[derive(Debug, Clone, Copy, PartialEq, Eq)]
  enum Then {
    Parks,
    EmitsAgain,
    /// The body panics, and so does the flusher's waker inside that unwind.
    Unwinds,
  }
  let once = [(Activity::Emitting, false)];
  for then in [Then::Parks, Then::EmitsAgain, Then::Unwinds] {
    let log = Log::default();
    let below = Below::new(1, &log);
    below.hold_flushes();
    let mut turn = by_hand(&[7, 8], &log);
    let cell = filled(&below);
    let notes = Arc::new(Notes {
      heartbeat: Arc::new(Heartbeat::new()),
      read: Mutex::new(Vec::new()),
      panics: then == Then::Unwinds,
    });
    let flusher = Waker::from(Arc::clone(&notes));
    let mut doors = MemberDoors::new(
      &mut turn.ledger,
      &turn.claims,
      Downward {
        cell: &cell,
        late: &turn.late,
        flusher: &flusher,
        record: &turn.record,
        by: None,
      },
      &turn.filed,
      DoorState {
        heartbeat: &notes.heartbeat,
        ..turn.doors.state()
      },
    );
    let cx = &mut Context::from_waker(Waker::noop());
    let mut emit = Emit::new(0, 70);
    assert!(doors.poll_emit(cx, &mut emit).is_pending());
    assert!(cell.has_waiter() && !cell.is_parked());
    assert_eq!(
      *notes.read.lock().unwrap(),
      [],
      "the body polls that flush itself"
    );
    let gone = GoneDoor(&doors);
    let caught = if then == Then::Unwinds {
      let unwound = catch_unwind(AssertUnwindSafe(move || {
        let _gone = gone;
        panic!("a body that panics");
      }));
      assert!(unwound.is_err());
      calls(&doors.caught())
    } else {
      drop(gone);
      Vec::new()
    };
    assert_eq!(*notes.read.lock().unwrap(), once, "{then:?}");
    let read = notes.heartbeat.read();
    assert!(read.activity == Activity::Working && !read.door, "{then:?}");
    match then {
      Then::Parks => {
        end_of_poll(&doors);
        assert!(!cell.has_waiter());
      }
      Then::EmitsAgain => {
        // There is no room: this door's wait takes the place of the other's in the cell.
        let mut next = Emit::new(1, 80);
        assert!(doors.poll_emit(cx, &mut next).is_pending());
        end_of_poll(&doors);
        assert!(cell.is_parked() && !cell.has_waiter());
      }
      Then::Unwinds => assert_eq!(caught, [CallbackKind::Waker]),
    }
    assert_eq!(*notes.read.lock().unwrap(), once, "{then:?}: and once only");
    assert!(doors.caught().is_empty(), "{then:?}");
  }
}

/// An `emit` that still waited for room sent nothing: there is no flush to go on with.
#[test]
fn a_wait_for_room_that_its_body_let_go_of_calls_nobody() {
  let log = Log::default();
  let below = Below::new(0, &log);
  let mut turn = by_hand(&[7], &log);
  let cell = filled(&below);
  let (raised, flusher) = Counter::waker();
  let mut doors = doors_of(&mut turn, &cell, &flusher);
  let mut emit = Emit::new(0, 70);
  let cx = &mut Context::from_waker(Waker::noop());
  assert!(doors.poll_emit(cx, &mut emit).is_pending());
  assert!(cell.is_parked() && !cell.has_waiter());
  drop(GoneDoor(&doors));
  assert_eq!(raised.wakes(), 0);
}

#[test]
fn stopped_emit_cleans_up_abandoned_readiness_wait_on_pending_body() {
  // Arm 1: `poll_ready` retains a permit, stop causes `Stopping`, and the async body returns
  // `Pending` under `park::in_call`: between-poll cleanup releases the permit and clears the
  // parked wait without another emit or external cell closure.
  {
    let log = Log::default();
    let below = Below::new(0, &log);
    let mut turn = by_hand(&[7], &log);
    let stub = Arc::clone(&turn.stubs[0]);
    let cell = filled(&below);
    turn.doors.stop.raise(&mut Vec::new());
    let heartbeat = Heartbeat::new();
    let beat = Beat::new();
    assert!(
      heartbeat
        .set(&beat, Activity::Working, Some(Stage::Work), true, false)
        .is_ok()
    );
    let mut closed = [false; 2];
    let vacated = AtomicBool::new(false);
    let dropped = AtomicBool::new(false);
    let request = crate::requests::GenRequestCell::new();
    let services = crate::requests::ServiceCell::empty();
    let request_dropped = AtomicBool::new(false);
    let way = Downward {
      cell: &cell,
      late: &turn.late,
      flusher: Waker::noop(),
      record: &turn.record,
      by: None,
    };
    let mut doors = MemberDoors::new(
      &mut turn.ledger,
      &turn.claims,
      way,
      &turn.filed,
      DoorState {
        heartbeat: &heartbeat,
        beat: &beat,
        stop: &turn.doors.stop,
        closed: &mut closed,
        vacated: &vacated,
        dropped: &dropped,
        request: &request,
        services: &services,
        request_dropped: &request_dropped,
      },
    );
    let cleanup = Cleanup {
      heartbeat: &heartbeat,
      beat: &beat,
      way,
      dropped: &dropped,
      vacated: &vacated,
      request: &request,
      request_dropped: &request_dropped,
    };
    let forwarded = AtomicUsize::new(0);
    let mut polled_body = false;
    let body = core::future::poll_fn(|cx| {
      if !polled_body {
        polled_body = true;
        let reply = doors.poll_emit(cx, &mut Emit::new(0, 70));
        assert!(matches!(reply, Poll::Ready(Err(EmitError::Stopping(70)))));
        assert_eq!(below.permits(), 1);
        assert!(cell.is_parked());
        return Poll::Pending;
      }
      Poll::Ready(())
    });
    {
      let mut call = core::pin::pin!(crate::park::in_call(
        cleanup.heartbeat(),
        cleanup.beat(),
        || {
          cleanup.run(|_| {
            forwarded.fetch_add(1, Ordering::SeqCst);
          })
        },
        body,
      ));
      let mut cx = Context::from_waker(Waker::noop());
      assert!(core::future::Future::poll(call.as_mut(), &mut cx).is_pending());
      assert_eq!(forwarded.load(Ordering::SeqCst), 0);
      assert!(!cell.is_parked());
      assert_eq!(below.permits(), 0);
      assert_eq!(below.clones(), 1);
      let reading = heartbeat.read();
      assert_eq!(reading.activity, Activity::Working);
      assert!(!reading.door);
      assert!(matches!(
        core::future::Future::poll(call.as_mut(), &mut cx),
        Poll::Ready(crate::park::Called::Returned(_))
      ));
    }
    assert_eq!(forwarded.load(Ordering::SeqCst), 0);
    assert_eq!(
      stub.outcome(),
      Some(Err(Unanswered::Stopped(Stopping::Aborting)))
    );
  }

  // Arm 2: a waker-clone unwind on an already-parked emit caught by an async body marks the
  // abandoned readiness reservation for cleanup when the body returns `Pending`.
  {
    let log = Log::default();
    let below = Below::new(0, &log);
    let mut turn = by_hand(&[7], &log);
    let cell = filled(&below);
    let heartbeat = Heartbeat::new();
    let beat = Beat::new();
    assert!(
      heartbeat
        .set(&beat, Activity::Working, Some(Stage::Work), true, false)
        .is_ok()
    );
    let mut closed = [false; 2];
    let vacated = AtomicBool::new(false);
    let dropped = AtomicBool::new(false);
    let request = crate::requests::GenRequestCell::new();
    let services = crate::requests::ServiceCell::empty();
    let request_dropped = AtomicBool::new(false);
    let way = Downward {
      cell: &cell,
      late: &turn.late,
      flusher: Waker::noop(),
      record: &turn.record,
      by: None,
    };
    let mut doors = MemberDoors::new(
      &mut turn.ledger,
      &turn.claims,
      way,
      &turn.filed,
      DoorState {
        heartbeat: &heartbeat,
        beat: &beat,
        stop: &turn.doors.stop,
        closed: &mut closed,
        vacated: &vacated,
        dropped: &dropped,
        request: &request,
        services: &services,
        request_dropped: &request_dropped,
      },
    );
    let (_, waker1) = Counter::waker();
    let (_, waker2) = Counter::waker();
    let mut emit = Emit::new(0, 70);
    assert!(
      doors
        .poll_emit(&mut Context::from_waker(&waker1), &mut emit)
        .is_pending()
    );
    assert_eq!(below.permits(), 1);
    assert!(cell.is_parked());
    let cleanup = Cleanup {
      heartbeat: &heartbeat,
      beat: &beat,
      way,
      dropped: &dropped,
      vacated: &vacated,
      request: &request,
      request_dropped: &request_dropped,
    };
    let forwarded = AtomicUsize::new(0);
    let mut polled_body = false;
    let body = core::future::poll_fn(|_| {
      if !polled_body {
        polled_body = true;
        crate::cell::tests::panic_at_the_next_clone();
        let unwound = catch_unwind(AssertUnwindSafe(|| {
          let _ = doors.poll_emit(&mut Context::from_waker(&waker2), &mut emit);
        }));
        assert!(unwound.is_err());
        assert_eq!(below.permits(), 1);
        assert!(cell.is_parked());
        return Poll::Pending;
      }
      Poll::Ready(())
    });
    {
      let mut call = core::pin::pin!(crate::park::in_call(
        cleanup.heartbeat(),
        cleanup.beat(),
        || {
          cleanup.run(|_| {
            forwarded.fetch_add(1, Ordering::SeqCst);
          })
        },
        body,
      ));
      let mut cx = Context::from_waker(Waker::noop());
      assert!(core::future::Future::poll(call.as_mut(), &mut cx).is_pending());
      assert_eq!(forwarded.load(Ordering::SeqCst), 0);
      assert!(!cell.is_parked());
      assert_eq!(below.permits(), 0);
      assert_eq!(below.clones(), 1);
      let reading = heartbeat.read();
      assert_eq!(reading.activity, Activity::Working);
      assert!(!reading.door);
    }
    assert_eq!(forwarded.load(Ordering::SeqCst), 0);
  }

  // Arm 3: if the body starts a live replacement door in the same poll after an abandoned
  // readiness wait, the replacement door suppresses cleanup so its own parked wait survives.
  {
    let log = Log::default();
    let below = Below::new(0, &log);
    let mut turn = by_hand(&[7, 8], &log);
    let cell = filled(&below);
    let heartbeat = Heartbeat::new();
    let beat = Beat::new();
    assert!(
      heartbeat
        .set(&beat, Activity::Working, Some(Stage::Work), true, false)
        .is_ok()
    );
    let mut closed = [false; 2];
    let vacated = AtomicBool::new(false);
    let dropped = AtomicBool::new(false);
    let request = crate::requests::GenRequestCell::new();
    let services = crate::requests::ServiceCell::empty();
    let request_dropped = AtomicBool::new(false);
    let way = Downward {
      cell: &cell,
      late: &turn.late,
      flusher: Waker::noop(),
      record: &turn.record,
      by: None,
    };
    let mut doors = MemberDoors::new(
      &mut turn.ledger,
      &turn.claims,
      way,
      &turn.filed,
      DoorState {
        heartbeat: &heartbeat,
        beat: &beat,
        stop: &turn.doors.stop,
        closed: &mut closed,
        vacated: &vacated,
        dropped: &dropped,
        request: &request,
        services: &services,
        request_dropped: &request_dropped,
      },
    );
    let (_, waker1) = Counter::waker();
    let (_, waker2) = Counter::waker();
    let mut emit1 = Emit::new(0, 70);
    assert!(
      doors
        .poll_emit(&mut Context::from_waker(&waker1), &mut emit1)
        .is_pending()
    );
    let cleanup = Cleanup {
      heartbeat: &heartbeat,
      beat: &beat,
      way,
      dropped: &dropped,
      vacated: &vacated,
      request: &request,
      request_dropped: &request_dropped,
    };
    let forwarded = AtomicUsize::new(0);
    let mut emit2 = Emit::new(1, 80);
    let body = core::future::poll_fn(|cx| {
      crate::cell::tests::panic_at_the_next_clone();
      let unwound = catch_unwind(AssertUnwindSafe(|| {
        let _ = doors.poll_emit(&mut Context::from_waker(&waker2), &mut emit1);
      }));
      assert!(unwound.is_err());
      // Replacement live door in the same poll replaces item 0's parked clone and parks item 1.
      assert!(doors.poll_emit(cx, &mut emit2).is_pending());
      Poll::<()>::Pending
    });
    {
      let mut call = core::pin::pin!(crate::park::in_call(
        cleanup.heartbeat(),
        cleanup.beat(),
        || {
          cleanup.run(|_| {
            forwarded.fetch_add(1, Ordering::SeqCst);
          })
        },
        body,
      ));
      let mut cx = Context::from_waker(Waker::noop());
      assert!(core::future::Future::poll(call.as_mut(), &mut cx).is_pending());
      assert_eq!(forwarded.load(Ordering::SeqCst), 0);
      assert!(cell.is_parked(), "live replacement door wait must survive");
      assert_eq!(below.permits(), 1);
      assert_eq!(below.clones(), 1);
      assert_eq!(below.readies(), [(1, filing(7, 0)), (2, filing(8, 1))]);
      let reading = heartbeat.read();
      assert_eq!(reading.activity, Activity::Emitting);
      assert!(reading.door);
    }
    assert_eq!(forwarded.load(Ordering::SeqCst), 0);
  }
}

#[test]
fn repeated_cleanup_clone_panics_forward_without_retaining_payloads() {
  let log = Log::default();
  let below = Below::new(1, &log);
  let mut turn = by_hand(&[7], &log);
  let cell = filled(&below);
  let heartbeat = Heartbeat::new();
  let beat = Beat::new();
  assert!(
    heartbeat
      .set(&beat, Activity::Working, Some(Stage::Work), true, false)
      .is_ok()
  );
  let mut closed = [false; 2];
  let vacated = AtomicBool::new(false);
  let dropped = AtomicBool::new(false);
  let request = crate::requests::GenRequestCell::new();
  let services = crate::requests::ServiceCell::empty();
  let request_dropped = AtomicBool::new(false);
  let way = Downward {
    cell: &cell,
    late: &turn.late,
    flusher: Waker::noop(),
    record: &turn.record,
    by: None,
  };
  let cleanup = Cleanup {
    heartbeat: &heartbeat,
    beat: &beat,
    way,
    dropped: &dropped,
    vacated: &vacated,
    request: &request,
    request_dropped: &request_dropped,
  };
  let mut doors = MemberDoors::new(
    &mut turn.ledger,
    &turn.claims,
    way,
    &turn.filed,
    DoorState {
      heartbeat: &heartbeat,
      beat: &beat,
      stop: &turn.doors.stop,
      closed: &mut closed,
      vacated: &vacated,
      dropped: &dropped,
      request: &request,
      services: &services,
      request_dropped: &request_dropped,
    },
  );
  let forwarded = AtomicUsize::new(0);
  let rounds = 8;
  let mut done = 0usize;
  let body = core::future::poll_fn(|cx| {
    if done < rounds {
      assert!(matches!(
        doors.poll_emit(cx, &mut Emit::new(0, done as u64)),
        Poll::Ready(Ok(()))
      ));
      let mut canceled = Emit::new(0, 100 + done as u64);
      assert!(doors.poll_emit(cx, &mut canceled).is_pending());
      Doors::<u64, u64>::door_dropped(&doors);
      drop(canceled);
      below.panic_next_clone();
      done += 1;
      return Poll::Pending;
    }
    Poll::Ready(())
  });
  {
    let mut call = core::pin::pin!(crate::park::in_call(
      cleanup.heartbeat(),
      cleanup.beat(),
      || {
        cleanup.run(|caught| {
          assert_eq!(caught.call, CallbackKind::Clone);
          forwarded.fetch_add(1, Ordering::SeqCst);
        })
      },
      body,
    ));
    let mut cx = Context::from_waker(Waker::noop());
    for round in 1..=rounds {
      assert!(core::future::Future::poll(call.as_mut(), &mut cx).is_pending());
      assert_eq!(
        forwarded.load(Ordering::SeqCst),
        round,
        "cleanup panic must be forwarded before returning Pending"
      );
      assert!(cell.is_vacated());
      assert_eq!(turn.record.faults(), 1);
      assert!(turn.claims.holds(0));
      assert!(cell.fill(below.edge(), &mut Vec::new()).is_ok());
      below.drain(1);
    }
    assert!(matches!(
      core::future::Future::poll(call.as_mut(), &mut cx),
      Poll::Ready(crate::park::Called::Returned(_))
    ));
  }
  assert_eq!(below.sent().len(), rounds);
  assert_eq!(forwarded.load(Ordering::SeqCst), rounds);
  assert!(doors.caught().is_empty());
}

/// Request payload carrying a value and an optional drop hook for observing drop order.
struct TrackedReq {
  value: u32,
  on_drop: Option<Box<dyn FnOnce() + Send>>,
}

impl TrackedReq {
  fn plain(value: u32) -> Self {
    Self {
      value,
      on_drop: None,
    }
  }

  fn with_drop(value: u32, hook: impl FnOnce() + Send + 'static) -> Self {
    Self {
      value,
      on_drop: Some(Box::new(hook)),
    }
  }
}

impl Drop for TrackedReq {
  fn drop(&mut self) {
    if let Some(hook) = self.on_drop.take() {
      hook();
    }
  }
}

#[derive(Clone, Copy)]
struct TestSvc;

impl crate::Service for TestSvc {
  type Request = TrackedReq;
  type Response = u32;
  type Error = u32;
  type Fault = ();
  type Lane = Priority;
}

type TestHook = Box<dyn FnMut() + Send>;

/// Shared control state for [`ScriptedService`].
struct ScriptedControl {
  refusing: AtomicBool,
  ready: AtomicBool,
  panic_reserve_poll: AtomicBool,
  panic_reply_poll: AtomicBool,
  started: AtomicUsize,
  released: AtomicUsize,
  reply_dropped: AtomicUsize,
  withdrawn: AtomicUsize,
  sent: Mutex<Vec<u32>>,
  answer: Mutex<Option<crate::requests::RequestOutcome<TestSvc>>>,
  on_start: Mutex<Option<TestHook>>,
  on_release: Mutex<Option<TestHook>>,
  on_reply_drop: Mutex<Option<TestHook>>,
}

impl ScriptedControl {
  fn new() -> Arc<Self> {
    Arc::new(Self {
      refusing: AtomicBool::new(false),
      ready: AtomicBool::new(false),
      panic_reserve_poll: AtomicBool::new(false),
      panic_reply_poll: AtomicBool::new(false),
      started: AtomicUsize::new(0),
      released: AtomicUsize::new(0),
      reply_dropped: AtomicUsize::new(0),
      withdrawn: AtomicUsize::new(0),
      sent: Mutex::new(Vec::new()),
      answer: Mutex::new(None),
      on_start: Mutex::new(None),
      on_release: Mutex::new(None),
      on_reply_drop: Mutex::new(None),
    })
  }
}

struct ScriptedReply {
  ctrl: Arc<ScriptedControl>,
}

impl Drop for ScriptedReply {
  fn drop(&mut self) {
    self.ctrl.reply_dropped.fetch_add(1, Ordering::SeqCst);
    if let Some(hook) = self
      .ctrl
      .on_reply_drop
      .lock()
      .unwrap_or_else(PoisonError::into_inner)
      .as_mut()
    {
      hook();
    }
  }
}

impl crate::requests::ReplyImpl<TestSvc> for ScriptedReply {
  fn poll_reply(
    &mut self,
    _cx: &mut Context<'_>,
  ) -> Poll<crate::requests::RequestOutcome<TestSvc>> {
    if self.ctrl.panic_reply_poll.swap(false, Ordering::SeqCst) {
      panic!("reply poll waker panicked");
    }
    match self
      .ctrl
      .answer
      .lock()
      .unwrap_or_else(PoisonError::into_inner)
      .take()
    {
      Some(answer) => Poll::Ready(answer),
      None => Poll::Pending,
    }
  }

  fn withdraw(&mut self, _caught: &mut Vec<Caught>) {
    self.ctrl.withdrawn.fetch_add(1, Ordering::SeqCst);
  }
}

struct ScriptedReserve {
  ctrl: Arc<ScriptedControl>,
  active: bool,
}

impl ScriptedReserve {
  fn mark_released(&mut self) {
    if self.active {
      self.active = false;
      self.ctrl.released.fetch_add(1, Ordering::SeqCst);
      if let Some(hook) = self
        .ctrl
        .on_release
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .as_mut()
      {
        hook();
      }
    }
  }
}

impl Drop for ScriptedReserve {
  fn drop(&mut self) {
    self.mark_released();
  }
}

impl crate::requests::ReleaseReserve for ScriptedReserve {
  fn release(mut self, _caught: &mut Vec<Caught>) {
    self.mark_released();
  }
}

impl crate::requests::ReserveImpl<TestSvc> for ScriptedReserve {
  fn poll_and_send(
    &mut self,
    _cx: &mut Context<'_>,
    request: &mut Option<TrackedReq>,
    _caught: &mut Vec<Caught>,
  ) -> crate::requests::ReservePoll<TestSvc> {
    if self.ctrl.panic_reserve_poll.swap(false, Ordering::SeqCst) {
      panic!("reserve poll waker panicked");
    }
    if self.ctrl.refusing.load(Ordering::SeqCst) {
      self.mark_released();
      return crate::requests::ReservePoll::Refused(Box::new(crate::Refused::Stopped(
        Stopping::Graceful,
      )));
    }
    if !self.ctrl.ready.load(Ordering::SeqCst) {
      return crate::requests::ReservePoll::Pending;
    }
    self.active = false;
    if let Some(req) = request.take() {
      self
        .ctrl
        .sent
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push(req.value);
    }
    crate::requests::ReservePoll::Sent(crate::requests::StartedReply::from_impl(ScriptedReply {
      ctrl: Arc::clone(&self.ctrl),
    }))
  }
}

struct ScriptedService {
  ctrl: Arc<ScriptedControl>,
}

impl crate::requests::ServiceHandle<TestSvc> for ScriptedService {
  fn refusal(&self) -> Option<crate::Refused> {
    if self.ctrl.refusing.load(Ordering::SeqCst) {
      Some(crate::Refused::Stopped(Stopping::Graceful))
    } else {
      None
    }
  }

  fn start_reserve(
    &self,
    _lane: Priority,
  ) -> Result<crate::requests::StartedReserve<TestSvc>, Box<crate::Refused>> {
    if let Some(refused) = self.refusal() {
      return Err(Box::new(refused));
    }
    self.ctrl.started.fetch_add(1, Ordering::SeqCst);
    if let Some(hook) = self
      .ctrl
      .on_start
      .lock()
      .unwrap_or_else(PoisonError::into_inner)
      .as_mut()
    {
      hook();
    }
    Ok(crate::requests::StartedReserve::from_impl(
      ScriptedReserve {
        ctrl: Arc::clone(&self.ctrl),
        active: true,
      },
    ))
  }
}

fn services_with(ctrl: &Arc<ScriptedControl>) -> crate::requests::ServiceCell {
  let mut builder = crate::requests::ServiceCellBuilder::new();
  builder.insert::<TestSvc>(ScriptedService {
    ctrl: Arc::clone(ctrl),
  });
  builder.build()
}

#[test]
fn a_request_that_is_refused_writes_nothing() {
  use crate::{RequestError, requests::Request};

  let cx = &mut Context::from_waker(Waker::noop());

  // 1. Undeclared service in an open service cell.
  {
    let log = Log::default();
    let below = Below::new(8, &log);
    let mut turn = by_hand(&[7], &log);
    let cell = filled(&below);
    let before = turn.doors.heartbeat.read();
    let mut doors = doors_of(&mut turn, &cell, Waker::noop());
    let mut req = Request::<TestSvc>::new(Priority::Batch, TrackedReq::plain(1));
    assert!(matches!(
      Doors::<u64, u64>::request_step(&mut doors, cx, &mut req),
      Stepped::Done(())
    ));
    assert!(matches!(req.take_answer(), Err(RequestError::Undeclared)));
    assert_eq!(turn.doors.heartbeat.read(), before);
  }

  // 2. Closed service cell.
  {
    let log = Log::default();
    let below = Below::new(8, &log);
    let mut turn = by_hand(&[7], &log);
    let ctrl = ScriptedControl::new();
    turn.doors.services = services_with(&ctrl);
    turn.doors.services.close();
    let cell = filled(&below);
    let before = turn.doors.heartbeat.read();
    let mut doors = doors_of(&mut turn, &cell, Waker::noop());
    let mut req = Request::<TestSvc>::new(Priority::Batch, TrackedReq::plain(2));
    assert!(matches!(
      Doors::<u64, u64>::request_step(&mut doors, cx, &mut req),
      Stepped::Done(())
    ));
    assert!(matches!(req.take_answer(), Err(RequestError::Undeclared)));
    assert_eq!(turn.doors.heartbeat.read(), before);
    assert_eq!(ctrl.started.load(Ordering::SeqCst), 0);
  }

  // 3. Declared service currently refusing input.
  {
    let log = Log::default();
    let below = Below::new(8, &log);
    let mut turn = by_hand(&[7], &log);
    let ctrl = ScriptedControl::new();
    ctrl.refusing.store(true, Ordering::SeqCst);
    turn.doors.services = services_with(&ctrl);
    let cell = filled(&below);
    let before = turn.doors.heartbeat.read();
    let mut doors = doors_of(&mut turn, &cell, Waker::noop());
    let mut req = Request::<TestSvc>::new(Priority::Batch, TrackedReq::plain(3));
    assert!(matches!(
      Doors::<u64, u64>::request_step(&mut doors, cx, &mut req),
      Stepped::Done(())
    ));
    assert!(matches!(
      req.take_answer(),
      Err(RequestError::Unanswered(Unanswered::Stopped(
        Stopping::Graceful
      )))
    ));
    assert_eq!(turn.doors.heartbeat.read(), before);
    assert_eq!(ctrl.started.load(Ordering::SeqCst), 0);
  }

  // 4. Raised stop signal.
  {
    let log = Log::default();
    let below = Below::new(8, &log);
    let mut turn = by_hand(&[7], &log);
    let ctrl = ScriptedControl::new();
    turn.doors.services = services_with(&ctrl);
    turn.doors.stop.raise(&mut Vec::new());
    let cell = filled(&below);
    let before = turn.doors.heartbeat.read();
    let mut doors = doors_of(&mut turn, &cell, Waker::noop());
    let mut req = Request::<TestSvc>::new(Priority::Batch, TrackedReq::plain(4));
    assert!(matches!(
      Doors::<u64, u64>::request_step(&mut doors, cx, &mut req),
      Stepped::Done(())
    ));
    assert!(matches!(
      req.take_answer(),
      Err(RequestError::Unanswered(Unanswered::Withdrawn))
    ));
    assert_eq!(turn.doors.heartbeat.read(), before);
  }

  // 5. Fenced heartbeat.
  {
    let log = Log::default();
    let below = Below::new(8, &log);
    let mut turn = by_hand(&[7], &log);
    let ctrl = ScriptedControl::new();
    turn.doors.services = services_with(&ctrl);
    assert!(turn.doors.heartbeat.fence(turn.doors.heartbeat.read()));
    let cell = filled(&below);
    let before = turn.doors.heartbeat.read();
    let mut doors = doors_of(&mut turn, &cell, Waker::noop());
    let mut req = Request::<TestSvc>::new(Priority::Batch, TrackedReq::plain(5));
    assert!(matches!(
      Doors::<u64, u64>::request_step(&mut doors, cx, &mut req),
      Stepped::Done(())
    ));
    assert!(matches!(
      req.take_answer(),
      Err(RequestError::Unanswered(Unanswered::Withdrawn))
    ));
    assert_eq!(turn.doors.heartbeat.read(), before);
  }

  // 6. Closed request cell.
  {
    let log = Log::default();
    let below = Below::new(8, &log);
    let mut turn = by_hand(&[7], &log);
    let ctrl = ScriptedControl::new();
    turn.doors.services = services_with(&ctrl);
    assert!(turn.doors.request.close(&mut Vec::new()).is_none());
    let cell = filled(&below);
    let before = turn.doors.heartbeat.read();
    let mut doors = doors_of(&mut turn, &cell, Waker::noop());
    let mut req = Request::<TestSvc>::new(Priority::Batch, TrackedReq::plain(6));
    assert!(matches!(
      Doors::<u64, u64>::request_step(&mut doors, cx, &mut req),
      Stepped::Done(())
    ));
    assert!(matches!(
      req.take_answer(),
      Err(RequestError::Unanswered(Unanswered::Withdrawn))
    ));
    assert_eq!(turn.doors.heartbeat.read(), before);
  }
}

#[test]
fn a_request_writes_before_it_starts_its_reserve() {
  use crate::requests::Request;

  let log = Log::default();
  let below = Below::new(8, &log);
  let mut turn = by_hand(&[7], &log);
  let cell = filled(&below);
  let heartbeat = Arc::new(Heartbeat::new());
  let beat = Beat::new();
  assert!(
    heartbeat
      .set(&beat, Activity::Working, Some(Stage::Work), true, false)
      .is_ok()
  );
  let before = heartbeat.read();

  let ctrl = ScriptedControl::new();
  let seen_at_start = Arc::new(Mutex::new(None));
  {
    let heartbeat = Arc::clone(&heartbeat);
    let seen_at_start = Arc::clone(&seen_at_start);
    *ctrl.on_start.lock().unwrap() = Some(Box::new(move || {
      *seen_at_start.lock().unwrap() = Some(heartbeat.read());
    }));
  }
  let services = services_with(&ctrl);
  let request_cell = crate::requests::GenRequestCell::new();
  let mut closed = [false; 2];
  let vacated = AtomicBool::new(false);
  let dropped = AtomicBool::new(false);
  let request_dropped = AtomicBool::new(false);
  let mut doors = MemberDoors::new(
    &mut turn.ledger,
    &turn.claims,
    Downward {
      cell: &cell,
      late: &turn.late,
      flusher: Waker::noop(),
      record: &turn.record,
      by: None,
    },
    &turn.filed,
    DoorState {
      heartbeat: &heartbeat,
      beat: &beat,
      stop: &turn.doors.stop,
      closed: &mut closed,
      vacated: &vacated,
      dropped: &dropped,
      request: &request_cell,
      services: &services,
      request_dropped: &request_dropped,
    },
  );
  let cx = &mut Context::from_waker(Waker::noop());
  let mut req = Request::<TestSvc>::new(Priority::Batch, TrackedReq::plain(11));

  // Step 1: writes `Requesting` with door bit set; no reserve started yet.
  assert!(matches!(
    Doors::<u64, u64>::request_step(&mut doors, cx, &mut req),
    Stepped::Go
  ));
  let after_write = heartbeat.read();
  assert_eq!(after_write.activity, Activity::Requesting);
  assert!(after_write.door);
  assert_eq!(after_write.count, before.count + 1);
  assert_eq!(ctrl.started.load(Ordering::SeqCst), 0);

  // Step 2: starts reserve under the service cell's lock, observing the `Requesting` write.
  assert!(matches!(
    Doors::<u64, u64>::request_step(&mut doors, cx, &mut req),
    Stepped::Go
  ));
  assert_eq!(ctrl.started.load(Ordering::SeqCst), 1);
  assert_eq!(*seen_at_start.lock().unwrap(), Some(after_write));
  assert!(request_cell.is_parked());
}

#[test]
fn a_stopped_request_gives_back_before_it_drops() {
  use crate::{RequestError, requests::Request};

  let log = Log::default();
  let below = Below::new(8, &log);
  let mut turn = by_hand(&[7], &log);
  let cell = filled(&below);
  let heartbeat = Arc::new(Heartbeat::new());
  let beat = Beat::new();
  assert!(
    heartbeat
      .set(&beat, Activity::Working, Some(Stage::Work), true, false)
      .is_ok()
  );
  let ctrl = ScriptedControl::new();
  let services = services_with(&ctrl);
  let request_cell = Arc::new(crate::requests::GenRequestCell::new());
  let stop = StopSignal::new(Waker::noop().clone());
  let mut closed = [false; 2];
  let vacated = AtomicBool::new(false);
  let dropped = AtomicBool::new(false);
  let request_dropped = AtomicBool::new(false);

  let observed = Arc::new(Mutex::new(None));
  let req_item = TrackedReq::with_drop(77, {
    let observed = Arc::clone(&observed);
    let request_cell = Arc::clone(&request_cell);
    let heartbeat = Arc::clone(&heartbeat);
    let ctrl = Arc::clone(&ctrl);
    move || {
      *observed.lock().unwrap() = Some((
        request_cell.is_parked(),
        request_cell.has_parked(),
        ctrl.released.load(Ordering::SeqCst),
        heartbeat.read().activity,
        heartbeat.read().door,
      ));
    }
  });
  let mut req = Request::<TestSvc>::new(Priority::Batch, req_item);
  let cx = &mut Context::from_waker(Waker::noop());

  {
    let mut doors = MemberDoors::new(
      &mut turn.ledger,
      &turn.claims,
      Downward {
        cell: &cell,
        late: &turn.late,
        flusher: Waker::noop(),
        record: &turn.record,
        by: None,
      },
      &turn.filed,
      DoorState {
        heartbeat: &heartbeat,
        beat: &beat,
        stop: &stop,
        closed: &mut closed,
        vacated: &vacated,
        dropped: &dropped,
        request: &request_cell,
        services: &services,
        request_dropped: &request_dropped,
      },
    );
    // Park waiting for capacity.
    assert!(Doors::<u64, u64>::poll_request(&mut doors, cx, &mut req).is_pending());
    assert!(request_cell.is_parked());
    assert_eq!(heartbeat.read().activity, Activity::Requesting);
    assert!(observed.lock().unwrap().is_none());

    // Raise stop and poll again: must empty cell, release reserve, and write `Working` BEFORE
    // dropping the unsent request.
    stop.raise(&mut Vec::new());
    assert!(Doors::<u64, u64>::poll_request(&mut doors, cx, &mut req).is_ready());
    assert!(matches!(
      req.take_answer(),
      Err(RequestError::Unanswered(Unanswered::Withdrawn))
    ));
  }
  assert_eq!(
    *observed.lock().unwrap(),
    Some((false, false, 1, Activity::Working, false)),
    "the cell is empty, the reserve is released, and Working is written before the request drops"
  );
}

#[test]
fn a_request_steps_through_reserve_send_and_reply() {
  use crate::requests::Request;

  let log = Log::default();
  let below = Below::new(8, &log);
  let mut turn = by_hand(&[7], &log);
  let ctrl = ScriptedControl::new();
  turn.doors.services = services_with(&ctrl);
  let cell = filled(&below);
  let cx = &mut Context::from_waker(Waker::noop());
  let mut req = Request::<TestSvc>::new(Priority::Batch, TrackedReq::plain(55));

  // Poll 1: parks waiting for capacity.
  {
    let mut doors = doors_of(&mut turn, &cell, Waker::noop());
    assert!(Doors::<u64, u64>::poll_request(&mut doors, cx, &mut req).is_pending());
  }
  assert!(turn.doors.request.is_parked());
  assert_eq!(turn.doors.heartbeat.read().activity, Activity::Requesting);

  // Capacity granted: Poll 2 sends request and parks waiting for reply.
  ctrl.ready.store(true, Ordering::SeqCst);
  {
    let mut doors = doors_of(&mut turn, &cell, Waker::noop());
    assert!(Doors::<u64, u64>::poll_request(&mut doors, cx, &mut req).is_pending());
  }
  assert_eq!(*ctrl.sent.lock().unwrap(), [55]);
  assert!(
    !turn.doors.request.is_parked(),
    "reply does not read parked"
  );
  assert!(turn.doors.request.has_parked());
  let count_before_answer = turn.doors.heartbeat.read().count;

  // Reply arrives: Poll 3 writes `Working` progress and returns response.
  *ctrl.answer.lock().unwrap() = Some(Ok(550));
  {
    let mut doors = doors_of(&mut turn, &cell, Waker::noop());
    assert!(Doors::<u64, u64>::poll_request(&mut doors, cx, &mut req).is_ready());
  }
  assert!(!turn.doors.request.has_parked());
  let reading = turn.doors.heartbeat.read();
  assert_eq!(reading.activity, Activity::Working);
  assert!(!reading.door);
  assert!(reading.count > count_before_answer);
  assert_eq!(req.take_answer().unwrap(), 550);
}

#[test]
fn a_passed_on_request_reserve_restarts_from_the_service_cell() {
  use crate::requests::Request;

  let log = Log::default();
  let below = Below::new(8, &log);
  let mut turn = by_hand(&[7], &log);
  let ctrl = ScriptedControl::new();
  turn.doors.services = services_with(&ctrl);
  let cell = filled(&below);
  let (wakes, waker) = Counter::waker();
  let cx = &mut Context::from_waker(&waker);
  let mut req = Request::<TestSvc>::new(Priority::Batch, TrackedReq::plain(9));

  {
    let mut doors = doors_of(&mut turn, &cell, Waker::noop());
    assert!(Doors::<u64, u64>::poll_request(&mut doors, cx, &mut req).is_pending());
  }
  assert_eq!(ctrl.started.load(Ordering::SeqCst), 1);

  // Driver passes on the parked reserve and wakes the member.
  let mut caught = Vec::new();
  assert!(turn.doors.request.pass_on(&mut caught));
  assert!(caught.is_empty());
  assert_eq!(ctrl.released.load(Ordering::SeqCst), 1);
  assert_eq!(wakes.wakes(), 1);

  // Next poll restarts from `StartReserve`, sends, and answers.
  ctrl.ready.store(true, Ordering::SeqCst);
  *ctrl.answer.lock().unwrap() = Some(Ok(90));
  {
    let mut doors = doors_of(&mut turn, &cell, Waker::noop());
    assert!(Doors::<u64, u64>::poll_request(&mut doors, cx, &mut req).is_ready());
  }
  assert_eq!(ctrl.started.load(Ordering::SeqCst), 2);
  assert_eq!(req.take_answer().unwrap(), 90);
}

#[test]
fn a_request_poll_panic_lets_go_before_unwinding() {
  use crate::requests::Request;

  let cx = &mut Context::from_waker(Waker::noop());

  // Arm 1: reserve poll panics — reserve released, heartbeat restored to Working, request dropped
  // before the panic reaches the caller.
  {
    let log = Log::default();
    let below = Below::new(8, &log);
    let mut turn = by_hand(&[7], &log);
    let ctrl = ScriptedControl::new();
    ctrl.panic_reserve_poll.store(true, Ordering::SeqCst);
    turn.doors.services = services_with(&ctrl);
    let cell = filled(&below);
    let req_dropped = Arc::new(AtomicUsize::new(0));
    let mut req = Request::<TestSvc>::new(
      Priority::Batch,
      TrackedReq::with_drop(1, {
        let req_dropped = Arc::clone(&req_dropped);
        move || {
          req_dropped.fetch_add(1, Ordering::SeqCst);
        }
      }),
    );
    let unwound = catch_unwind(AssertUnwindSafe(|| {
      let mut doors = doors_of(&mut turn, &cell, Waker::noop());
      let _ = Doors::<u64, u64>::poll_request(&mut doors, cx, &mut req);
    }));
    assert!(unwound.is_err());
    assert_eq!(ctrl.released.load(Ordering::SeqCst), 1);
    assert_eq!(req_dropped.load(Ordering::SeqCst), 1);
    assert!(!turn.doors.request.has_parked());
    let reading = turn.doors.heartbeat.read();
    assert_eq!(reading.activity, Activity::Working);
    assert!(!reading.door);
  }

  // Arm 2: reply poll panics — reply receiver dropped on member thread, heartbeat restored to
  // Working, cell empty before the panic reaches the caller.
  {
    let log = Log::default();
    let below = Below::new(8, &log);
    let mut turn = by_hand(&[7], &log);
    let ctrl = ScriptedControl::new();
    ctrl.ready.store(true, Ordering::SeqCst);
    ctrl.panic_reply_poll.store(true, Ordering::SeqCst);
    turn.doors.services = services_with(&ctrl);
    let cell = filled(&below);
    let mut req = Request::<TestSvc>::new(Priority::Batch, TrackedReq::plain(2));
    let unwound = catch_unwind(AssertUnwindSafe(|| {
      let mut doors = doors_of(&mut turn, &cell, Waker::noop());
      let _ = Doors::<u64, u64>::poll_request(&mut doors, cx, &mut req);
    }));
    assert!(unwound.is_err());
    assert_eq!(ctrl.reply_dropped.load(Ordering::SeqCst), 1);
    assert!(!turn.doors.request.has_parked());
    let reading = turn.doors.heartbeat.read();
    assert_eq!(reading.activity, Activity::Working);
    assert!(!reading.door);
  }
}

#[test]
fn a_let_go_request_cleans_up_under_requesting_without_door_bit() {
  use crate::requests::Request;

  // Test both a parked reserve and a parked reply dropped while pending.
  for ready in [false, true] {
    let log = Log::default();
    let below = Below::new(8, &log);
    let mut turn = by_hand(&[7], &log);
    let cell = filled(&below);
    let heartbeat = Arc::new(Heartbeat::new());
    let beat = Beat::new();
    assert!(
      heartbeat
        .set(&beat, Activity::Working, Some(Stage::Work), true, false)
        .is_ok()
    );
    let ctrl = ScriptedControl::new();
    ctrl.ready.store(ready, Ordering::SeqCst);
    let seen_in_cleanup = Arc::new(Mutex::new(None));
    if ready {
      let heartbeat = Arc::clone(&heartbeat);
      let seen = Arc::clone(&seen_in_cleanup);
      *ctrl.on_reply_drop.lock().unwrap() = Some(Box::new(move || {
        let reading = heartbeat.read();
        *seen.lock().unwrap() = Some((reading.activity, reading.door));
      }));
    } else {
      let heartbeat = Arc::clone(&heartbeat);
      let seen = Arc::clone(&seen_in_cleanup);
      *ctrl.on_release.lock().unwrap() = Some(Box::new(move || {
        let reading = heartbeat.read();
        *seen.lock().unwrap() = Some((reading.activity, reading.door));
      }));
    }
    let services = services_with(&ctrl);
    let request_cell = crate::requests::GenRequestCell::new();
    let mut closed = [false; 2];
    let vacated = AtomicBool::new(false);
    let dropped = AtomicBool::new(false);
    let request_dropped = AtomicBool::new(false);
    let way = Downward {
      cell: &cell,
      late: &turn.late,
      flusher: Waker::noop(),
      record: &turn.record,
      by: None,
    };
    let cleanup = Cleanup {
      heartbeat: &heartbeat,
      beat: &beat,
      way,
      dropped: &dropped,
      vacated: &vacated,
      request: &request_cell,
      request_dropped: &request_dropped,
    };
    let mut doors = MemberDoors::new(
      &mut turn.ledger,
      &turn.claims,
      way,
      &turn.filed,
      DoorState {
        heartbeat: &heartbeat,
        beat: &beat,
        stop: &turn.doors.stop,
        closed: &mut closed,
        vacated: &vacated,
        dropped: &dropped,
        request: &request_cell,
        services: &services,
        request_dropped: &request_dropped,
      },
    );
    let mut polled_body = false;
    let body = core::future::poll_fn(|cx| {
      if !polled_body {
        polled_body = true;
        let mut req = Request::<TestSvc>::new(Priority::Batch, TrackedReq::plain(1));
        assert!(Doors::<u64, u64>::poll_request(&mut doors, cx, &mut req).is_pending());
        Doors::<u64, u64>::request_dropped(&doors);
        drop(req);
        return Poll::Pending;
      }
      Poll::Ready(())
    });
    let mut call = core::pin::pin!(crate::park::in_call(
      cleanup.heartbeat(),
      cleanup.beat(),
      || cleanup.run(|_| {}),
      body,
    ));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(core::future::Future::poll(call.as_mut(), &mut cx).is_pending());
    assert!(!request_cell.has_parked());
    assert_eq!(
      *seen_in_cleanup.lock().unwrap(),
      Some((Activity::Requesting, false)),
      "cleanup must run under Requesting with door bit clear"
    );
    let reading = heartbeat.read();
    assert_eq!(reading.activity, Activity::Working);
    assert!(!reading.door);
  }
}

#[test]
fn a_request_is_withdrawn_where_its_door_goes() {
  use crate::requests::Request;

  let log = Log::default();
  let below = Below::new(8, &log);
  let mut turn = by_hand(&[7], &log);
  let ctrl = ScriptedControl::new();
  ctrl.ready.store(true, Ordering::SeqCst);
  turn.doors.services = services_with(&ctrl);
  let cell = filled(&below);
  {
    let mut doors = doors_of(&mut turn, &cell, Waker::noop());
    let cx = &mut Context::from_waker(Waker::noop());
    let mut req = Request::<TestSvc>::new(Priority::Batch, TrackedReq::plain(1));
    assert!(Doors::<u64, u64>::poll_request(&mut doors, cx, &mut req).is_pending());
    assert_eq!(*ctrl.sent.lock().unwrap(), [1]);
    Doors::<u64, u64>::request_dropped(&doors);
    drop(req);
    // The body's poll goes on, and may run for long: its service reads the request withdrawn now.
    assert_eq!(ctrl.withdrawn.load(Ordering::SeqCst), 1);
    assert_eq!(ctrl.reply_dropped.load(Ordering::SeqCst), 0);
    assert!(doors.caught().is_empty());
  }
  // What the reply holds of a caller's waits for the member's own cleanup, behind the poll.
  assert!(turn.doors.request.has_parked());
}

/// Shared harness for hand-polling the shipped [`task_loop`] future directly with a counting waker.
struct HandTask {
  tx: Tx,
  facts_rx: futures_channel::mpsc::UnboundedReceiver<Fact>,
  words: Arc<Words>,
  downstream: Arc<DownstreamCell<Edge<u64>, u64>>,
  request: Arc<crate::requests::GenRequestCell>,
  _record_token: crate::record::Counted,
}

fn hand_task<B>(
  member: Member,
  resolved: &Resolved<Priority>,
  below: &Below<u64>,
  build: B,
) -> (
  core::pin::Pin<Box<dyn Future<Output = ()> + Send>>,
  HandTask,
)
where
  B: AsyncBuild,
  B::State: AsyncWork<Item = Item, Output = u64, Answer = u64, Fault = &'static str, Stream = ()>,
  B::Error: fmt::Display + Send + 'static,
{
  hand_task_over(member, resolved, below, ServiceCell::empty(), |_| build)
}

/// [`hand_task`], over a team's `services`, with a build that `build` makes from the generation's
/// words: so that its body reads its own heartbeat, as its supervisor would.
fn hand_task_over<B>(
  member: Member,
  resolved: &Resolved<Priority>,
  below: &Below<u64>,
  services: ServiceCell,
  build: impl FnOnce(&Arc<Words>) -> B,
) -> (
  core::pin::Pin<Box<dyn Future<Output = ()> + Send>>,
  HandTask,
)
where
  B: AsyncBuild,
  B::State: AsyncWork<Item = Item, Output = u64, Answer = u64, Fault = &'static str, Stream = ()>,
  B::Error: fmt::Display + Send + 'static,
{
  let (tx, rx): (Tx, Rx) =
    fairlane::channel(resolved.bands().clone()).expect("resolved channel builds");
  let (record, record_token) = Record::new();
  let member_waker = MemberWaker::task();
  let waker = Waker::from(Arc::clone(&member_waker));
  let words = Arc::new(Words::new(waker));
  let receiver = Arc::new(ReceiverCell::new());
  assert!(receiver.fill(rx).is_ok());
  let downstream = Arc::new(DownstreamCell::new());
  assert!(downstream.fill(below.edge(), &mut Vec::new()).is_ok());
  let request = Arc::new(crate::requests::GenRequestCell::new());
  let build = build(&words);
  let (facts_tx, facts_rx) = futures_channel::mpsc::unbounded();
  let exit_guard = ExitGuard::new(
    facts_tx.clone(),
    member,
    MemberKind::Task,
    Arc::clone(&words),
  );
  let shares = Shares {
    claims: Arc::new(Claims::new()),
    downstream: Arc::clone(&downstream),
    request: Arc::clone(&request),
    services: Arc::new(services),
    quarantine: Arc::new(Quarantine::new(8)),
    suspects: Box::new(tx.clone()),
    flusher: Waker::noop().clone(),
    late: Arc::new(LateMarks::new()),
    lends: Arc::new(LateLends::new()),
    record,
    fingerprint,
  };
  let args = TaskArgs::<_, PooledIntake<_, _, _, _>, _> {
    member,
    label: Utf8Bytes::from_static(LABEL),
    words: Arc::clone(&words),
    member_waker,
    seed: PooledSeed {
      receiver,
      caps: Arc::new(Caps::new(resolved)),
    },
    shares,
    facts: facts_tx,
    exit_guard,
    observer: Arc::new(()),
    build: Arc::new(build),
    launch_error: None,
  };
  let task = Box::pin(task_loop::<
    agnostic_lite::tokio::TokioRuntime,
    _,
    Works<_>,
    _,
    _,
  >(args));
  (
    task,
    HandTask {
      tx,
      facts_rx,
      words,
      downstream,
      request,
      _record_token: record_token,
    },
  )
}

fn enqueue_hand_item(tx: &Tx, id: u64, log: &Log) -> Arc<Stub> {
  let (ticket, stub) = Ticket::new(id, log);
  let permit = tx
    .try_reserve(Band::Work(Priority::Batch))
    .expect("batch lane has room");
  assert!(pooled::send(permit, Envelope::new(Item::new(id), ticket)).is_ok());
  stub
}

#[test]
fn p28_a_task_yields_after_built_and_after_each_recovered() {
  struct CountingWork {
    calls: Arc<AtomicUsize>,
  }

  impl AsyncWork for CountingWork {
    type Item = Item;
    type Output = u64;
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    fn work(
      &mut self,
      _stream: &mut (),
      turn: &mut AsyncTurn<'_, Self>,
    ) -> impl Future<Output = Result<(), Fault<&'static str>>> + Send {
      self.calls.fetch_add(1, Ordering::SeqCst);
      for (at, item) in turn.items().iter().enumerate() {
        assert!(turn.answer(at, item.id).is_ok());
      }
      core::future::ready(Ok(()))
    }
  }

  struct CountingBuild {
    calls: Arc<AtomicUsize>,
  }

  impl AsyncBuild for CountingBuild {
    type State = CountingWork;
    type Error = &'static str;

    fn build(
      &self,
      _member: Member,
    ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
      let calls = Arc::clone(&self.calls);
      core::future::ready(Ok(CountingWork { calls }))
    }
  }

  let log = Log::default();
  let below = Below::new(8, &log);
  let resolved = fixtures::resolved(1, 1);
  // Generation 1 triggers `Fact::Recovered` after its first `Ok(())` turn.
  let member = Member::new(MemberIndex::new(0), Generation::new(1));
  let calls = Arc::new(AtomicUsize::new(0));
  let (mut task, mut hand) = hand_task(
    member,
    &resolved,
    &below,
    CountingBuild {
      calls: Arc::clone(&calls),
    },
  );
  let stub1 = enqueue_hand_item(&hand.tx, 1, &log);
  let stub2 = enqueue_hand_item(&hand.tx, 2, &log);

  let (counter, waker) = Counter::waker();
  let mut cx = Context::from_waker(&waker);

  // Poll 1: builds state, sends `Fact::Built`, and yields before calling the body.
  assert!(task.as_mut().poll(&mut cx).is_pending());
  assert_eq!(hand.facts_rx.try_recv().ok(), Some(Fact::Built(member)));
  assert_eq!(counter.wakes(), 1);
  assert_eq!(
    calls.load(Ordering::SeqCst),
    0,
    "poll that sends Built must yield before calling the body"
  );

  // Poll 2: enlists, takes and answers item 1, sends `Fact::Recovered`, and yields before item 2.
  assert!(task.as_mut().poll(&mut cx).is_pending());
  assert_eq!(
    hand.facts_rx.try_recv().ok(),
    Some(Fact::Recovered {
      member,
      stage: Stage::Work,
    })
  );
  assert_eq!(counter.wakes(), 2);
  assert_eq!(
    calls.load(Ordering::SeqCst),
    1,
    "poll that sends Recovered must yield before taking the next item"
  );
  assert_eq!(stub1.outcome(), Some(Ok(1)));
  assert_eq!(stub2.outcome(), None);

  // Poll 3: takes and answers item 2, then parks on the empty queue.
  assert!(task.as_mut().poll(&mut cx).is_pending());
  assert_eq!(calls.load(Ordering::SeqCst), 2);
  assert_eq!(stub2.outcome(), Some(Ok(2)));

  // Close the channel and poll to clean exit.
  assert!(hand.tx.close());
  assert!(task.as_mut().poll(&mut cx).is_ready());
  assert_eq!(
    hand.facts_rx.try_recv().ok(),
    Some(Fact::Exited {
      member,
      stopping: Stopping::Graceful,
    })
  );
}

#[test]
fn p28_a_task_takes_work_a_bounded_number_of_times_in_one_poll() {
  struct FastWork {
    calls: Arc<AtomicUsize>,
  }

  impl AsyncWork for FastWork {
    type Item = Item;
    type Output = u64;
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    fn work(
      &mut self,
      _stream: &mut (),
      turn: &mut AsyncTurn<'_, Self>,
    ) -> impl Future<Output = Result<(), Fault<&'static str>>> + Send {
      self.calls.fetch_add(1, Ordering::SeqCst);
      for (at, item) in turn.items().iter().enumerate() {
        assert!(turn.answer(at, item.id).is_ok());
      }
      core::future::ready(Ok(()))
    }
  }

  struct FastBuild {
    calls: Arc<AtomicUsize>,
  }

  impl AsyncBuild for FastBuild {
    type State = FastWork;
    type Error = &'static str;

    fn build(
      &self,
      _member: Member,
    ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
      let calls = Arc::clone(&self.calls);
      core::future::ready(Ok(FastWork { calls }))
    }
  }

  let log = Log::default();
  let below = Below::new(8, &log);
  let one = NonZeroUsize::new(1).expect("non-zero");
  let cap = NonZeroUsize::new(1024).expect("non-zero");
  let team = TeamOptions::new(LABEL, Width::Fixed(one), Limit::Unlimited, Limit::Unlimited);
  let lanes = fairlane::Options::<Priority>::from_fn(|_| fairlane::LaneOptions::new(cap));
  let resolved = pooled::Options::new(team, lanes)
    .with_batch(Priority::Batch, one)
    .resolve(&crate::Machine::with_cores(one))
    .expect("options resolve");

  let member = Member::new(MemberIndex::new(0), Generation::new(0));
  let calls = Arc::new(AtomicUsize::new(0));
  let (mut task, mut hand) = hand_task(
    member,
    &resolved,
    &below,
    FastBuild {
      calls: Arc::clone(&calls),
    },
  );
  let mut stubs = Vec::with_capacity(1000);
  for id in 1..=1000u64 {
    stubs.push((id, enqueue_hand_item(&hand.tx, id, &log)));
  }

  let (counter, waker) = Counter::waker();
  let mut cx = Context::from_waker(&waker);

  // Poll 1: builds and yields.
  assert!(task.as_mut().poll(&mut cx).is_pending());
  assert_eq!(hand.facts_rx.try_recv().ok(), Some(Fact::Built(member)));
  assert_eq!(calls.load(Ordering::SeqCst), 0);

  let mut work_polls = 0usize;
  while calls.load(Ordering::SeqCst) < 1000 {
    let before = calls.load(Ordering::SeqCst);
    assert!(task.as_mut().poll(&mut cx).is_pending());
    let after = calls.load(Ordering::SeqCst);
    let worked = after - before;
    assert!(
      worked <= TAKES_PER_POLL,
      "one poll took {worked} times, exceeding TAKES_PER_POLL ({TAKES_PER_POLL})"
    );
    assert!(worked > 0, "poll made no progress with items still queued");
    work_polls += 1;
    assert!(work_polls <= 100, "unexpectedly many polls for 1000 items");
  }

  assert!(work_polls >= 1000 / TAKES_PER_POLL);
  assert!(counter.wakes() >= work_polls);
  for (id, stub) in stubs {
    assert_eq!(stub.outcome(), Some(Ok(id)));
  }

  assert!(hand.tx.close());
  assert!(task.as_mut().poll(&mut cx).is_ready());
}

#[test]
fn p33_a_door_that_is_let_go_leaves_nothing_behind() {
  struct DropDoorWork {
    downstream: Arc<DownstreamCell<Edge<u64>, u64>>,
    words: Arc<Words>,
  }

  impl AsyncWork for DropDoorWork {
    type Item = Item;
    type Output = u64;
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    fn work(
      &mut self,
      _stream: &mut (),
      turn: &mut AsyncTurn<'_, Self>,
    ) -> impl Future<Output = Result<(), Fault<&'static str>>> + Send {
      let downstream = Arc::clone(&self.downstream);
      let words = Arc::clone(&self.words);
      async move {
        let mut dropped = false;
        poll_fn(|cx| {
          if !dropped {
            let mut emit = pin!(turn.emit(0, 70));
            assert!(
              emit.as_mut().poll(cx).is_pending(),
              "zero room below must leave emit pending"
            );
            // Letting go of the polled pending door here must clean up its parked wait between
            // polls of the body's future.
            dropped = true;
            return Poll::Pending;
          }
          assert!(
            !downstream.is_parked(),
            "cell must read no wait parked on the body's next poll"
          );
          assert_eq!(words.heartbeat().read().activity, Activity::Working);
          let id = turn.items()[0].id;
          assert!(turn.answer(0, id).is_ok());
          Poll::Ready(Ok(()))
        })
        .await
      }
    }
  }

  struct DropDoorBuild {
    downstream: Arc<DownstreamCell<Edge<u64>, u64>>,
    words: Arc<Mutex<Option<Arc<Words>>>>,
  }

  impl AsyncBuild for DropDoorBuild {
    type State = DropDoorWork;
    type Error = &'static str;

    fn build(
      &self,
      _member: Member,
    ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
      let downstream = Arc::clone(&self.downstream);
      let words = lock(&self.words)
        .clone()
        .expect("words initialized before polling task");
      core::future::ready(Ok(DropDoorWork { downstream, words }))
    }
  }

  let log = Log::default();
  let below = Below::new(0, &log);
  let resolved = fixtures::resolved(1, 1);
  let member = Member::new(MemberIndex::new(0), Generation::new(0));
  let shared_words = Arc::new(Mutex::new(None));

  let (tx, rx): (Tx, Rx) =
    fairlane::channel(resolved.bands().clone()).expect("resolved channel builds");
  let (record, _record_token) = Record::new();
  let member_waker = MemberWaker::task();
  let waker = Waker::from(Arc::clone(&member_waker));
  let words = Arc::new(Words::new(waker));
  *lock(&shared_words) = Some(Arc::clone(&words));
  let receiver = Arc::new(ReceiverCell::new());
  assert!(receiver.fill(rx).is_ok());
  let downstream = Arc::new(DownstreamCell::new());
  assert!(downstream.fill(below.edge(), &mut Vec::new()).is_ok());
  let (facts_tx, mut facts_rx) = futures_channel::mpsc::unbounded();
  let exit_guard = ExitGuard::new(
    facts_tx.clone(),
    member,
    MemberKind::Task,
    Arc::clone(&words),
  );
  let shares = Shares {
    claims: Arc::new(Claims::new()),
    downstream: Arc::clone(&downstream),
    request: Arc::new(crate::requests::RequestCell::new()),
    services: Arc::new(ServiceCell::empty()),
    quarantine: Arc::new(Quarantine::new(8)),
    suspects: Box::new(tx.clone()),
    flusher: Waker::noop().clone(),
    late: Arc::new(LateMarks::new()),
    lends: Arc::new(LateLends::new()),
    record,
    fingerprint,
  };
  let args = TaskArgs::<_, PooledIntake<_, _, _, _>, _> {
    member,
    label: Utf8Bytes::from_static(LABEL),
    words: Arc::clone(&words),
    member_waker,
    seed: PooledSeed {
      receiver,
      caps: Arc::new(Caps::new(&resolved)),
    },
    shares,
    facts: facts_tx,
    exit_guard,
    observer: Arc::new(()),
    build: Arc::new(DropDoorBuild {
      downstream: Arc::clone(&downstream),
      words: shared_words,
    }),
    launch_error: None,
  };
  let mut task = pin!(task_loop::<
    agnostic_lite::tokio::TokioRuntime,
    _,
    Works<_>,
    _,
    _,
  >(args));
  let stub1 = enqueue_hand_item(&tx, 1, &log);

  let (_, rt_waker) = Counter::waker();
  let mut cx = Context::from_waker(&rt_waker);

  // Poll 1: builds and yields.
  assert!(task.as_mut().poll(&mut cx).is_pending());
  assert_eq!(facts_rx.try_recv().ok(), Some(Fact::Built(member)));

  // Poll 2: takes item 1, polls `turn.emit` to Pending, drops the door, and yields Pending.
  // Between polls, `park::in_call` must replace the parked clone and write `Working`.
  assert!(task.as_mut().poll(&mut cx).is_pending());
  assert!(
    !downstream.is_parked(),
    "a let-go door must leave no parked wait in the downstream cell"
  );
  let reading = words.heartbeat().read();
  assert_eq!(reading.activity, Activity::Working);
  assert!(!reading.door);
  assert_eq!(below.clones(), 1);

  // Poll 3: body finishes and answers item 1.
  assert!(task.as_mut().poll(&mut cx).is_pending());
  assert_eq!(stub1.outcome(), Some(Ok(1)));

  assert!(tx.close());
  assert!(task.as_mut().poll(&mut cx).is_ready());
}

#[test]
fn a_fenced_generation_neither_starts_nor_repolls_its_build() {
  struct NoopWork;
  impl AsyncWork for NoopWork {
    type Item = Item;
    type Output = u64;
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    async fn work(
      &mut self,
      _stream: &mut (),
      _turn: &mut AsyncTurn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      Ok(())
    }
  }

  struct PendingBuildFuture {
    polls: Arc<AtomicUsize>,
    dropped: Arc<AtomicBool>,
  }

  impl Future for PendingBuildFuture {
    type Output = Result<NoopWork, Unbuilt<&'static str>>;

    fn poll(self: core::pin::Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
      self.polls.fetch_add(1, Ordering::SeqCst);
      Poll::Pending
    }
  }

  impl Drop for PendingBuildFuture {
    fn drop(&mut self) {
      self.dropped.store(true, Ordering::SeqCst);
    }
  }

  struct CountingPendingBuild {
    calls: Arc<AtomicUsize>,
    polls: Arc<AtomicUsize>,
    dropped: Arc<AtomicBool>,
  }

  impl AsyncBuild for CountingPendingBuild {
    type State = NoopWork;
    type Error = &'static str;

    fn build(
      &self,
      _member: Member,
    ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
      self.calls.fetch_add(1, Ordering::SeqCst);
      PendingBuildFuture {
        polls: Arc::clone(&self.polls),
        dropped: Arc::clone(&self.dropped),
      }
    }
  }

  // Case 1: fenced before the task's first poll -> build factory is never called.
  {
    let log = Log::default();
    let below = Below::new(0, &log);
    let resolved = fixtures::resolved(1, 1);
    let member = Member::new(MemberIndex::new(0), Generation::new(0));
    let (tx, rx): (Tx, Rx) =
      fairlane::channel(resolved.bands().clone()).expect("resolved channel builds");
    let (record, _token) = Record::new();
    let member_waker = MemberWaker::task();
    let waker = Waker::from(Arc::clone(&member_waker));
    let words = Arc::new(Words::new(waker));
    let receiver = Arc::new(ReceiverCell::new());
    assert!(receiver.fill(rx).is_ok());
    let downstream = Arc::new(DownstreamCell::new());
    assert!(downstream.fill(below.edge(), &mut Vec::new()).is_ok());
    let (facts_tx, mut facts_rx) = futures_channel::mpsc::unbounded();
    let exit_guard = ExitGuard::new(
      facts_tx.clone(),
      member,
      MemberKind::Task,
      Arc::clone(&words),
    );
    let calls = Arc::new(AtomicUsize::new(0));
    let polls = Arc::new(AtomicUsize::new(0));
    let dropped = Arc::new(AtomicBool::new(false));
    let shares = Shares {
      claims: Arc::new(Claims::new()),
      downstream,
      request: Arc::new(crate::requests::RequestCell::new()),
      services: Arc::new(ServiceCell::empty()),
      quarantine: Arc::new(Quarantine::new(8)),
      suspects: Box::new(tx),
      flusher: Waker::noop().clone(),
      late: Arc::new(LateMarks::new()),
      lends: Arc::new(LateLends::new()),
      record,
      fingerprint,
    };
    let args = TaskArgs::<_, PooledIntake<_, _, _, _>, _> {
      member,
      label: Utf8Bytes::from_static(LABEL),
      words: Arc::clone(&words),
      member_waker,
      seed: PooledSeed {
        receiver,
        caps: Arc::new(Caps::new(&resolved)),
      },
      shares,
      facts: facts_tx,
      exit_guard,
      observer: Arc::new(()),
      build: Arc::new(CountingPendingBuild {
        calls: Arc::clone(&calls),
        polls: Arc::clone(&polls),
        dropped: Arc::clone(&dropped),
      }),
      launch_error: None,
    };
    let mut task = pin!(task_loop::<
      agnostic_lite::tokio::TokioRuntime,
      _,
      Works<_>,
      _,
      _,
    >(args));
    let (_, rt_waker) = Counter::waker();
    let mut cx = Context::from_waker(&rt_waker);

    assert!(words.heartbeat().fence(crate::heartbeat::Reading::BUILD));
    assert!(task.as_mut().poll(&mut cx).is_ready());
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(polls.load(Ordering::SeqCst), 0);
    assert_eq!(facts_rx.try_recv().ok(), Some(Fact::Crashed(member)));
  }

  // Case 2: fenced while build future is Pending -> build future is dropped without repolling.
  {
    let log = Log::default();
    let below = Below::new(0, &log);
    let resolved = fixtures::resolved(1, 1);
    let member = Member::new(MemberIndex::new(0), Generation::new(0));
    let (tx, rx): (Tx, Rx) =
      fairlane::channel(resolved.bands().clone()).expect("resolved channel builds");
    let (record, _token) = Record::new();
    let member_waker = MemberWaker::task();
    let waker = Waker::from(Arc::clone(&member_waker));
    let words = Arc::new(Words::new(waker));
    let receiver = Arc::new(ReceiverCell::new());
    assert!(receiver.fill(rx).is_ok());
    let downstream = Arc::new(DownstreamCell::new());
    assert!(downstream.fill(below.edge(), &mut Vec::new()).is_ok());
    let (facts_tx, mut facts_rx) = futures_channel::mpsc::unbounded();
    let exit_guard = ExitGuard::new(
      facts_tx.clone(),
      member,
      MemberKind::Task,
      Arc::clone(&words),
    );
    let calls = Arc::new(AtomicUsize::new(0));
    let polls = Arc::new(AtomicUsize::new(0));
    let dropped = Arc::new(AtomicBool::new(false));
    let shares = Shares {
      claims: Arc::new(Claims::new()),
      downstream,
      request: Arc::new(crate::requests::RequestCell::new()),
      services: Arc::new(ServiceCell::empty()),
      quarantine: Arc::new(Quarantine::new(8)),
      suspects: Box::new(tx),
      flusher: Waker::noop().clone(),
      late: Arc::new(LateMarks::new()),
      lends: Arc::new(LateLends::new()),
      record,
      fingerprint,
    };
    let args = TaskArgs::<_, PooledIntake<_, _, _, _>, _> {
      member,
      label: Utf8Bytes::from_static(LABEL),
      words: Arc::clone(&words),
      member_waker,
      seed: PooledSeed {
        receiver,
        caps: Arc::new(Caps::new(&resolved)),
      },
      shares,
      facts: facts_tx,
      exit_guard,
      observer: Arc::new(()),
      build: Arc::new(CountingPendingBuild {
        calls: Arc::clone(&calls),
        polls: Arc::clone(&polls),
        dropped: Arc::clone(&dropped),
      }),
      launch_error: None,
    };
    let mut task = pin!(task_loop::<
      agnostic_lite::tokio::TokioRuntime,
      _,
      Works<_>,
      _,
      _,
    >(args));
    let (_, rt_waker) = Counter::waker();
    let mut cx = Context::from_waker(&rt_waker);

    assert!(task.as_mut().poll(&mut cx).is_pending());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(polls.load(Ordering::SeqCst), 1);
    assert!(!dropped.load(Ordering::SeqCst));

    assert!(words.heartbeat().fence(crate::heartbeat::Reading::BUILD));
    assert!(task.as_mut().poll(&mut cx).is_ready());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(polls.load(Ordering::SeqCst), 1);
    assert!(dropped.load(Ordering::SeqCst));
    assert_eq!(facts_rx.try_recv().ok(), Some(Fact::Crashed(member)));
  }
}

#[test]
fn a_request_stops_between_every_write_and_act() {
  use crate::{RequestError, requests::Request};

  let cx = &mut Context::from_waker(Waker::noop());

  // For each cancellation kind (stop raised, or heartbeat fenced), verify cancellation landing
  // between each write and its act prevents the service call from running.
  for fence in [false, true] {
    // 1. Between Begin (Requesting write) and StartReserve: reserve must not start.
    {
      let log = Log::default();
      let below = Below::new(8, &log);
      let mut turn = by_hand(&[7], &log);
      let ctrl = ScriptedControl::new();
      ctrl.ready.store(true, Ordering::SeqCst);
      *ctrl.answer.lock().unwrap() = Some(Ok(11));
      turn.doors.services = services_with(&ctrl);
      let cell = filled(&below);
      let mut req = Request::<TestSvc>::new(Priority::Batch, TrackedReq::plain(1));
      {
        let mut doors = doors_of(&mut turn, &cell, Waker::noop());
        assert!(matches!(
          Doors::<u64, u64>::request_step(&mut doors, cx, &mut req),
          Stepped::Go
        ));
      }
      if fence {
        assert!(turn.doors.heartbeat.fence(turn.doors.heartbeat.read()));
      } else {
        turn.doors.stop.raise(&mut Vec::new());
      }
      {
        let mut doors = doors_of(&mut turn, &cell, Waker::noop());
        assert!(Doors::<u64, u64>::poll_request(&mut doors, cx, &mut req).is_ready());
      }
      assert_eq!(ctrl.started.load(Ordering::SeqCst), 0);
      assert!(ctrl.sent.lock().unwrap().is_empty());
      assert!(matches!(
        req.take_answer(),
        Err(RequestError::Unanswered(Unanswered::Withdrawn))
      ));
    }

    // 2. Between ReserveWrite and PollReserve with an immediately ready reserve: must not send.
    {
      let log = Log::default();
      let below = Below::new(8, &log);
      let mut turn = by_hand(&[7], &log);
      let ctrl = ScriptedControl::new();
      ctrl.ready.store(true, Ordering::SeqCst);
      *ctrl.answer.lock().unwrap() = Some(Ok(22));
      turn.doors.services = services_with(&ctrl);
      let cell = filled(&below);
      let mut req = Request::<TestSvc>::new(Priority::Batch, TrackedReq::plain(2));
      // Step 1: Begin (writes Requesting)
      // Step 2: StartReserve (starts and parks reserve, sets ReserveWrite)
      // Step 3: ReserveWrite (writes fresh Requesting, sets PollReserve)
      {
        let mut doors = doors_of(&mut turn, &cell, Waker::noop());
        assert!(matches!(
          Doors::<u64, u64>::request_step(&mut doors, cx, &mut req),
          Stepped::Go
        ));
      }
      let count_after_begin = turn.doors.heartbeat.read().count;
      {
        let mut doors = doors_of(&mut turn, &cell, Waker::noop());
        assert!(matches!(
          Doors::<u64, u64>::request_step(&mut doors, cx, &mut req),
          Stepped::Go
        ));
        assert!(matches!(
          Doors::<u64, u64>::request_step(&mut doors, cx, &mut req),
          Stepped::Go
        ));
      }
      assert_eq!(
        turn.doors.heartbeat.read().count,
        count_after_begin + 1,
        "ReserveWrite performs a fresh Requesting CAS before PollReserve"
      );
      if fence {
        assert!(turn.doors.heartbeat.fence(turn.doors.heartbeat.read()));
      } else {
        turn.doors.stop.raise(&mut Vec::new());
      }
      {
        let mut doors = doors_of(&mut turn, &cell, Waker::noop());
        assert!(Doors::<u64, u64>::poll_request(&mut doors, cx, &mut req).is_ready());
      }
      assert_eq!(ctrl.started.load(Ordering::SeqCst), 1);
      assert_eq!(ctrl.released.load(Ordering::SeqCst), 1);
      assert!(
        ctrl.sent.lock().unwrap().is_empty(),
        "a stopped or fenced member must not send a request"
      );
      assert!(!turn.doors.request.has_parked());
      assert!(matches!(
        req.take_answer(),
        Err(RequestError::Unanswered(Unanswered::Withdrawn))
      ));
    }

    // 3. Between ReplyWrite and PollReply with an immediately ready reply: must withdraw.
    {
      let log = Log::default();
      let below = Below::new(8, &log);
      let mut turn = by_hand(&[7], &log);
      let ctrl = ScriptedControl::new();
      ctrl.ready.store(true, Ordering::SeqCst);
      *ctrl.answer.lock().unwrap() = Some(Ok(33));
      turn.doors.services = services_with(&ctrl);
      let cell = filled(&below);
      let mut req = Request::<TestSvc>::new(Priority::Batch, TrackedReq::plain(3));
      // Steps 1-4: Begin -> StartReserve -> ReserveWrite -> PollReserve (sends and parks reply)
      // Step 5: ReplyWrite (fresh Requesting CAS, sets PollReply)
      {
        let mut doors = doors_of(&mut turn, &cell, Waker::noop());
        for _ in 0..4 {
          assert!(matches!(
            Doors::<u64, u64>::request_step(&mut doors, cx, &mut req),
            Stepped::Go
          ));
        }
      }
      assert_eq!(*ctrl.sent.lock().unwrap(), [3]);
      let count_before_reply_write = turn.doors.heartbeat.read().count;
      {
        let mut doors = doors_of(&mut turn, &cell, Waker::noop());
        assert!(matches!(
          Doors::<u64, u64>::request_step(&mut doors, cx, &mut req),
          Stepped::Go
        ));
      }
      assert_eq!(
        turn.doors.heartbeat.read().count,
        count_before_reply_write + 1,
        "ReplyWrite performs a fresh Requesting CAS before PollReply"
      );
      if fence {
        assert!(turn.doors.heartbeat.fence(turn.doors.heartbeat.read()));
      } else {
        turn.doors.stop.raise(&mut Vec::new());
      }
      {
        let mut doors = doors_of(&mut turn, &cell, Waker::noop());
        assert!(Doors::<u64, u64>::poll_request(&mut doors, cx, &mut req).is_ready());
      }
      assert_eq!(ctrl.reply_dropped.load(Ordering::SeqCst), 1);
      assert!(!turn.doors.request.has_parked());
      assert!(matches!(
        req.take_answer(),
        Err(RequestError::Unanswered(Unanswered::Withdrawn))
      ));
    }

    // 4. After pass_on empties the cell, restarting must go through a fresh Requesting CAS.
    {
      let log = Log::default();
      let below = Below::new(8, &log);
      let mut turn = by_hand(&[7], &log);
      let ctrl = ScriptedControl::new();
      turn.doors.services = services_with(&ctrl);
      let cell = filled(&below);
      let mut req = Request::<TestSvc>::new(Priority::Batch, TrackedReq::plain(4));
      {
        let mut doors = doors_of(&mut turn, &cell, Waker::noop());
        assert!(Doors::<u64, u64>::poll_request(&mut doors, cx, &mut req).is_pending());
      }
      assert!(turn.doors.request.pass_on(&mut Vec::new()));
      // Resume: ReserveWrite -> PollReserve (sees Nothing, sets StartReserveWrite).
      {
        let mut doors = doors_of(&mut turn, &cell, Waker::noop());
        assert!(matches!(
          Doors::<u64, u64>::request_step(&mut doors, cx, &mut req),
          Stepped::Go
        ));
        assert!(matches!(
          Doors::<u64, u64>::request_step(&mut doors, cx, &mut req),
          Stepped::Go
        ));
      }
      if fence {
        assert!(turn.doors.heartbeat.fence(turn.doors.heartbeat.read()));
      } else {
        turn.doors.stop.raise(&mut Vec::new());
      }
      {
        let mut doors = doors_of(&mut turn, &cell, Waker::noop());
        assert!(Doors::<u64, u64>::poll_request(&mut doors, cx, &mut req).is_ready());
      }
      assert_eq!(
        ctrl.started.load(Ordering::SeqCst),
        1,
        "must not restart a reserve after stop or fence"
      );
      assert!(matches!(
        req.take_answer(),
        Err(RequestError::Unanswered(Unanswered::Withdrawn))
      ));
    }
  }
}

#[test]
fn a_same_poll_request_replacement_cleans_stale_under_requesting_without_door_bit() {
  use crate::{RequestError, requests::Request};

  let cx = &mut Context::from_waker(Waker::noop());
  let log = Log::default();
  let below = Below::new(8, &log);
  let mut turn = by_hand(&[7], &log);
  let cell = filled(&below);
  let heartbeat = Arc::new(Heartbeat::new());
  let beat = Beat::new();
  assert!(
    heartbeat
      .set(&beat, Activity::Working, Some(Stage::Work), true, false)
      .is_ok()
  );

  let ctrl = ScriptedControl::new();
  let seen_at_release = Arc::new(Mutex::new(None));
  let seen_at_start = Arc::new(Mutex::new(Vec::new()));
  {
    let heartbeat = Arc::clone(&heartbeat);
    let seen = Arc::clone(&seen_at_release);
    *ctrl.on_release.lock().unwrap() = Some(Box::new(move || {
      let reading = heartbeat.read();
      *seen.lock().unwrap() = Some((reading.activity, reading.door, reading.count));
    }));
  }
  {
    let heartbeat = Arc::clone(&heartbeat);
    let seen = Arc::clone(&seen_at_start);
    *ctrl.on_start.lock().unwrap() = Some(Box::new(move || {
      let reading = heartbeat.read();
      seen
        .lock()
        .unwrap()
        .push((reading.activity, reading.door, reading.count));
    }));
  }
  let services = services_with(&ctrl);
  let request_cell = crate::requests::GenRequestCell::new();
  let mut closed = [false; 2];
  let vacated = AtomicBool::new(false);
  let dropped = AtomicBool::new(false);
  let request_dropped = AtomicBool::new(false);
  let mut doors = MemberDoors::new(
    &mut turn.ledger,
    &turn.claims,
    Downward {
      cell: &cell,
      late: &turn.late,
      flusher: Waker::noop(),
      record: &turn.record,
      by: None,
    },
    &turn.filed,
    DoorState {
      heartbeat: &heartbeat,
      beat: &beat,
      stop: &turn.doors.stop,
      closed: &mut closed,
      vacated: &vacated,
      dropped: &dropped,
      request: &request_cell,
      services: &services,
      request_dropped: &request_dropped,
    },
  );

  // Park first request and drop it inside the same poll.
  let mut req1 = Request::<TestSvc>::new(Priority::Batch, TrackedReq::plain(1));
  assert!(Doors::<u64, u64>::poll_request(&mut doors, cx, &mut req1).is_pending());
  Doors::<u64, u64>::request_dropped(&doors);
  drop(req1);

  // An immediate refusal on a successor writes zero heartbeats and preserves request_dropped.
  ctrl.refusing.store(true, Ordering::SeqCst);
  let before_refused = heartbeat.read();
  let mut refused_req = Request::<TestSvc>::new(Priority::Batch, TrackedReq::plain(2));
  assert!(Doors::<u64, u64>::poll_request(&mut doors, cx, &mut refused_req).is_ready());
  assert!(matches!(
    refused_req.take_answer(),
    Err(RequestError::Unanswered(Unanswered::Stopped(
      Stopping::Graceful
    )))
  ));
  assert_eq!(heartbeat.read(), before_refused);
  assert!(request_dropped.load(Ordering::Relaxed));
  assert!(seen_at_release.lock().unwrap().is_none());

  // Open the service and start a live successor in the same poll: stale eviction must run under
  // Requesting(door=false), restore Working(door=false), then write Requesting(door=true) before
  // starting the successor's reserve.
  ctrl.refusing.store(false, Ordering::SeqCst);
  let mut req2 = Request::<TestSvc>::new(Priority::Batch, TrackedReq::plain(3));
  assert!(Doors::<u64, u64>::poll_request(&mut doors, cx, &mut req2).is_pending());

  let (rel_act, rel_door, rel_count) = seen_at_release.lock().unwrap().expect("stale released");
  assert_eq!(rel_act, Activity::Requesting);
  assert!(!rel_door, "stale eviction runs with door bit clear");

  let starts = seen_at_start.lock().unwrap();
  assert_eq!(starts.len(), 2);
  let (start_act, start_door, start_count) = starts[1];
  assert_eq!(start_act, Activity::Requesting);
  assert!(start_door, "successor start runs with door bit set");
  assert!(
    start_count >= rel_count + 2,
    "Working restore and fresh Requesting CAS precede successor reserve start"
  );
  assert!(!request_dropped.load(Ordering::Relaxed));
}

#[test]
fn a_stopped_request_writes_requesting_before_stop_take_on_repoll() {
  use crate::{RequestError, requests::Request};

  let cx = &mut Context::from_waker(Waker::noop());

  // Check both parked Reserve and parked Reply when stop is raised between polls after another
  // door wrote Emitting(door=true).
  for reply_phase in [false, true] {
    let log = Log::default();
    let below = Below::new(0, &log);
    let mut turn = by_hand(&[7], &log);
    let cell = filled(&below);
    let heartbeat = Arc::new(Heartbeat::new());
    let beat = Beat::new();
    assert!(
      heartbeat
        .set(&beat, Activity::Working, Some(Stage::Work), true, false)
        .is_ok()
    );
    let ctrl = ScriptedControl::new();
    ctrl.ready.store(reply_phase, Ordering::SeqCst);
    let seen_at_release = Arc::new(Mutex::new(None));
    {
      let heartbeat = Arc::clone(&heartbeat);
      let seen = Arc::clone(&seen_at_release);
      *ctrl.on_release.lock().unwrap() = Some(Box::new(move || {
        let reading = heartbeat.read();
        *seen.lock().unwrap() = Some((reading.activity, reading.door));
      }));
    }
    let services = services_with(&ctrl);
    let request_cell = crate::requests::GenRequestCell::new();
    let stop = StopSignal::new(Waker::noop().clone());
    let mut closed = [false; 2];
    let vacated = AtomicBool::new(false);
    let dropped = AtomicBool::new(false);
    let request_dropped = AtomicBool::new(false);
    let mut doors = MemberDoors::new(
      &mut turn.ledger,
      &turn.claims,
      Downward {
        cell: &cell,
        late: &turn.late,
        flusher: Waker::noop(),
        record: &turn.record,
        by: None,
      },
      &turn.filed,
      DoorState {
        heartbeat: &heartbeat,
        beat: &beat,
        stop: &stop,
        closed: &mut closed,
        vacated: &vacated,
        dropped: &dropped,
        request: &request_cell,
        services: &services,
        request_dropped: &request_dropped,
      },
    );

    let mut req = Request::<TestSvc>::new(Priority::Batch, TrackedReq::plain(1));
    assert!(Doors::<u64, u64>::poll_request(&mut doors, cx, &mut req).is_pending());

    // Simulate a joined emit writing Emitting(door=true) before stop is raised.
    let mut emit = Emit::new(0, 70);
    assert!(doors.poll_emit(cx, &mut emit).is_pending());
    assert_eq!(heartbeat.read().activity, Activity::Emitting);
    assert!(heartbeat.read().door);

    stop.raise(&mut Vec::new());

    // Step 1 on repoll (ReserveWrite or ReplyWrite): writes Requesting(door=false) BEFORE StopTake.
    assert!(matches!(
      Doors::<u64, u64>::request_step(&mut doors, cx, &mut req),
      Stepped::Go
    ));
    let before_take = heartbeat.read();
    assert_eq!(before_take.activity, Activity::Requesting);
    assert!(!before_take.door);
    assert!(request_cell.has_parked());
    assert_eq!(ctrl.released.load(Ordering::SeqCst), 0);

    // Finish remaining stop steps: StopTake -> StopWrite -> StopDrop.
    assert!(Doors::<u64, u64>::poll_request(&mut doors, cx, &mut req).is_ready());
    assert!(matches!(
      req.take_answer(),
      Err(RequestError::Unanswered(Unanswered::Withdrawn))
    ));
    assert!(!request_cell.has_parked());
    if !reply_phase {
      assert_eq!(
        *seen_at_release.lock().unwrap(),
        Some((Activity::Requesting, false)),
        "reserve release on stop repoll must run under Requesting(door=false)"
      );
    } else {
      assert_eq!(ctrl.reply_dropped.load(Ordering::SeqCst), 1);
    }
    let final_reading = heartbeat.read();
    assert_eq!(final_reading.activity, Activity::Working);
    assert!(!final_reading.door);
  }
}

#[test]
fn a_stop_during_a_request_act_writes_requesting_without_door_before_stop_take() {
  use crate::{RequestError, requests::Request};

  let cx = &mut Context::from_waker(Waker::noop());

  // Stop raised inside start_reserve (during StartReserve act): after parking the reserve, the
  // next step routes through ReserveWrite, which writes Requesting(door=false) BEFORE StopTake
  // releases the reserve.
  {
    let log = Log::default();
    let below = Below::new(8, &log);
    let mut turn = by_hand(&[7], &log);
    let cell = filled(&below);
    let heartbeat = Arc::new(Heartbeat::new());
    let beat = Beat::new();
    assert!(
      heartbeat
        .set(&beat, Activity::Working, Some(Stage::Work), true, false)
        .is_ok()
    );
    let ctrl = ScriptedControl::new();
    let stop = Arc::new(StopSignal::new(Waker::noop().clone()));
    {
      let stop = Arc::clone(&stop);
      *ctrl.on_start.lock().unwrap() = Some(Box::new(move || {
        stop.raise(&mut Vec::new());
      }));
    }
    let seen_at_release = Arc::new(Mutex::new(None));
    {
      let heartbeat = Arc::clone(&heartbeat);
      let seen = Arc::clone(&seen_at_release);
      *ctrl.on_release.lock().unwrap() = Some(Box::new(move || {
        let reading = heartbeat.read();
        *seen.lock().unwrap() = Some((reading.activity, reading.door));
      }));
    }
    let services = services_with(&ctrl);
    let request_cell = crate::requests::GenRequestCell::new();
    let mut closed = [false; 2];
    let vacated = AtomicBool::new(false);
    let dropped = AtomicBool::new(false);
    let request_dropped = AtomicBool::new(false);
    let mut doors = MemberDoors::new(
      &mut turn.ledger,
      &turn.claims,
      Downward {
        cell: &cell,
        late: &turn.late,
        flusher: Waker::noop(),
        record: &turn.record,
        by: None,
      },
      &turn.filed,
      DoorState {
        heartbeat: &heartbeat,
        beat: &beat,
        stop: &stop,
        closed: &mut closed,
        vacated: &vacated,
        dropped: &dropped,
        request: &request_cell,
        services: &services,
        request_dropped: &request_dropped,
      },
    );

    let mut req = Request::<TestSvc>::new(Priority::Batch, TrackedReq::plain(1));
    assert!(Doors::<u64, u64>::poll_request(&mut doors, cx, &mut req).is_ready());
    assert!(matches!(
      req.take_answer(),
      Err(RequestError::Unanswered(Unanswered::Withdrawn))
    ));
    assert_eq!(
      *seen_at_release.lock().unwrap(),
      Some((Activity::Requesting, false)),
      "stop raised during StartReserve must write Requesting(door=false) before StopTake"
    );
    assert!(ctrl.sent.lock().unwrap().is_empty());
  }
}

#[test]
fn cleanup_cleans_waiter_only_emit_under_emitting_without_door_beside_live_request() {
  use crate::requests::Request;

  let cx = &mut Context::from_waker(Waker::noop());

  // Check both flush-only waiter and refill-only waiter dropped while a live request is parked.
  for refill_only in [false, true] {
    let log = Log::default();
    let below = Below::new(8, &log);
    let mut turn = by_hand(&[7], &log);
    let cell = filled(&below);
    let heartbeat = Arc::new(Heartbeat::new());
    let beat = Beat::new();
    assert!(
      heartbeat
        .set(&beat, Activity::Working, Some(Stage::Work), true, false)
        .is_ok()
    );
    let ctrl = ScriptedControl::new();
    ctrl.ready.store(true, Ordering::SeqCst);
    let services = services_with(&ctrl);
    let request_cell = crate::requests::GenRequestCell::new();
    let mut closed = [false; 2];
    let vacated = AtomicBool::new(false);
    let dropped = AtomicBool::new(false);
    let request_dropped = AtomicBool::new(false);

    let seen_at_waiter_drop = Arc::new(Mutex::new(None));
    let waiter = DropsWith::waker({
      let heartbeat = Arc::clone(&heartbeat);
      let seen = Arc::clone(&seen_at_waiter_drop);
      move || {
        let reading = heartbeat.read();
        *seen.lock().unwrap() = Some((reading.activity, reading.door));
      }
    });
    let Taken::Held((clone, None)) = cell.take(None) else {
      panic!("clone rests in cell");
    };
    if refill_only {
      drop(clone);
      assert!(cell.vacate(&turn.late).is_ok());
      assert!(matches!(
        cell.look(&waiter, &mut Vec::new()),
        Ok(crate::cell::Looked::Empty)
      ));
      drop(waiter);
    } else {
      assert!(
        cell
          .put_flushed(clone, None, Some(waiter), &turn.late)
          .is_ok()
      );
    }
    assert!(!cell.is_parked());
    assert!(cell.has_waiter());

    let way = Downward {
      cell: &cell,
      late: &turn.late,
      flusher: Waker::noop(),
      record: &turn.record,
      by: None,
    };
    let cleanup = Cleanup {
      heartbeat: &heartbeat,
      beat: &beat,
      way,
      dropped: &dropped,
      vacated: &vacated,
      request: &request_cell,
      request_dropped: &request_dropped,
    };
    {
      let mut doors = MemberDoors::new(
        &mut turn.ledger,
        &turn.claims,
        way,
        &turn.filed,
        DoorState {
          heartbeat: &heartbeat,
          beat: &beat,
          stop: &turn.doors.stop,
          closed: &mut closed,
          vacated: &vacated,
          dropped: &dropped,
          request: &request_cell,
          services: &services,
          request_dropped: &request_dropped,
        },
      );
      Doors::<u64, u64>::door_dropped(&doors);
      let mut req = Request::<TestSvc>::new(Priority::Batch, TrackedReq::plain(1));
      assert!(Doors::<u64, u64>::poll_request(&mut doors, cx, &mut req).is_pending());
      assert!(request_cell.has_parked());
      assert_eq!(heartbeat.read().activity, Activity::Requesting);
      assert!(heartbeat.read().door);
    }
    assert!(cleanup.run(|_| {}).is_ok());
    assert!(!cell.has_waiter());
    assert_eq!(
      *seen_at_waiter_drop.lock().unwrap(),
      Some((Activity::Emitting, false)),
      "dropped flush/refill waiter must be detached and dropped under Emitting(door=false)"
    );
    let reading = heartbeat.read();
    assert_eq!(reading.activity, Activity::Requesting);
    assert!(reading.door);
  }
}

#[test]
fn a_caught_door_unwind_flushes_and_releases_panics_before_pending() {
  struct KindRecorder(Arc<Mutex<Vec<CallbackKind>>>);
  impl Observer for KindRecorder {
    fn observe(&self, event: &Event) {
      if let Event::CallbackPanicked(panicked) = event {
        lock(&self.0).push(panicked.call());
      }
    }
  }

  struct CatchDoorUnwindWork;
  impl AsyncWork for CatchDoorUnwindWork {
    type Item = Item;
    type Output = u64;
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    async fn work(
      &mut self,
      _stream: &mut (),
      turn: &mut AsyncTurn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      {
        let mut emit = core::pin::pin!(turn.emit(0, 70));
        let (_, first) = Counter::waker();
        assert!(
          emit
            .as_mut()
            .poll(&mut Context::from_waker(&first))
            .is_pending()
        );
        let (_, second) = Counter::waker();
        crate::cell::tests::panic_at_the_next_clone();
        let caught = std::panic::catch_unwind(AssertUnwindSafe(|| {
          let _ = emit.as_mut().poll(&mut Context::from_waker(&second));
        }));
        assert!(caught.is_err(), "waker clone panic must reach the body");
      }
      // Stay Pending indefinitely after catching the unwind so `Lending::drop` has not run.
      core::future::pending::<()>().await;
      Ok(())
    }
  }

  struct CatchDoorUnwindBuild;
  impl AsyncBuild for CatchDoorUnwindBuild {
    type State = CatchDoorUnwindWork;
    type Error = &'static str;

    fn build(
      &self,
      _member: Member,
    ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
      core::future::ready(Ok(CatchDoorUnwindWork))
    }
  }

  let log = Log::default();
  let below = Below::new(0, &log);
  let resolved = fixtures::resolved(1, 1);
  let member = Member::new(MemberIndex::new(0), Generation::new(0));
  let kinds = Arc::new(Mutex::new(Vec::<CallbackKind>::new()));

  let (tx, rx): (Tx, Rx) =
    fairlane::channel(resolved.bands().clone()).expect("resolved channel builds");
  let (record, _token) = Record::new();
  let member_waker = MemberWaker::task();
  let waker = Waker::from(Arc::clone(&member_waker));
  let words = Arc::new(Words::new(waker));
  let receiver = Arc::new(ReceiverCell::new());
  assert!(receiver.fill(rx).is_ok());
  let downstream = Arc::new(DownstreamCell::new());
  assert!(downstream.fill(below.edge(), &mut Vec::new()).is_ok());
  let (facts_tx, mut facts_rx) = futures_channel::mpsc::unbounded();
  let exit_guard = ExitGuard::new(
    facts_tx.clone(),
    member,
    MemberKind::Task,
    Arc::clone(&words),
  );
  let shares = Shares {
    claims: Arc::new(Claims::new()),
    downstream,
    request: Arc::new(crate::requests::RequestCell::new()),
    services: Arc::new(ServiceCell::empty()),
    quarantine: Arc::new(Quarantine::new(8)),
    suspects: Box::new(tx.clone()),
    flusher: Waker::noop().clone(),
    late: Arc::new(LateMarks::new()),
    lends: Arc::new(LateLends::new()),
    record,
    fingerprint,
  };
  let args = TaskArgs::<_, PooledIntake<_, _, _, _>, _> {
    member,
    label: Utf8Bytes::from_static(LABEL),
    words,
    member_waker,
    seed: PooledSeed {
      receiver,
      caps: Arc::new(Caps::new(&resolved)),
    },
    shares,
    facts: facts_tx,
    exit_guard,
    observer: Arc::new(KindRecorder(Arc::clone(&kinds))),
    build: Arc::new(CatchDoorUnwindBuild),
    launch_error: None,
  };
  let mut task = pin!(task_loop::<
    agnostic_lite::tokio::TokioRuntime,
    _,
    Works<_>,
    _,
    _,
  >(args));
  let stub1 = enqueue_hand_item(&tx, 1, &log);
  stub1.panic_in_settle();

  let (_, rt_waker) = Counter::waker();
  let mut cx = Context::from_waker(&rt_waker);

  // Poll 1: builds and yields.
  assert!(task.as_mut().poll(&mut cx).is_pending());
  assert_eq!(facts_rx.try_recv().ok(), Some(Fact::Built(member)));

  // Poll 2: door unwinds on waker clone after `give_up` catches `Settle`; body catches it and
  // stays Pending. The `Settle` panic must already be forwarded to the observer.
  assert!(task.as_mut().poll(&mut cx).is_pending());
  assert!(
    lock(&kinds).contains(&CallbackKind::Settle),
    "caught door panic must be flushed on unwind before the call parks: {:?}",
    *lock(&kinds)
  );
  assert_eq!(
    stub1.outcome(),
    Some(Err(Unanswered::Displaced(Displacement::Undelivered)))
  );
}

/// Which door a law's body opens.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Opened {
  Emit,
  Request,
}

impl Opened {
  const BOTH: [Self; 2] = [Self::Emit, Self::Request];

  /// The other door.
  const fn other(self) -> Self {
    match self {
      Self::Emit => Self::Request,
      Self::Request => Self::Emit,
    }
  }

  /// The activity of its wait.
  const fn waits(self) -> Activity {
    match self {
      Self::Emit => Activity::Emitting,
      Self::Request => Activity::Requesting,
    }
  }
}

/// A door of a law's body, whatever it opens.
type Door<'d> = core::pin::Pin<Box<dyn Future<Output = ()> + Send + 'd>>;

/// Opens the door `opens` of `turn`, unpolled.
fn open<'d>(turn: &'d mut AsyncTurn<'_, DoorBody>, opens: Opened) -> Door<'d> {
  match opens {
    Opened::Emit => Box::pin(async move {
      let _ = turn.emit(0, 70).await;
    }),
    Opened::Request => Box::pin(async move {
      let _ = turn
        .request(TestSvc, Priority::Batch, TrackedReq::plain(1))
        .await;
    }),
  }
}

/// One poll of `door`, which stays pending, inside the body's own poll.
async fn poll_once(door: &mut Door<'_>) {
  poll_fn(|cx| {
    assert!(door.as_mut().poll(cx).is_pending(), "the door waits");
    Poll::Ready(())
  })
  .await;
}

/// What a law's body does with its doors. Each [`rest`] ends one poll of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Script {
  /// It polls its door in two polls, the second time after a branch of its own, and then leaves it
  /// open and unpolled.
  Leave,
  /// It lets one door go in the poll that polled it, and another in a poll that did not.
  LetGo,
  /// Its supervisor fences it, and it then lets its door go in the same poll.
  FencedLetGo,
  /// It lets its door go, and polls the other one in the same poll.
  Follow,
}

/// A body that reads its own heartbeat inside its polls, where a branch of its own could hang.
struct DoorBody {
  script: Script,
  opens: Opened,
  words: Arc<Words>,
  seen: Arc<Mutex<Vec<Reading>>>,
}

impl DoorBody {
  /// What a sample would read now, inside this poll.
  fn look(&self) {
    lock(&self.seen).push(self.words.heartbeat().read());
  }
}

impl crate::Calls<TestSvc> for DoorBody {}

impl AsyncWork for DoorBody {
  type Item = Item;
  type Output = u64;
  type Answer = u64;
  type Fault = &'static str;
  type Stream = ();

  async fn work(
    &mut self,
    _stream: &mut (),
    turn: &mut AsyncTurn<'_, Self>,
  ) -> Result<(), Fault<Self::Fault>> {
    let mut door = open(turn, self.opens);
    poll_once(&mut door).await;
    match self.script {
      Script::Leave => {
        self.look();
        rest().await;
        self.look();
        poll_once(&mut door).await;
        self.look();
        loop {
          rest().await;
          self.look();
        }
      }
      Script::LetGo => {
        drop(door);
        self.look();
        rest().await;
        let mut door = open(turn, self.opens);
        poll_once(&mut door).await;
        rest().await;
        drop(door);
        self.look();
      }
      Script::FencedLetGo => {
        self.look();
        let heartbeat = self.words.heartbeat();
        assert!(heartbeat.fence(heartbeat.read()));
        drop(door);
        self.look();
      }
      Script::Follow => {
        drop(door);
        let mut door = open(turn, self.opens.other());
        poll_once(&mut door).await;
        core::future::pending::<()>().await;
      }
    }
    core::future::pending::<()>().await;
    Ok(())
  }
}

/// Builds a [`DoorBody`].
struct DoorBuild {
  script: Script,
  opens: Opened,
  words: Arc<Words>,
  seen: Arc<Mutex<Vec<Reading>>>,
}

impl AsyncBuild for DoorBuild {
  type State = DoorBody;
  type Error = &'static str;

  fn build(
    &self,
    _member: Member,
  ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
    core::future::ready(Ok(DoorBody {
      script: self.script,
      opens: self.opens,
      words: Arc::clone(&self.words),
      seen: Arc::clone(&self.seen),
    }))
  }
}

/// One task over a [`DoorBody`], polled by hand: its state is built, and its next poll calls the
/// body with one item. There is no room below, and its service grants none unless `ctrl` says so.
struct DoorLaw {
  task: core::pin::Pin<Box<dyn Future<Output = ()> + Send>>,
  hand: HandTask,
  seen: Arc<Mutex<Vec<Reading>>>,
  below: Below<u64>,
}

impl DoorLaw {
  fn new(script: Script, opens: Opened, ctrl: &Arc<ScriptedControl>) -> Self {
    let log = Log::default();
    let below = Below::new(0, &log);
    let seen = Arc::new(Mutex::new(Vec::new()));
    let (task, hand) = hand_task_over(
      member(),
      &fixtures::resolved(1, 1),
      &below,
      services_with(ctrl),
      |words| DoorBuild {
        script,
        opens,
        words: Arc::clone(words),
        seen: Arc::clone(&seen),
      },
    );
    let _ = enqueue_hand_item(&hand.tx, 1, &log);
    let mut law = Self {
      task,
      hand,
      seen,
      below,
    };
    assert!(law.poll().is_pending());
    assert_eq!(
      law.hand.facts_rx.try_recv().ok(),
      Some(Fact::Built(member()))
    );
    law
  }

  /// One poll of the task.
  fn poll(&mut self) -> Poll<()> {
    self
      .task
      .as_mut()
      .poll(&mut Context::from_waker(Waker::noop()))
  }

  /// What a sample reads between two polls.
  fn heartbeat(&self) -> Reading {
    self.hand.words.heartbeat().read()
  }

  /// What the body read inside its polls since the last call.
  fn seen(&self) -> Vec<Reading> {
    mem::take(&mut *lock(&self.seen))
  }

  /// The driver's pass of the wait that `opens` left parked.
  fn pass_on(&self, opens: Opened) {
    let mut caught = Vec::new();
    match opens {
      Opened::Emit => {
        let passed = self
          .hand
          .downstream
          .pass_on(self.below.edge(), &mut caught)
          .is_ok();
        assert!(passed);
      }
      Opened::Request => assert!(self.hand.request.pass_on(&mut caught)),
    }
    assert!(caught.is_empty());
  }
}

/// Whether a fence on `reading`, set while the member stands inside a poll, blames the item: what
/// becomes of a body whose own branch hangs where it read that heartbeat.
fn a_hang_there_is_blamed(reading: Reading) -> bool {
  let (kind, stage, blames) = supervisor::blame(reading, Standing::InPoll);
  assert_eq!(kind, LossKind::Stalled);
  assert_eq!(
    stage,
    blames.then_some(Stage::Work),
    "a blamed stall is counted on its stage, and a wait's on none"
  );
  blames
}

#[test]
fn inside_a_call_a_poll_is_the_bodys_until_it_polls_its_door() {
  for opens in Opened::BOTH {
    let ctrl = ScriptedControl::new();
    let mut law = DoorLaw::new(Script::Leave, opens, &ctrl);
    assert!(law.poll().is_pending());
    law.seen();
    assert_eq!(law.heartbeat().activity, opens.waits(), "{opens:?}");

    // The next poll runs a branch of the body's own first, and then polls the door again.
    assert!(law.poll().is_pending());
    let [before, after] = law.seen()[..] else {
      panic!("the body looks before its door's poll, and after it");
    };
    // The wait still rests in its cell, and says nothing of who runs now.
    assert_eq!(before.activity, Activity::Working, "{opens:?}");
    assert!(before.call && before.door, "{opens:?}: {before:?}");
    assert!(a_hang_there_is_blamed(before), "{opens:?}");
    // Once the door was polled, and stays pending, the rest of that poll reads its wait.
    assert_eq!(after.activity, opens.waits(), "{opens:?}");
    assert!(after.call && after.door, "{opens:?}: {after:?}");
    assert!(!a_hang_there_is_blamed(after), "{opens:?}");
    assert_eq!(
      law.heartbeat(),
      after,
      "{opens:?}: the poll's end writes nothing"
    );
  }
}

#[test]
fn a_door_left_unpolled_reads_as_open_and_unattended() {
  for opens in Opened::BOTH {
    let ctrl = ScriptedControl::new();
    let mut law = DoorLaw::new(Script::Leave, opens, &ctrl);
    assert!(law.poll().is_pending());
    assert!(law.poll().is_pending());
    assert_eq!(law.heartbeat().activity, opens.waits(), "{opens:?}");

    // A poll that leaves the door unpolled leaves the body's word, with the door bit.
    assert!(law.poll().is_pending());
    let left = law.heartbeat();
    assert_eq!(left.activity, Activity::Working, "{opens:?}");
    assert!(left.call && left.door, "{opens:?}: {left:?}");
    assert_eq!(law.seen().last(), Some(&left), "{opens:?}");

    // The driver passes the unattended wait on. The door is open still, in every later poll that
    // leaves it unpolled: so a fence on a parked member blames nobody.
    law.pass_on(opens);
    for _ in 0..2 {
      assert!(law.poll().is_pending());
      let passed = law.heartbeat();
      assert_eq!(passed.activity, Activity::Working, "{opens:?}");
      assert!(passed.call && passed.door, "{opens:?}: {passed:?}");
      assert_eq!(
        supervisor::blame(passed, Standing::Parked),
        (LossKind::Stalled, None, false),
        "{opens:?}"
      );
    }
  }
}

#[test]
fn a_door_let_go_inside_a_poll_leaves_the_rest_of_it_to_the_body() {
  for opens in Opened::BOTH {
    let ctrl = ScriptedControl::new();
    let mut law = DoorLaw::new(Script::LetGo, opens, &ctrl);
    // Let go in the poll that polled it; then in a poll that did not.
    for polls in [1, 2] {
      for _ in 0..polls {
        assert!(law.poll().is_pending());
      }
      let [let_go] = law.seen()[..] else {
        panic!("the body looks once after each door it lets go");
      };
      assert_eq!(let_go.activity, Activity::Working, "{opens:?}");
      assert!(let_go.call && !let_go.door, "{opens:?}: {let_go:?}");
      assert!(a_hang_there_is_blamed(let_go), "{opens:?}");
      let end = law.heartbeat();
      assert_eq!(end.activity, Activity::Working, "{opens:?}");
      assert!(end.call && !end.door, "{opens:?}: {end:?}");
      assert!(!law.hand.downstream.is_parked());
      assert!(!law.hand.request.has_parked());
    }
  }
}

#[test]
fn a_door_let_go_after_the_fence_writes_nothing() {
  for opens in Opened::BOTH {
    let ctrl = ScriptedControl::new();
    let mut law = DoorLaw::new(Script::FencedLetGo, opens, &ctrl);
    assert!(
      law.poll().is_ready(),
      "{opens:?}: the poll's end meets the fence"
    );
    let [fenced, let_go] = law.seen()[..] else {
      panic!("the body looks before its fence, and after its door is let go");
    };
    assert_eq!(fenced.activity, opens.waits(), "{opens:?}");
    assert_eq!(let_go, fenced, "{opens:?}");
    assert_eq!(law.heartbeat(), fenced, "{opens:?}");
    assert_eq!(
      law.hand.facts_rx.try_recv().ok(),
      Some(Fact::Crashed(member())),
      "{opens:?}"
    );
  }
}

#[test]
fn a_door_polled_after_one_let_go_keeps_its_word() {
  for (opens, reply) in [
    (Opened::Emit, false),
    (Opened::Emit, true),
    (Opened::Request, false),
    (Opened::Request, true),
  ] {
    let ctrl = ScriptedControl::new();
    // With room in the service's lane the request is sent, and waits for its reply.
    ctrl.ready.store(reply, Ordering::SeqCst);
    let mut law = DoorLaw::new(Script::Follow, opens, &ctrl);
    assert!(law.poll().is_pending());
    let reading = law.heartbeat();
    assert_eq!(
      reading.activity,
      opens.other().waits(),
      "{opens:?}, {reply}"
    );
    assert!(reading.call && reading.door, "{opens:?}, {reply}");
    // The first door's wait is gone, and the second's rests.
    assert_eq!(
      law.hand.downstream.is_parked(),
      opens == Opened::Request,
      "{opens:?}, {reply}"
    );
    assert_eq!(
      law.hand.request.has_parked(),
      opens == Opened::Emit,
      "{opens:?}, {reply}"
    );
  }
}

/// A turn lends one door at a time, so two are open at once only where a body leaks one. The one
/// that answers then ends the wait's word, and the leaked wait in its cell brings it back to
/// nobody: the poll reads as the body's.
#[test]
fn a_door_that_answers_beside_a_leaked_one_leaves_the_poll_to_the_body() {
  use crate::requests::Request;

  for leaked in Opened::BOTH {
    let log = Log::default();
    let below = Below::new(if leaked == Opened::Emit { 0 } else { 8 }, &log);
    let mut turn = by_hand(&[7], &log);
    let cell = filled(&below);
    let heartbeat = Heartbeat::new();
    let beat = Beat::new();
    assert!(
      heartbeat
        .set(&beat, Activity::Working, Some(Stage::Work), true, false)
        .is_ok()
    );
    let ctrl = ScriptedControl::new();
    if leaked == Opened::Emit {
      ctrl.ready.store(true, Ordering::SeqCst);
      *lock(&ctrl.answer) = Some(Ok(77));
    }
    let services = services_with(&ctrl);
    let request_cell = crate::requests::GenRequestCell::new();
    let mut closed = [false; 2];
    let vacated = AtomicBool::new(false);
    let dropped = AtomicBool::new(false);
    let request_dropped = AtomicBool::new(false);
    let way = Downward {
      cell: &cell,
      late: &turn.late,
      flusher: Waker::noop(),
      record: &turn.record,
      by: None,
    };
    let cleanup = Cleanup {
      heartbeat: &heartbeat,
      beat: &beat,
      way,
      dropped: &dropped,
      vacated: &vacated,
      request: &request_cell,
      request_dropped: &request_dropped,
    };
    let mut doors = MemberDoors::new(
      &mut turn.ledger,
      &turn.claims,
      way,
      &turn.filed,
      DoorState {
        heartbeat: &heartbeat,
        beat: &beat,
        stop: &turn.doors.stop,
        closed: &mut closed,
        vacated: &vacated,
        dropped: &dropped,
        request: &request_cell,
        services: &services,
        request_dropped: &request_dropped,
      },
    );
    // Neither door is told to be let go: to its turn, the one left pending is leaked.
    let mut emit = Emit::new(0, 70);
    let mut request = Request::<TestSvc>::new(Priority::Batch, TrackedReq::plain(1));
    let body = poll_fn(|cx| {
      if leaked == Opened::Emit {
        assert!(doors.poll_emit(cx, &mut emit).is_pending());
        assert!(Doors::<u64, u64>::poll_request(&mut doors, cx, &mut request).is_ready());
      } else {
        assert!(Doors::<u64, u64>::poll_request(&mut doors, cx, &mut request).is_pending());
        assert!(matches!(
          doors.poll_emit(cx, &mut emit),
          Poll::Ready(Ok(()))
        ));
      }
      Poll::<()>::Pending
    });
    {
      let mut call = pin!(crate::park::in_call(
        cleanup.heartbeat(),
        cleanup.beat(),
        || cleanup.run(|_| {}),
        body,
      ));
      let mut cx = Context::from_waker(Waker::noop());
      assert!(call.as_mut().poll(&mut cx).is_pending());
    }
    assert_eq!(cell.is_parked(), leaked == Opened::Emit);
    assert_eq!(request_cell.has_parked(), leaked == Opened::Request);
    let reading = heartbeat.read();
    assert_eq!(reading.activity, Activity::Working, "{leaked:?}");
    assert!(reading.call && !reading.door, "{leaked:?}: {reading:?}");
  }
}

#[test]
fn a_lend_after_the_finish_settles_every_claim_before_it_lets_an_origin_go() {
  let settling = Settling::default();
  let cell = DownstreamCell::<(), Watched>::new();
  let late = LateMarks::new();
  let record = record();
  let lends = LateLends::new();
  assert!(lends.close().is_empty());
  let mut guards: Vec<_> = (0..2).map(|_| Guarded::new(settling.claim())).collect();
  let mut caught = Vec::new();
  hand_back(
    Downward {
      cell: &cell,
      late: &late,
      flusher: Waker::noop(),
      record: &record,
      by: None,
    },
    &lends,
    &mut guards,
    &Unanswered::Stopped(Stopping::Aborting),
    &mut caught,
  );
  assert!(guards.is_empty());
  assert!(caught.is_empty());
  assert_eq!(settling.drops(), [("origin", 2), ("origin", 2)]);
}

#[test]
fn a_fatal_fault_is_let_go_once_every_claim_it_left_is_settled() {
  type Sent = Banded<Item, CountsSettled, Priority>;

  let resolved = fixtures::resolved(1, 4);
  let (tx, rx): (
    fairlane::Sender<Sent, Band<Priority>>,
    fairlane::Receiver<Sent, Band<Priority>>,
  ) = fairlane::channel(resolved.bands().clone()).expect("a resolved team's channel is made");
  let settling = Settling::default();
  for id in 1..=2 {
    let permit = tx
      .try_reserve(Band::Work(Priority::Batch))
      .expect("the batch lane has room");
    let envelope = Envelope::new(Item::new(id), settling.claim());
    assert!(pooled::send(permit, envelope).is_ok());
  }
  let mut batch = Vec::new();
  assert_eq!(rx.try_recv_many(&mut batch, resolved.quota()), Ok(2));
  // Closed once the items are taken: each that the loss asks again is handed back, and displaced.
  assert!(tx.close());
  let cell = Arc::new(DownstreamCell::<(), Watched>::new());
  assert!(cell.fill((), &mut Vec::new()).is_ok());
  let shares = Shares {
    claims: Arc::new(Claims::new()),
    downstream: cell,
    request: Arc::new(crate::requests::GenRequestCell::new()),
    services: Arc::new(ServiceCell::empty()),
    quarantine: Arc::new(Quarantine::new(8)),
    suspects: Box::new(tx.clone()),
    flusher: Waker::noop().clone(),
    late: Arc::new(LateMarks::new()),
    lends: Arc::new(LateLends::new()),
    record: record(),
    fingerprint,
  };
  let mut hands: Hands<Item, CountsSettled, (), Infallible> =
    Hands::new(member(), Utf8Bytes::from(LABEL), shares);
  assert_eq!(hands.lend(|into| open_batch(&mut batch, into)), Lent::Turn);
  hands.begin();
  assert!(matches!(
    hands.run(&Heartbeat::new(), &Beat::new()),
    Ran::Call
  ));

  hands.conclude(Ended::returned(Err(Fault::Fatal(settling.watch("fault")))));
  let (ran, _) = finish(&mut hands);
  assert_eq!(ran, ["More", "More", "DropState", "Report", "Exit"]);
  let faults: Vec<_> = settling
    .drops()
    .into_iter()
    .filter(|&(name, _)| name == "fault")
    .collect();
  assert_eq!(faults, [("fault", 2)]);
}

#[test]
fn a_fact_is_sent_before_a_caught_payload_is_let_go() {
  /// A payload that reads, as it is dropped, the fact its supervisor would find.
  struct Reads {
    facts: Arc<Mutex<futures_channel::mpsc::UnboundedReceiver<Fact>>>,
    seen: Arc<Mutex<Option<Fact>>>,
  }

  impl Drop for Reads {
    fn drop(&mut self) {
      *lock(&self.seen) = lock(&self.facts).try_recv().ok();
    }
  }

  let (facts_tx, facts_rx) = futures_channel::mpsc::unbounded();
  let seen = Arc::new(Mutex::new(None));
  let payload = Box::new(Reads {
    facts: Arc::new(Mutex::new(facts_rx)),
    seen: Arc::clone(&seen),
  });
  let mut outbox = Outbox {
    facts: vec![Fact::Built(member())],
    caught: vec![Caught::new(CallbackKind::Drop, payload)],
    defects: Vec::new(),
  };
  let observer: Arc<dyn Observer> = Arc::new(());
  flush_outbox(&mut outbox, &Held::new(facts_tx), &Held::new(observer));
  assert_eq!(*lock(&seen), Some(Fact::Built(member())));
}

#[test]
fn a_member_that_met_a_closed_lane_sends_in_another() {
  let log = Log::default();
  let below = Below::new(8, &log);
  below.close_lane(Priority::Interactive.index());
  let mut turn = by_hand_in(
    &[
      (Priority::Interactive, 7),
      (Priority::Batch, 8),
      (Priority::Interactive, 9),
    ],
    &log,
  );
  let stubs = [
    Arc::clone(&turn.stubs[0]),
    Arc::clone(&turn.stubs[1]),
    Arc::clone(&turn.stubs[2]),
  ];
  let cell = filled(&below);
  let cx = &mut Context::from_waker(Waker::noop());

  {
    let mut doors = doors_of(&mut turn, &cell, Waker::noop());
    assert!(matches!(
      doors.poll_emit(cx, &mut Emit::new(0, 70)),
      Poll::Ready(Err(EmitError::Closed(70)))
    ));
    assert!(matches!(
      doors.poll_emit(cx, &mut Emit::new(1, 80)),
      Poll::Ready(Ok(()))
    ));
    assert!(matches!(
      doors.poll_emit(cx, &mut Emit::new(2, 90)),
      Poll::Ready(Err(EmitError::Closed(90)))
    ));
    assert!(Doors::<u64, u64>::answer(&mut doors, 1, 8).is_ok());
  }

  assert_eq!(below.sent(), [(filing_in(8, Priority::Batch, 0), 80)]);
  assert_eq!(
    below.readies(),
    [
      (1, filing_in(7, Priority::Interactive, 0)),
      (1, filing_in(8, Priority::Batch, 0)),
    ]
  );
  assert_eq!(below.clones_made(), 1);
  assert_eq!(
    stubs[0].outcome(),
    Some(Err(Unanswered::Displaced(Displacement::Undelivered)))
  );
  assert_eq!(stubs[1].outcome(), Some(Ok(8)));
  assert_eq!(
    stubs[2].outcome(),
    Some(Err(Unanswered::Displaced(Displacement::Undelivered)))
  );
}

#[test]
fn a_refused_send_closes_its_lane_alone() {
  let log = Log::default();
  let below = Below::new(8, &log);
  below.refuse_next_send();
  let mut turn = by_hand_in(
    &[
      (Priority::Interactive, 7),
      (Priority::Batch, 8),
      (Priority::Interactive, 9),
    ],
    &log,
  );
  let stubs = [
    Arc::clone(&turn.stubs[0]),
    Arc::clone(&turn.stubs[1]),
    Arc::clone(&turn.stubs[2]),
  ];
  let cell = filled(&below);
  let cx = &mut Context::from_waker(Waker::noop());

  {
    let mut doors = doors_of(&mut turn, &cell, Waker::noop());
    assert!(matches!(
      doors.poll_emit(cx, &mut Emit::new(0, 70)),
      Poll::Ready(Err(EmitError::Closed(70)))
    ));
    assert!(matches!(
      doors.poll_emit(cx, &mut Emit::new(1, 80)),
      Poll::Ready(Ok(()))
    ));
    assert!(matches!(
      doors.poll_emit(cx, &mut Emit::new(2, 90)),
      Poll::Ready(Err(EmitError::Closed(90)))
    ));
    assert!(Doors::<u64, u64>::answer(&mut doors, 1, 8).is_ok());
  }

  assert_eq!(below.sent(), [(filing_in(8, Priority::Batch, 0), 80)]);
  assert_eq!(
    below.readies(),
    [
      (1, filing_in(7, Priority::Interactive, 0)),
      (1, filing_in(8, Priority::Batch, 0)),
    ]
  );
  assert_eq!(below.clones_made(), 1);
  assert_eq!(
    stubs[0].outcome(),
    Some(Err(Unanswered::Displaced(Displacement::Undelivered)))
  );
  assert_eq!(stubs[1].outcome(), Some(Ok(8)));
  assert_eq!(
    stubs[2].outcome(),
    Some(Err(Unanswered::Displaced(Displacement::Undelivered)))
  );
}

#[test]
fn a_closed_downstream_is_asked_once_for_each_lane() {
  let log = Log::default();
  let below = Below::new(8, &log);
  below.close();
  let mut turn = by_hand_in(
    &[
      (Priority::Interactive, 7),
      (Priority::Batch, 8),
      (Priority::Interactive, 9),
      (Priority::Batch, 10),
    ],
    &log,
  );
  let stubs: Vec<_> = turn.stubs.iter().map(Arc::clone).collect();
  let cell = filled(&below);
  let cx = &mut Context::from_waker(Waker::noop());

  {
    let mut doors = doors_of(&mut turn, &cell, Waker::noop());
    for (at, output) in [(0, 70), (1, 80), (2, 90), (3, 100)] {
      assert!(matches!(
        doors.poll_emit(cx, &mut Emit::new(at, output)),
        Poll::Ready(Err(EmitError::Closed(back))) if back == output
      ));
    }
  }

  assert!(below.sent().is_empty());
  for stub in &stubs {
    assert_eq!(
      stub.outcome(),
      Some(Err(Unanswered::Displaced(Displacement::Undelivered)))
    );
  }
  assert_eq!(
    below.readies(),
    [
      (1, filing_in(7, Priority::Interactive, 0)),
      (1, filing_in(8, Priority::Batch, 0)),
    ]
  );
}
