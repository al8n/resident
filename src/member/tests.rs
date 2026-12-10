use core::task::{Context, Poll, Waker};
use std::sync::Arc;

use fairlane::Lane;

use super::*;
use crate::{
  OutcomeKind, Priority,
  claim::Guarded,
  fixtures::{Below, Counter, Edge, Entry, Filing, Log, Stub, Ticket},
  ledger::{Action, TurnKind},
};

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

/// A fresh turn of the items `ids`, received at the batch lane's ordinals 0, 1, … and lent by
/// hand: its ledger, told that the turn began; its claims; what each item is filed under; and what
/// each ticket's test reads of it.
struct ByHand {
  ledger: Ledger,
  claims: Claims<Ticket>,
  filed: Vec<Filed<u64>>,
  stubs: Vec<Arc<Stub>>,
}

fn by_hand(ids: &[u64], log: &Log) -> ByHand {
  let mut ledger = Ledger::new(Member::new(MemberIndex::new(0), Generation::new(0)));
  let began = handle(
    &mut ledger,
    Input::Began {
      kind: TurnKind::Fresh,
      second: false,
      entries: vec![None; ids.len()],
    },
  );
  assert_eq!(began, [Action::Lend]);
  let mut guards = Vec::new();
  let mut filed = Vec::new();
  let mut stubs = Vec::new();
  for (ordinal, &id) in (0..).zip(ids) {
    let (ticket, stub) = Ticket::new(id, log);
    let (mut guard, origin) = Guarded::with_copy(ticket);
    guard.receive(Priority::Batch, ordinal);
    guards.push(guard);
    filed.push(Filed {
      origin,
      first: (batch_lane(), ordinal),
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
  }
}

/// The doors of `turn`, over `cell`, raising `flusher`.
fn doors_of<'t>(
  turn: &'t mut ByHand,
  cell: &'t DownstreamCell<Edge<u64>>,
  flusher: &'t Waker,
) -> MemberDoors<'t, Ticket, Edge<u64>> {
  MemberDoors::new(&mut turn.ledger, &turn.claims, cell, &turn.filed, flusher)
}

/// A downstream cell, filled with an edge of `below`.
fn filled(below: &Below<u64>) -> DownstreamCell<Edge<u64>> {
  let cell = DownstreamCell::new();
  assert!(cell.fill(below.edge()).is_ok());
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

  let clone = cell.close();
  assert!(clone.is_some());
  drop(clone);
  assert_eq!(below.clones(), 0);
  assert_eq!(below.permits(), 0);

  match doors.poll_emit(cx, &mut emit) {
    Poll::Ready(Err(EmitError::Stopping(output))) => assert_eq!(output, 70),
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
  let (_, flusher) = Counter::waker();
  let mut doors = doors_of(&mut turn, &cell, &flusher);
  let doors: &mut dyn Doors<u64, u64> = &mut doors;

  assert!(doors.answer(0, 7).is_ok());
  assert_eq!(stub.outcome(), Some(Ok(7)));
  let settled = (Mark::Settled, filing(7, 0));
  assert_eq!(below.marks().last(), Some(&settled));
  let flushes = below.flushes();
  assert_eq!(flushes.len(), 1);
  assert!(flushes[0].will_wake(&flusher));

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
  drop(cell.close());
  let mut doors = doors_of(&mut turn, &cell, Waker::noop());
  assert!(matches!(
    doors.poll_emit(cx, &mut Emit::new(0, 70)),
    Poll::Ready(Err(EmitError::Stopping(70)))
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
  assert!(cell.close().is_some());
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
  // The clone is back in its cell, with the word it came out with.
  assert_eq!(below.clones(), 1);
  assert!(matches!(cell.take(), Taken::Held((_, false))));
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
  assert!(cell.close().is_some());
}
