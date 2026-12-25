use core::cell::Cell;
use std::rc::Rc;

use super::*;
use crate::{
  Fate, OutcomeKind,
  cell::Owed,
  entry::{Ending, tests::at_the_count},
  fixtures::{
    Entry as Logged, Log, Ticket,
    keyed::{
      KeyedStream, KeyedTable, Rig, answers, filed, forget, lookup, of, parcels_gone, send,
      states_gone, story, table_of, told,
    },
    table::{A, lost},
  },
  keyed::{Movable, Pinned},
  lists::Look,
};

/// The key of most laws' stream.
const K: u8 = 1;

/// What becomes of a stream that nobody ended whole.
const GIVEN_UP: Fate = Fate::GivenUp(OutcomeKind::Displaced);

#[test]
fn a_table_that_goes_empties_its_lists() {
  let (late, lends) = (Arc::new(LateMarks::new()), Arc::new(LateLends::new()));
  let log = Log::default();
  let table = table_of::<Ticket, Movable>(2, None, &late, &lends, Waker::noop().clone());
  let mut caught = Vec::new();
  table.lists.open(A, Waker::noop().clone()).wake(&mut caught);
  let [picked, listed] = [1, 2].map(|key| {
    let stream = lookup::<Movable, _>(&table, of(key)).expect("the item has a stream");
    send::<Movable, _>(&stream, of(key), u64::from(key), &log)
  });
  let looked = table.lists.look(A);
  assert!(matches!(looked.look, Look::Unassigned(..)));
  drop(looked);
  assert_eq!((picked.outcome(), listed.outcome()), (None, None));

  drop(table);
  assert_eq!(picked.outcome(), Some(Err(Unanswered::Dropped)));
  assert_eq!(listed.outcome(), Some(Err(Unanswered::Dropped)));
}

/// Gives up `K`'s stream, as a caller's thread does.
fn give_up(table: &KeyedTable<Movable>) -> bool {
  let mut caught = Vec::new();
  let found = table.give_up(&StdArc::new(K), None, &mut caught);
  assert!(caught.is_empty());
  found
}

#[test]
fn a_callers_close_settles_and_drops_nothing() {
  let mut rig = Rig::<Movable>::new();
  let (_place, mut a) = rig.member(A);
  rig.item(of(K).on(A), 10);
  assert!(a.run(answers).is_none());
  rig.item(of(K), 11);
  rig.item(of(K), 12);
  drop(rig.round());
  assert!(!rig.flusher.words().is_raised());
  let before = rig.log.entries();
  forget();

  let table = &*rig.table;
  let (found, parcels, states) = std::thread::scope(|scope| {
    let caller = scope.spawn(|| (give_up(table), parcels_gone(), states_gone()));
    caller.join().expect("the caller's thread returns")
  });
  assert!(found);
  assert_eq!((parcels, states), (Vec::new(), 0));
  assert_eq!(rig.log.entries(), before);
  assert!(rig.flusher.words().is_raised());

  let lists = rig.round();
  let mut expected = told(&[
    (10, 0, OutcomeKind::Answered),
    (11, 1, OutcomeKind::Displaced),
    (12, 2, OutcomeKind::Displaced),
  ]);
  expected.push(Logged::Ended(GIVEN_UP, filed(10, 0)));
  assert_eq!(story(&rig.log), expected);
  // No payload goes inside a round: its task's guard lets each go.
  assert!(parcels_gone().is_empty());
  drop(lists);
  assert_eq!(parcels_gone(), [11, 12]);
  // The state is a member's to drop.
  assert_eq!(states_gone(), 0);
  assert!(a.run(answers).is_none());
  assert_eq!(states_gone(), 1);
}

/// `completes` ends a stream that rests, whose one item's mark was told, on a caller's thread: its
/// fate is owed to the late marks before the hold that counts the stream in is let go.
fn owed_inside_the_count(completes: impl FnOnce(&Rig<Movable>, &KeyedStream<Movable>)) {
  let mut rig = Rig::<Movable>::new();
  let (_place, mut a) = rig.member(A);
  let (stream, stub) = rig.item(of(K).under(1).on(A), 10);
  assert!(a.run(answers).is_none());
  assert_eq!(stub.outcome(), Some(Ok(10)));
  assert_eq!(rig.late.waiting(), 0);

  let seen = Rc::new(Cell::new(None));
  at_the_count({
    let (late, seen) = (Arc::clone(&rig.late), Rc::clone(&seen));
    move || seen.set(Some(late.waiting()))
  });
  completes(&rig, &stream);
  at_the_count(|| {});
  assert_eq!(seen.get(), Some(1));
  let mut owed = Vec::new();
  rig.late.drain(&mut owed);
  assert!(matches!(
    owed.as_slice(),
    [Owed::Ended(Ending { origin: 10, .. })]
  ));
}

#[test]
fn a_callers_fate_is_owed_in_the_hold_that_completes_it() {
  // The stream is given up.
  owed_inside_the_count(|rig, _| {
    let (key, scope) = (StdArc::new(K), StdArc::new(1));
    assert!(rig.table.give_up(&key, Some(&scope), &mut Vec::new()));
  });
  // Its scope is released.
  owed_inside_the_count(|rig, _| {
    let covered = rig.table.scopes().covered(|_| true);
    assert_eq!(rig.table.release(&covered, &mut Vec::new()), 1);
  });
  // A later scope comes to its key.
  owed_inside_the_count(|rig, stream| {
    let later = lookup::<Movable, _>(&rig.table, of(K).under(2)).expect("the next stream opens");
    assert_ne!(later.id(), stream.id());
  });
  // An item of it is refused at its send.
  owed_inside_the_count(|rig, stream| {
    let refused = Displacement::Withdrawn;
    rig.table.refused(stream.id(), refused, &mut Vec::new());
  });
}

#[test]
fn a_dropped_reserves_fate_is_owed_in_the_hold_that_completes_it() {
  // The reserve that would have ended the stream goes, behind its key's next stream.
  owed_inside_the_count(|rig, stream| {
    let last = lookup::<Movable, _>(&rig.table, of(K).under(1).ending()).expect("a last reserve");
    let next = lookup::<Movable, _>(&rig.table, of(K).under(1)).expect("the next stream opens");
    assert_eq!(last.id(), stream.id());
    assert_ne!(next.id(), stream.id());
    assert!(last.unsent(true));
    rig.table.dropped(last.id(), true, &mut Vec::new());
  });
}

/// What the table answered to a caller's `give_up` of `K`'s stream, whose run has not begun.
type NotRun = Deferred<StdArc<u8>, StdArc<u8>, KeyedStream<Pinned>>;

/// A caller gives `K`'s stream up, and stands between the table's answer and its run.
fn given_up_and_not_run(rig: &Rig<Pinned>) -> NotRun {
  let key = StdArc::new(K);
  let (kept, after) = rig.table.act(
    |streams| {
      let hash = streams.hasher().hash_one(&key);
      let (found, deferred) = streams.give_up(&key, hash, None);
      assert!(found);
      (deferred, Deferred::default())
    },
    Fates::Late,
    &mut Vec::new(),
  );
  drop(after);
  kept
}

/// The caller's run of what the table answered it. No fate comes back to it.
fn then_run(rig: &Rig<Pinned>, kept: NotRun) {
  let ((), after) = rig.table.act(|_| ((), kept), Fates::Late, &mut Vec::new());
  assert!(after.endings.is_empty());
}

#[test]
fn a_pinned_streams_fate_is_told_as_its_member_leaves() {
  let mut rig = Rig::<Pinned>::new();
  let (place, mut a) = rig.member(A);
  rig.item(of(K).on(A), 10);
  assert!(a.run(answers).is_none());
  // A graceful stop counts the stream in while it is open.
  rig.close();
  let kept = given_up_and_not_run(&rig);
  let mut expected = told(&[(10, 0, OutcomeKind::Answered)]);
  assert_eq!(story(&rig.log), expected);

  rig.reclaimer(&place, lost())();
  expected.push(Logged::Ended(GIVEN_UP, filed(10, 0)));
  assert_eq!(story(&rig.log), expected);

  then_run(&rig, kept);
  assert_eq!(rig.late.waiting(), 0);
  drop(rig.round());
  assert_eq!(story(&rig.log), expected);
}

#[test]
fn a_pinned_streams_fate_waits_for_its_total() {
  let mut rig = Rig::<Pinned>::new();
  let (place, mut a) = rig.member(A);
  rig.item(of(K).on(A), 10);
  assert!(a.run(answers).is_none());
  let kept = given_up_and_not_run(&rig);

  // Nobody has counted the stream in: its member's departure completes nothing.
  rig.reclaimer(&place, lost())();
  let mut expected = told(&[(10, 0, OutcomeKind::Answered)]);
  assert_eq!(story(&rig.log), expected);
  assert_eq!(rig.late.waiting(), 0);

  then_run(&rig, kept);
  assert_eq!(rig.late.waiting(), 1);
  drop(rig.round());
  expected.push(Logged::Ended(GIVEN_UP, filed(10, 0)));
  assert_eq!(story(&rig.log), expected);
}
