use core::{
  cell::RefCell,
  future::Future,
  pin::pin,
  sync::atomic::{AtomicBool, AtomicUsize, Ordering},
  task::{Context, Poll, Waker},
};
use std::{
  panic::{AssertUnwindSafe, catch_unwind, panic_any},
  rc::Rc,
  sync::Mutex,
  task::Wake,
};

use super::*;
use crate::{
  Activity, CallbackKind, Displacement, EmitError, Fate, Fault, LossKind, OutcomeKind,
  cell::Taken,
  fact::Fact,
  fixtures::{
    Crash, DropsWith, Entry as Logged, Filing, Standing as Said, keyed::Call, keyed::DEPTH,
    keyed::Rig, keyed::Worked, keyed::answers, keyed::as_a_state_goes, keyed::filed, keyed::lookup,
    keyed::of, keyed::room, keyed::send, keyed::states_gone, keyed::story,
    keyed::the_next_default_panics, keyed::told, table::A, table::B, table::at, table::lost,
  },
  heartbeat::Standing,
  keyed::{Movable, Pinned},
  lists::Look,
  member::{End, Mark},
  work::{Doors, Emit},
};

/// The key of most laws' stream.
const K: u8 = 1;
/// The key of another stream.
const J: u8 = 2;

/// What becomes of a stream that was given up, and none of whose items went unanswered before.
const GIVEN_UP: Fate = Fate::GivenUp(OutcomeKind::Displaced);

/// A body that gives the stream of the item `at_item` up, and answers every item.
fn gives_up(at_item: u64) -> impl FnMut(Call<'_>) -> Worked {
  move |call| {
    if call.id == at_item {
      call.doors.give_up_stream();
    }
    answers(call)
  }
}

/// How often the end of the stream that `filing` names was told.
fn ends_of(entries: &[Logged], filing: Filing) -> usize {
  entries
    .iter()
    .filter(|entry| matches!(entry, Logged::Ended(_, under) if *under == filing))
    .count()
}

/// What a `finish` does that sends `output`, for which there is room.
fn sends(doors: &mut dyn Doors<u64, u64>, output: u64) {
  let mut emit = Emit::new(0, output);
  let sent = doors.poll_emit(&mut Context::from_waker(Waker::noop()), &mut emit);
  assert!(matches!(sent, Poll::Ready(Ok(()))), "{sent:?}");
}

/// The end of each stream, as it was told: its fate, and the item that names it, by the items.
fn fates(entries: &[Logged]) -> Vec<(u64, Fate)> {
  let mut fates: Vec<_> = entries
    .iter()
    .filter_map(|entry| match entry {
      Logged::Ended(fate, filing) => Some((filing.origin, *fate)),
      _ => None,
    })
    .collect();
  fates.sort_by_key(|&(origin, _)| origin);
  fates
}

#[test]
fn a_boundary_works_off_what_it_closed() {
  let mut rig = Rig::<Movable>::new();
  let (_place, mut a) = rig.member(A);
  let stubs = [10, 11, 12, 13].map(|id| rig.item(of(K).on(A), id).1);
  assert!(a.run(gives_up(10)).is_none());

  // No round of the flusher ran: the member settled and told each itself.
  let mut expected = told(&[
    (10, 0, OutcomeKind::Answered),
    (11, 1, OutcomeKind::Displaced),
    (12, 2, OutcomeKind::Displaced),
    (13, 3, OutcomeKind::Displaced),
  ]);
  expected.push(Logged::Ended(GIVEN_UP, filed(10, 0)));
  assert_eq!(story(&rig.log), expected);
  assert_eq!(rig.lends.waiting(), 0);
  assert_eq!(stubs[0].outcome(), Some(Ok(10)));
  for stub in &stubs[1..] {
    let given_up = Unanswered::Displaced(Displacement::GivenUp);
    assert_eq!(stub.outcome(), Some(Err(given_up)));
  }
}

#[test]
fn a_stream_given_up_at_its_last_item_ends_given_up() {
  for answered_first in [false, true] {
    let mut rig = Rig::<Movable>::new();
    let (_place, mut a) = rig.member(A);
    rig.item(of(K).on(A).ending(), 10);
    let parked = a.run(|call| {
      if answered_first {
        assert!(call.doors.answer(0, call.id).is_ok());
        call.doors.give_up_stream();
        Ok(())
      } else {
        call.doors.give_up_stream();
        answers(call)
      }
    });
    assert!(parked.is_none());
    let mut expected = told(&[(10, 0, OutcomeKind::Answered)]);
    expected.push(Logged::Ended(GIVEN_UP, filed(10, 0)));
    assert_eq!(story(&rig.log), expected);
  }
}

#[test]
fn a_spent_on_the_way_counts_for_no_claim() {
  let mut rig = Rig::<Movable>::new();
  let (_place, mut a) = rig.member(A);
  rig.item(of(K).on(A), 10);
  assert!(a.run(answers).is_none());
  // A caller gives up a stream that rests: it leaves values alone.
  assert!(rig.table.give_up(&StdArc::new(K), None, &mut Vec::new()));
  assert_eq!((rig.lends.waiting(), rig.lends.claims_waiting()), (1, 0));

  rig.item(of(J).on(A), 20);
  let (_, queued) = rig.item(of(J), 21);
  assert!(a.run(gives_up(20)).is_none());
  assert_eq!(rig.lends.claims_waiting(), 0);
  let given_up = Unanswered::Displaced(Displacement::GivenUp);
  assert_eq!(queued.outcome(), Some(Err(given_up)));
}

#[test]
fn a_runner_inside_a_mark_holds_no_other_claim() {
  let mut rig = Rig::<Movable>::new();
  let (_place, mut a) = rig.member(A);
  for id in [10, 11, 12, 13] {
    rig.item(of(K).on(A), id);
  }
  let seen = StdArc::new(AtomicUsize::new(usize::MAX));
  rig.below.on_settled(11, {
    let (lends, seen) = (Arc::clone(&rig.lends), StdArc::clone(&seen));
    move || seen.store(lends.claims_waiting(), Ordering::SeqCst)
  });
  assert!(a.run(gives_up(10)).is_none());
  assert_eq!(seen.load(Ordering::SeqCst), 2);
}

#[test]
fn a_drop_is_told_with_no_state_too() {
  // The item left the queue after its stream was checked out, as the drain of a close takes it.
  let mut rig = Rig::<Movable>::new();
  let (_place, mut a) = rig.member(A);
  assert!(a.run(answers).is_none());
  let (stream, _) = rig.item(of(K).on(A).ending(), 10);
  let mut taken = Vec::new();
  stream.queue().drain(&mut taken, &mut Vec::new());
  assert_eq!(taken.len(), 1);
  a.steps(2);
  assert!(rig.table.give_up(&StdArc::new(K), None, &mut Vec::new()));
  let (_, next) = rig.item(of(K), 11);
  assert!(a.run(answers).is_none());
  assert_eq!(next.outcome(), Some(Ok(11)));

  // The state could not be made.
  let mut rig = Rig::<Movable>::new();
  let (_place, mut a) = rig.member(A);
  rig.item(of(K).on(A).ending(), 10);
  let (_, next) = rig.item(of(K), 11);
  the_next_default_panics();
  assert!(a.run(answers).is_none());
  assert_eq!(next.outcome(), Some(Ok(11)));
}

#[test]
fn a_default_that_panics_displaces_its_item_and_ends_its_stream() {
  let mut rig = Rig::<Movable>::new();
  let (_place, mut a) = rig.member(A);
  let stubs = [10, 11].map(|id| rig.item(of(K).on(A), id).1);
  the_next_default_panics();
  let ran = catch_unwind(AssertUnwindSafe(|| a.run(answers).is_none()));
  assert!(
    matches!(ran, Ok(true)),
    "the member parks, and nothing unwinds"
  );

  for stub in &stubs {
    let unopened = Unanswered::Displaced(Displacement::Unopened);
    assert_eq!(stub.outcome(), Some(Err(unopened)));
  }
  let mut expected = told(&[
    (10, 0, OutcomeKind::Displaced),
    (11, 1, OutcomeKind::Displaced),
  ]);
  expected.push(Logged::Ended(GIVEN_UP, filed(10, 0)));
  assert_eq!(story(&rig.log), expected);
  let calls: Vec<_> = a.out.caught.iter().map(|caught| caught.call).collect();
  assert_eq!(calls, [CallbackKind::StreamDefault]);
  // Nobody is blamed for it, and no state is lost.
  assert!(
    !a.out
      .facts
      .iter()
      .any(|fact| matches!(fact, Fact::Lost { .. }))
  );
  assert!(rig.quarantine.is_empty());
}

#[test]
fn a_streams_state_goes_under_working() {
  let mut rig = Rig::<Movable>::new();
  let (place, mut a) = rig.member(A);
  rig.item(of(K).on(A), 10);
  assert!(a.run(answers).is_none());
  assert!(rig.table.give_up(&StdArc::new(K), None, &mut Vec::new()));
  let seen = Rc::new(RefCell::new(Vec::new()));
  as_a_state_goes({
    let (place, seen) = (Arc::clone(&place), Rc::clone(&seen));
    move || seen.borrow_mut().push(place.heartbeat().read().activity)
  });
  assert!(a.run(answers).is_none());
  as_a_state_goes(|| {});
  assert_eq!(*seen.borrow(), [Activity::Working]);
}

#[test]
fn a_last_hand_out_lets_its_state_go_behind_its_check_in() {
  let mut rig = Rig::<Movable>::new();
  let (place, mut a) = rig.member(A);
  let (stream, _) = rig.item(of(K).on(A), 10);
  assert!(a.run(answers).is_none());
  let seen = Rc::new(RefCell::new(Vec::new()));
  as_a_state_goes({
    let (table, place) = (StdArc::clone(&rig.table), Arc::clone(&place));
    let seen = Rc::clone(&seen);
    move || {
      let activity = place.heartbeat().read().activity;
      seen.borrow_mut().push((activity, table.lists.has_ended()));
    }
  });
  rig.close();
  assert!(!rig.table.lists.has_ended());

  let mut hooks = 0;
  a.hook = Some(Box::new(move |_, _| {
    hooks += 1;
    assert_eq!(hooks, 1, "a stream's state is handed out once");
  }));
  let end = a.run(answers);
  assert!(matches!(end, Some(End::Stated(Fact::Exited { .. }))));
  assert!(!stream.holds_a_state(), "it rests nowhere again");
  assert_eq!(*seen.borrow(), [(Activity::Working, true)]);
  as_a_state_goes(|| {});
  assert_eq!(states_gone(), 1);
}

#[test]
fn a_close_finishes_each_open_stream_once() {
  let mut rig = Rig::<Movable>::new();
  let (_at_a, mut a) = rig.member(A);
  let (_at_b, mut b) = rig.member(B);
  // Two streams worked their items; one ended; one lost its only item before its call; and one was
  // given up while it rested.
  for (asks, id) in [
    (of(1), 10),
    (of(1), 11),
    (of(2), 20),
    (of(3).ending(), 30),
    (of(4), 40),
    (of(5), 50),
  ] {
    let (_, stub) = rig.item(asks, id);
    if id == 40 {
      stub.let_go();
    }
  }
  assert!(a.run(answers).is_none());
  assert!(rig.table.give_up(&StdArc::new(5), None, &mut Vec::new()));
  assert!(a.run(answers).is_none());
  rig.close();

  // The member that worked them was woken, and does not run: the other one takes both.
  assert!(rig.drive(|way, acts| way.pass_over(&(), A, acts)).is_some());
  let mut hooks = 0;
  b.hook = Some(Box::new(move |_, doors| {
    hooks += 1;
    assert!(hooks <= 2, "a stream is finished once");
    sends(doors, 90);
  }));
  for member in [&mut b, &mut a] {
    let end = member.run(answers);
    assert!(matches!(end, Some(End::Stated(Fact::Exited { .. }))));
  }
  assert_eq!(rig.record.finished.read(), 2);
  rig.drive(|way, acts| way.sweep(&Unanswered::Stopped(Stopping::Graceful), acts));

  let finished = [filed(11, 1), filed(20, 0)];
  let entries = rig.log.entries();
  let place = |wanted: Logged| entries.iter().position(|entry| *entry == wanted);
  let stopped = Fate::GivenUp(OutcomeKind::Stopped);
  for filing in finished {
    let (tail, ended) = (
      place(Logged::Tail(filing)),
      place(Logged::Ended(stopped, filing)),
    );
    assert!(
      matches!((tail, ended), (Some(tail), Some(ended)) if tail < ended),
      "a tail stands before its stream's end: {filing:?}"
    );
  }
  let said = |origin| Said {
    origin,
    last: false,
    tail: true,
    by: Some(B),
    streamed: true,
  };
  let mut tails = rig.below.standings();
  tails.retain(|said| said.tail);
  tails.sort_by_key(|said| said.origin);
  assert_eq!(tails, [said(11), said(20)]);
}

#[test]
fn a_member_lost_in_a_hook_leaves_the_other_streams() {
  let mut rig = Rig::<Movable>::new();
  let (at_a, mut a) = rig.member(A);
  let (_at_b, mut b) = rig.member(B);
  let stubs = [10, 20, 30].map(|id| {
    let key = u8::try_from(id).expect("a key of a law's");
    rig.item(of(key).on(A), id).1
  });
  assert!(a.run(answers).is_none());
  rig.close();

  a.hook = Some(Box::new(|_, _| panic_any(Crash)));
  let end = a.run(answers);
  assert!(
    matches!(
      end,
      Some(End::Stated(Fact::Lost {
        kind: LossKind::Panicked,
        left: 0,
        blamed: false,
        ..
      }))
    ),
    "{end:?}"
  );
  rig.reclaimer(&at_a, lost())();
  let end = b.run(answers);
  assert!(matches!(end, Some(End::Stated(Fact::Exited { .. }))));
  assert_eq!(rig.record.finished.read(), 2);
  rig.drive(|way, acts| way.sweep(&Unanswered::Stopped(Stopping::Graceful), acts));

  let mut fates: Vec<_> = fates(&rig.log.entries())
    .into_iter()
    .map(|(_, fate)| fate)
    .collect();
  fates.sort_by_key(|fate| *fate != GIVEN_UP);
  let stopped = Fate::GivenUp(OutcomeKind::Stopped);
  assert_eq!(fates, [GIVEN_UP, stopped, stopped]);
  for (stub, id) in stubs.iter().zip([10, 20, 30]) {
    assert_eq!(stub.outcome(), Some(Ok(id)));
  }
}

#[test]
fn a_lost_members_stream_goes_before_its_body() {
  let mut rig = Rig::<Movable>::new();
  let (_place, mut a) = rig.member(A);
  rig.item(of(K).on(A), 10);
  let order = StdArc::new(Mutex::new(Vec::new()));
  as_a_state_goes({
    let order = StdArc::clone(&order);
    move || lock(&order).push("stream")
  });
  a.body = Some(DropsWith::new({
    let order = StdArc::clone(&order);
    move || lock(&order).push("body")
  }));
  let end = a.run(|_| Err(Fault::Fatal("broken")));
  as_a_state_goes(|| {});
  assert!(matches!(end, Some(End::Stated(Fact::Lost { .. }))));
  assert_eq!(*lock(&order), ["stream", "body"]);
}

#[test]
fn the_table_hears_a_last_item_before_its_claim_is_settled() {
  let mut rig = Rig::<Movable>::with(Some(1), 8);
  let (_place, mut a) = rig.member(A);
  let (_, last) = rig.item(of(K).on(A).ending(), 10);
  assert!(
    lookup::<Movable, _>(&rig.table, of(3)).is_err(),
    "one stream holds the only queue"
  );
  let opens = StdArc::new(AtomicBool::new(false));
  last.in_settle({
    let (table, opens) = (StdArc::clone(&rig.table), StdArc::clone(&opens));
    move || {
      let found = lookup::<Movable, _>(&table, of(J));
      opens.store(found.is_ok(), Ordering::SeqCst);
    }
  });
  assert!(a.run(answers).is_none());
  assert_eq!(last.outcome(), Some(Ok(10)));
  assert!(opens.load(Ordering::SeqCst));
}

/// A waker whose wake runs a hook.
struct WakesWith<F>(F);

impl<F: Fn() + Send + Sync + 'static> Wake for WakesWith<F> {
  fn wake(self: StdArc<Self>) {
    (self.0)();
  }
}

#[test]
fn a_reclaim_closes_its_claims_before_its_streams() {
  let mut rig = Rig::<Movable>::new();
  let (place, mut a) = rig.member(A);
  let (stream, _) = rig.item(of(K).on(A), 10);
  let mut reclaim = Some(rig.reclaimer(&place, lost()));
  let closed = StdArc::new(Mutex::new(None));
  let waker = Waker::from(StdArc::new(WakesWith({
    let (place, closed) = (Arc::clone(&place), StdArc::clone(&closed));
    move || {
      let read = place.claims().is_closed();
      lock(&closed).get_or_insert(read);
    }
  })));
  let mut waits = pin!(stream.queue().reserve());
  let (log, table) = (rig.log.clone(), StdArc::clone(&rig.table));
  let end = a.run(|_| {
    // The turn's item left its queue: the queue is full again, and one reserve waits for room.
    for id in (11..).take(DEPTH) {
      let found = lookup::<Movable, _>(&table, of(K)).expect("the item has a stream");
      assert_eq!(found.id(), stream.id());
      send::<Movable, _>(&found, of(K), id, &log);
    }
    assert!(room::<Movable, _>(&stream).is_none());
    let polled = waits.as_mut().poll(&mut Context::from_waker(&waker));
    assert!(polled.is_pending());
    reclaim.take().expect("the body is called once")();
    Ok(())
  });
  assert_eq!(end, Some(End::Quiet));
  assert_eq!(*lock(&closed), Some(true));
}

#[test]
fn a_stop_that_gives_an_item_up_gives_no_stream_up() {
  let mut rig = Rig::<Movable>::with(None, 0);
  let (place, mut a) = rig.member(A);
  let (_, first) = rig.item(of(K).on(A), 10);
  let (_, queued) = rig.item(of(K), 11);
  let end = a.run(|call| {
    place.signal(&mut Vec::new());
    let mut emit = Emit::new(0, 7);
    let polled = call
      .doors
      .poll_emit(&mut Context::from_waker(Waker::noop()), &mut emit);
    assert!(matches!(polled, Poll::Ready(Err(EmitError::Stopping(7)))));
    Ok(())
  });
  assert!(matches!(
    end,
    Some(End::Stated(Fact::Exited {
      stopping: Stopping::Aborting,
      ..
    }))
  ));
  assert_eq!(queued.outcome(), None);
  let stopped = Unanswered::Stopped(Stopping::Aborting);
  rig.drive(|way, acts| way.sweep(&stopped, acts));

  let stopped = Unanswered::Stopped(Stopping::Aborting);
  assert_eq!(first.outcome(), Some(Err(stopped.clone())));
  assert_eq!(queued.outcome(), Some(Err(stopped)));
  let mut expected = told(&[(10, 0, OutcomeKind::Stopped), (11, 1, OutcomeKind::Stopped)]);
  expected.push(Logged::Ended(
    Fate::GivenUp(OutcomeKind::Stopped),
    filed(10, 0),
  ));
  assert_eq!(story(&rig.log), expected);
}

#[test]
fn a_reclaim_withholds_the_mark_of_its_own_turn_alone() {
  let mut rig = Rig::<Pinned>::new();
  let (place, mut a) = rig.member(A);
  rig.item(of(K).on(A), 10);
  let mut reclaim = Some(rig.reclaimer(&place, lost()));
  let mut out = None;
  let (log, table) = (rig.log.clone(), StdArc::clone(&rig.table));
  let end = a.run(|call| {
    assert_eq!(call.id, 10);
    // An item of another of the member's streams stands at the same place of its own.
    let other = lookup::<Pinned, _>(&table, of(J).on(A)).expect("the item has a stream");
    send::<Pinned, _>(&other, of(J).on(A), 20, &log);
    // The clone is out for an act that names the turn's item, as it is inside a mark of it.
    match place.downstream().take(Some(at(0, false))) {
      Taken::Held(held) => out = Some(held),
      Taken::Nothing | Taken::Closed => panic!("the member's clone rests in its cell"),
    }
    reclaim.take().expect("the body is called once")();
    Ok(())
  });
  assert_eq!(end, Some(End::Quiet));
  let mut expected = told(&[(20, 0, OutcomeKind::Displaced)]);
  expected.push(Logged::Ended(GIVEN_UP, filed(20, 0)));
  expected.push(Logged::Settled(10, OutcomeKind::Blamed));
  assert_eq!(story(&rig.log), expected);

  // The act comes back: the mark that it kept behind is owed now.
  let (clone, parked) = out.expect("the clone was taken out");
  assert!(place.downstream().put(clone, parked, &rig.late).is_err());
  drop(rig.round());
  let blamed = Fate::GivenUp(OutcomeKind::Blamed);
  expected.push(Logged::Mark(Mark::Settled(blamed), filed(10, 0)));
  expected.push(Logged::Ended(blamed, filed(10, 0)));
  assert_eq!(story(&rig.log), expected);
}

#[test]
fn a_fate_is_not_told_past_a_closed_cell() {
  let mut rig = Rig::<Movable>::new();
  let (place, mut a) = rig.member(A);
  rig.item(of(K).on(A), 10);
  assert!(a.run(answers).is_none());
  // What a caller's thread left stands in front of what the member closes.
  rig.item(of(K), 11);
  assert!(rig.table.give_up(&StdArc::new(K), None, &mut Vec::new()));
  rig.item(of(J).on(A), 20);
  rig.item(of(J), 21);
  // The driver takes the member's place while the member tells the last mark of the first stream.
  rig.below.on_settled(11, rig.reclaimer(&place, lost()));
  assert_eq!(a.run(gives_up(20)), Some(End::Quiet));
  assert_eq!(ends_of(&rig.log.entries(), filed(10, 0)), 0);

  drop(rig.round());
  assert_eq!(ends_of(&rig.log.entries(), filed(10, 0)), 1);
}

#[test]
fn a_streams_item_is_filed_under_its_place() {
  let mut rig = Rig::<Movable>::new();
  let (_place, mut a) = rig.member(A);
  let asks = of(K).in_lane(1).on(A);
  rig.item(asks, 10);
  rig.item(asks.ending(), 11);
  let mut lasts = Vec::new();
  let parked = a.run(|call| {
    lasts.push(call.last);
    answers(call)
  });
  assert!(parked.is_none());
  assert_eq!(lasts, [false, true]);

  let under = |origin, ordinal| Filing {
    origin,
    lane: 1,
    ordinal,
  };
  let answered = |id| Logged::Settled(id, OutcomeKind::Answered);
  let whole = Mark::Settled(Fate::Whole);
  assert_eq!(
    story(&rig.log),
    [
      answered(10),
      Logged::Mark(whole, under(10, 0)),
      answered(11),
      Logged::Mark(whole, under(11, 1)),
      Logged::Ended(Fate::Whole, under(11, 1)),
    ]
  );
  let said = |origin, last| Said {
    origin,
    last,
    tail: false,
    by: Some(A),
    streamed: true,
  };
  // Each item's `begun`, its `settled`, and then the stream's `ended`.
  assert_eq!(
    rig.below.standings(),
    [
      said(10, false),
      said(10, false),
      said(11, true),
      said(11, true),
      said(11, true),
    ]
  );
}

#[test]
fn the_drivers_doors_leave_the_table_whole() {
  let mut rig = Rig::<Movable>::new();
  let (place, mut a) = rig.member(A);
  rig.table.audit();
  let (_other, mut b) = rig.member(B);
  rig.table.audit();
  rig.item(of(K).under(1).on(A), 10);
  rig.item(of(J).on(A), 20);
  rig.item(of(3).under(2), 30);
  rig.table.audit();
  assert!(a.run(answers).is_none());
  rig.table.audit();

  // A member that was woken and did not run is passed over, and then it is lost.
  let (_, passed) = rig.item(of(K).under(1), 11);
  let reassigned =
    rig.drive(|way, acts| place.pass_on(way, Standing::Woken, |clone| clone.clone(), acts));
  assert!(reassigned.is_some_and(|reassigned| reassigned.member() == A));
  rig.table.audit();
  rig.reclaimer(&place, lost())();
  rig.table.audit();
  assert!(b.run(answers).is_none());
  assert_eq!(passed.outcome(), Some(Ok(11)));
  rig.table.audit();

  let scopes = rig.table.scopes();
  rig
    .table
    .release(&scopes.covered(|scope| **scope == 2), &mut Vec::new());
  rig.table.audit();
  rig.item(of(J), 21);
  rig.close();
  rig.table.audit();
  let stopped = Unanswered::Stopped(Stopping::Aborting);
  rig.drive(|way, acts| way.sweep(&stopped, acts));
  rig.table.audit();
}

/// A member that is lost between its look and its check-out had nothing in its hands, so the table
/// hands nothing of it on: the stream that it picked is listed again as it departs, and whoever
/// waits in the line is woken for it.
#[test]
fn a_stream_that_was_only_picked_is_listed_again_at_a_reclaim() {
  let mut rig = Rig::<Movable>::new();
  let (place, _a) = rig.member(A);
  let (other, mut b) = rig.member(B);
  let (stream, stub) = rig.item(of(K), 10);
  let looked = rig.table.lists.look(A);
  assert!(matches!(looked.look, Look::Unassigned(..)));
  drop(looked);
  // B finds nothing, and waits in the line. From here on its run word says who woke it.
  assert!(b.run(answers).is_none());
  other.waker().run().enter();
  assert!(!other.waker().run().is_woken());

  rig.reclaimer(&place, lost())();
  assert!(!stream.is_closed());
  assert!(other.waker().run().is_woken());
  assert!(b.run(answers).is_none());
  assert_eq!(stub.outcome(), Some(Ok(10)));
  rig.table.audit();
}

#[test]
fn a_pinned_state_goes_with_its_member() {
  let mut rig = Rig::<Pinned>::new();
  let (place, mut a) = rig.member(A);
  rig.item(of(K).on(A), 10);
  assert!(a.run(answers).is_none());
  assert_eq!(states_gone(), 0);
  let (_, queued) = rig.item(of(K), 11);
  rig.reclaimer(&place, lost())();
  assert_eq!(queued.outcome().map(|outcome| outcome.is_err()), Some(true));
  // The state is on the member's own shelf, which goes on its own thread.
  assert_eq!(states_gone(), 0);
  assert_eq!(a.run(answers), Some(End::Quiet));
  assert_eq!(states_gone(), 1);
}

#[test]
fn a_stream_that_leaves_with_its_member_is_listed_nowhere() {
  let mut rig = Rig::<Pinned>::new();
  let (place, mut a) = rig.member(A);
  let (stream, _) = rig.item(of(K).under(1).on(A), 10);
  assert!(a.run(answers).is_none());
  let scopes = rig.table.scopes();
  let covered = scopes.covered(|_| true);
  assert_eq!(rig.table.release(&covered, &mut Vec::new()), 1);
  // The drop of its state is the member's, and listed with it alone.
  assert!(matches!(stream.listing(), Some((_, Some(member))) if member == A));

  rig.reclaimer(&place, lost())();
  assert_eq!(stream.listing(), None);
  rig.table.audit();
}
