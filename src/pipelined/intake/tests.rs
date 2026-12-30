use core::task::{Context, Poll, Waker};
use std::{
  panic::panic_any,
  sync::{Arc, Mutex as StdMutex},
};

use super::*;
use crate::{
  Fate, Fault, LossKind, Outcome, OutcomeKind, Stopping, Unanswered,
  fact::{Fact, Stage},
  fixtures::{
    Crash, DropsWith, Entry as Logged, Log, keyed::Call, keyed::PipelinedRig, keyed::Place,
    keyed::Prepared, keyed::answers, keyed::filed, keyed::of, keyed::story,
    keyed::the_next_default_panics, table::A, table::B, table::lost,
  },
  keyed::Movable,
  member::{End, Mark},
  team::Tally,
  work::Emit,
};

/// The key of these laws, and another.
const K: u8 = 1;
const J: u8 = 2;

/// A pipelined team, whose streams' states move.
type Team = PipelinedRig<Movable>;
/// What the parties of a law noted, in order.
type Notes = Arc<StdMutex<Vec<&'static str>>>;

/// What `prepare` made, where nothing is read of it.
fn made() -> DropsWith {
  DropsWith::new(|| {})
}

/// Notes `what` as it runs.
fn noting(notes: &Notes, what: &'static str) -> impl FnOnce() + Send + 'static {
  let notes = Arc::clone(notes);
  move || notes.lock().unwrap().push(what)
}

/// What a caller reads whose item was displaced by `why`.
fn displaced(why: Displacement) -> Option<Result<u64, Unanswered<&'static str>>> {
  Some(Err(Unanswered::Displaced(why)))
}

/// The marks that the node below was told of the item `id`, in order.
fn marks(log: &Log, id: u64) -> Vec<Mark> {
  log
    .entries()
    .iter()
    .filter_map(|entry| match entry {
      Logged::Mark(mark, filing) if filing.origin == id => Some(*mark),
      _ => None,
    })
    .collect()
}

#[test]
fn a_rest_that_is_refused_wakes_before_it_lets_go() {
  let mut rig = Team::ahead(2);
  let (_place, mut a) = rig.member(A);
  let (_stream, stub) = rig.item(of(K), 10);
  let notes = Notes::default();
  stub.in_settle({
    let (flusher, notes) = (Arc::clone(&rig.flusher), Arc::clone(&notes));
    move || {
      notes.lock().unwrap().push(if flusher.words().is_raised() {
        "settle, and the flusher was woken"
      } else {
        "settle"
      });
    }
  });
  rig.below.on_settled(10, noting(&notes, "settled"));
  let table = Arc::clone(&rig.table);
  let flusher = Arc::clone(&rig.flusher);
  let parked = a.run(
    |_| {
      assert!(table.give_up(&Arc::new(K), None, &mut Vec::new()));
      // The give-up's own wake is taken, so that the next one is the rest's.
      drop(rig.round());
      assert!(!flusher.words().is_raised());
      Ok(DropsWith::new(noting(&notes, "made")))
    },
    |_, _| panic!("the stream was given up"),
  );
  assert!(parked.is_none());
  assert_eq!(
    *notes.lock().unwrap(),
    ["settle, and the flusher was woken", "settled", "made"]
  );
  assert_eq!(stub.outcome(), displaced(Displacement::GivenUp));
}

#[test]
fn an_item_is_requeued_before_it_rests() {
  let mut rig = Team::ahead(2);
  let (place, mut a) = rig.member(A);
  let (stream, _) = rig.item(of(K), 10);
  let read = Arc::new(StdMutex::new(None));
  rig.below.on_requeued(10, {
    let (read, stream, claims) = (
      Arc::clone(&read),
      Arc::clone(&stream),
      Arc::clone(place.claims()),
    );
    move || *read.lock().unwrap() = Some((stream.prepared(), claims.in_hand()))
  });
  assert!(a.run(|_| Ok(made()), |call, _| answers(call)).is_none());
  assert_eq!(*read.lock().unwrap(), Some((0, 1)));
}

#[test]
fn no_mark_comes_behind_a_settled() {
  for inside_the_mark in [false, true] {
    let mut rig = Team::ahead(2);
    let (_place, mut a) = rig.member(A);
    let (_, stub) = rig.item(of(K), 10);
    let table = Arc::clone(&rig.table);
    let gives_up = move || assert!(table.give_up(&Arc::new(K), None, &mut Vec::new()));
    let mut gives_up = Some(gives_up);
    if inside_the_mark {
      rig.below.on_requeued(10, gives_up.take().unwrap());
    }
    let parked = a.run(
      |_| {
        if let Some(gives_up) = gives_up.take() {
          gives_up();
        }
        Ok(made())
      },
      |_, _| panic!("the stream was given up"),
    );
    assert!(parked.is_none());
    let settled = Mark::Settled(Fate::GivenUp(OutcomeKind::Displaced));
    assert_eq!(marks(&rig.log, 10), [Mark::Begun, Mark::Requeued, settled]);
    assert_eq!(stub.outcome(), displaced(Displacement::GivenUp));
  }
}

#[test]
fn an_advance_reads_nothing_against_its_item() {
  let mut rig = Team::ahead(2);
  let (_place, mut a) = rig.member(A);
  let (_, stub) = rig.item(of(K), 10);
  let parked = a.run(
    |_| {
      stub.let_go();
      Ok(made())
    },
    |call, _| answers(call),
  );
  assert!(parked.is_none());
  assert_eq!((stub.outcome(), stub.readings()), (Some(Ok(10)), 1));
}

#[test]
fn a_prepare_that_is_lost_twice_is_made_no_third_time() {
  let mut rig = Team::ahead(2);
  let (a_place, mut a) = rig.member(A);
  let (b_place, mut b) = rig.member(B);
  let (stream, stub) = rig.item(of(K), 10);
  let calls = StdMutex::new(0);
  let fatal = |_: Call<'_>| -> Prepared {
    *calls.lock().unwrap() += 1;
    Err(Fault::Fatal("gone"))
  };
  let end = a.run(fatal, |_, _| panic!("nothing was prepared"));
  assert!(
    matches!(
      end,
      Some(End::Stated(Fact::Lost {
        turn: TurnKind::Prepare,
        blamed: false,
        ..
      }))
    ),
    "{end:?}"
  );
  rig.reclaimer(&a_place, lost())();
  assert_eq!(stub.outcome(), None);
  assert!(!stream.is_closed() && stream.asked().is_some());
  let end = b.run(fatal, |_, _| panic!("nothing was prepared"));
  assert!(
    matches!(
      end,
      Some(End::Stated(Fact::Lost {
        turn: TurnKind::Prepare,
        ..
      }))
    ),
    "{end:?}"
  );
  assert!(
    matches!(
      stub.outcome(),
      Some(Err(Unanswered::Displaced(Displacement::Lost(_))))
    ),
    "{:?}",
    stub.outcome()
  );
  assert_eq!(*calls.lock().unwrap(), 2);
  rig.reclaimer(&b_place, lost())();
  assert!(stream.is_closed());
}

#[test]
fn a_prepare_that_cannot_rest_leaves_no_tail() {
  let mut rig = Team::ahead(2);
  let (place, mut a) = rig.member(A);
  let (_stream, stub) = rig.item(of(K), 10);
  let parked = a.run(
    |_| {
      for claim in place
        .claims()
        .close(Unanswered::Stopped(Stopping::Aborting), &mut Vec::new())
      {
        claim.settle(
          Outcome::Unanswered(Unanswered::Stopped(Stopping::Aborting)),
          &Tally::new(),
          &mut Vec::new(),
        );
      }
      Ok(made())
    },
    |_, _| panic!("the item was settled"),
  );
  assert!(parked.is_none());
  assert_eq!(
    stub.outcome(),
    Some(Err(Unanswered::Stopped(Stopping::Aborting)))
  );
  assert!(a.intake().own.tail().is_none());
}

#[test]
fn a_fault_of_a_prepare_reaches_its_advance() {
  let mut rig = Team::ahead(2);
  let (_place, mut a) = rig.member(A);
  let (_, stub) = rig.item(of(K), 10);
  let mut calls = 0;
  let parked = a.run(
    |_| {
      calls += 1;
      // A second call, which is not to be, makes a value, so that the law ends.
      if calls > 1 {
        Ok(made())
      } else {
        Err(Fault::Recoverable("a fault"))
      }
    },
    |call, made| {
      assert_eq!(stub.outcome(), None);
      assert!(matches!(made, Err("a fault")));
      answers(call)
    },
  );
  assert!(parked.is_none());
  assert_eq!(calls, 1);
  assert_eq!(stub.outcome(), Some(Ok(10)));
}

#[test]
fn a_front_that_is_never_advanced_lets_its_value_go() {
  let mut rig = Team::ahead(2);
  let (_place, mut a) = rig.member(A);
  let (_, first) = rig.item(of(K), 10);
  let notes = Notes::default();
  the_next_default_panics();
  assert!(
    a.run(
      |_| Ok(DropsWith::new(noting(&notes, "ten"))),
      |_, _| panic!("its state was not made")
    )
    .is_none()
  );
  assert!(
    matches!(
      first.outcome(),
      Some(Err(Unanswered::Displaced(Displacement::Unopened)))
    ),
    "{:?}",
    first.outcome()
  );
  assert_eq!(*notes.lock().unwrap(), ["ten"]);
  let (_, second) = rig.item(of(J), 20);
  let parked = a.run(
    |_| Ok(DropsWith::new(noting(&notes, "twenty"))),
    |call, made| {
      drop(made);
      assert_eq!(*notes.lock().unwrap(), ["ten", "twenty"]);
      answers(call)
    },
  );
  assert!(parked.is_none());
  assert_eq!(second.outcome(), Some(Ok(20)));
}

#[test]
fn an_item_refused_before_its_prepare_interrupts_its_stream() {
  let mut rig = Team::ahead(2);
  let (_place, mut a) = rig.member(A);
  let (stream, first) = rig.item(of(K), 10);
  let others = [11, 12].map(|id| rig.item(of(K), id).1);
  first.let_go();
  assert!(
    a.run(
      |_| panic!("its caller let go"),
      |_, _| panic!("nothing was prepared")
    )
    .is_none()
  );
  drop(rig.round());
  assert_eq!(first.outcome(), Some(Err(Unanswered::Withdrawn)));
  for other in others {
    assert_eq!(other.outcome(), displaced(Displacement::Withdrawn));
  }
  assert!(stream.is_closed());
}

#[test]
fn a_call_is_told_of_its_stage() {
  for (stage, turn) in [
    (Stage::Prepare, TurnKind::Prepare),
    (Stage::Advance, TurnKind::Advance),
  ] {
    let mut rig = Team::ahead(2);
    let (place, mut a) = rig.member(A);
    rig.item(of(K), 10);
    let seen = Arc::new(StdMutex::new(Vec::new()));
    let noted = |place: &Arc<Place>| {
      let (seen, place) = (Arc::clone(&seen), Arc::clone(place));
      move || seen.lock().unwrap().push(place.heartbeat().read().stage)
    };
    a.body = Some(DropsWith::new(noted(&place)));
    let reads = noted(&place);
    let end = a.run(
      |_| {
        reads();
        if stage == Stage::Prepare {
          panic_any(Crash);
        }
        Ok(made())
      },
      |_, _| {
        reads();
        panic_any(Crash);
      },
    );
    let seen = seen.lock().unwrap().clone();
    // In each call; and again as the state is dropped, behind the lost one.
    let expected: &[Option<Stage>] = if stage == Stage::Prepare {
      &[Some(Stage::Prepare), Some(Stage::Prepare)]
    } else {
      &[
        Some(Stage::Prepare),
        Some(Stage::Advance),
        Some(Stage::Advance),
      ]
    };
    assert_eq!(seen, expected);
    assert!(
      matches!(&end, Some(End::Stated(Fact::Lost { turn: told, kind: LossKind::Panicked, .. })) if *told == turn),
      "{end:?}"
    );
  }
}

#[test]
fn a_pipelined_streams_finish_follows_its_last_advance() {
  let mut rig = PipelinedRig::<Movable>::ahead(2);
  let (_at_a, mut a) = rig.member(A);
  let (_at_b, mut b) = rig.member(B);
  rig.item(of(1), 10);
  assert!(a.run(|_| Ok(made()), |call, _| answers(call)).is_none());
  let mut hooks = 0;
  a.hook = Some(Box::new(move |_, doors| {
    hooks += 1;
    assert_eq!(hooks, 1, "a stream is finished once");
    let mut emit = Emit::new(0, 90);
    let sent = doors.poll_emit(&mut Context::from_waker(Waker::noop()), &mut emit);
    assert!(matches!(sent, Poll::Ready(Ok(()))), "{sent:?}");
  }));

  // The stream's state rests with `A`, and `B` prepares its last item as the team stops.
  let (_, last) = rig.item(of(1), 11);
  let parked = b.run(
    |_| {
      rig.close();
      let parked = a.run(
        |_| panic!("nothing is left to prepare"),
        |_, _| panic!("nothing is prepared"),
      );
      assert!(parked.is_none(), "its owner waits for that item");
      Ok(made())
    },
    |_, _| panic!("`B` has no stream"),
  );
  assert!(parked.is_none());
  let end = a.run(
    |_| panic!("nothing is left to prepare"),
    |call, _| answers(call),
  );
  assert!(matches!(end, Some(End::Stated(Fact::Exited { .. }))));
  assert_eq!(last.outcome(), Some(Ok(11)));
  assert_eq!(rig.record.finished.read(), 1);
  let below: Vec<_> = story(&rig.log)
    .into_iter()
    .filter(|entry| matches!(entry, Logged::Mark(Mark::Settled(_), _) | Logged::Tail(_)))
    .collect();
  let whole = Mark::Settled(Fate::Whole);
  assert_eq!(
    below,
    [
      Logged::Mark(whole, filed(10, 0)),
      Logged::Mark(whole, filed(11, 1)),
      Logged::Tail(filed(11, 1)),
    ]
  );
}
