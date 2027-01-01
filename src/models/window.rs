//! A stream's window, over a real channel: a take against two commits; a rest against whoever closes
//! its stream; and a claim against its picker's reclaim. The member's intake, the table's run and
//! the driver's reclaim are the ones that ship.

use core::{num::NonZeroUsize, task::Waker};
use std::sync::Arc as StdArc;

use loom::{sync::Arc, thread};
use typenum::U1;

use super::{
  model_with_branches,
  table::{BRANCHES, Finishes, Logs, Open, Play, Tally},
};
use crate::{
  OutcomeKind,
  driver::{Letting, OnDriver, Reach, TeamWords},
  entry::Ahead,
  fixtures::{table::A, table::Marble, table::lost},
  intake::Intake as _,
  keyed::{Movable, intake::KeyedSeed, ways::Keyed},
  lists::{Look, Ticket},
  park::MemberWaker,
  pipelined::intake::PipelinedIntake,
  record::Record,
  sync::{AtomicUsize, Ordering},
};

/// What stands between a stream's queue and its turns: what a `prepare` makes is a marble.
type Window = Ahead<(), Tally, Marble>;
/// How A takes its turns.
type Takes = PipelinedIntake<u8, u8, (), Tally, Marble, Movable, U1, Marble>;
/// The driver's ways over the table.
type Way = Keyed<u8, u8, (), Tally, Marble, Movable, U1, Window, Takes>;
/// A, as the driver reaches it.
type Place = Reach<(), Tally, Logs>;

/// How many items a window holds.
const ROOM: NonZeroUsize = NonZeroUsize::new(2).expect("two is more than none");

/// The team of a model of `items` items, whose flusher is nobody.
fn team(items: usize) -> StdArc<Play<Window>> {
  StdArc::new(Play::planned(items, ROOM, Waker::noop().clone()))
}

/// A's intake.
fn intake_of(play: &Play<Window>) -> Takes {
  Takes::new(KeyedSeed {
    me: A,
    table: StdArc::clone(&play.table),
  })
}

/// A looks: the stream that asks, with its ticket, where one does.
fn asking(play: &Play<Window>) -> Option<(Open<Window>, Ticket)> {
  match play.picks() {
    Look::Prepare(stream, ticket) => Some((stream, ticket)),
    Look::Waiting => None,
    Look::Own(..) | Look::Unassigned(..) | Look::Ended | Look::Closed => {
      panic!("nothing is prepared, and the team goes on")
    }
  }
}

fn place() -> Arc<Place> {
  Arc::new(Place::new(A, MemberWaker::task(), Arc::new(())))
}

/// The driver's reclaim of A, with the loss of its state.
fn reclaim(play: &Play<Window>, place: &Place) {
  let (record, _input) = Record::new();
  let way = Way::new(StdArc::clone(&play.table), Arc::clone(&record));
  let (mut own, mut letting, mut caught) = (Logs::default(), Letting::default(), Vec::new());
  let team = TeamWords {
    flusher: Waker::noop(),
    record: &record,
    lends: &play.lends,
  };
  let mut acts = OnDriver::<Tally, Logs, ()>::new(Some(&mut own), team, &mut letting, &mut caught);
  let reclaimed = place.reclaim(&way, Some(lost()), &mut acts);
  assert_eq!(reclaimed.defect, None);
  assert!(caught.is_empty());
}

/// The one item read one outcome, which names what became of it.
fn reads_its_cause(play: &Play<Window>) {
  let reads = play.reads();
  assert!(
    matches!(reads[..], [OutcomeKind::Blamed] | [OutcomeKind::Displaced]),
    "the item read {reads:?}"
  );
}

/// The stream that is still open is given up: no model ends over an item that rests.
fn closes(play: &Play<Window>, stream: &Open<Window>) {
  assert!(play.reads().is_empty());
  play.give_up(stream);
  play.works_off();
  assert_eq!(play.reads(), [OutcomeKind::Displaced]);
}

#[test]
fn r14_a_take_against_two_commits() {
  model_with_branches(BRANCHES, || {
    let play = team(2);
    let (stream, first) = play.reserve(None);
    let (_, second) = play.reserve(None);

    let producer = {
      let (play, stream) = (StdArc::clone(&play), StdArc::clone(&stream));
      thread::spawn(move || {
        assert!(play.send(&stream, first, 0) && play.send(&stream, second, 1));
      })
    };
    let member = {
      let play = StdArc::clone(&play);
      thread::spawn(move || {
        let (mut intake, mut held, mut caught) = (intake_of(&play), Vec::new(), Vec::new());
        for _ in 0..2 {
          let Some((stream, ticket)) = asking(&play) else {
            continue;
          };
          assert!(
            intake.claim(stream, ticket, &mut caught),
            "an open stream asks for what is there"
          );
          held.extend(intake.in_hand());
        }
        assert!(caught.is_empty());
        held
      })
    };

    producer.join().unwrap();
    let held = member.join().unwrap();
    assert_eq!(held.len() + stream.queued(), 2);
    // An item that is counted, with room for it, is asked for: once, in the stream's own words, and
    // in the lists.
    assert_eq!(stream.asked().is_some(), stream.queued() > 0);
    assert_eq!(play.table.lists.asked(), Vec::from_iter(stream.asked()));
  });
}

/// One item that A has prepared, and that does not rest yet.
struct Prepared {
  play: StdArc<Play<Window>>,
  stream: Open<Window>,
  /// Its claim is lent here.
  place: Arc<Place>,
  /// What was made of it stands here.
  intake: Takes,
  /// How many times that went.
  drops: Arc<AtomicUsize>,
}

fn prepared() -> Prepared {
  let play = team(1);
  let (stream, permit) = play.reserve(None);
  assert!(play.send(&stream, permit, 0));
  let (picked, ticket) = asking(&play).expect("the stream asks for A");
  let (mut intake, mut caught) = (intake_of(&play), Vec::new());
  assert!(intake.claim(picked, ticket, &mut caught) && caught.is_empty());
  let ((), claim, _) = intake.in_hand().expect("the item is A's to prepare");
  let place = place();
  assert!(place.claims().lend(&mut vec![claim]).is_none());
  let (marble, drops) = Marble::new();
  assert!(intake.keep(Ok(marble)));
  Prepared {
    play,
    stream,
    place,
    intake,
    drops,
  }
}

/// What A's loop does once its `prepare` has returned: the item leaves A's claims, where it is there
/// yet, and rests; and then the turn's boundary.
fn rests(play: &Play<Window>, place: &Place, mut intake: Takes) {
  let mut acts = Finishes::new(play);
  if let Some(claim) = place.claims().take(0) {
    intake.rest(((), claim, 0), true, &mut acts);
  }
  intake.boundary(None, &mut acts);
  assert!(acts.caught.is_empty());
}

#[test]
fn r15_a_rest_against_the_close_of_its_stream() {
  model_with_branches(BRANCHES, || {
    let Prepared {
      play,
      stream,
      place,
      intake,
      drops,
    } = prepared();

    let member = {
      let (play, place) = (StdArc::clone(&play), Arc::clone(&place));
      thread::spawn(move || rests(&play, &place, intake))
    };
    let driver = {
      let (play, stream) = (StdArc::clone(&play), StdArc::clone(&stream));
      thread::spawn(move || play.give_up(&stream))
    };

    member.join().unwrap();
    driver.join().unwrap();
    play.works_off();
    assert_eq!(play.reads(), [OutcomeKind::Displaced]);
    assert_eq!(drops.load(Ordering::SeqCst), 1);
    assert_eq!(stream.prepared(), 0);
    play.ends_well();
  });
}

#[test]
fn r15_a_rest_against_the_reclaim_of_its_member() {
  model_with_branches(BRANCHES, || {
    let Prepared {
      play,
      stream,
      place,
      intake,
      drops,
    } = prepared();

    let member = {
      let (play, place) = (StdArc::clone(&play), Arc::clone(&place));
      thread::spawn(move || rests(&play, &place, intake))
    };
    let driver = {
      let (play, place) = (StdArc::clone(&play), Arc::clone(&place));
      thread::spawn(move || reclaim(&play, &place))
    };

    member.join().unwrap();
    driver.join().unwrap();
    play.works_off();
    if stream.is_closed() {
      reads_its_cause(&play);
    } else {
      // A had rested it first: it waits for whoever is free.
      assert_eq!(stream.prepared(), 1);
      let unassigned = play.table.lists.unassigned();
      assert_eq!(unassigned.len(), 1);
      assert_eq!(stream.listing(), Some((unassigned[0], None)));
      closes(&play, &stream);
    }
    assert_eq!(drops.load(Ordering::SeqCst), 1);
    assert_eq!(stream.prepared(), 0);
  });
}

#[test]
fn r41_a_claim_against_its_pickers_reclaim() {
  model_with_branches(BRANCHES, || {
    let play = team(1);
    let (stream, permit) = play.reserve(None);
    assert!(play.send(&stream, permit, 0));
    let (picked, ticket) = asking(&play).expect("the stream asks for A");
    let place = place();

    let member = {
      let (play, place) = (StdArc::clone(&play), Arc::clone(&place));
      thread::spawn(move || {
        let (mut intake, mut caught) = (intake_of(&play), Vec::new());
        if intake.claim(picked, ticket, &mut caught) {
          // The lend of every turn: what comes to closed claims goes to the team, with what closed
          // them.
          let ((), claim, _) = intake.in_hand().expect("the item is A's to prepare");
          let mut claims = vec![claim];
          if let Some(outcome) = place.claims().lend(&mut claims) {
            assert!(play.lends.hand(&mut claims, &outcome));
          }
        }
        assert!(caught.is_empty());
      })
    };
    let driver = {
      let (play, place) = (StdArc::clone(&play), Arc::clone(&place));
      thread::spawn(move || reclaim(&play, &place))
    };

    member.join().unwrap();
    driver.join().unwrap();
    play.works_off();
    let asked = stream.asked();
    assert_eq!(play.table.lists.asked(), Vec::from_iter(asked));
    if stream.is_closed() {
      assert!(asked.is_none());
      reads_its_cause(&play);
    } else {
      // The reclaim came first: A's ticket was worth nothing, and the stream asks for another.
      assert!(asked.is_some());
      assert_eq!(stream.queued(), 1);
      closes(&play, &stream);
    }
  });
}

/// One thread alone. A window that is told out of order says nothing in a release build, which the
/// models' is; a debug build stops there.
#[cfg(not(debug_assertions))]
#[test]
fn a_taken_out_of_order_has_no_place() {
  use crate::{
    entry::Claimed,
    fixtures::table::{B, at, wake},
  };

  model_with_branches(BRANCHES, || {
    let play = team(1);
    let (stream, permit) = play.reserve(None);
    assert!(play.send(&stream, permit, 0));
    let (picked, ticket) = asking(&play).expect("the stream asks for A");
    let (claimed, wakes) = picked.claim(A, ticket);
    wake(wakes);
    assert!(matches!(claimed, Claimed::Take));
    // The take in flight is A's.
    let (placed, wakes) = stream.taken(B, at(0, false));
    wake(wakes);
    assert!(
      !placed,
      "only the window's own word gives an item its place"
    );
  });
}
