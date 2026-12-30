//! A keyed stream's words and its team's lists, between two of the parties that share them: a
//! producer, a member, and the driver. The streams have no channel.

use core::task::Waker;
use std::sync::Arc;

use hybrid_array::Array;
use loom::{
  sync::{Mutex, atomic::Ordering},
  thread,
};
use typenum::U1;

use super::model;
use crate::{
  Member, OutcomeKind,
  after::Wakes,
  entry::Checked,
  fixtures::{
    table::A, table::B, table::Marble, table::Stream, table::Team, table::at, table::checked_in,
    table::counted_in, table::settle_and_tell, table::wake,
  },
  lists::{Lists, Look, Ticket},
  park::MemberWaker,
  policy::{TeamClock, TeamPolicy},
};

/// The key of every model's stream.
const K: u8 = 1;

/// Whether `stream` is listed once, for whoever is free, and nothing else is.
fn waits_for_anyone(team: &Team<()>, stream: &Stream<()>) -> bool {
  matches!(
    (team.lists.unassigned().as_slice(), stream.listing()),
    (&[listed], Some((ticket, None))) if listed == ticket
  )
}

/// Room for one item more of `stream`, which its key's next item joins.
fn joins(team: &Team<()>, stream: &Stream<()>, ends: bool) {
  let joined = team.reserve(K, ends, None);
  assert_eq!(joined.id(), stream.id());
}

/// A stream of A's, of which A works its one item, with no state yet.
fn worked(team: &Team<()>) -> Stream<()> {
  let stream = team.reserve(K, false, Some(A));
  wake(stream.committed());
  let (_, ticket, own) = team.look(A).expect("A's stream is listed with it");
  assert!(own);
  assert!(team.works(&stream, A, ticket).is_none());
  stream
}

/// `me` takes `stream`, which it picked under `ticket` while no member had it. Whether it has an
/// item to work.
fn takes(team: &Team<()>, stream: &Stream<()>, me: Member, ticket: Ticket) -> bool {
  team.assign(stream, me);
  let (checked, _, wakes) = stream.check_out(me, ticket);
  wake(wakes);
  matches!(checked, Checked::Work(_))
}

/// How a member's stream leaves it.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Leaves {
  /// The member is passed over.
  PassedOver,
  /// The member is reclaimed.
  Reclaimed,
}

/// A commit to a stream of A's, against the stream's leaving A. `ready`: an item of it was
/// committed, and listed with A, before.
fn r2_run(ready: bool, leaves: Leaves) {
  model(move || {
    let team = Arc::new(Team::new());
    let stream = team.reserve(K, false, Some(A));
    if ready {
      wake(stream.committed());
      joins(&team, &stream, false);
    }

    let producer = {
      let stream = Arc::clone(&stream);
      thread::spawn(move || wake(stream.committed()))
    };
    let driver = {
      let team = Arc::clone(&team);
      thread::spawn(move || {
        let ran = match leaves {
          Leaves::PassedOver => team.pass(A),
          Leaves::Reclaimed => team.reclaim(A),
        };
        assert!(ran.rests.is_empty() && ran.endings.is_empty());
      })
    };

    producer.join().unwrap();
    driver.join().unwrap();
    // It has an item, and so it is listed: once, and where a free member looks.
    assert!(waits_for_anyone(&team, &stream));
    assert!(team.lists.rows_of(A).is_empty());
    team.finish();
  });
}

#[test]
fn r2_a_commit_against_the_handing_off_of_a_ready_stream() {
  r2_run(true, Leaves::PassedOver);
}

#[test]
fn r2_a_commit_against_the_handing_off_of_an_idle_stream() {
  r2_run(false, Leaves::PassedOver);
}

#[test]
fn r2_a_commit_against_the_departure_of_the_streams_member() {
  r2_run(false, Leaves::Reclaimed);
}

#[test]
fn r3_a_commit_against_the_check_in_of_its_stream() {
  model(|| {
    let team = Arc::new(Team::new());
    let stream = worked(&team);
    joins(&team, &stream, false);
    let (marble, _) = Marble::new();

    let producer = {
      let stream = Arc::clone(&stream);
      thread::spawn(move || wake(stream.committed()))
    };
    let member = {
      let stream = Arc::clone(&stream);
      thread::spawn(move || {
        let (closed, ..) = checked_in(stream.check_in(A, Some(marble), false));
        assert!(!closed);
      })
    };

    producer.join().unwrap();
    member.join().unwrap();
    let rows = team.lists.rows_of(A);
    assert_eq!(rows.len(), 1);
    assert_eq!(stream.listing(), Some((rows[0], Some(A))));
    team.finish();
  });
}

#[test]
fn r9_a_commit_against_the_promotion_of_its_stream() {
  model(|| {
    let team = Arc::new(Team::new());
    // The key's first stream has its last item on its way, so the next item opens another.
    let first = team.reserve(K, true, None);
    let stream = team.reserve(K, false, None);
    assert!(first.id() != stream.id());

    let producer = {
      let stream = Arc::clone(&stream);
      thread::spawn(move || wake(stream.committed()))
    };
    let driver = {
      let stream = Arc::clone(&stream);
      thread::spawn(move || wake(stream.promote()))
    };

    producer.join().unwrap();
    driver.join().unwrap();
    assert!(waits_for_anyone(&team, &stream));
    team.finish();
  });
}

#[test]
fn r10_a_check_in_against_the_reclaim_of_its_member() {
  model(|| {
    let team = Arc::new(Team::new());
    let stream = worked(&team);
    let (marble, drops) = Marble::new();

    let member = {
      let stream = Arc::clone(&stream);
      thread::spawn(move || {
        let (_, state, _) = checked_in(stream.check_in(A, Some(marble), false));
        state
      })
    };
    let driver = {
      let team = Arc::clone(&team);
      thread::spawn(move || team.reclaim(A).rests)
    };

    let back = member.join().unwrap();
    let rests = driver.join().unwrap();
    // The state has one owner: the member that it came back to, the driver that took it out, or
    // the stream, where that is open.
    let kept = !stream.is_closed() && stream.holds_a_state();
    assert_eq!(
      usize::from(back.is_some()) + rests.len() + usize::from(kept),
      1
    );
    assert!(!(stream.is_closed() && stream.holds_a_state()));
    assert_eq!(drops.load(Ordering::SeqCst), 0);
    team.finish();
  });
}

#[test]
fn r13_a_settle_against_a_dropped_ending_reserve() {
  model(|| {
    let team = Arc::new(Team::new());
    let stream = worked(&team);
    joins(&team, &stream, true);
    // It waits behind the stream, so the stream cannot be reopened.
    let next = team.reserve(K, false, None);
    assert!(next.id() != stream.id());

    let member = {
      let (team, stream) = (Arc::clone(&team), Arc::clone(&stream));
      thread::spawn(move || {
        if let Some((last, by)) = stream.settles(at(0, false), OutcomeKind::Answered, true) {
          team.settled(&stream, last, by);
        }
      })
    };
    let producer = {
      let (team, stream) = (Arc::clone(&team), Arc::clone(&stream));
      thread::spawn(move || {
        if stream.unsent(true) {
          team.dropped(&stream, true);
        }
      })
    };

    member.join().unwrap();
    producer.join().unwrap();
    // Nothing of it is pending, and nothing joins it: one of the two found so, and ended it.
    assert_eq!(team.closes_of(&stream), 1);
    team.finish();
  });
}

#[test]
fn r30_two_members_against_one_item() {
  model(|| {
    let team = Arc::new(Team::new());
    let stream = team.reserve(K, false, Some(A));
    wake(stream.committed());
    let (_, ticket, own) = team.look(A).expect("A's stream is listed with it");
    assert!(own);

    let a = {
      let stream = Arc::clone(&stream);
      thread::spawn(move || {
        let (checked, _, wakes) = stream.check_out(A, ticket);
        wake(wakes);
        matches!(checked, Checked::Work(_))
      })
    };
    let b = {
      let team = Arc::clone(&team);
      thread::spawn(move || {
        team.pass(A);
        match team.look(B) {
          Some((stream, ticket, false)) => takes(&team, &stream, B, ticket),
          Some((_, _, true)) | None => false,
        }
      })
    };

    let works = usize::from(a.join().unwrap()) + usize::from(b.join().unwrap());
    assert_eq!(works, 1);
    team.finish();
  });
}

/// A look of A's that may pick a stream which no member has, against A's reclaim. `lives`: A goes
/// on, and takes what it picked.
fn r37_run(lives: bool) {
  model(move || {
    let team = Arc::new(Team::new());
    let stream = team.reserve(K, false, None);
    wake(stream.committed());

    let member = {
      let team = Arc::clone(&team);
      thread::spawn(move || match team.look(A) {
        Some((stream, ticket, false)) if lives => takes(&team, &stream, A, ticket),
        Some(_) | None => false,
      })
    };
    let driver = {
      let team = Arc::clone(&team);
      thread::spawn(move || {
        team.reclaim(A);
      })
    };

    let works = member.join().unwrap();
    driver.join().unwrap();
    // The stream is there for another member, or was in A's hands, and went with it.
    assert!(waits_for_anyone(&team, &stream) || (works && stream.is_closed()));
    team.finish();
  });
}

#[test]
fn r37_a_look_that_goes_no_further_against_its_members_reclaim() {
  r37_run(false);
}

#[test]
fn r37_a_look_that_takes_its_stream_against_its_members_reclaim() {
  r37_run(true);
}

#[test]
fn r39_a_check_in_against_a_graceful_close() {
  model(|| {
    let team = Arc::new(Team::new());
    let stream = worked(&team);
    let (marble, _) = Marble::new();

    let member = {
      let stream = Arc::clone(&stream);
      thread::spawn(move || {
        let (closed, ..) = checked_in(stream.check_in(A, Some(marble), false));
        assert!(!closed);
      })
    };
    let driver = {
      let (team, stream) = (Arc::clone(&team), Arc::clone(&stream));
      thread::spawn(move || {
        let (ending, wakes) = counted_in(&stream, 1);
        assert!(ending.is_none());
        wake(wakes);
        wake(team.lists.closing());
      })
    };

    member.join().unwrap();
    driver.join().unwrap();
    assert!(
      !team.lists.has_ended(),
      "the lists ended over a stream that is owed its finish"
    );
    // A finds it, and nobody finds it twice.
    let rows = team.lists.rows_of(A);
    assert_eq!(rows.len(), 1);
    assert_eq!(stream.listing(), Some((rows[0], Some(A))));
    team.finish();
  });
}

#[test]
fn r40_a_finish_against_its_teams_sweep() {
  model(|| {
    let team = Arc::new(Team::new());
    let stream = worked(&team);
    assert!(settle_and_tell(&stream, at(0, false), OutcomeKind::Answered, true).is_none());
    let (marble, drops) = Marble::new();
    let (closed, ..) = checked_in(stream.check_in(A, Some(marble), false));
    assert!(!closed);
    let (_, wakes) = counted_in(&stream, 1);
    wake(wakes);
    wake(team.lists.closing());
    let (_, ticket, own) = team.look(A).expect("A's stream is listed for its finish");
    assert!(own);

    // What goes below, in order: the stream's tail, and its end. Its lock is one of loom's: between
    // the check-out and the tail, and between the sweep and the end, the other thread may run.
    let log = Arc::new(Mutex::new(Vec::new()));
    let member = {
      let (stream, log) = (Arc::clone(&stream), Arc::clone(&log));
      thread::spawn(move || {
        let (checked, _, wakes) = stream.check_out(A, ticket);
        wake(wakes);
        let Checked::Finish(state) = checked else {
          return;
        };
        log.lock().unwrap().push("tail");
        let (_, _, ending) = checked_in(stream.check_in(A, None, false));
        log.lock().unwrap().extend(ending.map(|_| "ended"));
        drop(state);
      })
    };
    let driver = {
      let (team, log) = (Arc::clone(&team), Arc::clone(&log));
      thread::spawn(move || {
        let ran = team.sweep();
        log
          .lock()
          .unwrap()
          .extend(ran.endings.iter().map(|_| "ended"));
        drop(ran);
      })
    };

    member.join().unwrap();
    driver.join().unwrap();
    let log = core::mem::take(&mut *log.lock().unwrap());
    assert!(
      matches!(log.as_slice(), ["tail", "ended"] | ["ended"]),
      "the stream's end came before its tail, or twice, or never: {log:?}"
    );
    assert_eq!(drops.load(Ordering::SeqCst), 1);
    team.finish();
  });
}

/// A look of A's, which may join the line, against `act`, an act of the driver's that takes A's
/// place out of the line; and one listing, for whoever is free. No other member stands, and A waits
/// only where it is woken for another look.
fn turned_out_run(act: fn(&Lists<u8, U1>) -> Wakes) {
  model(move || {
    let policy = TeamPolicy::new(TeamClock::monotonic(), |_| None, |_| None);
    let lists = Arc::new(Lists::<u8, U1>::new(1, policy, Array([false])));
    let waker = MemberWaker::thread();
    wake(lists.open(A, Waker::from(Arc::clone(&waker))));

    let member = {
      let (lists, waker) = (Arc::clone(&lists), Arc::clone(&waker));
      thread::spawn(move || {
        waker.run().enter();
        let looked = lists.look(A);
        wake(looked.wakes);
        waker.run().leave();
        matches!(looked.look, Look::Waiting)
      })
    };
    let driver = {
      let lists = Arc::clone(&lists);
      thread::spawn(move || wake(act(&lists)))
    };
    let producer = {
      let lists = Arc::clone(&lists);
      thread::spawn(move || {
        let mut wakes = Wakes::none();
        assert!(lists.push(0, &7, None, &mut wakes).is_some());
        wake(wakes);
      })
    };

    let waits = member.join().unwrap();
    driver.join().unwrap();
    producer.join().unwrap();
    assert!(
      !waits || waker.run().is_woken(),
      "the member waits, and nothing is left to wake it"
    );
  });
}

#[test]
fn a_pass_against_a_member_that_joins_the_line() {
  turned_out_run(|lists| lists.pass_over(A));
}

#[test]
fn a_reclaim_against_a_member_that_joins_the_line() {
  turned_out_run(|lists| lists.leave(A).wakes);
}
