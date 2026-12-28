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

/// Builds a standalone keyed producer and its backing parts for single-threaded unit tests.
fn standalone_producer<K, C, U>(
  depth: [usize; 2],
  placer: U,
  observer: StdArc<dyn crate::Observer>,
) -> (
  crate::keyed::Producer<K, C, crate::fixtures::keyed::Parcel, Ticket, crate::Priority, U>,
  StdArc<
    StreamTable<
      K,
      C,
      crate::fixtures::keyed::Parcel,
      Ticket,
      crate::keyed::intake::RestedAs<Ticket, crate::fixtures::keyed::Kept, Movable>,
      typenum::U2,
    >,
  >,
  Arc<crate::driver::Record>,
  Arc<LateLends<Ticket>>,
)
where
  K: Eq + Hash + Send + Sync + 'static,
  C: Ord + Send + Sync + 'static,
  U: crate::keyed::Placer<K> + Send + Sync + 'static,
{
  let policy = TeamPolicy::new(crate::policy::TeamClock::monotonic(), |_| None, |_| None);
  let late = Arc::new(LateMarks::new());
  let lends = Arc::new(LateLends::new());
  let table = StreamTable::new(
    Shape {
      mobility: MobilityKind::Movable,
      width: NonZeroUsize::new(1).expect("non-zero width"),
      max_streams: None,
      released_scopes: crate::DEFAULT_RELEASED_SCOPES,
      depth: Array([
        NonZeroUsize::new(depth[0]).expect("non-zero depth"),
        NonZeroUsize::new(depth[1]).expect("non-zero depth"),
      ]),
      policy: policy.clone(),
      express: Array([false, false]),
      plan: (),
    },
    late,
    Arc::clone(&lends),
    Waker::noop().clone(),
  );
  let (record, token) = crate::driver::Record::new();
  let quarantine = Arc::new(crate::quarantine::Quarantine::new(0));
  let checks = StdArc::new(crate::keyed::producer::Checks::new(
    Arc::clone(&record),
    quarantine,
    |_| None,
    observer,
  ));
  let producer = crate::keyed::Producer::new(checks, StdArc::clone(&table), placer, policy, token);
  (producer, table, record, lends)
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct BombValue {
  id: u64,
  panics: bool,
}

impl Drop for BombValue {
  fn drop(&mut self) {
    if self.panics {
      panic!("bomb value {} drop panicked", self.id);
    }
  }
}

#[test]
fn dropping_unpolled_reserve_owned_catches_panicking_key_drop() {
  use std::panic::{AssertUnwindSafe, catch_unwind};

  use crate::{
    Priority,
    keyed::{Address, Pull},
  };

  let (producer, _table, _record, _lends) =
    standalone_producer::<BombValue, BombValue, _>([4, 4], Pull, StdArc::new(()));
  let fut = {
    let address = Address::new(BombValue {
      id: 1,
      panics: true,
    })
    .under(BombValue {
      id: 10,
      panics: false,
    });
    producer.reserve_owned(&address, Priority::Batch)
  };
  let dropped = catch_unwind(AssertUnwindSafe(move || drop(fut)));
  assert!(
    dropped.is_ok(),
    "dropping an unpolled reserve_owned future must catch a panicking key destructor"
  );
}

#[test]
fn dropping_unpolled_reserve_owned_catches_panicking_scope_drop() {
  use std::panic::{AssertUnwindSafe, catch_unwind};

  use crate::{
    Priority,
    keyed::{Address, Pull},
  };

  let (producer, _table, _record, _lends) =
    standalone_producer::<BombValue, BombValue, _>([4, 4], Pull, StdArc::new(()));
  let fut = {
    let address = Address::new(BombValue {
      id: 2,
      panics: false,
    })
    .under(BombValue {
      id: 20,
      panics: true,
    });
    producer.reserve_owned(&address, Priority::Batch)
  };
  let dropped = catch_unwind(AssertUnwindSafe(move || drop(fut)));
  assert!(
    dropped.is_ok(),
    "dropping an unpolled reserve_owned future must catch a panicking scope destructor"
  );
}

#[test]
fn completed_reserve_owned_catches_panicking_key_drop() {
  use core::{
    future::Future,
    pin::pin,
    task::{Context, Poll},
  };
  use std::panic::{AssertUnwindSafe, catch_unwind};

  use crate::{
    Priority, Stopping,
    keyed::{Address, Pull},
  };

  let (producer, _table, record, _lends) =
    standalone_producer::<BombValue, BombValue, _>([4, 4], Pull, StdArc::new(()));
  record.refuse_where_none(Unanswered::Stopped(Stopping::Graceful));
  let fut = {
    let address = Address::new(BombValue {
      id: 3,
      panics: true,
    });
    producer.reserve_owned(&address, Priority::Batch)
  };
  let polled = catch_unwind(AssertUnwindSafe(move || {
    let mut fut = pin!(fut);
    let mut cx = Context::from_waker(Waker::noop());
    matches!(fut.as_mut().poll(&mut cx), Poll::Ready(Err(_)))
  }));
  assert!(
    matches!(polled, Ok(true)),
    "completing reserve_owned with a refusal must catch a panicking key destructor"
  );
}

struct BombPlacer;

impl crate::keyed::Placer<u8> for BombPlacer {
  fn place(&self, _key: &u8, _members: &crate::keyed::Members<'_>) -> Option<MemberIndex> {
    None
  }
}

impl Drop for BombPlacer {
  fn drop(&mut self) {
    panic!("placer drop panicked");
  }
}

#[test]
fn dropping_last_producer_catches_panicking_placer_drop() {
  use std::panic::{AssertUnwindSafe, catch_unwind};

  let (producer, _table, _record, _lends) =
    standalone_producer::<u8, u8, _>([4, 4], BombPlacer, StdArc::new(()));
  let dropped = catch_unwind(AssertUnwindSafe(move || drop(producer)));
  assert!(
    dropped.is_ok(),
    "dropping the last keyed producer must catch a panicking placer destructor"
  );
}

#[test]
fn dropping_reserve_owned_catches_last_panicking_placer_drop() {
  use std::panic::{AssertUnwindSafe, catch_unwind};

  use crate::{Priority, keyed::Address};

  let (producer, _table, _record, _lends) =
    standalone_producer::<u8, u8, _>([4, 4], BombPlacer, StdArc::new(()));
  let fut = producer.reserve_owned(&Address::new(K), Priority::Batch);
  drop(producer);
  let dropped = catch_unwind(AssertUnwindSafe(move || drop(fut)));
  assert!(
    dropped.is_ok(),
    "dropping a reserve_owned future holding the last placer must catch its drop panic"
  );
}

#[test]
fn a_streams_depth_is_that_of_the_lane_it_was_opened_in() {
  use crate::{
    Priority, TryRefused,
    keyed::{Address, Pull},
  };

  // One item fits in a stream that is opened in Interactive, and three in one of Batch.
  let (producer, _table, _record, _lends) =
    standalone_producer::<u8, u8, _>([1, 3], Pull, StdArc::new(()));
  let reserve = |key, lane| producer.try_reserve(&Address::new(key), lane);
  let _held = [
    Priority::Batch,
    Priority::Interactive,
    Priority::Interactive,
  ]
  .map(|lane| reserve(K, lane).expect("the stream is one of Batch"));
  assert!(matches!(reserve(K, Priority::Batch), Err(TryRefused::Full)));
  let _other = reserve(K + 1, Priority::Interactive).expect("it opens its key's stream");
  assert!(matches!(
    reserve(K + 1, Priority::Batch),
    Err(TryRefused::Full)
  ));
}
