use core::{cell::RefCell, marker::PhantomData, task::Waker, time::Duration};
use std::sync::mpsc;

use fairlane::Moment;
use futures_channel::oneshot;

use super::*;
use crate::{
  Activity, Build, Fate, Generation, Limit, MemberIndex, Outcome, ShutdownReport, Stopping,
  Unbuilt, Work,
  after::Position,
  body::Works,
  catch::let_go,
  cell::{DownstreamCell, LateMarks, Owed, Taken},
  claim::{Claims, Guarded},
  entry::{Checked, CheckedIn},
  envelope::Envelope,
  fixtures::{
    CountsSettled, Settling, Ticket, Watched, keyed as harness, keyed::Kept, keyed::KeyedStream,
    keyed::KeyedTable, keyed::KeyedWay, keyed::Parcel, keyed::room, keyed::states_gone,
    keyed::table_of, table::A, table::lost, table::member, table::wake,
  },
  flusher::FlusherCell,
  heartbeat::{Beat, Heartbeat, Reading, RunWord},
  keyed::{Movable, intake::RestedAs},
  lists::Look,
  member::LaunchSlot,
  pooled::{Band, Inlet},
  record::{Changes, Counted, Raised, Stop},
  requests::GenRequestCell,
  supervisor::{Change, MemberKind},
  sync::{AtomicBool, AtomicUsize, Ordering},
  table::{Stream, open_from},
  team::Tally,
};

std::thread_local! {
  /// A law's hook, which a sample runs once, just before it reads the cells' word.
  static BEFORE_THE_CELLS: RefCell<Option<Box<dyn FnOnce()>>> = const { RefCell::new(None) };
}

std::thread_local! {
  /// Whether a law asked that the wake after the next end fact, on this thread, panic.
  static PANIC_AFTER_THE_NEXT_END_FACT: core::cell::Cell<bool> = const { core::cell::Cell::new(false) };
}

/// A law's hook: the wake that follows the next end fact queued on this thread panics, as a
/// supervisor's runtime waker can.
pub(crate) fn panic_after_the_next_end_fact() {
  PANIC_AFTER_THE_NEXT_END_FACT.with(|panics| panics.set(true));
}

/// Panics where a law asked that the wake after this end fact panic.
pub(super) fn after_an_end_fact_is_queued() {
  if PANIC_AFTER_THE_NEXT_END_FACT.with(|panics| panics.replace(false)) {
    panic!("a runtime's wake that panics");
  }
}

/// Runs the law's hook, where one was set on this thread.
pub(super) fn before_the_cells() {
  let hook = BEFORE_THE_CELLS.with(|hook| hook.borrow_mut().take());
  if let Some(hook) = hook {
    hook();
  }
}

const fn graceful(deadline: Option<u64>) -> Raised {
  Raised {
    stopping: Stopping::Graceful,
    limit: secs(deadline),
    grace: None,
  }
}

/// A graceful stop whose deadline comes after `deadline` seconds, with a grace of `grace`.
const fn graceful_by(deadline: u64, grace: u64) -> Raised {
  Raised {
    stopping: Stopping::Graceful,
    limit: secs(Some(deadline)),
    grace: secs(Some(grace)),
  }
}

const fn aborting(grace: Option<u64>) -> Raised {
  Raised {
    stopping: Stopping::Aborting,
    limit: secs(grace),
    grace: None,
  }
}

const fn secs(secs: Option<u64>) -> Option<Duration> {
  match secs {
    Some(secs) => Some(Duration::from_secs(secs)),
    None => None,
  }
}

#[test]
fn two_stops_merge() {
  // The first stop raised, the second, and what one take answers: the merge's table, cell by cell.
  let table = [
    // Of two graceful stops, the earlier deadline stands, where none is the latest.
    (graceful(None), graceful(None), graceful(None)),
    (graceful(None), graceful(Some(2)), graceful(Some(2))),
    (graceful(Some(2)), graceful(None), graceful(Some(2))),
    (graceful(Some(1)), graceful(Some(2)), graceful(Some(1))),
    (graceful(Some(2)), graceful(Some(1)), graceful(Some(1))),
    // It stands with its own grace, or with none; and at one moment the shorter grace does.
    (graceful_by(1, 9), graceful_by(2, 3), graceful_by(1, 9)),
    (graceful_by(2, 3), graceful_by(1, 9), graceful_by(1, 9)),
    (graceful_by(1, 9), graceful(Some(2)), graceful_by(1, 9)),
    (graceful_by(2, 9), graceful(Some(1)), graceful(Some(1))),
    (graceful_by(1, 9), graceful(None), graceful_by(1, 9)),
    (graceful(None), graceful_by(1, 9), graceful_by(1, 9)),
    (graceful_by(1, 9), graceful_by(1, 3), graceful_by(1, 3)),
    (graceful_by(1, 3), graceful_by(1, 9), graceful_by(1, 3)),
    (graceful_by(1, 9), graceful(Some(1)), graceful(Some(1))),
    // An aborting stop stands over a graceful one, with its own grace, in either order.
    (graceful_by(1, 9), aborting(Some(2)), aborting(Some(2))),
    (aborting(None), graceful_by(1, 9), aborting(None)),
    (graceful(Some(1)), aborting(Some(2)), aborting(Some(2))),
    (graceful(None), aborting(None), aborting(None)),
    (aborting(Some(2)), graceful(Some(1)), aborting(Some(2))),
    (aborting(None), graceful(None), aborting(None)),
    // Of two aborting stops, the shorter grace stands, where none is the shortest.
    (aborting(None), aborting(Some(2)), aborting(None)),
    (aborting(Some(2)), aborting(None), aborting(None)),
    (aborting(Some(1)), aborting(Some(2)), aborting(Some(1))),
    (aborting(Some(2)), aborting(Some(1)), aborting(Some(1))),
  ];
  for (first, second, merged) in table {
    let stop = Stop::new();
    stop.raise(first);
    stop.raise(second);
    assert_eq!(stop.take(), Some(merged), "{first:?}, then {second:?}");
    assert_eq!(stop.take(), None, "a take empties the flag");
  }
}

#[test]
fn a_take_answers_one_stop_and_empties_the_flag() {
  let stop = Stop::new();
  assert_eq!(stop.take(), None);
  stop.raise(aborting(Some(1)));
  assert_eq!(stop.take(), Some(aborting(Some(1))));
  assert_eq!(stop.take(), None);
  // A stop raised after the take is the next take's, alone.
  stop.raise(graceful(Some(3)));
  assert_eq!(stop.take(), Some(graceful(Some(3))));
}

#[test]
fn a_count_that_reaches_zero_raises_one_graceful_stop() {
  let (record, first) = Record::new();
  let second = first.clone();
  let third = second.clone();
  drop(first);
  drop(third);
  assert_eq!(record.stop.take(), None, "a token still lives");
  drop(second);
  assert_eq!(record.stop.take(), Some(graceful(None)));
  assert_eq!(record.stop.take(), None, "one raise");
}

#[test]
fn a_later_write_of_one_number_stands_over_an_earlier_one() {
  let changes = Changes::new();
  assert_eq!(changes.take().count(), 0);
  changes.write(Change::RestartLimit(3));
  changes.write(Change::StallTimeout(Some(Limit::Unlimited)));
  changes.write(Change::Backoff(Duration::from_secs(1)));
  changes.write(Change::RestartLimit(5));
  changes.write(Change::StallTimeout(None));
  assert_eq!(
    changes.take().collect::<Vec<_>>(),
    [
      Change::RestartLimit(5),
      Change::Backoff(Duration::from_secs(1)),
      Change::StallTimeout(None),
    ]
  );
  assert_eq!(changes.take().count(), 0, "a take empties them");
}

#[test]
fn a_downstreams_panics_are_counted_in_a_row() {
  let (record, _input) = Record::new();
  record.faulted();
  record.faulted();
  record.faulted();
  assert_eq!(record.faults(), 3);
  record.sent();
  assert_eq!(record.faults(), 0);
  assert_eq!(record.clears.load(Ordering::SeqCst), 1);
  // A `sent` at zero writes nothing.
  record.sent();
  assert_eq!(record.clears.load(Ordering::SeqCst), 1);
  record.faulted();
  assert_eq!(record.faults(), 1);
}

#[test]
fn a_count_of_panics_at_its_top_stays_there() {
  let (record, _input) = Record::new();
  record.faults.store(usize::MAX, Ordering::SeqCst);
  record.faulted();
  assert_eq!(record.faults(), usize::MAX);
}

#[test]
fn d125_a_sample_reports_parked_only_between_two_equal_heartbeats() {
  let member = Member::new(MemberIndex::new(0), Generation::new(0));
  let heartbeat = std::sync::Arc::new(Heartbeat::new());
  let beat = std::sync::Arc::new(Beat::new());
  let run = RunWord::new();
  let claims = Claims::<Ticket>::new();
  // A door's wait is parked in the clone: the member wrote `Emitting`, and parked it.
  assert_eq!(
    heartbeat.set(&beat, Activity::Emitting, None, true, true),
    Ok(())
  );
  let cell = DownstreamCell::<u32, u32>::new();
  assert_eq!(cell.fill(1, &mut Vec::new()), Ok(()));
  let Taken::Held((clone, _)) = cell.take(None) else {
    panic!("the clone rests in its cell");
  };
  assert!(
    cell
      .put(clone, Some(Waker::noop().clone()), &LateMarks::new())
      .is_ok()
  );

  // Two equal readings: the wait reads parked.
  let request = GenRequestCell::new();
  let sampled = sample(
    member,
    &heartbeat,
    &run,
    &cell,
    &request,
    &LateMarks::new(),
    &claims,
    3,
  );
  assert!(sampled.sample.parked);
  assert!(!sampled.vacated);
  assert_eq!(sampled.sample.heartbeat, heartbeat.read());
  assert_eq!((sampled.sample.turns, sampled.sample.in_hand), (3, 0));

  // A write between the two readings: the wait does not read parked, and the second reading is
  // the one answered.
  let writing = (
    std::sync::Arc::clone(&heartbeat),
    std::sync::Arc::clone(&beat),
  );
  BEFORE_THE_CELLS.with(|hook| {
    *hook.borrow_mut() = Some(Box::new(move || {
      let (heartbeat, beat) = writing;
      assert_eq!(heartbeat.progress(&beat), Ok(()));
    }));
  });
  let before: Reading = heartbeat.read();
  let sampled = sample(
    member,
    &heartbeat,
    &run,
    &cell,
    &request,
    &LateMarks::new(),
    &claims,
    3,
  );
  assert!(!sampled.sample.parked);
  assert_ne!(sampled.sample.heartbeat, before);
  assert_eq!(sampled.sample.heartbeat, heartbeat.read());
}

#[test]
fn a_sample_reads_a_vacated_cell() {
  let member = Member::new(MemberIndex::new(0), Generation::new(0));
  let heartbeat = Heartbeat::new();
  let run = RunWord::new();
  let claims = Claims::<Ticket>::new();
  let cell = DownstreamCell::<u32, u32>::new();
  let request = GenRequestCell::new();
  // A cell that was never filled does not read vacated.
  let sampled = sample(
    member,
    &heartbeat,
    &run,
    &cell,
    &request,
    &LateMarks::new(),
    &claims,
    0,
  );
  assert!(!sampled.vacated && !sampled.sample.parked);

  assert_eq!(cell.fill(1, &mut Vec::new()), Ok(()));
  assert!(matches!(cell.take(None), Taken::Held(_)));
  assert!(cell.vacate(&LateMarks::new()).is_ok());
  let sampled = sample(
    member,
    &heartbeat,
    &run,
    &cell,
    &request,
    &LateMarks::new(),
    &claims,
    0,
  );
  assert!(sampled.vacated);
  assert!(!sampled.sample.parked);
}

/// What one test's generation is made of: a channel of the tests' items, and a downstream that
/// logs.
type Gen = Reach<
  crate::cell::ReceiverCell<
    crate::fixtures::Message,
    crate::pooled::Band<crate::Priority>,
    fairlane::DefaultPolicy<crate::pooled::Band<crate::Priority>>,
  >,
  Ticket,
  crate::fixtures::Edge<u64>,
>;

/// The ways of such a generation's team.
type Way = crate::ways::Pool<
  crate::fixtures::Item,
  Ticket,
  crate::Priority,
  fairlane::DefaultPolicy<crate::pooled::Band<crate::Priority>>,
>;

/// A team's ways, over the two halves of its channel.
fn way(tx: crate::fixtures::Tx, rx: crate::fixtures::Rx) -> Way {
  let (record, _input) = Record::new();
  crate::fixtures::pool(tx, rx, &crate::fixtures::resolved(1, 1), &record)
}

/// The enlistment of `clone` into `reach`, as the team's driver makes it.
fn enlist<W: Ways<Claim = Ticket>>(
  reach: &Reach<W::Cells, Ticket, crate::fixtures::Edge<u64>>,
  way: &W,
  flusher: &FlusherCell<crate::fixtures::Edge<u64>>,
  clone: crate::fixtures::Edge<u64>,
  letting: &mut Letting<Ticket, crate::fixtures::Edge<u64>>,
  caught: &mut Vec<Caught>,
) -> Enlisted {
  let (record, _input) = Record::new();
  let lends = LateLends::new();
  let team = TeamWords {
    flusher: Waker::noop(),
    record: &record,
    lends: &lends,
  };
  reach.enlist(
    way,
    flusher,
    clone,
    &mut OnDriver::<_, _, u64>::new(None, team, letting, caught),
  )
}

/// A generation of a thread member, with its two cells empty.
fn generation() -> Gen {
  Reach::new(
    Member::new(MemberIndex::new(0), Generation::new(0)),
    crate::park::MemberWaker::thread(),
    Arc::new(crate::cell::ReceiverCell::new()),
  )
}

/// A flusher whose cell holds its first clone, of `below`'s.
fn flusher_of(
  below: &crate::fixtures::Below<u64>,
) -> crate::flusher::Flusher<crate::fixtures::Edge<u64>> {
  let flusher = crate::flusher::Flusher::new();
  assert!(flusher.cell().fill(below.edge()).is_ok());
  flusher
}

#[test]
fn a_generations_words_are_born_woken() {
  let reach = generation();
  assert!(reach.waker().run().read().woken);
  assert!(!reach.stop().is_raised());
  assert_eq!(reach.heartbeat().read(), Reading::BUILD);
}

/// A waker that, woken, takes once from a receiver cell, as the member that it wakes would, and
/// keeps what that take answered.
struct Takes {
  cell: std::sync::Arc<
    crate::cell::ReceiverCell<
      crate::fixtures::Message,
      crate::pooled::Band<crate::Priority>,
      fairlane::DefaultPolicy<crate::pooled::Band<crate::Priority>>,
    >,
  >,
  took: std::sync::Mutex<Option<crate::cell::Took>>,
}

impl std::task::Wake for Takes {
  fn wake(self: std::sync::Arc<Self>) {
    self.wake_by_ref();
  }

  fn wake_by_ref(self: &std::sync::Arc<Self>) {
    let mut batch = Vec::new();
    let polled = self.cell.poll_take(
      &mut core::task::Context::from_waker(Waker::noop()),
      &mut batch,
      &fairlane::Quota::up_to(4),
      0,
      &mut Vec::new(),
    );
    if let core::task::Poll::Ready(took) = polled {
      *self
        .took
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(took);
    }
  }
}

#[test]
fn an_enlistment_fills_the_receiver_cell_first() {
  let log = crate::fixtures::Log::default();
  let below = crate::fixtures::Below::new(8, &log);
  let flusher = flusher_of(&below);
  let resolved = crate::fixtures::resolved(1, 4);
  let (tx, rx) = crate::fixtures::channel(&resolved);
  let way = way(tx.clone(), rx);
  // An item waits in the channel: a take that finds the receiver cell filled takes it at once.
  let (ticket, _stub) = Ticket::new(1, &log);
  let permit = tx
    .try_reserve(crate::pooled::Band::Work(crate::Priority::Batch))
    .expect("the lane has room");
  let envelope = crate::envelope::Envelope::new(crate::fixtures::Item::new(1), ticket);
  assert!(crate::pooled::send(permit, envelope).is_ok());
  let reach = generation();
  // The member waits for its enlistment in its downstream cell; the fill there wakes it, and it
  // takes from its receiver cell at once.
  let takes = std::sync::Arc::new(Takes {
    cell: std::sync::Arc::clone(reach.cells()),
    took: std::sync::Mutex::new(None),
  });
  let waker = Waker::from(std::sync::Arc::clone(&takes));
  let mut caught = Vec::new();
  assert_eq!(
    reach.downstream().look(&waker, &mut caught).ok(),
    Some(crate::cell::Looked::Empty)
  );
  let mut letting = Letting::default();

  assert!(matches!(
    enlist(
      &reach,
      &way,
      flusher.cell(),
      below.edge(),
      &mut letting,
      &mut caught
    ),
    Enlisted::Done
  ));
  // The receiver cell was filled first: the woken member's take found work.
  assert_eq!(
    *takes
      .took
      .lock()
      .unwrap_or_else(std::sync::PoisonError::into_inner),
    Some(crate::cell::Took::Work)
  );
  assert_eq!(
    reach.downstream().look(&waker, &mut caught).ok(),
    Some(crate::cell::Looked::Filled)
  );
  assert!(letting.is_empty());
  assert!(caught.is_empty());
}

#[test]
fn an_enlistment_waits_for_the_flushers_first_clone() {
  let log = crate::fixtures::Log::default();
  let below = crate::fixtures::Below::new(8, &log);
  let flusher = crate::flusher::Flusher::<crate::fixtures::Edge<u64>>::new();
  let resolved = crate::fixtures::resolved(1, 4);
  let (tx, rx) = crate::fixtures::channel(&resolved);
  let way = way(tx, rx);
  let reach = generation();
  let (record, _input) = Record::new();
  let mut letting = Letting::default();
  let mut caught = Vec::new();

  // The flusher's first clone panics at the first sample: no member is enlisted, and nothing of
  // the generation changes; the clone goes to the lists.
  let made = crate::flusher::first_clone(
    &flusher,
    &record,
    || -> crate::fixtures::Edge<u64> { panic!("a clone that panics") },
    &mut caught,
  );
  assert!(!made);
  assert!(!matches!(
    enlist(
      &reach,
      &way,
      flusher.cell(),
      below.edge(),
      &mut letting,
      &mut caught
    ),
    Enlisted::Done
  ));
  assert_eq!(
    reach.downstream().look(Waker::noop(), &mut caught).ok(),
    Some(crate::cell::Looked::Empty)
  );
  // The team's ways were not asked: no receiver of theirs is out.
  assert_eq!((letting.clones.len(), letting.rest.len()), (1, 0));
  let clone = below.edge();

  // The next sample makes the flusher's clone: the enlistment goes in.
  assert!(crate::flusher::first_clone(
    &flusher,
    &record,
    || below.edge(),
    &mut caught
  ));
  assert!(matches!(
    enlist(
      &reach,
      &way,
      flusher.cell(),
      clone,
      &mut letting,
      &mut caught
    ),
    Enlisted::Done
  ));
  assert_eq!(
    reach.downstream().look(Waker::noop(), &mut caught).ok(),
    Some(crate::cell::Looked::Filled)
  );
  assert_eq!(
    caught.iter().map(|caught| caught.call).collect::<Vec<_>>(),
    [crate::CallbackKind::Clone]
  );
}

#[test]
fn a_reclaim_closes_the_downstream_cell_first() {
  let log = crate::fixtures::Log::default();
  let below = crate::fixtures::Below::new(8, &log);
  let flusher = flusher_of(&below);
  let resolved = crate::fixtures::resolved(1, 4);
  let (tx, rx) = crate::fixtures::channel(&resolved);
  let way = way(tx, rx);
  let lends = LateLends::new();
  let reach = generation();
  let (record, _input) = Record::new();
  let mut letting = Letting::default();
  let mut caught = Vec::new();
  let (wakes, waker) = crate::fixtures::Counter::waker();
  assert!(matches!(
    enlist(
      &reach,
      &way,
      flusher.cell(),
      below.edge(),
      &mut letting,
      &mut caught
    ),
    Enlisted::Done
  ));
  // A claim of the generation's rests, and a claim's settle reads the downstream cell: it finds
  // the cell closed already.
  let (ticket, stub) = Ticket::new(7, &log);
  let (mut guard, _origin) = crate::claim::Guarded::with_copy(ticket);
  guard.receive(crate::Priority::Batch, 0);
  assert!(reach.claims().lend(&mut vec![guard]).is_none());
  let mut driver = below.edge();

  // The member's clone goes last: the claim is settled, and the flusher's waker was called.
  let clones = below.clones();
  let went_last = std::sync::Arc::new(AtomicBool::new(false));
  below.on_edge_drop({
    let (stub, went_last) = (
      std::sync::Arc::clone(&stub),
      std::sync::Arc::clone(&went_last),
    );
    move || {
      went_last.store(
        stub.outcome().is_some() && wakes.wakes() == 1,
        Ordering::SeqCst,
      )
    }
  });
  let team = TeamWords {
    flusher: &waker,
    record: &record,
    lends: &lends,
  };
  assert_eq!(
    reach
      .reclaim(
        &way,
        Some(Unanswered::Stopped(Stopping::Aborting)),
        &mut OnDriver::<_, _, u64>::new(Some(&mut driver), team, &mut letting, &mut caught)
      )
      .defect,
    None
  );
  assert_eq!(
    reach.downstream().look(Waker::noop(), &mut caught).ok(),
    Some(crate::cell::Looked::Closed)
  );
  assert_eq!(
    stub.outcome(),
    Some(Err(Unanswered::Stopped(Stopping::Aborting)))
  );
  // The member's clone rested: the act let it go itself, and no list holds it. The mark was told on
  // the driver's own clone.
  assert!(letting.clones.is_empty());
  assert_eq!(below.clones(), clones - 1);
  assert!(went_last.load(Ordering::SeqCst));
  assert_eq!(letting.origins, [7]);
  assert_eq!(below.marks().len(), 1);
  assert!(caught.is_empty());
}

#[test]
fn a_pass_that_finds_nothing_clones_nothing() {
  let log = crate::fixtures::Log::default();
  let below = crate::fixtures::Below::new(8, &log);
  let flusher = flusher_of(&below);
  let resolved = crate::fixtures::resolved(1, 4);
  let (tx, rx) = crate::fixtures::channel(&resolved);
  let way = way(tx, rx);
  let lends = LateLends::new();
  // The driver's own clone.
  let mut own = below.edge();
  let reach = generation();
  let (record, _input) = Record::new();
  let mut letting = Letting::default();
  let mut caught = Vec::new();
  assert!(matches!(
    enlist(
      &reach,
      &way,
      flusher.cell(),
      below.edge(),
      &mut letting,
      &mut caught
    ),
    Enlisted::Done
  ));
  let clones = below.clones();
  assert!(!flusher.words().is_raised());

  // No wait is parked: the pass calls no `clone`, and raises no flusher.
  let made = core::cell::Cell::new(0_usize);
  reach.pass_on(
    &way,
    crate::heartbeat::Standing::Parked,
    |_| {
      made.set(made.get() + 1);
      below.edge()
    },
    &mut OnDriver::<_, _, u64>::new(
      Some(&mut own),
      TeamWords {
        flusher: flusher.waker(),
        record: &record,
        lends: &lends,
      },
      &mut letting,
      &mut caught,
    ),
  );
  assert_eq!(made.get(), 0);
  assert_eq!(below.clones(), clones);
  assert!(!flusher.words().is_raised());
  assert!(letting.is_empty());

  // A door's wait parked in the clone: the pass changes it for a fresh one, and raises the
  // flusher; and last it lets the old clone go itself, so that what it holds goes on at once.
  let crate::cell::Taken::Held((clone, _)) = reach.downstream().take(None) else {
    panic!("the clone rests in its cell");
  };
  assert!(
    reach
      .downstream()
      .put(clone, Some(Waker::noop().clone()), &LateMarks::new())
      .is_ok()
  );
  let (wakes, waker) = crate::fixtures::Counter::waker();
  let went_last = std::sync::Arc::new(AtomicBool::new(false));
  below.on_edge_drop({
    let went_last = std::sync::Arc::clone(&went_last);
    move || went_last.store(wakes.wakes() == 1, Ordering::SeqCst)
  });
  reach.pass_on(
    &way,
    crate::heartbeat::Standing::Parked,
    |_| below.edge(),
    &mut OnDriver::<_, _, u64>::new(
      Some(&mut own),
      TeamWords {
        flusher: &waker,
        record: &record,
        lends: &lends,
      },
      &mut letting,
      &mut caught,
    ),
  );
  assert!(!reach.downstream().is_parked());
  assert!(went_last.load(Ordering::SeqCst));
  assert_eq!(below.clones(), clones);
  assert!(letting.is_empty());
  assert!(caught.is_empty());
}

#[test]
fn a_sample_refills_a_vacated_cell() {
  let log = crate::fixtures::Log::default();
  let below = crate::fixtures::Below::new(8, &log);
  let flusher = flusher_of(&below);
  let resolved = crate::fixtures::resolved(1, 4);
  let (tx, rx) = crate::fixtures::channel(&resolved);
  let way = way(tx, rx);
  let lends = LateLends::new();
  // The driver's own clone.
  let mut own = below.edge();
  let reach = generation();
  let (record, _input) = Record::new();
  let mut letting = Letting::default();
  let mut caught = Vec::new();
  assert!(matches!(
    enlist(
      &reach,
      &way,
      flusher.cell(),
      below.edge(),
      &mut letting,
      &mut caught
    ),
    Enlisted::Done
  ));
  // The member let its clone go, and waits for a fresh one.
  let crate::cell::Taken::Held((clone, _)) = reach.downstream().take(None) else {
    panic!("the clone rests in its cell");
  };
  drop(clone);
  assert!(reach.downstream().vacate(&LateMarks::new()).is_ok());
  let (wakes, waker) = crate::fixtures::Counter::waker();
  assert_eq!(
    reach.downstream().look(&waker, &mut caught).ok(),
    Some(crate::cell::Looked::Empty)
  );

  // The sample refills it, and the fill wakes the member.
  let sample = reach.sample(
    &way,
    0,
    |_| below.edge(),
    &LateMarks::new(),
    &mut OnDriver::<_, _, u64>::new(
      Some(&mut own),
      TeamWords {
        flusher: Waker::noop(),
        record: &record,
        lends: &lends,
      },
      &mut letting,
      &mut caught,
    ),
  );
  assert!(!sample.parked);
  assert_eq!(wakes.wakes(), 1);
  assert!(!reach.downstream().is_vacated());
  assert_eq!(record.faults(), 0);

  // A refill whose clone panics: the count moves once, and both cells are closed, which wakes the
  // member; no claim is closed.
  let crate::cell::Taken::Held((clone, _)) = reach.downstream().take(None) else {
    panic!("the clone rests in its cell");
  };
  drop(clone);
  assert!(reach.downstream().vacate(&LateMarks::new()).is_ok());
  let _ = reach.sample(
    &way,
    0,
    |_| -> crate::fixtures::Edge<u64> { panic!("a clone that panics") },
    &LateMarks::new(),
    &mut OnDriver::<_, _, u64>::new(
      Some(&mut own),
      TeamWords {
        flusher: Waker::noop(),
        record: &record,
        lends: &lends,
      },
      &mut letting,
      &mut caught,
    ),
  );
  assert_eq!(record.faults(), 1);
  assert_eq!(
    reach.downstream().look(Waker::noop(), &mut caught).ok(),
    Some(crate::cell::Looked::Closed)
  );
  assert_eq!(
    caught.iter().map(|caught| caught.call).collect::<Vec<_>>(),
    [crate::CallbackKind::Clone]
  );
}

/// A runtime's waker whose wake panics.
struct PanicsAtWake;

impl std::task::Wake for PanicsAtWake {
  fn wake(self: std::sync::Arc<Self>) {
    panic!("a runtime's wake that panics");
  }
}

#[test]
fn a_signal_whose_runtime_wake_panics_keeps_the_panic() {
  let reach: Gen = Reach::new(
    Member::new(MemberIndex::new(0), Generation::new(0)),
    crate::park::MemberWaker::task(),
    Arc::new(crate::cell::ReceiverCell::new()),
  );
  // The task's poll puts its runtime's waker in its place; that waker panics when woken.
  let runtime = Waker::from(std::sync::Arc::new(PanicsAtWake));
  let mut task = core::pin::pin!(crate::park::attended(
    std::sync::Arc::clone(reach.waker()),
    core::future::pending::<()>(),
  ));
  assert!(
    task
      .as_mut()
      .poll(&mut core::task::Context::from_waker(&runtime))
      .is_pending()
  );

  // The stop is raised, and the wake's panic is kept: nothing unwinds the driver.
  let mut caught = Vec::new();
  reach.signal(&mut caught);
  assert!(reach.stop().is_raised());
  assert_eq!(caught.len(), 1);
  assert_eq!(caught[0].call, CallbackKind::Waker);
}

/// A door may wait under a waker of its own, and whoever polls it may poll only what was woken. The
/// signal wakes each such wait, once, and leaves it where it stands; a wait under the member's own
/// waker is woken with its member.
#[test]
fn a_signal_wakes_each_door_that_waits_under_its_own_waker() {
  use crate::requests::{ErasedReply, ErasedReserve, ParkedRequest};

  let log = crate::fixtures::Log::default();
  let below = crate::fixtures::Below::<u64>::new(0, &log);
  let late = LateMarks::new();
  for reply in [false, true] {
    // A request's door, a door that waits for room below, and one that waits for a flush.
    let reach = generation();
    let mut caught = Vec::new();
    let ((asks, asking), (room, waiting), (flush, flushing)) = (
      crate::fixtures::Counter::waker(),
      crate::fixtures::Counter::waker(),
      crate::fixtures::Counter::waker(),
    );
    let request = if reply {
      ParkedRequest::Reply(ErasedReply::new(7_u32))
    } else {
      ParkedRequest::Reserve(ErasedReserve::new(HookReserve::new(|| {})))
    };
    assert!(reach.request().park(request, asking).is_ok());
    let cell = reach.downstream();
    assert!(cell.fill(below.edge(), &mut caught).is_ok());
    let Taken::Held((clone, None)) = cell.take(None) else {
      panic!("a clone rests here, with no wait parked in it");
    };
    assert!(cell.put(clone, Some(waiting), &late).is_ok());
    let Taken::Held((clone, parked, false)) = cell.take_flushing(&flushing) else {
      panic!("a clone rests here, with no waiter of a flush");
    };
    let put = cell.put_flushed(clone, parked, Some(flushing), &late);
    assert!(matches!(put, Ok(None)));

    reach.signal(&mut caught);
    assert_eq!(
      [asks.wakes(), room.wakes(), flush.wakes()],
      [1; 3],
      "reply: {reply}"
    );
    assert!(reach.request().has_parked());
    assert_eq!(reach.request().is_parked(), !reply);
    assert!(cell.is_parked() && cell.has_waiter());
    assert!(caught.is_empty());
  }

  // A waiter of a flush stays in its cell while the clone is out for another door of its body's,
  // and once that clone is gone.
  for gone in [false, true] {
    let reach = generation();
    let mut caught = Vec::new();
    let (flush, flushing) = crate::fixtures::Counter::waker();
    let cell = reach.downstream();
    assert!(cell.fill(below.edge(), &mut caught).is_ok());
    let Taken::Held((clone, parked, false)) = cell.take_flushing(&flushing) else {
      panic!("a clone rests here, with no waiter of a flush");
    };
    let put = cell.put_flushed(clone, parked, Some(flushing), &late);
    assert!(matches!(put, Ok(None)));
    let Taken::Held((clone, None)) = cell.take(None) else {
      panic!("a clone rests here, with no wait parked in it");
    };
    if gone {
      assert!(cell.vacate(&late).is_ok());
    }
    reach.signal(&mut caught);
    assert_eq!(flush.wakes(), 1, "gone: {gone}");
    drop(clone);
    assert!(caught.is_empty());
  }
}

#[test]
fn a_reclaim_whose_flusher_wake_panics_completes() {
  let log = crate::fixtures::Log::default();
  let below = crate::fixtures::Below::new(8, &log);
  let flusher = flusher_of(&below);
  let resolved = crate::fixtures::resolved(1, 4);
  let (tx, rx) = crate::fixtures::channel(&resolved);
  let way = way(tx, rx);
  let lends = LateLends::new();
  let reach = generation();
  let (record, _input) = Record::new();
  let mut letting = Letting::default();
  let mut caught = Vec::new();
  assert!(matches!(
    enlist(
      &reach,
      &way,
      flusher.cell(),
      below.edge(),
      &mut letting,
      &mut caught
    ),
    Enlisted::Done
  ));
  let mut driver = below.edge();
  // The team's flusher waker, as the act calls it, panics.
  let panics = Waker::from(std::sync::Arc::new(PanicsAtWake));
  let team = TeamWords {
    flusher: &panics,
    record: &record,
    lends: &lends,
  };

  assert_eq!(
    reach
      .reclaim(
        &way,
        Some(Unanswered::Stopped(Stopping::Aborting)),
        &mut OnDriver::<_, _, u64>::new(Some(&mut driver), team, &mut letting, &mut caught)
      )
      .defect,
    None
  );
  // Every cell was closed before the raise, and the raise's panic is kept.
  assert_eq!(
    reach.downstream().look(Waker::noop(), &mut Vec::new()).ok(),
    Some(crate::cell::Looked::Closed)
  );
  assert_eq!(caught.len(), 1);
  assert_eq!(caught[0].call, CallbackKind::Waker);
}

/// Whether `field`, `size` bytes long, lies wholly within the `whole` bytes that begin at `base`.
fn within(base: usize, whole: usize, field: usize, size: usize) -> bool {
  field >= base && field + size <= base + whole
}

#[test]
fn a_generations_words_are_two_allocations() {
  use core::mem::size_of;

  let reach = generation();
  // The heartbeat and the stop signal lie in one allocation, the words'.
  let words = std::sync::Arc::as_ptr(reach.words()).addr();
  let whole = size_of::<Words>();
  let heartbeat = core::ptr::from_ref(reach.heartbeat()).addr();
  let stop = core::ptr::from_ref(reach.stop()).addr();
  assert!(within(
    words,
    whole,
    heartbeat,
    size_of::<crate::heartbeat::Heartbeat>()
  ));
  assert!(within(
    words,
    whole,
    stop,
    size_of::<crate::stop::StopSignal>()
  ));
  // The run word lies in the other, the waker's, which holds nothing of the words'.
  let waker = std::sync::Arc::as_ptr(reach.waker()).addr();
  let run = core::ptr::from_ref(reach.waker().run()).addr();
  assert!(within(
    waker,
    size_of::<crate::park::MemberWaker>(),
    run,
    size_of::<crate::heartbeat::RunWord>()
  ));
  assert!(!within(words, whole, run, 1));
}

#[test]
fn a_guards_lists_left_whole_let_their_values_go_under_a_catch() {
  let log = crate::fixtures::Log::default();
  let below = crate::fixtures::Below::<u64>::new(8, &log);
  let mut letting = Letting::<Ticket, crate::fixtures::Edge<u64>>::default();
  letting.clones.push(below.edge());
  letting
    .payloads
    .push(Box::new("a payload that nobody took"));
  // From now on an edge's drop panics: the lists go whole, with no guard to take them.
  below.shatter_edges();
  let unwound = std::panic::catch_unwind(core::panic::AssertUnwindSafe(move || drop(letting)));
  assert!(
    unwound.is_ok(),
    "the lists let what they hold go under a catch"
  );
  assert_eq!(below.clones(), 0);
}

#[test]
fn a_vacated_generation_adds_no_late_batch_while_its_last_is_undrained() {
  let log = crate::fixtures::Log::default();
  let below = crate::fixtures::Below::new(8, &log);
  let flusher = flusher_of(&below);
  let resolved = crate::fixtures::resolved(1, 1);
  let (tx, rx) = crate::fixtures::channel(&resolved);
  let way = way(tx, rx);
  let lends = LateLends::new();
  // The driver's own clone.
  let mut own = below.edge();
  let reach = generation();
  let (record, _input) = Record::new();
  let late = LateMarks::new();
  let mut letting = Letting::default();
  let mut caught = Vec::new();
  assert!(matches!(
    enlist(
      &reach,
      &way,
      flusher.cell(),
      below.edge(),
      &mut letting,
      &mut caught
    ),
    Enlisted::Done
  ));
  // Two cycles: in each, the member's clone panics, and is let go; with a batch of one, the
  // member owes one mark for want of a clone; the flusher is held, and drains only when told.
  for mark in [7_u64, 8] {
    let crate::cell::Taken::Held((clone, _)) = reach.downstream().take(None) else {
      panic!("the clone rests in its cell");
    };
    drop(clone);
    assert!(reach.downstream().vacate(&late).is_ok());
    let owed = Owed::settled(mark, Position::in_lane(0, mark), Fate::Whole);
    assert!(matches!(
      reach.downstream().owe(owed, &late),
      Ok(crate::cell::Moved::Late)
    ));
    // While that mark waits undrained, the sample does not refill the cell: the member can make
    // no second batch.
    let clones = below.clones();
    let _ = reach.sample(
      &way,
      0,
      |_| below.edge(),
      &late,
      &mut OnDriver::<_, _, u64>::new(
        Some(&mut own),
        TeamWords {
          flusher: Waker::noop(),
          record: &record,
          lends: &lends,
        },
        &mut letting,
        &mut caught,
      ),
    );
    assert!(reach.downstream().is_vacated());
    assert_eq!(
      below.clones(),
      clones,
      "no clone is made for a refill that waits"
    );
    // The flusher's round drains this generation's one batch; the next sample refills the cell.
    let mut drained = Vec::new();
    late.drain(&mut drained);
    assert_eq!(
      drained
        .iter()
        .map(|owed| *owed.origin())
        .collect::<Vec<_>>(),
      [mark]
    );
    let _ = reach.sample(
      &way,
      0,
      |_| below.edge(),
      &late,
      &mut OnDriver::<_, _, u64>::new(
        Some(&mut own),
        TeamWords {
          flusher: Waker::noop(),
          record: &record,
          lends: &lends,
        },
        &mut letting,
        &mut caught,
      ),
    );
    assert!(!reach.downstream().is_vacated());
  }
  assert!(caught.is_empty());
}

#[test]
fn a_samples_refill_takes_three_locks() {
  let log = crate::fixtures::Log::default();
  let below = crate::fixtures::Below::new(8, &log);
  let flusher = flusher_of(&below);
  let resolved = crate::fixtures::resolved(1, 1);
  let (tx, rx) = crate::fixtures::channel(&resolved);
  let way = way(tx, rx);
  let lends = LateLends::new();
  // The driver's own clone.
  let mut own = below.edge();
  let reach = generation();
  let (record, _input) = Record::new();
  let late = LateMarks::new();
  let mut letting = Letting::default();
  let mut caught = Vec::new();
  assert!(matches!(
    enlist(
      &reach,
      &way,
      flusher.cell(),
      below.edge(),
      &mut letting,
      &mut caught
    ),
    Enlisted::Done
  ));
  // The member let its clone go, owed one mark for want of one, and the flusher drained it.
  let crate::cell::Taken::Held((clone, _)) = reach.downstream().take(None) else {
    panic!("the clone rests in its cell");
  };
  drop(clone);
  assert!(reach.downstream().vacate(&late).is_ok());
  let owed = Owed::settled(7, Position::in_lane(0, 7), Fate::Whole);
  assert!(matches!(
    reach.downstream().owe(owed, &late),
    Ok(crate::cell::Moved::Late)
  ));
  let mut drained = Vec::new();
  late.drain(&mut drained);
  assert_eq!(drained.len(), 1);
  // The sample that refills the cell takes the downstream cell's lock for its word, the request
  // cell's lock for its parked-reserve word, the claims' lock for their count, and the downstream
  // cell's lock again for its refill: four, and none of the late marks'.
  let fresh = below.edge();
  let before = crate::sync::locks_taken();
  let _ = reach.sample(
    &way,
    0,
    move |_| fresh,
    &late,
    &mut OnDriver::<_, _, u64>::new(
      Some(&mut own),
      TeamWords {
        flusher: Waker::noop(),
        record: &record,
        lends: &lends,
      },
      &mut letting,
      &mut caught,
    ),
  );
  assert_eq!(crate::sync::locks_taken() - before, 4);
  assert!(!reach.downstream().is_vacated());
  assert!(caught.is_empty());
}

#[test]
fn an_enlistment_put_off_holds_nothing_of_the_callers() {
  let log = crate::fixtures::Log::default();
  let below = crate::fixtures::Below::new(8, &log);
  let flusher = crate::flusher::Flusher::<crate::fixtures::Edge<u64>>::new();
  let resolved = crate::fixtures::resolved(1, 4);
  let (tx, rx) = crate::fixtures::channel(&resolved);
  let way = way(tx, rx);
  let reach = generation();
  let mut letting = Letting::default();
  let mut caught = Vec::new();
  // The flusher's cell was never filled, and from now on an edge's drop panics.
  let clone = below.edge();
  below.shatter_edges();
  let enlisted = enlist(
    &reach,
    &way,
    flusher.cell(),
    clone,
    &mut letting,
    &mut caught,
  );
  assert!(!matches!(enlisted, Enlisted::Done));

  // Its driver drops the answer, to enlist again later: nothing unwinds, and both cells stay
  // empty. The guard lets the clone go, under a catch.
  assert!(drops_whole(enlisted), "the answer's drop unwinds");
  assert_eq!(
    reach.downstream().look(Waker::noop(), &mut caught).ok(),
    Some(crate::cell::Looked::Empty)
  );
  let mut batch = Vec::new();
  assert_eq!(
    reach.cells().poll_take(
      &mut core::task::Context::from_waker(Waker::noop()),
      &mut batch,
      &fairlane::Quota::up_to(1),
      0,
      &mut caught,
    ),
    core::task::Poll::Ready(crate::cell::Took::Unfilled)
  );
  assert!(drops_whole(letting), "the lists' drop unwinds");
  assert!(caught.is_empty());
}

/// Whether `value`'s drop returned, with no unwind.
fn drops_whole<T>(value: T) -> bool {
  std::panic::catch_unwind(core::panic::AssertUnwindSafe(move || drop(value))).is_ok()
}

/// Reserve test fixture that runs a hook when released or dropped.
struct HookReserve(Option<Box<dyn FnOnce() + Send>>);

impl HookReserve {
  fn new(hook: impl FnOnce() + Send + 'static) -> Self {
    Self(Some(Box::new(hook)))
  }
}

impl Drop for HookReserve {
  fn drop(&mut self) {
    if let Some(hook) = self.0.take() {
      hook();
    }
  }
}

impl crate::requests::ReleaseReserve for HookReserve {
  fn release(self, caught: &mut Vec<Caught>) {
    let_go(self, CallbackKind::Waker, caught);
  }
}

#[test]
fn a_sample_reads_a_parked_request_reserve_and_not_a_reply() {
  use crate::requests::{ErasedReply, ErasedReserve, ParkedRequest};

  let member = Member::new(MemberIndex::new(0), Generation::new(0));
  let heartbeat = std::sync::Arc::new(Heartbeat::new());
  let beat = std::sync::Arc::new(Beat::new());
  let run = RunWord::new();
  let claims = Claims::<Ticket>::new();
  let downstream = DownstreamCell::<u32, u32>::new();
  let request = GenRequestCell::new();
  assert_eq!(
    heartbeat.set(&beat, Activity::Requesting, None, true, true),
    Ok(())
  );

  // A parked request reserve reads parked when both heartbeat readings match.
  assert!(
    request
      .park(
        ParkedRequest::Reserve(ErasedReserve::new(HookReserve::new(|| {}))),
        Waker::noop().clone(),
      )
      .is_ok()
  );
  let sampled = sample(
    member,
    &heartbeat,
    &run,
    &downstream,
    &request,
    &LateMarks::new(),
    &claims,
    1,
  );
  assert!(sampled.sample.parked);

  // A heartbeat write between the two readings clears `parked`.
  let writing = (
    std::sync::Arc::clone(&heartbeat),
    std::sync::Arc::clone(&beat),
  );
  BEFORE_THE_CELLS.with(|hook| {
    *hook.borrow_mut() = Some(Box::new(move || {
      let (heartbeat, beat) = writing;
      assert_eq!(heartbeat.progress(&beat), Ok(()));
    }));
  });
  let sampled = sample(
    member,
    &heartbeat,
    &run,
    &downstream,
    &request,
    &LateMarks::new(),
    &claims,
    1,
  );
  assert!(!sampled.sample.parked);

  // Replace with a parked reply: a reply does not read parked.
  let _ = request.take();
  assert!(
    request
      .park(
        ParkedRequest::Reply(ErasedReply::new(42_u32)),
        Waker::noop().clone(),
      )
      .is_ok()
  );
  let sampled = sample(
    member,
    &heartbeat,
    &run,
    &downstream,
    &request,
    &LateMarks::new(),
    &claims,
    1,
  );
  assert!(!sampled.sample.parked);
}

#[test]
fn a_pass_releases_a_parked_request_reserve_and_leaves_a_reply() {
  use crate::requests::{ErasedReply, ErasedReserve, ParkedRequest};

  let log = crate::fixtures::Log::default();
  let below = crate::fixtures::Below::new(8, &log);
  let flusher = flusher_of(&below);
  let resolved = crate::fixtures::resolved(1, 4);
  let (tx, rx) = crate::fixtures::channel(&resolved);
  let way = way(tx, rx);
  let lends = LateLends::new();
  // The driver's own clone.
  let mut own = below.edge();
  let reach = generation();
  let (record, _input) = Record::new();
  let mut letting = Letting::default();
  let mut caught = Vec::new();
  assert!(matches!(
    enlist(
      &reach,
      &way,
      flusher.cell(),
      below.edge(),
      &mut letting,
      &mut caught
    ),
    Enlisted::Done
  ));

  let released = std::sync::Arc::new(AtomicUsize::new(0));
  let (wakes, waker) = crate::fixtures::Counter::waker();
  assert!(
    reach
      .request()
      .park(
        ParkedRequest::Reserve(ErasedReserve::new(HookReserve::new({
          let released = std::sync::Arc::clone(&released);
          move || {
            released.fetch_add(1, Ordering::SeqCst);
          }
        }))),
        waker.clone(),
      )
      .is_ok()
  );
  let clones = below.clones();
  reach.pass_on(
    &way,
    Standing::Parked,
    |_| below.edge(),
    &mut OnDriver::<_, _, u64>::new(
      Some(&mut own),
      TeamWords {
        flusher: flusher.waker(),
        record: &record,
        lends: &lends,
      },
      &mut letting,
      &mut caught,
    ),
  );
  assert_eq!(released.load(Ordering::SeqCst), 1);
  assert_eq!(wakes.wakes(), 1);
  assert!(!reach.request().is_parked());
  assert_eq!(below.clones(), clones);
  assert!(!flusher.words().is_raised());
  assert!(letting.is_empty());

  // A parked reply stays on pass_on, and wakes nobody.
  assert!(
    reach
      .request()
      .park(ParkedRequest::Reply(ErasedReply::new(7_u32)), waker)
      .is_ok()
  );
  reach.pass_on(
    &way,
    Standing::InPoll,
    |_| below.edge(),
    &mut OnDriver::<_, _, u64>::new(
      Some(&mut own),
      TeamWords {
        flusher: flusher.waker(),
        record: &record,
        lends: &lends,
      },
      &mut letting,
      &mut caught,
    ),
  );
  assert_eq!(wakes.wakes(), 1);
  assert!(reach.request().has_parked());
  assert!(caught.is_empty());
}

#[test]
fn a_reclaim_closes_the_request_cell_after_claims_and_before_receiver() {
  use crate::requests::{ErasedReply, ErasedReserve, ParkedRequest};

  /// A parked reply that notes its withdrawal, and holds a value of a caller's.
  struct Withdrawable {
    withdrawn: std::sync::Arc<AtomicBool>,
    _held: crate::fixtures::DropsWith,
  }

  let log = crate::fixtures::Log::default();
  let below = crate::fixtures::Below::new(8, &log);
  let flusher = flusher_of(&below);
  let resolved = crate::fixtures::resolved(1, 4);
  let (tx, rx) = crate::fixtures::channel(&resolved);
  let way = way(tx, rx);
  let lends = LateLends::new();
  let reach = generation();
  let (record, _input) = Record::new();
  let mut letting = Letting::default();
  let mut caught = Vec::new();
  assert!(matches!(
    enlist(
      &reach,
      &way,
      flusher.cell(),
      below.edge(),
      &mut letting,
      &mut caught
    ),
    Enlisted::Done
  ));

  // Park a wait in the receiver cell with a waker that records when the receiver cell closes.
  let events = std::sync::Arc::new(std::sync::Mutex::new(Vec::<&'static str>::new()));
  let recv_waker = {
    let events = std::sync::Arc::clone(&events);
    crate::fixtures::DropsWith::waker(move || {
      events.lock().unwrap().push("receiver_closed");
    })
  };
  let mut batch = Vec::new();
  assert!(
    reach
      .cells()
      .poll_take(
        &mut core::task::Context::from_waker(&recv_waker),
        &mut batch,
        &resolved.quota(),
        0,
        &mut caught,
      )
      .is_pending()
  );
  drop(recv_waker);

  // Lend a claim so reclaim settles it before closing the request cell.
  let (ticket, stub) = Ticket::new(7, &log);
  let (mut guard, _origin) = crate::claim::Guarded::with_copy(ticket);
  guard.receive(crate::Priority::Batch, 0);
  assert!(reach.claims().lend(&mut vec![guard]).is_none());

  // Park a reserve whose release observes that downstream is closed, claims are settled, and
  // receiver is not yet closed.
  let (req_wakes, req_waker) = crate::fixtures::Counter::waker();
  assert!(
    reach
      .request()
      .park(
        ParkedRequest::Reserve(ErasedReserve::new(HookReserve::new({
          let events = std::sync::Arc::clone(&events);
          let downstream = Arc::clone(reach.downstream());
          let stub = std::sync::Arc::clone(&stub);
          move || {
            assert!(downstream.is_closed(), "downstream closed before request");
            assert!(stub.outcome().is_some(), "claims settled before request");
            events.lock().unwrap().push("request_closed");
          }
        }))),
        req_waker,
      )
      .is_ok()
  );

  let mut driver = below.edge();
  let team = TeamWords {
    flusher: flusher.waker(),
    record: &record,
    lends: &lends,
  };
  assert_eq!(
    reach
      .reclaim(
        &way,
        Some(Unanswered::Stopped(Stopping::Aborting)),
        &mut OnDriver::<_, _, u64>::new(Some(&mut driver), team, &mut letting, &mut caught)
      )
      .defect,
    None
  );
  assert!(reach.request().is_closed());
  assert_eq!(req_wakes.wakes(), 1);
  assert!(letting.replies.is_empty(), "reserves never go to the guard");
  assert_eq!(
    *events.lock().unwrap(),
    ["request_closed", "receiver_closed"]
  );
  assert!(caught.is_empty());

  // Reclaiming over a parked reply withdraws it in the act, and moves what it holds into
  // `letting.replies` for the guard.
  let reach2 = generation();
  assert!(matches!(
    enlist(
      &reach2,
      &way,
      flusher.cell(),
      below.edge(),
      &mut letting,
      &mut caught
    ),
    Enlisted::Done
  ));
  let reply_dropped = std::sync::Arc::new(AtomicUsize::new(0));
  let withdrawn = std::sync::Arc::new(AtomicBool::new(false));
  let (reply_wakes, reply_waker) = crate::fixtures::Counter::waker();
  let held = crate::fixtures::DropsWith::new({
    let reply_dropped = std::sync::Arc::clone(&reply_dropped);
    move || {
      reply_dropped.fetch_add(1, Ordering::SeqCst);
    }
  });
  let reply = Withdrawable {
    withdrawn: std::sync::Arc::clone(&withdrawn),
    _held: held,
  };
  assert!(
    reach2
      .request()
      .park(
        ParkedRequest::Reply(ErasedReply::withdrawn_by(reply, |reply, _| {
          if let Some(reply) = reply.downcast_mut::<Withdrawable>() {
            reply.withdrawn.store(true, Ordering::SeqCst);
          }
        })),
        reply_waker,
      )
      .is_ok()
  );
  assert_eq!(
    reach2
      .reclaim(
        &way,
        Some(Unanswered::Stopped(Stopping::Aborting)),
        &mut OnDriver::<_, _, u64>::new(
          Some(&mut driver),
          TeamWords {
            flusher: flusher.waker(),
            record: &record,
            lends: &lends
          },
          &mut letting,
          &mut caught
        )
      )
      .defect,
    None
  );
  assert!(reach2.request().is_closed());
  assert_eq!(reply_wakes.wakes(), 1);
  assert!(withdrawn.load(Ordering::SeqCst));
  assert_eq!(letting.replies.len(), 1);
  assert_eq!(reply_dropped.load(Ordering::SeqCst), 0);
  drop(letting);
  assert_eq!(reply_dropped.load(Ordering::SeqCst), 1);
  assert!(caught.is_empty());
}

#[test]
#[cfg_attr(miri, ignore)]
fn driver_drop_closes_every_generation_before_dropping_parked_replies() {
  use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

  use crate::{
    Build, Event, Fault, Member, Observer, Priority, Turn, Unbuilt, Work,
    requests::{ErasedReply, ErasedReserve, ParkedRequest, ServiceCell},
  };

  struct NoopWork;
  impl Work for NoopWork {
    type Item = crate::fixtures::Message;
    type Output = u64;
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    fn work(&mut self, _: &mut (), _: &mut Turn<'_, Self>) -> Result<(), Fault<Self::Fault>> {
      Ok(())
    }
  }

  struct NoopBuild;
  impl Build for NoopBuild {
    type State = NoopWork;
    type Error = core::convert::Infallible;

    fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(NoopWork)
    }
  }

  struct RecordingObserver {
    drop_panics: std::sync::Arc<AtomicUsize>,
  }

  impl Observer for RecordingObserver {
    fn observe(&self, event: &Event) {
      if let Event::CallbackPanicked(panicked) = event
        && panicked.call() == crate::CallbackKind::Drop
      {
        self.drop_panics.fetch_add(1, Ordering::SeqCst);
      }
    }
  }

  let log = crate::fixtures::Log::default();
  let below = crate::fixtures::Below::<u64>::new(8, &log);
  let resolved = crate::fixtures::resolved(2, 1);
  let policy =
    crate::policy::TeamPolicy::new(crate::policy::TeamClock::monotonic(), |_| None, |_| None);
  let (tx, rx) = fairlane::channel_with(resolved.bands().clone(), policy).expect("channel");
  let (record, _token) = Record::new();
  let quarantine = Arc::new(crate::quarantine::Quarantine::new(0));
  let way = crate::fixtures::pool(tx.clone(), rx.clone(), &resolved, &record);
  let late = Arc::new(LateMarks::new());
  let lends = Arc::new(crate::claim::LateLends::new());
  let flusher = Arc::new(crate::flusher::Flusher::new());
  assert!(flusher.cell().fill(below.edge()).is_ok());
  let (facts_tx, facts_rx) = futures_channel::mpsc::unbounded();
  let (supervisor, initial_actions) = crate::supervisor::Supervisor::launch(
    resolved.team(),
    resolved.width(),
    crate::supervisor::MemberKind::Thread,
    fairlane::Moment::from_nanos(0),
  );
  let drop_panics = std::sync::Arc::new(AtomicUsize::new(0));
  let observer: std::sync::Arc<dyn Observer> = std::sync::Arc::new(RecordingObserver {
    drop_panics: std::sync::Arc::clone(&drop_panics),
  });
  let mut driver = Driver::<
    agnostic_lite::tokio::TokioRuntime,
    ThreadMode<NoopBuild, Works<NoopWork>>,
    crate::ways::Pool<
      crate::fixtures::Message,
      Ticket,
      Priority,
      crate::policy::TeamPolicy<crate::pooled::Band<Priority>>,
    >,
    crate::fixtures::Edge<u64>,
  >::new(DriverConfig {
    launch: tokio::time::Instant::now(),
    team_options: resolved.team().clone(),
    supervisor,
    initial_actions,
    facts_tx,
    facts_rx,
    way: crate::fixtures::pool(tx.clone(), rx.clone(), &resolved, &record),
    quarantine,
    record,
    late,
    lends,
    flusher: Arc::clone(&flusher),
    services: Arc::new(ServiceCell::empty()),
    driver_clone: below.edge(),
    build: std::sync::Arc::new(NoopBuild),
    observer,
    #[cfg(all(feature = "test-util", not(loom)))]
    stepper: None,
    #[cfg(feature = "replay")]
    tape: None,
    mode: core::marker::PhantomData,
  });

  // Generation 0 holds a parked reply whose drop checks that gen 0's receiver and gen 1's request
  // reserve & receiver have already been closed/released, then panics to verify Guard reporting.
  let reach0 = Reach::new(
    Member::new(MemberIndex::new(0), Generation::new(1)),
    crate::park::MemberWaker::thread(),
    Arc::new(crate::cell::ReceiverCell::new()),
  );
  let reach1 = Reach::new(
    Member::new(MemberIndex::new(1), Generation::new(1)),
    crate::park::MemberWaker::thread(),
    Arc::new(crate::cell::ReceiverCell::new()),
  );
  let mut letting = Letting::default();
  let mut caught = Vec::new();
  assert!(matches!(
    enlist(
      &reach0,
      &way,
      flusher.cell(),
      below.edge(),
      &mut letting,
      &mut caught
    ),
    Enlisted::Done
  ));
  assert!(matches!(
    enlist(
      &reach1,
      &way,
      flusher.cell(),
      below.edge(),
      &mut letting,
      &mut caught
    ),
    Enlisted::Done
  ));

  let recv0_closed = std::sync::Arc::new(AtomicBool::new(false));
  let recv1_closed = std::sync::Arc::new(AtomicBool::new(false));
  let gen1_reserve_released = std::sync::Arc::new(AtomicBool::new(false));
  let reply_saw_all_closed = std::sync::Arc::new(AtomicBool::new(false));

  // Park waiters in both receivers so close drops their wakers.
  let mut batch = Vec::new();
  let r0_waker = {
    let flag = std::sync::Arc::clone(&recv0_closed);
    crate::fixtures::DropsWith::waker(move || flag.store(true, Ordering::SeqCst))
  };
  assert!(
    reach0
      .cells()
      .poll_take(
        &mut core::task::Context::from_waker(&r0_waker),
        &mut batch,
        &resolved.quota(),
        0,
        &mut caught,
      )
      .is_pending()
  );
  drop(r0_waker);

  let r1_waker = {
    let flag = std::sync::Arc::clone(&recv1_closed);
    crate::fixtures::DropsWith::waker(move || flag.store(true, Ordering::SeqCst))
  };
  assert!(
    reach1
      .cells()
      .poll_take(
        &mut core::task::Context::from_waker(&r1_waker),
        &mut batch,
        &resolved.quota(),
        0,
        &mut caught,
      )
      .is_pending()
  );
  drop(r1_waker);

  assert!(
    reach1
      .request()
      .park(
        ParkedRequest::Reserve(ErasedReserve::new(HookReserve::new({
          let released = std::sync::Arc::clone(&gen1_reserve_released);
          move || released.store(true, Ordering::SeqCst)
        }))),
        Waker::noop().clone(),
      )
      .is_ok()
  );

  assert!(
    reach0
      .request()
      .park(
        ParkedRequest::Reply(ErasedReply::new(crate::fixtures::DropsWith::new({
          let recv0_closed = std::sync::Arc::clone(&recv0_closed);
          let recv1_closed = std::sync::Arc::clone(&recv1_closed);
          let gen1_reserve_released = std::sync::Arc::clone(&gen1_reserve_released);
          let saw = std::sync::Arc::clone(&reply_saw_all_closed);
          move || {
            let all = recv0_closed.load(Ordering::SeqCst)
              && recv1_closed.load(Ordering::SeqCst)
              && gen1_reserve_released.load(Ordering::SeqCst);
            saw.store(all, Ordering::SeqCst);
            panic!("buffered response destructor panicked");
          }
        }))),
        Waker::noop().clone(),
      )
      .is_ok()
  );

  driver.places[0] = Some(DriverPlace {
    reach: reach0,
    enlisted: true,
    closed: false,
  });
  driver.places[1] = Some(DriverPlace {
    reach: reach1,
    enlisted: true,
    closed: false,
  });

  // Dropping the driver must close every generation and release gen 1's reserve BEFORE running
  // gen 0's reply destructor, catch its panic without unwinding, and report it to the observer.
  let unwound = std::panic::catch_unwind(core::panic::AssertUnwindSafe(move || drop(driver)));
  assert!(unwound.is_ok());
  assert!(
    reply_saw_all_closed.load(Ordering::SeqCst),
    "every generation's receiver and parked reserve must close before reply destructors run"
  );
  assert_eq!(drop_panics.load(Ordering::SeqCst), 1);
}

#[test]
#[cfg_attr(miri, ignore)]
fn framed_driver_drop_releases_parked_reserves_before_flusher_clone_drops() {
  use std::sync::{
    Mutex as StdMutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
  };

  use crate::{
    Build, Downstream, DownstreamClosed, Event, Fault, Member, Observer, Parent, Priority, Turn,
    Unbuilt, Work,
    requests::{ErasedReply, ErasedReserve, ParkedRequest, ReleaseReserve, ServiceCell},
  };

  struct NoopWork;
  impl Work for NoopWork {
    type Item = crate::fixtures::Message;
    type Output = u64;
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    fn work(&mut self, _: &mut (), _: &mut Turn<'_, Self>) -> Result<(), Fault<Self::Fault>> {
      Ok(())
    }
  }

  struct NoopBuild;
  impl Build for NoopBuild {
    type State = NoopWork;
    type Error = core::convert::Infallible;

    fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(NoopWork)
    }
  }

  struct CountingObserver {
    drop_panics: std::sync::Arc<AtomicUsize>,
  }

  impl Observer for CountingObserver {
    fn observe(&self, event: &Event) {
      if let Event::CallbackPanicked(panicked) = event
        && panicked.call() == crate::CallbackKind::Drop
      {
        self.drop_panics.fetch_add(1, Ordering::SeqCst);
      }
    }
  }

  struct TokenReserve(Option<Counted>);

  impl ReleaseReserve for TokenReserve {
    fn release(mut self, _caught: &mut Vec<crate::catch::Caught>) {
      drop(self.0.take());
    }
  }

  #[derive(Clone)]
  struct CheckingDownstream {
    tag: &'static str,
    service_record: Arc<Record>,
    order: std::sync::Arc<StdMutex<Vec<&'static str>>>,
    saw_zero_inputs: std::sync::Arc<AtomicBool>,
    panic_on_drop: bool,
  }

  impl Drop for CheckingDownstream {
    fn drop(&mut self) {
      if self.tag == "flusher_clone" {
        self.saw_zero_inputs.store(
          self.service_record.inputs.load(Ordering::SeqCst) == 0,
          Ordering::SeqCst,
        );
      }
      self.order.lock().unwrap().push(self.tag);
      if self.panic_on_drop {
        panic!("downstream clone drop panicked");
      }
    }
  }

  impl Downstream<u64, u64> for CheckingDownstream {
    fn poll_ready(
      &mut self,
      _: &mut core::task::Context<'_>,
      _: Parent<'_, u64>,
    ) -> core::task::Poll<Result<(), DownstreamClosed<()>>> {
      core::task::Poll::Ready(Ok(()))
    }

    fn send(&mut self, _: Parent<'_, u64>, _: u64) -> Result<(), DownstreamClosed<u64>> {
      Ok(())
    }

    fn poll_flush(&mut self, _: &mut core::task::Context<'_>) -> core::task::Poll<()> {
      core::task::Poll::Ready(())
    }
  }

  struct PayloadGuard {
    service_record: Arc<Record>,
    order: std::sync::Arc<StdMutex<Vec<&'static str>>>,
    saw_zero_inputs: std::sync::Arc<AtomicBool>,
  }

  impl Drop for PayloadGuard {
    fn drop(&mut self) {
      self.saw_zero_inputs.store(
        self.service_record.inputs.load(Ordering::SeqCst) == 0,
        Ordering::SeqCst,
      );
      self.order.lock().unwrap().push("inlet_payload");
      panic!("inlet wake payload destructor panicked");
    }
  }

  struct PanicPayloadWaker {
    service_record: Arc<Record>,
    order: std::sync::Arc<StdMutex<Vec<&'static str>>>,
    saw_zero_inputs: std::sync::Arc<AtomicBool>,
  }

  impl std::task::Wake for PanicPayloadWaker {
    fn wake(self: std::sync::Arc<Self>) {
      std::panic::panic_any(PayloadGuard {
        service_record: Arc::clone(&self.service_record),
        order: std::sync::Arc::clone(&self.order),
        saw_zero_inputs: std::sync::Arc::clone(&self.saw_zero_inputs),
      });
    }
  }

  let (service_record, service_token) = Record::new();
  assert_eq!(service_record.inputs.load(Ordering::SeqCst), 1);

  let order = std::sync::Arc::new(StdMutex::new(Vec::<&'static str>::new()));
  let flusher_saw_zero_inputs = std::sync::Arc::new(AtomicBool::new(false));
  let payload_saw_zero_inputs = std::sync::Arc::new(AtomicBool::new(false));
  let drop_panics = std::sync::Arc::new(AtomicUsize::new(0));

  let resolved = crate::fixtures::resolved(2, 1);
  let policy =
    crate::policy::TeamPolicy::new(crate::policy::TeamClock::monotonic(), |_| None, |_| None);
  let (tx, rx) = fairlane::channel_with(resolved.bands().clone(), policy).expect("channel");
  let holder = tx.clone();
  let mut held_permits = Vec::new();
  while let Ok(permit) = holder.try_reserve(crate::pooled::Band::Work(Priority::Batch)) {
    held_permits.push(permit);
  }
  let wake_waker = Waker::from(std::sync::Arc::new(PanicPayloadWaker {
    service_record: Arc::clone(&service_record),
    order: std::sync::Arc::clone(&order),
    saw_zero_inputs: std::sync::Arc::clone(&payload_saw_zero_inputs),
  }));
  let mut waiting_reserve = holder.reserve_owned(crate::pooled::Band::Work(Priority::Batch));
  assert!(
    core::future::Future::poll(
      core::pin::Pin::new(&mut waiting_reserve),
      &mut core::task::Context::from_waker(&wake_waker),
    )
    .is_pending()
  );
  drop(wake_waker);

  let (record, _team_token) = Record::new();
  let quarantine = Arc::new(crate::quarantine::Quarantine::new(0));
  let caps = Arc::new(crate::pooled::Caps::new(&resolved));
  let late = Arc::new(LateMarks::new());
  let lends = Arc::new(crate::claim::LateLends::new());
  let flusher = Arc::new(crate::flusher::Flusher::new());
  let services = Arc::new(ServiceCell::empty());
  assert!(
    flusher
      .cell()
      .fill(CheckingDownstream {
        tag: "flusher_clone",
        service_record: Arc::clone(&service_record),
        order: std::sync::Arc::clone(&order),
        saw_zero_inputs: std::sync::Arc::clone(&flusher_saw_zero_inputs),
        panic_on_drop: true,
      })
      .is_ok()
  );

  let (facts_tx, facts_rx) = futures_channel::mpsc::unbounded();
  let (launch_tx, _launch_rx) = futures_channel::oneshot::channel();
  let (shutdown_tx, mut shutdown_rx) = futures_channel::oneshot::channel();
  let (supervisor, initial_actions) = crate::supervisor::Supervisor::launch(
    resolved.team(),
    resolved.width(),
    crate::supervisor::MemberKind::Thread,
    fairlane::Moment::from_nanos(0),
  );
  let observer: std::sync::Arc<dyn Observer> = std::sync::Arc::new(CountingObserver {
    drop_panics: std::sync::Arc::clone(&drop_panics),
  });
  let inlet = Arc::new(Inlet::new(
    tx.clone(),
    Arc::clone(&record),
    Arc::clone(&quarantine),
    |_| None,
    std::sync::Arc::clone(&observer),
  ));

  let frame = FrameGuard {
    active: true,
    services: Arc::clone(&services),
    record: Arc::clone(&record),
    stops: vec![None, None],
    member_handles: vec![None, None],
    flusher_handle: None,
    shutdown_tx: Some(shutdown_tx),
    launch_tx: Some(launch_tx),
    launch_slots: vec![
      crate::member::LaunchSlot::new(),
      crate::member::LaunchSlot::new(),
    ],
  };

  let mut driver = Driver::<
    agnostic_lite::tokio::TokioRuntime,
    ThreadMode<NoopBuild, Works<NoopWork>>,
    crate::ways::Pool<
      crate::fixtures::Message,
      Ticket,
      Priority,
      crate::policy::TeamPolicy<crate::pooled::Band<Priority>>,
    >,
    CheckingDownstream,
  >::new(DriverConfig {
    launch: tokio::time::Instant::now(),
    team_options: resolved.team().clone(),
    supervisor,
    initial_actions,
    facts_tx,
    facts_rx,
    way: crate::ways::Pool::new(tx, rx, caps, inlet, Arc::clone(&record)),
    quarantine,
    record,
    late,
    lends,
    flusher: Arc::clone(&flusher),
    services,
    driver_clone: CheckingDownstream {
      tag: "driver_clone",
      service_record: Arc::clone(&service_record),
      order: std::sync::Arc::clone(&order),
      saw_zero_inputs: std::sync::Arc::clone(&flusher_saw_zero_inputs),
      panic_on_drop: false,
    },
    build: std::sync::Arc::new(NoopBuild),
    observer,
    #[cfg(all(feature = "test-util", not(loom)))]
    stepper: None,
    #[cfg(feature = "replay")]
    tape: None,
    mode: core::marker::PhantomData,
  });

  let reach0 = Reach::new(
    Member::new(MemberIndex::new(0), Generation::new(1)),
    crate::park::MemberWaker::thread(),
    Arc::new(crate::cell::ReceiverCell::new()),
  );
  let reach1 = Reach::new(
    Member::new(MemberIndex::new(1), Generation::new(1)),
    crate::park::MemberWaker::thread(),
    Arc::new(crate::cell::ReceiverCell::new()),
  );
  assert!(
    reach0
      .request()
      .park(
        ParkedRequest::Reserve(ErasedReserve::new(TokenReserve(Some(service_token)))),
        Waker::noop().clone(),
      )
      .is_ok()
  );
  assert!(
    reach1
      .request()
      .park(
        ParkedRequest::Reply(ErasedReply::new(crate::fixtures::DropsWith::new({
          let order = std::sync::Arc::clone(&order);
          move || {
            order.lock().unwrap().push("reply");
            panic!("reply destructor panicked");
          }
        }))),
        Waker::noop().clone(),
      )
      .is_ok()
  );

  driver.places[0] = Some(DriverPlace {
    reach: reach0,
    enlisted: true,
    closed: false,
  });
  driver.places[1] = Some(DriverPlace {
    reach: reach1,
    enlisted: true,
    closed: false,
  });

  let framed = FramedDriver { frame, driver };
  let unwound = std::panic::catch_unwind(core::panic::AssertUnwindSafe(move || drop(framed)));
  assert!(unwound.is_ok());
  drop(waiting_reserve);
  drop(held_permits);
  assert_eq!(service_record.inputs.load(Ordering::SeqCst), 0);
  assert!(
    flusher_saw_zero_inputs.load(Ordering::SeqCst),
    "parked request reserve holding the final service input token must release before flusher clone drops"
  );
  assert!(
    payload_saw_zero_inputs.load(Ordering::SeqCst),
    "inlet close panic payload must drop through Guard only after every generation releases its parked reserves"
  );
  assert!(shutdown_rx.try_recv().expect("shutdown report").is_some());
  assert_eq!(
    *order.lock().unwrap(),
    vec!["flusher_clone", "driver_clone", "reply", "inlet_payload"]
  );
  assert_eq!(drop_panics.load(Ordering::SeqCst), 3);
}

#[test]
#[cfg_attr(miri, ignore)]
fn framed_driver_drop_reports_cancel_wakes_and_defers_observer_panics() {
  use std::sync::{
    Mutex as StdMutex,
    atomic::{AtomicUsize, Ordering},
  };

  use crate::{
    Build, Downstream, DownstreamClosed, Event, Fault, Member, Observer, Parent, Priority, Turn,
    Unbuilt, Work, requests::ServiceCell,
  };

  struct NoopWork;
  impl Work for NoopWork {
    type Item = crate::fixtures::Message;
    type Output = u64;
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    fn work(&mut self, _: &mut (), _: &mut Turn<'_, Self>) -> Result<(), Fault<Self::Fault>> {
      Ok(())
    }
  }

  struct NoopBuild;
  impl Build for NoopBuild {
    type State = NoopWork;
    type Error = core::convert::Infallible;

    fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(NoopWork)
    }
  }

  #[derive(Clone)]
  struct LoggingDownstream {
    tag: &'static str,
    order: std::sync::Arc<StdMutex<Vec<&'static str>>>,
  }

  impl Drop for LoggingDownstream {
    fn drop(&mut self) {
      self.order.lock().unwrap().push(self.tag);
    }
  }

  impl Downstream<u64, u64> for LoggingDownstream {
    fn poll_ready(
      &mut self,
      _: &mut core::task::Context<'_>,
      _: Parent<'_, u64>,
    ) -> core::task::Poll<Result<(), DownstreamClosed<()>>> {
      core::task::Poll::Ready(Ok(()))
    }

    fn send(&mut self, _: Parent<'_, u64>, _: u64) -> Result<(), DownstreamClosed<u64>> {
      Ok(())
    }

    fn poll_flush(&mut self, _: &mut core::task::Context<'_>) -> core::task::Poll<()> {
      core::task::Poll::Ready(())
    }
  }

  struct TaggedPayload {
    tag: &'static str,
    order: std::sync::Arc<StdMutex<Vec<&'static str>>>,
  }

  impl Drop for TaggedPayload {
    fn drop(&mut self) {
      self.order.lock().unwrap().push(self.tag);
    }
  }

  struct ShutdownPanicWaker {
    order: std::sync::Arc<StdMutex<Vec<&'static str>>>,
  }

  impl std::task::Wake for ShutdownPanicWaker {
    fn wake(self: std::sync::Arc<Self>) {
      std::panic::panic_any(TaggedPayload {
        tag: "shutdown_waker_payload",
        order: std::sync::Arc::clone(&self.order),
      });
    }
  }

  struct PanickingObserver {
    waker_panics: std::sync::Arc<AtomicUsize>,
    order: std::sync::Arc<StdMutex<Vec<&'static str>>>,
  }

  impl Observer for PanickingObserver {
    fn observe(&self, event: &Event) {
      if let Event::CallbackPanicked(panicked) = event
        && panicked.call() == crate::CallbackKind::Waker
      {
        self.waker_panics.fetch_add(1, Ordering::SeqCst);
        std::panic::panic_any(TaggedPayload {
          tag: "observer_panic_payload",
          order: std::sync::Arc::clone(&self.order),
        });
      }
    }
  }

  let order = std::sync::Arc::new(StdMutex::new(Vec::<&'static str>::new()));
  let waker_panics = std::sync::Arc::new(AtomicUsize::new(0));
  let resolved = crate::fixtures::resolved(1, 1);
  let policy =
    crate::policy::TeamPolicy::new(crate::policy::TeamClock::monotonic(), |_| None, |_| None);
  let (tx, rx) = fairlane::channel_with(resolved.bands().clone(), policy).expect("channel");
  let (record, _team_token) = Record::new();
  let quarantine = Arc::new(crate::quarantine::Quarantine::new(0));
  let caps = Arc::new(crate::pooled::Caps::new(&resolved));
  let late = Arc::new(LateMarks::new());
  let lends = Arc::new(crate::claim::LateLends::new());
  let flusher = Arc::new(crate::flusher::Flusher::new());
  let services = Arc::new(ServiceCell::empty());
  assert!(
    flusher
      .cell()
      .fill(LoggingDownstream {
        tag: "flusher_clone",
        order: std::sync::Arc::clone(&order),
      })
      .is_ok()
  );

  let (facts_tx, facts_rx) = futures_channel::mpsc::unbounded();
  let (launch_tx, _launch_rx) = futures_channel::oneshot::channel();
  let (shutdown_tx, mut shutdown_rx) = futures_channel::oneshot::channel();
  let shutdown_waker = Waker::from(std::sync::Arc::new(ShutdownPanicWaker {
    order: std::sync::Arc::clone(&order),
  }));
  assert!(
    core::future::Future::poll(
      core::pin::Pin::new(&mut shutdown_rx),
      &mut core::task::Context::from_waker(&shutdown_waker),
    )
    .is_pending()
  );
  drop(shutdown_waker);

  let (supervisor, initial_actions) = crate::supervisor::Supervisor::launch(
    resolved.team(),
    resolved.width(),
    crate::supervisor::MemberKind::Thread,
    fairlane::Moment::from_nanos(0),
  );
  let observer: std::sync::Arc<dyn Observer> = std::sync::Arc::new(PanickingObserver {
    waker_panics: std::sync::Arc::clone(&waker_panics),
    order: std::sync::Arc::clone(&order),
  });
  let inlet = Arc::new(Inlet::new(
    tx.clone(),
    Arc::clone(&record),
    Arc::clone(&quarantine),
    |_| None,
    std::sync::Arc::clone(&observer),
  ));

  let frame = FrameGuard {
    active: true,
    services: Arc::clone(&services),
    record: Arc::clone(&record),
    stops: vec![None],
    member_handles: vec![None],
    flusher_handle: None,
    shutdown_tx: Some(shutdown_tx),
    launch_tx: Some(launch_tx),
    launch_slots: vec![crate::member::LaunchSlot::new()],
  };

  let driver = Driver::<
    agnostic_lite::tokio::TokioRuntime,
    ThreadMode<NoopBuild, Works<NoopWork>>,
    crate::ways::Pool<
      crate::fixtures::Message,
      Ticket,
      Priority,
      crate::policy::TeamPolicy<crate::pooled::Band<Priority>>,
    >,
    LoggingDownstream,
  >::new(DriverConfig {
    launch: tokio::time::Instant::now(),
    team_options: resolved.team().clone(),
    supervisor,
    initial_actions,
    facts_tx,
    facts_rx,
    way: crate::ways::Pool::new(tx, rx, caps, inlet, Arc::clone(&record)),
    quarantine,
    record,
    late,
    lends,
    flusher,
    services,
    driver_clone: LoggingDownstream {
      tag: "driver_clone",
      order: std::sync::Arc::clone(&order),
    },
    build: std::sync::Arc::new(NoopBuild),
    observer,
    #[cfg(all(feature = "test-util", not(loom)))]
    stepper: None,
    #[cfg(feature = "replay")]
    tape: None,
    mode: core::marker::PhantomData,
  });

  let framed = FramedDriver { frame, driver };
  let unwound = std::panic::catch_unwind(core::panic::AssertUnwindSafe(move || drop(framed)));
  assert!(unwound.is_ok());
  assert_eq!(waker_panics.load(Ordering::SeqCst), 1);
  assert_eq!(
    *order.lock().unwrap(),
    vec![
      "flusher_clone",
      "driver_clone",
      "shutdown_waker_payload",
      "observer_panic_payload",
    ]
  );
  assert!(shutdown_rx.try_recv().expect("shutdown report").is_some());
}

/// The guard, and the lists that no guard took: a reply is owed before any value of a caller's
/// goes.
#[test]
fn a_guard_settles_every_claim_before_it_lets_a_value_go() {
  for guarded in [true, false] {
    let settling = Settling::default();
    let mut letting = Letting::<CountsSettled, Watched>::default();
    letting.clones.push(settling.watch("clone"));
    letting.claims.push(Guarded::new(settling.claim()));
    let lends = LateLends::new();
    let mut late = vec![Guarded::new(settling.claim())];
    assert!(lends.hand(&mut late, &Unanswered::Stopped(Stopping::Aborting)));
    letting.lends.extend(lends.close());
    if guarded {
      drop(Guard::from_letting(letting, std::sync::Arc::new(())));
    } else {
      drop(letting);
    }
    assert_eq!(
      settling.drops(),
      [("clone", 2), ("origin", 2), ("origin", 2)],
      "guarded: {guarded}"
    );
  }
}

/// A body that no law calls.
struct Idle;

impl Work for Idle {
  type Item = crate::fixtures::Item;
  type Output = u64;
  type Answer = u64;
  type Fault = &'static str;
  type Stream = ();

  fn work(
    &mut self,
    _: &mut (),
    _: &mut crate::Turn<'_, Self>,
  ) -> Result<(), crate::Fault<Self::Fault>> {
    Ok(())
  }
}

struct IdleBuild;

impl Build for IdleBuild {
  type State = Idle;
  type Error = Infallible;

  fn build(&self, _: Member) -> Result<Idle, Unbuilt<Infallible>> {
    Ok(Idle)
  }
}

/// An observer that keeps the call of each panic it is told.
#[derive(Default)]
struct Hears(std::sync::Mutex<Vec<CallbackKind>>);

impl Observer for Hears {
  fn observe(&self, event: &Event) {
    if let Event::CallbackPanicked(panicked) = event {
      self.0.lock().unwrap().push(panicked.call());
    }
  }
}

/// The queue's policy of a [`Rig`].
type IdlePolicy = crate::policy::TeamPolicy<Band<crate::Priority>>;

/// What the parties of a team's frame share.
struct Shared<G: Claim, D> {
  record: Arc<Record>,
  flusher: Arc<Flusher<D>>,
  late: Arc<LateMarks<G::Origin>>,
  lends: Arc<LateLends<G>>,
  observer: std::sync::Arc<dyn Observer>,
}

impl<G: Claim, D> Shared<G, D> {
  /// A new team's, and the token that stands for its input. Its flusher has `clone`.
  fn new(clone: D, observer: std::sync::Arc<dyn Observer>) -> (Self, Counted) {
    let (record, input) = Record::new();
    let flusher = Arc::new(Flusher::new());
    assert!(flusher.cell().fill(clone).is_ok());
    let shared = Self {
      record,
      flusher,
      late: Arc::new(LateMarks::new()),
      lends: Arc::new(LateLends::new()),
      observer,
    };
    (shared, input)
  }
}

/// A thread-mode framed driver over `way` paired with its shutdown receiver.
type FramedWithShutdown<B, W, D> = (
  FramedDriver<agnostic_lite::tokio::TokioRuntime, ThreadMode<B, Works<<B as Build>::State>>, W, D>,
  oneshot::Receiver<ShutdownReport>,
);

/// The driver of a team of one member that was never started, over `way`, in its frame; and where
/// it answers `shutdown`.
fn framed<B, W, D>(
  way: W,
  shared: &Shared<W::Claim, D>,
  driver_clone: D,
  build: B,
) -> FramedWithShutdown<B, W, D>
where
  B: Build,
  W: Ways,
  ThreadMode<B, Works<B::State>>: DriverMode<W, Build = B>,
  D: Downstream<
      <W::Claim as Claim>::Origin,
      <ThreadMode<B, Works<B::State>> as DriverMode<W>>::Output,
    >,
{
  let resolved = crate::fixtures::resolved(1, 1);
  let services = Arc::new(ServiceCell::empty());
  let (facts_tx, facts_rx) = futures_channel::mpsc::unbounded();
  let (shutdown_tx, shutdown) = oneshot::channel();
  let (supervisor, initial_actions) = Supervisor::launch(
    resolved.team(),
    resolved.width(),
    MemberKind::Thread,
    Moment::from_nanos(0),
  );
  let frame = FrameGuard {
    active: true,
    services: Arc::clone(&services),
    record: Arc::clone(&shared.record),
    stops: vec![None],
    member_handles: vec![None],
    flusher_handle: None,
    shutdown_tx: Some(shutdown_tx),
    launch_tx: None,
    launch_slots: vec![LaunchSlot::new()],
  };
  let driver = Driver::new(DriverConfig {
    launch: tokio::time::Instant::now(),
    team_options: resolved.team().clone(),
    supervisor,
    initial_actions,
    facts_tx,
    facts_rx,
    way,
    quarantine: Arc::new(Quarantine::new(0)),
    record: Arc::clone(&shared.record),
    late: Arc::clone(&shared.late),
    lends: Arc::clone(&shared.lends),
    flusher: Arc::clone(&shared.flusher),
    services,
    driver_clone,
    build: std::sync::Arc::new(build),
    observer: std::sync::Arc::clone(&shared.observer),
    #[cfg(all(feature = "test-util", not(loom)))]
    stepper: None,
    #[cfg(feature = "replay")]
    tape: None,
    mode: PhantomData,
  });
  (FramedDriver { frame, driver }, shutdown)
}

/// A pooled thread-mode framed driver over the idle test fixtures.
type IdleFramedDriver = FramedDriver<
  agnostic_lite::tokio::TokioRuntime,
  ThreadMode<IdleBuild, Works<Idle>>,
  crate::ways::Pool<crate::fixtures::Item, Ticket, crate::Priority, IdlePolicy>,
  crate::fixtures::Edge<u64>,
>;

/// A pooled team's driver and its frame, of one member that was never started: a law calls the
/// driver's acts itself.
struct Rig {
  framed: IdleFramedDriver,
  below: crate::fixtures::Below<u64>,
  log: crate::fixtures::Log,
  hears: std::sync::Arc<Hears>,
  shutdown: oneshot::Receiver<ShutdownReport>,
  _input: Counted,
}

impl Rig {
  fn new() -> Self {
    let log = crate::fixtures::Log::default();
    let below = crate::fixtures::Below::new(8, &log);
    let hears = std::sync::Arc::new(Hears::default());
    let observer: std::sync::Arc<dyn Observer> = hears.clone();
    let resolved = crate::fixtures::resolved(1, 1);
    let policy =
      crate::policy::TeamPolicy::new(crate::policy::TeamClock::monotonic(), |_| None, |_| None);
    let (tx, rx) = fairlane::channel_with(resolved.bands().clone(), policy).expect("channel");
    let (shared, _input) = Shared::new(below.edge(), observer);
    let inlet = Arc::new(Inlet::new(
      tx.clone(),
      Arc::clone(&shared.record),
      Arc::new(Quarantine::new(0)),
      |_| None,
      std::sync::Arc::clone(&shared.observer),
    ));
    let way = crate::ways::Pool::new(
      tx,
      rx,
      Arc::new(crate::pooled::Caps::new(&resolved)),
      inlet,
      Arc::clone(&shared.record),
    );
    let (framed, shutdown) = framed(way, &shared, below.edge(), IdleBuild);
    Self {
      framed,
      below,
      log,
      hears,
      shutdown,
      _input,
    }
  }

  /// The calls whose panics the observer was told of, in order.
  fn heard(&self) -> Vec<CallbackKind> {
    self.hears.0.lock().unwrap().clone()
  }
}

/// A finish with the one blocking thread of its runtime held: the claim that a late member handed
/// back is settled, `shutdown` is answered, and the clones of the downstream are gone.
#[test]
#[cfg_attr(miri, ignore)]
fn a_finish_waits_for_no_blocking_thread() {
  let runtime = tokio::runtime::Builder::new_current_thread()
    .max_blocking_threads(1)
    .build()
    .expect("a runtime of one blocking thread");
  let (release, held) = std::sync::mpsc::channel::<()>();
  let holder = runtime.spawn_blocking(move || {
    let _ = held.recv();
  });
  let mut rig = Rig::new();
  let (ticket, stub) = Ticket::new(7, &rig.log);
  assert!(rig.framed.driver.lends.hand(
    &mut vec![crate::claim::Guarded::new(ticket)],
    &Unanswered::Stopped(Stopping::Aborting),
  ));
  assert_eq!(rig.below.clones(), 2);

  let entered = runtime.enter();
  let FramedDriver { frame, driver } = &mut rig.framed;
  driver.finish(Moment::from_nanos(0), 0, frame);
  assert_eq!(
    stub.outcome(),
    Some(Err(Unanswered::Stopped(Stopping::Aborting)))
  );
  assert!(
    rig
      .shutdown
      .try_recv()
      .expect("the finish answers")
      .is_some()
  );
  assert_eq!(rig.below.clones(), 0);
  assert!(rig.heard().is_empty());

  drop(release);
  drop(entered);
  runtime.block_on(holder).expect("the held thread returns");
}

/// Outside a runtime, each of tokio's doors panics: the observer hears so, from the guard of a
/// step, from the flusher's start, and from the finish, which let the driver's own observer go.
#[test]
#[cfg_attr(miri, ignore)]
fn a_runtimes_door_that_panics_is_told() {
  let mut rig = Rig::new();
  let FramedDriver { frame, driver } = &mut rig.framed;
  driver.letting.origins.push(7);
  driver.hand_over();
  assert_eq!(*rig.hears.0.lock().unwrap(), [CallbackKind::Waker]);

  // The refusal leaves nothing to hand over: an idle team's next turns knock on the pool no more,
  // and the next value let go is told once again.
  assert!(driver.letting.is_empty());
  driver.hand_over();
  assert_eq!(*rig.hears.0.lock().unwrap(), [CallbackKind::Waker]);
  driver.letting.origins.push(8);
  driver.hand_over();
  assert_eq!(*rig.hears.0.lock().unwrap(), [CallbackKind::Waker; 2]);

  driver.spawn_flusher(frame);
  assert_eq!(*rig.hears.0.lock().unwrap(), [CallbackKind::Waker; 3]);
  assert!(driver.flusher_ended);

  driver.finish(Moment::from_nanos(0), 0, frame);
  assert_eq!(rig.heard(), [CallbackKind::Waker; 4]);
}

/// What the flusher's task hands to a pool that refuses it: its values go here, and the observer is
/// told once.
#[test]
#[cfg_attr(miri, ignore)]
fn a_flushers_guard_that_the_pool_refuses_is_told() {
  let hears = std::sync::Arc::new(Hears::default());
  let observer: std::sync::Arc<dyn Observer> = hears.clone();
  let dropped = std::sync::Arc::new(AtomicBool::new(false));
  let origin = crate::fixtures::DropsWith::new({
    let dropped = std::sync::Arc::clone(&dropped);
    move || dropped.store(true, Ordering::SeqCst)
  });
  let guard = FlusherDropGuard::new(
    vec![origin],
    Vec::new(),
    Vec::new(),
    std::sync::Arc::clone(&observer),
  );
  drop_on_the_pool::<agnostic_lite::tokio::TokioRuntime, _>(guard, &*observer);
  assert!(dropped.load(Ordering::SeqCst));
  assert_eq!(*hears.0.lock().unwrap(), [CallbackKind::Waker]);
}

#[test]
#[cfg_attr(miri, ignore)]
fn a_publish_writes_its_rows_in_place() {
  let rig = Rig::new();
  let driver = &rig.framed.driver;
  driver.publish(Moment::from_nanos(0));
  let rows = driver.record.rows_at();
  driver.publish(Moment::from_nanos(1));
  assert_eq!(driver.record.rows_at(), rows);
}

/// A generation whose member is gone leaves the driver the last of its claims: a teardown answers
/// `shutdown` before that claim, and its origin, are let go.
#[test]
#[cfg_attr(miri, ignore)]
fn a_teardown_answers_before_a_places_last_claims_go() {
  struct OnWake<F>(F);

  impl<F: Fn() + Send + Sync + 'static> std::task::Wake for OnWake<F> {
    fn wake(self: std::sync::Arc<Self>) {
      (self.0)();
    }
  }

  let mut rig = Rig::new();
  let (ticket, stub) = Ticket::new(7, &rig.log);
  let reach = Reach::new(
    Member::new(MemberIndex::new(0), Generation::new(0)),
    crate::park::MemberWaker::thread(),
    Arc::new(crate::cell::ReceiverCell::new()),
  );
  assert!(
    reach
      .claims()
      .lend(&mut vec![crate::claim::Guarded::new(ticket)])
      .is_none()
  );
  rig.framed.driver.places[0] = Some(DriverPlace {
    reach,
    enlisted: true,
    closed: false,
  });

  let answered_first = std::sync::Arc::new(AtomicBool::new(false));
  let waker = Waker::from(std::sync::Arc::new(OnWake({
    let (stub, answered_first) = (
      std::sync::Arc::clone(&stub),
      std::sync::Arc::clone(&answered_first),
    );
    move || answered_first.store(stub.outcome().is_none(), Ordering::SeqCst)
  })));
  let Rig {
    framed,
    mut shutdown,
    ..
  } = rig;
  assert!(
    core::future::Future::poll(
      core::pin::Pin::new(&mut shutdown),
      &mut core::task::Context::from_waker(&waker),
    )
    .is_pending()
  );
  drop(framed);
  assert!(answered_first.load(Ordering::SeqCst));
  assert_eq!(stub.outcome(), Some(Err(Unanswered::Dropped)));
}

/// A keyed team's body: it answers its item with its id.
struct Answers;

impl Work for Answers {
  type Item = Parcel;
  type Output = u64;
  type Answer = u64;
  type Fault = &'static str;
  type Stream = Kept;

  fn work(
    &mut self,
    _: &mut Kept,
    turn: &mut crate::Turn<'_, Self>,
  ) -> Result<(), crate::Fault<Self::Fault>> {
    let id = turn.items()[0].id;
    assert!(turn.answer(0, id).is_ok());
    Ok(())
  }
}

struct AnswersBuild;

impl Build for AnswersBuild {
  type State = Answers;
  type Error = Infallible;

  fn build(&self, _: Member) -> Result<Answers, Unbuilt<Infallible>> {
    Ok(Answers)
  }
}

/// A claim whose origin counts its copies, and which keeps what its caller read.
struct Traced {
  origin: std::sync::Arc<()>,
  read: std::sync::Arc<std::sync::Mutex<Option<Unanswered<&'static str>>>>,
}

impl Claim for Traced {
  type Answer = u64;
  type Fault = &'static str;
  type Origin = std::sync::Arc<()>;

  fn origin(&self) -> std::sync::Arc<()> {
    std::sync::Arc::clone(&self.origin)
  }

  fn settle(self, outcome: Outcome<u64, &'static str>) {
    if let Outcome::Unanswered(why) = outcome {
      *self.read.lock().unwrap() = Some(why);
    }
  }
}

/// What a law keeps of one [`Traced`] item: its origin, and what its caller read where it was not
/// answered.
type Traces = (
  std::sync::Arc<()>,
  std::sync::Arc<std::sync::Mutex<Option<Unanswered<&'static str>>>>,
);

/// A node below that takes everything, and keeps nothing.
#[derive(Clone)]
struct TakesAll;

impl Downstream<std::sync::Arc<()>, u64> for TakesAll {
  fn poll_ready(
    &mut self,
    _: &mut core::task::Context<'_>,
    _: crate::Parent<'_, std::sync::Arc<()>>,
  ) -> core::task::Poll<Result<(), crate::DownstreamClosed<()>>> {
    core::task::Poll::Ready(Ok(()))
  }

  fn send(
    &mut self,
    _: crate::Parent<'_, std::sync::Arc<()>>,
    _: u64,
  ) -> Result<(), crate::DownstreamClosed<u64>> {
    Ok(())
  }
}

/// An open stream of a [`KeyedRig`]'s.
type TracedStream = Stream<Parcel, Traced, RestedAs<Traced, Kept, Movable>, typenum::U2>;

/// A keyed team's driver and its frame, and a producer's handle on its table. The member A is
/// enlisted, and never started: a law makes its acts.
struct KeyedRig {
  framed: FramedDriver<
    agnostic_lite::tokio::TokioRuntime,
    ThreadMode<AnswersBuild, Works<Answers>>,
    KeyedWay<Movable, Traced>,
    TakesAll,
  >,
  table: std::sync::Arc<KeyedTable<Movable, Traced>>,
  _shutdown: oneshot::Receiver<ShutdownReport>,
  _input: Counted,
}

impl KeyedRig {
  fn new() -> Self {
    harness::forget();
    let (shared, _input) = Shared::new(TakesAll, std::sync::Arc::new(()));
    let flusher = shared.flusher.waker().clone();
    let table = table_of::<Traced, Movable>(1, None, &shared.late, &shared.lends, flusher);
    let way =
      KeyedWay::<Movable, Traced>::new(std::sync::Arc::clone(&table), Arc::clone(&shared.record));
    let (framed, _shutdown) = framed(way, &shared, TakesAll, AnswersBuild);
    wake(table.lists.open(A, Waker::noop().clone()));
    crate::sync::lock(&table.streams).enlisted(A);
    Self {
      framed,
      table,
      _shutdown,
      _input,
    }
  }

  /// The table's answer to a reserve of the one key's, placed on A.
  fn lookup(&self) -> Result<TracedStream, Unanswered<Infallible>> {
    let key = std::sync::Arc::new(1);
    let placed = Some(A.index());
    self
      .table
      .lookup(&key, None, 0, false, placed, &mut Vec::new())
  }

  /// Sends one item into the key's stream.
  fn item(&self, id: u64) -> (TracedStream, Traces) {
    let stream = self.lookup().expect("the item has a stream");
    let traces: Traces = (std::sync::Arc::new(()), std::sync::Arc::default());
    let claim = Traced {
      origin: std::sync::Arc::clone(&traces.0),
      read: std::sync::Arc::clone(&traces.1),
    };
    let reserve = core::pin::pin!(stream.queue().reserve());
    let polled =
      core::future::Future::poll(reserve, &mut core::task::Context::from_waker(Waker::noop()));
    let core::task::Poll::Ready(Ok(room)) = polled else {
      panic!("the stream's queue has room");
    };
    assert!(room.send(Envelope::new(Parcel::new(id), claim)).is_ok());
    wake(stream.committed());
    (stream, traces)
  }

  /// A takes its next item, of `stream`: its claim.
  fn take(&self, stream: &TracedStream) -> Guarded<Traced> {
    let looked = self.table.lists.look(A);
    wake(looked.wakes);
    drop(looked.let_go);
    let Look::Own(_, ticket) = looked.look else {
      panic!("the stream is A's, and has an item");
    };
    let (checked, _, wakes) = stream.check_out(A, ticket);
    wake(wakes);
    assert!(matches!(checked, Checked::Work(None)));
    let mut popped = Vec::new();
    stream.queue().pop(&mut popped, &mut Vec::new());
    let received = popped.pop().expect("the item is queued");
    let (_, claim, _) = open_from(stream, received);
    claim
  }
}

/// `claim` is answered, and its mark told.
fn answer_and_tell(claim: Guarded<Traced>) {
  let (owed, after) =
    claim.settle_for_mark(Outcome::Answered(1), &Tally::new(), true, &mut Vec::new());
  let Owed::Settled {
    origin,
    at,
    counts,
    stream: Some(stream),
    ..
  } = owed
  else {
    panic!("an item of a stream owes its own mark");
  };
  assert!(stream.told(origin, at, counts).1.is_none());
  drop(after);
}

#[test]
#[cfg_attr(miri, ignore)]
fn a_dropped_frame_sweeps_its_table() {
  let rig = KeyedRig::new();
  let (stream, _) = rig.item(1);
  answer_and_tell(rig.take(&stream));
  // The stream's state rests with it, and an item is queued behind it.
  assert!(matches!(
    stream.check_in(A, Some(harness::at_rest()), false),
    CheckedIn::Open(_)
  ));
  let (_, (_, read)) = rig.item(2);
  assert!(stream.holds_a_state());
  assert_eq!(*read.lock().unwrap(), None);
  assert_eq!(states_gone(), 0);

  let KeyedRig { framed, table, .. } = rig;
  drop(framed);
  let stopped = Unanswered::Stopped(Stopping::Aborting);
  assert_eq!(*read.lock().unwrap(), Some(stopped));
  assert_eq!(states_gone(), 1);
  let refused = table.lookup(
    &std::sync::Arc::new(2),
    None,
    0,
    false,
    None,
    &mut Vec::new(),
  );
  assert!(matches!(
    refused,
    Err(Unanswered::Stopped(Stopping::Aborting))
  ));
}

/// The producer's handle on the table outlives the team, which leaves nothing in it: not what a
/// member had picked, and so not the origin that was kept for its stream's end.
#[test]
#[cfg_attr(miri, ignore)]
fn a_dropped_frame_lets_every_entry_go() {
  let rig = KeyedRig::new();
  let (stream, (origin, _)) = rig.item(1);
  rig.item(2);
  answer_and_tell(rig.take(&stream));
  assert!(matches!(
    stream.check_in(A, None, false),
    CheckedIn::Open(_)
  ));
  let second = rig.take(&stream);
  // The law's own copy, and the one that waits for the stream's end.
  assert_eq!(std::sync::Arc::strong_count(&origin), 2);

  let KeyedRig { framed, table, .. } = rig;
  drop(framed);
  // The member comes back, and goes.
  assert!(matches!(
    stream.check_in(A, Some(harness::at_rest()), false),
    CheckedIn::Closed { ending: None, .. }
  ));
  drop((second, stream));
  assert_eq!(std::sync::Arc::strong_count(&origin), 1);
  drop(table);
}

/// The next fact that `heard` brings, within ten seconds.
fn next_fact(heard: &mut UnboundedReceiver<Fact>) -> Option<Fact> {
  let until = std::time::Instant::now() + Duration::from_secs(10);
  loop {
    if let Ok(fact) = heard.try_recv() {
      return Some(fact);
    }
    if std::time::Instant::now() > until {
      return None;
    }
    std::thread::sleep(Duration::from_millis(1));
  }
}

/// Starts a thread of `me`'s in `rig`'s team, and enlists it once it is built.
fn started(
  rig: &mut harness::Rig<Movable>,
  me: Member,
) -> (Arc<harness::Place>, UnboundedReceiver<Fact>) {
  let (facts, mut heard) = futures_channel::mpsc::unbounded();
  let options = crate::fixtures::resolved(1, 1).team().clone();
  let quarantine = Arc::clone(&rig.quarantine);
  let flusher = Arc::clone(&rig.flusher);
  let (late, lends) = (Arc::clone(&rig.late), Arc::clone(&rig.lends));
  let record = Arc::clone(&rig.record);
  let spawned = rig.drive(|way, _| {
    <ThreadMode<AnswersBuild, Works<Answers>> as DriverMode<KeyedWay<Movable>>>::spawn::<
      agnostic_lite::tokio::TokioRuntime,
      crate::fixtures::Edge<u64>,
    >(
      me,
      &options,
      way,
      Arc::new(ServiceCell::empty()),
      quarantine,
      flusher.waker().clone(),
      late,
      lends,
      record,
      facts,
      std::sync::Arc::new(()),
      std::sync::Arc::new(AnswersBuild),
      None,
      #[cfg(all(feature = "test-util", not(loom)))]
      None,
    )
  });
  let Ok((reach, _)) = spawned else {
    panic!("a member's thread starts");
  };
  assert_eq!(next_fact(&mut heard), Some(Fact::Built(me)));
  let clone = rig.below.edge();
  let flusher = Arc::clone(&rig.flusher);
  let enlisted = rig.drive(|way, acts| reach.enlist(way, flusher.cell(), clone, acts));
  assert!(matches!(enlisted, Enlisted::Done));
  (Arc::new(reach), heard)
}

/// Waits until `place`'s member is parked, with no wake on its way.
fn until_parked(place: &harness::Place) {
  let until = std::time::Instant::now() + Duration::from_secs(10);
  loop {
    let run = place.waker().run().read();
    if !run.woken && !run.in_poll {
      return;
    }
    assert!(std::time::Instant::now() < until, "the member never parks");
    std::thread::sleep(Duration::from_millis(1));
  }
}

/// A look of a keyed member's joins the line, and then lets go of what the member had picked before.
/// A drop there that hangs keeps the member in the line, asleep to everything but a wake: its fence
/// and its reclaim land meanwhile. Once the drop returns the thread finds its fence, says that it
/// is back, and its place works again.
#[test]
#[cfg_attr(miri, ignore)]
fn a_member_reclaimed_as_it_joins_the_line_comes_back() {
  let mut rig = harness::Rig::<Movable>::new();
  let (place, mut heard) = started(&mut rig, A);
  let (_, first) = rig.item(harness::of(1).on(A), 10);
  until_parked(&place);
  assert_eq!(first.outcome(), Some(Ok(10)));

  // A stream that no table knows any more, whose queue holds an item with a drop that hangs. No
  // item of it is counted, so a listing of it is worth nothing.
  let (hangs, hung) = mpsc::channel();
  let (release, released) = mpsc::channel::<()>();
  let stray: KeyedStream<Movable> = {
    let other = table_of::<Ticket, Movable>(1, None, &rig.late, &rig.lends, Waker::noop().clone());
    harness::lookup::<Movable, _>(&other, harness::of(1)).expect("the item has a stream")
  };
  let (ticket, _) = Ticket::new(99, &rig.log);
  let parcel = Parcel::new(99).whose_drop(move || {
    let _ = hangs.send(());
    let _ = released.recv();
  });
  let room = room::<Movable, _>(&stray).expect("the stream's queue has room");
  assert!(room.send(Envelope::new(parcel, ticket)).is_ok());

  // The lists hold the one handle on it from here on, and A is parked: it looks once it is woken.
  let mut wakes = crate::after::Wakes::none();
  let listed = rig.table.lists.push(0, &stray, Some(A), &mut wakes);
  assert!(listed.is_some());
  drop(stray);
  wake(wakes);
  hung
    .recv_timeout(Duration::from_secs(10))
    .expect("the member's look lets the stream go");

  assert!(place.fence(place.heartbeat().read()));
  rig.reclaimer(&place, lost())();
  drop(release);
  assert_eq!(next_fact(&mut heard), Some(Fact::Late(A)));

  let next = member(0, 1);
  let (place, _heard) = started(&mut rig, next);
  let (_, second) = rig.item(harness::of(2).on(next), 20);
  until_parked(&place);
  assert_eq!(second.outcome(), Some(Ok(20)));
}

#[test]
fn a_sample_reads_a_member_that_waits_for_a_flush() {
  let member = Member::new(MemberIndex::new(0), Generation::new(0));
  let (heartbeat, run) = (Heartbeat::new(), RunWord::new());
  let claims = Claims::<Ticket>::new();
  let request = GenRequestCell::new();
  let late = LateMarks::new();
  let cell = DownstreamCell::<u32, u32>::new();
  assert_eq!(cell.fill(1, &mut Vec::new()), Ok(()));
  for (waiter, parked) in [(Some(Waker::noop().clone()), true), (None, false)] {
    assert!(matches!(cell.take(None), Taken::Held(_)));
    assert!(cell.put_flushed(1, None, waiter, &late).is_ok());
    let sampled = sample(member, &heartbeat, &run, &cell, &request, &late, &claims, 0);
    assert_eq!(sampled.sample.parked, parked);
    assert!(!cell.is_parked(), "no door waits in the clone");
  }
}

#[test]
fn a_pass_calls_the_flusher_where_the_member_waits_for_a_flush() {
  for (standing, waits) in [
    (Standing::InPoll, true),
    (Standing::Parked, true),
    (Standing::InPoll, false),
    (Standing::Parked, false),
  ] {
    let log = crate::fixtures::Log::default();
    let below = crate::fixtures::Below::new(8, &log);
    let flusher = flusher_of(&below);
    let resolved = crate::fixtures::resolved(1, 4);
    let (tx, rx) = crate::fixtures::channel(&resolved);
    let way = way(tx, rx);
    let lends = LateLends::new();
    let mut own = below.edge();
    let reach = generation();
    let (record, _input) = Record::new();
    let mut letting = Letting::default();
    let mut caught = Vec::new();
    assert!(matches!(
      enlist(
        &reach,
        &way,
        flusher.cell(),
        below.edge(),
        &mut letting,
        &mut caught
      ),
      Enlisted::Done
    ));
    let (wakes, waker) = crate::fixtures::Counter::waker();
    let Taken::Held((clone, _)) = reach.downstream().take(None) else {
      panic!("the clone rests in its cell");
    };
    assert!(
      reach
        .downstream()
        .put_flushed(clone, None, waits.then_some(waker), &LateMarks::new())
        .is_ok()
    );
    let clones = below.clones();
    assert!(!flusher.words().is_raised());
    reach.pass_on(
      &way,
      standing,
      |_| below.edge(),
      &mut OnDriver::<_, _, u64>::new(
        Some(&mut own),
        TeamWords {
          flusher: flusher.waker(),
          record: &record,
          lends: &lends,
        },
        &mut letting,
        &mut caught,
      ),
    );
    assert_eq!(flusher.words().is_raised(), waits, "{standing:?}");
    assert_eq!(reach.downstream().has_waiter(), waits, "the wait stays");
    assert_eq!(wakes.wakes(), 0, "a pass wakes no member itself");
    assert_eq!(below.clones(), clones, "no clone was changed");
    assert!(caught.is_empty() && letting.is_empty());
  }
}
