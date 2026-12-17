use core::{cell::RefCell, task::Waker, time::Duration};

use super::*;
use crate::{
  Activity, Generation, Limit, MemberIndex, Stopping,
  cell::Taken,
  fixtures::Ticket,
  heartbeat::{Beat, Reading},
  supervisor::Change,
};

std::thread_local! {
  /// A law's hook, which a sample runs once, just before it reads the cells' word.
  static BEFORE_THE_CELLS: RefCell<Option<Box<dyn FnOnce()>>> = const { RefCell::new(None) };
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
  }
}

const fn aborting(grace: Option<u64>) -> Raised {
  Raised {
    stopping: Stopping::Aborting,
    limit: secs(grace),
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
    // An aborting stop stands over a graceful one, with its own grace, in either order.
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
  assert!(cell.put(clone, Some(Waker::noop().clone())).is_ok());

  // Two equal readings: the wait reads parked.
  let sampled = sample(member, &heartbeat, &run, &cell, &claims, 3);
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
  let sampled = sample(member, &heartbeat, &run, &cell, &claims, 3);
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
  // A cell that was never filled does not read vacated.
  let sampled = sample(member, &heartbeat, &run, &cell, &claims, 0);
  assert!(!sampled.vacated && !sampled.sample.parked);

  assert_eq!(cell.fill(1, &mut Vec::new()), Ok(()));
  assert!(matches!(cell.take(None), Taken::Held(_)));
  assert!(cell.vacate().is_ok());
  let sampled = sample(member, &heartbeat, &run, &cell, &claims, 0);
  assert!(sampled.vacated);
  assert!(!sampled.sample.parked);
}
