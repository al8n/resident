use core::time::Duration;

use super::*;
use crate::{Limit, Stopping, supervisor::Change};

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
