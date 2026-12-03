use core::time::Duration;
use std::{
  panic::panic_any,
  sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
    mpsc::{self, RecvTimeoutError},
  },
  thread,
};

use super::*;
use crate::{OutcomeKind, Stopping};

/// The name of each outcome a claim was settled with, in order.
type Log = Arc<std::sync::Mutex<Vec<OutcomeKind>>>;

/// A claim that keeps the name of each outcome it is settled with, and whose `settle` panics where
/// it is asked to.
struct Kept {
  log: Log,
  panics: bool,
}

impl Claim for Kept {
  type Answer = ();
  type Fault = ();
  type Origin = ();

  fn origin(&self) {}

  fn settle(self, outcome: Outcome<(), ()>) {
    self.log.lock().unwrap().push(outcome.kind());
    if self.panics {
      panic!("a settle that panics");
    }
  }
}

fn kept(panics: bool) -> (Guarded<Kept>, Log) {
  let log = Log::default();
  let claim = Guarded::new(Kept {
    log: Arc::clone(&log),
    panics,
  });
  (claim, log)
}

fn names(log: &Log) -> Vec<OutcomeKind> {
  log.lock().unwrap().clone()
}

/// Closes `claims` as an aborting stop does, settles what it took, and answers how many it took.
fn close(claims: &Claims<Kept>) -> usize {
  let taken = claims.close(Unanswered::Stopped(Stopping::Aborting));
  let count = taken.len();
  for claim in taken {
    let _ = claim.settle(Outcome::Unanswered(Unanswered::Stopped(Stopping::Aborting)));
  }
  count
}

/// Calls `door` on another thread, which is not joined, and waits ten seconds at most for its
/// answer: a lock that is still held fails the law, and hangs nothing.
fn elsewhere<R: Send + 'static>(
  claims: &Arc<Claims<Kept>>,
  door: fn(&Claims<Kept>) -> R,
) -> Result<R, RecvTimeoutError> {
  let claims = Arc::clone(claims);
  let (answer, answered) = mpsc::channel();
  thread::spawn(move || {
    let _ = answer.send(door(&claims));
  });
  answered.recv_timeout(Duration::from_secs(10))
}

#[test]
fn a_claim_that_is_let_go_reads_dropped() {
  let (claim, log) = kept(false);
  drop(claim);
  assert_eq!(names(&log), [OutcomeKind::Dropped]);

  let (claim, log) = kept(false);
  assert!(claim.settle(Outcome::Answered(())).is_ok());
  assert_eq!(names(&log), [OutcomeKind::Answered]);
}

#[test]
fn a_settle_that_panics_is_handed_back_and_never_settled_again() {
  let (claim, log) = kept(true);
  assert!(claim.settle(Outcome::Answered(())).is_err());
  assert_eq!(names(&log), [OutcomeKind::Answered]);
}

/// A payload whose drop panics with the next link, down to the last, whose drop does not. It never
/// panics in a drop that an unwind runs.
struct Link {
  left: u8,
  drops: Arc<AtomicUsize>,
}

impl Drop for Link {
  fn drop(&mut self) {
    self.drops.fetch_add(1, Ordering::SeqCst);
    if self.left > 0 && !thread::panicking() {
      panic_any(Link {
        left: self.left - 1,
        drops: Arc::clone(&self.drops),
      });
    }
  }
}

#[test]
fn dispose_ends_a_chain_of_payloads_whose_drops_panic() {
  let drops = Arc::new(AtomicUsize::new(0));
  dispose(Box::new(Link {
    left: 2,
    drops: Arc::clone(&drops),
  }));
  assert_eq!(drops.load(Ordering::SeqCst), 3);
}

#[test]
fn the_first_to_take_a_claim_has_it() {
  let claims = Claims::new();
  let (claim, log) = kept(false);
  assert!(claims.lend(&mut vec![claim]).is_none());
  let taken = claims.take(0);
  assert!(taken.is_some());
  assert!(claims.take(0).is_none());
  assert!(!claims.holds(0));
  assert_eq!(claims.in_hand(), 0);
  drop(taken);
  assert_eq!(names(&log), [OutcomeKind::Dropped]);
}

#[test]
fn a_closed_cell_takes_every_claim_at_rest_and_leaves_a_later_lend_with_its_bringer() {
  let claims = Claims::new();
  let (first, first_log) = kept(false);
  let (second, second_log) = kept(false);
  assert!(claims.lend(&mut vec![first, second]).is_none());
  let taken = claims.take(1);
  assert_eq!(close(&claims), 1);
  assert_eq!(names(&first_log), [OutcomeKind::Stopped]);
  assert!(claims.close(Unanswered::Dropped).is_empty());

  let (third, third_log) = kept(false);
  let mut later = vec![third];
  let outcome = claims
    .lend(&mut later)
    .expect("a closed cell answers its outcome");
  assert_eq!(outcome.kind(), OutcomeKind::Stopped);
  assert_eq!(later.len(), 1);
  for claim in later {
    assert!(claim.settle(Outcome::Unanswered(outcome.cast())).is_ok());
  }
  assert_eq!(names(&third_log), [OutcomeKind::Stopped]);

  drop(taken);
  assert_eq!(names(&second_log), [OutcomeKind::Dropped]);
}

#[test]
fn a_reading_runs_outside_the_lock() {
  let claims = Arc::new(Claims::new());
  let (claim, log) = kept(false);
  assert!(claims.lend(&mut vec![claim]).is_none());
  let mut caught = Vec::new();
  let in_hand = claims.read(0, &mut caught, |_| elsewhere(&claims, Claims::in_hand));
  assert_eq!(in_hand, Some(Ok(1)));
  assert!(caught.is_empty());
  assert!(claims.holds(0));
  assert!(names(&log).is_empty());
}

#[test]
fn a_claim_read_across_a_settlement_is_settled_by_its_outcome() {
  let claims = Arc::new(Claims::new());
  let (claim, log) = kept(false);
  assert!(claims.lend(&mut vec![claim]).is_none());
  let mut caught = Vec::new();
  let closed = claims.read(0, &mut caught, |_| elsewhere(&claims, close));
  assert_eq!(closed, Some(Ok(0)));
  assert_eq!(names(&log), [OutcomeKind::Stopped]);
  assert!(!claims.holds(0));
  assert_eq!(claims.in_hand(), 0);
  assert!(caught.is_empty());
}

#[test]
fn a_reading_that_panics_raises_its_panic_again_with_the_claim_back() {
  let claims = Claims::new();
  let (claim, log) = kept(false);
  assert!(claims.lend(&mut vec![claim]).is_none());
  let mut caught = Vec::new();
  let raised = catch_unwind(AssertUnwindSafe(|| {
    claims.read(0, &mut caught, |_| -> bool {
      panic!("a reading that panics")
    })
  }));
  assert!(raised.is_err());
  assert!(caught.is_empty());
  assert!(claims.holds(0));
  assert_eq!(claims.in_hand(), 1);
  assert!(names(&log).is_empty());
}

#[test]
fn a_settle_that_panics_at_a_claims_return_to_a_closed_cell_is_caught() {
  let claims = Arc::new(Claims::new());
  let (claim, log) = kept(true);
  assert!(claims.lend(&mut vec![claim]).is_none());
  let mut caught = Vec::new();
  let closed = claims.read(0, &mut caught, |_| elsewhere(&claims, close));
  assert_eq!(closed, Some(Ok(0)));
  assert_eq!(caught.len(), 1);
  assert_eq!(names(&log), [OutcomeKind::Stopped]);
}

#[test]
fn compact_renumbers_the_claims_left() {
  let claims = Claims::new();
  let (first, first_log) = kept(false);
  let (second, second_log) = kept(false);
  let (third, third_log) = kept(false);
  assert!(claims.lend(&mut vec![first, second, third]).is_none());
  let second = claims.take(1).expect("the second claim rests");
  claims.compact();
  assert!(claims.holds(0));
  assert!(claims.holds(1));
  assert!(!claims.holds(2));
  let third = claims
    .take(1)
    .expect("the third claim rests in the second place now");
  assert!(third.settle(Outcome::Answered(())).is_ok());
  assert_eq!(names(&third_log), [OutcomeKind::Answered]);
  assert!(second.settle(Outcome::Answered(())).is_ok());
  assert_eq!(names(&second_log), [OutcomeKind::Answered]);
  assert!(names(&first_log).is_empty());
}
