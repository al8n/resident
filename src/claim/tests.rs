use core::time::Duration;
use std::{
  panic::panic_any,
  sync::{
    Arc, Weak,
    atomic::{AtomicBool, AtomicUsize, Ordering},
    mpsc::{self, RecvTimeoutError},
  },
  thread,
};

use packvec::Utf8Bytes;

use super::*;
#[cfg(not(loom))]
use crate::{Death, DeathCause, fixtures::KINDS};
use crate::{
  Displacement, Generation, Loss, LossKind, Member, MemberIndex, OutcomeKind, Priority, Stopping,
  catch::message, team::Tally,
};

/// The name of each outcome a claim was settled with, in order.
type Log = Arc<std::sync::Mutex<Vec<OutcomeKind>>>;

/// A claim that keeps the name of each outcome it is settled with, and whose `settle` panics where
/// it is asked to. Given its cell, its `settle` first reads that cell, from another thread.
struct Kept {
  log: Log,
  panics: bool,
  cell: Option<Weak<Claims<Kept>>>,
}

impl Claim for Kept {
  type Answer = ();
  type Fault = ();
  type Origin = ();

  fn origin(&self) {}

  fn settle(self, outcome: Outcome<(), ()>) {
    if let Some(cell) = self.cell.as_ref().and_then(Weak::upgrade) {
      assert!(
        elsewhere(&cell, Claims::in_hand).is_ok(),
        "a settle that reads its cell waited on the cell's lock"
      );
    }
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
    cell: None,
  });
  (claim, log)
}

/// A claim whose `settle` reads `cell`, the cell it is lent to.
fn reading_its_cell(cell: &Arc<Claims<Kept>>) -> (Guarded<Kept>, Log) {
  let log = Log::default();
  let claim = Guarded::new(Kept {
    log: Arc::clone(&log),
    panics: false,
    cell: Some(Arc::downgrade(cell)),
  });
  (claim, log)
}

fn names(log: &Log) -> Vec<OutcomeKind> {
  log.lock().unwrap().clone()
}

/// Where a law has no use for the mark that a reading owes: it is let go.
fn unowed(_: Owed<()>, _: After<()>, _: &mut Vec<Caught>) {}

/// Settles `claim` with `outcome`, and answers the names of the calls that panicked there.
fn settled(claim: Guarded<Kept>, outcome: Outcome<(), ()>) -> Vec<CallbackKind> {
  let mut caught = Vec::new();
  claim.settle(outcome, &Tally::new(), &mut caught);
  caught.iter().map(|caught| caught.call).collect()
}

/// Closes `claims` as an aborting stop does, settles what it took, and answers how many it took.
fn close(claims: &Claims<Kept>) -> usize {
  let taken = claims.close(Unanswered::Stopped(Stopping::Aborting), &mut Vec::new());
  let count = taken.len();
  for claim in taken {
    claim.settle(
      Outcome::Unanswered(Unanswered::Stopped(Stopping::Aborting)),
      &Tally::new(),
      &mut Vec::new(),
    );
  }
  count
}

std::thread_local! {
  /// How many places the claims' doors walked on this thread: what a law of the cost counts.
  static WALKED: core::cell::Cell<usize> = const { core::cell::Cell::new(0) };
}

/// A door of the claims walks `places` places.
#[cfg(not(loom))]
pub(super) fn walking(places: usize) {
  WALKED.with(|walked| walked.set(walked.get().saturating_add(places)));
}

/// How many places the claims' doors walked on this thread so far.
fn walked() -> usize {
  WALKED.with(core::cell::Cell::get)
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

/// A claim whose `settle` notes how often its outcome's name was counted by then.
#[cfg(not(loom))]
struct Counting {
  into: Arc<Tally>,
  noted: Arc<std::sync::Mutex<Vec<(OutcomeKind, usize)>>>,
}

#[cfg(not(loom))]
impl Claim for Counting {
  type Answer = ();
  type Fault = ();
  type Origin = ();

  fn origin(&self) {}

  fn settle(self, outcome: Outcome<(), ()>) {
    let kind = outcome.kind();
    let count = self.into.read()[kind.index()];
    self.noted.lock().unwrap().push((kind, count));
  }
}

#[cfg(not(loom))]
#[test]
fn a_count_stands_before_its_settle() {
  let loss = lost();
  let death = Death::new(loss.member(), DeathCause::Downstream);
  let outcomes = [
    Outcome::Answered(()),
    Outcome::Unanswered(Unanswered::Blamed(loss.clone())),
    Outcome::Unanswered(Unanswered::Quarantined(loss)),
    Outcome::Unanswered(Unanswered::Displaced(Displacement::Unopened)),
    Outcome::Unanswered(Unanswered::Faulted(Arc::new(()))),
    Outcome::Unanswered(Unanswered::Forgotten),
    Outcome::Unanswered(Unanswered::Withdrawn),
    Outcome::Unanswered(Unanswered::Stranded(death)),
    Outcome::Unanswered(Unanswered::Stopped(Stopping::Aborting)),
    Outcome::Unanswered(Unanswered::Dropped),
  ];
  let (into, noted) = (Arc::new(Tally::new()), Arc::default());
  for outcome in outcomes {
    let claim = Guarded::new(Counting {
      into: Arc::clone(&into),
      noted: Arc::clone(&noted),
    });
    let _ = claim.settle_for_mark(outcome, &into, true, &mut Vec::new());
  }
  // A panic inside a `settle` is caught: so what it read is compared here.
  assert_eq!(*noted.lock().unwrap(), KINDS.map(|kind| (kind, 1)));
}

#[test]
fn a_claim_that_is_let_go_reads_dropped() {
  let (claim, log) = kept(false);
  drop(claim);
  assert_eq!(names(&log), [OutcomeKind::Dropped]);

  let (claim, log) = kept(false);
  assert!(settled(claim, Outcome::Answered(())).is_empty());
  assert_eq!(names(&log), [OutcomeKind::Answered]);
}

#[test]
fn a_settle_that_panics_is_handed_back_and_never_settled_again() {
  let (claim, log) = kept(true);
  assert_eq!(
    settled(claim, Outcome::Answered(())),
    [CallbackKind::Settle]
  );
  assert_eq!(names(&log), [OutcomeKind::Answered]);
}

#[test]
fn a_claim_taken_back_out_of_its_guard_is_settled_by_nobody() {
  let (claim, log) = kept(false);
  let mut caught = Vec::new();
  let claim = claim.into_claim(&mut caught);
  assert!(caught.is_empty());
  assert!(names(&log).is_empty());
  // The claim came back whole: its one settlement is still its holder's to make.
  claim.settle(Outcome::Answered(()));
  assert_eq!(names(&log), [OutcomeKind::Answered]);
}

/// A claim whose outputs are filed under a number, and which counts the calls of its `origin`.
struct Numbered {
  number: u32,
  origins: Arc<AtomicUsize>,
}

impl Claim for Numbered {
  type Answer = ();
  type Fault = ();
  type Origin = u32;

  fn origin(&self) -> u32 {
    self.origins.fetch_add(1, Ordering::SeqCst);
    self.number
  }

  fn settle(self, _: Outcome<(), ()>) {}
}

#[test]
fn a_guard_reads_its_origin_once_and_keeps_its_first_place() {
  let origins = Arc::new(AtomicUsize::new(0));
  let mut guarded = Guarded::new(Numbered {
    number: 7,
    origins: Arc::clone(&origins),
  });
  assert_eq!(origins.load(Ordering::SeqCst), 1);
  assert_eq!(*guarded.origin(), 7);
  assert_eq!(guarded.first(), None);

  guarded.receive(Priority::Batch, 4);
  let first = Position::in_lane(1, 4);
  assert_eq!(guarded.first(), Some(first));
  guarded.receive(Priority::Interactive, 9);
  assert_eq!(guarded.first(), Some(first));

  let mut caught = Vec::new();
  let (owed, _) = guarded.settle_for_mark(Outcome::Answered(()), &Tally::new(), true, &mut caught);
  assert_eq!((*owed.origin(), owed.at()), (7, first));
  assert!(caught.is_empty());
  assert_eq!(origins.load(Ordering::SeqCst), 1);

  let (guarded, copy) = Guarded::with_copy(Numbered {
    number: 8,
    origins: Arc::clone(&origins),
  });
  assert_eq!((*guarded.origin(), copy), (8, 8));
  assert_eq!(origins.load(Ordering::SeqCst), 2);
}

/// An origin whose drop panics, but never in a drop that an unwind runs.
#[derive(Clone)]
struct Fragile;

impl Drop for Fragile {
  fn drop(&mut self) {
    if !thread::panicking() {
      panic!("an origin whose drop panics");
    }
  }
}

/// A claim whose origin's drop panics.
struct Brittle;

impl Claim for Brittle {
  type Answer = ();
  type Fault = ();
  type Origin = Fragile;

  fn origin(&self) -> Fragile {
    Fragile
  }

  fn settle(self, _: Outcome<(), ()>) {}
}

#[test]
fn an_origin_is_let_go_under_a_catch() {
  let mut caught = Vec::new();
  Guarded::new(Brittle).settle(Outcome::Answered(()), &Tally::new(), &mut caught);
  assert_eq!(caught.len(), 1);
  assert_eq!(caught[0].call, CallbackKind::Drop);
  assert_eq!(
    message(caught[0].payload()).as_str(),
    "an origin whose drop panics"
  );

  let mut caught = Vec::new();
  let Brittle = Guarded::new(Brittle).into_claim(&mut caught);
  assert_eq!(caught.len(), 1);
  assert_eq!(caught[0].call, CallbackKind::Drop);

  // A guard that is let go reads `Dropped`, and lets its origin go: its drop never unwinds.
  assert!(catch_unwind(|| drop(Guarded::new(Brittle))).is_ok());
}

/// What the test of a `Shaken` claim says of it, and counts of it and of its origin.
#[derive(Default)]
struct Shakes {
  origin_panics: AtomicBool,
  clone_panics: AtomicBool,
  settled: AtomicUsize,
  claims_dropped: AtomicUsize,
  origins_dropped: AtomicUsize,
  /// The drops, of the claim or of its origin, that ran while the thread was unwinding.
  dropped_unwinding: AtomicUsize,
}

/// An origin whose clone panics where its claim's test says so, and whose drop panics; a drop that
/// an unwind runs never panics, and is counted.
struct Shard(Arc<Shakes>);

impl Clone for Shard {
  fn clone(&self) -> Self {
    if self.0.clone_panics.load(Ordering::SeqCst) {
      panic!("an origin whose clone panics");
    }
    Self(Arc::clone(&self.0))
  }
}

impl Drop for Shard {
  fn drop(&mut self) {
    self.0.origins_dropped.fetch_add(1, Ordering::SeqCst);
    if thread::panicking() {
      self.0.dropped_unwinding.fetch_add(1, Ordering::SeqCst);
    } else {
      panic!("an origin whose drop panics");
    }
  }
}

/// A claim whose `origin` panics where its test says so, and whose drop panics; a drop that an
/// unwind runs never panics, and is counted.
struct Shaken(Arc<Shakes>);

impl Claim for Shaken {
  type Answer = ();
  type Fault = ();
  type Origin = Shard;

  fn origin(&self) -> Shard {
    if self.0.origin_panics.load(Ordering::SeqCst) {
      panic!("an origin that panics");
    }
    Shard(Arc::clone(&self.0))
  }

  fn settle(self, _: Outcome<(), ()>) {
    self.0.settled.fetch_add(1, Ordering::SeqCst);
  }
}

impl Drop for Shaken {
  fn drop(&mut self) {
    self.0.claims_dropped.fetch_add(1, Ordering::SeqCst);
    if thread::panicking() {
      self.0.dropped_unwinding.fetch_add(1, Ordering::SeqCst);
    } else {
      panic!("a claim whose drop panics");
    }
  }
}

/// What `door` unwound with, as text. A door that returned fails the law.
fn unwound(door: impl FnOnce()) -> Utf8Bytes {
  match catch_unwind(AssertUnwindSafe(door)) {
    Ok(()) => panic!("the sender's own call unwinds"),
    Err(payload) => {
      let said = message(&*payload);
      dispose(payload);
      said
    }
  }
}

#[test]
fn an_origin_that_panics_goes_on_once_its_claim_is_let_go_unsettled() {
  for with_copy in [false, true] {
    let shakes = Arc::new(Shakes::default());
    shakes.origin_panics.store(true, Ordering::SeqCst);
    let claim = Shaken(Arc::clone(&shakes));
    let said = if with_copy {
      unwound(move || drop(Guarded::with_copy(claim)))
    } else {
      unwound(move || drop(Guarded::new(claim)))
    };
    // The panic is the origin's own: the claim's drop, which panics too, was caught.
    assert_eq!(said.as_str(), "an origin that panics");
    assert_eq!(shakes.claims_dropped.load(Ordering::SeqCst), 1);
    assert_eq!(shakes.settled.load(Ordering::SeqCst), 0);
    assert_eq!(shakes.origins_dropped.load(Ordering::SeqCst), 0);
    // The claim was let go before the panic went on: the unwind dropped nothing.
    assert_eq!(shakes.dropped_unwinding.load(Ordering::SeqCst), 0);
  }
}

#[test]
fn an_origin_clone_that_panics_goes_on_once_the_origin_and_the_claim_are_let_go() {
  let shakes = Arc::new(Shakes::default());
  shakes.clone_panics.store(true, Ordering::SeqCst);
  let claim = Shaken(Arc::clone(&shakes));
  let said = unwound(move || drop(Guarded::with_copy(claim)));
  // The panic is the clone's own: the drops of the origin and the claim, which panic too, were
  // each caught.
  assert_eq!(said.as_str(), "an origin whose clone panics");
  assert_eq!(shakes.origins_dropped.load(Ordering::SeqCst), 1);
  assert_eq!(shakes.claims_dropped.load(Ordering::SeqCst), 1);
  assert_eq!(shakes.settled.load(Ordering::SeqCst), 0);
  // Both were let go before the panic went on: the unwind dropped nothing.
  assert_eq!(shakes.dropped_unwinding.load(Ordering::SeqCst), 0);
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
  assert!(
    claims
      .close(Unanswered::Dropped, &mut Vec::new())
      .is_empty()
  );

  let (third, third_log) = kept(false);
  let mut later = vec![third];
  let outcome = claims
    .lend(&mut later)
    .expect("a closed cell answers its outcome");
  assert_eq!(outcome.kind(), OutcomeKind::Stopped);
  assert_eq!(later.len(), 1);
  for claim in later {
    assert!(settled(claim, Outcome::Unanswered(outcome.cast())).is_empty());
  }
  assert_eq!(names(&third_log), [OutcomeKind::Stopped]);

  drop(taken);
  assert_eq!(names(&second_log), [OutcomeKind::Dropped]);
}

#[test]
fn a_lend_into_a_closed_cell_leaves_every_claim_as_it_was() {
  let claims = Claims::new();
  assert!(
    claims
      .close(Unanswered::Stopped(Stopping::Aborting), &mut Vec::new())
      .is_empty()
  );
  let mut lent = Vec::new();
  let mut logs = Vec::new();
  for _ in 0..256 {
    let (claim, log) = kept(false);
    lent.push(claim);
    logs.push(log);
  }
  let capacity = lent.capacity();
  let outcome = claims
    .lend(&mut lent)
    .expect("a closed cell answers the outcome that closed it");
  assert_eq!(outcome.kind(), OutcomeKind::Stopped);
  assert_eq!(lent.len(), logs.len());
  assert_eq!(lent.capacity(), capacity);
  assert!(
    lent
      .iter()
      .zip(&logs)
      .all(|(claim, log)| Arc::ptr_eq(&claim.claim().log, log))
  );
  assert!(logs.iter().all(|log| names(log).is_empty()));
  for claim in lent {
    assert!(settled(claim, Outcome::Unanswered(outcome.cast())).is_empty());
  }
  assert!(logs.iter().all(|log| names(log) == [OutcomeKind::Stopped]));
}

#[test]
fn a_reading_runs_outside_the_lock() {
  let claims = Arc::new(Claims::new());
  let (claim, log) = kept(false);
  assert!(claims.lend(&mut vec![claim]).is_none());
  let mut caught = Vec::new();
  let in_hand = claims.read(0, &Tally::new(), &mut caught, unowed, |_| {
    elsewhere(&claims, Claims::in_hand)
  });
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
  let mut owed = None;
  let closed = claims.read(
    0,
    &Tally::new(),
    &mut caught,
    |mark, _, _| owed = Some((mark.at(), mark.fate())),
    |_| elsewhere(&claims, close),
  );
  assert_eq!(closed, Some(Ok(0)));
  assert_eq!(names(&log), [OutcomeKind::Stopped]);
  // Its `settled` mark is owed, with the fate it was settled with.
  let fate = Fate::GivenUp(OutcomeKind::Stopped);
  assert_eq!(owed, Some((Position::default(), fate)));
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
    claims.read(0, &Tally::new(), &mut caught, unowed, |_| -> bool {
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
  let closed = claims.read(0, &Tally::new(), &mut caught, unowed, |_| {
    elsewhere(&claims, close)
  });
  assert_eq!(closed, Some(Ok(0)));
  assert_eq!(caught.len(), 1);
  assert_eq!(caught[0].call, CallbackKind::Settle);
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
  assert!(settled(third, Outcome::Answered(())).is_empty());
  assert_eq!(names(&third_log), [OutcomeKind::Answered]);
  assert!(settled(second, Outcome::Answered(())).is_empty());
  assert_eq!(names(&second_log), [OutcomeKind::Answered]);
  assert!(names(&first_log).is_empty());
}

#[test]
fn a_claim_that_a_reading_settles_reads_its_cell_with_the_lock_let_go() {
  let claims = Arc::new(Claims::new());
  let (claim, log) = reading_its_cell(&claims);
  assert!(claims.lend(&mut vec![claim]).is_none());
  let mut caught = Vec::new();
  let closed = claims.read(0, &Tally::new(), &mut caught, unowed, |_| {
    elsewhere(&claims, close)
  });
  assert_eq!(closed, Some(Ok(0)));
  assert!(caught.is_empty());
  assert_eq!(names(&log), [OutcomeKind::Stopped]);
}

/// Compacts `claims`, and answers whether the compaction was refused as a defect: by its
/// `debug_assert!`, in a build that has them.
fn compact_or_refuse(claims: &Claims<Kept>) -> bool {
  catch_unwind(AssertUnwindSafe(|| claims.compact())).is_err()
}

#[test]
fn compact_leaves_every_place_as_it_is_while_a_claim_is_out() {
  let claims = Arc::new(Claims::new());
  let (first, first_log) = kept(false);
  let (second, second_log) = kept(false);
  assert!(claims.lend(&mut vec![first, second]).is_none());
  let first = claims.take(0).expect("the first claim rests");
  let mut caught = Vec::new();
  let refused = claims.read(1, &Tally::new(), &mut caught, unowed, |_| {
    elsewhere(&claims, compact_or_refuse)
  });
  assert_eq!(refused, Some(Ok(cfg!(debug_assertions))));
  assert!(caught.is_empty());
  assert!(!claims.holds(0));
  assert!(claims.holds(1));
  assert!(names(&second_log).is_empty());

  claims.compact();
  assert!(claims.holds(0));
  assert!(!claims.holds(1));
  assert!(settled(first, Outcome::Answered(())).is_empty());
  assert_eq!(names(&first_log), [OutcomeKind::Answered]);
}

/// A loss of member 0's first state: what a stall's close settles the claims with.
fn lost() -> Loss {
  Loss::new(
    Utf8Bytes::from("decode"),
    Member::new(MemberIndex::new(0), Generation::new(0)),
    LossKind::Stalled,
    1,
    Utf8Bytes::new(),
  )
}

/// Claims that lent `claim`, with the claim taken back out by its member.
fn taken(claim: Guarded<Kept>) -> (Claims<Kept>, Guarded<Kept>) {
  let claims = Claims::new();
  assert!(claims.lend(&mut vec![claim]).is_none());
  let taken = claims.take(0).expect("the claim rests at its place");
  (claims, taken)
}

#[test]
fn a_claim_taken_before_its_close_reads_the_closing_outcome() {
  let closing: Unanswered<Infallible> = Unanswered::Displaced(Displacement::Lost(lost()));

  // Taken, and then the claims are closed: the member's own answer is handed back.
  let (claim, log) = kept(false);
  let (claims, claim) = taken(claim);
  assert!(claims.close(closing.clone(), &mut Vec::new()).is_empty());
  let mut caught = Vec::new();
  let settlement = claims.settle_taken(
    0,
    claim,
    (),
    Outcome::Answered,
    |_| {},
    &Tally::new(),
    &mut caught,
  );
  assert_eq!(names(&log), [OutcomeKind::Displaced]);
  assert_eq!(settlement.fate, Fate::GivenUp(OutcomeKind::Displaced));
  assert_eq!(settlement.own, Some(()));
  assert!(caught.is_empty());

  // Taken, with no close: the member's own outcome, and nothing comes back.
  let (claim, log) = kept(false);
  let (claims, claim) = taken(claim);
  let settlement = claims.settle_taken(
    0,
    claim,
    (),
    Outcome::Answered,
    |_| {},
    &Tally::new(),
    &mut caught,
  );
  assert_eq!(names(&log), [OutcomeKind::Answered]);
  assert_eq!(settlement.fate, Fate::Whole);
  assert_eq!(settlement.own, None);
  assert!(caught.is_empty());
}

#[test]
fn a_blame_that_closes_the_claims_blames_what_was_left_alone() {
  // A member answers the first of its two items as its call is given up for the second.
  let claims = Claims::new();
  let (first, first_log) = kept(false);
  let (second, second_log) = kept(false);
  assert!(claims.lend(&mut vec![first, second]).is_none());
  let first = claims.take(0).expect("the claim rests at its place");
  assert_eq!(claims.in_hand(), 1);
  let blamed: Unanswered<Infallible> = Unanswered::Blamed(lost());
  let left = claims.close(blamed.clone(), &mut Vec::new());
  assert_eq!(left.len(), 1);
  for claim in left {
    assert!(settled(claim, Outcome::Unanswered(blamed.cast())).is_empty());
  }
  assert_eq!(names(&second_log), [OutcomeKind::Blamed]);

  let settlement = claims.settle_taken(
    0,
    first,
    (),
    Outcome::Answered,
    |_| {},
    &Tally::new(),
    &mut Vec::new(),
  );
  assert_eq!(names(&first_log), [OutcomeKind::Displaced]);
  assert_eq!(settlement.fate, Fate::GivenUp(OutcomeKind::Displaced));
  assert_eq!(settlement.own, Some(()));

  // Nor is one blamed that comes to its member only now.
  let (late, _) = kept(false);
  assert_eq!(
    claims.lend(&mut vec![late]),
    Some(Unanswered::Displaced(Displacement::Lost(lost())))
  );
}

#[test]
fn a_claim_out_for_a_reading_is_the_one_that_its_loss_blames() {
  let claims = Claims::new();
  let (claim, log) = kept(false);
  assert!(claims.lend(&mut vec![claim]).is_none());
  let read = claims.read(0, &Tally::new(), &mut Vec::new(), unowed, |_| {
    // It is the one item in hand, wherever it is.
    assert_eq!(claims.in_hand(), 1);
    assert!(
      claims
        .close(Unanswered::Blamed(lost()), &mut Vec::new())
        .is_empty()
    );
  });
  assert!(read.is_some());
  assert_eq!(names(&log), [OutcomeKind::Blamed]);
}

#[test]
fn one_reading_decides_the_blame_and_the_outcome() {
  let closing: Unanswered<Infallible> = Unanswered::Displaced(Displacement::Lost(lost()));
  let blamed: Unanswered<()> = Unanswered::Blamed(lost());

  // After a close: the blame step is not run, and the claim reads the outcome that closed it.
  let (claim, log) = kept(false);
  let (claims, claim) = taken(claim);
  assert!(claims.close(closing.clone(), &mut Vec::new()).is_empty());
  let mut ran = 0;
  let settlement = claims.settle_taken(
    0,
    claim,
    blamed.clone(),
    Outcome::Unanswered,
    |_| ran += 1,
    &Tally::new(),
    &mut Vec::new(),
  );
  assert_eq!(ran, 0);
  assert_eq!(names(&log), [OutcomeKind::Displaced]);
  assert_eq!(settlement.own, Some(blamed.clone()));

  // With no close before it, and a blame step that itself closes the claims: the step runs once,
  // and the claim reads its blame, since the one reading came before the step.
  let (claim, log) = kept(false);
  let (claims, claim) = taken(claim);
  let mut ran = 0;
  let settlement = claims.settle_taken(
    0,
    claim,
    blamed,
    Outcome::Unanswered,
    |_| {
      ran += 1;
      assert!(claims.close(closing.clone(), &mut Vec::new()).is_empty());
    },
    &Tally::new(),
    &mut Vec::new(),
  );
  assert_eq!(ran, 1);
  assert_eq!(names(&log), [OutcomeKind::Blamed]);
  assert_eq!(settlement.fate, Fate::GivenUp(OutcomeKind::Blamed));
  assert!(settlement.own.is_none());
}

#[test]
fn claims_that_go_let_an_owed_marks_origin_go_under_a_catch() {
  let claims = Claims::new();
  assert!(claims.lend(&mut vec![Guarded::new(Brittle)]).is_none());
  let claim = claims.take(0).expect("the claim rests at its place");
  let settled = claims.settle_taken(
    0,
    claim,
    (),
    Outcome::Answered,
    |_| {},
    &Tally::new(),
    &mut Vec::new(),
  );
  assert!(matches!(settled.mark, Owing::InPlace(_)));
  // The claims go while the mark is still owed in its place: its origin's drop panics, under a
  // catch.
  assert!(catch_unwind(AssertUnwindSafe(move || drop(claims))).is_ok());
}

#[test]
fn a_samples_reading_of_the_claims_walks_no_place_of_the_last_batch() {
  // However large the turn before was, the reading costs the same: it walks none of its places.
  for size in [1, 64] {
    let claims = Claims::new();
    let mut lent: Vec<_> = (0..size).map(|_| kept(false).0).collect();
    assert!(claims.lend(&mut lent).is_none());
    for at in 0..size {
      let claim = claims.take(at).expect("each claim rests at its place");
      claim.settle(Outcome::Answered(()), &Tally::new(), &mut Vec::new());
    }
    let before = walked();
    assert_eq!(claims.in_hand(), 0);
    assert_eq!(
      walked() - before,
      0,
      "the reading walked the places of a batch of {size}"
    );
  }
}

#[test]
fn the_count_in_hand_follows_each_move_of_a_claim() {
  let claims = Claims::new();
  assert_eq!(claims.in_hand(), 0);
  let mut lent: Vec<_> = (0..4).map(|_| kept(false).0).collect();
  assert!(claims.lend(&mut lent).is_none());
  assert_eq!(claims.in_hand(), 4);

  // A reading keeps its claim in hand while it is out, and once it is back.
  let during = claims.read(1, &Tally::new(), &mut Vec::new(), unowed, |_| {
    claims.in_hand()
  });
  assert_eq!(during, Some(4));
  assert_eq!(claims.in_hand(), 4);

  // A take moves it out of hand; the mark its settle owes in that place, and that mark's take,
  // move nothing; nor does a second take of the same place.
  let claim = claims.take(0).expect("the claim rests at its place");
  assert_eq!(claims.in_hand(), 3);
  let settled = claims.settle_taken(
    0,
    claim,
    (),
    Outcome::Answered,
    |_| {},
    &Tally::new(),
    &mut Vec::new(),
  );
  assert!(matches!(settled.mark, Owing::InPlace(_)));
  assert_eq!(claims.in_hand(), 3);
  assert!(claims.take_mark(0).is_some());
  assert!(claims.take(0).is_none());
  assert_eq!(claims.in_hand(), 3);

  // A compaction renumbers what is left, and keeps the count.
  claims.compact();
  assert_eq!(claims.in_hand(), 3);
  for at in 0..3 {
    let claim = claims
      .take(at)
      .expect("each claim left rests at its new place");
    claim.settle(Outcome::Answered(()), &Tally::new(), &mut Vec::new());
  }
  assert_eq!(claims.in_hand(), 0);

  // The next lend sets the count again; the reclaim's close leaves none in hand, and a reading
  // that the close lands inside brings its claim back to a closed cell, and counts nothing.
  let mut next: Vec<_> = (0..2).map(|_| kept(false).0).collect();
  assert!(claims.lend(&mut next).is_none());
  assert_eq!(claims.in_hand(), 2);
  let across = claims.read(0, &Tally::new(), &mut Vec::new(), unowed, |_| {
    close(&claims)
  });
  assert_eq!(across, Some(1));
  assert_eq!(claims.in_hand(), 0);
}
