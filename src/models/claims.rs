//! A turn's claims, between a member and its supervisor's driver.

use core::{convert::Infallible, task::Waker};

use loom::{
  sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
  },
  thread,
};

use super::model;
use crate::{
  Claim, Generation, Member, MemberIndex, Outcome, Stopping, Unanswered,
  cell::{DownstreamCell, LateMarks},
  claim::{Claims, Guarded},
  ledger::{Action, Input, Ledger, TurnKind},
  member::MemberDoors,
  work::Doors,
};

/// How often a model's claims were settled, how often one read `Answered`, and how often one read
/// `Dropped`.
struct Settlements {
  settled: AtomicUsize,
  answered: AtomicUsize,
  dropped: AtomicUsize,
}

impl Settlements {
  fn new() -> Self {
    Self {
      settled: AtomicUsize::new(0),
      answered: AtomicUsize::new(0),
      dropped: AtomicUsize::new(0),
    }
  }
}

/// A claim that counts its settlements, in loom's atomics.
struct Counted(Arc<Settlements>);

impl Claim for Counted {
  type Answer = ();
  type Fault = ();
  type Origin = ();

  fn origin(&self) {}

  fn settle(self, outcome: Outcome<(), ()>) {
    self.0.settled.fetch_add(1, Ordering::SeqCst);
    if matches!(outcome, Outcome::Answered(())) {
      self.0.answered.fetch_add(1, Ordering::SeqCst);
    }
    if matches!(outcome, Outcome::Unanswered(Unanswered::Dropped)) {
      self.0.dropped.fetch_add(1, Ordering::SeqCst);
    }
  }
}

/// The driver's side of an aborting stop: it closes the claims, settles what it took, and answers
/// how many it took.
fn settle_in_hand(claims: &Claims<Counted>) -> usize {
  let taken = claims.close(Unanswered::Stopped(Stopping::Aborting));
  let count = taken.len();
  for claim in taken {
    claim.settle(
      Outcome::Unanswered(Unanswered::Stopped(Stopping::Aborting)),
      &mut Vec::new(),
    );
  }
  count
}

/// What `input` calls for, appended to a list of its own.
fn handle(ledger: &mut Ledger, input: Input) -> Vec<Action> {
  let mut actions = Vec::new();
  ledger.handle(input, &mut actions);
  actions
}

#[test]
fn r1_of_an_answer_and_a_settlement_one_settles() {
  model(|| {
    let settlements = Arc::new(Settlements::new());
    let claims = Arc::new(Claims::new());
    let mut lent = vec![Guarded::new(Counted(Arc::clone(&settlements)))];
    assert!(claims.lend(&mut lent).is_none());

    let member = {
      let claims = Arc::clone(&claims);
      thread::spawn(move || {
        let mut ledger = Ledger::new(Member::new(MemberIndex::new(0), Generation::new(0)));
        let _ = handle(
          &mut ledger,
          Input::Began {
            kind: TurnKind::Fresh,
            second: false,
            entries: vec![None],
          },
        );
        // An empty cell, and no item filed: the member's two looks into the cell, for the mark
        // and for the flush, find no clone, and tell nothing. The mark is owed to the late marks.
        let below = DownstreamCell::<(), ()>::new();
        let late = LateMarks::new();
        let mut doors = MemberDoors::new(&mut ledger, &claims, &below, &[], Waker::noop(), &late);
        <MemberDoors<'_, _, ()> as Doors<Infallible, _>>::answer(&mut doors, 0, ()).is_ok()
      })
    };
    let driver = {
      let claims = Arc::clone(&claims);
      thread::spawn(move || settle_in_hand(&claims))
    };

    let answered = member.join().unwrap();
    let closed = driver.join().unwrap();
    // One of the two takes the claim. Where the door's take comes first and the close lands before
    // its settle, the claim reads the closing outcome, and the door hands the answer back: so the
    // door answers `Ok` exactly where the claim reads `Answered`.
    assert!(usize::from(answered) + closed <= 1);
    drop(claims);
    assert_eq!(settlements.settled.load(Ordering::SeqCst), 1);
    assert_eq!(
      settlements.answered.load(Ordering::SeqCst),
      usize::from(answered)
    );
    assert_eq!(settlements.dropped.load(Ordering::SeqCst), 0);
  });
}

#[test]
fn r19_a_lend_against_a_settlement_settles_each_claim_once() {
  model(|| {
    let settlements = Arc::new(Settlements::new());
    let claims = Arc::new(Claims::new());

    let member = {
      let claims = Arc::clone(&claims);
      let settlements = Arc::clone(&settlements);
      thread::spawn(move || {
        let mut lent = vec![
          Guarded::new(Counted(Arc::clone(&settlements))),
          Guarded::new(Counted(settlements)),
        ];
        if let Some(outcome) = claims.lend(&mut lent) {
          for claim in lent {
            claim.settle(Outcome::Unanswered(outcome.cast()), &mut Vec::new());
          }
        }
      })
    };
    let driver = {
      let claims = Arc::clone(&claims);
      thread::spawn(move || settle_in_hand(&claims))
    };

    member.join().unwrap();
    let _ = driver.join().unwrap();
    drop(claims);
    assert_eq!(settlements.settled.load(Ordering::SeqCst), 2);
    assert_eq!(settlements.dropped.load(Ordering::SeqCst), 0);
  });
}
