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
  driver::Record,
  ledger::{Action, Input, Ledger, TurnKind},
  member::MemberDoors,
  work::{AlreadySettled, Doors},
};

/// The answer that a model's door is handed.
const ANSWER: u8 = 7;

/// How often a model's claims were settled; and how often one read `Answered`, the outcome that an
/// aborting stop closes the claims with, and `Dropped`.
struct Settlements {
  settled: AtomicUsize,
  answered: AtomicUsize,
  stopped: AtomicUsize,
  dropped: AtomicUsize,
}

impl Settlements {
  fn new() -> Self {
    Self {
      settled: AtomicUsize::new(0),
      answered: AtomicUsize::new(0),
      stopped: AtomicUsize::new(0),
      dropped: AtomicUsize::new(0),
    }
  }
}

/// A claim that counts its settlements, in loom's atomics.
struct Counted(Arc<Settlements>);

impl Claim for Counted {
  type Answer = u8;
  type Fault = ();
  type Origin = ();

  fn origin(&self) {}

  fn settle(self, outcome: Outcome<u8, ()>) {
    self.0.settled.fetch_add(1, Ordering::SeqCst);
    let count = match outcome {
      Outcome::Answered(_) => &self.0.answered,
      Outcome::Unanswered(Unanswered::Stopped(Stopping::Aborting)) => &self.0.stopped,
      Outcome::Unanswered(Unanswered::Dropped) => &self.0.dropped,
      Outcome::Unanswered(_) => return,
    };
    count.fetch_add(1, Ordering::SeqCst);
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
        let (record, _input) = Record::new();
        let mut doors = MemberDoors::new(
          &mut ledger,
          &claims,
          &below,
          &[],
          Waker::noop(),
          &late,
          &record,
        );
        <MemberDoors<'_, _, ()> as Doors<Infallible, _>>::answer(&mut doors, 0, ANSWER)
          .map_err(AlreadySettled::into_inner)
      })
    };
    let driver = {
      let claims = Arc::clone(&claims);
      thread::spawn(move || settle_in_hand(&claims))
    };

    let reply = member.join().unwrap();
    let closed = driver.join().unwrap();
    drop(claims);
    // One settle, whoever made it; and the door answers `Ok` exactly where the claim reads
    // `Answered`.
    assert_eq!(settlements.settled.load(Ordering::SeqCst), 1);
    assert_eq!(settlements.dropped.load(Ordering::SeqCst), 0);
    let read = (
      settlements.answered.load(Ordering::SeqCst),
      settlements.stopped.load(Ordering::SeqCst),
    );
    match (reply, closed) {
      // The door took the claim, and settled it before the close.
      (Ok(()), 0) => assert_eq!(read, (1, 0)),
      // The close took the claim: it reads the closing outcome, and the door hands its answer
      // back.
      (Err(back), 1) => {
        assert_eq!(read, (0, 1));
        assert_eq!(back, ANSWER);
      }
      // Neither: the door took the claim first, and settled it after the close. It reads the
      // closing outcome, and the door hands its answer back.
      (Err(back), 0) => {
        assert_eq!(read, (0, 1));
        assert_eq!(back, ANSWER);
      }
      (reply, closed) => {
        panic!("the door answered {reply:?}, and the close took {closed} claims")
      }
    }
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
