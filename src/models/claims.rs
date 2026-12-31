//! A turn's claims, between a member and its supervisor's driver.

use core::{convert::Infallible, task::Waker};

use loom::{
  sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
  },
  thread,
};
use packvec::Utf8Bytes;

use super::{Bare, model};
use crate::{
  Claim, Displacement, Downstream, DownstreamClosed, Fate, Generation, Loss, LossKind, Member,
  MemberIndex, Outcome, Parent, Stopping, Unanswered,
  cell::{DownstreamCell, LateMarks},
  claim::{Claims, Guarded, LateLends, Owing},
  driver::{Letting, OnDriver, Reach, TeamWords},
  fact::TurnKind,
  heartbeat::{Beat, Heartbeat},
  ledger::{Action, Input, Ledger},
  member::{DoorState, Downward, MemberDoors, settled_mark},
  park::MemberWaker,
  record::Record,
  stop::StopSignal,
  team::Tally,
  work::{AlreadySettled, Doors},
};

/// The answer that a model's door is handed.
const ANSWER: u8 = 7;

/// How often a model's claims were settled; and how often one read `Answered`, the outcome that an
/// aborting stop closes the claims with, `Displaced`, `Blamed`, and `Dropped`.
struct Settlements {
  settled: AtomicUsize,
  answered: AtomicUsize,
  stopped: AtomicUsize,
  displaced: AtomicUsize,
  blamed: AtomicUsize,
  dropped: AtomicUsize,
}

impl Settlements {
  fn new() -> Self {
    Self {
      settled: AtomicUsize::new(0),
      answered: AtomicUsize::new(0),
      stopped: AtomicUsize::new(0),
      displaced: AtomicUsize::new(0),
      blamed: AtomicUsize::new(0),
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
      Outcome::Unanswered(Unanswered::Displaced(_)) => &self.0.displaced,
      Outcome::Unanswered(Unanswered::Blamed(_)) => &self.0.blamed,
      Outcome::Unanswered(Unanswered::Dropped) => &self.0.dropped,
      Outcome::Unanswered(_) => return,
    };
    count.fetch_add(1, Ordering::SeqCst);
  }
}

/// The driver's side of an aborting stop: it closes the claims, settles what it took, and answers
/// how many it took.
fn settle_in_hand(claims: &Claims<Counted>) -> usize {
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
        let heartbeat = Heartbeat::new();
        let beat = Beat::new();
        let stop = StopSignal::new(Waker::noop().clone());
        let mut closed = [false; 2];
        let vacated = AtomicBool::new(false);
        let dropped = AtomicBool::new(false);
        let request = crate::requests::GenRequestCell::new();
        let services = crate::requests::ServiceCell::empty();
        let request_dropped = AtomicBool::new(false);
        let mut doors = MemberDoors::new(
          &mut ledger,
          &claims,
          Downward {
            cell: &below,
            late: &late,
            flusher: Waker::noop(),
            record: &record,
            by: None,
          },
          &[],
          DoorState {
            heartbeat: &heartbeat,
            beat: &beat,
            stop: &stop,
            closed: &mut closed,
            vacated: &vacated,
            dropped: &dropped,
            request: &request,
            services: &services,
            request_dropped: &request_dropped,
          },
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
            claim.settle(
              Outcome::Unanswered(outcome.cast()),
              &Tally::new(),
              &mut Vec::new(),
            );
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

/// A loss of the model's.
fn lost() -> Loss {
  Loss::new(
    Utf8Bytes::from("model"),
    Member::new(MemberIndex::new(0), Generation::new(0)),
    LossKind::Panicked,
    1,
    Utf8Bytes::from("a loss"),
  )
}

/// One claim, lent to `claims`, which counts its settlements in `settlements`.
fn lent(settlements: &Arc<Settlements>) -> Arc<Claims<Counted>> {
  let claims = Arc::new(Claims::new());
  let mut lent = vec![Guarded::new(Counted(Arc::clone(settlements)))];
  assert!(claims.lend(&mut lent).is_none());
  claims
}

/// The driver's close of the claims with `Displaced`: it settles what comes back, and then writes
/// `closed`, a word of the model's own.
fn displace(claims: &Claims<Counted>, closed: &AtomicBool) {
  let closing = Unanswered::Displaced(Displacement::Lost(lost()));
  for claim in claims.close(closing.clone(), &mut Vec::new()) {
    claim.settle(
      Outcome::Unanswered(closing.clone().cast()),
      &Tally::new(),
      &mut Vec::new(),
    );
  }
  closed.store(true, Ordering::SeqCst);
}

#[test]
fn r19_a_late_answer_reads_the_closing_outcome() {
  model(|| {
    let settlements = Arc::new(Settlements::new());
    let claims = lent(&settlements);
    let closed = Arc::new(AtomicBool::new(false));

    let member = {
      let claims = Arc::clone(&claims);
      let closed = Arc::clone(&closed);
      thread::spawn(move || {
        let claim = claims.take(0)?;
        let read = closed.load(Ordering::SeqCst);
        let settlement = claims.settle_taken(
          0,
          claim,
          ANSWER,
          Outcome::Answered,
          |_| {},
          &Tally::new(),
          &mut Vec::new(),
        );
        Some((read, settlement.own))
      })
    };
    let driver = {
      let claims = Arc::clone(&claims);
      let closed = Arc::clone(&closed);
      thread::spawn(move || displace(&claims, &closed))
    };

    let settled = member.join().unwrap();
    driver.join().unwrap();
    drop(claims);
    // The claim is settled once.
    assert_eq!(settlements.settled.load(Ordering::SeqCst), 1);
    let displaced = settlements.displaced.load(Ordering::SeqCst) == 1;
    match settled {
      // The close took the claim first.
      None => assert!(displaced),
      Some((read, own)) => {
        // Where the member read the close as returned before its settle began, the claim reads
        // the closing outcome; and the door's reply agrees with the claim in every run.
        if read {
          assert!(displaced);
        }
        assert_eq!(own, displaced.then_some(ANSWER));
      }
    }
  });
}

#[test]
fn r19_a_blame_stands_only_beside_its_outcome() {
  model(|| {
    let settlements = Arc::new(Settlements::new());
    let claims = lent(&settlements);
    let closed = Arc::new(AtomicBool::new(false));
    let blamed = Arc::new(AtomicBool::new(false));

    let member = {
      let claims = Arc::clone(&claims);
      let blamed = Arc::clone(&blamed);
      thread::spawn(move || {
        if let Some(claim) = claims.take(0) {
          let _ = claims.settle_taken(
            0,
            claim,
            Unanswered::Blamed(lost()),
            Outcome::Unanswered,
            |_| blamed.store(true, Ordering::SeqCst),
            &Tally::new(),
            &mut Vec::new(),
          );
        }
      })
    };
    let driver = {
      let claims = Arc::clone(&claims);
      let closed = Arc::clone(&closed);
      thread::spawn(move || displace(&claims, &closed))
    };

    member.join().unwrap();
    driver.join().unwrap();
    drop(claims);
    assert_eq!(settlements.settled.load(Ordering::SeqCst), 1);
    // The blame's word is written only beside a claim that reads `Blamed`.
    if blamed.load(Ordering::SeqCst) {
      assert_eq!(settlements.blamed.load(Ordering::SeqCst), 1);
    }
  });
}

/// A downstream of the model's, which counts the `settled` marks told on it; and, for the member's
/// clone, how often a clone of it was let go once the team's last round had begun.
#[derive(Clone)]
struct Marks {
  told: Arc<AtomicUsize>,
  last_round: Arc<AtomicBool>,
  let_go_late: Arc<AtomicUsize>,
}

impl Drop for Marks {
  fn drop(&mut self) {
    if self.last_round.load(Ordering::SeqCst) {
      self.let_go_late.fetch_add(1, Ordering::SeqCst);
    }
  }
}

impl Downstream<(), Infallible> for Marks {
  fn poll_ready(
    &mut self,
    _: &mut core::task::Context<'_>,
    _: Parent<'_, ()>,
  ) -> core::task::Poll<Result<(), crate::DownstreamClosed<()>>> {
    core::task::Poll::Ready(Ok(()))
  }

  fn send(
    &mut self,
    _: Parent<'_, ()>,
    output: Infallible,
  ) -> Result<(), DownstreamClosed<Infallible>> {
    match output {}
  }

  fn settled(&mut self, _: Parent<'_, ()>, _: Fate) {
    self.told.fetch_add(1, Ordering::SeqCst);
  }
}

#[test]
fn r19_a_settled_mark_against_a_reclaim_is_told_once() {
  model(|| {
    let settlements = Arc::new(Settlements::new());
    let reach = Arc::new(Reach::<(), Counted, Marks>::new(
      Member::new(MemberIndex::new(0), Generation::new(0)),
      MemberWaker::thread(),
      Arc::new(()),
    ));
    let mut lent = vec![Guarded::new(Counted(Arc::clone(&settlements)))];
    let claims = reach.claims();
    assert!(claims.lend(&mut lent).is_none());
    // The member settled X: its mark is owed in its place.
    let claim = claims.take(0).expect("the claim rests at its place");
    let settled = claims.settle_taken(
      0,
      claim,
      ANSWER,
      Outcome::Answered,
      |_| {},
      &Tally::new(),
      &mut Vec::new(),
    );
    let Owing::InPlace(first) = settled.mark else {
      panic!("the claims are open: the mark waits in its place");
    };
    let late = Arc::new(LateMarks::new());
    let told = Arc::new(AtomicUsize::new(0));
    let last_round = Arc::new(AtomicBool::new(false));
    let member_clone = Marks {
      told: Arc::clone(&told),
      last_round: Arc::clone(&last_round),
      let_go_late: Arc::new(AtomicUsize::new(0)),
    };
    let let_go_late = Arc::clone(&member_clone.let_go_late);
    assert!(
      reach
        .downstream()
        .fill(member_clone, &mut Vec::new())
        .is_ok()
    );

    let member = {
      let (reach, late) = (Arc::clone(&reach), Arc::clone(&late));
      thread::spawn(move || {
        let (record, _input) = Record::new();
        let way = Downward {
          cell: reach.downstream(),
          late: &late,
          flusher: Waker::noop(),
          record: &record,
          by: None,
        };
        let _ = settled_mark::<Counted, Infallible, Marks>(
          way,
          reach.claims(),
          0,
          Owing::InPlace(first),
          &mut Vec::new(),
        );
      })
    };
    let driver = {
      let (reach, late) = (Arc::clone(&reach), Arc::clone(&late));
      let (told, last_round) = (Arc::clone(&told), Arc::clone(&last_round));
      // The driver's own clone, whose drop counts for nothing here.
      let mut own = Marks {
        told: Arc::clone(&told),
        last_round: Arc::new(AtomicBool::new(false)),
        let_go_late: Arc::new(AtomicUsize::new(0)),
      };
      thread::spawn(move || {
        // The real reclaim: a mark found owed is left for the act in flight that names its item,
        // and else told at once, on the driver's own clone.
        let (record, _input) = Record::new();
        let reclaimed = reach.reclaim(
          &Bare::new(),
          Some(Unanswered::Stopped(Stopping::Aborting)),
          &mut OnDriver::<_, _, Infallible>::new(
            Some(&mut own),
            TeamWords {
              flusher: Waker::noop(),
              record: &record,
              lends: &LateLends::new(),
            },
            &mut Letting::default(),
            &mut Vec::new(),
          ),
        );
        assert_eq!(reclaimed.defect, None);
        // The team's last round: what the late marks hold is told; a mark that joins them after
        // the drain is told by nobody.
        last_round.store(true, Ordering::SeqCst);
        let mut drained = Vec::new();
        late.drain(&mut drained);
        told.fetch_add(drained.len(), Ordering::SeqCst);
        drop(late.close());
      })
    };

    member.join().unwrap();
    driver.join().unwrap();
    // X's mark is told once: on the member's clone, at once by the reclaim, or by the last round.
    // It goes untold only where the member's act was still in flight on its clone at the last
    // round: that clone then came back, and was let go, after the round began.
    let told = told.load(Ordering::SeqCst);
    let late_act = let_go_late.load(Ordering::SeqCst);
    assert!(
      told == 1 || (told == 0 && late_act == 1),
      "told {told}, late acts {late_act}"
    );
    assert_eq!(settlements.settled.load(Ordering::SeqCst), 1);
    assert_eq!(settlements.answered.load(Ordering::SeqCst), 1);
  });
}
