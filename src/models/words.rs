//! The words that a member and its driver share with no lock between them: the heartbeat and its
//! fence, the run word and the park, the stop signal, and the exit guard.
//!
//! An actor that a defect may leave asleep is written as a sleeper: it parks through the crate's
//! own park, in a loop that also reads `done`, a word of the model's own. The main thread joins
//! every other actor, and asserts that a sleeper that has not seen its news is woken, or inside a
//! poll; only then does it set `done`, and wake the sleeper, and join it.

use core::task::Waker;

use futures_channel::mpsc;
use loom::{
  sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
  },
  thread,
};

use super::model;
use crate::{
  Activity, Claim, Downstream, DownstreamClosed, Generation, Member, MemberIndex, Outcome, Parent,
  Stopping, Unanswered,
  after::Position,
  cell::{DownstreamCell, LateMarks, Taken},
  claim::{Claims, Guarded},
  driver,
  fact::{Fact, Stage, TurnKind},
  heartbeat::{Beat, Fenced, Heartbeat},
  ledger::{Input as LedgerInput, Ledger},
  member::{DoorState, Downward, ExitGuard, Filed, MemberDoors},
  park::{MemberWaker, attended, park, park_on, rest},
  record::Record,
  stop::StopSignal,
  supervisor::MemberKind,
  sync::AtomicBool as SyncAtomicBool,
  work::Doors,
};

/// A claim that counts its settlements.
struct Tally(Arc<AtomicUsize>);

impl Claim for Tally {
  type Answer = ();
  type Fault = ();
  type Origin = ();

  fn origin(&self) {}

  fn settle(self, _: Outcome<(), ()>) {
    self.0.fetch_add(1, Ordering::SeqCst);
  }
}

/// The member's `write` against the driver's fence from the word before it. Two claims are
/// lent: where the member's write passed, it takes one, and settles it; where the driver's fence
/// won, it closes the claims and settles what comes back. Exactly one of the two swaps wins, and
/// every claim is settled once: one that rests at the end is settled by the claims' own drop.
fn r17(write: fn(&Heartbeat, &Beat) -> Result<(), Fenced>) {
  model(move || {
    let heartbeat = Arc::new(Heartbeat::new());
    let settled = Arc::new(AtomicUsize::new(0));
    let claims = Arc::new(Claims::new());
    let mut lent = vec![
      Guarded::new(Tally(Arc::clone(&settled))),
      Guarded::new(Tally(Arc::clone(&settled))),
    ];
    assert!(claims.lend(&mut lent).is_none());
    let before = heartbeat.read();

    let member = {
      let heartbeat = Arc::clone(&heartbeat);
      let claims = Arc::clone(&claims);
      thread::spawn(move || {
        let beat = Beat::new();
        let wrote = write(&heartbeat, &beat).is_ok();
        if wrote && let Some(claim) = claims.take(0) {
          claim.settle(
            Outcome::Answered(()),
            &crate::team::Tally::new(),
            &mut Vec::new(),
          );
        }
        wrote
      })
    };
    let driver = {
      let heartbeat = Arc::clone(&heartbeat);
      let claims = Arc::clone(&claims);
      thread::spawn(move || {
        let fenced = heartbeat.fence(before);
        if fenced {
          let stopped = Unanswered::Stopped(Stopping::Aborting);
          for claim in claims.close(stopped.clone(), &mut Vec::new()) {
            claim.settle(
              Outcome::Unanswered(stopped.clone().cast()),
              &crate::team::Tally::new(),
              &mut Vec::new(),
            );
          }
        }
        fenced
      })
    };

    let wrote = member.join().unwrap();
    let fenced = driver.join().unwrap();
    assert_ne!(wrote, fenced, "exactly one of the two swaps wins");
    drop(claims);
    assert_eq!(settled.load(Ordering::SeqCst), 2);
  });
}

#[test]
fn r17_a_calls_return() {
  r17(|heartbeat, beat| heartbeat.set(beat, Activity::Working, Some(Stage::Work), false, false));
}

#[test]
fn r17_the_last_write_before_a_report() {
  r17(|heartbeat, beat| heartbeat.progress(beat));
}

#[test]
fn r17_a_builds_end() {
  r17(|heartbeat, beat| heartbeat.set(beat, Activity::Idle, None, false, false));
}

#[test]
fn r17_the_write_that_begins_a_poll_of_a_wait() {
  r17(|heartbeat, beat| heartbeat.set(beat, Activity::Emitting, Some(Stage::Work), true, true));
}

/// A downstream that accepts nothing and does nothing, for models over [`MemberDoors`].
#[derive(Clone)]
struct Noop;

impl Downstream<(), ()> for Noop {
  fn poll_ready(
    &mut self,
    _: &mut core::task::Context<'_>,
    _: Parent<'_, ()>,
  ) -> core::task::Poll<Result<(), crate::DownstreamClosed<()>>> {
    core::task::Poll::Ready(Ok(()))
  }

  fn send(&mut self, _: Parent<'_, ()>, (): ()) -> Result<(), DownstreamClosed<()>> {
    Ok(())
  }

  fn poll_flush(&mut self, _: &mut core::task::Context<'_>) -> core::task::Poll<()> {
    core::task::Poll::Ready(())
  }
}

/// Outcome tag recorded by [`Recorded`].
const UNSETTLED: usize = 0;
const ANSWERED: usize = 1;
const STOPPED: usize = 2;
const OTHER: usize = 3;

/// A claim that records its settlement count and outcome kind in loom atomics.
struct Recorded {
  count: Arc<AtomicUsize>,
  kind: Arc<AtomicUsize>,
}

impl Claim for Recorded {
  type Answer = ();
  type Fault = ();
  type Origin = ();

  fn origin(&self) {}

  fn settle(self, outcome: Outcome<(), ()>) {
    self.count.fetch_add(1, Ordering::SeqCst);
    let tag = match outcome {
      Outcome::Answered(()) => ANSWERED,
      Outcome::Unanswered(Unanswered::Stopped(Stopping::Aborting)) => STOPPED,
      Outcome::Unanswered(_) => OTHER,
    };
    self.kind.store(tag, Ordering::SeqCst);
  }
}

/// The member calls the shipped [`MemberDoors::answer`] door for one item while the driver fences
/// from the word before it and closes the claims where the fence won. Where the fence won, the
/// item reads the driver's outcome and `answer` handed its answer back.
#[test]
fn r17_an_answer_writes_before_it_takes() {
  model(|| {
    let heartbeat = Arc::new(Heartbeat::new());
    let count = Arc::new(AtomicUsize::new(0));
    let kind = Arc::new(AtomicUsize::new(UNSETTLED));
    let claims = Arc::new(Claims::new());
    let mut lent = vec![Guarded::new(Recorded {
      count: Arc::clone(&count),
      kind: Arc::clone(&kind),
    })];
    assert!(claims.lend(&mut lent).is_none());
    let before = heartbeat.read();
    let cell = Arc::new(DownstreamCell::<Noop, ()>::new());
    let late = Arc::new(LateMarks::new());
    let (record, _input) = Record::new();

    let member = {
      let heartbeat = Arc::clone(&heartbeat);
      let claims = Arc::clone(&claims);
      let cell = Arc::clone(&cell);
      let late = Arc::clone(&late);
      let record = Arc::clone(&record);
      thread::spawn(move || {
        let member_id = Member::new(MemberIndex::new(0), Generation::new(0));
        let mut ledger = Ledger::new(member_id);
        let mut actions = Vec::new();
        ledger.handle(
          LedgerInput::Began {
            kind: TurnKind::Fresh,
            second: false,
            entries: vec![None],
          },
          &mut actions,
        );
        let beat = Beat::new();
        let stop = StopSignal::new(Waker::noop().clone());
        let flusher = Waker::noop().clone();
        let way = Downward {
          cell: &cell,
          late: &late,
          flusher: &flusher,
          record: &record,
          by: None,
        };
        let filed = [Filed::new((), Position::default())];
        let mut closed = [false; 2];
        let vacated = SyncAtomicBool::new(false);
        let dropped = SyncAtomicBool::new(false);
        let request = crate::requests::GenRequestCell::new();
        let services = crate::requests::ServiceCell::empty();
        let request_dropped = SyncAtomicBool::new(false);
        let state = DoorState {
          heartbeat: &heartbeat,
          beat: &beat,
          stop: &stop,
          closed: &mut closed,
          vacated: &vacated,
          dropped: &dropped,
          request: &request,
          services: &services,
          request_dropped: &request_dropped,
        };
        let mut doors = MemberDoors::new(&mut ledger, &claims, way, &filed, state);
        Doors::<(), ()>::answer(&mut doors, 0, ()).is_ok()
      })
    };
    let driver = {
      let heartbeat = Arc::clone(&heartbeat);
      let claims = Arc::clone(&claims);
      thread::spawn(move || {
        let fenced = heartbeat.fence(before);
        if fenced {
          let stopped = Unanswered::Stopped(Stopping::Aborting);
          for claim in claims.close(stopped.clone(), &mut Vec::new()) {
            claim.settle(
              Outcome::Unanswered(stopped.clone().cast()),
              &crate::team::Tally::new(),
              &mut Vec::new(),
            );
          }
        }
        fenced
      })
    };

    let answered = member.join().unwrap();
    let fenced = driver.join().unwrap();
    assert_eq!(count.load(Ordering::SeqCst), 1, "item is settled once");
    if fenced {
      assert!(
        !answered,
        "where the fence won, `answer` must hand its answer back"
      );
      assert_eq!(
        kind.load(Ordering::SeqCst),
        STOPPED,
        "where the fence won, the item must read the driver's outcome"
      );
    } else {
      assert!(answered, "where the fence lost, `answer` settles the item");
      assert_eq!(kind.load(Ordering::SeqCst), ANSWERED);
    }
  });
}

/// The words of one sleeper: its news, whether it saw it, and the model's `done`.
#[derive(Clone)]
struct Words {
  news: Arc<AtomicBool>,
  seen: Arc<AtomicBool>,
  done: Arc<AtomicBool>,
}

impl Words {
  fn new() -> Self {
    Self {
      news: Arc::new(AtomicBool::new(false)),
      seen: Arc::new(AtomicBool::new(false)),
      done: Arc::new(AtomicBool::new(false)),
    }
  }

  /// The sleeper's look, after each park: it reads its news, and answers whether it is done.
  fn look(&self) -> bool {
    if self.news.load(Ordering::SeqCst) {
      self.seen.store(true, Ordering::SeqCst);
    }
    self.done.load(Ordering::SeqCst)
  }

  /// Whether a sleeper that has not seen its news is woken, or inside a poll.
  fn seen_or_woken(&self, member: &MemberWaker) -> bool {
    let run = member.run().read();
    self.seen.load(Ordering::SeqCst) || run.woken || run.in_poll
  }
}

/// A wake of `member`'s, from the main thread.
fn wake(member: &std::sync::Arc<MemberWaker>) {
  Waker::from(std::sync::Arc::clone(member)).wake();
}

#[test]
fn r25_a_parked_thread_sees_the_news() {
  model(|| {
    let member = MemberWaker::thread();
    member.run().wake();
    let words = Words::new();

    let sleeper = {
      let member = std::sync::Arc::clone(&member);
      let words = words.clone();
      thread::spawn(move || {
        loop {
          park(&member);
          if words.look() {
            break;
          }
        }
      })
    };
    let waker = {
      let member = std::sync::Arc::clone(&member);
      let news = Arc::clone(&words.news);
      thread::spawn(move || {
        news.store(true, Ordering::SeqCst);
        wake(&member);
      })
    };

    waker.join().unwrap();
    let ok = words.seen_or_woken(&member);
    words.done.store(true, Ordering::SeqCst);
    wake(&member);
    sleeper.join().unwrap();
    assert!(
      ok,
      "the news is out, and the member is neither woken nor inside a poll"
    );
  });
}

#[test]
fn r25_a_task_sees_the_news() {
  model(|| {
    let member = MemberWaker::task();
    member.run().wake();
    let words = Words::new();

    let sleeper = {
      let member = std::sync::Arc::clone(&member);
      let words = words.clone();
      thread::spawn(move || {
        // A task's poll looks at its words after the wrapper's enter, and only then rests: a news
        // that came before the poll is seen by it.
        let inner = async move {
          loop {
            if words.look() {
              break;
            }
            rest().await;
          }
        };
        assert!(park_on(attended(member, inner)).is_ok());
      })
    };
    let waker = {
      let member = std::sync::Arc::clone(&member);
      let news = Arc::clone(&words.news);
      thread::spawn(move || {
        news.store(true, Ordering::SeqCst);
        wake(&member);
      })
    };

    waker.join().unwrap();
    let ok = words.seen_or_woken(&member);
    words.done.store(true, Ordering::SeqCst);
    wake(&member);
    sleeper.join().unwrap();
    assert!(
      ok,
      "the news is out, and the member is neither woken nor inside a poll"
    );
  });
}

/// The door was moved: a second thread parks through the same waker while the wake lands. A park
/// that misses its wake sleeps for good, beside a mark that stays set, which no reading of the run
/// word shows: so this arm alone ends at the join of that thread, with no release.
#[test]
fn r25_a_door_moved_to_another_thread_sees_the_news() {
  model(|| {
    let member = MemberWaker::thread();
    let news = Arc::new(AtomicBool::new(false));

    let moved = {
      let member = std::sync::Arc::clone(&member);
      let news = Arc::clone(&news);
      thread::spawn(move || {
        park(&member);
        news.load(Ordering::SeqCst)
      })
    };
    let waker = {
      let member = std::sync::Arc::clone(&member);
      let news = Arc::clone(&news);
      thread::spawn(move || {
        news.store(true, Ordering::SeqCst);
        wake(&member);
      })
    };

    waker.join().unwrap();
    assert!(
      moved.join().unwrap(),
      "the thread that parked sees the news"
    );
  });
}

/// The driver raises a stop while the member stands in a wait that answered `Pending`, which
/// `wait` makes again after each of its parks. The member leaves the wait.
fn r5(wait: fn(&DownstreamCell<u8, ()>, &Waker)) {
  model(move || {
    let member = MemberWaker::thread();
    member.run().wake();
    let waker = Waker::from(std::sync::Arc::clone(&member));
    let stop = Arc::new(StopSignal::new(waker.clone()));
    let cell = Arc::new(DownstreamCell::<u8, ()>::new());
    let words = Words::new();

    let sleeper = {
      let member = std::sync::Arc::clone(&member);
      let stop = Arc::clone(&stop);
      let cell = Arc::clone(&cell);
      let words = words.clone();
      thread::spawn(move || {
        loop {
          park(&member);
          wait(&cell, &waker);
          if stop.is_raised() {
            words.news.store(true, Ordering::SeqCst);
          }
          if words.look() {
            break;
          }
        }
      })
    };
    let driver = {
      let stop = Arc::clone(&stop);
      thread::spawn(move || stop.raise(&mut Vec::new()))
    };

    driver.join().unwrap();
    // The stop's news is the flag itself: a member that read it set has left its wait.
    let run = member.run().read();
    let ok = words.seen.load(Ordering::SeqCst) || run.woken || run.in_poll;
    words.done.store(true, Ordering::SeqCst);
    wake(&member);
    sleeper.join().unwrap();
    assert!(
      ok,
      "the stop is raised, and the member is neither woken nor inside a poll"
    );
  });
}

#[test]
fn r5_a_stop_reaches_a_member_that_waits_for_its_enlistment() {
  r5(|cell, waker| {
    let _ = cell.look(waker, &mut Vec::new());
  });
}

#[test]
fn r5_a_stop_reaches_a_member_that_waits_for_room_below() {
  r5(|cell, waker| {
    // The cell is filled once; then each wait parks a door's wait in its clone.
    let _ = cell.fill(1, &mut Vec::new());
    if let Taken::Held((clone, _)) = cell.take(None) {
      let _ = cell.put(clone, Some(waker.clone()), &crate::cell::LateMarks::new());
    }
  });
}

#[test]
fn r5_a_bodys_wait_for_the_stop_against_its_raise() {
  struct Woken(Arc<AtomicBool>);

  impl std::task::Wake for Woken {
    fn wake(self: std::sync::Arc<Self>) {
      self.wake_by_ref();
    }

    fn wake_by_ref(self: &std::sync::Arc<Self>) {
      self.0.store(true, Ordering::SeqCst);
    }
  }

  model(|| {
    let stop = Arc::new(StopSignal::new(Waker::noop().clone()));
    let woken = Arc::new(AtomicBool::new(false));
    let waker = Waker::from(std::sync::Arc::new(Woken(Arc::clone(&woken))));
    let body = {
      let stop = Arc::clone(&stop);
      thread::spawn(move || {
        let mut number = None;
        let over = stop.wait(&mut number, &waker);
        (over, number)
      })
    };
    let driver = {
      let stop = Arc::clone(&stop);
      thread::spawn(move || stop.raise(&mut Vec::new()))
    };

    let (over, number) = body.join().unwrap();
    driver.join().unwrap();
    assert!(
      over || woken.load(Ordering::SeqCst),
      "the stop is raised, and its wait is neither over nor woken"
    );
    if let Some(number) = number {
      stop.leave(number);
    }
  });
}

/// The member's exit guard, of a task's, told by `tell`, is dropped while the driver's fence
/// races it. Answers whether the fence won, and the facts that the guard sent.
fn r7(tell: fn(&mut ExitGuard)) -> (bool, Vec<Fact>) {
  let member = Member::new(MemberIndex::new(0), Generation::new(0));
  let words = Arc::new(driver::Words::new(Waker::noop().clone()));
  let (facts, mut heard) = mpsc::unbounded();
  let guard = {
    let words = Arc::clone(&words);
    thread::spawn(move || {
      let mut guard = ExitGuard::new(facts, member, MemberKind::Task, words);
      tell(&mut guard);
      drop(guard);
    })
  };
  let driver = {
    let words = Arc::clone(&words);
    thread::spawn(move || words.heartbeat().fence(crate::heartbeat::Reading::BUILD))
  };
  guard.join().unwrap();
  let fenced = driver.join().unwrap();
  let mut sent = Vec::new();
  while let Ok(fact) = heard.try_recv() {
    sent.push(fact);
  }
  (fenced, sent)
}

#[test]
fn r7_a_stated_end_is_sent() {
  model(|| {
    let member = Member::new(MemberIndex::new(0), Generation::new(0));
    let (_, sent) = r7(|guard| {
      guard.stated(Fact::Exited {
        member: Member::new(MemberIndex::new(0), Generation::new(0)),
        stopping: Stopping::Graceful,
      });
    });
    assert_eq!(
      sent,
      [Fact::Exited {
        member,
        stopping: Stopping::Graceful
      }]
    );
  });
}

#[test]
fn r7_a_crash_that_the_catch_tells_is_sent() {
  model(|| {
    let member = Member::new(MemberIndex::new(0), Generation::new(0));
    let (_, sent) = r7(ExitGuard::crashed);
    assert_eq!(sent, [Fact::Crashed(member)]);
  });
}

#[test]
fn r7_an_untold_guard_reads_the_fence_once() {
  model(|| {
    let member = Member::new(MemberIndex::new(0), Generation::new(0));
    let (fenced, sent) = r7(|_| {});
    // `Crashed` where the guard's reading found the mark, and nothing where it did not: never
    // `Crashed` without the fence, and never more than one fact.
    assert!(sent.len() <= 1);
    if !fenced {
      assert!(sent.is_empty());
    }
    assert!(sent.iter().all(|fact| *fact == Fact::Crashed(member)));
  });
}
