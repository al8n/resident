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
  Activity, Claim, Generation, Member, MemberIndex, Outcome, Stopping, Unanswered,
  cell::{DownstreamCell, Taken},
  claim::{Claims, Guarded},
  driver::{self, Fact},
  heartbeat::{Beat, Fenced, Heartbeat},
  ledger::Stage,
  member::ExitGuard,
  park::{MemberWaker, attended, park, park_on, rest},
  stop::StopSignal,
  supervisor::MemberKind,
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
          claim.settle(Outcome::Answered(()), &mut Vec::new());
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
            claim.settle(Outcome::Unanswered(stopped.clone().cast()), &mut Vec::new());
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

  /// The sentence of the law: a sleeper that has not seen its news is woken, or inside a poll.
  fn assert_seen_or_woken(&self, member: &MemberWaker) {
    let run = member.run().read();
    assert!(
      self.seen.load(Ordering::SeqCst) || run.woken || run.in_poll,
      "the news is out, and the member is neither woken nor inside a poll"
    );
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
    words.assert_seen_or_woken(&member);
    words.done.store(true, Ordering::SeqCst);
    wake(&member);
    sleeper.join().unwrap();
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
    words.assert_seen_or_woken(&member);
    words.done.store(true, Ordering::SeqCst);
    wake(&member);
    sleeper.join().unwrap();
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
    assert!(
      words.seen.load(Ordering::SeqCst) || run.woken || run.in_poll,
      "the stop is raised, and the member is neither woken nor inside a poll"
    );
    words.done.store(true, Ordering::SeqCst);
    wake(&member);
    sleeper.join().unwrap();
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
