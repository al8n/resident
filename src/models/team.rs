//! The team's record and its live caps, between the team's handles, its members and its driver.

use core::{
  num::NonZeroUsize,
  task::{Context, Poll, Waker},
  time::Duration,
};

use fairlane::{DefaultPolicy, Quota};
use loom::{
  sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
  },
  thread,
};

use super::{Below, model};
use crate::{
  Generation, Member, MemberIndex, Outcome, Priority, Stopping, Unanswered,
  cell::{Looked, Took},
  claim::LateLends,
  driver::{Enlisted, Letting, OnDriver, Reach, TeamWords},
  fixtures,
  fixtures::{Item, Log, Ticket},
  flusher::FlusherCell,
  park::{MemberWaker, park, park_on},
  pooled::{Band, Caps, Inlet, LiveQuota},
  quarantine::Quarantine,
  record::{Raised, Record, Stop},
  team::Tally,
  ways::Ways as _,
};

/// A team's inlet over a channel of the tests'.
type Inleted = Inlet<Item, Ticket, Priority, DefaultPolicy<Band<Priority>>>;

/// A team's inlet, over a channel of the tests', with the channel's receiver, and the team's record
/// with its first token of input.
fn inleted() -> (
  Arc<Inleted>,
  fixtures::Rx,
  Arc<Record>,
  crate::record::Counted,
) {
  let resolved = fixtures::resolved(1, 1);
  let (tx, rx) = fixtures::channel(&resolved);
  let (record, input) = Record::new();
  let observer: std::sync::Arc<dyn crate::Observer> = std::sync::Arc::new(());
  let inlet = Inlet::new(
    tx,
    Arc::clone(&record),
    Arc::new(Quarantine::new(1)),
    fixtures::fingerprint,
    observer,
  );
  (Arc::new(inlet), rx, record, input)
}

const fn graceful() -> Raised {
  Raised {
    stopping: Stopping::Graceful,
    limit: None,
    grace: None,
  }
}

const fn aborting() -> Raised {
  Raised {
    stopping: Stopping::Aborting,
    limit: Some(Duration::from_secs(1)),
    grace: None,
  }
}

#[test]
fn r31_two_stops_raised_beside_two_takes() {
  model(|| {
    let stop = Arc::new(Stop::new());
    let gracefully = {
      let stop = Arc::clone(&stop);
      thread::spawn(move || stop.raise(graceful()))
    };
    let abortingly = {
      let stop = Arc::clone(&stop);
      thread::spawn(move || stop.raise(aborting()))
    };
    let driver = {
      let stop = Arc::clone(&stop);
      thread::spawn(move || [stop.take(), stop.take()])
    };

    gracefully.join().unwrap();
    abortingly.join().unwrap();
    let taken = driver.join().unwrap();
    // What the two takes left is the next take's.
    let answers: Vec<Raised> = taken.into_iter().chain([stop.take()]).flatten().collect();
    // The abort is never lost, and keeps its grace: a take that answers both stops answers the
    // abort. Every stop raised is answered, alone or merged into the abort.
    assert!(answers.contains(&aborting()));
    assert!(
      answers
        .iter()
        .all(|raised| *raised == graceful() || *raised == aborting())
    );
  });
}

#[test]
fn a_live_cap_against_a_take() {
  model(|| {
    let two = NonZeroUsize::new(2).unwrap();
    let batch = Band::Work(Priority::Batch);
    let resolved = crate::fixtures::resolved(1, 4);
    let caps = Arc::new(Caps::new(&resolved));
    let written = Arc::new(AtomicBool::new(false));

    let setter = {
      let caps = Arc::clone(&caps);
      let written = Arc::clone(&written);
      thread::spawn(move || {
        caps.set(Priority::Batch, two);
        written.store(true, Ordering::SeqCst);
      })
    };
    let member = {
      let caps = Arc::clone(&caps);
      let written = Arc::clone(&written);
      thread::spawn(move || {
        let mut quota = LiveQuota::new(&caps);
        for _ in 0..3 {
          // A take that began after the set returned reads the new cap.
          let after = written.load(Ordering::SeqCst);
          let limit = quota.take(&caps).1.limit_for(batch);
          if after {
            assert_eq!(limit, two.get());
          }
        }
        quota
      })
    };

    setter.join().unwrap();
    let mut quota = member.join().unwrap();
    // A quota made at the moved version holds the new cap.
    assert_eq!(quota.take(&caps).1.limit_for(batch), two.get());
  });
}

#[test]
fn r16_the_last_owned_permit_against_the_end_of_input() {
  model(|| {
    let (inlet, _rx, record, input) = inleted();
    let log = Log::default();
    let (ticket, _stub) = Ticket::new(1, &log);
    let owned = park_on(Inlet::reserve_owned(&inlet, Priority::Batch, input.clone()))
      .expect("the lane has room");

    let producer = thread::spawn(move || drop(input));
    let sender = thread::spawn(move || owned.send(Item::new(1), ticket).is_ok());
    let driver = {
      let inlet = Arc::clone(&inlet);
      let record = Arc::clone(&record);
      thread::spawn(move || {
        let raised = record.stop.take();
        if raised.is_some() {
          inlet.refuse(Unanswered::Stopped(Stopping::Graceful));
          inlet.close(&mut Vec::new());
        }
        raised
      })
    };

    producer.join().unwrap();
    let sent = sender.join().unwrap();
    let taken = driver.join().unwrap();
    assert!(sent, "the send through the last owned permit answers `Ok`");
    // The end of input is raised once: the driver took it, or it is still raised.
    let raised = [taken, record.stop.take()].into_iter().flatten().count();
    assert_eq!(raised, 1);
  });
}

#[test]
fn r6_an_abort_through_the_inlets_doors() {
  model(|| {
    let (inlet, rx, _record, _input) = inleted();
    let log = Log::default();
    let (ticket, stub) = Ticket::new(1, &log);

    let producer = {
      let inlet = Arc::clone(&inlet);
      thread::spawn(move || {
        if let Ok(permit) = inlet.try_reserve(Priority::Batch) {
          // An item handed back keeps its claim, unsettled.
          drop(inlet.send(permit, Item::new(1), ticket));
        }
      })
    };
    let driver = {
      let inlet = Arc::clone(&inlet);
      thread::spawn(move || {
        // The machine's own answer to an abort: `Refuse`, `Close`, and then `Sweep`.
        let stopped = Unanswered::Stopped(Stopping::Aborting);
        inlet.refuse(stopped.clone());
        inlet.close(&mut Vec::new());
        let mut batch = Vec::new();
        while rx.try_recv_many(&mut batch, Quota::up_to(4)).unwrap_or(0) > 0 {
          for received in batch.drain(..) {
            if let crate::pooled::Banded::Work(_, envelope) = received.into_item() {
              let (_item, claim, _origin) = envelope.open();
              claim.settle(
                Outcome::Unanswered(stopped.clone().cast()),
                &Tally::new(),
                &mut Vec::new(),
              );
            }
          }
        }
      })
    };

    producer.join().unwrap();
    driver.join().unwrap();
    drop(inlet);
    // The item was handed back with the refusal, or swept and settled by the abort: its claim
    // never reads `Dropped`.
    assert_ne!(stub.outcome(), Some(Err(Unanswered::Dropped)));
  });
}

#[test]
fn r23_an_enlistment_against_a_member_that_waits_for_it() {
  model(|| {
    let member = MemberWaker::thread();
    let resolved = fixtures::resolved(1, 1);
    let (tx, rx) = fixtures::channel(&resolved);
    let (record, _input) = Record::new();
    let way = fixtures::pool(tx, rx, &resolved, &record);
    let reach = Arc::new(Reach::<_, Ticket, Below>::new(
      Member::new(MemberIndex::new(0), Generation::new(0)),
      std::sync::Arc::clone(&member),
      Arc::new(way.cells()),
    ));
    let flusher = Arc::new(FlusherCell::new());
    assert!(flusher.fill(Below).is_ok());
    let unfilled = Arc::new(AtomicBool::new(false));
    let ended = Arc::new(AtomicBool::new(false));
    let done = Arc::new(AtomicBool::new(false));

    let sleeper = {
      let member = std::sync::Arc::clone(&member);
      let reach = Arc::clone(&reach);
      let (unfilled, ended, done) = (Arc::clone(&unfilled), Arc::clone(&ended), Arc::clone(&done));
      thread::spawn(move || {
        let waker = Waker::from(std::sync::Arc::clone(&member));
        loop {
          park(&member);
          if !ended.load(Ordering::SeqCst) {
            if matches!(
              reach.downstream().look(&waker, &mut Vec::new()),
              Ok(Looked::Filled)
            ) {
              // Both cells are filled: its receiver cell is never read unfilled.
              let mut batch = Vec::new();
              let took = reach.cells().poll_take(
                &mut Context::from_waker(Waker::noop()),
                &mut batch,
                &Quota::up_to(1),
                0,
                &mut Vec::new(),
              );
              if took == Poll::Ready(Took::Unfilled) {
                unfilled.store(true, Ordering::SeqCst);
              }
              ended.store(true, Ordering::SeqCst);
            } else if reach.stop().is_raised() {
              ended.store(true, Ordering::SeqCst);
            }
          }
          if done.load(Ordering::SeqCst) {
            break;
          }
        }
      })
    };
    let driver = {
      let reach = Arc::clone(&reach);
      let flusher = Arc::clone(&flusher);
      thread::spawn(move || {
        let mut letting = Letting::default();
        let enlisted = reach.enlist(
          &way,
          &flusher,
          Below,
          &mut OnDriver::<_, _, ()>::new(
            None,
            TeamWords {
              flusher: Waker::noop(),
              record: &record,
              lends: &LateLends::new(),
            },
            &mut letting,
            &mut Vec::new(),
          ),
        );
        assert!(matches!(enlisted, Enlisted::Done));
        reach.signal(&mut Vec::new());
        way
      })
    };

    // The team's channel stays open until the member has ended.
    let _way = driver.join().unwrap();
    let run = member.run().read();
    assert!(
      ended.load(Ordering::SeqCst) || run.woken || run.in_poll,
      "the member is enlisted and signalled, and is neither woken nor inside a poll"
    );
    done.store(true, Ordering::SeqCst);
    Waker::from(std::sync::Arc::clone(&member)).wake();
    sleeper.join().unwrap();
    assert!(
      !unfilled.load(Ordering::SeqCst),
      "the member read its receiver cell unfilled"
    );
  });
}
