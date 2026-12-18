//! The team's flusher, between the driver and one or two flushers.

use core::{
  future::poll_fn,
  task::{Context, Poll},
};

use loom::{
  sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
  },
  thread,
};

use super::model;
use crate::{
  Downstream, DownstreamClosed, Fate, OutcomeKind, Parent,
  cell::{LateMarks, Owed},
  driver::Record,
  flusher::{Flusher, Round, attended, round},
  park::park_on,
};

/// What the node below was told: each `settled` mark, and each flush, with the thread that made it.
#[derive(Default)]
struct Told {
  marks: AtomicUsize,
  flushes: AtomicUsize,
  by: Mutex<Vec<thread::ThreadId>>,
}

/// A clone of the node below, which counts what it is told.
struct Below(Arc<Told>);

impl Clone for Below {
  fn clone(&self) -> Self {
    Self(Arc::clone(&self.0))
  }
}

impl Downstream<(), ()> for Below {
  fn poll_ready(
    &mut self,
    _: &mut Context<'_>,
    _: Parent<'_, ()>,
  ) -> Poll<Result<(), fairlane::Closed>> {
    Poll::Ready(Ok(()))
  }

  fn send(&mut self, _: Parent<'_, ()>, (): ()) -> Result<(), DownstreamClosed<()>> {
    Ok(())
  }

  fn settled(&mut self, _: Parent<'_, ()>, _: Fate) {
    self.0.marks.fetch_add(1, Ordering::SeqCst);
  }

  fn poll_flush(&mut self, _: &mut Context<'_>) -> Poll<()> {
    self.0.flushes.fetch_add(1, Ordering::SeqCst);
    self.0.by.lock().unwrap().push(thread::current().id());
    Poll::Ready(())
  }
}

/// A mark that the team owes.
fn owed() -> Owed<()> {
  Owed {
    origin: (),
    first: (0, 0),
    fate: Fate::GivenUp(OutcomeKind::Stopped),
  }
}

#[test]
fn r24_the_last_flush_follows_a_late_mark() {
  model(|| {
    let told = Arc::new(Told::default());
    let flusher = Arc::new(Flusher::new());
    let generation = flusher.advance(&mut Vec::new()).unwrap();
    assert!(flusher.cell().fill(Below(Arc::clone(&told))).is_ok());
    let late = Arc::new(LateMarks::new());
    let (record, _input) = Record::new();
    let done = Arc::new(AtomicBool::new(false));
    let flushed = Arc::new(AtomicBool::new(false));

    let task = {
      let flusher = Arc::clone(&flusher);
      let late = Arc::clone(&late);
      let record = Arc::clone(&record);
      let done = Arc::clone(&done);
      let flushed = Arc::clone(&flushed);
      let told = Arc::clone(&told);
      thread::spawn(move || {
        let (mut marks, mut caught) = (Vec::new(), Vec::new());
        let inner = poll_fn(|_| {
          match round::<(), (), _>(
            &flusher,
            generation,
            &late,
            &record,
            &mut marks,
            &mut caught,
          ) {
            // The last flush is done: it answers what was told before it.
            Round::Flushed => {
              flushed.store(true, Ordering::SeqCst);
              Poll::Ready(Some(told.marks.load(Ordering::SeqCst)))
            }
            Round::Ended => Poll::Ready(None),
            // The model's own stop ends the task only where no raise waits for a round: a round
            // that rested on an earlier raise, while the last one came, leaves that raise for the
            // next round, which flushes.
            Round::Rest if done.load(Ordering::SeqCst) && !flusher.words().is_raised() => {
              Poll::Ready(None)
            }
            Round::Rest => Poll::Pending,
          }
        });
        park_on(attended(flusher.shared(), generation, inner))
      })
    };
    let driver = {
      let flusher = Arc::clone(&flusher);
      let late = Arc::clone(&late);
      thread::spawn(move || {
        flusher.flush(false, &mut Vec::new());
        assert!(late.push(owed()).is_ok());
        flusher.waker().wake_by_ref();
        flusher.flush(true, &mut Vec::new());
      })
    };

    driver.join().unwrap();
    // The last flush is asked: the flusher is raised, or inside a round, or it has flushed. The
    // three are read in the order a round moves through them, which enters, then clears the flag,
    // then flushes, and only then leaves: a round that moves between two readings is seen by the
    // later one.
    let raised = flusher.words().is_raised();
    let run = flusher.words().standing_run();
    let has_flushed = flushed.load(Ordering::SeqCst);
    assert!(
      raised || run.in_poll || has_flushed,
      "the last flush is asked, and the flusher is neither raised nor inside a round"
    );
    done.store(true, Ordering::SeqCst);
    flusher.flush(false, &mut Vec::new());
    // `Flushed` once, after a round that told that mark.
    assert_eq!(task.join().unwrap().ok(), Some(Some(1)));
  });
}

/// The driver advances while the first flusher runs one round, and the second flusher runs one
/// round after the advance, on the driver's thread; `owed` marks were pushed before either began.
/// The second flusher's round runs with the clone, or its flag ends raised for the next one; and
/// each owed mark is told once, or is still owed.
fn r29(owed: usize) {
  let told = Arc::new(Told::default());
  let flusher = Arc::new(Flusher::new());
  let first = flusher.advance(&mut Vec::new()).unwrap();
  assert!(flusher.cell().fill(Below(Arc::clone(&told))).is_ok());
  let late = Arc::new(LateMarks::new());
  let (record, _input) = Record::new();
  for _ in 0..owed {
    assert!(late.push(self::owed()).is_ok());
    flusher.waker().wake_by_ref();
  }

  let one = {
    let flusher = Arc::clone(&flusher);
    let late = Arc::clone(&late);
    let record = Arc::clone(&record);
    thread::spawn(move || {
      let (mut marks, mut caught) = (Vec::new(), Vec::new());
      let _ = round::<(), (), _>(&flusher, first, &late, &record, &mut marks, &mut caught);
    })
  };
  let driver = {
    let flusher = Arc::clone(&flusher);
    let late = Arc::clone(&late);
    let record = Arc::clone(&record);
    thread::spawn(move || {
      let second = flusher.advance(&mut Vec::new()).unwrap();
      let (mut marks, mut caught) = (Vec::new(), Vec::new());
      let _ = round::<(), (), _>(&flusher, second, &late, &record, &mut marks, &mut caught);
      thread::current().id()
    })
  };

  one.join().unwrap();
  let second = driver.join().unwrap();
  let flushed_by_second = told.by.lock().unwrap().contains(&second);
  assert!(
    flushed_by_second || flusher.words().is_raised(),
    "the second flusher rests with its flag clear"
  );
  let mut left = Vec::new();
  late.drain(&mut left);
  assert!(told.marks.load(Ordering::SeqCst) <= owed);
  assert_eq!(
    told.marks.load(Ordering::SeqCst) + left.len(),
    owed,
    "a mark is told by nobody"
  );
}

#[test]
fn r29_a_second_flusher_against_the_first() {
  model(|| r29(0));
}

#[test]
fn r29_a_late_mark_against_a_second_flusher() {
  model(|| r29(1));
}

#[test]
fn r29_a_replaced_flushers_poll_against_its_successors_wake() {
  model(|| {
    let flusher = Arc::new(Flusher::<Below>::new());
    let first = flusher.advance(&mut Vec::new()).unwrap();

    // One poll of the first flusher's task, through its wrapper.
    let one = {
      let flusher = Arc::clone(&flusher);
      thread::spawn(move || {
        let _ = park_on(attended(
          flusher.shared(),
          first,
          poll_fn(|_| Poll::Ready(())),
        ));
      })
    };
    // The driver starts the second, whose word the advance's raise wakes.
    let driver = {
      let flusher = Arc::clone(&flusher);
      thread::spawn(move || {
        let _ = flusher.advance(&mut Vec::new()).unwrap();
      })
    };

    one.join().unwrap();
    driver.join().unwrap();
    // The second flusher was never polled: its word reads its wake, and no poll, whatever the
    // first's poll did meanwhile.
    let run = flusher.words().standing_run();
    assert!(run.woken, "a replaced flusher cleared its successor's wake");
    assert!(!run.in_poll);
    assert_eq!(run.polls, 0);
  });
}
