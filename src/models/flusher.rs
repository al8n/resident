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
  Claim, Downstream, DownstreamClosed, Fate, Outcome, OutcomeKind, Parent, Stopping, Unanswered,
  cell::{DownstreamCell, LateMarks, Owed},
  claim::{Claims, Guarded, LateLends},
  driver::Record,
  entry::Position,
  flusher::{Flusher, Round, RoundLists, attended, round},
  member::{Downward, hand_back},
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
  ) -> Poll<Result<(), DownstreamClosed<()>>> {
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

/// What became of the one claim of an item that a member's receive took after its generation's
/// reclaim: how often it was settled, and how often once the team's finish had begun, which the
/// driver writes in `finished` before it closes the team's late lends.
#[derive(Default)]
struct Seen {
  settled: AtomicUsize,
  after_finish: AtomicUsize,
  finished: AtomicBool,
}

/// The claim of an item that a member's receive took after its generation's reclaim.
struct Late(Arc<Seen>);

impl Claim for Late {
  type Answer = ();
  type Fault = ();
  type Origin = ();

  fn origin(&self) {}

  fn settle(self, _: Outcome<(), ()>) {
    self.0.settled.fetch_add(1, Ordering::SeqCst);
    if self.0.finished.load(Ordering::SeqCst) {
      self.0.after_finish.fetch_add(1, Ordering::SeqCst);
    }
  }
}

/// A mark that the team owes.
fn owed() -> Owed<()> {
  Owed::settled((), Position::default(), Fate::GivenUp(OutcomeKind::Stopped))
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
        let (mut lists, mut caught) = (RoundLists::new(), Vec::new());
        let lends = LateLends::<Late>::new();
        let inner = poll_fn(|_| {
          match round::<Late, (), _>(
            &flusher,
            generation,
            &late,
            &lends,
            &record,
            &mut lists,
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
    let ok = raised || run.in_poll || has_flushed;
    done.store(true, Ordering::SeqCst);
    flusher.flush(false, &mut Vec::new());
    let joined = task.join().unwrap().ok();
    assert!(
      ok,
      "the last flush is asked, and the flusher is neither raised nor inside a round"
    );
    // `Flushed` once, after a round that told that mark.
    assert_eq!(joined, Some(Some(1)));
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
      let (mut lists, mut caught) = (RoundLists::new(), Vec::new());
      let lends = LateLends::<Late>::new();
      let _ = round::<Late, (), _>(
        &flusher,
        first,
        &late,
        &lends,
        &record,
        &mut lists,
        &mut caught,
      );
    })
  };
  let driver = {
    let flusher = Arc::clone(&flusher);
    let late = Arc::clone(&late);
    let record = Arc::clone(&record);
    thread::spawn(move || {
      let second = flusher.advance(&mut Vec::new()).unwrap();
      let (mut lists, mut caught) = (RoundLists::new(), Vec::new());
      let lends = LateLends::<Late>::new();
      let _ = round::<Late, (), _>(
        &flusher,
        second,
        &late,
        &lends,
        &record,
        &mut lists,
        &mut caught,
      );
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

/// A node below that, once armed, owes the team one mark from inside its next flush, and raises
/// the flusher through the waker that flush was polled with: as a member's late settle lands
/// inside a flush of the flusher's.
struct Raising {
  told: Arc<Told>,
  late: Arc<LateMarks<()>>,
  armed: Arc<AtomicBool>,
}

impl Clone for Raising {
  fn clone(&self) -> Self {
    Self {
      told: Arc::clone(&self.told),
      late: Arc::clone(&self.late),
      armed: Arc::clone(&self.armed),
    }
  }
}

impl Downstream<(), ()> for Raising {
  fn poll_ready(
    &mut self,
    _: &mut Context<'_>,
    _: Parent<'_, ()>,
  ) -> Poll<Result<(), DownstreamClosed<()>>> {
    Poll::Ready(Ok(()))
  }

  fn send(&mut self, _: Parent<'_, ()>, (): ()) -> Result<(), DownstreamClosed<()>> {
    Ok(())
  }

  fn settled(&mut self, _: Parent<'_, ()>, _: Fate) {
    self.told.marks.fetch_add(1, Ordering::SeqCst);
  }

  fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<()> {
    self.told.flushes.fetch_add(1, Ordering::SeqCst);
    if self.armed.swap(false, Ordering::SeqCst) {
      assert!(self.late.push(owed()).is_ok());
      cx.waker().wake_by_ref();
    }
    Poll::Ready(())
  }
}

/// The first flusher runs one round, which may begin before the second is started, while the
/// driver starts the second, asks for the last flush, arms the node below, and runs the second's
/// task until its last flush is done. The node below owes one mark from inside the first flush
/// after it was armed, and raises the flusher: the second answers `Flushed` only after a round
/// that told that mark.
#[test]
fn r29_a_replaced_flusher_against_its_successors_last_raise() {
  model(|| {
    let told = Arc::new(Told::default());
    let late = Arc::new(LateMarks::new());
    let armed = Arc::new(AtomicBool::new(false));
    let flusher = Arc::new(Flusher::new());
    let first = flusher.advance(&mut Vec::new()).unwrap();
    assert!(
      flusher
        .cell()
        .fill(Raising {
          told: Arc::clone(&told),
          late: Arc::clone(&late),
          armed: Arc::clone(&armed),
        })
        .is_ok()
    );
    let (record, _input) = Record::new();

    let driver = {
      let (flusher, late, record, told) = (
        Arc::clone(&flusher),
        Arc::clone(&late),
        Arc::clone(&record),
        Arc::clone(&told),
      );
      thread::spawn(move || {
        let second = flusher.advance(&mut Vec::new()).unwrap();
        flusher.flush(true, &mut Vec::new());
        let _ = armed.swap(true, Ordering::SeqCst);
        let (mut lists, mut caught) = (RoundLists::new(), Vec::new());
        let lends = LateLends::<Late>::new();
        let inner = poll_fn(|_| {
          match round::<Late, (), _>(
            &flusher,
            second,
            &late,
            &lends,
            &record,
            &mut lists,
            &mut caught,
          ) {
            // The last flush is done: it answers what was told before it.
            Round::Flushed => Poll::Ready(Some(told.marks.load(Ordering::SeqCst))),
            Round::Ended => Poll::Ready(None),
            Round::Rest => Poll::Pending,
          }
        });
        park_on(attended(flusher.shared(), second, inner))
      })
    };

    let replaced = thread::spawn(move || {
      let (mut lists, mut caught) = (RoundLists::new(), Vec::new());
      let lends = LateLends::<Late>::new();
      let _ = round::<Late, (), _>(
        &flusher,
        first,
        &late,
        &lends,
        &record,
        &mut lists,
        &mut caught,
      );
    });

    replaced.join().unwrap();
    assert_eq!(
      driver.join().unwrap().ok(),
      Some(Some(1)),
      "the second's last flush is done only after a round told the mark owed inside a flush"
    );
  });
}

/// The member's lend of a batch that its receive took after its generation's reclaim, against the
/// team's last flush and its finish. The generation's downstream cell and its claims are closed,
/// and the last flush is asked, before the three threads begin: the member lends `X`; the
/// flusher's task runs its rounds until the last flush is done; and the driver, once that is so,
/// begins the finish, and closes the team's late lends and its late marks. `X` is settled once:
/// by a round, which tells its `settled` mark, or after the finish began, with no mark.
#[test]
fn r24_a_late_lend_against_the_last_flush() {
  model(|| {
    let told = Arc::new(Told::default());
    let seen = Arc::new(Seen::default());
    let flusher = Arc::new(Flusher::new());
    let generation = flusher.advance(&mut Vec::new()).unwrap();
    assert!(flusher.cell().fill(Below(Arc::clone(&told))).is_ok());
    let late = Arc::new(LateMarks::new());
    let lends = Arc::new(LateLends::new());
    let (record, _input) = Record::new();
    let cell = Arc::new(DownstreamCell::<Below, ()>::new());
    drop(cell.close(&mut Vec::new()));
    let claims = Claims::new();
    assert!(
      claims
        .close(Unanswered::Stopped(Stopping::Aborting), &mut Vec::new())
        .is_empty()
    );
    flusher.flush(true, &mut Vec::new());

    let member = {
      let (flusher, late, lends, record, seen) = (
        Arc::clone(&flusher),
        Arc::clone(&late),
        Arc::clone(&lends),
        Arc::clone(&record),
        Arc::clone(&seen),
      );
      thread::spawn(move || {
        let mut lent = vec![Guarded::new(Late(seen))];
        let outcome = claims.lend(&mut lent).expect("the claims are closed");
        let way = Downward {
          cell: &cell,
          late: &late,
          flusher: flusher.waker(),
          record: &record,
          by: None,
        };
        hand_back(way, &lends, &mut lent, &outcome, &mut Vec::new());
      })
    };
    let task = {
      let (flusher, late, lends, record) = (
        Arc::clone(&flusher),
        Arc::clone(&late),
        Arc::clone(&lends),
        Arc::clone(&record),
      );
      thread::spawn(move || {
        let (mut lists, mut caught) = (RoundLists::new(), Vec::new());
        let inner = poll_fn(|_| {
          match round::<Late, (), _>(
            &flusher,
            generation,
            &late,
            &lends,
            &record,
            &mut lists,
            &mut caught,
          ) {
            Round::Flushed => Poll::Ready(true),
            Round::Ended => Poll::Ready(false),
            Round::Rest => Poll::Pending,
          }
        });
        park_on(attended(flusher.shared(), generation, inner))
      })
    };
    let driver = {
      let (late, lends, seen) = (Arc::clone(&late), Arc::clone(&lends), Arc::clone(&seen));
      thread::spawn(move || {
        assert_eq!(
          task.join().unwrap().ok(),
          Some(true),
          "the last flush is done"
        );
        seen.finished.store(true, Ordering::SeqCst);
        drop(lends.close());
        drop(late.close());
      })
    };

    member.join().unwrap();
    driver.join().unwrap();
    assert_eq!(seen.settled.load(Ordering::SeqCst), 1, "X is settled once");
    assert_eq!(
      told.marks.load(Ordering::SeqCst) + seen.after_finish.load(Ordering::SeqCst),
      1,
      "X is settled before the finish, and its mark is never told"
    );
  });
}
