use core::{
  future::{pending, ready},
  pin::pin,
};
use std::sync::Arc;

use super::*;
use crate::{
  Fate, OutcomeKind, Parent,
  entry::Position,
  fixtures::{Below, Counter, DropsWith, Edge, Filing, Log, Ticket},
  member::Mark,
};

type Node = Below<u64>;

std::thread_local! {
  /// A law's hook, which a flusher's wrapper runs once, between its reading of the place and the
  /// entry of its poll.
  static BETWEEN_ATTEND_AND_ENTER: core::cell::RefCell<Option<Box<dyn FnOnce()>>> =
    const { core::cell::RefCell::new(None) };
}

/// Runs the law's hook, where one was set on this thread.
pub(super) fn between_attend_and_enter() {
  let hook = BETWEEN_ATTEND_AND_ENTER.with(|hook| hook.borrow_mut().take());
  if let Some(hook) = hook {
    hook();
  }
}

std::thread_local! {
  /// A law's hook, which a round runs once, just before it takes the flag.
  static BEFORE_THE_FLAG: core::cell::RefCell<Option<Box<dyn FnOnce()>>> =
    const { core::cell::RefCell::new(None) };
}

/// Runs the law's hook, where one was set on this thread.
pub(super) fn before_the_flag() {
  let hook = BEFORE_THE_FLAG.with(|hook| hook.borrow_mut().take());
  if let Some(hook) = hook {
    hook();
  }
}

/// A team's record, whose first token of input is let go at once.
fn record() -> std::sync::Arc<Record> {
  let (record, _input) = Record::new();
  record
}

/// A flusher of the first generation, its cell filled with a clone of `below`'s.
fn standing(below: &Node) -> (Flusher<Edge<u64>>, u64) {
  let flusher = Flusher::new();
  let generation = flusher
    .advance(&mut Vec::new())
    .expect("a first generation");
  assert!(flusher.cell().fill(below.edge()).is_ok());
  (flusher, generation)
}

/// One round of `flusher`'s, of `generation`, with no late lend: answers the round, and what it
/// caught.
fn one_round(
  flusher: &Flusher<Edge<u64>>,
  generation: u64,
  late: &LateMarks<u64>,
  record: &Record,
) -> (Round, Vec<CallbackKind>) {
  lent_round(flusher, generation, late, &LateLends::new(), record)
}

/// One round of `flusher`'s, of `generation`, over the team's late `lends`: answers the round, and
/// what it caught.
fn lent_round(
  flusher: &Flusher<Edge<u64>>,
  generation: u64,
  late: &LateMarks<u64>,
  lends: &LateLends<Ticket>,
  record: &Record,
) -> (Round, Vec<CallbackKind>) {
  let mut lists = RoundLists::new();
  let mut caught = Vec::new();
  let round = round::<Ticket, u64, _>(
    flusher,
    generation,
    late,
    lends,
    record,
    &mut lists,
    &mut caught,
  );
  assert!(lists.told.is_empty(), "a round keeps no mark");
  (round, caught.iter().map(|caught| caught.call).collect())
}

#[test]
fn a_round_clears_its_flag_before_it_flushes() {
  let log = Log::default();
  let below = Node::new(8, &log);
  let (flusher, generation) = standing(&below);
  let (late, record) = (LateMarks::new(), record());
  // The flush below calls the team's flusher waker: a raise that lands during the flush.
  let raising = flusher.waker().clone();
  below.hold_flushes();
  below.on_pending_flush(move || raising.wake_by_ref());

  assert_eq!(
    one_round(&flusher, generation, &late, &record),
    (Round::Rest, vec![])
  );
  assert_eq!(below.flushes().len(), 1);
  // That raise stands: the next round runs, and flushes again.
  assert!(flusher.words().is_raised());
  assert_eq!(
    one_round(&flusher, generation, &late, &record),
    (Round::Rest, vec![])
  );
  assert_eq!(below.flushes().len(), 2);
  // A round with its flag clear rests, and flushes nothing.
  assert_eq!(
    one_round(&flusher, generation, &late, &record),
    (Round::Rest, vec![])
  );
  assert_eq!(below.flushes().len(), 2);
}

#[test]
fn a_last_flush_is_done_whatever_it_returns() {
  let log = Log::default();
  let below = Node::new(8, &log);
  let (late, record) = (LateMarks::new(), record());

  // `Ready`.
  let (flusher, generation) = standing(&below);
  flusher.flush(true, &mut Vec::new());
  assert_eq!(
    one_round(&flusher, generation, &late, &record),
    (Round::Flushed, vec![])
  );

  // A panic: it is caught, and counted, and the last flush is done all the same.
  let (flusher, generation) = standing(&below);
  below.panic_next_flush();
  flusher.flush(true, &mut Vec::new());
  assert_eq!(
    one_round(&flusher, generation, &late, &record),
    (Round::Flushed, vec![CallbackKind::PollFlush])
  );
  assert_eq!(record.faults(), 1);

  // A cell that was never filled flushes nothing, and its last flush is done at once.
  let flusher = Flusher::<Edge<u64>>::new();
  let generation = flusher
    .advance(&mut Vec::new())
    .expect("a first generation");
  flusher.flush(true, &mut Vec::new());
  let flushes = below.flushes().len();
  assert_eq!(
    one_round(&flusher, generation, &late, &record),
    (Round::Flushed, vec![])
  );
  assert_eq!(below.flushes().len(), flushes);

  // `Pending`: the flusher rests, and its last flush is the next round's.
  let (flusher, generation) = standing(&below);
  below.hold_flushes();
  flusher.flush(true, &mut Vec::new());
  assert_eq!(
    one_round(&flusher, generation, &late, &record),
    (Round::Rest, vec![])
  );
}

#[test]
fn a_flusher_that_was_replaced_clears_nothing() {
  let log = Log::default();
  let below = Node::new(8, &log);
  let (flusher, first) = standing(&below);
  let (late, record) = (LateMarks::new(), record());
  let second = flusher
    .advance(&mut Vec::new())
    .expect("a second generation");
  assert_ne!(first, second);
  let run = flusher.words().standing_run();

  assert_eq!(
    one_round(&flusher, first, &late, &record),
    (Round::Ended, vec![])
  );
  // The flag that the advance raised is the second flusher's: it stands, and so does its run word.
  assert!(flusher.words().is_raised());
  assert_eq!(flusher.words().standing_run(), run);
  assert!(below.flushes().is_empty());
}

#[test]
fn a_round_takes_its_clone_before_it_drains() {
  let log = Log::default();
  let below = Node::new(8, &log);
  let (flusher, first) = standing(&below);
  let (late, record) = (LateMarks::new(), record());
  // The first flusher has the clone out; the second stands, and a mark is owed.
  let FlusherTaken::Held(clone) = flusher.cell().take(first) else {
    panic!("the clone rests in the cell");
  };
  let second = flusher
    .advance(&mut Vec::new())
    .expect("a second generation");
  assert!(late.push(owed(7)).is_ok());

  // The second's round finds the clone out with the first: it rests, and drains nothing.
  assert_eq!(
    one_round(&flusher, second, &late, &record),
    (Round::Rest, vec![])
  );
  let mut left = Vec::new();
  late.drain(&mut left);
  assert_eq!(left.len(), 1, "the owed mark is left where it was");
  assert!(below.marks().is_empty());

  // The first brings the clone back to a later generation, and calls the waker.
  assert!(matches!(
    flusher.cell().put(first, clone),
    FlusherPut::Replaced
  ));
}

#[test]
fn a_replaced_flusher_gives_back_the_raise_it_spent() {
  let log = Log::default();
  let below = Node::new(8, &log);
  let (flusher, first) = standing(&below);
  let flusher = Arc::new(flusher);
  let (late, record) = (LateMarks::new(), record());
  // The second flusher is started between the first round's swap and its take, and the raise of
  // that start is taken before the first round's take: this swap stands for that take.
  let advancing = Arc::clone(&flusher);
  flusher.before_take(move || {
    let _ = advancing.advance(&mut Vec::new());
    assert!(advancing.words().take_flag());
  });
  assert!(flusher.words().is_raised());

  assert_eq!(
    one_round(&flusher, first, &late, &record),
    (Round::Ended, vec![])
  );
  // The round gave back the raise that its own swap took: the flag stands raised.
  assert!(flusher.words().is_raised());
  assert!(below.flushes().is_empty());
}

#[test]
fn a_started_flusher_is_raised() {
  let flusher = Flusher::<Edge<u64>>::new();
  assert!(!flusher.words().is_raised());
  let first = flusher
    .advance(&mut Vec::new())
    .expect("a first generation");
  assert!(flusher.words().is_raised());
  assert!(flusher.words().standing_run().woken);
  // Each flusher started is raised once more, whatever its predecessor spent.
  assert!(flusher.words().take_flag());
  let second = flusher
    .advance(&mut Vec::new())
    .expect("a second generation");
  assert_eq!(second, first + 1);
  assert!(flusher.words().is_raised());
}

#[test]
fn a_replaced_flushers_poll_leaves_the_run_word_as_it_was() {
  let flusher = Flusher::<Edge<u64>>::new();
  let first = flusher
    .advance(&mut Vec::new())
    .expect("a first generation");
  let (runtime, waker) = Counter::waker();
  let cx = &mut Context::from_waker(&waker);

  // The first flusher's poll enters and leaves the run word, and puts its runtime's waker in the
  // place: a raise wakes it.
  let mut task = pin!(attended(flusher.shared(), first, pending::<()>()));
  assert!(task.as_mut().poll(cx).is_pending());
  let run = flusher.words().standing_run();
  assert_eq!((run.woken, run.in_poll, run.polls), (false, false, 1));
  flusher.flush(false, &mut Vec::new());
  assert_eq!(runtime.wakes(), 1);

  // The second is started. The first's next poll finds a later generation: it puts no waker, and
  // neither enters nor leaves the run word, whose woken mark the advance set.
  let _second = flusher
    .advance(&mut Vec::new())
    .expect("a second generation");
  let before = flusher.words().standing_run();
  assert!(before.woken);
  assert!(task.as_mut().poll(cx).is_pending());
  assert_eq!(flusher.words().standing_run(), before);
  flusher.flush(false, &mut Vec::new());
  assert_eq!(
    runtime.wakes(),
    1,
    "the replaced flusher's waker is not in the place"
  );

  // A future that answers at its first poll answers through the wrapper.
  let mut done = pin!(attended(flusher.shared(), first, ready(7_u8)));
  assert!(matches!(done.as_mut().poll(cx), Poll::Ready(Ok(7))));
}

#[test]
fn a_first_clone_that_panics_is_made_again_at_the_next_call() {
  let log = Log::default();
  let below = Node::new(8, &log);
  let (late, record) = (LateMarks::new(), record());
  let flusher = Flusher::<Edge<u64>>::new();
  let generation = flusher
    .advance(&mut Vec::new())
    .expect("a first generation");
  assert!(flusher.words().take_flag());
  let mut caught = Vec::new();

  // The clone panics: the cell stays never filled, the count moves, and the panic is kept.
  let made = first_clone(
    &flusher,
    &record,
    || -> Edge<u64> { panic!("a clone that panics") },
    &mut caught,
  );
  assert!(!made);
  assert_eq!(
    caught.iter().map(|caught| caught.call).collect::<Vec<_>>(),
    [CallbackKind::Clone]
  );
  assert_eq!(record.faults(), 1);
  assert!(flusher.cell().is_never_filled());

  // A mark is owed meanwhile: a round that finds the cell never filled drains nothing.
  assert!(late.push(owed(7)).is_ok());
  flusher.flush(false, &mut Vec::new());
  assert_eq!(
    one_round(&flusher, generation, &late, &record),
    (Round::Rest, vec![])
  );

  // The next call makes the clone, fills the cell and raises the flusher; its round tells the mark.
  let mut caught = Vec::new();
  assert!(first_clone(&flusher, &record, || below.edge(), &mut caught));
  assert!(caught.is_empty());
  assert!(flusher.words().is_raised());
  assert!(!first_clone(
    &flusher,
    &record,
    || below.edge(),
    &mut caught
  ));
  assert_eq!(
    one_round(&flusher, generation, &late, &record),
    (Round::Rest, vec![])
  );
  assert_eq!(
    below.marks(),
    [(
      Mark::Settled(Fate::GivenUp(OutcomeKind::Stopped)),
      Filing {
        origin: 7,
        lane: 0,
        ordinal: 7
      }
    )]
  );
  assert_eq!(below.flushes().len(), 1);
}

#[test]
fn a_last_flush_makes_the_clone_that_was_never_made() {
  let log = Log::default();
  let below = Node::new(8, &log);
  let (late, record) = (LateMarks::new(), record());
  let mut caught = Vec::new();

  // The cell holds no clone: the last flush makes one, and flushes through it.
  let flusher = Flusher::<Edge<u64>>::new();
  let generation = flusher
    .advance(&mut Vec::new())
    .expect("a first generation");
  last_flush(&flusher, &record, || below.edge(), &mut caught);
  assert!(!flusher.cell().is_never_filled());
  assert_eq!(
    one_round(&flusher, generation, &late, &record),
    (Round::Flushed, vec![])
  );
  assert_eq!(below.flushes().len(), 1);

  // A cell that holds a clone keeps it: no clone is made.
  let (flusher, generation) = standing(&below);
  let clones = below.clones();
  last_flush(
    &flusher,
    &record,
    || -> Edge<u64> { panic!("no clone is made") },
    &mut caught,
  );
  assert_eq!(below.clones(), clones);
  assert_eq!(
    one_round(&flusher, generation, &late, &record),
    (Round::Flushed, vec![])
  );

  // A clone that panics there too: the count moves, and the last flush is done with no clone.
  let flusher = Flusher::<Edge<u64>>::new();
  let generation = flusher
    .advance(&mut Vec::new())
    .expect("a first generation");
  last_flush(
    &flusher,
    &record,
    || -> Edge<u64> { panic!("a clone that panics") },
    &mut caught,
  );
  assert_eq!(
    caught.iter().map(|caught| caught.call).collect::<Vec<_>>(),
    [CallbackKind::Clone]
  );
  assert_eq!(record.faults(), 1);
  assert_eq!(
    one_round(&flusher, generation, &late, &record),
    (Round::Flushed, vec![])
  );
}

/// The `settled` mark of item `origin`, first received at `(0, origin)`, given up at a stop.
fn owed(origin: u64) -> Owed<u64> {
  Owed::settled(
    origin,
    Position::in_lane(0, origin),
    Fate::GivenUp(OutcomeKind::Stopped),
  )
}

#[test]
fn a_replacement_between_attend_and_enter_leaves_the_new_word_woken() {
  let flusher = Arc::new(Flusher::<Edge<u64>>::new());
  let first = flusher
    .advance(&mut Vec::new())
    .expect("a first generation");
  // The first flusher's poll reads that it stands; the driver then starts the second, whose word
  // the advance's raise wakes, before the first's poll enters.
  let advancing = Arc::clone(&flusher);
  BETWEEN_ATTEND_AND_ENTER.with(|hook| {
    *hook.borrow_mut() = Some(Box::new(move || {
      let _ = advancing.advance(&mut Vec::new());
    }));
  });
  let cx = &mut Context::from_waker(Waker::noop());
  let mut task = pin!(attended(flusher.shared(), first, pending::<()>()));
  assert!(task.as_mut().poll(cx).is_pending());

  // The first entered and left its own word: the second's still reads its wake, and no poll.
  let run = flusher.words().standing_run();
  assert_eq!((run.woken, run.in_poll, run.polls), (true, false, 0));
}

#[test]
fn a_replacement_inside_a_poll_leaves_the_new_polls_word_alone() {
  use std::sync::mpsc;

  let flusher = Arc::new(Flusher::<Edge<u64>>::new());
  let first = flusher
    .advance(&mut Vec::new())
    .expect("a first generation");
  let (entered, entered_rx) = mpsc::channel::<()>();
  let (release, released) = mpsc::channel::<()>();
  let advancing = Arc::clone(&flusher);
  let mut once = Some((entered, released, entered_rx));
  // The first flusher's poll: inside it, the driver starts the second, whose own poll then begins
  // on another thread, and waits there, inside its poll, while the first's poll ends.
  let inner = core::future::poll_fn(move |_| {
    let (entered, released, entered_rx) = once.take().expect("the first flusher is polled once");
    let second = advancing
      .advance(&mut Vec::new())
      .expect("a second generation");
    let words = advancing.shared();
    let thread = std::thread::spawn(move || {
      let waits = core::future::poll_fn(move |_| {
        entered.send(()).expect("the law waits for the second poll");
        released.recv().expect("the law releases the second poll");
        Poll::Ready(())
      });
      crate::park::park_on(attended(words, second, waits))
    });
    entered_rx.recv().expect("the second flusher's poll begins");
    Poll::Ready(thread)
  });
  let cx = &mut Context::from_waker(Waker::noop());
  let mut task = pin!(attended(flusher.shared(), first, inner));
  let Poll::Ready(Ok(thread)) = task.as_mut().poll(cx) else {
    panic!("the first flusher's poll answers");
  };

  // The first's poll left its own word: the second's still reads it inside its poll.
  assert!(
    flusher.words().standing_run().in_poll,
    "the second flusher is inside its poll"
  );
  release
    .send(())
    .expect("the second poll waits for its release");
  assert!(thread.join().expect("the second flusher's thread").is_ok());
  assert!(!flusher.words().standing_run().in_poll);
}

/// A runtime's waker whose wake panics.
struct PanicsAtWake;

impl std::task::Wake for PanicsAtWake {
  fn wake(self: Arc<Self>) {
    panic!("a runtime's wake that panics");
  }
}

/// A runtime's waker that counts its wakes, and whose last drop panics.
#[derive(Default)]
struct PanicsAtDrop(std::sync::atomic::AtomicUsize);

impl std::task::Wake for PanicsAtDrop {
  fn wake(self: Arc<Self>) {
    self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
  }
}

impl Drop for PanicsAtDrop {
  fn drop(&mut self) {
    if !std::thread::panicking() {
      panic!("a runtime's waker whose drop panics");
    }
  }
}

#[test]
fn a_runtime_wake_that_panics_is_kept_and_the_raise_stands() {
  let flusher = Flusher::<Edge<u64>>::new();
  let first = flusher
    .advance(&mut Vec::new())
    .expect("a first generation");
  assert!(flusher.words().take_flag());
  // The flusher's poll puts its runtime's waker in the place; that waker panics when woken.
  let runtime = Waker::from(Arc::new(PanicsAtWake));
  let mut task = pin!(attended(flusher.shared(), first, pending::<()>()));
  assert!(
    task
      .as_mut()
      .poll(&mut Context::from_waker(&runtime))
      .is_pending()
  );

  // The driver's flush raises the flusher: the wake's panic is kept, and nothing unwinds.
  let mut caught = Vec::new();
  flusher.flush(false, &mut caught);
  assert_eq!(caught.len(), 1);
  assert_eq!(caught[0].call, CallbackKind::Waker);
  assert!(flusher.words().is_raised());
  assert!(flusher.words().standing_run().woken);
}

#[test]
fn a_replaced_runtime_waker_whose_drop_panics_is_kept_and_the_advance_stands() {
  let flusher = Flusher::<Edge<u64>>::new();
  let first = flusher
    .advance(&mut Vec::new())
    .expect("a first generation");
  {
    // The place keeps the last clone of a runtime's waker whose drop panics.
    let runtime = Waker::from(Arc::new(PanicsAtDrop::default()));
    let mut task = pin!(attended(flusher.shared(), first, pending::<()>()));
    assert!(
      task
        .as_mut()
        .poll(&mut Context::from_waker(&runtime))
        .is_pending()
    );
  }

  // The driver starts the second flusher: the replaced waker is let go under a catch, and the new
  // generation stands, raised.
  let mut caught = Vec::new();
  let second = flusher.advance(&mut caught).expect("a second generation");
  assert_eq!(second, first + 1);
  assert_eq!(caught.len(), 1);
  assert_eq!(caught[0].call, CallbackKind::Waker);
  assert!(flusher.words().is_raised());
  assert!(flusher.words().standing_run().woken);
}

/// A future of the flusher's: it answers at its first poll, or never; and its drop panics, but
/// never in a drop that an unwind runs.
struct Shattering {
  answers: bool,
  drops: Arc<std::sync::atomic::AtomicUsize>,
}

impl core::future::Future for Shattering {
  type Output = ();

  fn poll(self: core::pin::Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
    if self.answers {
      Poll::Ready(())
    } else {
      Poll::Pending
    }
  }
}

impl Drop for Shattering {
  fn drop(&mut self) {
    self.drops.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    if !std::thread::panicking() {
      panic!("a future whose drop panics");
    }
  }
}

#[test]
fn a_flushers_wrapper_lets_its_future_go_under_a_catch() {
  let flusher = Flusher::<Edge<u64>>::new();
  let first = flusher
    .advance(&mut Vec::new())
    .expect("a first generation");
  let cx = &mut Context::from_waker(Waker::noop());
  for answers in [true, false] {
    let drops = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let inner = Shattering {
      answers,
      drops: Arc::clone(&drops),
    };
    let unwound = std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
      let mut task = pin!(attended(flusher.shared(), first, inner));
      let polled = task.as_mut().poll(cx);
      assert_eq!(polled.is_ready(), answers);
    }));
    assert!(
      unwound.is_ok(),
      "the wrapper answers, or is dropped, with no unwind"
    );
    assert_eq!(drops.load(std::sync::atomic::Ordering::SeqCst), 1);
  }
}

#[test]
fn a_flushers_poll_takes_its_places_lock_once() {
  let flusher = Flusher::<Edge<u64>>::new();
  let first = flusher
    .advance(&mut Vec::new())
    .expect("a first generation");
  let (_, runtime) = Counter::waker();
  let mut task = pin!(attended(flusher.shared(), first, pending::<()>()));
  let cx = &mut Context::from_waker(&runtime);
  for _ in 0..2 {
    let before = crate::sync::locks_taken();
    assert!(task.as_mut().poll(cx).is_pending());
    assert_eq!(crate::sync::locks_taken() - before, 1);
  }
}

#[test]
fn a_flushers_wrapper_dropped_before_its_first_poll_lets_its_future_go() {
  let flusher = Flusher::<Edge<u64>>::new();
  let first = flusher
    .advance(&mut Vec::new())
    .expect("a first generation");
  let drops = Arc::new(std::sync::atomic::AtomicUsize::new(0));
  let inner = Shattering {
    answers: false,
    drops: Arc::clone(&drops),
  };
  let unwound = std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
    drop(attended(flusher.shared(), first, inner));
  }));
  assert!(
    unwound.is_ok(),
    "a wrapper never polled lets its future go under a catch"
  );
  assert_eq!(drops.load(std::sync::atomic::Ordering::SeqCst), 1);
}

#[test]
fn a_flushers_last_runtime_waker_is_let_go_under_a_catch() {
  let flusher = Flusher::<Edge<u64>>::new();
  let first = flusher
    .advance(&mut Vec::new())
    .expect("a first generation");
  {
    // The flusher's poll leaves the last clone of its runtime's waker in the team's place.
    let runtime = Waker::from(Arc::new(PanicsAtDrop::default()));
    let mut task = pin!(attended(flusher.shared(), first, pending::<()>()));
    assert!(
      task
        .as_mut()
        .poll(&mut Context::from_waker(&runtime))
        .is_pending()
    );
  }
  // The team's words go, with the runtime's waker in their place: nothing unwinds.
  let unwound = std::panic::catch_unwind(core::panic::AssertUnwindSafe(move || drop(flusher)));
  assert!(
    unwound.is_ok(),
    "the last runtime waker is let go under a catch"
  );
}

#[test]
fn a_flushers_end_fact_whose_wake_panics_is_sent_once() {
  let (facts, mut heard) = futures_channel::mpsc::unbounded();
  let mut guard = FlusherGuard::new(facts, 4);
  guard.flushed();
  crate::driver::tests::panic_after_the_next_end_fact();
  let dropped = std::panic::catch_unwind(core::panic::AssertUnwindSafe(move || drop(guard)));
  assert!(dropped.is_ok(), "a guard's drop never unwinds");
  let mut sent = Vec::new();
  while let Ok(fact) = heard.try_recv() {
    sent.push(fact);
  }
  assert_eq!(sent, [Fact::Flushed(4)]);
}

#[test]
fn a_last_flush_is_not_done_while_a_raise_waits_for_a_round() {
  let log = Log::default();
  let below = Node::new(8, &log);
  let (flusher, generation) = standing(&below);
  let (late, record) = (Arc::new(LateMarks::new()), record());
  flusher.flush(true, &mut Vec::new());
  // A mark is owed after the last round's drain, and its raise lands before that round ends: as a
  // member's late settle lands inside the flush below.
  let pushing = Arc::clone(&late);
  let raising = flusher.waker().clone();
  below.on_flush(move || {
    assert!(pushing.push(owed(7)).is_ok());
    raising.wake_by_ref();
  });

  // The round rests with its flag raised, its flush answered `Ready`: the last flush is not done.
  assert_eq!(
    one_round(&flusher, generation, &late, &record),
    (Round::Rest, vec![])
  );
  assert!(flusher.words().is_raised());
  assert!(below.marks().is_empty());
  // The next round tells that mark, and its flush is the last.
  assert_eq!(
    one_round(&flusher, generation, &late, &record),
    (Round::Flushed, vec![])
  );
  assert_eq!(
    below.marks(),
    [(
      Mark::Settled(Fate::GivenUp(OutcomeKind::Stopped)),
      Filing {
        origin: 7,
        lane: 0,
        ordinal: 7
      }
    )]
  );
}

/// How far the first flusher's round, on a thread of its own, has come.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Way {
  /// It waits, just before it takes the flag.
  BeforeTheFlag,
  /// It came to its take, past a flag that it took, and waits there.
  AtItsTake,
  /// It answered.
  Answered(Round),
}

#[test]
fn a_replaced_flusher_takes_no_raise_of_its_successors() {
  use std::sync::{Mutex, mpsc};

  const LIMIT: core::time::Duration = core::time::Duration::from_secs(10);
  let log = Log::default();
  let below = Node::new(8, &log);
  let (flusher, first) = standing(&below);
  let flusher = Arc::new(flusher);
  let (late, record) = (Arc::new(LateMarks::new()), record());
  let (way, heard) = mpsc::channel::<Way>();
  let heard = Arc::new(Mutex::new(heard));
  let (go, gone) = mpsc::channel::<()>();

  // The first flusher's round runs on a thread of its own, and waits just before it takes the
  // flag, until the law lets it go on.
  let first_round = {
    let (flusher, late, record, way) = (
      Arc::clone(&flusher),
      Arc::clone(&late),
      Arc::clone(&record),
      way.clone(),
    );
    std::thread::spawn(move || {
      let waits = way.clone();
      BEFORE_THE_FLAG.with(|hook| {
        *hook.borrow_mut() = Some(Box::new(move || {
          let _ = waits.send(Way::BeforeTheFlag);
          let _ = gone.recv_timeout(LIMIT);
        }));
      });
      let answered = one_round(&flusher, first, &late, &record);
      let _ = way.send(Way::Answered(answered.0));
      answered
    })
  };
  assert_eq!(
    heard
      .lock()
      .unwrap_or_else(PoisonError::into_inner)
      .recv_timeout(LIMIT),
    Ok(Way::BeforeTheFlag)
  );

  // The second flusher stands, and its last flush is asked.
  let second = flusher
    .advance(&mut Vec::new())
    .expect("a second generation");
  flusher.flush(true, &mut Vec::new());
  // Inside the second's flush, a mark is owed and the flusher is raised once more, as a member's
  // late settle lands there. Then the first goes on from before its flag, and the flush returns
  // once the first has answered, or has come to its take, where it waits.
  let (release, released) = mpsc::channel::<()>();
  let inside = Arc::new(Mutex::new(None));
  {
    let (pushing, flusher, heard, inside) = (
      Arc::clone(&late),
      Arc::clone(&flusher),
      Arc::clone(&heard),
      Arc::clone(&inside),
    );
    below.on_flush(move || {
      assert!(pushing.push(owed(7)).is_ok());
      flusher.waker().wake_by_ref();
      flusher.before_take(move || {
        let _ = way.send(Way::AtItsTake);
        let _ = released.recv_timeout(LIMIT);
      });
      let _ = go.send(());
      let first_came = heard
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .recv_timeout(LIMIT)
        .ok();
      *inside.lock().unwrap_or_else(PoisonError::into_inner) = first_came;
    });
  }

  // The second's last round drains, and flushes: the raise inside its flush stands at its end, and
  // the round rests.
  assert_eq!(
    one_round(&flusher, second, &late, &record),
    (Round::Rest, vec![])
  );
  assert_eq!(
    *inside.lock().unwrap_or_else(PoisonError::into_inner),
    Some(Way::Answered(Round::Ended)),
    "the first flusher ends inside the second's flush, and takes no flag"
  );
  assert!(flusher.words().is_raised());
  assert!(below.marks().is_empty());
  // The take that the first never came to is no law's any more.
  flusher.before_take(|| {});
  drop(release);
  assert_eq!(
    first_round.join().expect("the first flusher's round"),
    (Round::Ended, vec![])
  );

  // The second's next round follows that raise: it tells the mark, and its flush is the last.
  assert_eq!(
    one_round(&flusher, second, &late, &record),
    (Round::Flushed, vec![])
  );
  assert_eq!(
    below.marks(),
    [(
      Mark::Settled(Fate::GivenUp(OutcomeKind::Stopped)),
      Filing {
        origin: 7,
        lane: 0,
        ordinal: 7
      }
    )]
  );
}

/// The claim of item `id`, first received at `ordinal` of the batch lane, guarded, with its stub.
fn received(
  id: u64,
  ordinal: u64,
  log: &Log,
) -> (crate::claim::Guarded<Ticket>, Arc<crate::fixtures::Stub>) {
  let (ticket, stub) = Ticket::new(id, log);
  let mut guard = crate::claim::Guarded::new(ticket);
  guard.receive(crate::Priority::Batch, ordinal);
  (guard, stub)
}

#[test]
fn a_round_settles_each_late_lend_and_tells_its_mark() {
  use fairlane::Lane;

  let log = Log::default();
  let below = Node::new(8, &log);
  let (late, lends, record) = (LateMarks::new(), LateLends::new(), record());
  let stopped = crate::Unanswered::Stopped(crate::Stopping::Aborting);
  let (first, first_stub) = received(1, 0, &log);
  let (second, second_stub) = received(2, 1, &log);
  let mut lent = vec![first, second];
  assert!(lends.hand(&mut lent, &stopped));
  assert!(lent.is_empty());
  assert_eq!(lends.waiting(), 2);

  // A round with no clone to tell a mark on settles nothing: what was handed stays.
  let unfilled = Flusher::<Edge<u64>>::new();
  let generation = unfilled
    .advance(&mut Vec::new())
    .expect("a first generation");
  assert_eq!(
    lent_round(&unfilled, generation, &late, &lends, &record),
    (Round::Rest, vec![])
  );
  assert_eq!(lends.waiting(), 2);
  assert_eq!(first_stub.outcome(), None);

  // A round with its clone settles each with its outcome, and then tells its mark.
  let (flusher, generation) = standing(&below);
  assert_eq!(
    lent_round(&flusher, generation, &late, &lends, &record),
    (Round::Rest, vec![])
  );
  let aborted = Some(Err(crate::Unanswered::Stopped(crate::Stopping::Aborting)));
  assert_eq!(first_stub.outcome(), aborted);
  assert_eq!(second_stub.outcome(), aborted);
  assert_eq!(lends.waiting(), 0);
  let lane = crate::Priority::Batch.index();
  let mark = Mark::Settled(Fate::GivenUp(OutcomeKind::Stopped));
  assert_eq!(
    below.marks(),
    [
      (
        mark,
        Filing {
          origin: 1,
          lane,
          ordinal: 0
        }
      ),
      (
        mark,
        Filing {
          origin: 2,
          lane,
          ordinal: 1
        }
      )
    ]
  );

  // At the finish the list closes: what waits in it is settled by whoever lets it go, with no
  // mark; and a later hand is refused.
  let (third, third_stub) = received(3, 2, &log);
  assert!(lends.hand(&mut vec![third], &stopped));
  let left = lends.close();
  assert_eq!(left.len(), 1);
  assert_eq!(third_stub.outcome(), None);
  drop(left);
  assert_eq!(third_stub.outcome(), aborted);
  assert_eq!(below.marks().len(), 2);
  let (fourth, _) = received(4, 3, &log);
  let mut refused = vec![fourth];
  assert!(!lends.hand(&mut refused, &stopped));
  assert_eq!(refused.len(), 1);
}

#[test]
fn a_last_flush_whose_flusher_ends_is_asked_of_the_next_one() {
  use core::{num::NonZeroUsize, time::Duration};

  use crate::{
    Defect, Event, Generation, Limit, Member, MemberIndex, Stopping, TeamOptions, Width,
    supervisor::{Action, FLUSHER_ENDED, Input, MemberKind, Supervisor, Timer},
  };

  let at = |seconds: u64| fairlane::Moment::from_nanos(seconds * 1_000_000_000);
  let member = Member::new(MemberIndex::new(0), Generation::new(0));
  let log = Log::default();
  let below = Node::new(8, &log);
  let (flusher, first) = standing(&below);
  let (late, record) = (LateMarks::new(), record());

  // A graceful stop: the member exits, and the last flush is asked, with a mark owed.
  let team = TeamOptions::new(
    crate::fixtures::LABEL,
    Width::Fixed(NonZeroUsize::MIN),
    Limit::After(Duration::from_secs(60)),
    Limit::Unlimited,
  );
  let (mut watch, _) = Supervisor::launch(&team, NonZeroUsize::MIN, MemberKind::Task, at(0));
  watch.handle(at(1), Input::Fact(Fact::Built(member)));
  watch.handle(
    at(2),
    Input::Stop {
      stopping: Stopping::Graceful,
      limit: None,
      grace: None,
    },
  );
  let exited = Input::Fact(Fact::Exited {
    member,
    stopping: Stopping::Graceful,
  });
  assert!(
    watch
      .handle(at(3), exited)
      .contains(&Action::Flush { last: true })
  );
  assert!(late.push(owed(7)).is_ok());
  flusher.flush(true, &mut Vec::new());

  // The first flusher's task: the clone of its runtime's waker panics at its first poll, so the
  // wrapper ends before any round, and its guard, told nothing, sends `FlusherEnded`.
  let (facts, mut heard) = futures_channel::mpsc::unbounded();
  let guard = FlusherGuard::new(facts, first);
  let (_, runtime) = Counter::waker();
  crate::cell::tests::panic_at_the_next_clone();
  let task = pin!(attended(
    flusher.shared(),
    first,
    poll_fn(|_| Poll::<Round>::Pending)
  ));
  assert!(matches!(
    task.poll(&mut Context::from_waker(&runtime)),
    Poll::Ready(Err(_))
  ));
  drop(guard);
  let Ok(ended) = heard.try_recv() else {
    panic!("the guard sends its end fact");
  };
  assert_eq!(ended, Fact::FlusherEnded(first));
  assert!(below.marks().is_empty());

  // That end is no `Flushed`: the next flusher is started, and asked for the last flush.
  assert_eq!(
    watch.handle(at(4), Input::Fact(ended)),
    [
      Action::SpawnFlusher,
      Action::Flush { last: true },
      Action::Tell(Event::Defect(Defect::new(FLUSHER_ENDED))),
    ]
  );
  let second = flusher
    .advance(&mut Vec::new())
    .expect("a second generation");
  flusher.flush(true, &mut Vec::new());
  // Its round tells the mark, and its flush is the last: that finishes the stop.
  assert_eq!(
    one_round(&flusher, second, &late, &record),
    (Round::Flushed, vec![])
  );
  assert_eq!(
    below.marks(),
    [(
      Mark::Settled(Fate::GivenUp(OutcomeKind::Stopped)),
      Filing {
        origin: 7,
        lane: 0,
        ordinal: 7
      }
    )]
  );
  assert_eq!(
    watch.handle(at(5), Input::Fact(Fact::Flushed(second))),
    [
      Action::Disarm(Timer::Sample),
      Action::Finish { detached: 0 }
    ]
  );
}

/// What the law of spent origins reads: how many `settled` marks the node below was told, and, at
/// each origin's drop, its item and how many marks were told by then.
#[derive(Default)]
struct Spent {
  told: std::sync::atomic::AtomicUsize,
  flushes: std::sync::atomic::AtomicUsize,
  dropped: std::sync::Mutex<Vec<(u64, usize)>>,
  /// The item whose `settled` mark runs a hook, as the team's finish does where it lands there.
  closing: std::sync::Mutex<Option<Closing>>,
}

/// An item, and the hook that its `settled` mark runs.
type Closing = (u64, Box<dyn FnOnce() + Send>);

/// What an item is filed under, in the law of spent origins. Its drop records where a gate would
/// hold it: a drop that blocked there would hold whatever came after it.
#[derive(Clone)]
struct Gate {
  id: u64,
  spent: Arc<Spent>,
}

impl Drop for Gate {
  fn drop(&mut self) {
    let told = self.spent.told.load(std::sync::atomic::Ordering::SeqCst);
    self
      .spent
      .dropped
      .lock()
      .unwrap_or_else(PoisonError::into_inner)
      .push((self.id, told));
  }
}

/// The claim of an item whose origin is a [`Gate`].
struct Gated {
  id: u64,
  spent: Arc<Spent>,
}

impl Claim for Gated {
  type Answer = ();
  type Fault = ();
  type Origin = Gate;

  fn origin(&self) -> Gate {
    Gate {
      id: self.id,
      spent: Arc::clone(&self.spent),
    }
  }

  fn settle(self, _: crate::Outcome<(), ()>) {}
}

/// The node below of the law of spent origins: it counts each `settled` mark.
#[derive(Clone)]
struct Counting(Arc<Spent>);

impl Downstream<Gate, ()> for Counting {
  fn poll_ready(
    &mut self,
    _: &mut Context<'_>,
    _: Parent<'_, Gate>,
  ) -> Poll<Result<(), crate::DownstreamClosed<()>>> {
    Poll::Ready(Ok(()))
  }

  fn send(&mut self, _: Parent<'_, Gate>, (): ()) -> Result<(), crate::DownstreamClosed<()>> {
    Ok(())
  }

  fn settled(&mut self, parent: Parent<'_, Gate>, _: Fate) {
    self
      .0
      .told
      .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let closing = {
      let mut closing = self
        .0
        .closing
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
      match closing.take() {
        Some((id, close)) if id == parent.origin().id => Some(close),
        kept => {
          *closing = kept;
          None
        }
      }
    };
    if let Some(close) = closing {
      close();
    }
  }

  fn poll_flush(&mut self, _: &mut Context<'_>) -> Poll<()> {
    self
      .0
      .flushes
      .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    Poll::Ready(())
  }
}

#[test]
fn a_round_lets_no_origin_go_before_its_clone_is_back() {
  let spent = Arc::new(Spent::default());
  let flusher = Flusher::new();
  let generation = flusher
    .advance(&mut Vec::new())
    .expect("a first generation");
  assert!(flusher.cell().fill(Counting(Arc::clone(&spent))).is_ok());
  let (late, lends, record) = (LateMarks::new(), LateLends::new(), record());
  // Two late claims wait for a round.
  let mut claims: Vec<_> = [1, 2]
    .map(|id| {
      crate::claim::Guarded::new(Gated {
        id,
        spent: Arc::clone(&spent),
      })
    })
    .into();
  let stopped = crate::Unanswered::Stopped(crate::Stopping::Aborting);
  assert!(lends.hand(&mut claims, &stopped));

  let (mut lists, mut caught) = (RoundLists::new(), Vec::new());
  assert_eq!(
    round::<Gated, (), _>(
      &flusher,
      generation,
      &late,
      &lends,
      &record,
      &mut lists,
      &mut caught
    ),
    Round::Rest
  );
  // Both marks are told, and the clone is back; and no origin was let go inside the round.
  assert_eq!(spent.told.load(std::sync::atomic::Ordering::SeqCst), 2);
  assert!(matches!(
    lock(&flusher.cell.state).clone,
    Holding::Resting(_)
  ));
  assert!(
    spent
      .dropped
      .lock()
      .unwrap_or_else(PoisonError::into_inner)
      .is_empty(),
    "an origin was let go inside the round"
  );
  // The task hands both to its guard, which lets them go after the round.
  lists.spent().drain(..).for_each(drop);
  assert_eq!(
    *spent.dropped.lock().unwrap_or_else(PoisonError::into_inner),
    [(1, 2), (2, 2)]
  );
  assert!(caught.is_empty());
}

#[test]
fn equal_late_batches_grow_no_list_after_two_rounds() {
  let log = Log::default();
  let below = Node::new(8, &log);
  let (flusher, generation) = standing(&below);
  let (late, lends, record) = (LateMarks::new(), LateLends::<Ticket>::new(), record());
  let stopped = crate::Unanswered::Stopped(crate::Stopping::Aborting);
  let (mut lists, mut caught) = (RoundLists::new(), Vec::new());
  let mut stubs = Vec::new();
  // Each list's room, with the two that a round swaps read as one pair; and the room that the
  // team's two queues keep for the next batch.
  let mut rooms = Vec::new();
  for batch in 0..6_u64 {
    // Four marks are owed, and four claims are lent late: an equal batch each time.
    for n in 0..4 {
      assert!(late.push(owed(batch * 8 + n)).is_ok());
    }
    let mut claims: Vec<_> = (4..8)
      .map(|n| {
        let (ticket, stub) = Ticket::new(batch * 8 + n, &log);
        stubs.push(stub);
        crate::claim::Guarded::new(ticket)
      })
      .collect();
    assert!(lends.hand(&mut claims, &stopped));
    flusher.flush(false, &mut caught);
    assert_eq!(
      round::<Ticket, u64, _>(
        &flusher,
        generation,
        &late,
        &lends,
        &record,
        &mut lists,
        &mut caught
      ),
      Round::Rest
    );
    // The task hands the origins to its guard, and empties its list in place.
    lists.spent().clear();
    let pair = |a: usize, b: usize| (a.min(b), a.max(b));
    rooms.push((
      pair(late.room(), lists.told.capacity()),
      lends.room(),
      lists.spent.capacity(),
      (late.room(), lends.room()),
    ));
  }
  assert_eq!(below.marks().len(), 48);
  assert!(caught.is_empty());
  // From the second round on, no list grows, and the team's two lists keep room for the next
  // batch: no equal batch after it allocates.
  assert!(rooms[1..].iter().all(|room| room == &rooms[1]), "{rooms:?}");
  let (late_room, lends_room) = rooms[1].3;
  assert!(late_room >= 4 && lends_room >= 4, "{rooms:?}");
}

/// The claim of an item whose `settle` closes the flusher's cell, where it holds one, as the team's
/// finish does where it lands inside that caller's code.
struct Finishing {
  id: u64,
  spent: Arc<Spent>,
  flusher: Option<Arc<Flusher<Counting>>>,
}

impl Claim for Finishing {
  type Answer = ();
  type Fault = ();
  type Origin = Gate;

  fn origin(&self) -> Gate {
    Gate {
      id: self.id,
      spent: Arc::clone(&self.spent),
    }
  }

  fn settle(self, _: crate::Outcome<(), ()>) {
    if let Some(flusher) = &self.flusher {
      drop(flusher.cell().close());
    }
  }
}

#[test]
fn a_finish_inside_a_late_lends_settle_ends_the_round_before_its_marks() {
  let spent = Arc::new(Spent::default());
  let flusher = Arc::new(Flusher::new());
  let generation = flusher
    .advance(&mut Vec::new())
    .expect("a first generation");
  assert!(flusher.cell().fill(Counting(Arc::clone(&spent))).is_ok());
  let (late, lends, record) = (LateMarks::new(), LateLends::new(), record());
  let mut claims = vec![crate::claim::Guarded::new(Finishing {
    id: 1,
    spent: Arc::clone(&spent),
    flusher: Some(Arc::clone(&flusher)),
  })];
  let stopped = crate::Unanswered::Stopped(crate::Stopping::Aborting);
  assert!(lends.hand(&mut claims, &stopped));

  let (mut lists, mut caught) = (RoundLists::new(), Vec::new());
  assert_eq!(
    round::<Finishing, (), _>(
      &flusher,
      generation,
      &late,
      &lends,
      &record,
      &mut lists,
      &mut caught
    ),
    Round::Ended
  );
  // The round called the downstream no more: no mark, and no flush. Its clone came back to the
  // closed cell, and was let go; the origin waits for the task's guard.
  assert_eq!(spent.told.load(std::sync::atomic::Ordering::SeqCst), 0);
  assert_eq!(spent.flushes.load(std::sync::atomic::Ordering::SeqCst), 0);
  assert_eq!(lists.spent().len(), 1);
  assert!(caught.is_empty());
}

#[test]
fn a_finish_inside_the_second_settle_leaves_every_mark_before_it_told() {
  let spent = Arc::new(Spent::default());
  let flusher = Arc::new(Flusher::new());
  let generation = flusher
    .advance(&mut Vec::new())
    .expect("a first generation");
  assert!(flusher.cell().fill(Counting(Arc::clone(&spent))).is_ok());
  let (late, lends, record) = (LateMarks::new(), LateLends::new(), record());
  // A's mark was owed before the round; B and C wait as late lends, and C's settle closes the
  // flusher's cell, as the team's finish does where it lands there.
  let owed = Owed::settled(
    Gate {
      id: 1,
      spent: Arc::clone(&spent),
    },
    Position::in_lane(0, 1),
    Fate::Whole,
  );
  assert!(late.push(owed).is_ok());
  let mut claims = vec![
    crate::claim::Guarded::new(Finishing {
      id: 2,
      spent: Arc::clone(&spent),
      flusher: None,
    }),
    crate::claim::Guarded::new(Finishing {
      id: 3,
      spent: Arc::clone(&spent),
      flusher: Some(Arc::clone(&flusher)),
    }),
  ];
  let stopped = crate::Unanswered::Stopped(crate::Stopping::Aborting);
  assert!(lends.hand(&mut claims, &stopped));

  let (mut lists, mut caught) = (RoundLists::new(), Vec::new());
  assert_eq!(
    round::<Finishing, (), _>(
      &flusher,
      generation,
      &late,
      &lends,
      &record,
      &mut lists,
      &mut caught
    ),
    Round::Ended
  );
  // A's mark, and B's, were told before C's settle; C's is the aborting stop's, and is not told.
  // The round polled no flush after the finish, and every origin waits for the task's guard.
  assert_eq!(spent.told.load(std::sync::atomic::Ordering::SeqCst), 2);
  assert_eq!(spent.flushes.load(std::sync::atomic::Ordering::SeqCst), 0);
  assert_eq!(lists.spent().len(), 3);
  assert!(caught.is_empty());
}

/// A flusher whose cell holds its first clone, a counting node below, and the hook that closes
/// that cell inside the `settled` mark of item `id`, as the team's finish does where it lands
/// there; that mark then panics, where `panics` says so.
fn closing_at(id: u64, panics: bool) -> (Arc<Spent>, Arc<Flusher<Counting>>, u64) {
  let spent = Arc::new(Spent::default());
  let flusher = Arc::new(Flusher::new());
  let generation = flusher
    .advance(&mut Vec::new())
    .expect("a first generation");
  assert!(flusher.cell().fill(Counting(Arc::clone(&spent))).is_ok());
  let finishing = Arc::downgrade(&flusher);
  let close: Box<dyn FnOnce() + Send> = Box::new(move || {
    if let Some(flusher) = finishing.upgrade() {
      drop(flusher.cell().close());
    }
    if panics {
      panic!("a mark that panics once the finish closed the cell");
    }
  });
  *spent.closing.lock().unwrap_or_else(PoisonError::into_inner) = Some((id, close));
  (spent, flusher, generation)
}

#[test]
fn a_finish_inside_the_last_drained_marks_settled_polls_no_flush() {
  let (spent, flusher, generation) = closing_at(2, false);
  let (late, lends, record) = (LateMarks::new(), LateLends::<Finishing>::new(), record());
  for id in [1, 2] {
    let owed = Owed::settled(
      Gate {
        id,
        spent: Arc::clone(&spent),
      },
      Position::in_lane(0, id),
      Fate::Whole,
    );
    assert!(late.push(owed).is_ok());
  }
  let (mut lists, mut caught) = (RoundLists::new(), Vec::new());
  assert_eq!(
    round::<Finishing, (), _>(
      &flusher,
      generation,
      &late,
      &lends,
      &record,
      &mut lists,
      &mut caught
    ),
    Round::Ended
  );
  // Both drained marks were told; the finish closed the cell inside the last one, and the round
  // polled no flush after it.
  assert_eq!(spent.told.load(std::sync::atomic::Ordering::SeqCst), 2);
  assert_eq!(spent.flushes.load(std::sync::atomic::Ordering::SeqCst), 0);
  assert_eq!(lists.spent().len(), 2);
  assert!(caught.is_empty());
}

#[test]
fn a_finish_inside_the_last_lends_mark_polls_no_flush() {
  let (spent, flusher, generation) = closing_at(3, false);
  let (late, lends, record) = (LateMarks::new(), LateLends::new(), record());
  let mut claims = vec![crate::claim::Guarded::new(Finishing {
    id: 3,
    spent: Arc::clone(&spent),
    flusher: None,
  })];
  let stopped = crate::Unanswered::Stopped(crate::Stopping::Aborting);
  assert!(lends.hand(&mut claims, &stopped));
  let (mut lists, mut caught) = (RoundLists::new(), Vec::new());
  assert_eq!(
    round::<Finishing, (), _>(
      &flusher,
      generation,
      &late,
      &lends,
      &record,
      &mut lists,
      &mut caught
    ),
    Round::Ended
  );
  // The lend's mark was told; the finish closed the cell inside it, and the round polled no flush
  // after it.
  assert_eq!(spent.told.load(std::sync::atomic::Ordering::SeqCst), 1);
  assert_eq!(spent.flushes.load(std::sync::atomic::Ordering::SeqCst), 0);
  assert_eq!(lists.spent().len(), 1);
  assert!(caught.is_empty());
}

#[test]
fn a_finish_inside_the_first_drained_marks_settled_tells_the_second_nothing() {
  for panics in [false, true] {
    let (spent, flusher, generation) = closing_at(1, panics);
    let (late, lends, record) = (LateMarks::new(), LateLends::<Finishing>::new(), record());
    for id in [1, 2] {
      let owed = Owed::settled(
        Gate {
          id,
          spent: Arc::clone(&spent),
        },
        Position::in_lane(0, id),
        Fate::Whole,
      );
      assert!(late.push(owed).is_ok());
    }
    let (mut lists, mut caught) = (RoundLists::new(), Vec::new());
    assert_eq!(
      round::<Finishing, (), _>(
        &flusher,
        generation,
        &late,
        &lends,
        &record,
        &mut lists,
        &mut caught
      ),
      Round::Ended
    );
    // The finish closed the cell inside the first mark, which returned, or panicked: the round
    // told the second nothing, and polled no flush. Both origins wait for the task's guard.
    assert_eq!(
      spent.told.load(std::sync::atomic::Ordering::SeqCst),
      1,
      "{panics}"
    );
    assert_eq!(
      spent.flushes.load(std::sync::atomic::Ordering::SeqCst),
      0,
      "{panics}"
    );
    assert_eq!(lists.spent().len(), 2, "{panics}");
    let calls: Vec<CallbackKind> = caught.iter().map(|caught| caught.call).collect();
    if panics {
      assert_eq!(calls, [CallbackKind::Mark]);
      assert_eq!(record.faults(), 1);
    } else {
      assert!(calls.is_empty());
      assert_eq!(record.faults(), 0);
    }
  }
}

#[test]
fn a_started_flusher_is_raised_before_its_predecessors_waker_goes() {
  let flusher = Flusher::<Edge<u64>>::new();
  let first = flusher
    .advance(&mut Vec::new())
    .expect("a first generation");
  assert!(flusher.words().take_flag());
  // Whether the flag was raised when the first flusher's runtime waker went.
  let seen = Arc::new(AtomicBool::new(false));
  {
    // The first flusher's poll leaves its runtime's waker in the place, and the runtime lets its
    // own copy go: the place keeps the last.
    let (words, seen) = (flusher.shared(), Arc::clone(&seen));
    let waker = DropsWith::waker(move || seen.store(words.is_raised(), Ordering::SeqCst));
    let mut task = pin!(attended(flusher.shared(), first, pending::<()>()));
    assert!(
      task
        .as_mut()
        .poll(&mut Context::from_waker(&waker))
        .is_pending()
    );
  }
  // The second is started: its raise comes before the first's runtime waker goes.
  let _second = flusher
    .advance(&mut Vec::new())
    .expect("a second generation");
  assert!(
    seen.load(Ordering::SeqCst),
    "the flusher was raised before the waker's drop"
  );
}
