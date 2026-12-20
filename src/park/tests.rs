use core::{cell::RefCell, future::pending, time::Duration};
use std::{
  sync::{Arc, mpsc},
  thread,
};

use super::*;
use crate::{
  fixtures::Counter,
  heartbeat::{Reading, Run},
  ledger::Stage,
};

/// How long a law waits for a park that must return, or for a thread that must stand in its
/// waker's place.
const LIMIT: Duration = Duration::from_secs(10);

/// Starts a thread that parks through `member` once, and answers the receiver that hears when its
/// park has returned, and the thread's id.
fn parks_once(member: &Arc<MemberWaker>) -> (mpsc::Receiver<()>, thread::ThreadId) {
  let member = Arc::clone(member);
  let (returned, heard) = mpsc::channel();
  let parking = thread::spawn(move || {
    park(&member);
    let _ = returned.send(());
  });
  (heard, parking.thread().id())
}

/// The id of the thread whose handle stands in `member`'s place, where one does.
fn standing(member: &MemberWaker) -> Option<thread::ThreadId> {
  match &member.target {
    Target::Thread(place) => lock(place).as_ref().map(Thread::id),
    Target::Task(_) => None,
    #[cfg(all(feature = "test-util", not(loom)))]
    Target::Stepped { .. } => None,
  }
}

/// Waits, up to `LIMIT`, until the thread `id` stands in `member`'s place, and answers whether it
/// came to stand there. A park puts its thread there before it reads the woken mark: so a wake
/// made once it stands there unparks that thread, or is read by it, whichever comes first.
fn until_standing(member: &MemberWaker, id: thread::ThreadId) -> bool {
  let start = std::time::Instant::now();
  while start.elapsed() < LIMIT {
    if standing(member) == Some(id) {
      return true;
    }
    thread::yield_now();
  }
  false
}

#[test]
#[cfg_attr(miri, ignore)]
fn a_wake_before_the_thread_attends_is_kept() {
  let member = MemberWaker::thread();
  // No thread is in place yet: the wake sets the mark alone.
  Waker::from(Arc::clone(&member)).wake();
  let (returned, _) = parks_once(&member);
  assert_eq!(
    returned.recv_timeout(LIMIT),
    Ok(()),
    "a thread that parks after the wake returns at once"
  );
  assert_eq!(
    member.run().read(),
    Run {
      woken: false,
      in_poll: true,
      polls: 1
    }
  );
}

#[test]
fn a_task_is_woken_by_the_waker_of_its_last_poll() {
  let member = MemberWaker::task();
  let mut task = pin!(attended(Arc::clone(&member), pending::<()>()));
  let (first, first_waker) = Counter::waker();
  let (second, second_waker) = Counter::waker();
  assert!(
    task
      .as_mut()
      .poll(&mut Context::from_waker(&first_waker))
      .is_pending()
  );
  assert!(
    task
      .as_mut()
      .poll(&mut Context::from_waker(&second_waker))
      .is_pending()
  );
  Waker::from(Arc::clone(&member)).wake_by_ref();
  assert_eq!(first.wakes(), 0);
  assert_eq!(second.wakes(), 1);
  assert_eq!(
    member.run().read(),
    Run {
      woken: true,
      in_poll: false,
      polls: 2
    }
  );
  // The wake took the runtime's waker out: a second finds none, and sets the mark alone.
  Waker::from(Arc::clone(&member)).wake_by_ref();
  assert_eq!(second.wakes(), 1);
}

#[test]
#[cfg_attr(miri, ignore)]
fn a_door_moved_to_another_thread_parks_that_thread() {
  let member = MemberWaker::thread();
  // A generation's words are born woken.
  member.run().wake();
  let waker = Waker::from(Arc::clone(&member));

  // The member's own thread: its first park returns at once, with its handle in place. It then
  // waits for the law's word before it parks again.
  let (go, told) = mpsc::channel::<()>();
  let (returned, heard) = mpsc::channel();
  let own = {
    let member = Arc::clone(&member);
    thread::spawn(move || {
      park(&member);
      let _ = returned.send(());
      if told.recv().is_ok() {
        park(&member);
        let _ = returned.send(());
      }
    })
  };
  let own_id = own.thread().id();
  assert_eq!(heard.recv_timeout(LIMIT), Ok(()));
  assert_eq!(standing(&member), Some(own_id));

  // The body moved its door to a second thread, which parks there through the same waker. The
  // wake comes once that thread stands in the waker's place.
  let (moved, moved_id) = parks_once(&member);
  assert!(
    until_standing(&member, moved_id),
    "the thread that parks puts its handle in the waker's place"
  );
  waker.wake_by_ref();
  assert_eq!(
    moved.recv_timeout(LIMIT),
    Ok(()),
    "the thread that parked last returns at the next wake"
  );

  // The member's own thread parks again, and returns at the wake after it.
  assert_eq!(go.send(()), Ok(()));
  assert!(until_standing(&member, own_id));
  waker.wake_by_ref();
  assert_eq!(heard.recv_timeout(LIMIT), Ok(()));
  assert!(own.join().is_ok());
}

#[test]
fn inside_a_call_a_poll_begins_as_the_bodys() {
  let heartbeat = Heartbeat::new();
  let beat = Beat::new();
  // The write that begins a call.
  assert_eq!(
    heartbeat.set(&beat, Activity::Working, Some(Stage::Work), true, false),
    Ok(())
  );
  // A body whose every poll reads the word its member last wrote, and then waits behind a door,
  // whose poll writes that door's wait.
  let seen = RefCell::new(Vec::<Reading>::new());
  let body = poll_fn(|_| {
    seen.borrow_mut().push(beat.reading());
    let _ = heartbeat.set(&beat, Activity::Emitting, Some(Stage::Work), true, true);
    Poll::<()>::Pending
  });
  let mut caught = Vec::new();
  let mut call = pin!(in_call(&heartbeat, &beat, |_| Ok(()), &mut caught, body));
  let mut cx = Context::from_waker(Waker::noop());
  assert!(call.as_mut().poll(&mut cx).is_pending());
  assert_eq!(beat.reading().activity, Activity::Emitting);

  assert!(call.as_mut().poll(&mut cx).is_pending());
  let second = seen.borrow()[1];
  assert_eq!(second.activity, Activity::Working);
  assert_eq!(second.stage, Some(Stage::Work));
  assert!(second.call, "the call bit stays");
  assert!(second.door, "the door bit stays as it stood");

  // With the mark set between two polls, the body's future is polled no more.
  assert!(heartbeat.fence(heartbeat.read()));
  assert!(matches!(
    call.as_mut().poll(&mut cx),
    Poll::Ready(Called::Fenced)
  ));
  assert_eq!(seen.borrow().len(), 2);
}

#[test]
fn a_call_that_panics_is_answered_with_its_payload() {
  let heartbeat = Heartbeat::new();
  let beat = Beat::new();
  let body = poll_fn(|_| -> Poll<()> { panic!("a body that panics") });
  let mut caught = Vec::new();
  let mut call = pin!(in_call(&heartbeat, &beat, |_| Ok(()), &mut caught, body));
  let mut cx = Context::from_waker(Waker::noop());
  match call.as_mut().poll(&mut cx) {
    Poll::Ready(Called::Panicked(payload)) => {
      let payload = payload.payload();
      assert_eq!(
        crate::claim::message(&*payload).as_str(),
        "a body that panics"
      );
    }
    _ => panic!("the call answers its panic"),
  }
}

#[test]
fn a_race_is_biased_to_its_first_future() {
  let mut cx = Context::from_waker(Waker::noop());
  let mut both = pin!(race(async { 1_u8 }, async { 2_u8 }));
  assert!(matches!(
    both.as_mut().poll(&mut cx),
    Poll::Ready(Race {
      raced: Ok(Raced::First(1)),
      ..
    })
  ));
  let mut second = pin!(race(pending::<u8>(), async { 2_u8 }));
  assert!(matches!(
    second.as_mut().poll(&mut cx),
    Poll::Ready(Race {
      raced: Ok(Raced::Second(2)),
      ..
    })
  ));
}

#[test]
fn a_rest_answers_pending_once() {
  let mut cx = Context::from_waker(Waker::noop());
  let mut rested = pin!(rest());
  assert!(rested.as_mut().poll(&mut cx).is_pending());
  assert!(rested.as_mut().poll(&mut cx).is_ready());
}

#[test]
#[cfg_attr(miri, ignore)]
fn park_on_drives_a_future_that_another_thread_wakes() {
  let (sent, heard) = mpsc::channel::<Waker>();
  let waking = thread::spawn(move || {
    if let Ok(waker) = heard.recv_timeout(LIMIT) {
      waker.wake();
    }
  });
  let mut asked = false;
  let answer = park_on(poll_fn(move |cx| {
    if asked {
      return Poll::Ready(7_u8);
    }
    asked = true;
    let _ = sent.send(cx.waker().clone());
    Poll::Pending
  }));
  assert_eq!(answer, 7);
  assert!(waking.join().is_ok());
}

/// A future of a caller's: it answers `answer` at its first poll, or never where `answer` is
/// `None`; and its drop panics, but never in a drop that an unwind runs.
struct Shattering {
  answer: Option<u8>,
  drops: Arc<std::sync::atomic::AtomicUsize>,
}

impl Future for Shattering {
  type Output = u8;

  fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<u8> {
    self.answer.map_or(Poll::Pending, Poll::Ready)
  }
}

impl Drop for Shattering {
  fn drop(&mut self) {
    self.drops.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    if !thread::panicking() {
      panic!("a future whose drop panics");
    }
  }
}

/// A future that answers `answer`, or never, and whose drop panics; and its count of drops.
fn shattering(answer: Option<u8>) -> (Shattering, Arc<std::sync::atomic::AtomicUsize>) {
  let drops = Arc::new(std::sync::atomic::AtomicUsize::new(0));
  let future = Shattering {
    answer,
    drops: Arc::clone(&drops),
  };
  (future, drops)
}

/// Whether running `f` unwound.
fn unwinds(f: impl FnOnce()) -> bool {
  std::panic::catch_unwind(core::panic::AssertUnwindSafe(f)).is_err()
}

#[test]
fn a_call_that_returns_lets_its_future_go_under_a_catch() {
  let heartbeat = Heartbeat::new();
  let beat = Beat::new();
  let (body, drops) = shattering(Some(7));
  let mut cx = Context::from_waker(Waker::noop());
  let mut answered = None;
  assert!(!unwinds(|| {
    let mut caught = Vec::new();
    let mut call = pin!(in_call(&heartbeat, &beat, |_| Ok(()), &mut caught, body));
    if let Poll::Ready(called) = call.as_mut().poll(&mut cx) {
      answered = called.into_returned();
    }
  }));
  // The future was let go once, before the wrapper answered, and its value came back whole.
  assert_eq!(answered, Some(7));
  assert_eq!(drops.load(std::sync::atomic::Ordering::SeqCst), 1);
}

#[test]
fn a_call_whose_wrapper_is_dropped_lets_its_future_go_under_a_catch() {
  let heartbeat = Heartbeat::new();
  let beat = Beat::new();
  let (body, drops) = shattering(None);
  let mut cx = Context::from_waker(Waker::noop());
  assert!(!unwinds(|| {
    let mut caught = Vec::new();
    let mut call = pin!(in_call(&heartbeat, &beat, |_| Ok(()), &mut caught, body));
    assert!(call.as_mut().poll(&mut cx).is_pending());
  }));
  assert_eq!(drops.load(std::sync::atomic::Ordering::SeqCst), 1);
}

#[test]
fn a_task_wrapper_lets_its_future_go_under_a_catch() {
  let mut cx = Context::from_waker(Waker::noop());
  // Its future answers.
  let (inner, drops) = shattering(Some(7));
  let mut answered = None;
  assert!(!unwinds(|| {
    let mut task = pin!(attended(MemberWaker::task(), inner));
    if let Poll::Ready(Ok(output)) = task.as_mut().poll(&mut cx) {
      answered = Some(output);
    }
  }));
  assert_eq!(answered, Some(7));
  assert_eq!(drops.load(std::sync::atomic::Ordering::SeqCst), 1);

  // The wrapper is dropped while its future is pending.
  let (inner, drops) = shattering(None);
  assert!(!unwinds(|| {
    let mut task = pin!(attended(MemberWaker::task(), inner));
    assert!(task.as_mut().poll(&mut cx).is_pending());
  }));
  assert_eq!(drops.load(std::sync::atomic::Ordering::SeqCst), 1);
}

#[test]
fn a_task_poll_takes_its_places_lock_once() {
  let member = MemberWaker::task();
  let (_, runtime) = Counter::waker();
  let mut task = pin!(attended(Arc::clone(&member), pending::<()>()));
  let mut cx = Context::from_waker(&runtime);
  // The first poll finds the place empty, and the next one finds its own waker there: each takes
  // the place's lock once.
  for _ in 0..2 {
    let before = crate::sync::locks_taken();
    assert!(task.as_mut().poll(&mut cx).is_pending());
    assert_eq!(crate::sync::locks_taken() - before, 1);
  }
  // After a wake, which takes the waker out, the next poll puts it back with one lock.
  member.run().wake();
  Wake::wake_by_ref(&member);
  let before = crate::sync::locks_taken();
  assert!(task.as_mut().poll(&mut cx).is_pending());
  assert_eq!(crate::sync::locks_taken() - before, 1);
}

#[test]
fn a_wrapper_dropped_before_its_first_poll_lets_its_future_go_under_a_catch() {
  let heartbeat = Heartbeat::new();
  let beat = Beat::new();
  let (call, call_drops) = shattering(Some(7));
  let mut caught = Vec::new();
  assert!(!unwinds(|| {
    drop(in_call(&heartbeat, &beat, |_| Ok(()), &mut caught, call))
  }));
  assert_eq!(call_drops.load(std::sync::atomic::Ordering::SeqCst), 1);

  let (inner, inner_drops) = shattering(None);
  assert!(!unwinds(|| drop(attended(MemberWaker::task(), inner))));
  assert_eq!(inner_drops.load(std::sync::atomic::Ordering::SeqCst), 1);

  let ((first, first_drops), (second, second_drops)) = (shattering(None), shattering(None));
  assert!(!unwinds(|| drop(race(first, second))));
  assert_eq!(first_drops.load(std::sync::atomic::Ordering::SeqCst), 1);
  assert_eq!(second_drops.load(std::sync::atomic::Ordering::SeqCst), 1);
}

#[test]
fn a_race_lets_both_futures_go_under_a_catch_once_it_answers() {
  let ((first, first_drops), (second, second_drops)) = (shattering(Some(1)), shattering(None));
  let mut cx = Context::from_waker(Waker::noop());
  let mut answered = None;
  assert!(!unwinds(|| {
    let mut raced = pin!(race(first, second));
    if let Poll::Ready(Race {
      raced: Ok(Raced::First(output)),
      left,
    }) = raced.as_mut().poll(&mut cx)
    {
      // Each future's drop panicked, and the race hands both payloads back: it drops none.
      answered = Some((output, left.len()));
    }
  }));
  assert_eq!(answered, Some((1, 2)));
  assert_eq!(first_drops.load(std::sync::atomic::Ordering::SeqCst), 1);
  assert_eq!(second_drops.load(std::sync::atomic::Ordering::SeqCst), 1);
}

/// A runtime's waker whose last drop panics.
struct PanicsAtDrop;

impl Wake for PanicsAtDrop {
  fn wake(self: Arc<Self>) {
    drop(self);
  }
}

impl Drop for PanicsAtDrop {
  fn drop(&mut self) {
    if !thread::panicking() {
      panic!("a runtime's waker whose drop panics");
    }
  }
}

#[test]
fn a_tasks_last_runtime_waker_is_let_go_under_a_catch() {
  let member = MemberWaker::task();
  {
    // The task's poll leaves the last clone of its runtime's waker in its place.
    let runtime = Waker::from(Arc::new(PanicsAtDrop));
    let mut task = pin!(attended(Arc::clone(&member), pending::<()>()));
    assert!(
      task
        .as_mut()
        .poll(&mut Context::from_waker(&runtime))
        .is_pending()
    );
  }
  // The generation's last waker goes, with the runtime's waker in its place: nothing unwinds.
  assert!(!unwinds(move || drop(member)));
}

/// What a `Pole` counts: its drops, and those that ran while the thread was unwinding.
#[derive(Default)]
struct Poles {
  dropped: std::sync::atomic::AtomicUsize,
  dropped_unwinding: std::sync::atomic::AtomicUsize,
}

/// A future that never answers. Where it registers, each poll clones the waker it was polled with
/// through the crate's clone, as an empty receiver registers its waker.
struct Pole {
  registers: bool,
  poles: Arc<Poles>,
}

impl Future for Pole {
  type Output = ();

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    if self.registers {
      drop(crate::cell::clone_waker(cx.waker()));
    }
    Poll::Pending
  }
}

impl Drop for Pole {
  fn drop(&mut self) {
    self
      .poles
      .dropped
      .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    if thread::panicking() {
      self
        .poles
        .dropped_unwinding
        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
  }
}

#[test]
fn a_race_whose_poll_panics_answers_the_panic_and_lets_both_go_after_the_catch() {
  // The first future registers in one arm, the second in the other; the clone of the runtime's
  // waker panics where it is registered, as it may in an empty receiver's poll.
  for registers in [0, 1] {
    let poles = Arc::new(Poles::default());
    let pole = |at| Pole {
      registers: at == registers,
      poles: Arc::clone(&poles),
    };
    let raced = Box::pin(race(pole(0), pole(1)));
    crate::cell::tests::panic_at_the_next_clone();
    let mut answer = None;
    // The race goes with the poll: a race whose poll unwound would let both futures go on that
    // unwind.
    assert!(!unwinds(|| {
      let mut raced = raced;
      answer = Some(
        raced
          .as_mut()
          .poll(&mut Context::from_waker(Waker::noop()))
          .map(|race| race.raced.map(drop)),
      );
    }));
    match answer {
      Some(Poll::Ready(Err(payload))) => {
        let payload = payload.payload();
        assert_eq!(
          crate::claim::message(&*payload),
          "a waker's clone that panics"
        );
      }
      _ => panic!("the race answers the panic of its poll"),
    }
    // Both futures were let go once the catch was left: no drop of theirs ran on an unwind.
    assert_eq!(poles.dropped.load(std::sync::atomic::Ordering::SeqCst), 2);
    assert_eq!(
      poles
        .dropped_unwinding
        .load(std::sync::atomic::Ordering::SeqCst),
      0
    );
  }
}

/// A future whose first poll wakes it, and then takes the thread's park token itself, as code
/// that parks with a timeout of zero does, before it answers `Pending`; its second poll answers.
struct TakesItsWake {
  polled: bool,
}

impl Future for TakesItsWake {
  type Output = ();

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    if mem::replace(&mut self.polled, true) {
      return Poll::Ready(());
    }
    cx.waker().wake_by_ref();
    thread::park_timeout(Duration::ZERO);
    Poll::Pending
  }
}

#[test]
fn park_on_keeps_a_wake_whose_park_token_its_future_took() {
  let (done, finished) = mpsc::channel();
  let driving = thread::spawn(move || {
    park_on(TakesItsWake { polled: false });
    let _ = done.send(());
  });
  let answered = finished.recv_timeout(LIMIT).is_ok();
  // A park that lost the wake would sleep on: the thread is unparked, so that it ends either way.
  driving.thread().unpark();
  assert!(
    answered,
    "the future is polled again after a wake whose park token it took"
  );
  assert!(driving.join().is_ok());
}

/// A future whose poll panics, and whose drop is counted, as a `Pole`'s is.
struct Breaks(Arc<Poles>);

impl Future for Breaks {
  type Output = ();

  fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
    panic!("a poll that panics")
  }
}

impl Drop for Breaks {
  fn drop(&mut self) {
    self
      .0
      .dropped
      .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    if thread::panicking() {
      self
        .0
        .dropped_unwinding
        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
  }
}

#[test]
fn park_on_lets_a_future_whose_poll_panics_go_before_the_panic_goes_on() {
  let poles = Arc::new(Poles::default());
  let future = Breaks(Arc::clone(&poles));
  let unwound = std::panic::catch_unwind(core::panic::AssertUnwindSafe(move || park_on(future)));
  let payload = unwound.expect_err("the poll's panic goes on, once the future is let go");
  assert_eq!(crate::claim::message(&*payload), "a poll that panics");
  // The future was let go once the catch was left, with no unwind in progress.
  assert_eq!(poles.dropped.load(std::sync::atomic::Ordering::SeqCst), 1);
  assert_eq!(
    poles
      .dropped_unwinding
      .load(std::sync::atomic::Ordering::SeqCst),
    0
  );
}

/// A gate that a payload's drop waits on. Here the drop notes whether the gate was open, where a
/// payload whose drop waited for it would hang while it is shut.
#[derive(Default)]
struct Gate {
  open: std::sync::atomic::AtomicBool,
  dropped_shut: std::sync::atomic::AtomicUsize,
  dropped_open: std::sync::atomic::AtomicUsize,
}

/// A payload whose drop waits on its gate.
struct Gated(Arc<Gate>);

impl Drop for Gated {
  fn drop(&mut self) {
    let at = if self.0.open.load(std::sync::atomic::Ordering::SeqCst) {
      &self.0.dropped_open
    } else {
      &self.0.dropped_shut
    };
    at.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
  }
}

/// A future that never answers, and whose drop panics with a `Gated` payload, but never in a drop
/// that an unwind runs.
struct LeavesAGate(Arc<Gate>);

impl Future for LeavesAGate {
  type Output = ();

  fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
    Poll::Pending
  }
}

impl Drop for LeavesAGate {
  fn drop(&mut self) {
    if !thread::panicking() {
      std::panic::panic_any(Gated(Arc::clone(&self.0)));
    }
  }
}

#[test]
fn a_race_hands_back_its_polls_panic_and_its_futures_drop_panics_together() {
  let gate = Arc::new(Gate::default());
  let poles = Arc::new(Poles::default());
  // The first future's poll panics; the second's drop panics with a payload whose drop waits on
  // the gate, which stays shut until the race has answered.
  let raced = Box::pin(race(
    Breaks(Arc::clone(&poles)),
    LeavesAGate(Arc::clone(&gate)),
  ));
  let mut answer = None;
  assert!(!unwinds(|| {
    let mut raced = raced;
    answer = Some(raced.as_mut().poll(&mut Context::from_waker(Waker::noop())));
  }));
  let Some(Poll::Ready(Race {
    raced: Err(payload),
    left,
  })) = answer
  else {
    panic!("the race answers the panic of its poll");
  };
  let payload = payload.payload();
  assert_eq!(crate::claim::message(&*payload), "a poll that panics");
  // The race dropped neither payload: the gated one is handed back whole, its gate still shut.
  assert_eq!(left.len(), 1);
  assert_eq!(
    gate.dropped_shut.load(std::sync::atomic::Ordering::SeqCst),
    0
  );
  gate.open.store(true, std::sync::atomic::Ordering::SeqCst);
  drop(left);
  drop(payload);
  assert_eq!(
    gate.dropped_open.load(std::sync::atomic::Ordering::SeqCst),
    1
  );
  assert_eq!(
    gate.dropped_shut.load(std::sync::atomic::Ordering::SeqCst),
    0
  );
}

/// A payload as a race hands it back, whatever holds it, taken out for a law to read.
trait Handed {
  /// The payload itself.
  fn payload(self) -> Box<dyn Any + Send>;
}

impl Handed for Box<dyn Any + Send> {
  fn payload(self) -> Box<dyn Any + Send> {
    self
  }
}

impl Handed for crate::held::Held<Box<dyn Any + Send>> {
  fn payload(self) -> Box<dyn Any + Send> {
    self
      .into_inner()
      .expect("a race holds each payload it hands back")
  }
}

/// A payload whose drop panics, but never in a drop that an unwind runs; it counts its drops.
struct Bursts(Arc<std::sync::atomic::AtomicUsize>);

impl Drop for Bursts {
  fn drop(&mut self) {
    self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    if !thread::panicking() {
      panic!("a payload whose drop panics");
    }
  }
}

/// A future that answers `answer` at its first poll, or never; and whose drop panics with a
/// [`Bursts`] payload, but never in a drop that an unwind runs.
struct Bursting {
  answer: Option<u8>,
  payloads: Arc<std::sync::atomic::AtomicUsize>,
}

impl Future for Bursting {
  type Output = u8;

  fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<u8> {
    self.answer.map_or(Poll::Pending, Poll::Ready)
  }
}

impl Drop for Bursting {
  fn drop(&mut self) {
    if !thread::panicking() {
      std::panic::panic_any(Bursts(Arc::clone(&self.payloads)));
    }
  }
}

/// A race's answer: its first future answered, and the drops of both panicked with a payload
/// whose own drop panics.
fn answered(payloads: &Arc<std::sync::atomic::AtomicUsize>) -> Race<u8, u8> {
  let first = Bursting {
    answer: Some(1),
    payloads: Arc::clone(payloads),
  };
  let second = Bursting {
    answer: None,
    payloads: Arc::clone(payloads),
  };
  let mut raced = pin!(race(first, second));
  let Poll::Ready(answer) = raced.as_mut().poll(&mut Context::from_waker(Waker::noop())) else {
    panic!("the first future answers");
  };
  answer
}

#[test]
fn a_race_answer_dropped_with_its_payloads_unwinds_nothing() {
  // Whole: both payloads are still held where the answer is dropped.
  let payloads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
  let answer = answered(&payloads);
  assert!(matches!(answer.raced, Ok(Raced::First(1))));
  assert_eq!(answer.left.len(), 2);
  assert!(!unwinds(move || drop(answer)), "the answer's drop unwinds");
  assert_eq!(payloads.load(std::sync::atomic::Ordering::SeqCst), 2);

  // In part: one payload is taken out for the guard, and the rest of the answer is dropped.
  let payloads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
  let Race { raced, mut left } = answered(&payloads);
  assert!(matches!(raced, Ok(Raced::First(1))));
  let mut guard = Vec::new();
  guard.extend(left.pop());
  assert!(!unwinds(move || drop(left)), "the rest's drop unwinds");
  assert_eq!(payloads.load(std::sync::atomic::Ordering::SeqCst), 1);
  // The payload taken out reached the guard whole, which lets it go under a catch of its own.
  assert_eq!(guard.len(), 1);
  let _ = unwinds(move || drop(guard));
  assert_eq!(payloads.load(std::sync::atomic::Ordering::SeqCst), 2);
}

#[test]
fn a_wrappers_answer_dropped_with_its_payload_unwinds_nothing() {
  let payloads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
  // A future whose poll panics with a payload whose own drop panics.
  let bursting = || {
    let payloads = Arc::clone(&payloads);
    poll_fn(move |_| -> Poll<()> { std::panic::panic_any(Bursts(Arc::clone(&payloads))) })
  };
  let cx = &mut Context::from_waker(Waker::noop());

  // A body's call.
  let (heartbeat, beat) = (Heartbeat::new(), Beat::new());
  let mut caught = Vec::new();
  let answer = pin!(in_call(
    &heartbeat,
    &beat,
    |_| Ok(()),
    &mut caught,
    bursting()
  ))
  .poll(cx);
  assert!(matches!(answer, Poll::Ready(Called::Panicked(_))));
  assert!(!unwinds(move || drop(answer)), "a call's answer unwinds");
  // A task member's wrapper.
  let answer = pin!(attended(MemberWaker::task(), bursting())).poll(cx);
  assert!(matches!(answer, Poll::Ready(Err(_))));
  assert!(!unwinds(move || drop(answer)), "a task's answer unwinds");
  // The flusher's wrapper.
  let flusher = crate::flusher::Flusher::<crate::fixtures::Edge<u64>>::new();
  let generation = flusher
    .advance(&mut Vec::new())
    .expect("a first generation");
  let answer = pin!(crate::flusher::attended(
    flusher.shared(),
    generation,
    bursting()
  ))
  .poll(cx);
  assert!(matches!(answer, Poll::Ready(Err(_))));
  assert!(
    !unwinds(move || drop(answer)),
    "the flusher's answer unwinds"
  );
  assert_eq!(payloads.load(std::sync::atomic::Ordering::SeqCst), 3);
}

#[test]
fn a_calls_answer_dropped_with_its_returned_fault_unwinds_nothing() {
  let (heartbeat, beat) = (Heartbeat::new(), Beat::new());
  let cx = &mut Context::from_waker(Waker::noop());
  let drops = Arc::new(std::sync::atomic::AtomicUsize::new(0));
  for fault in [
    crate::Fault::Recoverable(Bursts(Arc::clone(&drops))),
    crate::Fault::Fatal(Bursts(Arc::clone(&drops))),
  ] {
    let body = core::future::ready(Err::<(), _>(fault));
    let mut caught = Vec::new();
    let answer = pin!(in_call(&heartbeat, &beat, |_| Ok(()), &mut caught, body)).poll(cx);
    assert!(matches!(answer, Poll::Ready(Called::Returned(_))));
    assert!(!unwinds(move || drop(answer)), "a call's answer unwinds");
  }
  assert_eq!(drops.load(std::sync::atomic::Ordering::SeqCst), 2);
}

#[test]
fn in_call_runs_cleanup_after_pending_and_stops_when_fenced() {
  let heartbeat = Heartbeat::new();
  let beat = Beat::new();
  let runs = std::sync::atomic::AtomicUsize::new(0);
  let mut caught = Vec::new();
  let mut cx = Context::from_waker(Waker::noop());
  {
    let mut call = pin!(in_call(
      &heartbeat,
      &beat,
      |_| {
        runs.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(())
      },
      &mut caught,
      pending::<()>(),
    ));
    assert!(call.as_mut().poll(&mut cx).is_pending());
  }
  // Cleanup runs before polling the future and again once the poll answers `Pending`.
  assert_eq!(runs.load(std::sync::atomic::Ordering::SeqCst), 2);

  // A cleanup that meets the fence ends the call and lets its future go.
  let (body, drops) = shattering(None);
  let mut call = pin!(in_call(
    &heartbeat,
    &beat,
    |_| Err(Fenced),
    &mut caught,
    body,
  ));
  assert!(matches!(
    call.as_mut().poll(&mut cx),
    Poll::Ready(Called::Fenced)
  ));
  assert_eq!(drops.load(std::sync::atomic::Ordering::SeqCst), 1);
}
