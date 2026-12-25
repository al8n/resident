use core::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::{
  sync::{
    Arc, Mutex, OnceLock, PoisonError, Weak,
    atomic::{AtomicBool, AtomicUsize, Ordering},
  },
  task::Wake,
};

use super::*;
use crate::fixtures::Counter;

/// A member's waker that reads, at each wake, whether its stop signal is raised.
#[derive(Default)]
struct Reads {
  signal: OnceLock<Weak<StopSignal>>,
  wakes: AtomicUsize,
  raised_at_wake: AtomicBool,
}

impl Wake for Reads {
  fn wake(self: Arc<Self>) {
    self.wake_by_ref();
  }

  fn wake_by_ref(self: &Arc<Self>) {
    let raised = self
      .signal
      .get()
      .and_then(Weak::upgrade)
      .is_some_and(|signal| signal.is_raised());
    self.raised_at_wake.store(raised, Ordering::SeqCst);
    self.wakes.fetch_add(1, Ordering::SeqCst);
  }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WakerEvent {
  Wake(usize),
  Drop(usize),
}

struct Tracked {
  id: usize,
  log: Arc<Mutex<Vec<WakerEvent>>>,
  wakes: Arc<AtomicUsize>,
  drops: Arc<AtomicUsize>,
}

impl Wake for Tracked {
  fn wake(self: Arc<Self>) {
    self.wake_by_ref();
  }

  fn wake_by_ref(self: &Arc<Self>) {
    self.wakes.fetch_add(1, Ordering::SeqCst);
    self
      .log
      .lock()
      .unwrap_or_else(PoisonError::into_inner)
      .push(WakerEvent::Wake(self.id));
  }
}

impl Drop for Tracked {
  fn drop(&mut self) {
    self.drops.fetch_add(1, Ordering::SeqCst);
    self
      .log
      .lock()
      .unwrap_or_else(PoisonError::into_inner)
      .push(WakerEvent::Drop(self.id));
  }
}

fn tracked_waker(
  id: usize,
  log: &Arc<Mutex<Vec<WakerEvent>>>,
) -> (Waker, Arc<AtomicUsize>, Arc<AtomicUsize>) {
  let wakes = Arc::new(AtomicUsize::new(0));
  let drops = Arc::new(AtomicUsize::new(0));
  let waker = Waker::from(Arc::new(Tracked {
    id,
    log: Arc::clone(log),
    wakes: Arc::clone(&wakes),
    drops: Arc::clone(&drops),
  }));
  (waker, wakes, drops)
}

struct PanickingWaker;

impl Wake for PanickingWaker {
  fn wake(self: Arc<Self>) {
    self.wake_by_ref();
  }

  fn wake_by_ref(self: &Arc<Self>) {
    panic!("a wait's waker panicked");
  }
}

#[test]
fn r5_a_raise_is_read_by_the_wake_it_makes() {
  let reads = Arc::new(Reads::default());
  let signal = Arc::new(StopSignal::new(Waker::from(Arc::clone(&reads))));
  assert!(reads.signal.set(Arc::downgrade(&signal)).is_ok());
  assert!(!signal.is_raised());

  signal.raise(&mut Vec::new());
  assert!(signal.is_raised());
  assert_eq!(reads.wakes.load(Ordering::SeqCst), 1);
  assert!(
    reads.raised_at_wake.load(Ordering::SeqCst),
    "the member that the wake runs reads the flag raised"
  );
}

#[test]
fn a_raise_wakes_every_wait_and_then_lets_their_wakers_go() {
  let signal = StopSignal::new(Waker::noop().clone());
  let heartbeat = Heartbeat::new();
  let ends = Ends::new(&signal, &heartbeat);
  let log = Arc::new(Mutex::new(Vec::new()));

  let mut w0 = pin!(ends.wait());
  let mut w1 = pin!(ends.wait());
  let mut w2 = pin!(ends.wait());

  {
    let (waker0, _, _) = tracked_waker(0, &log);
    let (waker1, _, _) = tracked_waker(1, &log);
    let (waker2, _, _) = tracked_waker(2, &log);
    assert!(
      w0.as_mut()
        .poll(&mut Context::from_waker(&waker0))
        .is_pending()
    );
    assert!(
      w1.as_mut()
        .poll(&mut Context::from_waker(&waker1))
        .is_pending()
    );
    assert!(
      w2.as_mut()
        .poll(&mut Context::from_waker(&waker2))
        .is_pending()
    );
  }

  let mut caught = Vec::new();
  signal.raise(&mut caught);
  assert!(caught.is_empty());

  let events = log.lock().unwrap_or_else(PoisonError::into_inner).clone();
  assert_eq!(
    events,
    [
      WakerEvent::Wake(0),
      WakerEvent::Wake(1),
      WakerEvent::Wake(2),
      WakerEvent::Drop(0),
      WakerEvent::Drop(1),
      WakerEvent::Drop(2),
    ],
    "every wait is woken before any wait's waker is dropped"
  );

  let mut cx = Context::from_waker(Waker::noop());
  for wait in [w0.as_mut(), w1.as_mut(), w2.as_mut()] {
    assert_eq!(wait.poll(&mut cx), Poll::Ready(()));
  }
  for wait in [w0, w1, w2] {
    assert_eq!(wait.poll(&mut cx), Poll::Ready(()));
  }
}

#[test]
fn a_wakers_panic_leaves_no_other_wait_asleep() {
  let signal = StopSignal::new(Waker::noop().clone());
  let heartbeat = Heartbeat::new();
  let ends = Ends::new(&signal, &heartbeat);

  let mut first = pin!(ends.wait());
  let mut second = pin!(ends.wait());
  let panicking = Waker::from(Arc::new(PanickingWaker));
  let (counter, second_waker) = Counter::waker();

  assert!(
    first
      .as_mut()
      .poll(&mut Context::from_waker(&panicking))
      .is_pending()
  );
  assert!(
    second
      .as_mut()
      .poll(&mut Context::from_waker(&second_waker))
      .is_pending()
  );

  let mut caught = Vec::new();
  signal.raise(&mut caught);
  assert_eq!(counter.wakes(), 1, "the second wait is still woken");
  assert_eq!(caught.len(), 1);
  assert_eq!(caught[0].call, CallbackKind::Waker);
}

#[test]
fn a_wait_that_ends_leaves_no_waker_behind() {
  let signal = StopSignal::new(Waker::noop().clone());
  let heartbeat = Heartbeat::new();
  let ends = Ends::new(&signal, &heartbeat);
  let log = Arc::new(Mutex::new(Vec::new()));

  let (wakes, drops) = {
    let mut wait = pin!(ends.wait());
    let (waker, wakes, drops) = tracked_waker(0, &log);
    assert!(
      wait
        .as_mut()
        .poll(&mut Context::from_waker(&waker))
        .is_pending()
    );
    drop(waker);
    assert_eq!(drops.load(Ordering::SeqCst), 0);
    (wakes, drops)
  };

  assert_eq!(
    drops.load(Ordering::SeqCst),
    1,
    "the waker is dropped with the wait"
  );
  signal.raise(&mut Vec::new());
  assert_eq!(
    wakes.load(Ordering::SeqCst),
    0,
    "a wait that ended is never woken"
  );
}

#[test]
fn a_waits_next_poll_brings_its_waker() {
  let heartbeat = Heartbeat::new();
  let log = Arc::new(Mutex::new(Vec::new()));

  {
    let signal = StopSignal::new(Waker::noop().clone());
    let ends = Ends::new(&signal, &heartbeat);
    let mut wait = pin!(ends.wait());
    let (waker_a, wakes_a, drops_a) = tracked_waker(0, &log);
    assert!(
      wait
        .as_mut()
        .poll(&mut Context::from_waker(&waker_a))
        .is_pending()
    );
    drop(waker_a);
    assert_eq!(drops_a.load(Ordering::SeqCst), 0);

    let (waker_b, wakes_b, drops_b) = tracked_waker(1, &log);
    assert!(
      wait
        .as_mut()
        .poll(&mut Context::from_waker(&waker_b))
        .is_pending()
    );
    drop(waker_b);
    assert_eq!(
      drops_a.load(Ordering::SeqCst),
      1,
      "the replaced waker is dropped at the second poll"
    );
    assert_eq!(wakes_a.load(Ordering::SeqCst), 0);

    signal.raise(&mut Vec::new());
    assert_eq!(wakes_a.load(Ordering::SeqCst), 0, "A is never woken");
    assert_eq!(wakes_b.load(Ordering::SeqCst), 1, "B is woken once");
    assert_eq!(drops_b.load(Ordering::SeqCst), 1);
  }

  // Its twin: polled twice with the same waker.
  let signal = StopSignal::new(Waker::noop().clone());
  let ends = Ends::new(&signal, &heartbeat);
  let mut wait = pin!(ends.wait());
  let (waker, wakes, drops) = tracked_waker(2, &log);
  assert!(
    wait
      .as_mut()
      .poll(&mut Context::from_waker(&waker))
      .is_pending()
  );
  assert!(
    wait
      .as_mut()
      .poll(&mut Context::from_waker(&waker))
      .is_pending()
  );
  drop(waker);
  assert_eq!(drops.load(Ordering::SeqCst), 0);
  signal.raise(&mut Vec::new());
  assert_eq!(wakes.load(Ordering::SeqCst), 1, "A is woken once");
  assert_eq!(drops.load(Ordering::SeqCst), 1);
}

#[cfg(not(loom))]
#[test]
fn a_clone_that_panics_changes_nothing() {
  use core::panic::AssertUnwindSafe;
  use std::panic::catch_unwind;

  use crate::cell::tests::panic_at_the_next_clone;

  let signal = StopSignal::new(Waker::noop().clone());
  let heartbeat = Heartbeat::new();
  let ends = Ends::new(&signal, &heartbeat);
  let log = Arc::new(Mutex::new(Vec::new()));

  let mut wait = pin!(ends.wait());
  let (waker_a, wakes_a, _) = tracked_waker(0, &log);
  assert!(
    wait
      .as_mut()
      .poll(&mut Context::from_waker(&waker_a))
      .is_pending()
  );
  drop(waker_a);

  let (waker_b, wakes_b, _) = tracked_waker(1, &log);
  panic_at_the_next_clone();
  let polled = catch_unwind(AssertUnwindSafe(|| {
    let _ = wait.as_mut().poll(&mut Context::from_waker(&waker_b));
  }));
  assert!(polled.is_err(), "a panicking waker clone unwinds the poll");
  drop(waker_b);

  signal.raise(&mut Vec::new());
  assert_eq!(wakes_a.load(Ordering::SeqCst), 1, "A is still woken once");
  assert_eq!(wakes_b.load(Ordering::SeqCst), 0, "B is never woken");
  assert_eq!(
    wait.as_mut().poll(&mut Context::from_waker(Waker::noop())),
    Poll::Ready(())
  );
}
