use std::{
  sync::{
    Arc, OnceLock, Weak,
    atomic::{AtomicBool, AtomicUsize, Ordering},
  },
  task::Wake,
};

use super::*;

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
