#![allow(
  dead_code,
  reason = "the tests' own parties: a door that only a later law calls is still theirs"
)]
//! The tests' own parties. They use std's locks alone, so that they compile under `--cfg loom` as
//! they are.

use std::{
  sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
  },
  task::{Wake, Waker},
};

/// A waker that counts how often it was woken.
#[derive(Debug, Default)]
pub(crate) struct Counter(AtomicUsize);

impl Counter {
  /// A counter, and a waker that counts on it.
  pub(crate) fn waker() -> (Arc<Self>, Waker) {
    let counter = Arc::new(Self::default());
    let waker = Waker::from(Arc::clone(&counter));
    (counter, waker)
  }

  /// How often its waker was woken.
  pub(crate) fn wakes(&self) -> usize {
    self.0.load(Ordering::SeqCst)
  }
}

impl Wake for Counter {
  fn wake(self: Arc<Self>) {
    self.wake_by_ref();
  }

  fn wake_by_ref(self: &Arc<Self>) {
    self.0.fetch_add(1, Ordering::SeqCst);
  }
}
