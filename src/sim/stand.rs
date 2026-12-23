//! The `Sim`'s clock and observer.

use core::mem;
use std::sync::{
  Arc, Mutex, PoisonError,
  atomic::{AtomicU64, Ordering},
};

use fairlane::{Clock, Moment};

use crate::{Event, Observer};

/// The `Sim`'s clock, which the channel's policy reads: the `Sim`'s `now`.
#[derive(Debug, Clone, Default)]
pub(super) struct SimClock(Arc<AtomicU64>);

impl SimClock {
  /// The clock reads `now` from here on.
  pub(super) fn set(&self, now: Moment) {
    self.0.store(now.as_nanos(), Ordering::SeqCst);
  }
}

impl Clock for SimClock {
  fn now(&self) -> Moment {
    Moment::from_nanos(self.0.load(Ordering::SeqCst))
  }
}

/// The `Sim`'s observer: it keeps every event it hears, in order.
#[derive(Debug, Default)]
pub(super) struct Heard(Mutex<Vec<Event>>);

impl Heard {
  /// Takes out what it heard since the last take.
  pub(super) fn take(&self) -> Vec<Event> {
    mem::take(&mut *self.0.lock().unwrap_or_else(PoisonError::into_inner))
  }
}

impl Observer for Heard {
  fn observe(&self, event: &Event) {
    self
      .0
      .lock()
      .unwrap_or_else(PoisonError::into_inner)
      .push(event.clone());
  }
}
