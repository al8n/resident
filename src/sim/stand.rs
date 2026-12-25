//! The `Sim`'s clock and observer.

use core::mem;
use std::sync::{
  Arc, Mutex, PoisonError,
  atomic::{AtomicU64, Ordering},
};

use fairlane::{Clock, Moment};

use crate::{Event, Observer};

/// The `Sim`'s clock, which the channel's policy reads: the `Sim`'s `now`.
#[derive(Debug, Clone)]
pub(super) struct SimClock {
  nanos: Arc<AtomicU64>,
  #[cfg(feature = "test-util")]
  manual: fairlane::ManualClock,
}

impl Default for SimClock {
  fn default() -> Self {
    Self {
      nanos: Arc::new(AtomicU64::new(0)),
      #[cfg(feature = "test-util")]
      manual: fairlane::ManualClock::new(),
    }
  }
}

impl SimClock {
  /// The clock reads `now` from here on.
  pub(super) fn set(&self, now: Moment) {
    let prev = self.nanos.swap(now.as_nanos(), Ordering::SeqCst);
    #[cfg(feature = "test-util")]
    if now.as_nanos() > prev {
      self
        .manual
        .advance(core::time::Duration::from_nanos(now.as_nanos() - prev));
    }
    #[cfg(not(feature = "test-util"))]
    let _ = prev;
  }

  /// A [`TeamClock`](crate::policy::TeamClock) tied to this simulator clock where `test-util` is
  /// enabled, or a monotonic clock otherwise.
  pub(super) fn team_clock(&self) -> crate::policy::TeamClock {
    #[cfg(feature = "test-util")]
    {
      crate::policy::TeamClock::manual(self.manual.clone())
    }
    #[cfg(not(feature = "test-util"))]
    {
      crate::policy::TeamClock::monotonic()
    }
  }
}

impl Clock for SimClock {
  fn now(&self) -> Moment {
    Moment::from_nanos(self.nanos.load(Ordering::SeqCst))
  }
}

/// The `Sim`'s observer: it keeps every event it hears, in order.
#[derive(Debug, Clone, Default)]
pub(super) struct Heard(Arc<Mutex<Vec<Event>>>);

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
