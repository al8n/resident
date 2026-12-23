#![allow(
  dead_code,
  reason = "driven from the member's thread and the supervisor's driver"
)]
//! A member's stop signal: the flag that ends its waits at an aborting stop.

use core::task::Waker;

use crate::{
  claim::wake_caught,
  member::Caught,
  sync::{AtomicBool, Ordering},
};

/// A member's stop signal: one flag, which the supervisor's driver raises once, and the member's
/// waker.
///
/// [`raise`](Self::raise) sets the flag, and THEN wakes the member: a wake that runs the member
/// is followed by a reading that finds the flag raised. The member reads it before every take,
/// after each poll of a wait that answers `Pending`, and, in its wait for its enlistment, wherever
/// it finds its cell empty. Its ordering is `SeqCst`.
pub(crate) struct StopSignal {
  raised: AtomicBool,
  member: Waker,
}

impl StopSignal {
  /// The stop signal of the member that `member` wakes, not raised. It is no `const fn`: loom's
  /// atomics have no `const` constructor.
  pub(crate) fn new(member: Waker) -> Self {
    Self {
      raised: AtomicBool::new(false),
      member,
    }
  }

  /// Raises the flag, and then wakes the member, under a catch: a task's waker wakes its runtime's,
  /// and what that wake panicked with goes into `caught`, as a `Waker`.
  pub(crate) fn raise(&self, caught: &mut Vec<Caught>) {
    self.raised.store(true, Ordering::SeqCst);
    wake_caught(&self.member, caught);
  }

  /// Whether the flag is raised.
  pub(crate) fn is_raised(&self) -> bool {
    self.raised.load(Ordering::SeqCst)
  }
}

#[cfg(test)]
mod tests;
