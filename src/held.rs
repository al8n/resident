//! A place for one value of a caller's type that the crate keeps: however the place goes, its
//! value is let go under a catch.

use core::{mem, panic::AssertUnwindSafe};
use std::panic::catch_unwind;

/// One value of a caller's type that the crate keeps, or none: a runtime's waker, an observer, a
/// sender whose release can wake, a permit, a future, a caught panic's payload. Its drop is
/// another party's code, and this place lets it go under a catch however the place goes: by its
/// holder's drop, by the last `Arc` of its holder, at the end of a local's scope, or on an
/// unwinding path. So no implicit drop of a kept value unwinds.
///
/// What that drop panicked with is let go inline, under a second catch, since an implicit drop has
/// nobody to hand it to. Where that second drop panics too, its payload is forgotten: it is leaked,
/// since dropping it once more could panic again, and a panic that leaves a drop during an unwind
/// aborts the process. An act of the driver's that lets a kept value go takes it out first, with
/// [`take`](Self::take), and lets it go into the guard's lists.
pub(crate) struct Held<T>(Option<T>);

impl<T> Held<T> {
  /// A place that keeps `value`.
  pub(crate) const fn new(value: T) -> Self {
    Self(Some(value))
  }

  /// A place that keeps nothing yet.
  pub(crate) const fn empty() -> Self {
    Self(None)
  }

  /// The value it keeps, where it keeps one.
  pub(crate) const fn get(&self) -> Option<&T> {
    self.0.as_ref()
  }

  /// A mutable reference to the value it keeps, where it keeps one.
  #[allow(dead_code, reason = "used by the member's thread")]
  pub(crate) fn get_mut(&mut self) -> Option<&mut T> {
    self.0.as_mut()
  }

  /// Takes the value out: whoever takes it lets it go.
  pub(crate) fn take(&mut self) -> Option<T> {
    self.0.take()
  }

  /// Keeps `value` in the place of the one it kept, which is handed back.
  pub(crate) fn replace(&mut self, value: T) -> Option<T> {
    self.0.replace(value)
  }

  /// The value, out of its place: whoever takes it lets it go.
  pub(crate) fn into_inner(mut self) -> Option<T> {
    self.0.take()
  }
}

impl<T> Drop for Held<T> {
  /// Never unwinds: the value is let go under a catch.
  fn drop(&mut self) {
    if let Some(value) = self.0.take() {
      release(value);
    }
  }
}

/// Lets `value` go under a catch, where nobody is there to be told, and no list can take what its
/// drop panicked with: that payload is let go under a second catch, and where its own drop panics
/// too, the second payload is forgotten (leaked).
pub(crate) fn release<T>(value: T) {
  // The closure owns `value` alone: an unwind out of its drop leaves nothing half written.
  if let Err(payload) = catch_unwind(AssertUnwindSafe(move || drop(value))) {
    // The closure owns the payload alone.
    if let Err(again) = catch_unwind(AssertUnwindSafe(move || drop(payload))) {
      mem::forget(again);
    }
  }
}

#[cfg(all(test, not(loom)))]
mod tests;
