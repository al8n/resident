//! Caught panics of caller code and the helpers that drop, wake, or read them without unwinding.

#[cfg(feature = "tracing")]
use core::mem;
use core::{any::Any, panic::AssertUnwindSafe};
use std::panic::catch_unwind;

use packvec::Utf8Bytes;

use crate::{CallbackKind, held::Held};

/// One caught panic of a caller's own call, with the call's name.
pub(crate) struct Caught {
  /// The call that panicked.
  pub(crate) call: CallbackKind,
  /// What it panicked with: held, so that a list of caught panics that goes whole never unwinds.
  payload: Held<Box<dyn Any + Send>>,
}

impl Caught {
  /// A caught panic of `call`, which panicked with `payload`.
  pub(crate) const fn new(call: CallbackKind, payload: Box<dyn Any + Send>) -> Self {
    Self {
      call,
      payload: Held::new(payload),
    }
  }

  /// What it panicked with, as a law reads it.
  #[cfg(test)]
  pub(crate) fn payload(&self) -> &(dyn Any + Send) {
    &**self
      .payload
      .get()
      .expect("a caught panic keeps its payload until it is taken")
  }

  /// What it panicked with, out of its place: whoever takes it lets it go.
  pub(crate) fn into_payload(self) -> Box<dyn Any + Send> {
    self
      .payload
      .into_inner()
      .expect("a caught panic keeps its payload until it is taken")
  }
}

/// Drops a caught panic's payload, and each payload that its drop panics with in turn, each under
/// a catch of its own, until one drop ends without a panic.
///
/// A payload whose drop panics hands over a payload of its own, which may own something that only
/// its drop gives back: so none is forgotten, however long the chain.
pub(crate) fn dispose(payload: Box<dyn Any + Send>) {
  let mut payload = payload;
  while let Err(again) = catch_unwind(AssertUnwindSafe(move || drop(payload))) {
    payload = again;
  }
}

/// Drops `value`, a value of the caller's, under a catch: its destructor is the caller's code. What
/// that drop panicked with goes into `caught`, under the name of `call`.
pub(crate) fn let_go<T>(value: T, call: CallbackKind, caught: &mut Vec<Caught>) {
  // The closure owns `value` alone: an unwind out of its drop leaves nothing half written.
  if let Err(payload) = catch_unwind(AssertUnwindSafe(move || drop(value))) {
    caught.push(Caught::new(call, payload));
  }
}

/// Wakes `waker`, which is not the crate's own code, or which wakes a runtime's, under a catch:
/// what the wake panicked with goes into `caught`, as a `Waker`.
pub(crate) fn wake_caught(waker: &core::task::Waker, caught: &mut Vec<Caught>) {
  // The closure wakes the waker alone, and touches nothing of the crate's.
  if let Err(payload) = catch_unwind(AssertUnwindSafe(|| waker.wake_by_ref())) {
    caught.push(Caught::new(CallbackKind::Waker, payload));
  }
}

/// Drops `value` under a catch, where nobody is there to be told: what its drop panicked with is
/// disposed of.
pub(crate) fn discard<T>(value: T) {
  // The closure owns `value` alone: an unwind out of its drop leaves nothing half written.
  if let Err(payload) = catch_unwind(AssertUnwindSafe(move || drop(value))) {
    dispose(payload);
  }
}

/// What the panics of one event left, as one payload: the subscriber's, as it heard the event and
/// as the span was made, entered or left, and then the observer's.
///
/// Its drop lets each go by itself, under a catch. So whoever lets the payload go need not know
/// that it is several: the drop of one never runs inside the unwind of another's, where a second
/// panic would abort the process.
#[cfg(feature = "tracing")]
pub(crate) struct Payloads(pub(crate) [Option<Box<dyn Any + Send>>; 3]);

#[cfg(feature = "tracing")]
impl Payloads {
  /// The first of them: the subscriber's.
  pub(crate) fn first(&self) -> Option<&(dyn Any + Send)> {
    self.0.iter().flatten().map(|payload| &**payload).next()
  }
}

#[cfg(feature = "tracing")]
impl Drop for Payloads {
  /// Never unwinds.
  fn drop(&mut self) {
    mem::take(&mut self.0)
      .into_iter()
      .flatten()
      .for_each(dispose);
  }
}

/// A caught panic's message, as text: a payload that is a `&'static str` or a `String`. Any other
/// payload reads the empty text.
pub(crate) fn message(payload: &(dyn Any + Send)) -> Utf8Bytes {
  #[cfg(feature = "tracing")]
  if let Some(several) = payload.downcast_ref::<Payloads>() {
    return several.first().map_or_else(Utf8Bytes::new, message);
  }
  if let Some(message) = payload.downcast_ref::<&'static str>() {
    Utf8Bytes::from_static(message)
  } else if let Some(message) = payload.downcast_ref::<String>() {
    Utf8Bytes::copy_from_str(message)
  } else {
    Utf8Bytes::new()
  }
}
