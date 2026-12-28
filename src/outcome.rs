//! What happened to one item.

use core::convert::Infallible;
use std::sync::Arc;

use crate::{Death, Loss, Stopping};

/// What happened to one item: its claim is settled with exactly one.
///
/// Like every public enum of the crate, it answers `is_<variant>`, and gives the value inside a
/// variant by `unwrap_<variant>`, which panics on any other variant, and by
/// `try_unwrap_<variant>`, which hands the enum back instead.
///
/// ```
/// use resident::{Outcome, Unanswered};
///
/// let outcome: Outcome<u32, &str> = Outcome::Unanswered(Unanswered::Forgotten);
/// assert!(outcome.is_unanswered());
/// let outcome = outcome.try_unwrap_answered().unwrap_err();
/// assert!(outcome.unwrap_unanswered().is_forgotten());
/// ```
#[derive(Debug, vitrina::View)]
#[view(view = none, unwrap, try_unwrap)]
#[non_exhaustive]
pub enum Outcome<A, F> {
  /// The body answered it.
  Answered(A),
  /// The body did not, and this is why.
  Unanswered(Unanswered<F>),
}

/// Why the body did not answer an item. Each way is named for what happened to the item.
#[derive(Debug, PartialEq, Eq, vitrina::View)]
#[view(view = none, unwrap, try_unwrap)]
#[non_exhaustive]
pub enum Unanswered<F> {
  /// It was the one item in hand when its member's state was lost, in a turn.
  ///
  /// Where the body panicked, no item of that turn had been given up at a door: beside one that
  /// was, the panic is proved against nobody. Where the member was fenced for its silence, the team
  /// reads a count of what is in hand alone, and an item given up at a door is out of it: a body
  /// that hangs after such a door leaves its one other item blamed.
  Blamed(Loss),
  /// Its fingerprint was blamed before: it was refused with no call.
  Quarantined(Loss),
  /// It was let go with a member's state or a stream's end, or because an output of it did not go
  /// below. Nothing is known against it.
  Displaced(Displacement),
  /// The body failed the call as a whole, and kept its state.
  Faulted(Arc<F>),
  /// The body returned without answering it.
  Forgotten,
  /// Its caller let go before the work started.
  Withdrawn,
  /// The team died: no member is left to serve it.
  Stranded(Death),
  /// The team stopped first.
  Stopped(Stopping),
  /// Its claim was dropped unsettled: the backstop.
  Dropped,
}

/// Why an item was displaced.
#[derive(Debug, Clone, PartialEq, Eq, vitrina::View)]
#[view(view = none, unwrap, try_unwrap)]
#[non_exhaustive]
pub enum Displacement {
  /// A state was lost: its member's, or the one that held another item of its stream: an earlier
  /// one; or, in a pipelined team, one behind it that was to be prepared.
  Lost(Loss),
  /// Another item of its stream was withdrawn before its work: an earlier one; or, in a pipelined
  /// team, one behind it that was to be prepared.
  Withdrawn,
  /// Another item of its stream was quarantined: an earlier one; or, in a pipelined team, one
  /// behind it that was to be prepared.
  Quarantined(Loss),
  /// Its scope was released: while it was queued, or before it came.
  Released,
  /// It was sent after its stream's end.
  Ended,
  /// A later scope of its key had opened.
  Superseded,
  /// Its stream was given up: by its producer, by its body, or by the team.
  GivenUp,
  /// Its stream was refused at `max_streams`.
  Capped,
  /// Its stream could not be opened: its queue or its state could not be made.
  Unopened,
  /// An output of it was refused below, or was sent by a call that panicked: the team gave the
  /// item up at that door.
  Undelivered,
}

/// One outcome's name: [`Outcome::Answered`], and each way of [`Unanswered`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, vitrina::View)]
#[view(view = none)]
#[non_exhaustive]
pub enum OutcomeKind {
  /// [`Outcome::Answered`]: the body answered the item.
  Answered,
  /// [`Unanswered::Blamed`].
  Blamed,
  /// [`Unanswered::Quarantined`].
  Quarantined,
  /// [`Unanswered::Displaced`].
  Displaced,
  /// [`Unanswered::Faulted`].
  Faulted,
  /// [`Unanswered::Forgotten`].
  Forgotten,
  /// [`Unanswered::Withdrawn`].
  Withdrawn,
  /// [`Unanswered::Stranded`].
  Stranded,
  /// [`Unanswered::Stopped`].
  Stopped,
  /// [`Unanswered::Dropped`].
  Dropped,
}

impl OutcomeKind {
  /// How many outcomes have a name.
  pub(crate) const COUNT: usize = 10;

  /// The place of this one's count among them, in the order in which they are declared.
  pub(crate) const fn index(self) -> usize {
    match self {
      Self::Answered => 0,
      Self::Blamed => 1,
      Self::Quarantined => 2,
      Self::Displaced => 3,
      Self::Faulted => 4,
      Self::Forgotten => 5,
      Self::Withdrawn => 6,
      Self::Stranded => 7,
      Self::Stopped => 8,
      Self::Dropped => 9,
    }
  }
}

impl<A, F> Outcome<A, F> {
  /// This outcome's name.
  #[allow(dead_code, reason = "used by claim settlement and driver")]
  pub(crate) fn kind(&self) -> OutcomeKind {
    match self {
      Self::Answered(_) => OutcomeKind::Answered,
      Self::Unanswered(why) => why.kind(),
    }
  }
}

impl<F> Unanswered<F> {
  /// This way's name.
  #[allow(dead_code, reason = "used by claim settlement and driver")]
  pub(crate) fn kind(&self) -> OutcomeKind {
    match self {
      Self::Blamed(_) => OutcomeKind::Blamed,
      Self::Quarantined(_) => OutcomeKind::Quarantined,
      Self::Displaced(_) => OutcomeKind::Displaced,
      Self::Faulted(_) => OutcomeKind::Faulted,
      Self::Forgotten => OutcomeKind::Forgotten,
      Self::Withdrawn => OutcomeKind::Withdrawn,
      Self::Stranded(_) => OutcomeKind::Stranded,
      Self::Stopped(_) => OutcomeKind::Stopped,
      Self::Dropped => OutcomeKind::Dropped,
    }
  }
}

// By hand, with no bound on `F`: `Faulted` shares its fault, and clones the `Arc`.
impl<F> Clone for Unanswered<F> {
  fn clone(&self) -> Self {
    match self {
      Self::Blamed(loss) => Self::Blamed(loss.clone()),
      Self::Quarantined(loss) => Self::Quarantined(loss.clone()),
      Self::Displaced(displacement) => Self::Displaced(displacement.clone()),
      Self::Faulted(fault) => Self::Faulted(Arc::clone(fault)),
      Self::Forgotten => Self::Forgotten,
      Self::Withdrawn => Self::Withdrawn,
      Self::Stranded(death) => Self::Stranded(death.clone()),
      Self::Stopped(stopping) => Self::Stopped(*stopping),
      Self::Dropped => Self::Dropped,
    }
  }
}

impl Unanswered<Infallible> {
  /// The same outcome, for a claim of any fault: an outcome that no fault was shared in.
  #[allow(dead_code, reason = "used by claim settlement and driver")]
  pub(crate) fn cast<F>(&self) -> Unanswered<F> {
    match self {
      Self::Blamed(loss) => Unanswered::Blamed(loss.clone()),
      Self::Quarantined(loss) => Unanswered::Quarantined(loss.clone()),
      Self::Displaced(displacement) => Unanswered::Displaced(displacement.clone()),
      Self::Faulted(never) => match **never {},
      Self::Forgotten => Unanswered::Forgotten,
      Self::Withdrawn => Unanswered::Withdrawn,
      Self::Stranded(death) => Unanswered::Stranded(death.clone()),
      Self::Stopped(stopping) => Unanswered::Stopped(*stopping),
      Self::Dropped => Unanswered::Dropped,
    }
  }
}

#[cfg(all(test, not(loom)))]
mod tests;
