//! What happened to one item.

use std::sync::Arc;

use crate::{Death, Loss, Stopping};

/// What happened to one item: its claim is settled with exactly one.
#[derive(Debug)]
pub enum Outcome<A, F> {
  /// The body answered it.
  Answered(A),
  /// The body did not, and this is why.
  Unanswered(Unanswered<F>),
}

/// Why the body did not answer an item. Each way is named for what happened to the item.
#[derive(Debug)]
#[non_exhaustive]
pub enum Unanswered<F> {
  /// It was the one item in hand when its member's state was lost, in a turn.
  Blamed(Loss),
  /// Its fingerprint was blamed before: it was refused with no call.
  Quarantined(Loss),
  /// It was let go with a member's state or a stream's end. Nothing is known against it.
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
#[derive(Debug)]
#[non_exhaustive]
pub enum Displacement {
  /// A state was lost: its member's, or the one that held an earlier item of its stream.
  Lost(Loss),
  /// An earlier item of its stream was withdrawn before its work.
  Withdrawn,
  /// An earlier item of its stream was quarantined.
  Quarantined(Loss),
  /// Its stream's scope was released while it was queued.
  Released,
  /// It was sent after its stream's end.
  Ended,
  /// A later scope of its key had opened.
  Superseded,
  /// Its stream was refused at `max_streams`.
  Capped,
  /// Its stream could not be opened: its queue or its state could not be made.
  Unopened,
}
