//! What stands between a stream's queue and its turns: nothing in a keyed team, where a take goes
//! straight to its turn; its window in a pipelined one, where an item is prepared first.
//!
//! It is one word of a stream's [`Entry`](crate::entry::Entry), under the entry's lock, so each of
//! its doors is a part of the hold that calls it. None calls code of a caller's, takes a lock, or
//! drops a value of a caller's: what leaves it is answered.

use core::convert::Infallible;

use crate::{
  Claim, Member, Unanswered,
  after::{Position, Spent},
  entry::Kept,
};

/// What stands between a stream's queue and its turns.
///
/// The entry reads it, and never asks it to do anything: what it answers is a level, read again in
/// each hold, and not an event that one hold could miss.
pub(crate) trait Between: Send + Sized {
  /// What each of a team's streams is given, to make its own of.
  type Plan: Copy + Send + Sync + 'static;

  /// The one of a stream that opens; `first`: it is first in its key's line already.
  fn open(plan: Self::Plan, first: bool) -> Self;

  /// Whether an item of the stream is there for a turn. `queued`: how many its queue holds, and
  /// were counted.
  fn is_ready(&self, queued: usize) -> bool;

  /// Whether the stream asks for a member to prepare an item of it: there is one that is counted,
  /// or one to prepare again, and there is room.
  fn asks(&self, queued: usize) -> bool {
    let _ = queued;
    false
  }

  /// Whether it holds an item, or a take is on its way into it.
  fn holds(&self) -> bool {
    false
  }

  /// Whether `me` has an item of it in its hands, to prepare it.
  fn is_with(&self, me: Member) -> bool {
    let _ = me;
    false
  }

  /// Whether the item at `at`, which is settled now, ends the stream: no item before it is left.
  fn ends(&self, at: Position) -> bool {
    at.last
  }

  /// How many items are prepared, and wait for their turn.
  fn prepared(&self) -> usize {
    0
  }

  /// The stream is first in its key's line now.
  fn promoted(&mut self) {}

  /// The queue holds an item that it did not hold before.
  fn offered(&mut self) {}

  /// The turn over the front has ended, and its claim is settled.
  fn advanced(&mut self) {}
}

/// Nothing stands between: an item goes from its queue straight to its turn.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Straight;

impl Between for Straight {
  type Plan = ();

  fn open((): (), _: bool) -> Self {
    Self
  }

  fn is_ready(&self, queued: usize) -> bool {
    queued > 0
  }
}

/// What a stream's close takes out of what stands between its queue and its turns.
pub(crate) trait Lifts<I, G: Claim>: Between {
  /// The stream was closed with `why`: what rests here comes out, in the stream's order. Each item,
  /// with its claim and the copy of what it is filed under, goes into `into`; and what its
  /// `prepare` made, into `spent`. What a member has in its hands stays there.
  fn lift(&mut self, why: Unanswered<Infallible>, into: &mut Vec<Kept<I, G>>, spent: &mut Spent);
}

impl<I, G: Claim> Lifts<I, G> for Straight {
  fn lift(&mut self, _: Unanswered<Infallible>, _: &mut Vec<Kept<I, G>>, _: &mut Spent) {}
}
