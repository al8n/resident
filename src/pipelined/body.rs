//! The body of a pipelined team: what a member's state does with one item, in two stages.

use core::future::Future;

use super::{AsyncTurn, Turn};
use crate::{AsyncTail, Fault, Fingerprint, Tail};

/// The contract of a body whose work on an item has two stages, on a resident thread: one that
/// needs nothing of the item's stream, and one that needs the stream's state.
///
/// [`prepare`](Self::prepare) is the first. Any free member of a
/// [pipelined team](crate::pipelined::threads) runs it, and several run it side by side, for items of
/// one stream too. [`advance`](Self::advance) is the second. The stream's owner runs it, one item at
/// a time, in the stream's order, over what `prepare` made. So one stream keeps several members
/// busy, and its items are still answered in their order. What that gains is bounded by `advance`:
/// where it takes a third of an item's time, a stream is worked three times as fast at most.
///
/// `Self` is the state that a [`Build`](crate::Build) builds, on the member's own thread. Each
/// member has one, for both stages, and makes one call at a time.
///
/// A body that measures the chunks of a text side by side, and answers where each begins:
///
/// ```
/// use core::convert::Infallible;
///
/// use resident::{Fault, Pipelined, pipelined};
///
/// struct Measure;
///
/// impl Pipelined for Measure {
///   type Item = String;
///   type Output = Infallible;
///   type Answer = usize;
///   type Fault = &'static str;
///   type Stream = usize;
///   type Prepared = usize;
///
///   fn prepare(&mut self, chunk: &String) -> Result<usize, Fault<&'static str>> {
///     Ok(chunk.chars().count())
///   }
///
///   fn advance(
///     &mut self,
///     begins: &mut usize,
///     length: Result<usize, &'static str>,
///     turn: &mut pipelined::Turn<'_, Self>,
///   ) -> Result<(), Fault<&'static str>> {
///     let length = length.map_err(Fault::Recoverable)?;
///     let _ = turn.answer(*begins);
///     *begins += length;
///     Ok(())
///   }
/// }
/// ```
///
/// # What a failure costs
///
/// - **An item is refused before its `prepare`,** since its caller let go of it, or its content is
///   quarantined: its stream is given up, as in a keyed team. But items before it may stand prepared
///   by then, and not advanced yet: they read that cause too, where a keyed team would have worked
///   them. They are one less than the window at most.
/// - **`prepare` answers [`Fault::Recoverable`]:** nothing is lost. The item's `advance` is given
///   the fault in its turn, and says what the item reads, and what the failure means for the items
///   after it.
/// - **`prepare` answers [`Fault::Fatal`]:** the state is built again. The item is prepared once
///   more, by a member that stands. A second time it reads
///   [`Displaced`](crate::Unanswered::Displaced), and its stream is given up.
/// - **`prepare` panics, or is silent past the stall timeout:** the item reads
///   [`Blamed`](crate::Unanswered::Blamed), and its stream is given up, since it has missed an item.
/// - **`advance`** fails as [`Work::work`](crate::Work::work) does in a keyed team. A lost call ends
///   the stream.
///
/// A stream that is given up settles whatever its queue and its window still hold, by name. An item
/// whose `prepare` is running then is settled, by that name, once the call returns. What was prepared
/// is let go, and never advanced. A member's losses in a row are counted for each stage on its own: a
/// `prepare` that returns forgives no loss of an `advance`.
///
/// A body, its drop, the drop of what it is lent, and that of what it makes are
/// [caller code](crate#caller-code).
pub trait Pipelined {
  /// What a turn lends the body. It is lent, and never given.
  type Item;
  /// What the body sends downstream, under the item that made it.
  type Output;
  /// What settles one item: the body's own word.
  type Answer;
  /// A failure that is not one item's.
  type Fault;
  /// What one stream keeps between its items.
  type Stream: Default;
  /// What [`prepare`](Self::prepare) makes of one item: the one thing that goes from one member to
  /// another.
  ///
  /// It is plain data, and bound to no member: no handle into the model, the cache or the session of
  /// the member that made it. `Send` cannot say that, so the body must see to it. For each stream
  /// the team keeps as many of them as its [`window`](crate::pipelined::Options::with_window) has
  /// room for, at most.
  type Prepared: Send;

  /// Makes of `item` what its [`advance`](Self::advance) needs. Any member may be asked, and it is
  /// handed no state of the stream's, and no door: it answers nothing, sends nothing and asks no
  /// other team.
  ///
  /// The item is worked as it was taken: a caller that lets go of it from here on is told to its
  /// `advance`, by [`is_withdrawn`](Turn::is_withdrawn).
  ///
  /// # Errors
  ///
  /// [`Fault::Recoverable`]: this item's `prepare` failed, and the state stands. `advance` is given
  /// the fault.
  ///
  /// [`Fault::Fatal`]: the state is broken. It is built again, under the supervision rule, and the
  /// item is prepared once more.
  fn prepare(&mut self, item: &Self::Item) -> Result<Self::Prepared, Fault<Self::Fault>>;

  /// Works the item that `turn` lends, with its stream's state. `prepared` is what its
  /// [`prepare`](Self::prepare) made, or the fault that it failed with. The team calls it for each
  /// item of a stream in the stream's order, one after the other.
  ///
  /// # Errors
  ///
  /// As [`Work::work`](crate::Work::work)'s.
  fn advance(
    &mut self,
    stream: &mut Self::Stream,
    prepared: Result<Self::Prepared, Self::Fault>,
    turn: &mut Turn<'_, Self>,
  ) -> Result<(), Fault<Self::Fault>>;

  /// What `item` asks, as content: the caller's own digest of it, as
  /// [`Work::fingerprint`](crate::Work::fingerprint) says. It is read once, before the item's first
  /// `prepare`. `None` quarantines nothing.
  fn fingerprint(item: &Self::Item) -> Option<Fingerprint> {
    let _ = item;
    None
  }

  /// The hook at a graceful stop, for the output that a stream's state still holds back: once for
  /// each stream that is still open and had an item advanced, as
  /// [`Work::finish`](crate::Work::finish) says. An item that was prepared as the stop began is
  /// advanced before it.
  fn finish(&mut self, stream: &mut Self::Stream, tail: &mut Tail<'_, Self::Output>) {
    let _ = (stream, tail);
  }
}

/// The contract of [`Pipelined`], awaited: the body of a pipelined team's task member. One call at a
/// time for each member.
///
/// It is for a `prepare` that waits for another party, such as a remote service: `advance` then puts
/// the answers together in the stream's order. What a failure costs is what [`Pipelined`] says, but
/// for one thing: a member that is silent past the stall timeout is cancelled, and its state is
/// built again.
///
/// A body that computes without awaiting holds its runtime's worker: such work belongs on resident
/// threads, under [`Pipelined`].
///
/// A body, its calls' futures, their drops, the drop of what it is lent, and that of what it makes
/// are [caller code](crate#caller-code).
pub trait AsyncPipelined {
  /// What a turn lends the body. It is lent, and never given.
  type Item;
  /// What the body sends downstream, under the item that made it.
  type Output;
  /// What settles one item: the body's own word.
  type Answer;
  /// A failure that is not one item's.
  type Fault;
  /// What one stream keeps between its items.
  type Stream: Default;
  /// What [`prepare`](Self::prepare) makes of one item: plain data, as [`Pipelined::Prepared`] is.
  type Prepared: Send;

  /// Makes of `item` what its [`advance`](Self::advance) needs, as [`Pipelined::prepare`] does.
  ///
  /// It has no door, so all of its time is the member's own silence, a remote party's answer
  /// included. Past the stall timeout the item reads [`Blamed`](crate::Unanswered::Blamed), and its
  /// stream is given up. So a call that waits for another party carries a limit of its own, below
  /// that timeout, and answers [`Fault::Recoverable`] when it passes: that costs this item alone.
  ///
  /// # Errors
  ///
  /// As [`Pipelined::prepare`]'s.
  fn prepare(
    &mut self,
    item: &Self::Item,
  ) -> impl Future<Output = Result<Self::Prepared, Fault<Self::Fault>>> + Send;

  /// Works the item that `turn` lends, with its stream's state, as [`Pipelined::advance`] does.
  ///
  /// # Errors
  ///
  /// As [`Work::work`](crate::Work::work)'s.
  fn advance(
    &mut self,
    stream: &mut Self::Stream,
    prepared: Result<Self::Prepared, Self::Fault>,
    turn: &mut AsyncTurn<'_, Self>,
  ) -> impl Future<Output = Result<(), Fault<Self::Fault>>> + Send;

  /// What `item` asks, as content: the caller's own digest of it, as
  /// [`Work::fingerprint`](crate::Work::fingerprint) says. It is read once, before the item's first
  /// `prepare`. `None` quarantines nothing.
  fn fingerprint(item: &Self::Item) -> Option<Fingerprint> {
    let _ = item;
    None
  }

  /// The hook at a graceful stop, awaited, as [`Pipelined::finish`] says. One that awaits a future
  /// of its own holds [`AsyncTail::stopping`] beside it.
  fn finish(
    &mut self,
    stream: &mut Self::Stream,
    tail: &mut AsyncTail<'_, Self::Output>,
  ) -> impl Future<Output = ()> + Send {
    let _ = (stream, tail);
    core::future::ready(())
  }
}
