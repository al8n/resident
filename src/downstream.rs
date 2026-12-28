//! Where a member's outputs go.

use core::{
  convert::Infallible,
  fmt,
  task::{Context, Poll},
};

use crate::{Member, OutcomeKind, entry::Position};

/// Where a member's outputs go: one clone for each generation that serves.
///
/// No door blocks, and neither does `clone` or a clone's drop. A clone starts with nothing
/// pending. An output that [`send`](Self::send) took is never one clone's alone: a clone that is
/// dropped while another lives loses none of them.
///
/// A clone that rested with a member is dropped on the team's supervisor's task, where the team
/// passes its wait on, takes that member out of service, or finishes: the room that it holds goes
/// on there, and waits for no other thread. So a clone's drop that blocks holds up every decision
/// of the team.
///
/// The team drops its last clone of a downstream only after every call on any clone has returned.
/// These kinds of item, and no other, are told no [`settled`](Self::settled):
///
/// - one whose member is still inside this downstream's own code when the team's last flush is
///   made;
/// - one whose member held the item's claim when the team gave that member up, and came back after
///   the team's last flush;
/// - at an aborting stop, which makes no last flush, one whose `settled` the team still owed when
///   the stop finished;
/// - one whose `settled` the team's flusher owed, where every `clone` made for the flusher
///   panicked, the one for the last flush too;
/// - one of a stream that a producer's call was still closing as a stop that waits for no stream
///   made its last flush, or finished with none: an aborting stop, or a graceful one whose team
///   lost its last member, or had none. The item is settled all the same, by the finish, or by
///   that call on its own thread.
///
/// At its producer's end, an item that has a mark or an output and no `settled` was given up, or,
/// at such a stop, had its `settled` owed still.
///
/// Every call here, a clone and a clone's drop are [caller code](crate#caller-code).
pub trait Downstream<Origin, O>: Clone + Send + 'static {
  /// Whether one output filed under `parent` can be sent without waiting.
  ///
  /// `Pending`: what it has taken so far rests in `self`, and `cx`'s waker is woken when it can go
  /// on. The next call goes on from there, with the same `parent`. Dropping `self` lets go of what
  /// it took. It is drivable by any waker, on any thread.
  ///
  /// A panic here is caught, and told to the observer: the item it was called for is given up, and
  /// nobody is blamed; this clone is let go, and the member's next door goes through a fresh one.
  ///
  /// # Errors
  ///
  /// [`DownstreamClosed`], where the downstream takes nothing more in for the lane of `parent`
  /// ([`Parent::lane_index`]). It is said of that lane, and not of the item nor of its stream:
  /// this member sends nothing more in that lane until it is built again. Its other lanes go on,
  /// so this door may be called again, for a `parent` of another lane. A closed answer ends the
  /// call: nothing that it took for `parent` rests in `self` after it, and the next call may name
  /// any parent. A downstream that took its whole queue away answers so for each lane that it is
  /// asked for.
  fn poll_ready(
    &mut self,
    cx: &mut Context<'_>,
    parent: Parent<'_, Origin>,
  ) -> Poll<Result<(), DownstreamClosed<()>>>;

  /// Sends `output`, filed under `parent`. It never waits: `poll_ready` answered `Ready` for
  /// `parent` just before, with no call between.
  ///
  /// A panic here is caught, and told to the observer: the output counts as sent, the item it was
  /// called for is given up, and nobody is blamed; this clone is let go, and the member's next
  /// door goes through a fresh one. So an output that a send took before it panicked is sent at
  /// most once.
  ///
  /// # Errors
  ///
  /// [`DownstreamClosed`], with `output`, where the downstream takes nothing more in for the lane
  /// of `parent`: as `poll_ready` says it, and to the same effect. What `poll_ready` took for this
  /// output is let go, or serves this clone's next send: the next call may name any parent.
  fn send(&mut self, parent: Parent<'_, Origin>, output: O) -> Result<(), DownstreamClosed<O>>;

  /// The item `parent` names is in a member's hands now.
  ///
  /// A panic here is caught, and told to the observer; the member goes on.
  fn begun(&mut self, parent: Parent<'_, Origin>) {
    let _ = parent;
  }

  /// The item left those hands unsettled, and waits to be taken again.
  ///
  /// A panic here is caught, and told to the observer; the member goes on.
  fn requeued(&mut self, parent: Parent<'_, Origin>) {
    let _ = parent;
  }

  /// The item emits nothing more, and `fate` says what became of it: [`Fate::Whole`], or
  /// [`Fate::GivenUp`] with the name of the outcome its claim read.
  ///
  /// It is told once for an item, after its claim was settled, and after every output and every
  /// other mark of that item, except for the kinds of item named on [`Downstream`].
  ///
  /// A panic here is caught, and told to the observer; the member goes on.
  fn settled(&mut self, parent: Parent<'_, Origin>, fate: Fate) {
    let _ = (parent, fate);
  }

  /// A stream emits nothing more, and `fate` says what became of it: [`Fate::Whole`], where its
  /// last item was answered and none of its items went unanswered, or [`Fate::GivenUp`].
  ///
  /// It is told once for a stream, after the last [`settled`](Self::settled) of the stream's
  /// items. `parent` is the stream's last item that was in a turn; where none was, it is one of the
  /// stream's items, and which one is not fixed.
  ///
  /// A stream of which no item was settled is told nothing here, and neither is one of which an
  /// item is told no `settled`. At its producer's end, a stream that has a mark and no `ended`
  /// reads as given up.
  ///
  /// A panic here is caught, and told to the observer as a [`Mark`](crate::CallbackKind::Mark); the
  /// member goes on.
  fn ended(&mut self, parent: Parent<'_, Origin>, fate: Fate) {
    let _ = (parent, fate);
  }

  /// Moves on whatever is ready to go.
  ///
  /// `Pending`: it has taken nothing out that it did not send, and the waker of this clone's last
  /// poll is woken when it can go on. What it waits on is the downstream's, and not one clone's:
  /// any clone's next poll goes on from it. So that wake is owed also where this clone is dropped
  /// first, at its drop or when the wait ends.
  fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<()> {
    let _ = cx;
    Poll::Ready(())
  }
}

/// A team that only replies: it sends nothing downstream, since no output can be made.
impl<Origin> Downstream<Origin, Infallible> for () {
  fn poll_ready(
    &mut self,
    _: &mut Context<'_>,
    _: Parent<'_, Origin>,
  ) -> Poll<Result<(), DownstreamClosed<()>>> {
    Poll::Ready(Ok(()))
  }

  fn send(
    &mut self,
    _: Parent<'_, Origin>,
    output: Infallible,
  ) -> Result<(), DownstreamClosed<Infallible>> {
    match output {}
  }
}

/// What became of an item, as the node below is told it with the item's
/// [`settled`](Downstream::settled) mark; or of a stream, with its [`ended`](Downstream::ended).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, vitrina::View)]
#[view(view = none, skip(is), unwrap, try_unwrap)]
#[non_exhaustive]
pub enum Fate {
  /// The body answered the item, and every output it made of the item went below.
  Whole,
  /// The item was given up. This is the name of the outcome its claim read, which is never
  /// [`OutcomeKind::Answered`].
  GivenUp(OutcomeKind),
}

impl Fate {
  /// Whether the item is whole.
  pub const fn is_whole(self) -> bool {
    matches!(self, Self::Whole)
  }

  /// Whether the item was given up.
  pub const fn is_given_up(self) -> bool {
    matches!(self, Self::GivenUp(_))
  }

  /// The fate of an item whose claim reads `kind`: `Answered` is whole, and every other name is
  /// given up.
  #[allow(dead_code, reason = "used by claim settlement and marks")]
  pub(crate) const fn of(kind: OutcomeKind) -> Self {
    match kind {
      OutcomeKind::Answered => Self::Whole,
      OutcomeKind::Blamed
      | OutcomeKind::Quarantined
      | OutcomeKind::Displaced
      | OutcomeKind::Faulted
      | OutcomeKind::Forgotten
      | OutcomeKind::Withdrawn
      | OutcomeKind::Stranded
      | OutcomeKind::Stopped
      | OutcomeKind::Dropped => Self::GivenUp(kind),
    }
  }
}

/// The item an output was made from: its origin, its lane, its ordinal in that lane, and whether
/// it ends its stream.
#[derive(Debug)]
pub struct Parent<'a, Origin> {
  origin: &'a Origin,
  lane: usize,
  ordinal: u64,
  last: bool,
  tail: bool,
  /// The member in whose turn it is told, where it is told in one.
  by: Option<Member>,
  /// Whether the item has a stream.
  streamed: bool,
}

impl<'a, Origin> Parent<'a, Origin> {
  /// What the item's claim files its outputs under.
  pub const fn origin(&self) -> &'a Origin {
    self.origin
  }

  /// The index of the item's lane, in the order of its vocabulary.
  pub const fn lane_index(&self) -> usize {
    self.lane
  }

  /// The item's ordinal in its lane: the order it was committed in. In a keyed team, its place in
  /// its stream.
  pub const fn ordinal(&self) -> u64 {
    self.ordinal
  }

  /// Whether the item ends its stream.
  pub const fn is_last(&self) -> bool {
    self.last
  }

  /// Whether the output is sent from a [`finish`](crate::Work::finish), after the stream's last
  /// item.
  pub const fn is_tail(&self) -> bool {
    self.tail
  }

  /// The parent `ordinal` of `lane`, filed under `origin`. It keeps the lane's index: a lane
  /// names no place past its vocabulary's end.
  #[allow(dead_code, reason = "used by unit tests")]
  pub(crate) fn new<L: fairlane::Lane>(
    origin: &'a Origin,
    lane: L,
    ordinal: u64,
    last: bool,
    tail: bool,
  ) -> Self {
    Self {
      origin,
      lane: lane.index(),
      ordinal,
      last,
      tail,
      by: None,
      streamed: false,
    }
  }

  /// The parent an item's claim files its outputs under: `first` is where the item was first
  /// received, and `by` the member in whose turn it is told, where it is told in one. It is no
  /// tail.
  #[allow(dead_code, reason = "used by member doors, flusher, and driver")]
  pub(crate) const fn filed(origin: &'a Origin, first: Position, by: Option<Member>) -> Self {
    Self {
      origin,
      lane: first.lane,
      ordinal: first.ordinal,
      last: first.last,
      tail: false,
      by,
      streamed: first.streamed,
    }
  }

  /// The same parent, marked as a tail sent after the stream's last item.
  pub(crate) const fn after_the_last(mut self) -> Self {
    self.tail = true;
    self
  }
}

impl<Origin> Parent<'_, Origin> {
  /// The member in whose turn it is told, where it is told in one; and whether the item has a
  /// stream.
  pub(crate) const fn turn(&self) -> (Option<Member>, bool) {
    (self.by, self.streamed)
  }
}

// By hand: a parent holds its origin by reference, so it is `Copy` whatever the origin is.
impl<Origin> Clone for Parent<'_, Origin> {
  fn clone(&self) -> Self {
    *self
  }
}

impl<Origin> Copy for Parent<'_, Origin> {}

/// The downstream takes nothing more in for the item's lane: the output that was not sent, handed
/// back.
///
/// A downstream's [`poll_ready`](Downstream::poll_ready) answers `Err(DownstreamClosed::new(()))`,
/// and its [`send`](Downstream::send) answers `Err(DownstreamClosed::new(output))`.
#[derive(vitrina::View)]
#[view(view = none, new(const), get(by = ref, const))]
pub struct DownstreamClosed<O>(
  /// The output that was not sent.
  #[view(into)]
  O,
);

impl From<fairlane::Closed> for DownstreamClosed<()> {
  fn from(_: fairlane::Closed) -> Self {
    Self(())
  }
}

impl<O> fmt::Debug for DownstreamClosed<O> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("DownstreamClosed").finish_non_exhaustive()
  }
}

impl<O> fmt::Display for DownstreamClosed<O> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("the downstream is closed")
  }
}

impl<O> std::error::Error for DownstreamClosed<O> {}

#[cfg(test)]
mod tests;
