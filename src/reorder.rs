//! The fan-in that keeps each lane's order of arrival.

use core::{
  fmt,
  marker::PhantomData,
  num::{NonZeroU32, NonZeroUsize},
  task::{Context, Poll},
};
#[cfg(test)]
use std::sync::Weak;

use crate::{Downstream, DownstreamClosed, Fate, Parent};
#[cfg(test)]
use lane::Lanes;
use lane::{Gate, Shared, Thrown};

pub(crate) mod lane;
mod ordinals;

/// The order a [`Reorder`] keeps: that in which a lane's items were committed.
#[derive(Debug, Clone, Copy, Default)]
pub struct Arrival;

/// A [`Downstream`] that passes a pooled team's outputs on in the order in which their items were
/// committed, lane by lane.
///
/// Each lane keeps an order of its own: an item's outputs and its
/// [`settled`](Downstream::settled) mark leave only after every earlier item of the same lane has
/// settled and its outputs are out. Over a keyed or a pipelined team, where each stream keeps its
/// own order already, `Reorder` is its inner downstream and orders nothing.
///
/// One `Reorder` belongs to one team, for one launch. Each team counts its items from zero, so a
/// second team over a clone of it, or a second launch over a clone that was kept, finds its first
/// ordinals passed on already: their doors read closed, and their items are given up. Give each
/// team a `Reorder` of its own, over clones of one inner downstream where they share one.
///
/// # Window and memory
///
/// The window passed to [`new`](Self::new) counts from the oldest open ordinal of a lane, itself
/// included: a window of 1 lets the oldest open item alone send while another member holds it. A
/// member waits only on an ordinal held by another member, never on itself and never on an item
/// that is only queued, so a batch larger than the window and a window of 1 still make progress.
/// An item that sends no output never waits at the window, so while one earlier item is slow the
/// `settled` marks of items behind it rest here, each with a clone of its origin, bounded only by
/// the slow item's stall timeout.
///
/// The order clones an item's origin as the first call names the item. Where that clone panics, the
/// others wait on the item as on any other, and its next call clones again. An item that is settled
/// before a clone came is told no [`settled`](Downstream::settled) below, and holds nothing back.
///
/// # Inner failures, stops, and doors
///
/// - The lanes of an order share one flush. So an inner call that never returns stops the team:
///   every member waits at its next emit or at its turn's end, whatever lane it works, and the
///   team's last flush waits too. A lane that waits for room below holds the members in the same
///   way, for as long as it waits. An inner that answers closed closes its lane alone: every
///   `settled` mark of that lane still goes below in order, and the other lanes go on.
/// - An item whose output was refused, lost in a panic of the inner downstream, or let go when its
///   lane closed reads [`Fate::GivenUp`] below, whatever its caller read. An inner call that
///   panics costs the one output it was called for. The team hears of one such panic for each
///   flush that finishes, as a panic of [`poll_flush`](crate::CallbackKind::PollFlush), perhaps on
///   another member's turn: where several were met before one finishes, the first is told and the
///   rest are dropped; at an aborting stop, perhaps none.
/// - By default, a team whose inner downstream panics at every call loses every output one by one
///   and does not end itself, since each output that `Reorder` accepted resets the team's own
///   count of consecutive downstream panics. Use [`with_panic_limit`](Self::with_panic_limit) to
///   close a lane after a run of consecutive inner panics.
/// - After an aborting stop, an item whose caller read [`Outcome::Answered`](crate::Outcome::Answered)
///   may have outputs that never left and a `settled` mark that was never told.
/// - A body that lets go of an emit whose flush was pending leaves that flush to the team, which
///   goes on from it at once. One that keeps the emit without polling it leaves its lane's place
///   in the line below unattended until its next door, its answer, or its turn's end, and for two
///   sample periods at most while the body's task rests. A body that is polled for another reason
///   more often than that keeps it unattended until its next door.
/// - A clone that is dropped while its flush waits wakes whoever polled that flush last. Code that
///   polls a flush itself does so on a clone that it keeps: through a new one at each poll, it
///   would wake itself each time.
/// - An item that is told no `settled` ([`Downstream`] names the kinds) holds back what stands
///   behind it until the end, where it is let go. [`begun`](Downstream::begun) and
///   [`requeued`](Downstream::requeued) go below at once, so they may arrive before an earlier
///   item's outputs.
/// - A tail leaves after its parent's `settled`: a tail that a panic costs changes no fate.
/// - An order drops what it is done with where it is flushed: on a member, or on the team's
///   flusher. At the end of a team, what it still holds is dropped with its last clone, which may
///   be on the supervisor's own task; a panic of such a drop is told to nobody. So the drop of an
///   origin or of an output that goes through an order must not block.
///
/// The inner downstream and its values are [caller code](crate#caller-code).
pub struct Reorder<S, Origin, O, Q = Arrival> {
  inner: S,
  shared: Shared<S, Origin, O>,
  order: PhantomData<fn() -> Q>,
}

// The bound carries the inference from `S`, and `Q` is fixed to `Arrival` since a default type
// parameter is not inferred in an expression.
impl<S, Origin, O> Reorder<S, Origin, O>
where
  S: Downstream<Origin, O>,
{
  /// Orders what goes into `inner` in [`Arrival`] order, letting a member send for the `window`
  /// ordinals from the oldest open one of a lane on, itself included, while another member holds
  /// that one.
  ///
  /// # Examples
  ///
  /// An edge with one concrete `Downstream<FrameId, Frame>` fixes both types by itself:
  ///
  /// ```
  /// use core::{
  ///   num::NonZeroUsize,
  ///   task::{Context, Poll},
  /// };
  /// use resident::{Downstream, DownstreamClosed, Parent, Reorder};
  ///
  /// #[derive(Clone, Copy)]
  /// struct FrameId;
  /// struct Frame;
  ///
  /// #[derive(Clone)]
  /// struct Edge;
  ///
  /// impl Downstream<FrameId, Frame> for Edge {
  ///   fn poll_ready(
  ///     &mut self,
  ///     _: &mut Context<'_>,
  ///     _: Parent<'_, FrameId>,
  ///   ) -> Poll<Result<(), DownstreamClosed<()>>> {
  ///     Poll::Ready(Ok(()))
  ///   }
  ///
  ///   fn send(&mut self, _: Parent<'_, FrameId>, _: Frame) -> Result<(), DownstreamClosed<Frame>> {
  ///     Ok(())
  ///   }
  /// }
  ///
  /// let window = NonZeroUsize::new(8).unwrap();
  /// let ordered = Reorder::new(window, Edge);
  /// # drop(ordered);
  /// ```
  ///
  /// An edge generic over its origin takes the origin from the team it is handed to:
  ///
  /// ```
  /// use core::{
  ///   convert::Infallible,
  ///   num::NonZeroUsize,
  ///   task::{Context, Poll},
  /// };
  /// use resident::{
  ///   Build, Claim, Downstream, DownstreamClosed, Fault, Member, Outcome, Parent, Parts, Priority,
  ///   Reorder, Staffed, Turn, Unbuilt, Work, pooled, runtime::RuntimeLite,
  /// };
  ///
  /// #[derive(Clone, Copy)]
  /// struct FrameId;
  /// struct Frame;
  /// struct Reply(FrameId);
  ///
  /// impl Claim for Reply {
  ///   type Answer = ();
  ///   type Fault = &'static str;
  ///   type Origin = FrameId;
  ///
  ///   fn origin(&self) -> FrameId {
  ///     self.0
  ///   }
  ///
  ///   fn is_withdrawn(&self) -> bool {
  ///     false
  ///   }
  ///
  ///   fn settle(self, _: Outcome<(), &'static str>) {}
  /// }
  ///
  /// #[derive(Clone)]
  /// struct Edge;
  ///
  /// impl<Origin> Downstream<Origin, Frame> for Edge {
  ///   fn poll_ready(
  ///     &mut self,
  ///     _: &mut Context<'_>,
  ///     _: Parent<'_, Origin>,
  ///   ) -> Poll<Result<(), DownstreamClosed<()>>> {
  ///     Poll::Ready(Ok(()))
  ///   }
  ///
  ///   fn send(&mut self, _: Parent<'_, Origin>, _: Frame) -> Result<(), DownstreamClosed<Frame>> {
  ///     Ok(())
  ///   }
  /// }
  ///
  /// struct Maker;
  /// struct Worker;
  ///
  /// impl Build for Maker {
  ///   type State = Worker;
  ///   type Error = Infallible;
  ///
  ///   fn build(&self, _: Member) -> Result<Worker, Unbuilt<Infallible>> {
  ///     Ok(Worker)
  ///   }
  /// }
  ///
  /// impl Work for Worker {
  ///   type Item = u64;
  ///   type Output = Frame;
  ///   type Answer = ();
  ///   type Fault = &'static str;
  ///   type Stream = ();
  ///
  ///   fn work(&mut self, _: &mut (), turn: &mut Turn<'_, Self>) -> Result<(), Fault<&'static str>> {
  ///     let _ = turn.emit(0, Frame);
  ///     Ok(())
  ///   }
  /// }
  ///
  /// async fn wire<R: RuntimeLite>(runtime: R, resolved: pooled::Resolved<Priority>) {
  ///   let window = NonZeroUsize::new(8).unwrap();
  ///   let ordered = Reorder::new(window, Edge);
  ///   let launched: Result<Staffed<pooled::Producer<u64, Reply, Priority>>, _> =
  ///     pooled::threads(runtime, resolved, Parts::new(Maker, ordered, ())).await;
  ///   drop(launched);
  /// }
  /// ```
  ///
  /// Constructed apart from a team, a generic edge names the origin explicitly:
  ///
  /// ```
  /// use core::{
  ///   num::NonZeroUsize,
  ///   task::{Context, Poll},
  /// };
  /// use resident::{Downstream, DownstreamClosed, Parent, Reorder};
  ///
  /// #[derive(Clone, Copy)]
  /// struct FrameId;
  /// struct Frame;
  ///
  /// #[derive(Clone)]
  /// struct Edge;
  ///
  /// impl<Origin> Downstream<Origin, Frame> for Edge {
  ///   fn poll_ready(
  ///     &mut self,
  ///     _: &mut Context<'_>,
  ///     _: Parent<'_, Origin>,
  ///   ) -> Poll<Result<(), DownstreamClosed<()>>> {
  ///     Poll::Ready(Ok(()))
  ///   }
  ///
  ///   fn send(&mut self, _: Parent<'_, Origin>, _: Frame) -> Result<(), DownstreamClosed<Frame>> {
  ///     Ok(())
  ///   }
  /// }
  ///
  /// let window = NonZeroUsize::new(8).unwrap();
  /// let ordered = Reorder::<_, FrameId, _>::new(window, Edge);
  /// # drop(ordered);
  /// ```
  pub fn new(window: NonZeroUsize, inner: S) -> Self {
    Self {
      inner,
      shared: Shared::new(window),
      order: PhantomData,
    }
  }
}

#[cfg(test)]
impl<S, Origin, O, Q> Reorder<S, Origin, O, Q> {
  /// What the clones share, held weakly: a strong handle would keep the lanes' inners alive.
  pub(crate) fn lanes(&self) -> Weak<Lanes<S, Origin, O>> {
    self.shared.downgrade()
  }

  /// How many places of waits the lanes hold now, for every clone.
  pub(crate) fn waiters(&self) -> usize {
    self.shared.waiters()
  }
}

impl<S, Origin, O, Q> Reorder<S, Origin, O, Q> {
  /// Sets how many panics of the inner downstream in a row close a lane, or `None` for no limit.
  ///
  /// The limit is the order's, and one for every clone: calling this on any clone, at any time,
  /// sets it for all clones and for lanes that are open already, from the next flush on: one that
  /// is running keeps the limit it read. Each lane counts its own run of consecutive panics, reset
  /// by an output whose inner `send` returns `Ok`.
  #[must_use]
  pub fn with_panic_limit(self, panic_limit: Option<NonZeroU32>) -> Self {
    self.shared.set_panic_limit(panic_limit);
    self
  }
}

// By hand: a clone needs nothing of `Origin`, `O` or `Q`.
impl<S: Clone, Origin, O, Q> Clone for Reorder<S, Origin, O, Q> {
  fn clone(&self) -> Self {
    Self {
      inner: self.inner.clone(),
      shared: self.shared.clone(),
      order: PhantomData,
    }
  }
}

impl<S, Origin, O, Q> fmt::Debug for Reorder<S, Origin, O, Q> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let panic_limit = self.shared.panic_limit();
    f.debug_struct("Reorder")
      .field("window", &self.shared.window())
      .field("panic_limit", &panic_limit)
      .finish_non_exhaustive()
  }
}

impl<S, Origin, O> Downstream<Origin, O> for Reorder<S, Origin, O>
where
  S: Downstream<Origin, O>,
  Origin: Clone + Send + 'static,
  O: Send + 'static,
{
  fn poll_ready(
    &mut self,
    cx: &mut Context<'_>,
    parent: Parent<'_, Origin>,
  ) -> Poll<Result<(), DownstreamClosed<()>>> {
    let (by, streamed) = parent.turn();
    if streamed {
      return self.inner.poll_ready(cx, parent);
    }
    match self.shared.gate(
      parent.lane_index(),
      parent.ordinal(),
      parent.is_tail(),
      by,
      parent.origin(),
      cx,
    ) {
      Gate::Open => Poll::Ready(Ok(())),
      Gate::Wait => Poll::Pending,
      Gate::Closed => Poll::Ready(Err(DownstreamClosed::new(()))),
    }
  }

  fn send(&mut self, parent: Parent<'_, Origin>, output: O) -> Result<(), DownstreamClosed<O>> {
    let (by, streamed) = parent.turn();
    if streamed {
      return self.inner.send(parent, output);
    }
    self
      .shared
      .send(
        parent.lane_index(),
        parent.ordinal(),
        parent.is_tail(),
        by,
        output,
        parent.origin(),
      )
      .map_err(DownstreamClosed::new)
  }

  fn begun(&mut self, parent: Parent<'_, Origin>) {
    let (by, streamed) = parent.turn();
    if streamed {
      return self.inner.begun(parent);
    }
    let mut thrown = Thrown::new();
    thrown.catch(|| {
      self
        .shared
        .begun(parent.lane_index(), parent.ordinal(), by, parent.origin());
    });
    thrown.catch(|| self.inner.begun(parent));
    thrown.finish();
  }

  fn requeued(&mut self, parent: Parent<'_, Origin>) {
    let (_, streamed) = parent.turn();
    if streamed {
      return self.inner.requeued(parent);
    }
    let mut thrown = Thrown::new();
    thrown.catch(|| {
      self
        .shared
        .requeued(parent.lane_index(), parent.ordinal(), parent.origin());
    });
    thrown.catch(|| self.inner.requeued(parent));
    thrown.finish();
  }

  fn settled(&mut self, parent: Parent<'_, Origin>, fate: Fate) {
    let (_, streamed) = parent.turn();
    if streamed {
      return self.inner.settled(parent, fate);
    }
    self
      .shared
      .settled(parent.lane_index(), parent.ordinal(), fate, parent.origin());
  }

  fn ended(&mut self, parent: Parent<'_, Origin>, fate: Fate) {
    self.inner.ended(parent, fate);
  }

  fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<()> {
    self.shared.poll_flush(cx, &mut self.inner)
  }
}

#[cfg(all(test, not(loom)))]
mod tests;
