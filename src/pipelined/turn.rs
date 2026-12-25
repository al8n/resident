//! One item's doors in `advance`.

use core::{fmt, slice, task::Waker};

use crate::{
  AlreadySettled, Calls, EmitError, Pipelined, RequestError, Service,
  park::MemberWaker,
  work::{Doors, TurnDoors},
};

/// One item of a stream, lent to [`Pipelined::advance`]: the item, and the doors through which the
/// body answers it, emits what it makes, and asks another team.
///
/// It is a [`Turn`](crate::Turn) over one item, so no door of it takes a position.
///
/// A turn is `Send` where its item is `Sync`, so a body may move its `&mut Turn` to another thread;
/// it is never `Sync`, so no two threads use its doors at once.
pub struct Turn<'t, W: Pipelined + ?Sized> {
  item: &'t W::Item,
  inner: TurnDoors<'t, W::Item, W::Output, W::Answer>,
  member: &'t MemberWaker,
  waker: &'t Waker,
}

impl<'t, W: Pipelined + ?Sized> Turn<'t, W> {
  /// The turn that lends `item` through `doors`, parking on `member` and polling with `waker`.
  /// `last`: it ends its stream.
  pub(crate) fn new(
    item: &'t W::Item,
    last: bool,
    doors: &'t mut (dyn Doors<W::Output, W::Answer> + Send),
    member: &'t MemberWaker,
    waker: &'t Waker,
  ) -> Self {
    Self {
      item,
      inner: TurnDoors::new(slice::from_ref(item), last, doors),
      member,
      waker,
    }
  }

  /// The item. It outlives a borrow of the turn.
  pub fn item(&self) -> &'t W::Item {
    self.item
  }

  /// Whether the item is settled, and not by the body's answer: the team gave it up.
  ///
  /// A body that holds an outside effect for the item reads this before it commits.
  pub fn is_given_up(&self) -> bool {
    self.inner.is_given_up(0)
  }

  /// Whether the item's caller let go of it since it was received. `false` once the item is
  /// settled.
  pub fn is_withdrawn(&self) -> bool {
    self.inner.is_withdrawn(0)
  }

  /// Whether the item ends its stream.
  pub fn is_last(&self) -> bool {
    self.inner.is_last(0)
  }

  /// Whether an aborting stop has begun, or this member was taken out of service.
  pub fn is_stopping(&self) -> bool {
    self.inner.is_stopping()
  }

  /// Sends `output` downstream, filed under the item.
  ///
  /// Waits for room below, and then for the flush; an aborting stop ends either wait; it parks
  /// whichever thread calls it. `Ok(())` says that the output went below. Where the team gave the
  /// item up while its flush was pending, `Ok(())` stands beside that, and
  /// [`is_given_up`](Self::is_given_up) says so.
  ///
  /// # Errors
  ///
  /// As [`Turn::emit`](crate::Turn::emit)'s, with `output` handed back.
  pub fn emit(&mut self, output: W::Output) -> Result<(), EmitError<W::Output>> {
    self.inner.emit(0, output, self.member, self.waker)
  }

  /// Asks service `K` on `lane` with `request`, as [`Turn::request`](crate::Turn::request) does:
  /// it waits for room in the service's lane, and then for its reply; and parks whichever thread
  /// calls it.
  ///
  /// The wait counts as the service's time, not this member's stall time. Teams must not form a
  /// request cycle.
  ///
  /// # Errors
  ///
  /// As [`Turn::request`](crate::Turn::request)'s.
  #[expect(
    clippy::result_large_err,
    reason = "the error variant carries the public RequestError type"
  )]
  pub fn request<K: Service>(
    &mut self,
    service: K,
    lane: K::Lane,
    request: K::Request,
  ) -> Result<K::Response, RequestError<K::Error, K::Fault>>
  where
    W: Calls<K>,
  {
    let _ = service;
    self
      .inner
      .request::<K>(lane, request, self.member, self.waker)
  }

  /// Settles the item with the body's own word, at once. An item is answered once.
  ///
  /// # Errors
  ///
  /// [`AlreadySettled`], with `answer` handed back, where the item was settled before: by an
  /// earlier answer, or by the team, which gave it up. Nothing is settled again.
  pub fn answer(&mut self, answer: W::Answer) -> Result<(), AlreadySettled<W::Answer>> {
    self.inner.answer(0, answer)
  }

  /// Gives this item's stream up, as [`Turn::give_up_stream`](crate::Turn::give_up_stream) does:
  /// what its queue and its window hold reads
  /// [`Displaced`](crate::Unanswered::Displaced) at the end of this turn, with nothing more of it
  /// advanced. The item in hand keeps its own answer.
  pub fn give_up_stream(&mut self) {
    self.inner.give_up_stream();
  }
}

impl<W: Pipelined + ?Sized> fmt::Debug for Turn<'_, W> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("Turn").finish_non_exhaustive()
  }
}

#[cfg(test)]
mod tests;
