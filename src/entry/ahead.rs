//! A stream's window under its entry's lock: the pure machine, over the items that rest in it.
//!
//! What rests in a cell rests there by value: the payload, its claim, the copy of what it is filed
//! under, and what its `prepare` made. An item that a member prepares is in that member's hands, and
//! its cell only says so. **Whoever has an item settles it.** So a stream that closes takes out what
//! rests, and nothing from a member's hands: the member brings its item back, finds the stream
//! closed, and hands the claim to the team's late lends. That is why no mark of an item comes behind
//! its `settled`.

use core::{convert::Infallible, num::NonZeroUsize};
use std::sync::Arc;

use hybrid_array::ArraySize;

use super::{Checked, Entry};
use crate::after::{One, Position, Spent, Wakes};
use crate::{
  Claim, Member, Unanswered,
  between::{Between, Lifts},
  claim::Guarded,
  lists::Ticket,
  pipelined::window::{Action, Discarded, Input, Lent, Window},
  sync::lock,
};

/// One item in nobody's hands: its payload, its claim, and the copy of what it is filed under that
/// the next member to have it is given.
pub(crate) type Kept<I, G> = (I, Guarded<G>, <G as Claim>::Origin);

/// What a `prepare` made of an item, or the fault it ended in, which kept the body's state.
pub(crate) type Made<G, P> = Result<P, <G as Claim>::Fault>;

/// One item that is prepared.
pub(crate) type Ready<I, G, P> = (Kept<I, G>, Made<G, P>);

/// An item that leaves the window, or that it does not take in; and what its `prepare` made, where
/// it was prepared.
pub(crate) type Left<I, G, P> = (Kept<I, G>, Option<Made<G, P>>);

/// Window action carrying a kept item or a prepared front entry.
type WindowAction<I, G, P> = Action<Kept<I, G>, Ready<I, G, P>>;

/// One stream's window, as its entry's words hold it.
///
/// The guard of an item that rests here has a handle on that very stream: a ring, while it rests.
/// The stream's close breaks it, by its lift; and no team ends before each stream was closed, or
/// has no item left. So a window that is dropped is empty.
pub(crate) struct Ahead<I, G: Claim, P> {
  window: Window<Kept<I, G>, Ready<I, G, P>>,
  /// What the window answers to one input: read, and emptied, in the same hold.
  actions: Vec<WindowAction<I, G, P>>,
}

/// What one input brought out of the window, for its caller to take out of the hold.
struct Told<I, G: Claim, P> {
  /// The member is to take the stream's next item.
  takes: bool,
  /// The item that a take brought has its place in the window, and is its member's to prepare.
  placed: bool,
  /// An item to prepare for the second time, with its ordinal.
  again: Option<(u64, Kept<I, G>)>,
  /// The front, to be advanced.
  front: Option<Ready<I, G, P>>,
  /// What left the window, or was not taken in, in the stream's order.
  left: Vec<Left<I, G, P>>,
}

impl<I, G: Claim, P> Ahead<I, G, P> {
  /// Tells the window `input`. The one place that reads what it answers.
  ///
  /// `List` and `Ready` call for nothing here: the entry reads the window's state in the same hold,
  /// and lists its stream by that. An item that a member prepares as the window closes is that
  /// member's to bring back, and calls for nothing either.
  ///
  /// An input out of order is a defect of the crate's own, and in a release build the window may
  /// answer it with nothing. So nothing is no yes: what is granted here is granted by an answer.
  fn tell(&mut self, input: Input<Kept<I, G>, Ready<I, G, P>>) -> Told<I, G, P> {
    let mut told = Told {
      takes: false,
      placed: false,
      again: None,
      front: None,
      left: Vec::new(),
    };
    self.window.handle(input, &mut self.actions);
    for action in self.actions.drain(..) {
      match action {
        Action::List | Action::Ready | Action::Discard(Discarded::Preparing { .. }) => {}
        Action::Take => told.takes = true,
        Action::Lend(Lent::Taken { .. }) => told.placed = true,
        Action::Lend(Lent::Again { ordinal, rest }) => told.again = Some((ordinal, rest)),
        Action::Lend(Lent::Front { rest, .. }) => told.front = Some(rest),
        Action::Discard(Discarded::Waiting(kept)) => told.left.push((kept, None)),
        Action::Discard(Discarded::Prepared((kept, made))) => told.left.push((kept, Some(made))),
      }
    }
    told
  }
}

impl<I: Send, G: Claim<Fault: Send>, P: Send> Between for Ahead<I, G, P> {
  type Plan = NonZeroUsize;

  fn open(plan: Self::Plan, first: bool) -> Self {
    Self {
      window: Window::new(plan, first),
      actions: Vec::new(),
    }
  }

  fn is_ready(&self, _: usize) -> bool {
    self.window.is_ready()
  }

  fn asks(&self, queued: usize) -> bool {
    self.window.is_listed() && (queued > 0 || self.window.waits())
  }

  fn holds(&self) -> bool {
    self.window.holds()
  }

  fn is_with(&self, me: Member) -> bool {
    self.window.is_with(me)
  }

  fn ends(&self, at: Position) -> bool {
    at.last && self.window.advancing() == Some(at.ordinal)
  }

  fn prepared(&self) -> usize {
    self.window.prepared()
  }

  fn promoted(&mut self) {
    self.tell(Input::Promoted);
  }

  fn offered(&mut self) {
    self.tell(Input::Offered);
  }

  fn advanced(&mut self) {
    if self.window.advancing().is_some() {
      self.tell(Input::Advanced);
    }
  }
}

impl<I: Send, G: Claim<Fault: Send + 'static>, P: Send + 'static> Lifts<I, G> for Ahead<I, G, P> {
  fn lift(&mut self, why: Unanswered<Infallible>, into: &mut Vec<Kept<I, G>>, spent: &mut Spent) {
    for (kept, made) in self.tell(Input::Interrupted(why)).left {
      into.push(kept);
      if let Some(made) = made {
        spent.push(One(made));
      }
    }
  }
}

/// What a member finds that takes what a stream asked for.
pub(crate) enum Claimed<I, G: Claim> {
  /// The ticket is not the stream's ask any more: nothing was read or written.
  Stale,
  /// The stream's next item is this member's to pop, and to prepare. No other member pops from the
  /// stream until it says what it popped, by [`Entry::taken`] or [`Entry::dry`].
  Take,
  /// The item at this ordinal is its to prepare, for the second time.
  Again(u64, Kept<I, G>),
}

impl<Q, I, G, S, N, P> Entry<Q, G::Origin, S, N, Ahead<I, G, P>>
where
  I: Send,
  G: Claim<Fault: Send>,
  N: ArraySize,
  P: Send,
{
  /// `me` takes what the ask `ticket`, which it picked, was made for: an item to prepare.
  ///
  /// A ticket that is not the stream's ask any more changes nothing: the stream was closed, or `me`
  /// was reclaimed, since.
  pub(crate) fn claim(self: &Arc<Self>, me: Member, ticket: Ticket) -> (Claimed<I, G>, Wakes) {
    let mut wakes = Wakes::none();
    let mut words = lock(&self.words);
    if words.asked != Some(ticket) {
      return (Claimed::Stale, wakes);
    }
    words.asked = None;
    let told = words.between.tell(Input::Claimed(me));
    let claimed = match told.again {
      Some((ordinal, kept)) => Claimed::Again(ordinal, kept),
      None if told.takes => Claimed::Take,
      None => Claimed::Stale,
    };
    self.publish(&mut words, &mut wakes);
    (claimed, wakes)
  }

  /// `me` popped the item at `at`. Whether it has its place in the window, and is `me`'s to
  /// prepare: only the window's own word says so. `false`: the stream was closed since, and the
  /// item reads what closed it.
  #[must_use = "an item with no place in the window is handed over"]
  pub(crate) fn taken(self: &Arc<Self>, me: Member, at: Position) -> (bool, Wakes) {
    let mut wakes = Wakes::none();
    let mut words = lock(&self.words);
    words.taken += 1;
    if !words.closed {
      debug_assert!(
        words.queued > 0,
        "a take is made for an item that is counted"
      );
      words.queued -= 1;
    }
    let told = words.between.tell(Input::Taken {
      by: me,
      ordinal: at.ordinal,
      last: at.last,
    });
    self.publish(&mut words, &mut wakes);
    (told.placed, wakes)
  }

  /// `me` found nothing to pop: the stream was closed since, and its close has drained the queue.
  pub(crate) fn dry(self: &Arc<Self>, me: Member) -> Wakes {
    let mut wakes = Wakes::none();
    let mut words = lock(&self.words);
    debug_assert!(
      words.closed,
      "an open stream asks for what is counted, and no other member pops it"
    );
    words.between.tell(Input::Dry(me));
    self.publish(&mut words, &mut wakes);
    wakes
  }

  /// `me` brings back the item at `ordinal`, which it prepared, with what its `prepare` made; or,
  /// with `made` none, one whose `prepare` was lost and is to be made once more.
  ///
  /// A stream that was closed since takes nothing in: what was brought is answered, and reads what
  /// closed the stream.
  #[must_use = "an item that the window does not take in is handed over"]
  pub(crate) fn rest(
    self: &Arc<Self>,
    me: Member,
    ordinal: u64,
    kept: Kept<I, G>,
    made: Option<Made<G, P>>,
  ) -> (Option<Left<I, G, P>>, Wakes) {
    let mut wakes = Wakes::none();
    let mut words = lock(&self.words);
    let mut told = words.between.tell(match made {
      Some(made) => Input::Prepared {
        by: me,
        ordinal,
        rest: (kept, made),
      },
      None => Input::Unprepared {
        by: me,
        ordinal,
        rest: kept,
      },
    });
    self.publish(&mut words, &mut wakes);
    (told.left.pop(), wakes)
  }

  /// `me` takes what the listing `ticket`, which it picked, was made for, as
  /// [`check_out`](Entry::check_out) says: with `Work` comes the front, to be advanced.
  pub(crate) fn front(
    self: &Arc<Self>,
    me: Member,
    ticket: Ticket,
  ) -> (Checked<S>, Option<Ready<I, G, P>>, Wakes) {
    let mut front = None;
    let (checked, wakes) = self.take_out(me, ticket, |words| {
      front = words.between.tell(Input::Advancing).front;
    });
    (checked, front, wakes)
  }

  /// Read-only snapshot of the stream's entry words and window under one lock hold, for simulator
  /// audits.
  #[cfg(test)]
  pub(crate) fn window_audit(
    &self,
  ) -> (
    bool,
    bool,
    usize,
    Option<Ticket>,
    crate::pipelined::window::WindowAudit,
  ) {
    let words = lock(&self.words);
    (
      words.closed,
      words.first,
      words.queued,
      words.asked,
      words.between.window.audit_view(),
    )
  }
}

#[cfg(all(test, not(loom)))]
mod tests;
