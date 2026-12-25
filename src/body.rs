//! How a member calls its body: `work`, where the body has one stage; `prepare` or `advance`, where
//! it has two.
//!
//! A member's loop, its waits and its teardown are written once, for every body. What differs is
//! which method a turn calls, what that method is given, and how its end reads. This module says
//! that, and decides nothing else.

use core::{
  any::Any, convert::Infallible, marker::PhantomData, panic::AssertUnwindSafe, task::Waker,
};
use std::panic::catch_unwind;

use crate::{
  Fault, Fingerprint, Turn, Work,
  member::{CallEnd, Ended},
  park::MemberWaker,
  work::Doors,
};

/// What a stage is given, beside its turn's items and doors.
pub(crate) enum Given<'a, S, M> {
  /// `work`: its stream's state.
  Work(&'a mut S),
  /// `prepare`: nothing.
  Prepare,
  /// `advance`: its stream's state, and what the item's `prepare` made.
  #[allow(dead_code, reason = "read by a pipelined body")]
  Advance(&'a mut S, M),
}

/// One call that a turn makes into its body.
pub(crate) struct Call<'a, I, S, M> {
  /// The turn's items.
  pub(crate) items: &'a [I],
  /// Whether the turn's one item ends its stream.
  pub(crate) last: bool,
  /// The stage that is called, with what it is given.
  pub(crate) given: Given<'a, S, M>,
}

/// A thread's body, by its stages.
pub(crate) trait OnThread: 'static {
  /// The member's state, as its build makes it.
  type Body;
  /// What a turn lends the body.
  type Item;
  /// What the body sends downstream.
  type Output;
  /// What settles an item.
  type Answer;
  /// A failure that is not one item's.
  type Fault;
  /// What a stream keeps between its items.
  type Stream: Default;
  /// What an item's `prepare` made, on its way to its `advance`. A body of one stage has none.
  type Made: Send;

  /// What `item` asks, as content, by the body's own word.
  fn fingerprint(item: &Self::Item) -> Option<Fingerprint>;

  /// Makes `call` on `body`: its one method that the call names, under a catch. A door that waits
  /// parks on `member`, and is polled with `waker`.
  fn call(
    body: &mut Self::Body,
    call: Call<'_, Self::Item, Self::Stream, Self::Made>,
    doors: &mut (dyn Doors<Self::Output, Self::Answer> + Send),
    member: &MemberWaker,
    waker: &Waker,
  ) -> CallEnd<Self::Fault, Self::Made>;
}

/// A body of one stage, which is `work`: a pooled team's, and a keyed team's.
pub(crate) struct Works<T>(PhantomData<fn() -> T>);

impl<T: Work + 'static> OnThread for Works<T> {
  type Body = T;
  type Item = T::Item;
  type Output = T::Output;
  type Answer = T::Answer;
  type Fault = T::Fault;
  type Stream = T::Stream;
  type Made = Infallible;

  fn fingerprint(item: &T::Item) -> Option<Fingerprint> {
    T::fingerprint(item)
  }

  fn call(
    body: &mut T,
    call: Call<'_, T::Item, T::Stream, Infallible>,
    doors: &mut (dyn Doors<T::Output, T::Answer> + Send),
    member: &MemberWaker,
    waker: &Waker,
  ) -> CallEnd<T::Fault> {
    let Given::Work(stream) = call.given else {
      return uncalled();
    };
    let mut turn = Turn::<T>::new(call.items, call.last, doors, member, waker);
    // The closure runs the body's `work` alone.
    ended(catch_unwind(AssertUnwindSafe(|| {
      body.work(stream, &mut turn)
    })))
  }
}

/// How a call ended that deals with its turn's items itself: `work`, or `advance`.
fn ended<F, M>(ran: Result<Result<(), Fault<F>>, Box<dyn Any + Send>>) -> CallEnd<F, M> {
  CallEnd::Ended(match ran {
    Ok(returned) => Ended::returned(returned),
    Err(payload) => Ended::panicked(payload),
  })
}

/// The end of a call that names a stage which this body has not, or lends it no item. No intake
/// opens such a turn. It ends as one of a member with no body does: nothing is called, and what it
/// holds is settled as an item that its body passed over.
fn uncalled<F, M>() -> CallEnd<F, M> {
  debug_assert!(false, "a turn calls a stage that its body has");
  CallEnd::Ended(Ended::returned(Ok(())))
}
