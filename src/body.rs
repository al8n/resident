//! How a member calls its body: `work`, where the body has one stage; `prepare` or `advance`, where
//! it has two.
//!
//! A member's loop, its waits and its teardown are written once, for every body. What differs is
//! which method a turn calls, what that method is given, and how its end reads. This module says
//! that, and decides nothing else.

use core::{
  any::Any, convert::Infallible, future::Future, marker::PhantomData, panic::AssertUnwindSafe,
  task::Waker,
};
use std::panic::catch_unwind;

use crate::{
  AsyncPipelined, AsyncTail, AsyncTurn, AsyncWork, Fault, Fingerprint, Observer, Pipelined, Tail,
  Turn, Work,
  claim::discard,
  held::Held,
  member::{CallEnd, Cleanup, Ended, FinishEnd, catch_once, tell_caught},
  park::{Called, MemberWaker, in_call},
  pipelined,
  stop::Ends,
  tail::TailDoors,
  work::Doors,
};

/// What a stage is given, beside its turn's items and doors.
pub(crate) enum Given<'a, S, M> {
  /// `work`: its stream's state.
  Work(&'a mut S),
  /// `prepare`: nothing.
  Prepare,
  /// `advance`: its stream's state, and what the item's `prepare` made.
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

  /// Calls the body's `finish` for `stream`, under a catch. Its door parks on `member`, and is
  /// polled with `waker`.
  fn finish(
    body: &mut Self::Body,
    stream: &mut Self::Stream,
    doors: &mut (dyn TailDoors<Self::Output> + Send),
    member: &MemberWaker,
    waker: &Waker,
  ) -> FinishEnd;
}

/// A body of one stage, which is `work`: a pooled team's, and a keyed team's.
pub(crate) struct Works<T>(PhantomData<fn() -> T>);

/// A body of two stages, `prepare` and `advance`: a pipelined team's.
pub(crate) struct Stages<T>(PhantomData<fn() -> T>);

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

  fn finish(
    body: &mut T,
    stream: &mut T::Stream,
    doors: &mut (dyn TailDoors<T::Output> + Send),
    member: &MemberWaker,
    waker: &Waker,
  ) -> FinishEnd {
    let mut tail = Tail::new(doors, member, waker);
    // The closure runs the body's `finish` alone.
    match catch_unwind(AssertUnwindSafe(|| body.finish(stream, &mut tail))) {
      Ok(()) => FinishEnd::Returned,
      Err(payload) => FinishEnd::Panicked(Held::new(payload)),
    }
  }
}

impl<T: Pipelined<Fault: Send> + 'static> OnThread for Stages<T> {
  type Body = T;
  type Item = T::Item;
  type Output = T::Output;
  type Answer = T::Answer;
  type Fault = T::Fault;
  type Stream = T::Stream;
  type Made = Result<T::Prepared, T::Fault>;

  fn fingerprint(item: &T::Item) -> Option<Fingerprint> {
    T::fingerprint(item)
  }

  fn call(
    body: &mut T,
    call: Call<'_, T::Item, T::Stream, Self::Made>,
    doors: &mut (dyn Doors<T::Output, T::Answer> + Send),
    member: &MemberWaker,
    waker: &Waker,
  ) -> CallEnd<T::Fault, Self::Made> {
    match call.given {
      Given::Work(_) => uncalled(),
      Given::Prepare => {
        let [item] = call.items else {
          return uncalled();
        };
        // The closure runs the body's `prepare` alone.
        match catch_unwind(AssertUnwindSafe(|| body.prepare(item))) {
          Ok(Ok(prepared)) => CallEnd::Made(Ok(prepared)),
          // The item's own failure: its `advance` is given it, and nothing of the turn is settled.
          Ok(Err(Fault::Recoverable(fault))) => CallEnd::Made(Err(fault)),
          Ok(Err(fatal @ Fault::Fatal(_))) => CallEnd::Ended(Ended::returned(Err(fatal))),
          Err(payload) => CallEnd::Ended(Ended::panicked(payload)),
        }
      }
      Given::Advance(stream, made) => {
        let [item] = call.items else {
          discard(made);
          return uncalled();
        };
        let mut turn = pipelined::Turn::<T>::new(item, call.last, doors, member, waker);
        // The closure runs the body's `advance` alone.
        ended(catch_unwind(AssertUnwindSafe(|| {
          body.advance(stream, made, &mut turn)
        })))
      }
    }
  }

  fn finish(
    body: &mut T,
    stream: &mut T::Stream,
    doors: &mut (dyn TailDoors<T::Output> + Send),
    member: &MemberWaker,
    waker: &Waker,
  ) -> FinishEnd {
    let mut tail = Tail::new(doors, member, waker);
    // The closure runs the body's `finish` alone.
    match catch_unwind(AssertUnwindSafe(|| body.finish(stream, &mut tail))) {
      Ok(()) => FinishEnd::Returned,
      Err(payload) => FinishEnd::Panicked(Held::new(payload)),
    }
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

/// What stands around one call of a task's: the cleanup of the doors that it lets go, what tells it
/// that its member is to end, and who hears what was caught.
pub(crate) struct Around<'a, D, O> {
  pub(crate) cleanup: Cleanup<'a, D, O>,
  pub(crate) ends: Ends<'a>,
  pub(crate) observer: &'a Held<std::sync::Arc<dyn Observer>>,
}

/// A task's body, by its stages: as [`OnThread`], awaited.
pub(crate) trait OnTask: 'static {
  /// The member's state, as its build makes it.
  type Body: Send;
  /// What a turn lends the body.
  type Item: Send + Sync + 'static;
  /// What the body sends downstream.
  type Output;
  /// What settles an item.
  type Answer;
  /// A failure that is not one item's.
  type Fault: Send + Sync;
  /// What a stream keeps between its items.
  type Stream: Default + Send;
  /// What an item's `prepare` made, on its way to its `advance`. A body of one stage has none.
  type Made: Send;

  /// What `item` asks, as content, by the body's own word.
  fn fingerprint(item: &Self::Item) -> Option<Fingerprint>;

  /// Makes `call` on `body`, and awaits it: its one method that the call names. Nothing is awaited
  /// here once that method's future has answered.
  fn call<D, O>(
    body: &mut Self::Body,
    call: Call<'_, Self::Item, Self::Stream, Self::Made>,
    doors: &mut (dyn Doors<Self::Output, Self::Answer> + Send),
    around: Around<'_, D, O>,
  ) -> impl Future<Output = CallEnd<Self::Fault, Self::Made>> + Send
  where
    D: Clone + Send + 'static,
    O: Clone + Send + Sync + 'static;

  /// Calls the body's `finish` for `stream`, and awaits it, as a [`call`](Self::call) is awaited.
  fn finish<D, O>(
    body: &mut Self::Body,
    stream: &mut Self::Stream,
    doors: &mut (dyn TailDoors<Self::Output> + Send),
    around: Around<'_, D, O>,
  ) -> impl Future<Output = FinishEnd> + Send
  where
    D: Clone + Send + 'static,
    O: Clone + Send + Sync + 'static;
}

impl<T> OnTask for Works<T>
where
  T: AsyncWork<Item: Send + Sync + 'static, Fault: Send + Sync, Stream: Send> + Send + 'static,
{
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

  async fn call<D, O>(
    body: &mut T,
    call: Call<'_, T::Item, T::Stream, Infallible>,
    doors: &mut (dyn Doors<T::Output, T::Answer> + Send),
    around: Around<'_, D, O>,
  ) -> CallEnd<T::Fault>
  where
    D: Clone + Send + 'static,
    O: Clone + Send + Sync + 'static,
  {
    let Given::Work(stream) = call.given else {
      return uncalled();
    };
    let mut turn = AsyncTurn::<T>::new(call.items, call.last, doors, around.ends);
    let given = (body, stream, &mut turn);
    // The closure makes the call's future alone.
    let future = catch_once(move || {
      let (body, stream, turn) = given;
      body.work(stream, turn)
    });
    awaited(drive(future, around).await)
  }

  async fn finish<D, O>(
    body: &mut T,
    stream: &mut T::Stream,
    doors: &mut (dyn TailDoors<T::Output> + Send),
    around: Around<'_, D, O>,
  ) -> FinishEnd
  where
    D: Clone + Send + 'static,
    O: Clone + Send + Sync + 'static,
  {
    let mut tail = AsyncTail::new(doors, around.ends);
    let given = (body, stream, &mut tail);
    // The closure makes the hook's future alone.
    let future = catch_once(move || {
      let (body, stream, tail) = given;
      body.finish(stream, tail)
    });
    finished(drive(future, around).await)
  }
}

impl<T> OnTask for Stages<T>
where
  T: AsyncPipelined<Item: Send + Sync + 'static, Fault: Send + Sync, Stream: Send> + Send + 'static,
{
  type Body = T;
  type Item = T::Item;
  type Output = T::Output;
  type Answer = T::Answer;
  type Fault = T::Fault;
  type Stream = T::Stream;
  type Made = Result<T::Prepared, T::Fault>;

  fn fingerprint(item: &T::Item) -> Option<Fingerprint> {
    T::fingerprint(item)
  }

  async fn call<D, O>(
    body: &mut T,
    call: Call<'_, T::Item, T::Stream, Self::Made>,
    doors: &mut (dyn Doors<T::Output, T::Answer> + Send),
    around: Around<'_, D, O>,
  ) -> CallEnd<T::Fault, Self::Made>
  where
    D: Clone + Send + 'static,
    O: Clone + Send + Sync + 'static,
  {
    match call.given {
      Given::Work(_) => uncalled(),
      Given::Prepare => {
        let [item] = call.items else {
          return uncalled();
        };
        let given = (body, item);
        // The closure makes the call's future alone.
        let future = catch_once(move || {
          let (body, item) = given;
          body.prepare(item)
        });
        match drive(future, around).await {
          Called::Returned(returned) => match returned.into_inner() {
            Some(Ok(prepared)) => CallEnd::Made(Ok(prepared)),
            // The item's own failure: its `advance` is given it, and nothing of the turn is settled.
            Some(Err(Fault::Recoverable(fault))) => CallEnd::Made(Err(fault)),
            Some(Err(fatal @ Fault::Fatal(_))) => CallEnd::Ended(Ended::returned(Err(fatal))),
            // `in_call` answers no empty place.
            None => uncalled(),
          },
          Called::Panicked(payload) => CallEnd::Ended(Ended::Panicked(payload)),
          Called::Fenced => CallEnd::Fenced,
        }
      }
      Given::Advance(stream, made) => {
        let [item] = call.items else {
          discard(made);
          return uncalled();
        };
        let mut turn = pipelined::AsyncTurn::<T>::new(item, call.last, doors, around.ends);
        let given = (body, stream, made, &mut turn);
        // The closure makes the call's future alone.
        let future = catch_once(move || {
          let (body, stream, made, turn) = given;
          body.advance(stream, made, turn)
        });
        awaited(drive(future, around).await)
      }
    }
  }

  async fn finish<D, O>(
    body: &mut T,
    stream: &mut T::Stream,
    doors: &mut (dyn TailDoors<T::Output> + Send),
    around: Around<'_, D, O>,
  ) -> FinishEnd
  where
    D: Clone + Send + 'static,
    O: Clone + Send + Sync + 'static,
  {
    let mut tail = AsyncTail::new(doors, around.ends);
    let given = (body, stream, &mut tail);
    // The closure makes the hook's future alone.
    let future = catch_once(move || {
      let (body, stream, tail) = given;
      body.finish(stream, tail)
    });
    finished(drive(future, around).await)
  }
}

/// Drives the future of one call to its end, inside the wrapper of a task's call. `future`: what the
/// body's method answered, or what it panicked with.
///
/// It is the body's own future, with nothing around it. [`in_call`] keeps it in a place of its own:
/// a poll that unwinds leaves it there whole, and it is let go under a catch of its own; so is one
/// that answered, beside an answer that is held. A block or an adapter around it would let it go
/// inside its own poll: a panic of that drop would take the answer with it, and one beside another
/// panic would end the process.
async fn drive<F: Future, D: Clone, O>(
  future: Result<F, Box<dyn Any + Send>>,
  around: Around<'_, D, O>,
) -> Called<F::Output> {
  match future {
    Ok(future) => {
      let Around {
        cleanup, observer, ..
      } = around;
      in_call(
        cleanup.heartbeat(),
        cleanup.beat(),
        || cleanup.run(|caught| tell_caught(observer, caught)),
        future,
      )
      .await
    }
    Err(payload) => Called::Panicked(Held::new(payload)),
  }
}

/// How an awaited `finish` ended.
fn finished(called: Called<()>) -> FinishEnd {
  match called {
    Called::Returned(_) => FinishEnd::Returned,
    Called::Panicked(payload) => FinishEnd::Panicked(payload),
    Called::Fenced => FinishEnd::Fenced,
  }
}

/// How an awaited call ended that deals with its turn's items itself: `work`, or `advance`.
fn awaited<F, M>(called: Called<Result<(), Fault<F>>>) -> CallEnd<F, M> {
  match called {
    Called::Returned(returned) => CallEnd::Ended(Ended::Returned(returned)),
    Called::Panicked(payload) => CallEnd::Ended(Ended::Panicked(payload)),
    Called::Fenced => CallEnd::Fenced,
  }
}

#[cfg(test)]
mod tests;
