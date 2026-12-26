//! What a body may still send as its team stops: the doors of a `finish`.

use core::{
  fmt,
  future::{Future, poll_fn},
  task::{Context, Poll, Waker},
};

use crate::{
  EmitError,
  member::Stepped,
  park::{MemberWaker, park},
  stop::Ends,
  work::Emit,
};

/// A `finish`'s doors, with the claim's and the downstream's types erased: what a [`Tail`] calls
/// into.
pub(crate) trait TailDoors<O> {
  /// Whether an aborting stop has begun, or this member's heartbeat holds the fence's mark.
  fn is_stopping(&self) -> bool;
  /// Notes that the body let go of a door that was polled before it answered, so its parked wait
  /// is cleaned up between polls; and writes the heartbeat as the body's own.
  fn door_dropped(&self);
  /// One step of `emit`, as an item's door makes it: but no claim is read, and nothing is given up.
  /// Each runner steps it until [`Stepped::Park`] or [`Stepped::Done`].
  fn emit_step(
    &mut self,
    cx: &mut Context<'_>,
    emit: &mut Emit<O>,
  ) -> Stepped<Result<(), EmitError<O>>>;
}

/// What a body may still send in its [`finish`](crate::Work::finish).
///
/// It answers nothing: no item is in hand. What it sends goes below under the last item that was
/// worked, after that item's `settled`. One case apart: where that mark was owed to the team, since
/// the downstream had panicked under the item's member, the tail may come first. Its
/// [`Parent::is_tail`](crate::Parent::is_tail) reads `true`.
pub struct Tail<'t, O> {
  doors: &'t mut (dyn TailDoors<O> + Send),
  member: &'t MemberWaker,
  waker: &'t Waker,
}

impl<'t, O> Tail<'t, O> {
  /// The tail that sends through `doors`, parking on `member` and polling with `waker`.
  pub(crate) fn new(
    doors: &'t mut (dyn TailDoors<O> + Send),
    member: &'t MemberWaker,
    waker: &'t Waker,
  ) -> Self {
    Self {
      doors,
      member,
      waker,
    }
  }

  /// Whether the graceful stop's deadline has passed, an aborting stop has begun, or this member
  /// was taken out of service.
  pub fn is_stopping(&self) -> bool {
    self.doors.is_stopping()
  }

  /// Sends `output` downstream, filed under the last item that was worked.
  ///
  /// Waits for room below, and then for the flush; an aborting stop ends either wait; it parks
  /// whichever thread calls it. `Ok(())` says that the output went below, or that the downstream's
  /// own `send` panicked with it: that panic is told, and the output went with it.
  ///
  /// ```
  /// use resident::{Fault, Tail, Turn, Work};
  ///
  /// /// Sends its items in pairs, and at a graceful stop the one that waits for its fellow.
  /// #[derive(Default)]
  /// struct Pairs {
  ///   waits: Option<u64>,
  /// }
  ///
  /// impl Work for Pairs {
  ///   type Item = u64;
  ///   type Output = Vec<u64>;
  ///   type Answer = ();
  ///   type Fault = &'static str;
  ///   type Stream = ();
  ///
  ///   fn work(&mut self, _: &mut (), turn: &mut Turn<'_, Self>) -> Result<(), Fault<&'static str>> {
  ///     for (at, &item) in turn.items().iter().enumerate() {
  ///       match self.waits.take() {
  ///         Some(first) => drop(turn.emit(at, vec![first, item])),
  ///         None => self.waits = Some(item),
  ///       }
  ///       let _ = turn.answer(at, ());
  ///     }
  ///     Ok(())
  ///   }
  ///
  ///   fn finish(&mut self, _: &mut (), tail: &mut Tail<'_, Vec<u64>>) {
  ///     if let Some(last) = self.waits.take() {
  ///       let _ = tail.emit(vec![last]);
  ///     }
  ///   }
  /// }
  /// ```
  ///
  /// # Errors
  ///
  /// [`EmitError`], with `output` handed back: [`EmitError::Stopping`] where it would have to wait,
  /// and an aborting stop has begun or a graceful stop's deadline has passed; [`EmitError::Closed`]
  /// where the downstream takes nothing more in for that item's lane; or [`EmitError::GivenUp`]
  /// where the downstream panicked, or the team took this member's downstream away. Never
  /// [`EmitError::Answered`]. No item is given up by it, since none is in hand.
  pub fn emit(&mut self, output: O) -> Result<(), EmitError<O>> {
    let mut emit = Emit::new(0, output);
    let mut cx = Context::from_waker(self.waker);
    loop {
      match self.doors.emit_step(&mut cx, &mut emit) {
        Stepped::Go => {}
        Stepped::Park => park(self.member),
        Stepped::Done(answer) => return answer,
      }
    }
  }
}

impl<O> fmt::Debug for Tail<'_, O> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("Tail").finish_non_exhaustive()
  }
}

/// What a task member's body may still send in its [`finish`](crate::AsyncWork::finish): as
/// [`Tail`], awaited.
pub struct AsyncTail<'t, O> {
  doors: &'t mut (dyn TailDoors<O> + Send),
  ends: Ends<'t>,
}

impl<'t, O> AsyncTail<'t, O> {
  /// The awaited tail that sends through `doors`, of the member that `ends` tells of its end.
  pub(crate) fn new(doors: &'t mut (dyn TailDoors<O> + Send), ends: Ends<'t>) -> Self {
    Self { doors, ends }
  }

  /// Whether the graceful stop's deadline has passed, an aborting stop has begun, or this member
  /// was taken out of service.
  pub fn is_stopping(&self) -> bool {
    self.doors.is_stopping()
  }

  /// Waits until an aborting stop begins: one that was asked for, or a graceful stop whose deadline
  /// passed.
  ///
  /// A `finish` that awaits a future of its own holds this beside it, as
  /// [`AsyncTurn::stopping`](crate::AsyncTurn::stopping) shows, and lets that future go once the
  /// stop has come. It borrows no tail; it is safe to drop at any time, and answers again at once
  /// where it is polled again.
  ///
  /// What time is left then is the stop's grace: an abort's own, or the one that
  /// [`Deadline::with_grace`](crate::Deadline::with_grace) gives a graceful stop. A deadline with
  /// none cancels this member's task as it comes.
  pub fn stopping(&self) -> impl Future<Output = ()> + Send + use<'t, O> {
    self.ends.wait()
  }

  /// Sends `output` downstream, filed under the last item that was worked, waiting asynchronously
  /// for room below and then for the flush.
  ///
  /// `Ok(())` says that the output went below, or that the downstream's own `send` panicked with
  /// it: that panic is told, and the output went with it. The door is safe to drop before it
  /// answers: one that was not sent sends nothing. Hold it alone, or in a combinator that polls
  /// every branch, as [`AsyncTurn::emit`](crate::AsyncTurn::emit) says.
  ///
  /// ```
  /// use resident::{AsyncTail, AsyncTurn, AsyncWork, Fault};
  ///
  /// /// Sends its items in pairs, and at a graceful stop the one that waits for its fellow.
  /// #[derive(Default)]
  /// struct Pairs {
  ///   waits: Option<u64>,
  /// }
  ///
  /// impl AsyncWork for Pairs {
  ///   type Item = u64;
  ///   type Output = Vec<u64>;
  ///   type Answer = ();
  ///   type Fault = &'static str;
  ///   type Stream = ();
  ///
  ///   async fn work(
  ///     &mut self,
  ///     _: &mut (),
  ///     turn: &mut AsyncTurn<'_, Self>,
  ///   ) -> Result<(), Fault<&'static str>> {
  ///     for (at, &item) in turn.items().iter().enumerate() {
  ///       match self.waits.take() {
  ///         Some(first) => drop(turn.emit(at, vec![first, item]).await),
  ///         None => self.waits = Some(item),
  ///       }
  ///       let _ = turn.answer(at, ());
  ///     }
  ///     Ok(())
  ///   }
  ///
  ///   async fn finish(&mut self, _: &mut (), tail: &mut AsyncTail<'_, Vec<u64>>) {
  ///     if let Some(last) = self.waits.take() {
  ///       let _ = tail.emit(vec![last]).await;
  ///     }
  ///   }
  /// }
  /// ```
  ///
  /// # Errors
  ///
  /// As [`Tail::emit`]'s.
  ///
  /// # Panics
  ///
  /// Where the returned future is polled again after it has answered.
  pub fn emit(&mut self, output: O) -> impl Future<Output = Result<(), EmitError<O>>> {
    let mut state = TailDrop {
      doors: &mut *self.doors,
      emit: Emit::new(0, output),
      active: false,
    };
    async move {
      poll_fn(|cx| {
        state.active = true;
        loop {
          match state.doors.emit_step(cx, &mut state.emit) {
            Stepped::Go => {}
            Stepped::Park => return Poll::Pending,
            Stepped::Done(answer) => {
              state.active = false;
              return Poll::Ready(answer);
            }
          }
        }
      })
      .await
    }
  }
}

impl<O> fmt::Debug for AsyncTail<'_, O> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("AsyncTail").finish_non_exhaustive()
  }
}

/// Keeps an [`Emit`] alongside its tail's doors, noting [`TailDoors::door_dropped`] if the door is
/// dropped after being polled and before returning `Poll::Ready`.
struct TailDrop<'d, O> {
  doors: &'d mut (dyn TailDoors<O> + Send),
  emit: Emit<O>,
  active: bool,
}

impl<O> Drop for TailDrop<'_, O> {
  fn drop(&mut self) {
    if self.active {
      self.doors.door_dropped();
    }
    // `self.emit` drops right after this, letting any unsent output go under a catch.
  }
}
