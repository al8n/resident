//! What a member's stepped loop asks its runner to do, and the guards that lend its doors.

use core::{any::Any, convert::Infallible};

use packvec::Utf8Bytes;

use super::{
  doors::MemberDoors,
  hands::{Ended, note},
  way::{Downward, change_parked_clone, clean_parked_request},
};
use crate::{
  Activity, Claim, Defect, Displacement, Unbuilt,
  after::After,
  body::{Call, Given},
  catch::{Caught, discard},
  fact::{Fact, Stage},
  heartbeat::{Beat, Fenced, Heartbeat},
  held::Held,
  intake::Intake,
  requests::GenRequestCell,
  stop::Ends,
  sync::{AtomicBool, Ordering},
};

/// How many takes a task member makes in one poll before yielding its worker back; and how many
/// listings one take of a keyed member's may find worth nothing before it does.
pub(crate) const TAKES_PER_POLL: usize = 32;

/// What a `Defect` says where a member's quota admitted no lane.
pub(super) const NO_LANE: &str = "a member's quota admitted no lane";

/// What a `Defect` says where a member's receiver cell read unfilled after enlistment.
pub(super) const UNFILLED_RECEIVER: &str = "a member's receiver cell was unfilled after enlistment";

/// What one step of [`Loop`] sends itself, for its runner to forward: facts that are not end facts
/// (`Built` and `Recovered`), caught panics of callers' code, and defects of the crate's own.
#[derive(Default)]
pub(crate) struct Outbox {
  /// Facts the machine sends itself (`Built` and `Recovered`).
  pub(crate) facts: Vec<Fact>,
  /// Caught panics of callers' code, for the observer.
  pub(crate) caught: Vec<Caught>,
  /// Defects of the crate's own, for the observer.
  pub(crate) defects: Vec<Defect>,
}

/// How a generation's loop ended: what its [`ExitGuard`] is told.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum End {
  /// A stated end: the fact the guard sends as its last act (`Lost`, `Unbuilt`, `Exited`, `Late`,
  /// or `Crashed` for a fenced task).
  Stated(Fact),
  /// An end with nothing to say: the member was reclaimed at a stop, with no fence, which its
  /// claims read closed say. The supervisor counts it no more.
  Quiet,
  /// A crash: the guard sends `Crashed`.
  Crash,
}

/// What one step of [`Loop`] asks of its runner. It borrows nothing from the machine.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Ask {
  /// Another step stands ready, with no park between.
  Go,
  /// The poll ends here: a thread calls `park::park`, a task awaits `park::rest()`, and the `Sim`
  /// parks its member.
  Park,
  /// A task gives its worker back, and is polled again at once: after `Built`, after each
  /// `Recovered`, and at `TAKES_PER_POLL`. A thread hands its turn over, which is nothing but under
  /// the `Stepper`; the `Sim` reads it as `Go`.
  Yield,
  /// The body is built, under the build's own word. The runner calls the caller's build under a
  /// catch, and reports the result through [`Loop::built`].
  Build,
  /// The body is called. The runner lends the turn's items and doors through [`Loop::lend`], runs
  /// the body's call under a catch, and reports how it ended through [`Loop::called`].
  Call,
  /// The body's `finish` is called. The runner lends it through [`Loop::lend_tail`], runs it under
  /// a catch, and reports how it ended through [`Loop::finish_ended`].
  Finish,
  /// The body's state is dropped, under a catch. The runner reports completion through
  /// [`Loop::state_dropped`].
  DropState,
  /// The generation has ended. The runner tells its [`ExitGuard`] this end and returns.
  End(End),
}

/// How a runner's build ended, handed back to [`Loop::built`].
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum BuildEnd {
  /// The state was built.
  Built,
  /// The build returned a recoverable or permanent refusal, with its error formatted as text.
  Unbuilt(Unbuilt<Utf8Bytes>),
  /// The build panicked, with this message.
  Panicked(Utf8Bytes),
}

/// How a body's call ended, handed back to [`Loop::called`].
pub(crate) enum CallEnd<F, M = Infallible> {
  /// The call returned, or panicked, with this end.
  Ended(Ended<F>),
  /// A `prepare` returned this, and the state stands: what it made of the item, or a fault.
  Made(M),
  /// On a task, a write inside a poll of the call met the fence: the body's future was let go, and
  /// the machine goes straight to letting go.
  Fenced,
}

/// How a body's `finish` ended, handed back to [`Loop::finish_ended`].
pub(crate) enum FinishEnd {
  /// It returned.
  Returned,
  /// It panicked, with this payload.
  Panicked(Held<Box<dyn Any + Send>>),
  /// On a task, a write inside a poll of it met the fence: the body's future was let go, and the
  /// machine goes straight to letting go.
  Fenced,
}

/// Shared references for [`park::in_call`](crate::park::in_call)'s between-poll cleanup of a door
/// that its body let go, copied out of [`Lending`] so the body's future can hold the doors
/// mutably while `in_call` holds this cleanup alongside it.
pub(crate) struct Cleanup<'a, D, Origin> {
  pub(super) heartbeat: &'a Heartbeat,
  pub(super) beat: &'a Beat,
  pub(super) way: Downward<'a, D, Origin>,
  pub(super) dropped: &'a AtomicBool,
  pub(super) vacated: &'a AtomicBool,
  pub(super) request: &'a GenRequestCell,
  pub(super) request_dropped: &'a AtomicBool,
}

// By hand: seven shared references, which are `Copy` whatever `D` and `Origin` are.
impl<D, Origin> Clone for Cleanup<'_, D, Origin> {
  fn clone(&self) -> Self {
    *self
  }
}

impl<D, Origin> Copy for Cleanup<'_, D, Origin> {}

impl<'a, D, Origin> Cleanup<'a, D, Origin> {
  #[cfg(test)]
  pub(crate) const fn new(
    heartbeat: &'a Heartbeat,
    beat: &'a Beat,
    way: Downward<'a, D, Origin>,
    dropped: &'a AtomicBool,
    vacated: &'a AtomicBool,
    request: &'a GenRequestCell,
    request_dropped: &'a AtomicBool,
  ) -> Self {
    Self {
      heartbeat,
      beat,
      way,
      dropped,
      vacated,
      request,
      request_dropped,
    }
  }

  pub(crate) const fn heartbeat(&self) -> &'a Heartbeat {
    self.heartbeat
  }

  pub(crate) const fn beat(&self) -> &'a Beat {
    self.beat
  }

  /// Cleans up after the doors that the body let go of, by [`change_parked_clone`] and
  /// [`clean_parked_request`], and forwards every caught panic to `on_caught` before it returns, so
  /// that none is kept across a pending poll.
  ///
  /// Where the body let go of no door, it writes nothing. A wait's word with the door bit is a
  /// door's own to write, in a poll of that door. So after a poll of the body the kept word says
  /// what that poll did: a wait's word with the door bit, where a door was polled and parked; and
  /// `Working` with the door bit, where a door is open and was not polled, whose wait nobody
  /// attends to. A wait that rests in a cell says neither, and is not read here.
  ///
  /// Where the body let go of a door, the cleanup ends in the word it found, where that is a wait's
  /// word of the other door, polled since; and else in `Working` with the door bit clear.
  pub(crate) fn run(&self, mut on_caught: impl FnMut(Caught)) -> Result<(), Fenced>
  where
    D: Clone,
  {
    let emit_dropped = self.dropped.load(Ordering::Relaxed);
    let request_dropped = self.request_dropped.load(Ordering::Relaxed);
    if !emit_dropped && !request_dropped {
      return Ok(());
    }
    let kept = self.beat.reading();
    let live = kept.door
      && match kept.activity {
        Activity::Emitting => !emit_dropped,
        Activity::Requesting => !request_dropped,
        Activity::Idle | Activity::Working => false,
      };
    let restore = if live {
      (kept.activity, true)
    } else {
      (Activity::Working, false)
    };
    let mut caught = Vec::new();
    let emit = change_parked_clone(
      self.way,
      self.heartbeat,
      self.beat,
      self.dropped,
      self.vacated,
      restore,
      &mut caught,
    );
    let request = if emit.is_ok() {
      clean_parked_request(
        self.request,
        self.heartbeat,
        self.beat,
        self.request_dropped,
        restore,
        &mut caught,
      )
    } else {
      Ok(())
    };
    for item in caught {
      on_caught(item);
    }
    emit.and(request)
  }
}

/// The items and doors of one turn, lent out by [`Loop::lend`], and what its intake holds for it.
/// Its drop hands back to the machine what the doors caught, what their settles left, and why they
/// gave the turn's stream up, an unwind out of the body's call too.
pub(crate) struct Lending<'a, N: Intake, D> {
  pub(super) items: &'a [N::Item],
  /// It has the state of the turn's stream, and what the turn's item was prepared to.
  pub(super) intake: &'a mut N,
  /// Which of the body's calls this turn is.
  pub(super) stage: Stage,
  /// Whether the turn's one item ends its stream.
  pub(super) last: bool,
  pub(super) doors: MemberDoors<'a, N::Claim, D>,
  pub(super) caught: &'a mut Vec<Caught>,
  pub(super) after: &'a mut After<<N::Claim as Claim>::Origin>,
  pub(super) cause: &'a mut Option<Displacement>,
}

/// One lent call and its mutable turn doors.
type LentCall<'call, 'doors, N, D> = (
  Call<'call, <N as Intake>::Item, <N as Intake>::Stream, <N as Intake>::Made>,
  &'call mut MemberDoors<'doors, <N as Intake>::Claim, D>,
);

impl<'a, N: Intake, D> Lending<'a, N, D> {
  #[cfg(test)]
  pub(crate) const fn items(&self) -> &'a [N::Item] {
    self.items
  }

  #[cfg(test)]
  pub(crate) fn doors(&mut self) -> &mut MemberDoors<'a, N::Claim, D> {
    &mut self.doors
  }

  /// Which of the body's calls this turn is.
  #[cfg(test)]
  pub(crate) const fn stage(&self) -> Stage {
    self.stage
  }

  /// What the turn's item was prepared to. Its caller takes it once, for an `advance`.
  pub(crate) fn made(&mut self) -> Option<N::Made> {
    self.intake.lent()
  }

  /// Whether the turn's one item ends its stream.
  #[cfg(test)]
  pub(crate) const fn is_last(&self) -> bool {
    self.last
  }

  /// The call that this turn makes, and its doors. None, where what its stage is given is not
  /// there: no intake opens such a turn. What a `prepare` made leaves the intake here, once.
  pub(crate) fn call(&mut self) -> Option<LentCall<'_, 'a, N, D>> {
    let given = match self.stage {
      Stage::Prepare => Given::Prepare,
      Stage::Work => Given::Work(self.intake.stream(self.caught)?),
      Stage::Advance => {
        let made = self.made()?;
        let Some(stream) = self.intake.stream(self.caught) else {
          discard(made);
          return None;
        };
        Given::Advance(stream, made)
      }
    };
    let call = Call {
      items: self.items,
      last: self.last,
      given,
    };
    Some((call, &mut self.doors))
  }

  /// Shared cleanup handle for [`park::in_call`](crate::park::in_call), copying only shared
  /// references so the borrow of `self` ends at once.
  pub(crate) const fn cleanup(&self) -> Cleanup<'a, D, <N::Claim as Claim>::Origin> {
    self.doors.cleanup()
  }

  /// What tells the body that its member is to end, copying only shared references so the borrow of
  /// `self` ends at once.
  pub(crate) const fn ends(&self) -> Ends<'a> {
    self.doors.ends()
  }
}

impl<N: Intake, D> Drop for Lending<'_, N, D> {
  fn drop(&mut self) {
    self.caught.append(&mut self.doors.caught());
    self.after.join(self.doors.after());
    if let Some(cause) = self.doors.cause.take() {
      note(self.cause, cause);
    }
  }
}

/// What a `finish` is lent by [`Loop::lend_tail`]: its stream's state, and its doors. Its drop hands
/// back to the machine what the doors caught, as a [`Lending`]'s does. A tail's doors settle nothing
/// and give nothing up: nothing else comes back.
pub(crate) struct TailLending<'a, S, G: Claim, D> {
  pub(super) stream: &'a mut S,
  pub(super) doors: MemberDoors<'a, G, D>,
  pub(super) caught: &'a mut Vec<Caught>,
}

impl<'a, S, G: Claim, D> TailLending<'a, S, G, D> {
  /// The stream's state, and a mutable borrow of the doors, for building a [`Tail`](crate::Tail).
  pub(crate) const fn split(&mut self) -> (&mut S, &mut MemberDoors<'a, G, D>) {
    (&mut *self.stream, &mut self.doors)
  }

  /// Shared cleanup handle for [`park::in_call`](crate::park::in_call), copying only shared
  /// references so the borrow of `self` ends at once.
  pub(crate) const fn cleanup(&self) -> Cleanup<'a, D, G::Origin> {
    self.doors.cleanup()
  }

  /// What tells the body that its member is to end, copying only shared references so the borrow of
  /// `self` ends at once.
  pub(crate) const fn ends(&self) -> Ends<'a> {
    self.doors.ends()
  }
}

impl<S, G: Claim, D> Drop for TailLending<'_, S, G, D> {
  fn drop(&mut self) {
    self.caught.append(&mut self.doors.caught());
  }
}
