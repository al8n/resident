//! The body's contract: what a member's state does with the items of one turn.

use core::{
  fmt,
  future::{Future, poll_fn},
  task::{Context, Poll, Waker},
};

use crate::{
  AsyncTail, Calls, RequestError, Service, Tail,
  claim::discard,
  member::Stepped,
  park::{MemberWaker, park},
  requests::{Request, RequestDrive},
  stop::Ends,
};

/// The body's contract, on a resident thread: a member's state, which works one turn of items at
/// a time.
///
/// `Self` is the state a [`Build`](crate::Build) builds, on the member's own thread. A turn lends
/// it the items it took, in the order they left the team's queue. The body answers each item,
/// sends downstream what it makes under the item that made it, and may ask another team. What a
/// turn leaves unanswered is settled for it, by name.
///
/// A body, its drop, and the drop of what it is lent are [caller code](crate#caller-code).
pub trait Work {
  /// What a turn lends the body. It is lent, and never given.
  type Item;
  /// What the body sends downstream, under the item that made it.
  type Output;
  /// What settles one item: the body's own word.
  type Answer;
  /// A failure that is not one item's.
  type Fault;
  /// What one stream keeps between its items: `()` where the items are independent.
  type Stream: Default;

  /// Works one turn: the items `turn` lends, with their stream's state.
  ///
  /// A turn of a pooled team has up to its lane's batch cap of items, one by default. A turn of a
  /// keyed or a pipelined team has one.
  ///
  /// # Errors
  ///
  /// [`Fault::Recoverable`]: the call failed as a whole, and the state stands. What the turn left
  /// unanswered reads [`Faulted`](crate::Unanswered::Faulted).
  ///
  /// [`Fault::Fatal`]: the state is broken. It is built again, under the supervision rule.
  fn work(
    &mut self,
    stream: &mut Self::Stream,
    turn: &mut Turn<'_, Self>,
  ) -> Result<(), Fault<Self::Fault>>;

  /// What `item` asks, as content: the caller's own digest of it. `None` quarantines nothing.
  ///
  /// An item whose fingerprint was blamed for a lost state is refused with no call, as
  /// [`Quarantined`](crate::Unanswered::Quarantined), for as long as that fingerprint stays in the
  /// quarantine. The team remembers `quarantine` fingerprints, the oldest out first, and one that
  /// has left can be blamed once more.
  ///
  /// Each item is asked for once, by the member that takes it first, before its call: the team blames
  /// an item whose call never returns, and has to know its content by then. A batch is read whole
  /// there, and that time counts towards the member's stall timeout. A sender asks too, for as long as
  /// the quarantine holds anything. A team that remembers no fingerprint never asks: that is
  /// [`with_quarantine`](crate::TeamOptions::with_quarantine) of 0.
  ///
  /// A panic here is caught, and told to the observer: the item reads as one with no fingerprint,
  /// and is neither refused nor quarantined.
  fn fingerprint(item: &Self::Item) -> Option<Fingerprint> {
    let _ = item;
    None
  }

  /// The hook at a graceful stop, for the output that this state still holds back. It goes
  /// downstream through `tail`.
  ///
  /// In a keyed team it comes once for each stream that is still open and worked an item, after the
  /// last of its items: on the member that has the stream, or on the one that takes it for this.
  /// Other streams may still be worked after it, by the same member too. A stream that ended, that
  /// was given up, or that worked no item has none. Nor has a member that left the team before the
  /// stop, or a stream whose state went with such a member: what rests with a stream is finished by
  /// whoever takes it, and what is pinned to a member ends with it. In a pooled team, whose
  /// `Stream` is `()`, it comes once for each member that worked an item, as that member's last
  /// call.
  ///
  /// What it sends is filed under the last item that was worked, and goes below after that item's
  /// `settled`. One case apart: where that mark was owed to the team, since the downstream had
  /// panicked under the item's member, the tail may come first. A team keeps a copy of one settled
  /// item's [origin](crate::Claim::origin) for each open stream, or for each member of a pooled
  /// team.
  ///
  /// An aborting stop gives no hook that has not begun, and leaves one that runs its grace to
  /// return in. At a graceful stop's deadline a hook has the grace that
  /// [`Deadline::with_grace`](crate::Deadline::with_grace) gives, and none without it: then its
  /// member is taken out as the deadline comes, a task cancelled and a thread left behind, and what
  /// the hook still held back is lost.
  ///
  /// A hook is the body's call, like any other: one that hangs is taken out at the stall timeout,
  /// and one that panics loses its member's state, which is told as a loss. No item is blamed for
  /// either. What a thread that was taken out of service, or left behind at a stop's end, has in a
  /// [`send`](crate::Downstream::send) meanwhile may still arrive below, after its stream's end was
  /// told.
  fn finish(&mut self, stream: &mut Self::Stream, tail: &mut Tail<'_, Self::Output>) {
    let _ = (stream, tail);
  }
}

/// The same contract, awaited: the body of a task member. One call at a time for each member.
///
/// A body that computes without awaiting holds its runtime's worker: such work belongs on resident
/// threads, under [`Work`].
///
/// A body, its call's future, their drops, and the drop of what it is lent are
/// [caller code](crate#caller-code).
pub trait AsyncWork {
  /// What a turn lends the body. It is lent, and never given.
  type Item;
  /// What the body sends downstream, under the item that made it.
  type Output;
  /// What settles one item: the body's own word.
  type Answer;
  /// A failure that is not one item's.
  type Fault;
  /// What one stream keeps between its items: `()` where the items are independent.
  type Stream: Default;

  /// Works one turn: the items `turn` lends, with their stream's state.
  ///
  /// A turn of a pooled team has up to its lane's batch cap of items, one by default. A turn of a
  /// keyed or a pipelined team has one.
  ///
  /// # Errors
  ///
  /// As [`Work::work`]'s.
  fn work(
    &mut self,
    stream: &mut Self::Stream,
    turn: &mut AsyncTurn<'_, Self>,
  ) -> impl Future<Output = Result<(), Fault<Self::Fault>>> + Send;

  /// What `item` asks, as content: the caller's own digest of it. `None` quarantines nothing.
  ///
  /// An item whose fingerprint was blamed for a lost state is refused with no call, as
  /// [`Quarantined`](crate::Unanswered::Quarantined), for as long as that fingerprint stays in the
  /// quarantine. The team remembers `quarantine` fingerprints, the oldest out first, and one that
  /// has left can be blamed once more.
  ///
  /// Each item is asked for once, by the member that takes it first, before its call: the team blames
  /// an item whose call never returns, and has to know its content by then. A batch is read whole
  /// there, and that time counts towards the member's stall timeout. A sender asks too, for as long as
  /// the quarantine holds anything. A team that remembers no fingerprint never asks: that is
  /// [`with_quarantine`](crate::TeamOptions::with_quarantine) of 0.
  ///
  /// A panic here is caught, and told to the observer: the item reads as one with no fingerprint,
  /// and is neither refused nor quarantined.
  fn fingerprint(item: &Self::Item) -> Option<Fingerprint> {
    let _ = item;
    None
  }

  /// The hook at a graceful stop, awaited: what it sends, when it comes and what it costs is what
  /// [`Work::finish`] says. One that awaits a future of its own holds
  /// [`AsyncTail::stopping`] beside it.
  fn finish(
    &mut self,
    stream: &mut Self::Stream,
    tail: &mut AsyncTail<'_, Self::Output>,
  ) -> impl Future<Output = ()> + Send {
    let _ = (stream, tail);
    core::future::ready(())
  }
}

/// How a call into the body failed as a whole.
#[derive(Debug, vitrina::View)]
#[view(view = none, unwrap, try_unwrap)]
#[non_exhaustive]
pub enum Fault<F> {
  /// The state stands. What the turn left unanswered reads
  /// [`Faulted`](crate::Unanswered::Faulted).
  Recoverable(F),
  /// The state is broken. It is built again, under the supervision rule.
  Fatal(F),
}

impl<F: fmt::Display> fmt::Display for Fault<F> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Recoverable(fault) => write!(f, "the call failed, and its state stands: {fault}"),
      Self::Fatal(fault) => write!(f, "the call failed, and its state is lost: {fault}"),
    }
  }
}

impl<F: fmt::Debug + fmt::Display> std::error::Error for Fault<F> {}

/// An output that did not go downstream, handed back with the reason: the wait before a send
/// holds none.
///
/// A body that panics on [`Stopping`](Self::Stopping), [`Closed`](Self::Closed) or
/// [`GivenUp`](Self::GivenUp), as with `expect`, loses its member's state, and no other item of the
/// turn is blamed for it: each is asked again alone where it emitted nothing. A body that hangs on
/// one of the three leaves the turn's one other item [`Blamed`](crate::Unanswered::Blamed).
#[derive(vitrina::View)]
#[view(view = none, unwrap, try_unwrap)]
#[non_exhaustive]
pub enum EmitError<O> {
  /// The item it was made from was already answered.
  Answered(O),
  /// An aborting stop has begun, or a graceful stop's deadline has passed: the output is handed
  /// back, and its item is given up. It reads [`Stopped`](crate::Unanswered::Stopped), and a later
  /// answer for it is refused.
  Stopping(O),
  /// The downstream takes nothing more in for the item's lane: the output is handed back, and its
  /// item is given up. It reads [`Displaced`](crate::Unanswered::Displaced) with
  /// [`Undelivered`](crate::Displacement::Undelivered).
  Closed(O),
  /// The team gave the item up before this output: at a loss, at a stop, or because an earlier
  /// output of it did not go below. Or the team took this member's downstream away, and the item
  /// is given up at this output. Its outcome is settled, nothing more that it sends is taken, and
  /// its answer is refused.
  GivenUp(O),
}

impl<O> fmt::Debug for EmitError<O> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let variant = match self {
      Self::Answered(_) => "Answered",
      Self::Stopping(_) => "Stopping",
      Self::Closed(_) => "Closed",
      Self::GivenUp(_) => "GivenUp",
    };
    f.debug_tuple(variant).finish_non_exhaustive()
  }
}

impl<O> fmt::Display for EmitError<O> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(match self {
      Self::Answered(_) => "the item was already answered",
      Self::Stopping(_) => "the team is stopping",
      Self::Closed(_) => "the downstream is closed",
      Self::GivenUp(_) => "the team gave the item up",
    })
  }
}

impl<O> std::error::Error for EmitError<O> {}

/// An answer for an item that was already settled, handed back.
///
/// The item was settled before: by the body's own answer, or by the team, which gave it up. That
/// is so after every door that handed an output of the item back, whatever word that door
/// answered. And an answer that the team's give-up overtakes while it is being made is handed back
/// the same way: the item reads the team's outcome, and never both.
pub struct AlreadySettled<A>(A);

impl<A> AlreadySettled<A> {
  /// The answer that settled nothing.
  pub fn into_inner(self) -> A {
    self.0
  }

  /// `answer`, handed back.
  #[allow(dead_code, reason = "called from `MemberDoors`")]
  pub(crate) const fn new(answer: A) -> Self {
    Self(answer)
  }
}

impl<A> fmt::Debug for AlreadySettled<A> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("AlreadySettled").finish_non_exhaustive()
  }
}

impl<A> fmt::Display for AlreadySettled<A> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("the item was already settled")
  }
}

impl<A> std::error::Error for AlreadySettled<A> {}

/// The caller's own digest of an item's content.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Fingerprint([u8; 32]);

impl Fingerprint {
  /// The fingerprint `digest`: the caller's own digest of the content.
  pub const fn new(digest: [u8; 32]) -> Self {
    Self(digest)
  }

  /// The digest.
  pub const fn as_bytes(&self) -> &[u8; 32] {
    &self.0
  }
}

/// Which step of an [`Emit`] runs next. Each call of [`Doors::emit_step`] makes one refusal, one
/// write of the heartbeat, or one act, and moves this state to the step that follows.
#[allow(
  dead_code,
  reason = "driven from member threads, tasks, and the supervisor's driver"
)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EmitStep {
  /// Check for an immediate refusal, a kept `Closed` refusal of its lane, or write `Emitting`
  /// before polling.
  Begin,
  /// Poll the downstream (or look into a vacated cell, or flush if the output is already sent).
  Poll,
  /// Write `Working` after a send and its flush answered `Ready`, then answer `Ok`.
  SentWrite,
  /// Write `Working` after the downstream answered `Closed`, then hand the output back.
  ClosedWrite,
  /// Finish a `Closed` refusal after its `Working` write.
  GiveUpClosed,
  /// Write `Working` after a downstream panic was caught in `emit`, then give the item up.
  PanickedWrite,
  /// Give up the item after a downstream panic in `emit` and finish the door.
  GiveUpPanicked,
  /// Write `Working` after a wait answered `Pending` beside a raised stop.
  StopWrite,
  /// Finish a `Stopping` refusal after its `Working` write.
  GiveUpStopping,
  /// Write `Working` after the door met a closed cell.
  ClosedCellWrite,
  /// Finish a closed-cell refusal after its `Working` write.
  GiveUpClosedCell,
}

/// One `emit`, as its body holds it between two polls: the item it is filed under, the output
/// until it is sent, whether it was polled, and which step of its machine runs next.
///
/// An emit that is let go with its output unsent, as a body lets go a door that answered
/// `Pending`, lets that output go under a catch, with nobody to tell: the output's drop is the
/// caller's code, and its panic never leaves the emit's drop. That holds inside an unwind too, so
/// no output is kept back for a later drop: a destructor that runs during an unwind and catches a
/// panic inside itself does not abort the process. Only a panic that leaves a destructor during an
/// unwind does.
#[allow(dead_code, reason = "used by member loops and turn doors")]
pub(crate) struct Emit<O> {
  /// The item's place in the turn.
  pub(crate) at: usize,
  /// The output, until it is sent, or handed back.
  pub(crate) output: Option<O>,
  /// Whether the door was polled before.
  pub(crate) polled: bool,
  /// Which step of the door's machine runs next.
  pub(crate) step: EmitStep,
}

#[allow(dead_code, reason = "used by member loops and turn doors")]
impl<O> Emit<O> {
  /// The `emit` of `output`, filed under the item at `at`, and not polled yet.
  pub(crate) const fn new(at: usize, output: O) -> Self {
    Self {
      at,
      output: Some(output),
      polled: false,
      step: EmitStep::Begin,
    }
  }

  /// Whether the next step of this emit is polling the downstream (`EmitStep::Poll`).
  #[cfg(test)]
  pub(crate) const fn is_at_poll(&self) -> bool {
    matches!(self.step, EmitStep::Poll)
  }

  /// An emit whose output has already gone below and whose flush is pending, for tests and models.
  #[cfg(test)]
  pub(crate) const fn flushing(at: usize) -> Self {
    Self {
      at,
      output: None,
      polled: true,
      step: EmitStep::Begin,
    }
  }
}

impl<O> Drop for Emit<O> {
  /// Never unwinds: an output that was not sent is let go under a catch, with nobody to tell.
  fn drop(&mut self) {
    if let Some(output) = self.output.take() {
      discard(output);
    }
  }
}

/// A turn's doors, with the claim's and the downstream's types erased: what a [`Turn`] calls into.
#[allow(dead_code, reason = "used by member loops and turn doors")]
pub(crate) trait Doors<O, A> {
  /// Whether the item at `at` is settled.
  fn is_answered(&self, at: usize) -> bool;
  /// Whether the item at `at` is settled, and not by the body's answer: the team gave it up.
  fn is_given_up(&self, at: usize) -> bool;
  /// Whether the caller of the item at `at` let go since it was received.
  fn is_withdrawn(&self, at: usize) -> bool;
  /// Whether an aborting stop has begun, or this member's heartbeat holds the fence's mark.
  fn is_stopping(&self) -> bool;
  /// Notes that the body let go of a door that was polled before it answered, so its parked wait
  /// is cleaned up between polls; hands the flush that the door still waited for to the team's
  /// flusher; and writes the heartbeat as the body's own.
  fn door_dropped(&self);
  /// Notes that the body let go of a request door that was polled before it answered: a request that
  /// was sent is withdrawn at once; its parked reserve or reply is cleaned up between polls; and the
  /// heartbeat is written as the body's own.
  fn request_dropped(&self);
  /// Settles the item at `at` with `answer`, or hands `answer` back where it was settled before.
  fn answer(&mut self, at: usize, answer: A) -> Result<(), AlreadySettled<A>>;
  /// Notes that the body gives up the stream that the turn's item is of: it is interrupted once the
  /// turn has ended. A turn whose items have no stream notes nothing.
  fn give_up_stream(&mut self) {}
  /// One step of `emit`, which holds the door's own state: a refusal, a write of the heartbeat, or
  /// an act. Each runner steps it until [`Stepped::Park`] or [`Stepped::Done`].
  fn emit_step(
    &mut self,
    cx: &mut Context<'_>,
    emit: &mut Emit<O>,
  ) -> Stepped<Result<(), EmitError<O>>>;
  /// One poll of `emit`, stepping [`emit_step`](Self::emit_step) until it parks or answers.
  fn poll_emit(
    &mut self,
    cx: &mut Context<'_>,
    emit: &mut Emit<O>,
  ) -> Poll<Result<(), EmitError<O>>> {
    loop {
      match self.emit_step(cx, emit) {
        Stepped::Go => {}
        Stepped::Park => return Poll::Pending,
        Stepped::Done(answer) => return Poll::Ready(answer),
      }
    }
  }
  /// One step of `request`, which holds the door's own state: an immediate refusal, a write of the
  /// heartbeat, or an act. Each runner steps it until [`Stepped::Park`] or [`Stepped::Done`].
  fn request_step(&mut self, cx: &mut Context<'_>, request: &mut dyn RequestDrive) -> Stepped<()>;
  /// One poll of `request`, stepping [`request_step`](Self::request_step) until it parks or
  /// answers.
  fn poll_request(&mut self, cx: &mut Context<'_>, request: &mut dyn RequestDrive) -> Poll<()> {
    loop {
      match self.request_step(cx, request) {
        Stepped::Go => {}
        Stepped::Park => return Poll::Pending,
        Stepped::Done(()) => return Poll::Ready(()),
      }
    }
  }
}

/// Keeps an [`Emit`] alongside its turn's [`Doors`], noting [`Doors::door_dropped`] if the door is
/// dropped after being polled and before returning `Poll::Ready`.
struct EmitDrop<'d, O, A> {
  doors: &'d mut (dyn Doors<O, A> + Send),
  emit: Emit<O>,
  active: bool,
}

impl<O, A> Drop for EmitDrop<'_, O, A> {
  fn drop(&mut self) {
    if self.active {
      self.doors.door_dropped();
    }
    // `self.emit` drops right after this, letting any unsent output go under a catch.
  }
}

/// Keeps a [`Request`] alongside its turn's [`Doors`], noting [`Doors::request_dropped`] if the
/// door is dropped after being polled and before returning `Poll::Ready`.
struct RequestDrop<'d, O, A, K: Service> {
  doors: &'d mut (dyn Doors<O, A> + Send),
  request: Request<K>,
  active: bool,
}

impl<O, A, K: Service> Drop for RequestDrop<'_, O, A, K> {
  fn drop(&mut self) {
    if self.active {
      self.doors.request_dropped();
    }
    // `self.request` drops right after this, letting any unsent request or stashed reply go under
    // a catch.
  }
}

/// Shared turn state and doors for [`Turn`], [`AsyncTurn`], and the pipelined turns.
pub(crate) struct TurnDoors<'t, I, O, A> {
  items: &'t [I],
  /// Whether the turn's one item ends its stream: `false` in a pooled team.
  last: bool,
  doors: &'t mut (dyn Doors<O, A> + Send),
}

impl<'t, I, O, A> TurnDoors<'t, I, O, A> {
  pub(crate) fn new(items: &'t [I], last: bool, doors: &'t mut (dyn Doors<O, A> + Send)) -> Self {
    Self { items, last, doors }
  }

  pub(crate) fn items(&self) -> &'t [I] {
    self.items
  }

  pub(crate) fn is_answered(&self, at: usize) -> bool {
    self.assert_lent(at);
    self.doors.is_answered(at)
  }

  pub(crate) fn is_given_up(&self, at: usize) -> bool {
    self.assert_lent(at);
    self.doors.is_given_up(at)
  }

  pub(crate) fn is_withdrawn(&self, at: usize) -> bool {
    self.assert_lent(at);
    self.doors.is_withdrawn(at)
  }

  pub(crate) fn is_last(&self, at: usize) -> bool {
    self.assert_lent(at);
    self.last
  }

  pub(crate) fn is_stopping(&self) -> bool {
    self.doors.is_stopping()
  }

  /// The `emit` of a turn on a thread, which parks on `member`, and polls with `waker`.
  pub(crate) fn emit(
    &mut self,
    at: usize,
    output: O,
    member: &MemberWaker,
    waker: &Waker,
  ) -> Result<(), EmitError<O>> {
    let mut emit = self.emit_of(at, output);
    let mut cx = Context::from_waker(waker);
    loop {
      match self.doors.emit_step(&mut cx, &mut emit) {
        Stepped::Go => {}
        Stepped::Park => park(member),
        Stepped::Done(answer) => return answer,
      }
    }
  }

  /// The `emit` of an awaited turn. A position that names no item panics at the call, and not at
  /// the first poll.
  pub(crate) fn emit_awaited(
    &mut self,
    at: usize,
    output: O,
  ) -> impl Future<Output = Result<(), EmitError<O>>> {
    let emit = self.emit_of(at, output);
    let mut state = EmitDrop {
      doors: &mut *self.doors,
      emit,
      active: false,
    };
    async move {
      poll_fn(|cx| {
        state.active = true;
        match state.doors.poll_emit(cx, &mut state.emit) {
          Poll::Pending => Poll::Pending,
          Poll::Ready(answer) => {
            state.active = false;
            Poll::Ready(answer)
          }
        }
      })
      .await
    }
  }

  /// The `request` of a turn on a thread, which parks on `member`, and polls with `waker`.
  #[expect(
    clippy::result_large_err,
    reason = "the error variant carries the public RequestError type"
  )]
  pub(crate) fn request<K: Service>(
    &mut self,
    lane: K::Lane,
    request: K::Request,
    member: &MemberWaker,
    waker: &Waker,
  ) -> Result<K::Response, RequestError<K::Error, K::Fault>> {
    let mut request = Request::<K>::new(lane, request);
    let mut cx = Context::from_waker(waker);
    loop {
      match self.doors.request_step(&mut cx, &mut request) {
        Stepped::Go => {}
        Stepped::Park => park(member),
        Stepped::Done(()) => return request.take_answer(),
      }
    }
  }

  /// The `request` of an awaited turn.
  #[expect(
    clippy::result_large_err,
    reason = "the error variant carries the public RequestError type"
  )]
  pub(crate) fn request_awaited<K: Service>(
    &mut self,
    lane: K::Lane,
    request: K::Request,
  ) -> impl Future<Output = Result<K::Response, RequestError<K::Error, K::Fault>>> {
    let mut state = RequestDrop {
      doors: &mut *self.doors,
      request: Request::<K>::new(lane, request),
      active: false,
    };
    async move {
      poll_fn(|cx| {
        state.active = true;
        match state.doors.poll_request(cx, &mut state.request) {
          Poll::Pending => Poll::Pending,
          Poll::Ready(()) => {
            state.active = false;
            Poll::Ready(state.request.take_answer())
          }
        }
      })
      .await
    }
  }

  pub(crate) fn answer(&mut self, at: usize, answer: A) -> Result<(), AlreadySettled<A>> {
    if at >= self.items.len() {
      // The answer is the caller's: it is let go under a catch of its own before the panic, so
      // that a drop of it that panics never runs inside that panic's unwind.
      discard(answer);
      self.not_lent(at);
    }
    self.doors.answer(at, answer)
  }

  pub(crate) fn give_up_stream(&mut self) {
    self.doors.give_up_stream();
  }

  /// The `emit` of `output`, filed under the item at `at`, and not polled yet. Panics where `at`
  /// names no item of the turn.
  fn emit_of(&self, at: usize, output: O) -> Emit<O> {
    if at >= self.items.len() {
      // The output is the caller's: it is let go under a catch of its own before the panic, so
      // that a drop of it that panics never runs inside that panic's unwind.
      discard(output);
      self.not_lent(at);
    }
    Emit::new(at, output)
  }

  /// Panics where `at` names no item of the turn.
  fn assert_lent(&self, at: usize) {
    if at >= self.items.len() {
      self.not_lent(at);
    }
  }

  /// The panic of a position that names no item of the turn.
  fn not_lent(&self, at: usize) -> ! {
    let len = self.items.len();
    panic!("the turn lends {len} items, and has none at position {at}")
  }
}

/// One turn of a member, lent to [`Work::work`]: the items it lends the body, and the doors
/// through which the body answers each, emits what it makes, and asks another team.
///
/// A door that takes a position takes an index into [`items`](Self::items). A position past its
/// end is the body's defect, and the door panics, as an index does.
///
/// A turn is `Send` where its items are `Sync`, so a body may move its `&mut Turn` to another
/// thread; it is never `Sync`, so no two threads use its doors at once.
pub struct Turn<'t, W: Work + ?Sized> {
  inner: TurnDoors<'t, W::Item, W::Output, W::Answer>,
  member: &'t MemberWaker,
  waker: &'t Waker,
}

impl<'t, W: Work + ?Sized> Turn<'t, W> {
  /// The turn that lends `items` through `doors`, parking on `member` and polling with `waker`.
  /// `last`: its one item ends its stream.
  pub(crate) fn new(
    items: &'t [W::Item],
    last: bool,
    doors: &'t mut (dyn Doors<W::Output, W::Answer> + Send),
    member: &'t MemberWaker,
    waker: &'t Waker,
  ) -> Self {
    Self {
      inner: TurnDoors::new(items, last, doors),
      member,
      waker,
    }
  }

  /// What the turn is made of, for a turn of the same types over the same doors.
  #[cfg(all(feature = "test-util", not(loom)))]
  #[allow(clippy::type_complexity, reason = "the parts of one turn")]
  pub(crate) fn split(
    &mut self,
  ) -> (
    &'t [W::Item],
    bool,
    &mut (dyn Doors<W::Output, W::Answer> + Send),
    &'t MemberWaker,
    &'t Waker,
  ) {
    let doors: &mut (dyn Doors<W::Output, W::Answer> + Send) = &mut *self.inner.doors;
    (
      self.inner.items,
      self.inner.last,
      doors,
      self.member,
      self.waker,
    )
  }

  /// The items the turn lends, in the order they left the team's queue. The slice outlives a
  /// borrow of the turn.
  pub fn items(&self) -> &'t [W::Item] {
    self.inner.items()
  }

  /// Whether the item at `at` is settled: by its answer, or by the supervisor, which gave it up.
  ///
  /// # Panics
  ///
  /// Where `at` is past the end of [`items`](Self::items).
  pub fn is_answered(&self, at: usize) -> bool {
    self.inner.is_answered(at)
  }

  /// Whether the item at `at` is settled, and not by the body's answer: the team gave it up.
  ///
  /// A body that holds an outside effect for the item reads this before it commits.
  ///
  /// # Panics
  ///
  /// Where `at` is past the end of [`items`](Self::items).
  pub fn is_given_up(&self, at: usize) -> bool {
    self.inner.is_given_up(at)
  }

  /// Whether the caller of the item at `at` let go of it since it was received. `false` once the
  /// item is settled.
  ///
  /// # Panics
  ///
  /// Where `at` is past the end of [`items`](Self::items).
  pub fn is_withdrawn(&self, at: usize) -> bool {
    self.inner.is_withdrawn(at)
  }

  /// Whether the item at `at` ends its stream. `false` in a pooled team, whose items belong to no
  /// stream.
  ///
  /// # Panics
  ///
  /// Where `at` is past the end of [`items`](Self::items).
  pub fn is_last(&self, at: usize) -> bool {
    self.inner.is_last(at)
  }

  /// Whether an aborting stop has begun, or this member was taken out of service.
  pub fn is_stopping(&self) -> bool {
    self.inner.is_stopping()
  }

  /// Sends `output` downstream, filed under the item at `at`.
  ///
  /// Waits for room below, and then for the flush; an aborting stop ends either wait; it parks
  /// whichever thread calls it. `Ok(())` says that the output went below. Where the team gave the
  /// item up while its flush was pending, `Ok(())` stands beside that, and
  /// [`is_given_up`](Self::is_given_up) says so.
  ///
  /// # Errors
  ///
  /// [`EmitError`], with `output` handed back: [`EmitError::Answered`] where the item was already
  /// answered; [`EmitError::Stopping`] where an aborting stop began or a graceful stop's deadline
  /// passed; [`EmitError::Closed`] where the downstream takes nothing more in for the item's lane;
  /// or [`EmitError::GivenUp`] where the team gave the item up before or at this output. After
  /// `Stopping` or `Closed`, the item is given up and a later [`answer`](Self::answer) for it is
  /// refused.
  ///
  /// # Panics
  ///
  /// Where `at` is past the end of [`items`](Self::items).
  pub fn emit(&mut self, at: usize, output: W::Output) -> Result<(), EmitError<W::Output>> {
    self.inner.emit(at, output, self.member, self.waker)
  }

  /// Asks service `K` on `lane` with `request`, waiting for room in the service's lane and then
  /// for its reply; parks whichever thread calls it.
  ///
  /// The wait counts as the service's time, not this member's stall time. An aborting stop, or a
  /// graceful stop whose deadline has passed, ends the wait and withdraws the request.
  ///
  /// Teams must not form a request cycle: two teams waiting on each other's services deadlock with
  /// neither blamed as stalled.
  ///
  /// # Errors
  ///
  /// [`RequestError::Failed`] where the service answered with its own error;
  /// [`RequestError::Unanswered`] where the request was refused, withdrawn on a stop, or left
  /// unanswered by the service; or [`RequestError::Undeclared`] where this team was not handed
  /// `service` through [`Parts::with_service`](crate::Parts::with_service).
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

  /// Settles the item at `at` with the body's own word, at once: its caller has its reply while
  /// the rest of the turn is still worked. An item is answered once.
  ///
  /// # Errors
  ///
  /// [`AlreadySettled`], with `answer` handed back, where the item was settled before: by an
  /// earlier answer, or by the team, which gave it up. Nothing is settled again.
  ///
  /// # Panics
  ///
  /// Where `at` is past the end of [`items`](Self::items).
  pub fn answer(&mut self, at: usize, answer: W::Answer) -> Result<(), AlreadySettled<W::Answer>> {
    self.inner.answer(at, answer)
  }

  /// Gives up the stream that the turn's item belongs to, at the end of this turn.
  ///
  /// May be called before or after answering the item in hand, including when that item is the
  /// stream's last item. The item in hand keeps its own answer; anything still queued in the
  /// stream reads [`Displaced`](crate::Unanswered::Displaced) with
  /// [`Displacement::GivenUp`](crate::Displacement::GivenUp) when the turn ends; the stream's
  /// state is dropped while this member's state stands and no loss is counted; and the downstream
  /// hears [`Downstream::ended`](crate::Downstream::ended) with
  /// [`Fate::GivenUp`](crate::Fate::GivenUp).
  ///
  /// In a pooled team, whose items belong to no stream, this does nothing.
  pub fn give_up_stream(&mut self) {
    self.inner.give_up_stream();
  }
}

impl<W: Work + ?Sized> fmt::Debug for Turn<'_, W> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("Turn").finish_non_exhaustive()
  }
}

/// One turn of a task member, lent to [`AsyncWork::work`]: the doors of [`Turn`], where emitting
/// and requesting are awaited.
///
/// A door that takes a position takes an index into [`items`](Self::items). A position past its
/// end is the body's defect, and the door panics, as an index does.
///
/// An awaited turn is `Send` where its items are `Sync`; it is never `Sync`, so no two tasks use
/// its doors at once.
///
/// It lends one awaited door at a time: a door borrows the turn until it is dropped, or its answer
/// was taken. One after another builds:
///
/// ```
/// use resident::{AsyncTurn, AsyncWork};
///
/// async fn emit_twice<W: AsyncWork<Output = u64>>(turn: &mut AsyncTurn<'_, W>) {
///   let _ = turn.emit(0, 1).await;
///   let _ = turn.emit(0, 2).await;
/// }
/// ```
///
/// Two held at once do not:
///
/// ```compile_fail,E0499
/// use resident::{AsyncTurn, AsyncWork};
///
/// async fn emit_twice<W: AsyncWork<Output = u64>>(turn: &mut AsyncTurn<'_, W>) {
///   let first = turn.emit(0, 1);
///   let second = turn.emit(0, 2);
///   let _ = first.await;
///   let _ = second.await;
/// }
/// ```
pub struct AsyncTurn<'t, W: AsyncWork + ?Sized> {
  inner: TurnDoors<'t, W::Item, W::Output, W::Answer>,
  ends: Ends<'t>,
}

impl<'t, W: AsyncWork + ?Sized> AsyncTurn<'t, W> {
  /// The awaited turn that lends `items` through `doors`, of the member that `ends` tells of its
  /// end. `last`: its one item ends its stream.
  pub(crate) fn new(
    items: &'t [W::Item],
    last: bool,
    doors: &'t mut (dyn Doors<W::Output, W::Answer> + Send),
    ends: Ends<'t>,
  ) -> Self {
    Self {
      inner: TurnDoors::new(items, last, doors),
      ends,
    }
  }

  /// What the turn is made of, for a turn of the same types over the same doors.
  #[cfg(all(feature = "test-util", not(loom)))]
  #[allow(clippy::type_complexity, reason = "the parts of one turn")]
  pub(crate) fn split(
    &mut self,
  ) -> (
    &'t [W::Item],
    bool,
    &mut (dyn Doors<W::Output, W::Answer> + Send),
    Ends<'t>,
  ) {
    let doors: &mut (dyn Doors<W::Output, W::Answer> + Send) = &mut *self.inner.doors;
    (self.inner.items, self.inner.last, doors, self.ends)
  }

  /// The items the turn lends, in the order they left the team's queue. The slice outlives a
  /// borrow of the turn.
  pub fn items(&self) -> &'t [W::Item] {
    self.inner.items()
  }

  /// Whether the item at `at` is settled: by its answer, or by the supervisor, which gave it up.
  ///
  /// # Panics
  ///
  /// Where `at` is past the end of [`items`](Self::items).
  pub fn is_answered(&self, at: usize) -> bool {
    self.inner.is_answered(at)
  }

  /// Whether the item at `at` is settled, and not by the body's answer: the team gave it up.
  ///
  /// A body that holds an outside effect for the item reads this before it commits.
  ///
  /// # Panics
  ///
  /// Where `at` is past the end of [`items`](Self::items).
  pub fn is_given_up(&self, at: usize) -> bool {
    self.inner.is_given_up(at)
  }

  /// Whether the caller of the item at `at` let go of it since it was received. `false` once the
  /// item is settled.
  ///
  /// # Panics
  ///
  /// Where `at` is past the end of [`items`](Self::items).
  pub fn is_withdrawn(&self, at: usize) -> bool {
    self.inner.is_withdrawn(at)
  }

  /// Whether the item at `at` ends its stream. `false` in a pooled team, whose items belong to no
  /// stream.
  ///
  /// # Panics
  ///
  /// Where `at` is past the end of [`items`](Self::items).
  pub fn is_last(&self, at: usize) -> bool {
    self.inner.is_last(at)
  }

  /// Whether an aborting stop has begun, or this member was taken out of service.
  pub fn is_stopping(&self) -> bool {
    self.inner.is_stopping()
  }

  /// Waits until an aborting stop begins: one that was asked for, or a graceful stop whose deadline
  /// passed.
  ///
  /// It is no door, and it borrows no turn. So a body holds it beside a door, or beside a future of
  /// its own, and lets that one go once the stop has come; what the turn then leaves unanswered is
  /// settled for it. It is safe to drop at any time, and answers again at once where it is polled
  /// again.
  ///
  /// ```
  /// use core::{
  ///   future::{Future, poll_fn},
  ///   pin::pin,
  ///   task::Poll,
  /// };
  ///
  /// use resident::{AsyncTurn, AsyncWork};
  ///
  /// /// Emits what `ready`, a future of the body's own, answers; or lets it go at a stop.
  /// async fn emit_when_ready<W: AsyncWork<Output = u64>>(
  ///   turn: &mut AsyncTurn<'_, W>,
  ///   ready: impl Future<Output = u64>,
  /// ) {
  ///   let mut stopping = pin!(turn.stopping());
  ///   let mut ready = pin!(ready);
  ///   let answer = poll_fn(|cx| {
  ///     if stopping.as_mut().poll(cx).is_ready() {
  ///       return Poll::Ready(None);
  ///     }
  ///     ready.as_mut().poll(cx).map(Some)
  ///   })
  ///   .await;
  ///   if let Some(answer) = answer {
  ///     let _ = turn.emit(0, answer).await;
  ///   }
  /// }
  /// ```
  ///
  /// Its time is the body's own: a body that awaits nothing else is fenced at its stall timeout.
  /// Such a body also keeps a graceful stop waiting, until that stop's deadline, where it has one:
  /// hold this wait beside something that ends.
  /// Where this member is taken out of service, nothing wakes this wait, since its task is
  /// cancelled; a poll of it then answers, as [`is_stopping`](Self::is_stopping) does.
  pub fn stopping(&self) -> impl Future<Output = ()> + Send + use<'t, W> {
    self.ends.wait()
  }

  /// Sends `output` downstream, filed under the item at `at`, waiting asynchronously for room
  /// below and then for the flush.
  ///
  /// An awaited door is safe to drop before it answers: dropping one before its output was sent
  /// sends nothing and drops the unsent output safely; dropping one whose output was sent leaves
  /// the flush to the team; dropping one that was never polled notes nothing. Its wait counts as
  /// the downstream's time for as long as its body polls it at each poll of its task: hold it
  /// alone, or in a combinator that polls every branch. Inside one poll that is the time after the
  /// door was polled, while it stays pending; the time before that, and the time after it was
  /// dropped, is the body's own. A door that its body leaves unpolled for a whole sample period,
  /// with the task parked, loses its place in its line and any grant it held: its next poll starts
  /// its wait again, at the back. Held in a combinator that polls only what was woken, beside a
  /// sibling that stays busy, its wait reads as the body's own time: over a downstream that stays
  /// stuck, such a member is fenced at each stall timeout, with nobody blamed, and those losses,
  /// which are in no stage, retire it; a body that holds its door alone waits instead.
  ///
  /// `Ok(())` says that the output went below. Where the team gave the item up while its flush was
  /// pending, `Ok(())` stands beside that, and [`is_given_up`](Self::is_given_up) says so.
  ///
  /// # Errors
  ///
  /// [`EmitError`], with `output` handed back: [`EmitError::Answered`] where the item was already
  /// answered; [`EmitError::Stopping`] where an aborting stop began or a graceful stop's deadline
  /// passed; [`EmitError::Closed`] where the downstream takes nothing more in for the item's lane;
  /// or [`EmitError::GivenUp`] where the team gave the item up before or at this output. After
  /// `Stopping` or `Closed`, the item is given up and a later [`answer`](Self::answer) for it is
  /// refused.
  ///
  /// # Panics
  ///
  /// Where `at` is past the end of [`items`](Self::items), or where the returned future is polled
  /// again after it has answered.
  pub fn emit(
    &mut self,
    at: usize,
    output: W::Output,
  ) -> impl Future<Output = Result<(), EmitError<W::Output>>> {
    self.inner.emit_awaited(at, output)
  }

  /// Asks service `K` on `lane` with `request`, waiting asynchronously for room in the service's
  /// lane and then for its reply.
  ///
  /// An awaited door is safe to drop before it answers: dropping one before its request was sent
  /// sends nothing and drops the unsent request safely; dropping one after it was sent withdraws
  /// the request; dropping one that was never polled notes nothing. Its wait counts as the
  /// service's time for as long as its body polls it at each poll of its task: hold it alone, or in
  /// a combinator that polls every branch. Inside one poll that is the time after the door was
  /// polled, while it stays pending; the time before that, and the time after it was dropped, is
  /// the body's own. A door that its body leaves unpolled for a whole sample period, with the task
  /// parked, loses its place in the service's line and any grant it held: its next poll starts its
  /// reserve again, at the back (once sent, a parked reply stays with the member). Held in a
  /// combinator that polls only what was woken, beside a sibling that stays busy, its wait reads as
  /// the body's own time: over a service that stays stuck, such a member is fenced at each stall
  /// timeout, with nobody blamed, and those losses, which are in no stage, retire it; a body that
  /// holds its door alone waits instead.
  ///
  /// Teams must not form a request cycle: two teams waiting on each other's services deadlock with
  /// neither blamed as stalled.
  ///
  /// # Errors
  ///
  /// [`RequestError::Failed`] where the service answered with its own error;
  /// [`RequestError::Unanswered`] where the request was refused, withdrawn on a stop, or left
  /// unanswered by the service; or [`RequestError::Undeclared`] where this team was not handed
  /// `service` through [`Parts::with_service`](crate::Parts::with_service).
  ///
  /// # Panics
  ///
  /// Where the returned future is polled again after it has answered.
  #[expect(
    clippy::result_large_err,
    reason = "the error variant carries the public RequestError type"
  )]
  pub fn request<K: Service>(
    &mut self,
    service: K,
    lane: K::Lane,
    request: K::Request,
  ) -> impl Future<Output = Result<K::Response, RequestError<K::Error, K::Fault>>>
  where
    W: Calls<K>,
  {
    let _ = service;
    self.inner.request_awaited::<K>(lane, request)
  }

  /// Settles the item at `at` with the body's own word, at once: its caller has its reply while
  /// the rest of the turn is still worked. An item is answered once.
  ///
  /// # Errors
  ///
  /// [`AlreadySettled`], with `answer` handed back, where the item was settled before: by an
  /// earlier answer, or by the team, which gave it up. Nothing is settled again.
  ///
  /// # Panics
  ///
  /// Where `at` is past the end of [`items`](Self::items).
  pub fn answer(&mut self, at: usize, answer: W::Answer) -> Result<(), AlreadySettled<W::Answer>> {
    self.inner.answer(at, answer)
  }

  /// Gives up the stream that the turn's item belongs to, at the end of this turn.
  ///
  /// May be called before or after answering the item in hand, including when that item is the
  /// stream's last item. The item in hand keeps its own answer; anything still queued in the
  /// stream reads [`Displaced`](crate::Unanswered::Displaced) with
  /// [`Displacement::GivenUp`](crate::Displacement::GivenUp) when the turn ends; the stream's
  /// state is dropped while this member's state stands and no loss is counted; and the downstream
  /// hears [`Downstream::ended`](crate::Downstream::ended) with
  /// [`Fate::GivenUp`](crate::Fate::GivenUp).
  ///
  /// In a pooled team, whose items belong to no stream, this does nothing.
  pub fn give_up_stream(&mut self) {
    self.inner.give_up_stream();
  }
}

impl<W: AsyncWork + ?Sized> fmt::Debug for AsyncTurn<'_, W> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("AsyncTurn").finish_non_exhaustive()
  }
}

#[cfg(test)]
mod tests;
