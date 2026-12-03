//! The body's contract: what a member's state does with the items of one turn.

use core::{fmt, marker::PhantomData};

/// The body's contract, on a resident thread: a member's state, which works one turn of items at
/// a time.
///
/// `Self` is the state a [`Build`](crate::Build) builds, on the member's own thread. A turn lends
/// it the items it took, in the order they left the team's queue. The body answers each item,
/// sends downstream what it makes under the item that made it, and may ask another team. What a
/// turn leaves unanswered is settled for it, by name.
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
  fn fingerprint(item: &Self::Item) -> Option<Fingerprint> {
    let _ = item;
    None
  }

  /// The hook at a graceful stop: once for each stream still open on this member that worked an
  /// item; where `Stream = ()`, once for a member that worked one. A stream that worked no item has
  /// nothing to file a tail under, and is given no hook. What it sends goes downstream through
  /// `tail`.
  fn finish(&mut self, stream: &mut Self::Stream, tail: &mut Tail<'_, Self::Output>) {
    let _ = (stream, tail);
  }
}

/// The same contract, awaited: the body of a task member. One call at a time for each member.
///
/// A body that computes without awaiting holds its runtime's worker: such work belongs on resident
/// threads, under [`Work`].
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
  fn fingerprint(item: &Self::Item) -> Option<Fingerprint> {
    let _ = item;
    None
  }

  /// The hook at a graceful stop: once for each stream still open on this member that worked an
  /// item; where `Stream = ()`, once for a member that worked one. A stream that worked no item has
  /// nothing to file a tail under, and is given no hook. What it sends goes downstream through
  /// `tail`.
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
#[derive(Debug)]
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
pub enum EmitError<O> {
  /// The item it was made from was already answered.
  Answered(O),
  /// An aborting stop has begun, or a graceful stop's deadline has passed.
  Stopping(O),
  /// The downstream is closed.
  Closed(O),
}

impl<O> fmt::Debug for EmitError<O> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let variant = match self {
      Self::Answered(_) => "Answered",
      Self::Stopping(_) => "Stopping",
      Self::Closed(_) => "Closed",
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
    })
  }
}

impl<O> std::error::Error for EmitError<O> {}

/// An answer for an item that was already settled, handed back. The item was settled by the
/// body's own answer, or by the supervisor at a stall.
pub struct AlreadySettled<A>(A);

impl<A> AlreadySettled<A> {
  /// The answer that settled nothing.
  pub fn into_inner(self) -> A {
    self.0
  }

  /// `answer`, handed back.
  #[allow(dead_code, reason = "used from part 1b")]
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

/// One turn of a member, lent to [`Work::work`]: the items it lends the body, and the doors
/// through which the body answers each, emits what it makes, and asks another team.
pub struct Turn<'t, W: Work + ?Sized> {
  _marker: PhantomData<fn() -> (&'t (), *const W)>,
}

impl<W: Work + ?Sized> fmt::Debug for Turn<'_, W> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("Turn").finish_non_exhaustive()
  }
}

/// One turn of a task member, lent to [`AsyncWork::work`]: the doors of [`Turn`], where emitting
/// and asking another team are awaited.
pub struct AsyncTurn<'t, W: AsyncWork + ?Sized> {
  _marker: PhantomData<fn() -> (&'t (), *const W)>,
}

impl<W: AsyncWork + ?Sized> fmt::Debug for AsyncTurn<'_, W> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("AsyncTurn").finish_non_exhaustive()
  }
}

/// What a body may still send in a [`finish`](Work::finish): it answers nothing, since no item
/// is in hand.
pub struct Tail<'t, O> {
  _marker: PhantomData<fn() -> (&'t (), O)>,
}

impl<O> fmt::Debug for Tail<'_, O> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("Tail").finish_non_exhaustive()
  }
}

/// What a task member's body may still send in a [`finish`](AsyncWork::finish): as [`Tail`],
/// awaited.
pub struct AsyncTail<'t, O> {
  _marker: PhantomData<fn() -> (&'t (), O)>,
}

impl<O> fmt::Debug for AsyncTail<'_, O> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("AsyncTail").finish_non_exhaustive()
  }
}
