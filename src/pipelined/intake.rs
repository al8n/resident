//! How a pipelined member takes its turns: an `advance`, or a closed stream's state to drop, as a
//! keyed member takes its own; or, where there is neither, one item of any stream, to prepare it.
//!
//! What a member takes of a stream stands in its intake, or is handed over, before a wake that a
//! door of that stream owes is made: so a waker that panics loses nothing.

use core::task::{Context, Poll};

use hybrid_array::ArraySize;

use crate::{
  CallbackKind, Claim, Displacement,
  acts::Acts,
  after::{After, One},
  catch::{Caught, dispose, let_go},
  cell::Took,
  entry::{Ahead, Checked, Claimed, Kept, Made},
  fact::TurnKind,
  intake::{Finishing, Intake},
  keyed::{Mobility, intake::KeyedIntake, intake::KeyedSeed, intake::RestedAs},
  lists::{Look, Looked, Ticket},
  member::{Filed, Opened, TAKES_PER_POLL},
  sync::lock,
  table::{Fates, Stream, open_from},
};

/// A stream of a pipelined team: `R` is what rests of its state, and `P` what a `prepare` makes.
type Piped<I, G, R, N, P> = Stream<I, G, R, N, Ahead<I, G, P>>;

/// The item that a member prepares: whose it is, and where it stands there.
struct Preparing<I, G: Claim, R, N: ArraySize, P> {
  stream: Piped<I, G, R, N, P>,
  ordinal: u64,
  /// Whether it is prepared for the second time.
  again: bool,
}

/// Keyed intake layer wrapped by a pipelined member's intake.
type PipelinedKeyedIntake<K, C, I, G, S, M, N, P> =
  KeyedIntake<K, C, I, G, S, M, N, Ahead<I, G, P>>;

/// In-flight prepare state held by a pipelined intake.
type PreparingItem<I, G, S, M, N, P> = Preparing<I, G, RestedAs<G, S, M>, N, P>;

/// One pipelined stream handle held by a member intake.
#[cfg(all(test, not(loom)))]
type PipedHandle<I, G, S, M, N, P> = Piped<I, G, RestedAs<G, S, M>, N, P>;

/// A pipelined member's intake.
pub(crate) struct PipelinedIntake<K, C, I, G, S, M, N, P>
where
  I: Send,
  G: Claim<Fault: Send>,
  M: Mobility<S>,
  N: ArraySize,
  P: Send,
{
  /// The stream that is out with this member, as a keyed member holds it.
  own: PipelinedKeyedIntake<K, C, I, G, S, M, N, P>,
  /// The item that this member prepares: none in an `advance`.
  preparing: Option<PreparingItem<I, G, S, M, N, P>>,
  /// What a take brought, until it is lent.
  hand: Option<Kept<I, G>>,
  /// What a `prepare` made: the front's, until its `advance` is called; or this member's own, from
  /// the return of its `prepare` until it rests.
  made: Option<Made<G, P>>,
}

impl<K, C, I, G, S, M, N, P> PipelinedIntake<K, C, I, G, S, M, N, P>
where
  I: Send,
  G: Claim<Fault: Send>,
  M: Mobility<S>,
  N: ArraySize,
  P: Send,
{
  /// Lets go of whatever it holds, each under a catch: an item that was not lent, what a `prepare`
  /// made, and every stream's state.
  fn empty(&mut self, caught: &mut Vec<Caught>) {
    if let Some(kept) = self.hand.take() {
      drop_kept(kept, caught);
    }
    if let Some(made) = self.made.take() {
      let_go(made, CallbackKind::Drop, caught);
    }
    if let Some(Preparing { stream, .. }) = self.preparing.take() {
      let_go(stream, CallbackKind::Drop, caught);
    }
    self.own.empty(caught);
  }
}

impl<K, C, I, G, S, M, N, P> PipelinedIntake<K, C, I, G, S, M, N, P>
where
  K: Eq + Send + Sync + 'static,
  C: Ord + Send + Sync + 'static,
  I: Send + 'static,
  G: Claim<Fault: Send + 'static>,
  S: Default + 'static,
  M: Mobility<S>,
  N: ArraySize,
  P: Send + 'static,
{
  /// This member takes what `stream` asked for under `ticket`. Whether it has an item to prepare;
  /// `false`: there was none for it, and it looks again.
  pub(crate) fn claim(
    &mut self,
    stream: Piped<I, G, RestedAs<G, S, M>, N, P>,
    ticket: Ticket,
    caught: &mut Vec<Caught>,
  ) -> bool {
    let me = self.own.me;
    let (claimed, wakes) = stream.claim(me, ticket);
    match claimed {
      Claimed::Stale => {
        wakes.wake(caught);
        let_go(stream, CallbackKind::Drop, caught);
      }
      Claimed::Again(ordinal, kept) => {
        self.hand = Some(kept);
        self.preparing = Some(Preparing {
          stream,
          ordinal,
          again: true,
        });
        wakes.wake(caught);
      }
      Claimed::Take => {
        // In front of the pop, which may wake a producer: its waker keeps none of these waiting.
        wakes.wake(caught);
        stream.queue().pop(&mut self.own.popped, caught);
        let Some(received) = self.own.popped.pop() else {
          stream.dry(me).wake(caught);
          let_go(stream, CallbackKind::Drop, caught);
          return false;
        };
        let kept = open_from(&stream, received);
        let at = kept.1.first().unwrap_or_default();
        let (placed, wakes) = stream.taken(me, at);
        if placed {
          self.hand = Some(kept);
          self.preparing = Some(Preparing {
            stream,
            ordinal: at.ordinal,
            again: false,
          });
          wakes.wake(caught);
        } else {
          let mut after = After::default();
          self
            .own
            .table
            .hand_over(&stream, kept, wakes, &mut after, caught);
          // A take works nothing off: the flusher does, and was woken for it.
          after.let_go(caught);
          let_go(stream, CallbackKind::Drop, caught);
        }
      }
    }
    self.hand.is_some()
  }
}

impl<K, C, I, G, S, M, N, P> Intake for PipelinedIntake<K, C, I, G, S, M, N, P>
where
  K: Eq + Send + Sync + 'static,
  C: Ord + Send + Sync + 'static,
  I: Send + 'static,
  G: Claim<Fault: Send + 'static>,
  S: Default + 'static,
  M: Mobility<S>,
  N: ArraySize,
  P: Send + 'static,
{
  type Item = I;
  type Claim = G;
  type Stream = S;
  type Lanes = N;
  type Made = Made<G, P>;
  type Seed = KeyedSeed<K, C, I, G, S, M, N, Ahead<I, G, P>>;

  const STREAMS: bool = true;

  fn new(seed: Self::Seed) -> Self {
    Self {
      own: KeyedIntake::over(seed),
      preparing: None,
      hand: None,
      made: None,
    }
  }

  /// Each turn of the loop spends one listing, or one ask, or ends the poll. As a keyed member's,
  /// the turns have an end, and nothing is parked here.
  fn poll_take(&mut self, _cx: &mut Context<'_>, caught: &mut Vec<Caught>) -> Poll<Took> {
    for _ in 0..TAKES_PER_POLL {
      let Looked {
        look,
        let_go: before,
        wakes,
      } = self.own.table.lists.look(self.own.me);
      wakes.wake(caught);
      #[cfg(all(test, not(loom)))]
      crate::fixtures::keyed::looked();
      if let Some((stream, _)) = before {
        // It may be the last handle on a stream whose state rests in it.
        let_go(stream, CallbackKind::Drop, caught);
      }
      let (stream, ticket) = match look {
        Look::Own(stream, ticket) => (stream, ticket),
        Look::Unassigned(stream, ticket) => {
          // Whatever the table answers, the front decides: where the stream is not this member's,
          // it finds nothing here, and is listed again.
          lock(&self.own.table.streams).assign(stream.id(), self.own.me);
          (stream, ticket)
        }
        Look::Prepare(stream, ticket) => {
          if self.claim(stream, ticket, caught) {
            return Poll::Ready(Took::Work);
          }
          continue;
        }
        Look::Waiting => return Poll::Pending,
        Look::Ended => return Poll::Ready(Took::Ended),
        Look::Closed => return Poll::Ready(Took::Closed),
      };
      let (checked, front, wakes) = stream.front(self.own.me, ticket);
      let took = match checked {
        Checked::Stale | Checked::Skip => {
          wakes.wake(caught);
          let_go(stream, CallbackKind::Drop, caught);
          continue;
        }
        Checked::Drop(rests) => {
          self.own.hold(stream, rests);
          Took::State
        }
        Checked::Work(rests) => {
          self.own.hold(stream, rests);
          match front {
            Some((kept, made)) => {
              self.hand = Some(kept);
              self.made = Some(made);
              Took::Work
            }
            None => {
              debug_assert!(false, "a stream that is ready has its front");
              Took::State
            }
          }
        }
        Checked::Finish(rested) => {
          self.own.hold(stream, Some(rested));
          self.own.finishing = true;
          Took::Finish
        }
      };
      wakes.wake(caught);
      return Poll::Ready(took);
    }
    Poll::Ready(Took::Yield)
  }

  fn holds(&self) -> bool {
    self.hand.is_some()
  }

  fn open(&mut self, into: &mut Opened<'_, I, G>) -> TurnKind {
    if let Some((item, claim, origin)) = self.hand.take() {
      into.push(item, claim, origin);
    }
    match &self.preparing {
      Some(preparing) => {
        if preparing.again {
          into.again();
        }
        TurnKind::Prepare
      }
      None => TurnKind::Advance,
    }
  }

  fn stream(&mut self, caught: &mut Vec<Caught>) -> Option<&mut S> {
    self.own.state(caught)
  }

  fn lent(&mut self) -> Option<Made<G, P>> {
    self.made.take()
  }

  fn keep(&mut self, made: Made<G, P>) -> bool {
    let whole = made.is_ok();
    self.made = Some(made);
    whole
  }

  fn rest(&mut self, kept: Kept<I, G>, prepared: bool, acts: &mut dyn Acts<G>) {
    let made = if prepared { self.made.take() } else { None };
    debug_assert!(
      made.is_some() == prepared,
      "a `prepare` that returned made something"
    );
    let Some(Preparing {
      stream, ordinal, ..
    }) = &self.preparing
    else {
      debug_assert!(false, "only an item that was taken to be prepared rests");
      drop_kept(kept, acts.caught());
      return;
    };
    let mut after = After::default();
    let (refused, wakes) = stream.rest(self.own.me, *ordinal, kept, made);
    match refused {
      None => wakes.wake(acts.caught()),
      Some((kept, made)) => {
        self
          .own
          .table
          .hand_over(stream, kept, wakes, &mut after, acts.caught());
        // Last of all, behind the item's own marks.
        if let Some(made) = made {
          after.spent.push(One(made));
        }
      }
    }
    after.finish(acts);
  }

  /// An `advance`'s item is what the stream keeps. A `prepare`'s comes here only where its claims,
  /// or the member's clone of the downstream, were closed before it could rest: a member that
  /// prepares has no stream in hand, so that item's origin goes at once.
  fn worked(&mut self, filed: Filed<G::Origin>, caught: &mut Vec<Caught>) {
    if self.preparing.is_some() {
      filed.let_go(caught);
      return;
    }
    self.own.files(filed, caught);
  }

  fn finishing(&mut self) -> Option<Finishing<'_, Self>> {
    self.own.state_and_tail()
  }

  /// A turn that prepared has no stream's state to check in: its item rests by now, or is settled.
  fn boundary(&mut self, cause: Option<Displacement>, acts: &mut dyn Acts<G>) {
    match self.preparing.take() {
      None => self.own.check_in(cause, acts),
      Some(Preparing { stream, .. }) => {
        if let Some(cause) = cause {
          let id = stream.id();
          let ((), after) = self.own.table.act(
            |streams| ((), streams.interrupt(id, cause, None)),
            Fates::Own,
            acts.caught(),
          );
          after.finish(acts);
        }
        let_go(stream, CallbackKind::Drop, acts.caught());
      }
    }
    // Of a front whose `advance` was never called; or of an item that the supervisor settled while
    // this member prepared it.
    if let Some(made) = self.made.take() {
      let_go(made, CallbackKind::Drop, acts.caught());
    }
  }

  fn let_go(&mut self, caught: &mut Vec<Caught>) {
    self.empty(caught);
  }
}

impl<K, C, I, G, S, M, N, P> Drop for PipelinedIntake<K, C, I, G, S, M, N, P>
where
  I: Send,
  G: Claim<Fault: Send>,
  M: Mobility<S>,
  N: ArraySize,
  P: Send,
{
  /// Never unwinds: what nobody let go before goes under a catch, with nobody to tell.
  fn drop(&mut self) {
    let mut caught = Vec::new();
    self.empty(&mut caught);
    for caught in caught {
      dispose(caught.into_payload());
    }
  }
}

/// `kept` goes, each of its parts under a catch: its claim, which nobody settled, reads `Dropped`.
fn drop_kept<I, G: Claim>((item, claim, origin): Kept<I, G>, caught: &mut Vec<Caught>) {
  let_go(claim, CallbackKind::Drop, caught);
  let_go(item, CallbackKind::Drop, caught);
  let_go(origin, CallbackKind::Drop, caught);
}

#[cfg(all(test, loom))]
impl<K, C, I, G, S, M, N, P> PipelinedIntake<K, C, I, G, S, M, N, P>
where
  I: Send,
  G: Claim<Fault: Send>,
  M: Mobility<S>,
  N: ArraySize,
  P: Send,
{
  /// What a take brought, taken out: for a law that lends it itself.
  pub(crate) fn in_hand(&mut self) -> Option<Kept<I, G>> {
    self.hand.take()
  }
}

#[cfg(all(test, not(loom)))]
impl<K, C, I, G, S, M, N, P> PipelinedIntake<K, C, I, G, S, M, N, P>
where
  I: Send,
  G: Claim<Fault: Send>,
  M: Mobility<S>,
  N: ArraySize,
  P: Send,
{
  /// How many items rest in this intake, not yet lent.
  pub(crate) const fn taken(&self) -> usize {
    self.hand.is_some() as usize
  }

  /// The id of the stream whose state is currently checked out by this member, if any.
  pub(crate) fn current_stream(&self) -> Option<crate::streams::StreamId> {
    self.own.current_stream()
  }

  /// Clones every stream handle currently held by this member (advance or prepare).
  pub(crate) fn current_handles(&self) -> Vec<PipedHandle<I, G, S, M, N, P>> {
    let mut handles = Vec::new();
    if let Some(stream) = self.own.current_handle() {
      handles.push(stream);
    }
    if let Some(preparing) = &self.preparing {
      handles.push(std::sync::Arc::clone(&preparing.stream));
    }
    handles
  }

  /// Whether this member currently holds a stream's state that will be dropped at its boundary:
  /// because the stream is closed, or because it came for its `finish`.
  pub(crate) fn drops_the_state_in_hand(&self) -> bool {
    self.own.drops_the_state_in_hand()
  }

  /// Stream ids of every state currently held by this member (in hand or on its pinned shelf).
  pub(crate) fn held_stream_ids(&self) -> Vec<u64> {
    self.own.held_stream_ids()
  }

  /// The stream id of a prepared result (`Ok` or `Err`) currently resting in this intake, if any.
  pub(crate) fn prepared_stream_id(&self) -> Option<crate::streams::StreamId> {
    self.made.as_ref()?;
    self
      .preparing
      .as_ref()
      .map(|preparing| preparing.stream.id())
      .or_else(|| self.own.current_stream())
  }

  /// Borrows the prepared result currently resting in this intake, if any.
  pub(crate) const fn made_ref(&self) -> Option<&Made<G, P>> {
    self.made.as_ref()
  }
}

#[cfg(all(test, not(loom)))]
mod tests;
