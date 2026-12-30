//! A keyed member's turns: one item of one stream at a time, with that stream's state.

use core::{
  convert::Infallible,
  task::{Context, Poll},
};
use std::{
  collections::BTreeMap,
  mem,
  panic::{AssertUnwindSafe, catch_unwind},
  sync::Arc,
};

use fairlane::{Received, Single};
use hybrid_array::ArraySize;

use crate::{
  CallbackKind, Claim, Displacement, Member,
  acts::Acts,
  after::{After, Wakes},
  between::{Between, Lifts, Straight},
  catch::{Caught, dispose, let_go},
  cell::{Owed, Took},
  entry::{Checked, CheckedIn},
  envelope::Envelope,
  fact::TurnKind,
  held::Held,
  intake::{Finishing, Intake},
  keyed::Mobility,
  lists::{Look, Looked},
  member::{Filed, Opened, TAKES_PER_POLL},
  sync::lock,
  table::{Fates, Stream, StreamTable, open_from},
};

/// What a stream's entry keeps between two of its items: its state, as `R` of its team's mobility,
/// and what its last worked item was filed under, which is what its `finish` files under. The two
/// rest, go out and go together.
pub(crate) struct Rested<R, O> {
  pub(crate) rests: R,
  /// Held: a state whose drop unwinds takes this one with it, and a second panic there would end the
  /// process.
  pub(crate) tail: Held<Filed<O>>,
}

/// What rests with a stream whose state is an `S`, and whose items are claimed by `G`s, where the
/// state rests as `M` says.
pub(crate) type RestedAs<G, S, M> = Rested<<M as Mobility<S>>::Rests, <G as Claim>::Origin>;

/// The table of a team whose streams keep an `S`, which rests between two items as `M` says. `B`
/// stands between a stream's queue and its turns.
pub(crate) type Table<K, C, I, G, S, M, N, B = Straight> =
  StreamTable<K, C, I, G, RestedAs<G, S, M>, N, B>;

/// The stream that a member has in hand, with its state.
type InHand<I, G, S, M, N, B> = (Stream<I, G, RestedAs<G, S, M>, N, B>, Option<S>);

/// Shared stream table backing a keyed member's intake.
type SharedTable<K, C, I, G, S, M, N, B = Straight> = Arc<Table<K, C, I, G, S, M, N, B>>;

/// One stream handle held by a keyed intake.
#[cfg(test)]
type KeyedStream<I, G, S, M, N, B = Straight> = Stream<I, G, RestedAs<G, S, M>, N, B>;

/// What a keyed member's intake is made from.
pub(crate) struct KeyedSeed<
  K,
  C,
  I,
  G: Claim,
  S,
  M: Mobility<S>,
  N: ArraySize,
  B: Between = Straight,
> {
  /// The member.
  pub(crate) me: Member,
  /// Its team's table.
  pub(crate) table: SharedTable<K, C, I, G, S, M, N, B>,
}

/// A keyed member's intake: it looks for its next stream, checks it out, pops one item, and checks
/// the stream in again at the turn's end.
///
/// It lives on its member's own thread, or in its task: a pinned state rests on its shelf, and need
/// not be `Send`.
pub(crate) struct KeyedIntake<
  K,
  C,
  I,
  G: Claim,
  S,
  M: Mobility<S>,
  N: ArraySize,
  B: Between = Straight,
> {
  pub(crate) me: Member,
  pub(crate) table: SharedTable<K, C, I, G, S, M, N, B>,
  /// The states of the member's pinned streams, by their streams' ids.
  shelf: BTreeMap<u64, S>,
  /// The item that the last take popped, until it is opened.
  pub(crate) popped: Vec<Received<Envelope<I, G>, Single>>,
  /// The stream in hand, from its check-out to its check-in, with its state: none where it has none
  /// yet.
  current: Option<InHand<I, G, S, M, N, B>>,
  /// What the stream in hand's last worked item was filed under: it goes with the state.
  tail: Held<Filed<G::Origin>>,
  /// Whether the stream in hand came for its `finish`: its state rests nowhere again.
  pub(crate) finishing: bool,
}

impl<K, C, I, G: Claim, S, M: Mobility<S>, N: ArraySize, B: Between>
  KeyedIntake<K, C, I, G, S, M, N, B>
{
  /// The intake that `seed` makes: no stream is in hand, and none has its state here.
  pub(crate) fn over(seed: KeyedSeed<K, C, I, G, S, M, N, B>) -> Self {
    let KeyedSeed { me, table } = seed;
    Self {
      me,
      table,
      shelf: BTreeMap::new(),
      popped: Vec::new(),
      current: None,
      tail: Held::empty(),
      finishing: false,
    }
  }

  /// Takes the state of `stream`, which was checked out with what `rested`, and holds both, with
  /// what the stream's last worked item was filed under.
  pub(crate) fn hold(
    &mut self,
    stream: Stream<I, G, RestedAs<G, S, M>, N, B>,
    rested: Option<RestedAs<G, S, M>>,
  ) {
    debug_assert!(self.current.is_none(), "a turn has one stream");
    let state = rested.and_then(|Rested { rests, tail }| {
      self.tail = tail;
      M::take(stream.id().get(), rests, &mut self.shelf)
    });
    self.current = Some((stream, state));
  }

  /// The state in hand, and what its stream's last worked item was filed under. `None`: no stream
  /// is in hand, or it has no state.
  pub(crate) fn state_and_tail(&mut self) -> Option<(&mut S, &Filed<G::Origin>)> {
    let (_, state) = self.current.as_mut()?;
    Some((state.as_mut()?, self.tail.get()?))
  }

  /// The turn over the stream in hand worked an item, which was filed under `filed`. What it
  /// replaces is let go under a catch.
  pub(crate) fn files(&mut self, filed: Filed<G::Origin>, caught: &mut Vec<Caught>) {
    if let Some(before) = self.tail.replace(filed) {
      before.let_go(caught);
    }
  }

  /// Lets go of every state it keeps, each under a catch: the one in hand first, with what its
  /// stream's `finish` would have been filed under, then the shelf's in their streams' order.
  pub(crate) fn empty(&mut self, caught: &mut Vec<Caught>) {
    if let Some((stream, state)) = self.current.take() {
      if let Some(state) = state {
        let_go(state, CallbackKind::Drop, caught);
      }
      if let Some(filed) = self.tail.take() {
        filed.let_go(caught);
      }
      let_go(stream, CallbackKind::Drop, caught);
    }
    for state in mem::take(&mut self.shelf).into_values() {
      let_go(state, CallbackKind::Drop, caught);
    }
  }
}

impl<K, C, I, G, S, M, N, B> KeyedIntake<K, C, I, G, S, M, N, B>
where
  K: Eq + Send + Sync + 'static,
  C: Ord + Send + Sync + 'static,
  I: Send + 'static,
  G: Claim,
  S: Default + 'static,
  M: Mobility<S>,
  N: ArraySize,
  B: Lifts<I, G> + 'static,
{
  /// The state of the stream in hand, made where there is none yet. `None`: its `Default` panicked,
  /// which `caught` is told; or no stream is in hand.
  pub(crate) fn state(&mut self, caught: &mut Vec<Caught>) -> Option<&mut S> {
    let (_, state) = self.current.as_mut()?;
    if state.is_none() {
      // The closure calls the caller's `Default` alone, and touches nothing of the crate's.
      match catch_unwind(AssertUnwindSafe(S::default)) {
        Ok(made) => *state = Some(made),
        Err(payload) => {
          caught.push(Caught::new(CallbackKind::StreamDefault, payload));
          return None;
        }
      }
    }
    state.as_mut()
  }

  /// The turn over the stream in hand has ended, or its state was to be dropped: the stream is
  /// interrupted where the turn gave a `cause`, and then checked in. Nothing, where none is in hand.
  ///
  /// What rests nowhere again goes once every wake was made, and every mark told: the state, and
  /// then what the stream's `finish` was filed under, each under a catch of its own.
  pub(crate) fn check_in(&mut self, cause: Option<Displacement>, acts: &mut dyn Acts<G>) {
    let Some((stream, state)) = self.current.take() else {
      return;
    };
    let (id, me) = (stream.id(), self.me);
    let gave_up = cause.is_some();
    if let Some(cause) = cause {
      let ((), after) = self.table.act(
        |streams| ((), streams.interrupt(id, cause, Some(me))),
        Fates::Own,
        acts.caught(),
      );
      after.finish(acts);
    }
    let tail = mem::replace(&mut self.tail, Held::empty());
    let finishing = mem::take(&mut self.finishing);
    if finishing {
      // The stream's `finish` was its last act: a stream of its key that waits behind it runs next.
      let ((), after) = self.table.act(
        |streams| ((), streams.finished(id, Some(me))),
        Fates::Own,
        acts.caught(),
      );
      after.finish(acts);
    }
    // The shelf has no state of this stream here: an id is never given twice, so only this member
    // ever put one there, and the check-out took it from there before the turn. Where the check-out
    // found none, the state in hand is the first that this stream has.
    let (rested, mut goes) = match state {
      Some(state) if !finishing => {
        let rests = M::rest(id.get(), state, &mut self.shelf);
        (Some(Rested { rests, tail }), (None, Held::empty()))
      }
      state => (None, (state, tail)),
    };
    let closed = match stream.check_in(me, rested, gave_up) {
      CheckedIn::Open(wakes) => {
        wakes.wake(acts.caught());
        false
      }
      CheckedIn::Closed { rests, ending } => {
        if let Some(ending) = ending {
          acts.tell(Owed::Ended(ending));
        }
        if let Some(Rested { rests, tail }) = rests {
          goes = (M::take(id.get(), rests, &mut self.shelf), tail);
        }
        true
      }
    };
    let (state, mut tail) = goes;
    if let Some(state) = state {
      let_go(state, CallbackKind::Drop, acts.caught());
    }
    if let Some(filed) = tail.take() {
      filed.let_go(acts.caught());
    }
    if closed {
      // The table hears of the drop whether there was a state or not: the key's next stream waits
      // for it.
      let ((), after) = self.table.act(
        |streams| ((), streams.ended(id, me)),
        Fates::Own,
        acts.caught(),
      );
      after.finish(acts);
    }
    let_go(stream, CallbackKind::Drop, acts.caught());
  }
}

impl<K, C, I, G, S, M, N> Intake for KeyedIntake<K, C, I, G, S, M, N>
where
  K: Eq + Send + Sync + 'static,
  C: Ord + Send + Sync + 'static,
  I: Send + 'static,
  G: Claim,
  S: Default + 'static,
  M: Mobility<S>,
  N: ArraySize,
{
  type Item = I;
  type Claim = G;
  type Stream = S;
  type Lanes = N;
  type Made = Infallible;
  type Seed = KeyedSeed<K, C, I, G, S, M, N>;

  const STREAMS: bool = true;

  fn new(seed: Self::Seed) -> Self {
    Self::over(seed)
  }

  /// Each turn of the loop spends one listing, or ends the poll. A listing may be worth nothing by
  /// the time it is checked out, one after another for as long as others open streams and give them
  /// up: so the turns have an end, and the member reads its stop. Nothing is parked here: the
  /// member's seat has its generation's waker, and this poll's own hold put its place in the line.
  fn poll_take(&mut self, _cx: &mut Context<'_>, caught: &mut Vec<Caught>) -> Poll<Took> {
    for _ in 0..TAKES_PER_POLL {
      let Looked {
        look,
        let_go: before,
        wakes,
      } = self.table.lists.look(self.me);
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
          // Whatever the table answers, the check-out decides: where the stream is not this
          // member's, it finds nothing here, and is listed again.
          lock(&self.table.streams).assign(stream.id(), self.me);
          (stream, ticket)
        }
        Look::Prepare(stream, _) => {
          debug_assert!(false, "a keyed stream asks for no member");
          let_go(stream, CallbackKind::Drop, caught);
          continue;
        }
        Look::Waiting => return Poll::Pending,
        Look::Ended => return Poll::Ready(Took::Ended),
        Look::Closed => return Poll::Ready(Took::Closed),
      };
      let (checked, ordinal, wakes) = stream.check_out(self.me, ticket);
      wakes.wake(caught);
      match checked {
        Checked::Stale | Checked::Skip => let_go(stream, CallbackKind::Drop, caught),
        Checked::Drop(rests) => {
          self.hold(stream, rests);
          return Poll::Ready(Took::State);
        }
        Checked::Work(rests) => {
          #[cfg(all(test, not(loom)))]
          tests::checked_out();
          stream.queue().pop(&mut self.popped, caught);
          // Whoever closed the stream since its check-out may have drained the item. Then nothing
          // came; or one behind it did, which reads what closed the stream, as the drained one does.
          if let Some(later) = self
            .popped
            .pop_if(|received| Some(received.ordinal()) != ordinal)
          {
            let kept = open_from(&stream, later);
            let mut after = After::default();
            self
              .table
              .hand_over(&stream, kept, Wakes::none(), &mut after, caught);
            // A take works nothing off: the flusher does, and was woken for it.
            after.let_go(caught);
          }
          self.hold(stream, rests);
          return Poll::Ready(if self.popped.is_empty() {
            Took::State
          } else {
            Took::Work
          });
        }
        Checked::Finish(rested) => {
          self.hold(stream, Some(rested));
          self.finishing = true;
          return Poll::Ready(Took::Finish);
        }
      }
    }
    Poll::Ready(Took::Yield)
  }

  fn holds(&self) -> bool {
    !self.popped.is_empty()
  }

  fn open(&mut self, into: &mut Opened<'_, I, G>) -> TurnKind {
    if let Some((stream, _)) = &self.current {
      for received in self.popped.drain(..) {
        let (item, claim, origin) = open_from(stream, received);
        into.push(item, claim, origin);
      }
    }
    TurnKind::Stream
  }

  fn stream(&mut self, caught: &mut Vec<Caught>) -> Option<&mut S> {
    self.state(caught)
  }

  fn worked(&mut self, filed: Filed<G::Origin>, caught: &mut Vec<Caught>) {
    self.files(filed, caught);
  }

  fn finishing(&mut self) -> Option<Finishing<'_, Self>> {
    self.state_and_tail()
  }

  fn boundary(&mut self, cause: Option<Displacement>, acts: &mut dyn Acts<G>) {
    self.check_in(cause, acts);
  }

  fn let_go(&mut self, caught: &mut Vec<Caught>) {
    self.empty(caught);
  }
}

impl<K, C, I, G: Claim, S, M: Mobility<S>, N: ArraySize, B: Between> Drop
  for KeyedIntake<K, C, I, G, S, M, N, B>
{
  /// Never unwinds: a state that nobody let go before goes under a catch, with nobody to tell.
  fn drop(&mut self) {
    let mut caught = Vec::new();
    self.empty(&mut caught);
    for caught in caught {
      dispose(caught.into_payload());
    }
  }
}

#[cfg(test)]
impl<K, C, I, G: Claim, S, M: Mobility<S>, N: ArraySize, B: Between>
  KeyedIntake<K, C, I, G, S, M, N, B>
{
  /// What the last item worked over the stream in hand was filed under.
  pub(crate) const fn tail(&self) -> Option<&Filed<G::Origin>> {
    self.tail.get()
  }

  /// How many popped items rest here, not yet lent.
  pub(crate) fn taken(&self) -> usize {
    self.popped.len()
  }

  /// The id of the stream currently checked out by this member, if any.
  pub(crate) fn current_stream(&self) -> Option<crate::streams::StreamId> {
    self.current.as_ref().map(|(stream, _)| stream.id())
  }

  /// Clones the currently checked-out stream handle, if any.
  pub(crate) fn current_handle(&self) -> Option<KeyedStream<I, G, S, M, N, B>> {
    self.current.as_ref().map(|(stream, _)| Arc::clone(stream))
  }

  /// Whether this member currently holds a stream's state that will be dropped at its boundary:
  /// because the stream is closed, or because it came for its `finish`.
  pub(crate) fn drops_the_state_in_hand(&self) -> bool {
    matches!(&self.current, Some((stream, Some(_))) if self.finishing || stream.is_closed())
  }

  /// Stream ids of every state currently held by this member (in hand or on its pinned shelf).
  pub(crate) fn held_stream_ids(&self) -> Vec<u64> {
    let mut ids: Vec<u64> = self.shelf.keys().copied().collect();
    if let Some((stream, Some(_))) = &self.current {
      let id = stream.id().get();
      if !ids.contains(&id) {
        ids.push(id);
      }
    }
    ids
  }
}

#[cfg(all(test, not(loom)))]
mod tests;
