#![allow(dead_code, reason = "driven from the keyed team's driver")]
//! The driver of a keyed team's stream table: it holds the table's lock for one door, and then runs
//! what that door answered.
//!
//! # The order of the locks
//!
//! The table's lock, a stream's words, the lists' board; and the late marks' list, which is the
//! last, under a stream's words. No code of a caller's runs under any of them but a key's `Eq` and
//! a scope's `Ord`, which run under the table's: a key is hashed before it is taken.
//!
//! # What an act does, and in which order
//!
//! [`act`](StreamTable::act) runs every door of the table's that can close a stream. Once the door
//! has returned, and its lock is let go: each stream that it closed is closed, drained, counted in
//! and handed over; the flusher is woken, where it is owed that; and then each member that is. What
//! goes, a state, a payload, a key, a scope or a handle on a stream, is answered, and its runner
//! lets it go once every wake, reply and mark is made: see [`After`].

use core::{
  convert::Infallible, hash::BuildHasher as _, hash::Hash, num::NonZeroUsize, task::Waker,
};
use std::{
  hash::RandomState,
  sync::{Arc as StdArc, Weak},
};

use fairlane::{Received, Single};
use hybrid_array::{Array, ArraySize};

use crate::{
  Claim, Displacement, Member, MemberIndex, Unanswered,
  acts::OnCaller,
  cell::LateMarks,
  claim::{Guarded, LateLends, Unlent, discard, dispose, wake_caught},
  entry::{After, Each, Entry, Goes, Handle, Hears, One, Position, Queue, Streamed, Wakes},
  lists::{Lists, Row},
  member::Caught,
  policy::TeamPolicy,
  pooled::Envelope,
  streams::{
    Action, Covered, Deferred, Lookup, MobilityKind, Opening, Removed, Scopes, StreamId, Streams,
  },
  sync::{Arc, Mutex, lock},
};

/// An open stream of a keyed team: `S` is what its entry keeps of its state between two items.
pub(crate) type Stream<I, G, S, N> = Handle<Queue<I, G>, <G as Claim>::Origin, S, N>;

/// The table's machine, over the team's shared keys and scopes.
type Machine<K, C, I, G, S, N> = Streams<StdArc<K>, StdArc<C>, Stream<I, G, S, N>>;

/// What a door of the machine's leaves for its driver.
type Leaves<K, C, I, G, S, N> = Deferred<StdArc<K>, StdArc<C>, Stream<I, G, S, N>>;

/// Where a stream's fate goes, where a hold of this run completed it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Fates {
  /// Into the run's own [`After`]: its runner has a clone of the downstream, and the team's end
  /// waits for its thread.
  Own,
  /// To the team's late marks, inside that very hold: a caller's thread, which no end of the team
  /// waits for.
  Late,
}

/// What a keyed team is made with.
pub(crate) struct Shape<N: ArraySize> {
  /// Where its streams keep their state between two items.
  pub(crate) mobility: MobilityKind,
  /// How many members' places it has.
  pub(crate) width: NonZeroUsize,
  /// How many streams may hold a queue at once; `None` sets no most.
  pub(crate) max_streams: Option<NonZeroUsize>,
  /// How many items a stream of each lane holds.
  pub(crate) depth: Array<NonZeroUsize, N>,
  /// Which lane is owed service.
  pub(crate) policy: TeamPolicy<Row<N>>,
  /// Which lanes are served before the policy is asked.
  pub(crate) express: Array<bool, N>,
}

/// A keyed team's stream table, its lists, and what a run of the table's answers reaches of the
/// team: the late marks, the late lends, and the flusher's waker.
///
/// Its members' intakes, the supervisor's driver and every producer hold it. An open stream holds
/// it weakly.
///
/// Its drop is a backstop, as the machine's own is, and no way out for a team: a producer may hold
/// it for long, and a seat's waker may hold its member's task, and that the table. Every end of a
/// team lets its lists' entries go before: a reclaim takes a member's, and a teardown empties them.
pub(crate) struct StreamTable<K, C, I, G: Claim, S, N: ArraySize> {
  /// What a key's hash is made with, before the table's lock is taken.
  hasher: RandomState,
  /// The machine, under the first of the team's locks.
  pub(crate) streams: Mutex<Machine<K, C, I, G, S, N>>,
  /// Which streams are ready, for whom, and which member is woken for them.
  pub(crate) lists: StdArc<Lists<Stream<I, G, S, N>, N>>,
  /// How many items a stream of each lane holds.
  depth: Array<NonZeroUsize, N>,
  late: Arc<LateMarks<G::Origin>>,
  lends: Arc<LateLends<G>>,
  flusher: Waker,
  /// What each stream reaches the table by.
  me: Weak<Self>,
}

impl<K, C, I, G, S, N> StreamTable<K, C, I, G, S, N>
where
  K: Eq + Send + Sync + 'static,
  C: Ord + Send + Sync + 'static,
  I: Send + 'static,
  G: Claim,
  S: Send + 'static,
  N: ArraySize,
{
  /// The table of a team of `shape`, where nobody stands yet, whose runs owe `late` and `lends`,
  /// and wake `flusher`.
  pub(crate) fn new(
    shape: Shape<N>,
    late: Arc<LateMarks<G::Origin>>,
    lends: Arc<LateLends<G>>,
    flusher: Waker,
  ) -> StdArc<Self> {
    let Shape {
      mobility,
      width,
      max_streams,
      depth,
      policy,
      express,
    } = shape;
    let streams = Streams::new(mobility, width, max_streams);
    StdArc::new_cyclic(|me| Self {
      hasher: streams.hasher().clone(),
      streams: Mutex::new(streams),
      lists: StdArc::new(Lists::new(width.get(), policy, express)),
      depth,
      late,
      lends,
      flusher,
      me: Weak::clone(me),
    })
  }

  /// Runs `door` under the table's lock, and then what it left, in order. It answers what the door
  /// answered, and what this run leaves to its runner. `fates`: where a fate goes that a hold of
  /// this run completed.
  ///
  /// No lock is held between two steps, and nothing of a caller's is dropped here. A comparison of
  /// a caller's that panics goes on through this door, and the table is as it was.
  pub(crate) fn act<R>(
    &self,
    door: impl FnOnce(&mut Machine<K, C, I, G, S, N>) -> (R, Leaves<K, C, I, G, S, N>),
    fates: Fates,
    caught: &mut Vec<Caught>,
  ) -> (R, After<G::Origin>) {
    let (answer, deferred) = {
      let mut streams = lock(&self.streams);
      door(&mut streams)
    };
    let Deferred {
      actions,
      mut removed,
    } = deferred;
    let mut after = After::default();
    let mut wakes = Wakes::none();
    // Whether the flusher is owed a wake.
    let mut owes = false;
    let late = match fates {
      Fates::Own => None,
      Fates::Late => Some(&*self.late),
    };
    // Each handle is kept to the end: one may be the last of its stream's, whose drop lets go of a
    // caller's values.
    let mut handles = Vec::new();
    // What the late lends handed back, since the team has finished.
    let mut refused = Vec::new();
    for action in actions {
      match action {
        Action::Close {
          queue: stream,
          outcome,
          state,
        } => {
          let (rests, woken) = stream.close_with(outcome.clone(), state);
          wakes.join(woken);
          if let Some(rests) = rests {
            after.spent.push(One(rests));
          }
          stream.queue().close(caught);
          let drained = drain(&stream, &outcome, caught);
          let (owed, woken) = stream.counted_in(stream.queue().total(), late, &mut after);
          owes |= owed;
          wakes.join(woken);
          match self.lends.hand_drained(drained) {
            Ok(handed) => after.handed += handed,
            Err(drained) => refused.extend(drained),
          }
          wakes.join(stream.swept());
          handles.push(stream);
        }
        Action::Promote(stream) => {
          wakes.join(stream.promote());
          handles.push(stream);
        }
        Action::List(stream) | Action::ListEnded(stream) => {
          wakes.join(stream.relist());
          handles.push(stream);
        }
      }
    }
    for stream in removed.take_queues() {
      let (owed, woken) = stream.gone(late, &mut after);
      owes |= owed;
      wakes.join(woken);
      handles.push(stream);
    }
    // After the holds, and before the members' wakes: what the flusher is owed waits behind no
    // waker of theirs.
    if owes || after.handed > 0 {
      wake_caught(&self.flusher, caught);
    }
    wakes.wake(caught);
    // The team has finished: nobody else settles these, and nobody tells their marks.
    for unlent in refused {
      if let Some((owed, left, rest)) = unlent.settle(caught) {
        after.join(left);
        after.spent.push(owed);
        after.spent.join(rest);
      }
    }
    if !handles.is_empty() {
      after.spent.push(Each(handles));
    }
    if !removed.is_empty() {
      after.spent.push(removed);
    }
    (answer, after)
  }

  /// Runs `door` on a caller's thread, which may be inside another team's mark: it settles, tells
  /// and drops nothing while the team runs, and leaves all of that to the flusher.
  fn act_as_caller<R>(
    &self,
    door: impl FnOnce(&mut Machine<K, C, I, G, S, N>) -> (R, Leaves<K, C, I, G, S, N>),
    caught: &mut Vec<Caught>,
  ) -> R {
    let (answer, after) = self.act(door, Fates::Late, caught);
    after.finish::<G>(&mut OnCaller {
      late: &self.late,
      lends: &self.lends,
      flusher: &self.flusher,
      caught,
    });
    answer
  }

  /// The stream that takes an item of `key` under `scope`, found or opened in the lane at `lane`,
  /// with the item counted in it; or the outcome that the item is refused with. `ends`: the item
  /// ends its stream. `placed`: whom a placer named. It is a caller's door.
  ///
  /// The queue of a stream that opens is made under the table's lock; one that cannot be made is
  /// the stream's refusal, by name.
  ///
  /// # Panics
  ///
  /// Where `lane` is past the team's lanes, which a hand-written vocabulary that breaks `Lane`'s
  /// contract can answer. It panics before any lock is taken, and before anything is written, as
  /// every other door that takes a lane does. A key's `Hash` or `Eq`, or a scope's `Ord`, that
  /// panics goes on through this call too, and the table is as it was.
  pub(crate) fn lookup(
    &self,
    key: &StdArc<K>,
    scope: Option<&StdArc<C>>,
    lane: usize,
    ends: bool,
    placed: Option<MemberIndex>,
    caught: &mut Vec<Caught>,
  ) -> Result<Stream<I, G, S, N>, Unanswered<Infallible>>
  where
    K: Hash,
  {
    assert!(
      lane < N::USIZE,
      "a lane's index is {lane}, not below its vocabulary's count ({}), which breaks `Lane`'s \
       contract",
      N::USIZE
    );
    let depth = self.depth[lane];
    let hash = self.hasher.hash_one(key);
    let mut open = |opening: Opening| {
      let queue = Queue::new(depth)?;
      let team: Weak<dyn Hears<G::Origin>> = self.me.clone();
      Some(Entry::new(
        opening,
        lane,
        queue,
        StdArc::clone(&self.lists),
        team,
      ))
    };
    let found = self.act_as_caller(
      |streams| streams.lookup(key, hash, scope, ends, placed, &mut open),
      caught,
    );
    match found {
      Lookup::Existing { queue, .. } | Lookup::Opened { queue, .. } => Ok(queue),
      Lookup::Refused(outcome) => Err(outcome),
    }
  }

  /// Gives up `key`'s newest stream under `scope`. Whether it found one. It is a caller's door.
  pub(crate) fn give_up(
    &self,
    key: &StdArc<K>,
    scope: Option<&StdArc<C>>,
    caught: &mut Vec<Caught>,
  ) -> bool
  where
    K: Hash,
  {
    let hash = self.hasher.hash_one(key);
    self.act_as_caller(|streams| streams.give_up(key, hash, scope), caught)
  }

  /// Every scope that the table knows, each once, in order.
  pub(crate) fn scopes(&self) -> Scopes<StdArc<C>> {
    lock(&self.streams).scopes()
  }

  /// Ends every stream under a scope that `covered` holds, and forgets each such scope. How many
  /// streams it ended. It is a caller's door.
  pub(crate) fn release(&self, covered: &Covered<StdArc<C>>, caught: &mut Vec<Caught>) -> usize {
    self.act_as_caller(|streams| streams.release(covered), caught)
  }
}

impl<K, C, I, G, S, N> Hears<G::Origin> for StreamTable<K, C, I, G, S, N>
where
  K: Eq + Send + Sync + 'static,
  C: Ord + Send + Sync + 'static,
  I: Send + 'static,
  G: Claim,
  S: Send + 'static,
  N: ArraySize,
{
  fn settled(
    &self,
    id: StreamId,
    last: bool,
    by: Option<Member>,
    caught: &mut Vec<Caught>,
  ) -> After<G::Origin> {
    let ((), after) = self.act(
      |streams| ((), streams.settled(id, last, by)),
      Fates::Own,
      caught,
    );
    after
  }

  fn dropped(&self, id: StreamId, ending: bool, caught: &mut Vec<Caught>) {
    self.act_as_caller(|streams| ((), streams.dropped(id, ending)), caught);
  }

  fn refused(&self, id: StreamId, cause: Displacement, caught: &mut Vec<Caught>) {
    self.act_as_caller(|streams| ((), streams.interrupt(id, cause, None)), caught);
  }
}

impl<K, C, I, G: Claim, S, N: ArraySize> Drop for StreamTable<K, C, I, G, S, N> {
  /// Never unwinds, and tells nobody: the lists end, and every entry that they still hold goes,
  /// each under a catch. The lists' entries hold the lists: without this none of them would go.
  fn drop(&mut self) {
    let mut caught = Vec::new();
    let (rows, wakes) = self.lists.close();
    wakes.wake(&mut caught);
    rows.into_iter().chain(self.lists.empty()).for_each(discard);
    for caught in caught {
      dispose(caught.into_payload());
    }
  }
}

/// What a door of the table's took out of it goes, each under a catch of its own.
impl<K: Send, C: Send, E: Send> Goes for Removed<K, C, E> {
  fn go(self: Box<Self>, caught: &mut Vec<Caught>) {
    let removed = *self;
    removed.let_go(caught);
  }
}

/// What an item that came out of its stream's queue is: its payload, its claim's guard, and the
/// member's copy of its origin.
pub(crate) type Opened<I, G> = (I, Guarded<G>, <G as Claim>::Origin);

/// Opens an item that came out of `stream`'s queue: its guard learns its place, whose lane is the
/// stream's, since a stream's queue has one lane of its own; and whom to tell of it.
pub(crate) fn open_from<I, G, S, N>(
  stream: &Stream<I, G, S, N>,
  received: Received<Envelope<I, G>, Single>,
) -> Opened<I, G>
where
  I: Send + 'static,
  G: Claim,
  S: Send + 'static,
  N: ArraySize,
{
  let ordinal = received.ordinal();
  let envelope = received.into_item();
  let at = Position {
    lane: stream.lane(),
    ordinal,
    last: envelope.is_last(),
    streamed: true,
  };
  let (item, mut claim, origin) = envelope.open();
  let streamed: StdArc<dyn Streamed<G::Origin>> = stream.clone();
  claim.place(at, streamed);
  (item, claim, origin)
}

/// Everything that `stream`'s closed queue holds, each to be settled with `outcome`.
fn drain<I, G, S, N>(
  stream: &Stream<I, G, S, N>,
  outcome: &Unanswered<Infallible>,
  caught: &mut Vec<Caught>,
) -> Vec<Unlent<G>>
where
  I: Send + 'static,
  G: Claim,
  S: Send + 'static,
  N: ArraySize,
{
  let mut batch = Vec::new();
  stream.queue().drain(&mut batch, caught);
  batch
    .into_iter()
    .map(|received| {
      let (item, claim, origin) = open_from(stream, received);
      Unlent::drained(item, claim, origin, outcome.clone())
    })
    .collect()
}

#[cfg(test)]
impl<K, C, I, G: Claim, S, N: ArraySize> StreamTable<K, C, I, G, S, N>
where
  K: Hash + Eq,
  C: Ord,
{
  /// Asserts what holds of the machine after every door, by its own reading.
  pub(crate) fn audit(&self) {
    lock(&self.streams).audit();
  }
}

#[cfg(all(test, not(loom)))]
mod tests;
