//! A keyed team's table and its lists, and the acts that run what the table answers: one harness,
//! for the laws on one thread and for the loom models. It takes the crate's own locks, so that loom
//! sees every hold.
//!
//! Its runs are written for a stream with no channel, whose queue is `()`: there an item is
//! committed by the stream's own count of it alone. A queue's total is then what the stream counted.

use core::{convert::Infallible, hash::BuildHasher, num::NonZeroUsize, task::Waker};
use std::sync::Weak;

use hybrid_array::Array;
use packvec::Utf8Bytes;
use typenum::U1;

use crate::{
  Displacement, Generation, Loss, LossKind, Member, MemberIndex, OutcomeKind, Stopping, Unanswered,
  after::{After, Ending, Position, Wakes},
  catch::Caught,
  entry::{CheckedIn, Entry, Handle, Hears},
  lists::{Lists, Look, Ticket},
  policy::{TeamClock, TeamPolicy},
  streams::{Action, Cells, Deferred, Lookup, MobilityKind, Opening, StreamId, Streams},
  sync::{Arc, AtomicUsize, Mutex, Ordering, lock},
};

/// The member at the first place.
pub(crate) const A: Member = member(0, 0);
/// The member at the second place.
pub(crate) const B: Member = member(1, 0);

/// The state `generation` of the place `index`.
pub(crate) const fn member(index: u32, generation: u64) -> Member {
  Member::new(MemberIndex::new(index), Generation::new(generation))
}

/// The place of the item `ordinal` of a stream; `last`: it ends the stream.
pub(crate) const fn at(ordinal: u64, last: bool) -> Position {
  Position {
    lane: 0,
    ordinal,
    last,
    streamed: true,
  }
}

/// A stream's state, which counts its drops, and panics in its drop where it is asked to, but never
/// in a drop that an unwind runs.
pub(crate) struct Marble {
  drops: Arc<AtomicUsize>,
  shatters: bool,
}

impl Marble {
  /// A state, and the count of its drops.
  pub(crate) fn new() -> (Self, Arc<AtomicUsize>) {
    let drops = Arc::new(AtomicUsize::new(0));
    let marble = Self {
      drops: Arc::clone(&drops),
      shatters: false,
    };
    (marble, drops)
  }

  /// The same state, whose drop panics once it was counted.
  pub(crate) fn that_shatters(mut self) -> Self {
    self.shatters = true;
    self
  }
}

impl Default for Marble {
  /// A state whose drops nobody counts.
  fn default() -> Self {
    Self::new().0
  }
}

impl Drop for Marble {
  fn drop(&mut self) {
    self.drops.fetch_add(1, Ordering::SeqCst);
    if self.shatters && !std::thread::panicking() {
      panic!("a state whose drop panics");
    }
  }
}

/// An open stream of the harness's: `Q` is its queue.
pub(crate) type Stream<Q> = Handle<Q, u8, Marble, U1>;

/// The table's lookup of an item of `key` that has no scope: the one call of it, for every law and
/// model of this harness.
fn lookup<E: Cells + Clone>(
  streams: &mut Streams<u8, u8, E>,
  key: u8,
  ends: bool,
  placed: Option<MemberIndex>,
  mut open: impl FnMut(Opening) -> Option<E>,
) -> (Lookup<E>, Deferred<u8, u8, E>) {
  let hash = streams.hasher().hash_one(key);
  streams.lookup(&key, hash, None, ends, placed, &mut open)
}

/// A table that no stream reaches.
struct Unheard;

impl Hears<u8> for Unheard {
  fn settled(&self, _: StreamId, _: bool, _: Option<Member>, _: &mut Vec<Caught>) -> After<u8> {
    unreachable!("no stream has a handle on it")
  }

  fn dropped(&self, _: StreamId, _: bool, _: &mut Vec<Caught>) {
    unreachable!("no stream has a handle on it")
  }

  fn refused(&self, _: StreamId, _: Displacement, _: &mut Vec<Caught>) {
    unreachable!("no stream has a handle on it")
  }
}

/// `stream` is counted in, with `total` items, by a runner that tells a fate itself: the fate, where
/// this completes it, and the wakes.
pub(crate) fn counted_in<Q>(stream: &Stream<Q>, total: u64) -> (Option<Ending<u8>>, Wakes) {
  let mut after = After::default();
  let (owes, wakes) = stream.counted_in(total, None, &mut after);
  assert!(!owes, "with no late marks, the flusher is owed nothing");
  (after.endings.pop(), wakes)
}

/// `stream` left the table. No fate of it is complete.
pub(crate) fn gone<Q>(stream: &Stream<Q>) -> Wakes {
  let mut after = After::default();
  let (owes, wakes) = stream.gone(None, &mut after);
  assert!(!owes && after.endings.is_empty());
  wakes
}

/// Makes `wakes`, with no lock held; none of them panics.
pub(crate) fn wake(wakes: Wakes) {
  let mut caught = Vec::new();
  wakes.wake(&mut caught);
  assert!(caught.is_empty(), "a waker of the harness's never panics");
}

/// The loss of a member's state.
pub(crate) fn lost() -> Unanswered<Infallible> {
  Unanswered::Blamed(Loss::new(
    Utf8Bytes::from("decode"),
    A,
    LossKind::Panicked,
    1,
    Utf8Bytes::from("oops"),
  ))
}

/// What a run of the table's answers took out, and completed.
#[derive(Default)]
pub(crate) struct Ran {
  /// Each state that rested in a stream whose state nobody drops.
  pub(crate) rests: Vec<Marble>,
  /// Each fate that a count completed.
  pub(crate) endings: Vec<Ending<u8>>,
}

/// A keyed team of two places, A and B, both enlisted and seated, whose streams keep their state in
/// their entries.
pub(crate) struct Team<Q> {
  pub(crate) streams: Mutex<Streams<u8, u8, Stream<Q>>>,
  pub(crate) lists: std::sync::Arc<Lists<Stream<Q>, U1>>,
  /// What each stream is given as its table.
  table: Weak<dyn Hears<u8>>,
  /// Each `Close` that a run was handed, by its stream. std's lock, held for one push or one
  /// reading: no part of what loom explores.
  closes: std::sync::Mutex<Vec<StreamId>>,
}

impl<Q> Team<Q> {
  /// The team, whose streams reach no table.
  pub(crate) fn new() -> Self {
    let unheard: Weak<Unheard> = Weak::new();
    Self::heard_by(unheard)
  }

  /// The team, whose streams tell `table` what a table must hear.
  pub(crate) fn heard_by(table: Weak<dyn Hears<u8>>) -> Self {
    let places = NonZeroUsize::new(2).expect("a team of two");
    let policy = TeamPolicy::new(TeamClock::monotonic(), |_| None, |_| None);
    let team = Self {
      streams: Mutex::new(Streams::new(MobilityKind::Movable, places, None)),
      lists: std::sync::Arc::new(Lists::new(places.get(), policy, Array([false]))),
      table,
      closes: std::sync::Mutex::new(Vec::new()),
    };
    team.enlist(A, Waker::noop().clone());
    team.enlist(B, Waker::noop().clone());
    team
  }

  /// `me` has its seat, and then stands: a stream that is placed on it finds its rows there.
  pub(crate) fn enlist(&self, me: Member, waker: Waker) {
    wake(self.lists.open(me, waker));
    lock(&self.streams).enlisted(me);
  }

  /// One reserve for `key`: the stream that takes its item, over a queue of `queue`'s where it opens
  /// one; or none, where it is refused. `ends`: the item ends its stream. `placed`: the member that
  /// a placer named. And what the table left to run.
  pub(crate) fn try_reserve(
    &self,
    key: u8,
    ends: bool,
    placed: Option<Member>,
    queue: impl Fn() -> Q,
  ) -> (Option<Stream<Q>>, Deferred<u8, u8, Stream<Q>>) {
    let (found, deferred) = {
      let mut streams = lock(&self.streams);
      lookup(
        &mut streams,
        key,
        ends,
        placed.map(|member| member.index()),
        |opening| {
          let lists = std::sync::Arc::clone(&self.lists);
          Some(Entry::new(
            opening,
            0,
            queue(),
            (),
            lists,
            self.table.clone(),
          ))
        },
      )
    };
    match found {
      Lookup::Existing { queue, .. } | Lookup::Opened { queue, .. } => (Some(queue), deferred),
      Lookup::Refused(_) => (None, deferred),
    }
  }

  /// [`try_reserve`](Self::try_reserve), of a reserve that is taken, and leaves nothing to run.
  pub(crate) fn reserve_over(
    &self,
    key: u8,
    ends: bool,
    placed: Option<Member>,
    queue: impl Fn() -> Q,
  ) -> Stream<Q> {
    let (stream, deferred) = self.try_reserve(key, ends, placed, queue);
    assert!(deferred.actions.is_empty() && deferred.removed.is_empty());
    stream.expect("the key's stream takes the item")
  }

  /// What one look of `me`'s picks, with the wakes that it owes made.
  pub(crate) fn picks(&self, me: Member) -> Look<Stream<Q>> {
    let looked = self.lists.look(me);
    wake(looked.wakes);
    drop(looked.let_go);
    looked.look
  }

  /// `me` looks, and picks a stream that no member has, or one of its own: with its ticket, and
  /// whether it is its own.
  pub(crate) fn look(&self, me: Member) -> Option<(Stream<Q>, Ticket, bool)> {
    match self.picks(me) {
      Look::Own(stream, ticket) => Some((stream, ticket, true)),
      Look::Unassigned(stream, ticket) => Some((stream, ticket, false)),
      Look::Prepare(..) => unreachable!("a stream with no window asks for nobody"),
      Look::Waiting | Look::Ended | Look::Closed => None,
    }
  }

  /// `me` takes `stream`, which no member has.
  pub(crate) fn assign(&self, stream: &Stream<Q>, me: Member) -> bool {
    lock(&self.streams).assign(stream.id(), me)
  }

  /// How many `Close`s of `stream` the runs were handed.
  pub(crate) fn closes_of(&self, stream: &Stream<Q>) -> usize {
    let closes = self
      .closes
      .lock()
      .unwrap_or_else(std::sync::PoisonError::into_inner);
    closes.iter().filter(|&&id| id == stream.id()).count()
  }

  /// A run was handed a `Close` of `stream`.
  pub(crate) fn note_close(&self, stream: &Stream<Q>) {
    self
      .closes
      .lock()
      .unwrap_or_else(std::sync::PoisonError::into_inner)
      .push(stream.id());
  }

  /// The lists' end, with no reclaim to come: every handle that they hold goes, so that no stream
  /// that was listed, or picked, keeps the lists that hold it.
  pub(crate) fn finish(&self) {
    let (rows, wakes) = self.lists.close();
    wake(wakes);
    drop(rows);
    drop(self.lists.empty());
  }
}

impl Team<()> {
  /// One reserve for `key`, which is taken, and leaves nothing to run.
  pub(crate) fn reserve(&self, key: u8, ends: bool, placed: Option<Member>) -> Stream<()> {
    self.reserve_over(key, ends, placed, || ())
  }

  /// Runs what a door of the table's left, once the table's lock is let go, in the order that the
  /// shipped run has. `left`: the stream whose handle the door may have taken out of the table.
  pub(crate) fn run(
    &self,
    deferred: Deferred<u8, u8, Stream<()>>,
    left: Option<&Stream<()>>,
  ) -> Ran {
    let Deferred { actions, removed } = deferred;
    let mut ran = Ran::default();
    let mut wakes = Wakes::none();
    for action in actions {
      match action {
        Action::Close {
          queue: stream,
          outcome,
          state,
        } => {
          self.note_close(&stream);
          let (rests, woken) = stream.close_with(outcome, state);
          ran.rests.extend(rests);
          wakes.join(woken);
          let (ending, woken) = counted_in(&stream, stream.commits());
          ran.endings.extend(ending);
          wakes.join(woken);
          wakes.join(stream.swept());
        }
        Action::Promote(stream) => wakes.join(stream.promote()),
        Action::List(stream) | Action::ListEnded(stream) => wakes.join(stream.relist()),
      }
    }
    match (removed.queues(), left) {
      (0, _) => {}
      (1, Some(stream)) => wakes.join(gone(stream)),
      (handles, _) => panic!("{handles} handles left the table, and the run knows them not"),
    }
    wake(wakes);
    ran
  }

  /// `me` was passed over, with nothing in its hands: the table's half of the driver's pass.
  pub(crate) fn pass(&self, me: Member) -> Ran {
    let (_, deferred) = lock(&self.streams).passed_over(me, None);
    self.run(deferred, None)
  }

  /// `me` is reclaimed: its seat goes, the table is told, and what its last look had picked hears
  /// that it departed.
  pub(crate) fn reclaim(&self, me: Member) -> Ran {
    let left = self.lists.leave(me);
    wake(left.wakes);
    let holding = left.holding.as_ref();
    let deferred = {
      let mut streams = lock(&self.streams);
      let hold = holding.and_then(|(stream, ticket)| stream.hold_of(me, *ticket));
      streams.left(me, hold, &lost()).1
    };
    let mut ran = self.run(deferred, holding.map(|(stream, _)| stream));
    if let Some((stream, _)) = holding {
      let (ending, wakes) = stream.departed(me);
      ran.endings.extend(ending);
      wake(wakes);
    }
    ran
  }

  /// The team is stopped with an abort: its table is swept, and what that left is run.
  pub(crate) fn sweep(&self) -> Ran {
    let deferred = lock(&self.streams).swept(Unanswered::Stopped(Stopping::Aborting));
    self.run(deferred, None)
  }

  /// The table hears that an item of `stream` was settled in `by`'s turn; `last`: its last.
  pub(crate) fn settled(&self, stream: &Stream<()>, last: bool, by: Option<Member>) -> Ran {
    let deferred = lock(&self.streams).settled(stream.id(), last, by);
    self.run(deferred, None)
  }

  /// The table hears that a reserve of `stream` went unsent; `ending`: it would have ended it.
  pub(crate) fn dropped(&self, stream: &Stream<()>, ending: bool) -> Ran {
    let deferred = lock(&self.streams).dropped(stream.id(), ending);
    self.run(deferred, None)
  }

  /// `stream` is interrupted; `by`: the member in whose turn, where in one.
  pub(crate) fn interrupt(&self, stream: &Stream<()>, by: Option<Member>) -> Ran {
    let deferred = lock(&self.streams).interrupt(stream.id(), Displacement::Withdrawn, by);
    self.run(deferred, None)
  }

  /// The table hears that `stream`'s state was dropped, or that it had none, by `me`.
  pub(crate) fn ended(&self, stream: &Stream<()>, me: Member) -> Ran {
    let deferred = lock(&self.streams).ended(stream.id(), me);
    self.run(deferred, Some(stream))
  }

  /// `me` checks out what it picked of `stream`, which is to be an item: the state that rested.
  pub(crate) fn works(&self, stream: &Stream<()>, me: Member, ticket: Ticket) -> Option<Marble> {
    use crate::entry::Checked;

    let (checked, _, wakes) = stream.check_out(me, ticket);
    wake(wakes);
    match checked {
      Checked::Work(state) => state,
      Checked::Stale | Checked::Skip | Checked::Drop(_) | Checked::Finish(_) => {
        panic!("there is no item for it")
      }
    }
  }
}

/// The item at `place` of `stream` is settled as `kind`, and its mark told; `counts`: it came to a
/// turn. The stream's fate, where that mark completed it. The table is not told.
pub(crate) fn settle_and_tell<Q: Send + Sync>(
  stream: &Stream<Q>,
  place: Position,
  kind: OutcomeKind,
  counts: bool,
) -> Option<Ending<u8>> {
  let _ = stream.settles(place, kind, counts);
  tell(stream, place, counts)
}

/// The mark of the item at `place` of `stream` is told, under its ordinal as its origin.
pub(crate) fn tell<Q: Send + Sync>(
  stream: &Stream<Q>,
  place: Position,
  counts: bool,
) -> Option<Ending<u8>> {
  use crate::after::Streamed;

  let origin = u8::try_from(place.ordinal).expect("a law's stream is short");
  let (_, ending) = stream.told(origin, place, counts);
  ending
}

/// What a check-in answers, taken apart: whether the stream was closed, the state that came back,
/// and the stream's fate. The wakes are made.
pub(crate) fn checked_in<R>(answer: CheckedIn<u8, R>) -> (bool, Option<R>, Option<Ending<u8>>) {
  match answer {
    CheckedIn::Open(wakes) => {
      wake(wakes);
      (false, None, None)
    }
    CheckedIn::Closed { rests, ending } => (true, rests, ending),
  }
}
