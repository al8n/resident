#![allow(dead_code, reason = "driven from step 3")]
//! A keyed team's stream table: the pure machine that is told what happened to an item's stream,
//! and answers which stream takes an item, which streams end, which one is next in its key's line,
//! and what its driver closes and lists.

use core::convert::Infallible;

use crate::{Member, Unanswered};

/// One stream's name: a count, never used again.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) struct StreamId(u64);

impl StreamId {
  /// The count.
  pub(crate) const fn get(self) -> u64 {
    self.0
  }
}

/// Why no later item may join a stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Seal {
  /// Its last item is on its way.
  Last,
  /// None will come: it ends once nothing of it is pending.
  Closing,
}

/// Where a team's streams keep their state between two items.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum MobilityKind {
  /// The state rests in the stream's own entry.
  Movable,
  /// The state rests with the stream's member.
  Pinned,
}

/// What a member has of a stream in its hands, as its driver read it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Hold {
  /// The stream's state is out with the member: lent to its turn, or taken to be dropped.
  State(StreamId),
  /// An item of the stream, and no state: held for `prepare`, claimed for a take, or taken and not
  /// yet lent.
  Item(StreamId),
}

/// Who drops the state of a stream whose queue is collected.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Dropper {
  /// Nobody: the stream has no state, or the member that holds it has left.
  Nobody,
  /// That member: at the boundary of the turn it is in, or at its next.
  Member(Member),
  /// Whoever is free first: the state rests in the stream's entry.
  Anyone,
  /// The sweep: a state that rests is taken out, and dropped with what the sweep lets go.
  Sweep,
}

/// What an opening tells whoever makes the stream's cells.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Opening {
  /// The new stream's id.
  pub(crate) id: StreamId,
  /// Whether an earlier entry of its key stands before it in its line: it waits for that one.
  pub(crate) waits: bool,
  /// The member that a placer's answer named, where that answer was taken.
  pub(crate) member: Option<Member>,
}

/// What a lookup answers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Lookup<E> {
  /// The key's stream takes the item.
  Existing { id: StreamId, queue: E },
  /// A new stream was opened for it.
  Opened { id: StreamId, queue: E },
  /// The item is refused, so.
  Refused(Unanswered<Infallible>),
}

/// What the table answers: a verb, for its driver to do once the table's lock is let go, in order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Action<E> {
  /// Close this stream's queue, and settle what it holds with `outcome`. `state`: who drops its
  /// state.
  Close {
    queue: E,
    outcome: Unanswered<Infallible>,
    state: Dropper,
  },
  /// The stream is first in its key's line now: it is ready where it holds items.
  Promote(E),
  /// The stream has no member, and reads ready: list it as unassigned.
  List(E),
}

/// What one door leaves for its driver: its actions, in order; and what the door took out of the
/// table, which whoever called the door drops once the table's lock is let go.
#[derive(Debug)]
#[must_use = "its actions are the driver's to run, and what it removed is dropped after the table's lock"]
pub(crate) struct Deferred<K, C, E> {
  /// What the driver does once the table's lock is let go, in order.
  pub(crate) actions: Vec<Action<E>>,
  /// What the door took out of the table: no key, scope or handle is dropped under its lock.
  pub(crate) removed: Removed<K, C, E>,
}

impl<K, C, E> Default for Deferred<K, C, E> {
  fn default() -> Self {
    Self {
      actions: Vec::new(),
      removed: Removed::default(),
    }
  }
}

/// Every scope the table knows, each once, in order: what `scopes()` answers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Scopes<C>(Vec<C>);

impl<C> Scopes<C> {
  /// The scopes, in order.
  pub(crate) fn as_slice(&self) -> &[C] {
    &self.0
  }

  /// The scopes that `is_covered` answers `true` for, in their order: what `release` takes.
  pub(crate) fn covered(self, is_covered: impl FnMut(&C) -> bool) -> Covered<C> {
    Covered(self.0.into_iter().filter(is_covered).collect())
  }
}

/// The scopes a release covers: some of `scopes()`'s answer, each once, in its order. Only
/// `Scopes::covered` makes one, so `release` may search it by halves.
#[derive(Debug)]
pub(crate) struct Covered<C>(Vec<C>);

/// The keys, the scopes and the handles that a door took out of the table. They have no order.
#[derive(Debug)]
pub(crate) struct Removed<K, C, E> {
  keys: Vec<K>,
  scopes: Vec<C>,
  queues: Vec<E>,
}

impl<K, C, E> Default for Removed<K, C, E> {
  fn default() -> Self {
    Self {
      keys: Vec::new(),
      scopes: Vec::new(),
      queues: Vec::new(),
    }
  }
}

impl<K, C, E> Removed<K, C, E> {
  /// How many keys it holds.
  pub(crate) fn keys(&self) -> usize {
    self.keys.len()
  }

  /// How many scopes it holds.
  pub(crate) fn scopes(&self) -> usize {
    self.scopes.len()
  }

  /// How many handles on a stream's cells it holds.
  pub(crate) fn queues(&self) -> usize {
    self.queues.len()
  }

  /// Whether it holds nothing.
  pub(crate) fn is_empty(&self) -> bool {
    self.keys.is_empty() && self.scopes.is_empty() && self.queues.is_empty()
  }
}

/// The proof that the table's lock is held. Only `streams` makes one, inside a door, and hands it
/// to `Cells`: no other code can call a door of a stream's cells.
pub(crate) struct Locked(());

/// What the table hands a stream's cells: each of its steps runs inside a door, under its lock.
const LOCKED: &Locked = &Locked(());

/// One stream's cells, as the table reaches them under its lock. Its doors are the table's alone,
/// and `hand_off` is `passed_over`'s alone.
pub(crate) trait Cells {
  /// One more is pending: a reserve joined the stream.
  fn admit(&self, locked: &Locked);
  /// Publishes the stream's seal, or its withdrawal.
  fn seal(&self, locked: &Locked, seal: Option<Seal>);
  /// Whether nothing of the stream is pending.
  fn is_drained(&self, locked: &Locked) -> bool;
  /// Whether an item of the stream was ever committed.
  fn has_started(&self, locked: &Locked) -> bool;
  /// The stream is closed: its member works no later item of it.
  fn close(&self, locked: &Locked);
  /// Publishes the stream's member, or that it has none.
  fn set_member(&self, locked: &Locked, member: Option<Member>);
  /// Under the stream's state cell's lock: where the state reads at rest, the stream's member is
  /// cleared. Whether it was.
  fn hand_off(&self, locked: &Locked, from: Member) -> bool;
  /// Whether the stream reads ready.
  fn is_ready(&self, locked: &Locked) -> bool;
}
