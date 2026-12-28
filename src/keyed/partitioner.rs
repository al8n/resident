//! How a keyed team shares its streams out: who places a new stream, and whether a stream's state
//! may move from one member to another.

use core::marker::PhantomData;
use std::collections::BTreeMap;

use crate::{MemberIndex, held::Held};

/// Who names the member that a new stream goes to.
///
/// It is asked at every reserve, on the thread of whoever reserves, and its answer is taken only
/// where a stream opens. An answer that names a member which is not in service, or which the team
/// has passed over, is not taken: the stream goes to whoever is free next, as it does where the
/// answer is `None`.
///
/// Its panic is not caught: it goes on through the caller's reserve, which holds nothing yet.
///
/// Each reading of [`Members`] takes the lock of the team's stream table for that reading. So a
/// placer is cheap, or it is [`Pull`].
///
/// ```
/// use resident::{
///   MemberIndex,
///   keyed::{Members, Partitioner, Placer},
/// };
///
/// /// Names the member with the fewest open streams.
/// struct Fewest;
///
/// impl<K> Placer<K> for Fewest {
///   fn place(&self, _key: &K, members: &Members<'_>) -> Option<MemberIndex> {
///     members
///       .iter()
///       .filter_map(|member| Some((members.open_streams(member)?, member)))
///       .min()
///       .map(|(_, member)| member)
///   }
/// }
///
/// let partitioner = Partitioner::<u64, u64>::new().with_placer(Fewest);
/// ```
pub trait Placer<K: ?Sized> {
  /// The member that a new stream of `key` goes to; `None`: whoever is free next.
  fn place(&self, key: &K, members: &Members<'_>) -> Option<MemberIndex>;
}

/// The placer that names nobody: a member that is free takes the next stream that waits.
///
/// Pulling has a cost. A member works the streams it has before it takes a new one, but for one in
/// a more urgent lane, and that one waits too once the lane of a stream of its own is owed service,
/// as [`Options::pass_limit`](super::Options::pass_limit) and
/// [`Options::max_wait`](super::Options::max_wait) say. So while every member always has an item
/// waiting in a stream of its own, of
/// that lane or a more urgent one, a new key's stream does not start, and neither does a key's next
/// stream behind one whose state nobody is free to drop, for as long as that load lasts. A stream
/// that a placer gives to a member does not wait so.
#[derive(Debug, Clone, Copy, Default)]
pub struct Pull;

impl<K: ?Sized> Placer<K> for Pull {
  fn place(&self, _key: &K, _members: &Members<'_>) -> Option<MemberIndex> {
    None
  }
}

/// A team's members, as a [`Placer`] reads them.
///
/// Each reading is of its own moment, and nothing is held between two: a member that one reading
/// answered may be out of service at the next.
pub struct Members<'a>(&'a dyn Roster);

impl<'a> Members<'a> {
  /// A view over `roster`, for one call of [`Placer::place`].
  pub(crate) const fn of(roster: &'a dyn Roster) -> Self {
    Self(roster)
  }
}

impl Members<'_> {
  /// The members in service, in the order of their places.
  pub fn iter(&self) -> impl Iterator<Item = MemberIndex> + '_ {
    self.0.standing().into_iter()
  }

  /// How many open streams are `member`'s; `None` where nobody is in service at that place.
  pub fn open_streams(&self, member: MemberIndex) -> Option<usize> {
    self.0.open_streams_of(member)
  }
}

/// What [`Members`] reads: a team's stream table, behind its lock. Each door is one short hold.
pub(crate) trait Roster {
  /// The places where a generation stands, in order.
  fn standing(&self) -> Vec<MemberIndex>;

  /// How many open streams are the member's at `index`; `None` where nobody stands there.
  fn open_streams_of(&self, index: MemberIndex) -> Option<usize>;
}

mod sealed {
  /// Implemented by [`Movable`](super::Movable) and [`Pinned`](super::Pinned) alone.
  pub trait Sealed {}
}

/// Whether a stream's state `S` may move from one member to another between two of its items:
/// [`Movable`], or [`Pinned`]. It is sealed: no other type implements it.
pub trait Mobility<S>: sealed::Sealed + 'static {
  /// Whether a stream keeps its member for as long as it is open.
  #[doc(hidden)]
  const PINS: bool;

  /// What a stream's entry holds between two of its items.
  #[doc(hidden)]
  type Rests: Send + 'static;

  /// Puts the state of `stream` at rest: in what it answers, or on `shelf`, its member's own.
  #[doc(hidden)]
  fn rest(stream: u64, state: S, shelf: &mut BTreeMap<u64, S>) -> Self::Rests;

  /// Takes the state of `stream` from where it rests; `None` where `shelf` was to hold it, and does
  /// not.
  #[doc(hidden)]
  fn take(stream: u64, rests: Self::Rests, shelf: &mut BTreeMap<u64, S>) -> Option<S>;
}

/// A stream's state may move: between two items it rests with its stream, and any member may work
/// the next one. The state is `Send`. It is the default of a [`Partitioner`].
pub struct Movable(());

impl sealed::Sealed for Movable {}

impl<S: Send + 'static> Mobility<S> for Movable {
  const PINS: bool = false;

  type Rests = S;

  fn rest(_stream: u64, state: S, _shelf: &mut BTreeMap<u64, S>) -> S {
    state
  }

  fn take(_stream: u64, rests: S, _shelf: &mut BTreeMap<u64, S>) -> Option<S> {
    Some(rests)
  }
}

/// A stream's state stays with the member that made it, and need not be `Send`. The stream keeps
/// its member while it is open, and ends with it where that member is lost.
pub struct Pinned(());

impl sealed::Sealed for Pinned {}

impl<S: 'static> Mobility<S> for Pinned {
  const PINS: bool = true;

  type Rests = ();

  fn rest(stream: u64, state: S, shelf: &mut BTreeMap<u64, S>) {
    let earlier = shelf.insert(stream, state);
    debug_assert!(earlier.is_none(), "a stream has one state");
  }

  fn take(stream: u64, _rests: (), shelf: &mut BTreeMap<u64, S>) -> Option<S> {
    shelf.remove(&stream)
  }
}

/// The types that a [`Partitioner`] names and holds no value of. They are a function's answer, so
/// they bear on neither its `Send` nor its `Sync`.
type Kinds<K, C, M> = fn() -> (K, C, M);

/// How a keyed team shares its streams out: the types of its key `K` and its scope `C`; whether a
/// stream's state may move, `M`; and who places a new stream, `U`.
///
/// [`new`](Self::new) is the common one: states move, and a free member pulls the next stream.
pub struct Partitioner<K, C, M = Movable, U = Pull> {
  /// Held: a launch keeps it across its waits, and refuses with it still in hand.
  placer: Held<U>,
  kinds: PhantomData<Kinds<K, C, M>>,
}

impl<K, C> Partitioner<K, C> {
  /// A partitioner whose streams' states are [`Movable`], and whose placer is [`Pull`].
  pub const fn new() -> Self {
    Self {
      placer: Held::new(Pull),
      kinds: PhantomData,
    }
  }
}

impl<K, C> Default for Partitioner<K, C> {
  fn default() -> Self {
    Self::new()
  }
}

impl<K, C, M, U> Partitioner<K, C, M, U> {
  /// The same partitioner, whose streams' states are [`Pinned`].
  #[must_use]
  pub fn pinned(self) -> Partitioner<K, C, Pinned, U> {
    Partitioner {
      placer: self.placer,
      kinds: PhantomData,
    }
  }

  /// The same partitioner, with `placer` in the place of the one it had.
  #[must_use]
  pub fn with_placer<V: Placer<K>>(self, placer: V) -> Partitioner<K, C, M, V> {
    Partitioner {
      placer: Held::new(placer),
      kinds: PhantomData,
    }
  }

  /// Its placer.
  pub const fn placer(&self) -> &U {
    self
      .placer
      .get()
      .expect("a partitioner keeps its placer until it goes")
  }

  /// Its placer, out of it.
  pub(crate) fn into_placer(self) -> U {
    self
      .placer
      .into_inner()
      .expect("a partitioner keeps its placer until it goes")
  }
}

#[cfg(test)]
mod tests;
