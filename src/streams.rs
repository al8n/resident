#![allow(dead_code, reason = "driven from step 3")]
//! A keyed team's stream table: the pure machine that is told what happened to an item's stream,
//! and answers which stream takes an item, which streams end, which one is next in its key's line,
//! and what its driver closes and lists.
//!
//! # What the table keeps, and what each door costs
//!
//! **Work** (n: the table's entries; s: the scopes a line remembers; r: the released scopes the
//! table remembers; w: the roster's places). A door that names one stream or one key does O(log n)
//! through the map of entries, O(log s) for a scope, O(log w) in the roster, and O(1) through the
//! table of lines: expected, for a `Hash` that tells its keys apart, and amortized over the table's
//! growth and compaction. A `lookup` whose scope is new to its key does O(log r) more. No door hashes a
//! key: the caller of one that names a key makes its hash with the table's `hasher`, before it
//! takes the table's lock. A walk (`left`, `passed_over`, `release`, `swept`) visits every entry
//! once, and does O(log n), and O(log w) in the roster, for each entry it changes or removes.
//! `release` also visits every line and every scope a line remembers, twice, and reads each scope
//! it meets against the covered list by halves: once before its first write, so that a comparison
//! that panics leaves the table as it was, and once to forget what is covered; and it finds each
//! covered scope's place among the released ones in O(log r), and moves those once; `swept` also visits
//! every line and every scope a line remembers, once, to hand each back, and the sweep is the
//! table's last door; `scopes()` visits every remembered scope once, and clones each distinct one.
//! `queues()`, and `closing` with it, visits every entry once, and `standing()` every place. No
//! door scans or shifts a line's entries, and none shifts its scopes.
//!
//! **Memory.** The table's state is the table of lines, bounded as `compact_lines` says and freed
//! by a sweep, and B-trees: the entries, the roster, and each line's scopes. A B-tree frees its
//! nodes as it shrinks, and may keep one empty node until it is dropped. A line that remembers a
//! scope holds one node of 11 slots at least, until the line leaves. The released scopes are one
//! vector, of as many as the table was told to remember at most: each keeps its caller's scope
//! alive until it is forgotten. The roster keeps one record for each place that ever had a
//! generation, at most the width, for the table's life. A swept table holds its roster and the
//! outcomes it was given, and nothing else.
//!
//! **Allocation.** A line allocates nothing for its entries, and nothing for its scopes before it
//! remembers one. A B-tree allocates and frees its own nodes as what it holds comes and goes: O(log
//! n) nodes at most for one entry, and O(log s) for one scope, and none in most doors. The table of
//! lines allocates only where it grows or is compacted. A door's answer is its caller's to free,
//! and a walk's list of ids is freed in its door: each is sized by what the door acts on.
//! `scopes()` gathers the scopes it answers in a set of borrows, sized by them, and frees it in its
//! door. A `release` of a scope that is not remembered yet makes the vector of the released scopes
//! anew.

#[cfg(test)]
use core::hash::{BuildHasher, Hash};
use core::{cmp::Ordering, convert::Infallible, mem, num::NonZeroUsize, panic::AssertUnwindSafe};
use std::{
  collections::{BTreeMap, BTreeSet},
  hash::RandomState,
  panic::{catch_unwind, resume_unwind},
};

use hashbrown::HashTable;

use crate::{
  CallbackKind, Displacement, Generation, Member, MemberIndex, Reassignment, Unanswered,
  claim::{discard, let_go},
  member::Caught,
};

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

impl Hold {
  /// The stream it names.
  const fn stream(self) -> StreamId {
    match self {
      Self::State(id) | Self::Item(id) => id,
    }
  }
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
  /// The stream's queue was closed, and its state still rests in its cells, but the member that was
  /// to drop that state has left: list it as unassigned, so that whoever is free drops the state,
  /// and tells `ended`. Until then its entry stays in its key's line, and nothing behind it is
  /// promoted. Its queue is not closed again.
  ListEnded(E),
}

/// What one door leaves for its driver: its actions, in order; and what the door took out of the
/// table, which whoever called the door drops once the table's lock is let go.
///
/// Up to the sweep, a stream's queue is closed by one `Close`, which names who drops its state. A
/// later door that leaves that state for whoever is free, because the member named has left, says
/// so by one `ListEnded`, and never by a second `Close`.
///
/// It has no drop of its own: its driver takes it apart by move, its actions to run and what the
/// door removed to let go. Dropped whole, it lets no key or scope go outside a catch of its own:
/// [`Removed`] lets each go so, and an action holds only a handle and an outcome of the crate's.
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
  ///
  /// `is_covered` is a caller's code, and a scope's drop may be one too: either may panic. So
  /// `is_covered` reads each scope borrowed, under a catch, while the snapshot still holds every
  /// clone; and each value that is let go here is let go under a catch of its own, outside any
  /// unwind. Where `is_covered` panics, it is let go, and then every clone, and then its panic goes
  /// on. Otherwise it is let go, and then each clone that it does not cover. What one of those
  /// drops panics with is disposed of, with nobody to tell.
  pub(crate) fn covered(mut self, mut is_covered: impl FnMut(&C) -> bool) -> Covered<C> {
    let scopes = mem::take(&mut self.0);
    let answers = catch_unwind(AssertUnwindSafe(|| {
      scopes.iter().map(&mut is_covered).collect::<Vec<bool>>()
    }));
    discard(is_covered);
    let answers = match answers {
      Ok(answers) => answers,
      Err(payload) => {
        for scope in scopes {
          discard(scope);
        }
        resume_unwind(payload)
      }
    };
    let mut covered = Vec::new();
    for (scope, covers) in scopes.into_iter().zip(answers) {
      if covers {
        covered.push(scope);
      } else {
        discard(scope);
      }
    }
    Covered(covered)
  }
}

impl<C> Drop for Scopes<C> {
  /// Never unwinds: each scope that the snapshot still holds is let go under a catch of its own,
  /// with nobody to tell, so that none is dropped inside the unwind of another value's drop.
  fn drop(&mut self) {
    self.0.drain(..).for_each(discard);
  }
}

/// The scopes a release covers: some of `scopes()`'s answer, each once, in its order. Only
/// `Scopes::covered` makes one, so `release` may search it by halves.
#[derive(Debug)]
pub(crate) struct Covered<C>(Vec<C>);

impl<C> Drop for Covered<C> {
  /// Never unwinds: each scope that a release covered is let go under a catch of its own, with
  /// nobody to tell, so that none is dropped inside the unwind of another value's drop.
  fn drop(&mut self) {
    self.0.drain(..).for_each(discard);
  }
}

/// The keys, the scopes and the handles that a door took out of the table. They have no order.
#[derive(Debug)]
pub(crate) struct Removed<K, C, E> {
  keys: Vec<K>,
  scopes: Vec<C>,
  queues: Vec<E>,
}

impl<K, C, E> Drop for Removed<K, C, E> {
  /// Never unwinds: each key and each scope is let go under a catch of its own, with nobody to
  /// tell, so that none is dropped inside the unwind of another value's drop. Each handle is let
  /// go by its own drop, which does not unwind.
  fn drop(&mut self) {
    self.keys.drain(..).for_each(discard);
    self.scopes.drain(..).for_each(discard);
  }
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

  /// Takes the handles out: whoever takes them lets them go. The keys and the scopes stay.
  pub(crate) fn take_queues(&mut self) -> Vec<E> {
    mem::take(&mut self.queues)
  }

  /// Lets everything it holds go, the handles, the keys and the scopes, each under a catch of its
  /// own: what a drop panicked with goes into `caught`, under [`CallbackKind::Drop`], and the next
  /// value is let go all the same.
  pub(crate) fn let_go(mut self, caught: &mut Vec<Caught>) {
    for queue in self.queues.drain(..) {
      let_go(queue, CallbackKind::Drop, caught);
    }
    for key in self.keys.drain(..) {
      let_go(key, CallbackKind::Drop, caught);
    }
    for scope in self.scopes.drain(..) {
      let_go(scope, CallbackKind::Drop, caught);
    }
  }

  /// Hands back a line that left the table: its key, its latest scope, and the scopes it had seen.
  fn line(&mut self, line: Line<K, C>) {
    self.keys.push(line.key);
    self.scopes.extend(line.latest);
    self.scopes.extend(line.seen);
  }
}

/// The proof that the table's lock is held. Only `streams` makes one, inside a door, and hands it
/// to `Cells`: no other code can call a door of a stream's cells.
pub(crate) struct Locked(());

/// What the table hands a stream's cells: each of its steps runs inside a door, under its lock.
const LOCKED: &Locked = &Locked(());

/// One stream's cells, as the table reaches them under its lock. Its doors are the table's alone,
/// and `hand_off` is `passed_over`'s alone.
///
/// The table calls them in five orders, which the halves that take no lock rely on:
/// - a reserve is counted, by `admit`, before its queue is handed out;
/// - a seal is published, by `seal`, before the count is read, by `is_drained`;
/// - a stream's member is published, by `set_member`, before `is_ready` is read to list it;
/// - a pass clears a stream's member, by `hand_off`, before it reads `is_ready`;
/// - the count is read, by `is_drained`, before whether the stream started, by `has_started`:
///   wherever the table decides that a stream holds no state because it never started, a reading
///   that it never started counts only after its count has read drained.
///
/// An implementor is a handle of its driver's own, as the opener that `lookup` is given is: its
/// doors, its `Clone` and its `Drop` do not unwind. The table clones handles and lets them go
/// inside its doors, and hands them out in its answers, where nothing of the table's catches for
/// them: what a handle owns of a caller's, it lets go under catches inside its own drop.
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

/// A keyed team's stream table: told what happened to a stream, it answers which stream takes an
/// item, and what its driver does. It holds each stream's queue for its driver, and reaches that
/// stream's cells through `Cells`: the same doors, with the same answers of the cells, give the
/// same answers.
///
/// A key's and a scope's `Eq` and `Ord` run in the doors, on the caller's own thread, under the
/// driver's lock, and they are pure. One may panic, and the panic goes on through the door: no door
/// compares a key or a scope after its first write, but for the later searches of `lookup`, and the
/// second pass of `release`, which repeat comparisons made before it. So the panic leaves the table
/// as it was before the call. `Clone` runs there too, and does not panic: the driver hands shared
/// keys and scopes, whose clone is a count. A key's `Hash` runs in no door. Two scopes that compare
/// equal are the same scope: nothing that tells them apart may decide a release.
///
/// The opener that `lookup` is given does not unwind, and neither does a stream's handle, as
/// `Cells` says. An unwind out of a door that no comparison raised is a defect of the crate, after
/// which the table promises nothing.
///
/// A key's or a scope's drop may panic. No door drops one: what leaves the table is handed back
/// in a [`Removed`]. That holder, [`Scopes`], [`Covered`] and the table itself each let every key
/// and scope they hold go under a catch of its own, with nobody to tell, so that none is dropped
/// inside the unwind of another value's drop.
#[derive(Debug)]
pub(crate) struct Streams<K, C, E> {
  /// Where the team's streams keep their state between two items.
  mobility: MobilityKind,
  /// What a key's hash is made with, by its driver, before a door that names the key.
  hasher: RandomState,
  /// One line for each key, under its key's stored hash. It is seeded at random, so no answer
  /// walks it for its order.
  lines: HashTable<Line<K, C>>,
  /// Every entry, by its id: walked in the order the entries were made. Each record names its
  /// neighbours in its key's line, so each line is a list linked through this map.
  entries: BTreeMap<StreamId, Record<C, E>>,
  /// The scopes that the last releases covered: what refuses a later item of one where its key's
  /// line cannot.
  released: ReleasedScopes<C>,
  /// The next entry's id; `None` once the count is spent.
  next: Option<u64>,
  /// How many entries are streams that hold a queue.
  open: usize,
  /// How many entries are tombstones.
  tombstones: usize,
  /// How many streams may hold a queue at once; `None` sets no most.
  max_streams: Option<NonZeroUsize>,
  /// How many members' places the team has: an index past it names no place.
  width: NonZeroUsize,
  /// What is enlisted at each place that has had a generation, by its index. Nothing is kept for a
  /// place that never had one, so nothing is allocated in proportion to the width.
  roster: BTreeMap<MemberIndex, Enlistment>,
  /// The sweep's outcome, once the table is swept: from then on no door changes anything.
  swept: Option<Unanswered<Infallible>>,
  /// A graceful stop's outcome, once the table is closing: from then on every lookup is refused,
  /// and every other door works on.
  closing: Option<Unanswered<Infallible>>,
}

/// The scopes that the table's releases covered, the newest of them. An item that comes later under
/// one is refused, whatever its key. A scope that is released again while it is here keeps its
/// place; past the most, the oldest goes first.
///
/// It is one vector in the scopes' own order, so that a scope is found by halves, and each has its
/// age: of `n` scopes, the oldest has 0, and the newest `n - 1`. A release finds the place of each
/// scope before the door's first write, and its scopes go in by those places afterwards, with no
/// further comparison: one that panics has changed nothing.
#[derive(Debug)]
struct ReleasedScopes<C> {
  /// How many it remembers at most. At 0 it remembers none, and compares nothing.
  most: usize,
  /// Each scope, in order, with its age.
  held: Vec<(C, usize)>,
}

/// Where a scope that a release covers goes among the released ones.
struct Place {
  /// The first of those held that stands behind it.
  before: usize,
  /// Its own place in the covered list.
  of: usize,
}

impl<C: Ord + Clone> ReleasedScopes<C> {
  /// Its place among the scopes held, or where it would stand. O(log r).
  fn find(&self, scope: &C) -> Result<usize, usize> {
    self.held.binary_search_by(|(held, _)| held.cmp(scope))
  }

  /// Whether `scope` is here. No scope never is.
  fn has(&self, scope: Option<&C>) -> bool {
    scope.is_some_and(|scope| self.find(scope).is_ok())
  }

  /// The place of each scope of `covered` that is not here yet, in order. It writes nothing.
  fn places(&self, covered: &Covered<C>) -> Vec<Place> {
    if self.most == 0 {
      return Vec::new();
    }
    let places = covered.0.iter().enumerate().filter_map(|(of, scope)| {
      let before = self.find(scope).err()?;
      Some(Place { before, of })
    });
    places.collect()
  }

  /// Takes in the scopes of `covered` that `places` names, each newer than the one before it. What
  /// is then past the most goes into `forgotten`, the oldest first to go; and of more scopes than
  /// the most, the first are never taken in. It compares nothing. O(r).
  fn take_in(&mut self, covered: &Covered<C>, places: Vec<Place>, forgotten: &mut Vec<C>) {
    if places.is_empty() {
      return;
    }
    let had = self.held.len();
    let gone = (had + places.len()).saturating_sub(self.most);
    let mut held = Vec::with_capacity(had + places.len() - gone);
    let mut keep =
      |(scope, age): (C, usize), held: &mut Vec<(C, usize)>| match age.checked_sub(gone) {
        Some(age) => held.push((scope, age)),
        None => forgotten.push(scope),
      };
    let mut older = mem::take(&mut self.held).into_iter().enumerate().peekable();
    for (nth, Place { before, of }) in places.into_iter().enumerate() {
      while let Some((_, scope)) = older.next_if(|&(place, _)| place < before) {
        keep(scope, &mut held);
      }
      if let Some(age) = (had + nth).checked_sub(gone) {
        held.push((covered.0[of].clone(), age));
      }
    }
    for (_, scope) in older {
      keep(scope, &mut held);
    }
    self.held = held;
  }
}

/// How much of the table of lines may stand empty once its lines have left. It is compacted by its
/// buckets: wherever lines leave, it shrinks to the size class that holds the larger of its floor
/// and this many times its lines, and it does so only where it has more buckets than that class.
const SLACK: usize = 4;

/// The lines that the table of lines keeps room for however empty it stands: the room of the
/// 16-bucket size class, which holds 14 lines. The table rounds what it is asked for up to a size
/// class, so a floor that is not a class's own room would keep the room of the class above it. A
/// lone key whose line comes and goes then allocates no table at its edge; and the room is a
/// constant for the table.
const LINES_FLOOR: usize = 14;

/// One key's line: its entries, first to newest, and the scopes it has seen. Its first entry is
/// the one that may run: a stream that is first is open, and every stream behind it waits.
///
/// The line keeps no buffer of its entries. It names its first and its newest, and each entry's
/// record names its neighbours: the line is a list linked through the map of entries. An entry
/// joins at the back, and leaves from wherever it stands: its two neighbours are linked to each
/// other, each through the map of entries in O(log n), and the line's own two names change only
/// where it stood at an end. Nothing is shifted, and a line allocates nothing for its entries.
///
/// Its scopes are a B-tree set: a scope is seen, or found, in O(log s), and a release takes the
/// covered ones out where they stand. The set allocates nothing until the line sees its first
/// scope, and frees its nodes as it shrinks; it may keep one empty node until the line leaves.
#[derive(Debug)]
struct Line<K, C> {
  /// The key's hash, under which the line is stored.
  hash: u64,
  /// The key.
  key: K,
  /// Its first entry: the one that may run. `None` exactly where the line holds no entry, as
  /// `last` is.
  first: Option<StreamId>,
  /// Its newest entry: the one that an address of its latest scope joins, or ends. `None` exactly
  /// where the line holds no entry, as `first` is. An entry's id is counted as the entry is made,
  /// and the entry joins the back of its line, so the ids rise from `first` to `last`.
  last: Option<StreamId>,
  /// The latest scope it has seen: what an address's scope is compared with.
  latest: Option<C>,
  /// Whether a release has covered that latest scope.
  released: bool,
  /// Each scope it has seen that no release has covered, in order. Two scopes that compare equal
  /// are the same scope, so it holds each once.
  seen: BTreeSet<C>,
  /// Its scope epoch: how many times a later scope has become its latest. `None` once that count
  /// is spent.
  epoch: Option<u64>,
}

/// What the table keeps of one entry of a line, with its two neighbours there: each line is a
/// list linked through these records. Only `enter` and `remove` write a link.
#[derive(Debug)]
struct Record<C, E> {
  /// Its key's hash: its line is found by it, and by the entry's id where the entry stands at an
  /// end of that line.
  hash: u64,
  /// The scope that it belongs to: its line's latest as it entered the line, whether its first
  /// address named that scope or none. `enter` gives it. `None` where its line had seen no scope.
  scope: Option<C>,
  /// A stream's member. An entry of another kind keeps one only where it waits for that member.
  member: Option<Member>,
  /// Whether a member has had it.
  had_member: bool,
  /// Its line's scope epoch when it entered the line: `enter` gives it. A stream whose epoch is no
  /// longer its line's was overtaken by a later scope.
  epoch: Option<u64>,
  /// The entry before it in its line: `None` where it is its line's first, the entry that may
  /// run. `enter` gives it.
  prev: Option<StreamId>,
  /// The entry behind it in its line: `None` where it is its line's newest.
  next: Option<StreamId>,
  /// What it is now.
  kind: Kind<E>,
}

/// What an entry is: a stream, an ended entry, or a tombstone.
#[derive(Debug)]
enum Kind<E> {
  /// It holds a queue.
  Stream { queue: E, seal: Option<Seal> },
  /// Its queue is collected, and its state is still to be dropped: it keeps a handle on its cells
  /// until then.
  Ended { cells: E, awaits: Awaits },
  /// It was interrupted, or refused at its opening: its later items are refused for `cause`, until
  /// its own end. Where its state is still to be dropped, it keeps a handle on its cells until
  /// then.
  Tombstone {
    cause: Displacement,
    awaits: Option<(Awaits, E)>,
  },
}

/// Whom an entry waits for, to drop its state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Awaits {
  /// That member.
  Member(Member),
  /// Whoever is free first.
  Anyone,
}

impl Awaits {
  /// Whether a drop by `by` is the one it waits for.
  fn is_for(self, by: Member) -> bool {
    match self {
      Self::Member(member) => member == by,
      Self::Anyone => true,
    }
  }
}

/// In whose turn a stream's queue is collected, for who drops the stream's state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Turn {
  /// In no member's turn of the stream: a caller's door, or another stream's turn.
  Outside,
  /// In this member's turn: the stream's state may be lent to it.
  Of(Member),
  /// At the departure of a member that had the stream's state out in its hands: the state went
  /// with it, whoever the table records as the stream's member.
  Departed,
  /// In a door's walk, for a stream that waited in its line when the door began: it was never
  /// open, and holds no state, though an earlier step of the walk brought it to the front.
  NeverOpen,
}

impl Turn {
  /// The turn of `by`, where a door names one.
  fn of(by: Option<Member>) -> Self {
    by.map_or(Self::Outside, Self::Of)
  }
}

/// What the table keeps of one member's place.
#[derive(Debug, Clone, Copy, Default)]
struct Enlistment {
  /// The generation that stands there: it was enlisted, and has not left.
  standing: Option<Generation>,
  /// No generation below it is ever enlisted there.
  floor: u64,
  /// Whether the place's last generation has stood there: no generation is enlisted there again.
  spent: bool,
  /// Whether the generation that stands there was passed over since it last took a stream: a
  /// placer's answer for it is not taken.
  passed_over: bool,
  /// How many open streams are its member's. It is kept while a generation stands there, and tells
  /// nothing where none does.
  open: usize,
}

impl<C, E> Record<C, E> {
  /// Whom the entry waits for to drop its state, where it waits.
  fn awaits(&self) -> Option<Awaits> {
    match &self.kind {
      Kind::Stream { .. } => None,
      Kind::Ended { awaits, .. } => Some(*awaits),
      Kind::Tombstone { awaits, .. } => awaits.as_ref().map(|(awaits, _)| *awaits),
    }
  }
}

impl<K, C: Ord + Clone> Line<K, C> {
  /// A new line of `key`, stored under `hash`, which holds no entry, whose latest is `scope`, and
  /// which has seen it. Its set is filled by `see`, one insert into the empty set: nothing is
  /// allocated for its scopes where it has none.
  fn new(hash: u64, key: K, scope: Option<&C>) -> Self {
    let mut line = Self {
      hash,
      key,
      first: None,
      last: None,
      latest: scope.cloned(),
      released: false,
      seen: BTreeSet::new(),
      epoch: Some(0),
    };
    line.see(scope);
    line
  }

  /// The line has seen `scope`: a clone of it joins `seen`, in its order, where the line has not
  /// seen it yet. No scope is nothing to see. A scope the set holds already is neither cloned nor
  /// inserted again: an insert of a scope that is there would drop the clone, and no door drops a
  /// scope. O(log s).
  fn see(&mut self, scope: Option<&C>) {
    if let Some(scope) = scope
      && !self.seen.contains(scope)
    {
      self.seen.insert(scope.clone());
    }
  }
}

impl<K: Eq + Clone, C: Ord + Clone, E: Cells + Clone> Streams<K, C, E> {
  /// A table of `width` members' places, where nobody stands yet, whose streams keep their state
  /// as `mobility` says, and of which `max_streams` at most hold a queue at once. It remembers no
  /// released scope: see [`remembering`](Self::remembering).
  pub(crate) fn new(
    mobility: MobilityKind,
    width: NonZeroUsize,
    max_streams: Option<NonZeroUsize>,
  ) -> Self {
    Self {
      mobility,
      hasher: RandomState::new(),
      lines: HashTable::new(),
      entries: BTreeMap::new(),
      released: ReleasedScopes {
        most: 0,
        held: Vec::new(),
      },
      next: Some(0),
      open: 0,
      tombstones: 0,
      max_streams,
      width,
      roster: BTreeMap::new(),
      swept: None,
      closing: None,
    }
  }

  /// The same table, which remembers the newest `released_scopes` scopes that its releases cover;
  /// at 0, none.
  #[must_use]
  pub(crate) fn remembering(mut self, released_scopes: usize) -> Self {
    self.released.most = released_scopes;
    self
  }

  /// What a key's hash is made with. Its driver clones it once, and makes each hash that a door is
  /// given before it takes the table's lock: a key's `Hash` is a caller's code.
  pub(crate) const fn hasher(&self) -> &RandomState {
    &self.hasher
  }

  /// A member's state stands, and it takes work. It is dropped where the member's index is past
  /// the width, where another generation stands at its place, where its generation is below that
  /// place's floor, or where the place's generations are spent.
  pub(crate) fn enlisted(&mut self, member: Member) {
    if self.swept.is_some() || !self.has_place(member.index()) {
      return;
    }
    let place = self.roster.entry(member.index()).or_default();
    if place.standing.is_none() && !place.spent && member.generation().get() >= place.floor {
      place.standing = Some(member.generation());
      place.passed_over = false;
      place.open = 0;
    }
  }

  /// Finds the stream that takes an item of `key` under `scope`, or opens one. `hash`: the key's,
  /// made with `hasher`. `ends`: the item is its stream's last. `placed`: a placer's answer.
  /// `open`: the opener, which makes a new stream's cells, and answers `None` where its queue
  /// cannot be made. It stays its caller's: the table calls it through the reference, once at most,
  /// and only where a stream opens, and never moves it or drops it. What it holds is dropped by its
  /// caller, once the table's lock is let go: no value of a caller's is dropped inside a door. It
  /// does not unwind.
  ///
  /// A table that is swept, or that is closing, refuses every item, with the outcome of either.
  ///
  /// An address with no scope is the same as whatever the key's line has seen, and a scope is
  /// later than no scope. A later scope interrupts the key's newest stream as superseded, unless
  /// that stream's last item is on its way; a tombstone there has come to its own end; and the next
  /// stream opens behind whatever stays. An earlier one is refused as superseded, and the line
  /// remembers it, unless the table remembers a release of it: no second release would take it out
  /// again. The same scope is refused where a release has covered it; otherwise it joins the newest
  /// stream where that stream has no seal, it is refused for a tombstone's cause, and it opens the
  /// next stream behind any other entry.
  ///
  /// A later scope, and any scope of a key that has no line, is refused as released where the table
  /// remembers a release of it, whichever key it was used with: the line cannot tell. An item
  /// refused as released changes nothing, also where it ends its stream: the release that covered
  /// its scope ended every stream and every tombstone under it, and none opens there again.
  ///
  /// Its work: the key's line, found under the key's hash in O(1) expected, names its newest
  /// entry, which is read through the map of entries in O(log n). Seeing a scope costs O(log s),
  /// each entry it ends or enters O(log n), and a placer's answer O(log w). Only an item whose scope
  /// is new to its key, or earlier than its latest, reads the released scopes, in O(log r).
  pub(crate) fn lookup<F: FnMut(Opening) -> Option<E>>(
    &mut self,
    key: &K,
    hash: u64,
    scope: Option<&C>,
    ends: bool,
    placed: Option<MemberIndex>,
    open: &mut F,
  ) -> (Lookup<E>, Deferred<K, C, E>) {
    let mut deferred = Deferred::default();
    if let Some(outcome) = self.swept.as_ref().or(self.closing.as_ref()) {
      return (Lookup::Refused(outcome.clone()), deferred);
    }
    // A placer's answer for a member that was passed over, and has taken no stream since, is no
    // answer: the stream waits for whoever is free.
    let placed = placed.filter(|&index| !self.is_passed_over(index));
    let released = || Lookup::Refused(Unanswered::Displaced(Displacement::Released));
    let Some(line) = self.lines.find_mut(hash, |line| line.key == *key) else {
      if self.released.has(scope) {
        return (released(), deferred);
      }
      let lookup = self.opening(key, hash, scope, ends, placed, open);
      return (lookup, deferred);
    };
    let newest = line.last;
    let lookup = match scope_order(scope, line.latest.as_ref()) {
      // It is asked first: it compares, and nothing is written yet.
      Ordering::Greater if self.released.has(scope) => released(),
      Ordering::Greater => {
        // `see` comes first: it compares, and nothing is written yet. The line has seen this scope
        // from now on, so it stays whatever leaves it.
        line.see(scope);
        let before = mem::replace(&mut line.latest, scope.cloned());
        deferred.removed.scopes.extend(before);
        // A later scope opens the line's next epoch. Past the last epoch it can number, the epoch
        // is spent, and every stream of the line is judged overtaken: the end of the envelope, as
        // for stream ids.
        line.epoch = line.epoch.and_then(|epoch| epoch.checked_add(1));
        line.released = false;
        if let Some(newest) = newest {
          self.overtake(newest, &mut deferred);
        }
        self.opening(key, hash, scope, ends, placed, open)
      }
      Ordering::Less => {
        // One that was released is not seen again: no second release would take it out.
        if !self.released.has(scope) {
          line.see(scope);
        }
        Lookup::Refused(Unanswered::Displaced(Displacement::Superseded))
      }
      Ordering::Equal if line.released => released(),
      Ordering::Equal => match newest {
        None => self.opening(key, hash, scope, ends, placed, open),
        Some(id) => match self.entries.get_mut(&id).map(|record| &mut record.kind) {
          Some(Kind::Stream { queue, seal }) if seal.is_none() => {
            // The reserve is counted before its queue is handed out.
            queue.admit(LOCKED);
            if ends {
              publish_seal(seal, queue, Some(Seal::Last));
            }
            Lookup::Existing {
              id,
              queue: queue.clone(),
            }
          }
          Some(Kind::Tombstone { cause, .. }) => {
            let refused = Lookup::Refused(Unanswered::Displaced(cause.clone()));
            if ends {
              self.end_tombstone(id, &mut deferred);
            }
            refused
          }
          Some(Kind::Stream { .. } | Kind::Ended { .. }) | None => {
            self.opening(key, hash, scope, ends, placed, open)
          }
        },
      },
    };
    (lookup, deferred)
  }

  /// A reserve of the stream was dropped; `ending`: it would have ended the stream. Its driver has
  /// lowered the stream's count.
  ///
  /// Where it would have ended a stream that is sealed `Last`, that last item will not come. Where
  /// the item sent again would join this very stream, its seal is withdrawn: the stream is its
  /// key's newest, and no later scope has come to its key since it opened. Otherwise it is sealed
  /// `Closing`, and ends once nothing of it is pending. Then the stream is checked.
  ///
  /// Its work: the entry, through the map of entries in O(log n); and its line, found under the
  /// entry's hash in O(1) expected, only where the entry stands at an end of that line.
  pub(crate) fn dropped(&mut self, id: StreamId, ending: bool) -> Deferred<K, C, E> {
    let mut deferred = Deferred::default();
    if self.swept.is_some() {
      return deferred;
    }
    if ending
      && let Some(Record {
        hash,
        epoch,
        next,
        kind: Kind::Stream { queue, seal },
        ..
      }) = self.entries.get_mut(&id)
      && *seal == Some(Seal::Last)
    {
      // Only its key's newest stream reopens: an entry with a next is not that. The line is found
      // by its newest entry, under the entry's hash, and no key is compared: an id stands in one
      // line. Overtaken: a later scope came to the line since the stream opened, and its epoch is
      // no longer the line's. A spent epoch matches none, so every stream of its line is
      // overtaken. A line that is released holds no stream of its own epoch: the release ended it.
      let reopens = next.is_none()
        && self
          .lines
          .find(*hash, |line| line.last == Some(id))
          .is_some_and(|line| line.epoch.is_some_and(|now| *epoch == Some(now)));
      let then = if reopens { None } else { Some(Seal::Closing) };
      publish_seal(seal, queue, then);
    }
    self.check(id, None, &mut deferred);
    deferred
  }

  /// An item of the stream was settled; `last`: it was the stream's last. Its driver has lowered
  /// the stream's count. `by`: the member in whose turn it runs.
  ///
  /// After its last item the stream ends, whatever is still pending: that was sent after its end.
  /// After any other item it is checked.
  pub(crate) fn settled(
    &mut self,
    id: StreamId,
    last: bool,
    by: Option<Member>,
  ) -> Deferred<K, C, E> {
    let mut deferred = Deferred::default();
    if self.swept.is_some() {
      return deferred;
    }
    if last {
      self.conclude(
        id,
        Unanswered::Displaced(Displacement::Ended),
        by,
        &mut deferred,
      );
    } else {
      self.check(id, by, &mut deferred);
    }
    deferred
  }

  /// Gives up the newest stream of `key` under `scope`: it is interrupted as given up, in no
  /// member's turn. `hash`: the key's, made with `hasher`. Whether it found one.
  ///
  /// It reads the key's newest entry, where that entry's own scope is `scope`, or `scope` is none.
  /// A stream there is interrupted, sealed or not, also where it waits in its line: one that is not
  /// sealed leaves a tombstone, as `interrupt` says. Any other entry is left as it is, a tombstone
  /// too: its later items are refused already, until its stream's own end.
  ///
  /// Its work: the key's line, found under the key's hash in O(1) expected, names its newest
  /// entry, which is read and interrupted through the map of entries in O(log n).
  pub(crate) fn give_up(
    &mut self,
    key: &K,
    hash: u64,
    scope: Option<&C>,
  ) -> (bool, Deferred<K, C, E>) {
    if self.swept.is_some() {
      return (false, Deferred::default());
    }
    let newest = self
      .lines
      .find(hash, |line| line.key == *key)
      .and_then(|line| line.last);
    let stream = self.newest_under(newest, scope).filter(|id| {
      self
        .entries
        .get(id)
        .is_some_and(|record| matches!(record.kind, Kind::Stream { .. }))
    });
    match stream {
      Some(id) => (true, self.interrupt(id, Displacement::GivenUp, None)),
      None => (false, Deferred::default()),
    }
  }

  /// The stream is interrupted with `cause`: withdrawn, quarantined, given up, or its state was
  /// never made. `by`: the member in whose turn it runs.
  ///
  /// Its cells are closed, and its queue is collected with `cause`, and with who drops its state,
  /// as at the stream's end. A sealed stream then ends. One that is not stays as a tombstone, which
  /// refuses its later items for `cause` until its own end, and which waits for its state's drop
  /// where anybody drops it.
  pub(crate) fn interrupt(
    &mut self,
    id: StreamId,
    cause: Displacement,
    by: Option<Member>,
  ) -> Deferred<K, C, E> {
    let mut deferred = Deferred::default();
    if self.swept.is_some() {
      return deferred;
    }
    if let Some(Record {
      kind: Kind::Stream { seal, .. },
      ..
    }) = self.entries.get(&id)
    {
      let tombstone = seal.is_none().then(|| cause.clone());
      self.collect(
        id,
        Unanswered::Displaced(cause),
        Turn::of(by),
        tombstone,
        &mut deferred,
      );
    }
    deferred
  }

  /// Every scope the table knows, each once, in order: what a release asks its caller about. It
  /// visits every scope a line remembers, once, and clones a scope once for each scope it answers.
  /// What it gathers on the way grows with the scopes it answers, not with how many lines have seen
  /// each: each scope a line has seen is inserted, borrowed, into one set as the lines are visited.
  pub(crate) fn scopes(&self) -> Scopes<C> {
    let mut known: BTreeSet<&C> = BTreeSet::new();
    for line in &self.lines {
      for scope in &line.seen {
        known.insert(scope);
      }
    }
    Scopes(known.into_iter().cloned().collect())
  }

  /// Ends every stream under a scope that `covered` holds, and forgets each such scope. How many
  /// streams it ended.
  ///
  /// Over the entries, in the order of their ids: a covered stream ends as any stream ends, its
  /// items read as released, and it is counted, and one that waited in its line when the door
  /// began holds no state; a covered tombstone leaves as at its stream's own end, and is not
  /// counted; an ended entry is left as it is. A stream whose address named no scope belongs to the
  /// latest that its key had seen, and is covered with it; where its key had seen none, no release
  /// covers it. Then every line forgets each covered scope it had seen, and a line whose latest is
  /// covered refuses that scope from then on. A line that then holds no entry, and has seen no
  /// scope, leaves. Last, the table remembers each covered scope as released, up to its most, for
  /// the keys whose lines cannot tell. What is forgotten, and what leaves, is handed back.
  ///
  /// Each entry leaves its line as the walk reaches it, and a step reads of its line only the first
  /// entry, and whether the line holds any. So the actions come in the order of the ids, and an
  /// entry that leaves from the front promotes the one behind it in its own step. The walk visits
  /// every entry once: it reads each scope it meets against `covered` by halves, and does O(log n)
  /// for each entry it ends or takes out. Each line, and each scope a line remembers, is visited
  /// twice: by a first pass that makes every comparison and writes nothing, and by one pass that
  /// forgets its covered scopes, marks it released, and takes it out where it holds nothing.
  /// No line's entries are scanned or shifted. The covered scopes are taken out of a line's set
  /// where they stand, and handed back whole: the set frees its nodes as it shrinks, and a line
  /// that forgot none allocates nothing. Where lines leave, the table of lines is compacted, as
  /// `compact_lines` says.
  pub(crate) fn release(&mut self, covered: &Covered<C>) -> (usize, Deferred<K, C, E>) {
    let mut deferred = Deferred::default();
    if self.swept.is_some() {
      return (0, deferred);
    }
    // `covered` is a part of what `scopes` answered, in its order, so it is searched by halves.
    let covers = |scope: &C| covered.0.binary_search(scope).is_ok();
    // Every comparison is made once before the first write: one that panics changes nothing.
    for line in &self.lines {
      for scope in line.seen.iter().chain(&line.latest) {
        let _ = covers(scope);
      }
    }
    let places = self.released.places(covered);
    // Each covered stream and tombstone, and whether it was first in its line when the door began:
    // the walk's own removals bring the entries behind them to the front. An ended entry is left
    // out: no step changes it, and it is not looked up again.
    let hit: Vec<(StreamId, bool)> = self
      .entries
      .iter()
      .filter(|(_, record)| {
        matches!(record.kind, Kind::Stream { .. } | Kind::Tombstone { .. })
          && record.scope.as_ref().is_some_and(covers)
      })
      .map(|(&id, record)| (id, record.prev.is_none()))
      .collect();
    let mut ended = 0;
    for (id, first) in hit {
      match self.entries.get(&id).map(|record| &record.kind) {
        Some(Kind::Stream { .. }) => {
          let turn = if first {
            Turn::Outside
          } else {
            Turn::NeverOpen
          };
          self.collect(
            id,
            Unanswered::Displaced(Displacement::Released),
            turn,
            None,
            &mut deferred,
          );
          ended += 1;
        }
        Some(Kind::Tombstone { .. }) => self.end_tombstone(id, &mut deferred),
        Some(Kind::Ended { .. }) | None => {}
      }
    }
    let tracked = self.lines.len();
    // One pass over the lines: each forgets its covered scopes, learns whether its latest is
    // covered, and answers whether it now holds no entry and no scope. A line that leaves hands its
    // latest scope to the answer where it leaves, behind its covered scopes, and its key follows in
    // the loop: nothing is gathered apart and copied over at the end. The table is visited in its
    // bucket order, and the scopes come back in that order.
    let forgotten = &mut deferred.removed.scopes;
    for line in self.lines.extract_if(|line| {
      // Run to its end, the extraction moves each covered scope out, and drops none.
      forgotten.extend(line.seen.extract_if(.., covers));
      if line.latest.as_ref().is_some_and(covers) {
        line.released = true;
      }
      let leaves = line.first.is_none() && line.seen.is_empty();
      if leaves {
        forgotten.extend(line.latest.take());
      }
      leaves
    }) {
      // No key or scope of a caller is dropped in a door. The key is handed back, the covered
      // scopes and the latest are in the answer, and `seen` is empty, so what drops here is none.
      let Line {
        key, latest, seen, ..
      } = line;
      debug_assert!(latest.is_none() && seen.is_empty());
      deferred.removed.keys.push(key);
    }
    if self.lines.len() < tracked {
      self.compact_lines();
    }
    self
      .released
      .take_in(covered, places, &mut deferred.removed.scopes);
    (ended, deferred)
  }

  /// An assignment on pull: `member` takes the stream. Whether it did.
  ///
  /// It does where the entry is a stream, first in its line, with no member, and where `member`
  /// may be given work: its generation stands, at or above its place's floor, and its place is
  /// not spent. The stream has had a member from then on, and its cells are told.
  ///
  /// Its work: the member's place, in O(log w), and the entry, in O(log n). Whether the entry is
  /// first is read from its own record: its line is not read.
  pub(crate) fn assign(&mut self, id: StreamId, member: Member) -> bool {
    if self.swept.is_some() || self.worker(member.index()) != Some(member) {
      return false;
    }
    let Some(record) = self.entries.get_mut(&id) else {
      return false;
    };
    let Kind::Stream { queue, .. } = &record.kind else {
      return false;
    };
    if record.member.is_some() || record.prev.is_some() {
      return false;
    }
    record.had_member = true;
    publish_member(&mut record.member, queue, Some(member));
    // It has taken a stream: a placer's answer for it is taken again.
    if let Some(place) = self.roster.get_mut(&member.index()) {
      place.passed_over = false;
      place.open += 1;
    }
    true
  }

  /// A stream's state was dropped at its end, by `by`.
  ///
  /// An ended entry that waits for anyone, or for `by`, leaves its line. A tombstone that waits so
  /// waits no more, and the handle it kept is handed back. Anything else changes nothing.
  pub(crate) fn ended(&mut self, id: StreamId, by: Member) -> Deferred<K, C, E> {
    let mut deferred = Deferred::default();
    if self.swept.is_none()
      && self
        .entries
        .get(&id)
        .and_then(Record::awaits)
        .is_some_and(|awaits| awaits.is_for(by))
    {
      self.stop_waiting(id, &mut deferred);
    }
    deferred
  }

  /// A member left: it was lost, crashed, fenced or retired. `hold`: what it had of a stream in
  /// its hands, as its driver read it. `outcome`: what its reclaim settled with.
  ///
  /// Over the entries, in the order of their ids. The stream whose state was out in its hands is
  /// interrupted, and nobody drops that state; an entry of another kind that it held so waits for
  /// that drop no more. The stream of which it held an item, and no state, is interrupted as any
  /// stream is, but nobody drops a state that would have been its own. Of the member's other
  /// streams, one whose state rests in its entry is handed off: its member is cleared and told,
  /// and it is listed where it then reads ready. One whose state rests with the member is
  /// interrupted, and nobody drops its state. An entry that waits for this member to drop a state
  /// waits for that drop no more where the state went with the member: where the team's streams
  /// rest with their members. Where they rest in their entries, and its hands did not hold that
  /// state, the state still rests in its stream's cells: the entry stays, waits for whoever is
  /// free to drop it, and keeps no member; its cells are told, and its driver is told by one
  /// `ListEnded`, with no second `Close`. Nothing behind it is promoted until `ended` tells that
  /// drop. Each stream is judged as it stood when the door began: one that waited in its line was
  /// never open, and nobody drops a state of it, though the walk brings it to the front. Each entry
  /// leaves its line as the walk reaches it, and a step reads of its line only the first entry, and
  /// whether the line holds any. So the actions come in the order of the ids, and an entry that
  /// leaves from the front promotes the one behind it in its own step.
  ///
  /// Its work: the walk visits every entry once, and does O(log n) for each entry it changes or
  /// removes; the member's place costs O(log w). No line's entries are scanned or shifted.
  ///
  /// An interruption's cause is the outcome's displacement: the loss of a blamed item, or the
  /// displacement itself. Any other outcome is a stop's: a queue is closed with that outcome, and
  /// no tombstone is left. The generation stands no more, and its place's floor is past it. Where
  /// it does not stand, only that floor is raised. Past the last generation a place can number,
  /// the place is spent, and no generation is enlisted there again.
  pub(crate) fn left(
    &mut self,
    member: Member,
    hold: Option<Hold>,
    outcome: &Unanswered<Infallible>,
  ) -> (Reassignment, Deferred<K, C, E>) {
    let mut deferred = Deferred::default();
    if self.swept.is_some() {
      return (Reassignment::new(member, 0, 0), deferred);
    }
    let stood = self.stands(member);
    if self.has_place(member.index()) {
      let place = self.roster.entry(member.index()).or_default();
      if stood {
        place.standing = None;
        place.passed_over = false;
      }
      match member.generation().get().checked_add(1) {
        Some(next) => place.floor = place.floor.max(next),
        None => place.spent = true,
      }
    }
    if !stood {
      return (Reassignment::new(member, 0, 0), deferred);
    }
    let cause = match outcome {
      Unanswered::Blamed(loss) => Some(Displacement::Lost(loss.clone())),
      Unanswered::Displaced(displacement) => Some(displacement.clone()),
      Unanswered::Quarantined(_)
      | Unanswered::Faulted(_)
      | Unanswered::Forgotten
      | Unanswered::Withdrawn
      | Unanswered::Stranded(_)
      | Unanswered::Stopped(_)
      | Unanswered::Dropped => None,
    };
    let closing = match &cause {
      Some(cause) => Unanswered::Displaced(cause.clone()),
      None => outcome.clone(),
    };
    let held = hold.map(Hold::stream);
    // Each entry the departure reaches, and whether it was first in its line when the door began:
    // the walk's own removals bring the entries behind them to the front.
    let ids: Vec<(StreamId, bool)> = self
      .entries
      .iter()
      .filter(|&(&id, record)| held == Some(id) || record.member == Some(member))
      .map(|(&id, record)| (id, record.prev.is_none()))
      .collect();
    let (mut handed_off, mut displaced) = (0, 0);
    for (id, first) in ids {
      let Some(record) = self.entries.get(&id) else {
        continue;
      };
      match &record.kind {
        Kind::Stream { seal, .. } => {
          let tombstone = if seal.is_none() { cause.clone() } else { None };
          // The state is out in the member's hands, and gone with it; or it is not in its hands,
          // and rests with it, or in the stream's entry.
          let turn = if hold == Some(Hold::State(id)) {
            Turn::Departed
          } else if hold == Some(Hold::Item(id)) || self.mobility == MobilityKind::Pinned {
            if first {
              Turn::Outside
            } else {
              Turn::NeverOpen
            }
          } else {
            self.unassign(id, &mut deferred);
            handed_off += 1;
            continue;
          };
          self.collect(id, closing.clone(), turn, tombstone, &mut deferred);
          displaced += 1;
        }
        Kind::Ended { .. } | Kind::Tombstone { .. } => {
          if hold == Some(Hold::State(id)) {
            // The state was out in the member's hands, and went with it.
            self.stop_waiting(id, &mut deferred);
          } else if record.member == Some(member) {
            match self.mobility {
              // The state rests with the member, and went with it.
              MobilityKind::Pinned => self.stop_waiting(id, &mut deferred),
              // The state still rests in the stream's cells.
              MobilityKind::Movable => self.wait_for_anyone(id, &mut deferred),
            }
          }
        }
      }
    }
    (Reassignment::new(member, handed_off, displaced), deferred)
  }

  /// A member was passed over: it is woken, and not run. `hold`: what it has of a stream in its
  /// hands, as its driver read it.
  ///
  /// The member is marked as passed over until it next takes a stream. Where the team's streams
  /// rest in their entries, each stream that is the member's, but the one in its hands, is handed
  /// off, in the order of their ids: under its state cell's lock its member is cleared, where its
  /// state reads at rest, and its readiness is read only after that; where it reads ready, it is
  /// listed as unassigned. A stream whose state is out stays the member's. Nothing else is
  /// touched, and nothing leaves the table. Where the member does not stand, nothing changes.
  pub(crate) fn passed_over(
    &mut self,
    member: Member,
    hold: Option<Hold>,
  ) -> (Reassignment, Deferred<K, C, E>) {
    let mut deferred = Deferred::default();
    if self.swept.is_some() || !self.stands(member) {
      return (Reassignment::new(member, 0, 0), deferred);
    }
    if let Some(place) = self.roster.get_mut(&member.index()) {
      place.passed_over = true;
    }
    let mut handed_off = 0;
    if self.mobility == MobilityKind::Movable {
      let held = hold.map(Hold::stream);
      for (&id, record) in &mut self.entries {
        if record.member != Some(member) || held == Some(id) {
          continue;
        }
        let Kind::Stream { queue, .. } = &record.kind else {
          continue;
        };
        // The member first, and the readiness after: in the other order, an item committed
        // between the two would list the stream where no member looks for it.
        if queue.hand_off(LOCKED, member) {
          record.member = None;
          handed_off += 1;
          if queue.is_ready(LOCKED) {
            deferred.actions.push(Action::List(queue.clone()));
          }
        }
      }
      if let Some(place) = self.roster.get_mut(&member.index()) {
        place.open -= handed_off;
      }
    }
    (Reassignment::new(member, handed_off, 0), deferred)
  }

  /// The team is stopping gracefully: from now on a lookup is refused with `outcome`, whatever it
  /// names, and every other door works on, so that what is queued is still served. The first
  /// outcome stands: a later call keeps it. After the sweep it changes nothing.
  ///
  /// It answers each open stream's handle, as `queues` does: its driver closes their queues.
  #[must_use = "its driver closes these queues: a reserve may wait on one for room"]
  pub(crate) fn closing(&mut self, outcome: Unanswered<Infallible>) -> Vec<E> {
    if self.swept.is_none() {
      self.closing.get_or_insert(outcome);
    }
    self.queues()
  }

  /// Nothing of the stream `id` is left to do in a team that stops gracefully: its queue is closed,
  /// each item that it took was worked, and no other comes, whoever still holds room in it. Where a
  /// stream of its key waits behind it, it ends here, with the stop's outcome: that one runs next,
  /// and what it holds is served as every queued item is. The key's newest stream keeps nobody
  /// waiting, and stays for the sweep.
  ///
  /// `by`: the member that has its state in hand, whose `finish` is over, and who drops it. None:
  /// the stream has no state. Nothing changes before [`closing`](Self::closing), or after the sweep.
  pub(crate) fn finished(&mut self, id: StreamId, by: Option<Member>) -> Deferred<K, C, E> {
    let mut deferred = Deferred::default();
    if self.swept.is_some() {
      return deferred;
    }
    let Some(outcome) = self.closing.clone() else {
      return deferred;
    };
    let Some(Record {
      kind: Kind::Stream { queue, .. },
      next: Some(_),
      ..
    }) = self.entries.get(&id)
    else {
      return deferred;
    };
    if by.is_some() {
      self.conclude(id, outcome, by, &mut deferred);
    } else {
      queue.close(LOCKED);
      self.remove(id, Some(outcome), &mut deferred);
    }
    deferred
  }

  /// Each open stream's handle, in the order of the ids.
  pub(crate) fn queues(&self) -> Vec<E> {
    self
      .entries
      .values()
      .filter_map(|record| match &record.kind {
        Kind::Stream { queue, .. } => Some(queue.clone()),
        Kind::Ended { .. } | Kind::Tombstone { .. } => None,
      })
      .collect()
  }

  /// The team is swept, at a stop or at its death: every stream is interrupted with `outcome`, and
  /// nothing changes after.
  ///
  /// In the order of the ids: each stream's cells are closed, and its queue is collected with
  /// `outcome`; a state that rests is taken out, and dropped with what the sweep lets go. Each
  /// entry that waits for its state's drop is collected so too, with the handle it kept. Nothing is
  /// promoted. Every entry and every line leaves the table, and is handed back, and the table of
  /// lines gives its allocation back: a swept table holds nothing, and not the room of its floor.
  /// From then on a lookup is refused with `outcome`, and no door changes anything.
  pub(crate) fn swept(&mut self, outcome: Unanswered<Infallible>) -> Deferred<K, C, E> {
    let mut deferred = Deferred::default();
    if self.swept.is_some() {
      return deferred;
    }
    for record in mem::take(&mut self.entries).into_values() {
      deferred.removed.scopes.extend(record.scope);
      let cells = match record.kind {
        Kind::Stream { queue, .. } => {
          self.open -= 1;
          queue.close(LOCKED);
          Some(queue)
        }
        Kind::Ended { cells, .. } => Some(cells),
        Kind::Tombstone { awaits, .. } => {
          self.tombstones -= 1;
          awaits.map(|(_, cells)| cells)
        }
      };
      if let Some(queue) = cells {
        deferred.actions.push(Action::Close {
          queue,
          outcome: outcome.clone(),
          state: Dropper::Sweep,
        });
      }
    }
    for line in self.lines.drain() {
      deferred.removed.line(line);
    }
    self.lines.shrink_to(0, |line| line.hash);
    let released = mem::take(&mut self.released.held).into_iter();
    deferred
      .removed
      .scopes
      .extend(released.map(|(scope, _)| scope));
    for place in self.roster.values_mut() {
      place.open = 0;
    }
    self.swept = Some(outcome);
    deferred
  }

  /// Takes a new number of streams that may hold a queue at once, for the next opening: `None`
  /// sets no most. It closes nothing, and changes nothing once the table is swept.
  pub(crate) fn set_max_streams(&mut self, max_streams: Option<NonZeroUsize>) {
    if self.swept.is_none() {
      self.max_streams = max_streams;
    }
  }

  /// How many streams hold a queue.
  pub(crate) const fn open_streams(&self) -> usize {
    self.open
  }

  /// How many open streams have no member assigned yet. O(w).
  pub(crate) fn unassigned(&self) -> usize {
    let assigned: usize = self
      .roster
      .values()
      .filter(|place| place.standing.is_some())
      .map(|place| place.open)
      .sum();
    self.open.saturating_sub(assigned)
  }

  /// The places where a generation stands, in order.
  pub(crate) fn standing(&self) -> Vec<MemberIndex> {
    self
      .roster
      .iter()
      .filter(|(_, place)| place.standing.is_some())
      .map(|(&index, _)| index)
      .collect()
  }

  /// How many open streams are the member's that stands at `index`'s place, those that wait in
  /// their lines among them; `None` where nobody stands there. O(log w).
  pub(crate) fn open_streams_of(&self, index: MemberIndex) -> Option<usize> {
    self
      .roster
      .get(&index)
      .filter(|place| place.standing.is_some())
      .map(|place| place.open)
  }

  /// How many entries are tombstones.
  pub(crate) const fn tombstones(&self) -> usize {
    self.tombstones
  }

  /// How many keys the table holds a line for.
  pub(crate) fn tracked_keys(&self) -> usize {
    self.lines.len()
  }

  /// The member that the table keeps for the entry `id`, where it keeps one.
  pub(crate) fn member(&self, id: StreamId) -> Option<Member> {
    self.entries.get(&id).and_then(|record| record.member)
  }

  /// An opening: a new entry, last in `key`'s line; where the key has no line, on a new one,
  /// stored under `hash`, whose latest is `scope`, and which has seen it.
  ///
  /// It is refused where the count of ids is spent; where as many streams as `max_streams` hold a
  /// queue, and the opener is not called; and where the opener cannot make the stream's queue. A
  /// refused opening leaves a tombstone, which refuses the stream's later items for the same cause
  /// until the stream's own end. An item that ends its stream leaves none: that end came with it.
  fn opening<F: FnMut(Opening) -> Option<E>>(
    &mut self,
    key: &K,
    hash: u64,
    scope: Option<&C>,
    ends: bool,
    placed: Option<MemberIndex>,
    open: &mut F,
  ) -> Lookup<E> {
    let Some(count) = self.next else {
      return Lookup::Refused(Unanswered::Displaced(Displacement::Unopened));
    };
    let id = StreamId(count);
    let capped = self.max_streams.is_some_and(|most| self.open >= most.get());
    let cause = if capped {
      Displacement::Capped
    } else {
      self.next = count.checked_add(1);
      let waits = self
        .lines
        .find(hash, |line| line.key == *key)
        .is_some_and(|line| line.first.is_some());
      let member = placed.and_then(|index| self.worker(index));
      match open(Opening { id, waits, member }) {
        Some(queue) => {
          // The reserve is counted before its queue is handed out.
          let mut seal = None;
          queue.admit(LOCKED);
          if ends {
            publish_seal(&mut seal, &queue, Some(Seal::Last));
          }
          let lookup = Lookup::Opened {
            id,
            queue: queue.clone(),
          };
          let record = Record {
            hash,
            scope: None,
            member,
            had_member: member.is_some(),
            epoch: None,
            prev: None,
            next: None,
            kind: Kind::Stream { queue, seal },
          };
          self.enter(key, scope, id, record);
          self.open += 1;
          if let Some(place) = placed_at(&mut self.roster, member) {
            place.open += 1;
          }
          return lookup;
        }
        None => Displacement::Unopened,
      }
    };
    if ends {
      // No entry is left. A new line is still kept where it has seen a scope.
      if scope.is_some() {
        self.line_of(key, hash, scope);
      }
    } else {
      if capped {
        // A tombstone takes an id, as a stream does.
        self.next = count.checked_add(1);
      }
      let record = Record {
        hash,
        scope: None,
        member: None,
        had_member: false,
        epoch: None,
        prev: None,
        next: None,
        kind: Kind::Tombstone {
          cause: cause.clone(),
          awaits: None,
        },
      };
      self.enter(key, scope, id, record);
      self.tombstones += 1;
    }
    Lookup::Refused(Unanswered::Displaced(cause))
  }

  /// Puts the entry `id` last in `key`'s line, which is made where the key has none, with `scope` as
  /// its latest, and gives it the line's latest scope and its scope epoch: an address with no scope
  /// is of the latest that its key has seen, so whoever names that scope finds this entry. Its
  /// predecessor is the line's newest, whose next it becomes; where the line holds no entry, it is
  /// the line's first too. The line is found or made under the key's hash, in O(1) expected, and
  /// the predecessor is linked through the map of entries in O(log n).
  ///
  /// The links are written together, once the line is found or made: no clone, and no other code
  /// of a caller's, runs between two of them.
  fn enter(&mut self, key: &K, scope: Option<&C>, id: StreamId, mut record: Record<C, E>) {
    let line = self.line_of(key, record.hash, scope);
    record.scope = line.latest.clone();
    record.epoch = line.epoch;
    record.prev = line.last.replace(id);
    if record.prev.is_none() {
      line.first = Some(id);
    }
    if let Some(before) = record.prev
      && let Some(previous) = self.entries.get_mut(&before)
    {
      previous.next = Some(id);
    }
    self.entries.insert(id, record);
  }

  /// `key`'s line, found by its key; where the key has none, a new line, stored under `hash`,
  /// whose latest is `scope`, and which has seen it.
  fn line_of(&mut self, key: &K, hash: u64, scope: Option<&C>) -> &mut Line<K, C> {
    match self.lines.find_entry(hash, |line| line.key == *key) {
      Ok(found) => found.into_mut(),
      Err(absent) => absent
        .into_table()
        .insert_unique(hash, Line::new(hash, key.clone(), scope), |line| line.hash)
        .into_mut(),
    }
  }

  /// Whether the team has a place at `index`.
  fn has_place(&self, index: MemberIndex) -> bool {
    usize::try_from(index.get()).is_ok_and(|index| index < self.width.get())
  }

  /// The member at `index`'s place that may be given work: its generation stands there, at or
  /// above the place's floor, and the place is not spent. A generation that stands below the floor
  /// stays recorded, so that its own departure still finds what it holds; it takes no work.
  fn worker(&self, index: MemberIndex) -> Option<Member> {
    let place = self.roster.get(&index)?;
    let generation = place.standing?;
    (generation.get() >= place.floor && !place.spent).then(|| Member::new(index, generation))
  }

  /// Whether the generation that stands at `index`'s place was passed over since it last took a
  /// stream.
  fn is_passed_over(&self, index: MemberIndex) -> bool {
    self
      .roster
      .get(&index)
      .is_some_and(|place| place.passed_over)
  }

  /// Whether `member`'s generation stands at its place.
  fn stands(&self, member: Member) -> bool {
    stands_in(&self.roster, member)
  }

  /// The key's newest entry, `newest`, where its own scope is `scope`, or `scope` is none.
  fn newest_under(&self, newest: Option<StreamId>, scope: Option<&C>) -> Option<StreamId> {
    newest.filter(|id| {
      scope.is_none_or(|scope| {
        self
          .entries
          .get(id)
          .is_some_and(|record| record.scope.as_ref() == Some(scope))
      })
    })
  }

  /// A later scope has come to the line whose newest entry is `id`. A stream there is interrupted:
  /// what it holds reads superseded at once, the item in a member's hands runs to its turn's end,
  /// and the entry stays until its state is dropped. It leaves no tombstone: the line refuses an
  /// earlier scope by itself. A stream sealed `Last` completes, since its last item is on its way;
  /// one sealed `Closing` lost an item, and cannot end whole. A tombstone has come to its own end.
  ///
  /// The newest entry alone is judged: each entry before it is sealed, or ended.
  fn overtake(&mut self, id: StreamId, deferred: &mut Deferred<K, C, E>) {
    match self.entries.get(&id).map(|record| &record.kind) {
      Some(Kind::Tombstone { .. }) => self.end_tombstone(id, deferred),
      Some(Kind::Stream {
        seal: None | Some(Seal::Closing),
        ..
      }) => self.conclude(
        id,
        Unanswered::Displaced(Displacement::Superseded),
        None,
        deferred,
      ),
      Some(
        Kind::Stream {
          seal: Some(Seal::Last),
          ..
        }
        | Kind::Ended { .. },
      )
      | None => {}
    }
  }

  /// The check, wherever a stream is sealed `Closing`, or its count may have fallen to nothing. A
  /// stream sealed `Closing` whose cells read drained ends. A stream with no seal whose cells read
  /// drained, and never started, is closed, and leaves, with nobody to drop its state. `by`: the
  /// member in whose turn it runs.
  ///
  /// The count is read before whether the stream started: an item committed, and one settled, take
  /// no lock, and both could fall between the two readings in the other order. Once the count reads
  /// drained, no reserve is out, and a new one needs the table's lock, so the second reading holds.
  fn check(&mut self, id: StreamId, by: Option<Member>, deferred: &mut Deferred<K, C, E>) {
    let Some(Record {
      kind: Kind::Stream { queue, seal },
      ..
    }) = self.entries.get(&id)
    else {
      return;
    };
    if *seal == Some(Seal::Closing) && queue.is_drained(LOCKED) {
      self.conclude(id, Unanswered::Displaced(Displacement::Ended), by, deferred);
    } else if seal.is_none() && queue.is_drained(LOCKED) && !queue.has_started(LOCKED) {
      queue.close(LOCKED);
      self.remove(
        id,
        Some(Unanswered::Displaced(Displacement::Ended)),
        deferred,
      );
    }
  }

  /// The stream `id` ends: its cells are closed, and its queue is collected with `outcome`, and
  /// with who drops its state. Where nobody does, it leaves its line at once; otherwise it stays,
  /// as an ended entry that waits for that one. `by`: the member in whose turn it runs.
  fn conclude(
    &mut self,
    id: StreamId,
    outcome: Unanswered<Infallible>,
    by: Option<Member>,
    deferred: &mut Deferred<K, C, E>,
  ) {
    self.collect(id, outcome, Turn::of(by), None, deferred);
  }

  /// The stream `id`'s cells are closed, and its queue is collected into one `Close` with
  /// `outcome`, and with who drops its state. Nobody does where the stream can hold no state: no
  /// member has had it, its cells read drained and never started, or it waits in its line, or
  /// waited there when the door began, and so was never open. Nobody does where the member that
  /// holds the state has left: the member whose hands it was out in, the member in whose turn it
  /// is lent, or the member it rests with. Otherwise the member of `turn` does, where it is the
  /// stream's member; then its member, where the team's streams rest with their members; and then
  /// whoever is free first, and the stream's member is cleared.
  ///
  /// Where `tombstone` names no cause, the stream has ended: where nobody drops its state it leaves
  /// its line at once, and otherwise it stays as an ended entry that waits for that one. Where
  /// `tombstone` names a cause, it stays as a tombstone of that cause, which waits for its dropper,
  /// or for nothing. An entry that waits keeps a handle on the stream's cells; and a member only
  /// where it waits for that member.
  fn collect(
    &mut self,
    id: StreamId,
    outcome: Unanswered<Infallible>,
    turn: Turn,
    tombstone: Option<Displacement>,
    deferred: &mut Deferred<K, C, E>,
  ) {
    let Some(record) = self.entries.get_mut(&id) else {
      return;
    };
    // The kind is taken out for the step, and written again before it ends. What stands in for
    // it meanwhile holds no handle. An entry that is no stream is put back as it was.
    let placeholder = Kind::Tombstone {
      cause: Displacement::Ended,
      awaits: None,
    };
    let (queue, seal) = match mem::replace(&mut record.kind, placeholder) {
      Kind::Stream { queue, seal } => (queue, seal),
      other @ (Kind::Ended { .. } | Kind::Tombstone { .. }) => {
        record.kind = other;
        return;
      }
    };
    queue.close(LOCKED);
    // Whether the stream never started is known only once its count reads drained: an item
    // committed, and one settled, take no lock. Where a reserve is still out, the other rules
    // decide. Whether the holder left comes last, and only there is the roster searched: a stream
    // that the earlier tests settle pays for no search.
    let state = if !record.had_member
      || (queue.is_drained(LOCKED) && !queue.has_started(LOCKED))
      || turn == Turn::NeverOpen
      || record.prev.is_some()
      || turn == Turn::Departed
      || record.member.is_some_and(|member| {
        (turn == Turn::Of(member) || self.mobility == MobilityKind::Pinned)
          && !stands_in(&self.roster, member)
      }) {
      Dropper::Nobody
    } else if let Some(member) = record.member.filter(|&member| turn == Turn::Of(member)) {
      Dropper::Member(member)
    } else {
      match self.mobility {
        MobilityKind::Pinned => record.member.map_or(Dropper::Nobody, Dropper::Member),
        MobilityKind::Movable => Dropper::Anyone,
      }
    };
    let awaits = match state {
      Dropper::Nobody | Dropper::Sweep => None,
      Dropper::Member(member) => Some(Awaits::Member(member)),
      Dropper::Anyone => Some(Awaits::Anyone),
    };
    let kind = match (tombstone, awaits) {
      (None, None) => {
        // It leaves at once, and its queue is collected as it leaves.
        record.kind = Kind::Stream { queue, seal };
        self.remove(id, Some(outcome), deferred);
        return;
      }
      (None, Some(awaits)) => Kind::Ended {
        cells: queue.clone(),
        awaits,
      },
      (Some(cause), awaits) => {
        self.tombstones += 1;
        Kind::Tombstone {
          cause,
          awaits: awaits.map(|awaits| (awaits, queue.clone())),
        }
      }
    };
    let had = record.member;
    let keeps = match awaits {
      Some(Awaits::Member(member)) => Some(member),
      Some(Awaits::Anyone) | None => None,
    };
    if record.member != keeps {
      publish_member(&mut record.member, &queue, keeps);
    }
    record.kind = kind;
    self.open -= 1;
    if let Some(place) = placed_at(&mut self.roster, had) {
      place.open -= 1;
    }
    deferred.actions.push(Action::Close {
      queue,
      outcome,
      state,
    });
  }

  /// A tombstone's stream has come to its own end. Where the tombstone waits for nothing, it
  /// leaves its line. Where its state is still to be dropped, it is a tombstone no more, and stays
  /// as an ended entry that waits for the same.
  fn end_tombstone(&mut self, id: StreamId, deferred: &mut Deferred<K, C, E>) {
    let Some(record) = self.entries.get_mut(&id) else {
      return;
    };
    let Kind::Tombstone { awaits, .. } = &mut record.kind else {
      return;
    };
    match awaits.take() {
      Some((awaits, cells)) => {
        record.kind = Kind::Ended { cells, awaits };
        self.tombstones -= 1;
      }
      None => self.remove(id, None, deferred),
    }
  }

  /// The drop that the entry `id` waits for is made, or will never be: an ended entry leaves its
  /// line, and a tombstone waits for nothing from then on, keeps no member, and hands back the
  /// handle it kept.
  fn stop_waiting(&mut self, id: StreamId, deferred: &mut Deferred<K, C, E>) {
    let Some(record) = self.entries.get_mut(&id) else {
      return;
    };
    match &mut record.kind {
      Kind::Ended { .. } => self.remove(id, None, deferred),
      Kind::Tombstone { awaits, .. } => {
        if let Some((_, cells)) = awaits.take() {
          if record.member.is_some() {
            publish_member(&mut record.member, &cells, None);
          }
          deferred.removed.queues.push(cells);
        }
      }
      Kind::Stream { .. } => {}
    }
  }

  /// The member that the entry `id` waits for has left, and the state it was to drop still rests in
  /// its stream's cells: the entry waits for whoever is free to drop it, keeps no member, and its
  /// cells are told. Its driver is told by one `ListEnded`, which carries the cells, so that
  /// whoever is free drops that state.
  fn wait_for_anyone(&mut self, id: StreamId, deferred: &mut Deferred<K, C, E>) {
    let Some(record) = self.entries.get_mut(&id) else {
      return;
    };
    let cells = match &mut record.kind {
      Kind::Ended { cells, awaits }
      | Kind::Tombstone {
        awaits: Some((awaits, cells)),
        ..
      } => {
        *awaits = Awaits::Anyone;
        cells
      }
      Kind::Tombstone { awaits: None, .. } | Kind::Stream { .. } => return,
    };
    publish_member(&mut record.member, cells, None);
    deferred.actions.push(Action::ListEnded(cells.clone()));
  }

  /// The stream `id`'s member has left, and its state rests in its entry: its member is cleared,
  /// and its cells are told; where it then reads ready, it is listed as unassigned.
  fn unassign(&mut self, id: StreamId, deferred: &mut Deferred<K, C, E>) {
    if let Some(Record {
      member,
      kind: Kind::Stream { queue, .. },
      ..
    }) = self.entries.get_mut(&id)
    {
      // The member is published before the readiness is read.
      publish_member(member, queue, None);
      if queue.is_ready(LOCKED) {
        deferred.actions.push(Action::List(queue.clone()));
      }
    }
  }

  /// The one way out of a line: the entry `id` leaves the table, and is handed back. A stream that
  /// leaves so is collected into one `Close` with `outcome`, whose state nobody drops. Where it was
  /// its line's first, the entry behind it is first now, and is promoted where it is a stream.
  /// Where the line then holds no entry, and has seen no scope that a release has not covered, the
  /// line leaves too, and is handed back. No entry leaves a line by another step.
  ///
  /// The entry leaves from wherever it stands: its two neighbours are linked to each other, each
  /// through the map of entries in O(log n), and an entry in the middle touches nothing else. Only
  /// an entry at an end of its line reads the line, which is found under the entry's hash by that
  /// end, in O(1) expected, with no key compared. The links are written together, and the
  /// promotion's clone comes after them: no code of a caller's runs between two of them.
  fn remove(
    &mut self,
    id: StreamId,
    outcome: Option<Unanswered<Infallible>>,
    deferred: &mut Deferred<K, C, E>,
  ) {
    let Some(record) = self.entries.remove(&id) else {
      return;
    };
    deferred.removed.scopes.extend(record.scope);
    match record.kind {
      Kind::Stream { queue, .. } => {
        self.open -= 1;
        if let Some(place) = placed_at(&mut self.roster, record.member) {
          place.open -= 1;
        }
        match outcome {
          Some(outcome) => deferred.actions.push(Action::Close {
            queue,
            outcome,
            state: Dropper::Nobody,
          }),
          None => deferred.removed.queues.push(queue),
        }
      }
      Kind::Ended { cells, .. } => deferred.removed.queues.push(cells),
      Kind::Tombstone { awaits, .. } => {
        self.tombstones -= 1;
        deferred
          .removed
          .queues
          .extend(awaits.map(|(_, cells)| cells));
      }
    }
    // Its neighbours are linked past it.
    if let Some(before) = record.prev
      && let Some(previous) = self.entries.get_mut(&before)
    {
      previous.next = record.next;
    }
    if let Some(after) = record.next
      && let Some(following) = self.entries.get_mut(&after)
    {
      following.prev = record.prev;
    }
    // An entry in the middle of its line changes nothing of the line itself.
    if record.prev.is_some() && record.next.is_some() {
      return;
    }
    let Ok(mut found) = self.lines.find_entry(record.hash, |line| {
      line.first == Some(id) || line.last == Some(id)
    }) else {
      return;
    };
    let line = found.get_mut();
    if record.prev.is_none() {
      line.first = record.next;
    }
    if record.next.is_none() {
      line.last = record.prev;
    }
    // It was first: the entry behind it is first now, and runs where it is a stream.
    if record.prev.is_none()
      && let Some(after) = record.next
      && let Some(Record {
        kind: Kind::Stream { queue, .. },
        ..
      }) = self.entries.get(&after)
    {
      deferred.actions.push(Action::Promote(queue.clone()));
    }
    if line.first.is_none() && line.seen.is_empty() {
      let (line, _) = found.remove();
      deferred.removed.line(line);
      self.compact_lines();
    }
  }

  /// Compacts the table of lines by its buckets: it shrinks to the size class that holds the larger
  /// of `LINES_FLOOR` and `SLACK` times the lines it holds, and keeps its buckets where it has no
  /// more than that class has. It is called wherever lines left, with no condition of its own: the
  /// table's own comparison of bucket counts decides, and it costs nothing where nothing is
  /// resized. The count of buckets is not the capacity the table reports, which is its lines plus
  /// the growth it has left, and an erase that leaves a tombstone lowers that growth without
  /// freeing a bucket; so the table is never judged by its capacity. Once its lines have fallen to
  /// about a quarter of what its buckets hold, the table shrinks, and it grows again only when it
  /// is full, so it does not shrink and grow in turn. Each line moves under the hash it is stored
  /// with: no key is hashed.
  ///
  /// It relies on what `hashbrown`'s `HashTable::shrink_to` does, which its own doc words as a
  /// panic where the table's capacity is below the minimum asked: the implementation resizes only
  /// where the size class for the target has fewer buckets than the table, and does nothing
  /// otherwise. So a small table, whose capacity is below the target, is left as it is. The
  /// table's laws exercise exactly that case at every door that takes a line out, so a `hashbrown`
  /// that panicked there would turn them red.
  fn compact_lines(&mut self) {
    self
      .lines
      .shrink_to(LINES_FLOOR.max(SLACK * self.lines.len()), |line| line.hash);
  }
}

impl<K, C, E> Drop for Streams<K, C, E> {
  /// Never unwinds: each key and each scope the table still holds is let go under a catch of its
  /// own, with nobody to tell, so that none is dropped inside the unwind of another value's drop.
  /// Each handle is let go by its own drop, which does not unwind. It closes no queue: that is the
  /// sweep's, after which the table holds nothing.
  fn drop(&mut self) {
    for record in mem::take(&mut self.entries).into_values() {
      if let Some(scope) = record.scope {
        discard(scope);
      }
    }
    for line in self.lines.drain() {
      discard(line.key);
      if let Some(latest) = line.latest {
        discard(latest);
      }
      line.seen.into_iter().for_each(discard);
    }
    for (scope, _) in mem::take(&mut self.released.held) {
      discard(scope);
    }
  }
}

/// How an address's scope stands to its line's latest: an address with no scope is the same as
/// whatever is there; a scope is later than no scope; two scopes compare by their order.
fn scope_order<C: Ord>(scope: Option<&C>, latest: Option<&C>) -> Ordering {
  match (scope, latest) {
    (None, _) => Ordering::Equal,
    (Some(_), None) => Ordering::Greater,
    (Some(scope), Some(latest)) => scope.cmp(latest),
  }
}

/// Whether `member`'s generation stands at its place in `roster`.
fn stands_in(roster: &BTreeMap<MemberIndex, Enlistment>, member: Member) -> bool {
  roster
    .get(&member.index())
    .is_some_and(|place| place.standing == Some(member.generation()))
}

/// The place in `roster` where `member`'s generation stands: `None` where there is no member, or
/// where it does not stand.
fn placed_at(
  roster: &mut BTreeMap<MemberIndex, Enlistment>,
  member: Option<Member>,
) -> Option<&mut Enlistment> {
  let member = member?;
  roster
    .get_mut(&member.index())
    .filter(|place| place.standing == Some(member.generation()))
}

/// Writes `seal` into a stream's record, and publishes it to the stream's cells. No seal is
/// written anywhere else, so the two never part.
fn publish_seal<E: Cells>(slot: &mut Option<Seal>, cells: &E, seal: Option<Seal>) {
  *slot = seal;
  cells.seal(LOCKED, seal);
}

/// Writes `member` into an entry's record, and publishes it to the entry's cells. No member is
/// written anywhere else once the entry is made, so the two never part.
fn publish_member<E: Cells>(slot: &mut Option<Member>, cells: &E, member: Option<Member>) {
  *slot = member;
  cells.set_member(LOCKED, member);
}

#[cfg(test)]
impl<K: Hash + Eq + Clone, C: Ord + Clone, E: Cells + Clone> Streams<K, C, E> {
  /// Asserts what holds of the table after every door:
  /// - each line is a list: the walk from its first, by each record's next, meets records that are
  ///   entries of the line's hash; each record's prev is the record before it, so the first has
  ///   none; the walk stops only at a record with no next, and that record is the line's last; and
  ///   `first` and `last` are none together. The walk fails once it has taken more steps than the
  ///   table has entries, so that a ring fails, and does not hang;
  /// - the lines' walks together meet every entry once; and a line rests under its key's hash;
  /// - the counts are the streams that hold a queue, and the tombstones;
  /// - where a generation stands, its place's count is its member's open streams;
  /// - in a line, every entry before the newest is a sealed stream or an ended entry, and only the
  ///   first waits for a state's drop;
  /// - a stream's member, and a member that an entry waits for, stands; and an entry that is no
  ///   stream keeps a member only where it waits for that member;
  /// - a line with no entry has seen a scope that no release has covered;
  /// - an entry's scope, where it has one, is not later than its line's latest, and an entry of the
  ///   line's own epoch is of that latest scope;
  /// - a line that is released holds no stream, and no tombstone, of its own epoch;
  /// - the released scopes that the table remembers are at most its most, stand in their order, each
  ///   once, and have the ages from 0 up, each once; a line whose latest is one of them is
  ///   released; and no line has seen one of them;
  /// - a line's ids rise along its walk, in the order they were counted;
  /// - the table of lines allocates at most what a table sized for the larger of `LINES_FLOOR` and
  ///   `SLACK` times its lines does: lines leave only where `compact_lines` follows, and the table
  ///   grows past what it holds only to the size class above the one it has, which is below what
  ///   `SLACK` times its lines asks for.
  pub(crate) fn audit(&self) {
    assert!(
      self.lines_allocation() <= self.lines_allowance(),
      "a table of {} lines allocates {} bytes, and its bound is {}",
      self.lines.len(),
      self.lines_allocation(),
      self.lines_allowance()
    );
    let released = &self.released.held;
    assert!(
      released.len() <= self.released.most,
      "the table remembers more released scopes than its most"
    );
    assert!(
      released.is_sorted_by(|(scope, _), (next, _)| scope < next),
      "the released scopes stand in their order, each once"
    );
    let ages: BTreeSet<usize> = released.iter().map(|&(_, age)| age).collect();
    assert!(
      ages.into_iter().eq(0..released.len()),
      "each released scope has an age of its own, from 0 up"
    );
    let mut held = BTreeMap::<StreamId, usize>::new();
    for line in &self.lines {
      assert_eq!(
        line.hash,
        self.hasher.hash_one(&line.key),
        "a line rests under its key's hash"
      );
      assert!(
        line.released || !self.released.has(line.latest.as_ref()),
        "a line takes items of a scope that the table remembers as released"
      );
      assert!(
        !line.seen.iter().any(|scope| self.released.has(Some(scope))),
        "a line has seen a scope that the table remembers as released"
      );
      assert_eq!(
        line.first.is_none(),
        line.last.is_none(),
        "a line's first and last are none together"
      );
      assert!(
        line.first.is_some() || !line.seen.is_empty(),
        "a line with no entry remembers no scope"
      );
      // The walk from the line's first, by each record's next.
      let mut before: Option<StreamId> = None;
      let mut at = line.first;
      let mut steps = 0;
      while let Some(id) = at {
        steps += 1;
        assert!(
          steps <= self.entries.len(),
          "a line's walk takes more steps than the table has entries"
        );
        *held.entry(id).or_default() += 1;
        let Some(record) = self.entries.get(&id) else {
          panic!("{id:?} is in a line, and is no entry");
        };
        assert_eq!(record.hash, line.hash, "{id:?} is in another key's line");
        assert_eq!(
          record.prev, before,
          "{id:?}'s prev is not the record before it"
        );
        assert!(
          before.is_none_or(|earlier| earlier < id),
          "a line's ids stand in the order they were counted"
        );
        if record.next.is_some() {
          assert!(
            matches!(
              record.kind,
              Kind::Stream { seal: Some(_), .. } | Kind::Ended { .. }
            ),
            "{id:?} stands before its line's newest, and is no sealed stream or ended entry"
          );
        }
        if before.is_some() {
          assert!(
            record.awaits().is_none(),
            "{id:?} waits for its state's drop behind another entry"
          );
        }
        if let Some(scope) = &record.scope {
          assert!(
            line.latest.as_ref().is_some_and(|latest| scope <= latest),
            "{id:?}'s scope is later than its line's latest"
          );
        }
        if record.epoch.is_some() && record.epoch == line.epoch {
          assert!(
            record.scope == line.latest,
            "{id:?} came under its line's latest scope, and bears another"
          );
          assert!(
            !line.released || matches!(record.kind, Kind::Ended { .. }),
            "{id:?} outlived the release of its scope"
          );
        }
        before = Some(id);
        at = record.next;
      }
      assert_eq!(
        before, line.last,
        "a line's walk stops at a record with no next, which is not its last"
      );
    }
    assert!(
      held.len() == self.entries.len() && self.entries.keys().all(|id| held.get(id) == Some(&1)),
      "an entry is in no line, or in more than one place: {held:?}"
    );
    let streams = self
      .entries
      .values()
      .filter(|record| matches!(record.kind, Kind::Stream { .. }))
      .count();
    let tombstones = self
      .entries
      .values()
      .filter(|record| matches!(record.kind, Kind::Tombstone { .. }))
      .count();
    assert_eq!(
      self.open, streams,
      "the count of the streams that hold a queue"
    );
    assert_eq!(self.tombstones, tombstones, "the count of the tombstones");
    for (&index, place) in &self.roster {
      if let Some(generation) = place.standing {
        let member = Member::new(index, generation);
        let own = self
          .entries
          .values()
          .filter(|record| matches!(record.kind, Kind::Stream { .. }))
          .filter(|record| record.member == Some(member))
          .count();
        assert_eq!(place.open, own, "the count of {member:?}'s open streams");
      }
    }
    for (id, record) in &self.entries {
      let waits_for = match record.awaits() {
        Some(Awaits::Member(member)) => Some(member),
        Some(Awaits::Anyone) | None => None,
      };
      if !matches!(record.kind, Kind::Stream { .. }) {
        assert_eq!(
          record.member, waits_for,
          "{id:?} keeps a member that it does not wait for"
        );
      }
      for member in record.member.into_iter().chain(waits_for) {
        assert!(
          self.stands(member),
          "{id:?} names {member:?}, which does not stand"
        );
      }
    }
  }

  /// What the table of lines allocates, in bytes: what hashbrown reports of its buckets.
  fn lines_allocation(&self) -> usize {
    self.lines.allocation_size()
  }

  /// What a table of lines may allocate, in bytes: what hashbrown allocates for a table sized for
  /// the larger of `LINES_FLOOR` and `SLACK` times the lines held.
  fn lines_allowance(&self) -> usize {
    HashTable::<Line<K, C>>::with_capacity(LINES_FLOOR.max(SLACK * self.lines.len()))
      .allocation_size()
  }

  /// The id of each line's first entry, where that is a stream, in order.
  fn fronts(&self) -> Vec<StreamId> {
    let mut fronts: Vec<StreamId> = self
      .lines
      .iter()
      .filter_map(|line| line.first)
      .filter(|id| {
        matches!(
          self.entries.get(id),
          Some(Record {
            kind: Kind::Stream { .. },
            ..
          })
        )
      })
      .collect();
    fronts.sort_unstable();
    fronts
  }
}

#[cfg(test)]
impl<K, C, E> Streams<K, C, E> {
  /// Every handle currently kept in the table (open streams, ended entries, and tombstones waiting
  /// for a state drop).
  pub(crate) fn all_cells(&self) -> Vec<E>
  where
    E: Clone,
  {
    self
      .entries
      .values()
      .filter_map(|record| match &record.kind {
        Kind::Stream { queue, .. } => Some(queue.clone()),
        Kind::Ended { cells, .. } => Some(cells.clone()),
        Kind::Tombstone { awaits, .. } => awaits.as_ref().map(|(_, cells)| cells.clone()),
      })
      .collect()
  }

  /// The current `max_streams` cap, if any.
  pub(crate) const fn max_streams(&self) -> Option<NonZeroUsize> {
    self.max_streams
  }
}

#[cfg(test)]
mod tests;
