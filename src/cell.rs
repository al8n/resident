//! The cells a generation's member and its supervisor's driver share: one protocol, [`Slot`], and
//! the cells built on it.
//!
//! A cell holds one thing of the member's, which the member takes out for one poll, or one mark,
//! and puts back; the driver can pass it on, and close the cell, whatever the member is doing.
//!
//! A cell keeps the waker of the poll that left a wait in it, and each door that changes what a
//! waiting member looks at wakes that waker itself: a pass, a fill and a close. The wake comes
//! after the door's change, outside the cell's lock, under a catch; then the waker is let go, under
//! a catch. No driver wakes a member for a cell's change.

use core::{
  any::Any,
  future::poll_fn,
  mem,
  num::NonZeroUsize,
  panic::AssertUnwindSafe,
  pin::Pin,
  task::{Context, Poll, Waker},
};
use std::{
  panic::{catch_unwind, resume_unwind},
  sync::PoisonError,
};

use fairlane::{Lane, Policy, Quota, Received, Receiver, RecvManyError};

use crate::{
  CallbackKind, Fate,
  after::{Ending, Goes, One, Position, Spent, Streamed},
  catch::{Caught, discard, dispose, let_go, wake_caught},
  held::Held,
  sync::{Arc, AtomicU64, Mutex, Ordering, lock},
};

/// Wakes `waker`, with which a wait was parked in a cell, and then lets it go, each under a catch:
/// what either panicked with goes into `caught`, as a `Waker`.
pub(crate) fn wake_parked(waker: Waker, caught: &mut Vec<Caught>) {
  // The closure wakes another party's waker alone, and touches nothing of the crate's.
  if let Err(payload) = catch_unwind(AssertUnwindSafe(|| waker.wake_by_ref())) {
    caught.push(Caught::new(CallbackKind::Waker, payload));
  }
  let_go(waker, CallbackKind::Waker, caught);
}

/// Wakes `first` and `second`, with no lock of the crate's held: one wake for each waiter, and
/// every wake before either waker is let go, since a waker's drop is another party's code, which
/// may wait for what a wake leads to. A `second` that `will_wake` reads as `first` is let go
/// unwoken, as a waker of the same waiter. What a wake, or a waker's drop, panicked with goes into
/// `caught`, as a `Waker`.
fn wake_each(first: Option<Waker>, second: Option<Waker>, caught: &mut Vec<Caught>) {
  let same = matches!((&first, &second), (Some(first), Some(second)) if second.will_wake(first));
  let woken = [first.as_ref(), second.as_ref().filter(|_| !same)];
  for waker in woken.into_iter().flatten() {
    wake_caught(waker, caught);
  }
  for waker in [first, second].into_iter().flatten() {
    let_go(waker, CallbackKind::Waker, caught);
  }
}

/// A clone of `waker`, which another party made: the one door through which the crate clones a
/// waker it keeps for a wait that is not its own, so that a law can make that clone panic.
pub(crate) fn clone_waker(waker: &Waker) -> Waker {
  #[cfg(all(test, not(loom)))]
  tests::a_clone_may_panic();
  waker.clone()
}

/// The waker to keep beside a wait that a poll with `waker` parks: `kept`, where `will_wake` reads
/// it as the same one, and else a clone of `waker`. The clone is made under a catch BEFORE the
/// waker it replaces is let go: where it panics, `kept` is handed back as it was, with what the
/// clone panicked with. Else the waker it replaces is let go, under a catch, and what its drop
/// panicked with goes into `caught`, as a `Waker`. It is called with no lock of a cell's held.
pub(crate) fn keep(
  kept: Option<Waker>,
  waker: &Waker,
  caught: &mut Vec<Caught>,
) -> Result<Waker, (Option<Waker>, Box<dyn Any + Send>)> {
  match kept {
    Some(kept) if kept.will_wake(waker) => Ok(kept),
    // The closure clones another party's waker alone, and touches nothing of the crate's.
    kept => match catch_unwind(AssertUnwindSafe(|| clone_waker(waker))) {
      Ok(fresh) => {
        if let Some(replaced) = kept {
          let_go(replaced, CallbackKind::Waker, caught);
        }
        Ok(fresh)
      }
      Err(payload) => Err((kept, payload)),
    },
  }
}

/// A cell's protocol: a lock of the crate's own around one of four states, empty, resting with a
/// thing, out, and closed.
///
/// - A thing that comes back to a closed cell is handed back, and whoever brought it lets it go: it
///   never comes to rest in a closed cell.
/// - A door that cannot do its work hands its thing back, and changes nothing.
/// - A closed cell stays closed.
/// - No thing is dropped under the lock: every door moves what it takes out of the lock, and hands
///   it to its caller.
/// - No code of a caller's runs under the lock: what `swap_where` and `peek` run there is the
///   crate's own few lines, each of which reads a flag.
/// - A slot that is let go unclosed lets the thing that rests in it go under a catch.
pub(crate) struct Slot<T> {
  state: Mutex<State<T>>,
}

/// A slot's four states.
enum State<T> {
  /// Never filled.
  Empty,
  /// Its thing rests here.
  Resting(T),
  /// Its thing was taken out, and has not come back.
  Out,
  /// Closed: nothing rests here again.
  Closed,
}

/// What a `take` answers.
pub(crate) enum Taken<T> {
  /// It rested here, and is out now.
  Held(T),
  /// Nothing rests here: the cell was never filled, or its thing is out; or, for a downstream
  /// cell, its member let its clone go.
  Nothing,
  /// The cell is closed.
  Closed,
}

impl<T> Slot<T> {
  /// An empty slot.
  pub(crate) fn new() -> Self {
    Self {
      state: Mutex::new(State::Empty),
    }
  }

  /// `thing` comes to rest in an empty slot. Any other hands it back.
  pub(crate) fn fill(&self, thing: T) -> Result<(), T> {
    let mut state = lock(&self.state);
    if matches!(*state, State::Empty) {
      *state = State::Resting(thing);
      Ok(())
    } else {
      Err(thing)
    }
  }

  /// Takes out what rests here: the slot reads out until it comes back.
  pub(crate) fn take(&self) -> Taken<T> {
    let mut state = lock(&self.state);
    match mem::replace(&mut *state, State::Out) {
      State::Resting(thing) => Taken::Held(thing),
      State::Out => Taken::Nothing,
      State::Empty => {
        *state = State::Empty;
        Taken::Nothing
      }
      State::Closed => {
        *state = State::Closed;
        Taken::Closed
      }
    }
  }

  /// `thing` comes back, and rests here again. A closed slot hands it back: whoever brought it
  /// lets it go. A slot whose thing is not out hands it back too: its caller's defect.
  pub(crate) fn put(&self, thing: T) -> Result<(), T> {
    let mut state = lock(&self.state);
    if matches!(*state, State::Out) {
      *state = State::Resting(thing);
      return Ok(());
    }
    let closed = matches!(*state, State::Closed);
    drop(state);
    debug_assert!(
      closed,
      "a thing comes back only to the slot it was taken out of"
    );
    Err(thing)
  }

  /// Closes the slot, with what rested here. A slot that is closed already answers `None`.
  pub(crate) fn close(&self) -> Option<T> {
    let state = mem::replace(&mut *lock(&self.state), State::Closed);
    match state {
      State::Resting(thing) => Some(thing),
      State::Empty | State::Out | State::Closed => None,
    }
  }

  /// Where a thing rests, and `when` holds of it: `fresh` rests in its place, and the thing is
  /// answered. Otherwise `fresh` is handed back.
  pub(crate) fn swap_where(&self, fresh: T, when: impl FnOnce(&T) -> bool) -> Result<T, T> {
    let mut state = lock(&self.state);
    let State::Resting(thing) = &mut *state else {
      return Err(fresh);
    };
    if when(thing) {
      Ok(mem::replace(thing, fresh))
    } else {
      Err(fresh)
    }
  }

  /// What rests here, read under the lock with `read`: `None` where nothing rests.
  #[cfg(test)]
  pub(crate) fn peek<R>(&self, read: impl FnOnce(&T) -> R) -> Option<R> {
    let state = lock(&self.state);
    match &*state {
      State::Resting(thing) => Some(read(thing)),
      State::Empty | State::Out | State::Closed => None,
    }
  }
}

impl<T> Default for Slot<T> {
  fn default() -> Self {
    Self::new()
  }
}

impl<T> Drop for Slot<T> {
  /// Never unwinds: a thing that still rests here is let go under a catch, with nobody to tell. It
  /// is a downstream's clone, which is a caller's value, or a receiver or a wait, whose drop runs
  /// another party's wakers. Nobody shares the slot by now, so its state is read with no lock.
  fn drop(&mut self) {
    let state = self.state.get_mut().unwrap_or_else(PoisonError::into_inner);
    if let State::Resting(thing) = mem::replace(state, State::Closed) {
      discard(thing);
    }
  }
}

/// Where a generation's clone of the downstream rests while no poll of a door, and no mark, has it
/// out; with the waker of a door's wait that is parked in that clone, which a sample reads.
///
/// The waker comes out with the clone, and goes back with it: a mark, and a flush, put the clone
/// back with the waker it came out with, since neither lets a wait go; and a door's poll puts it
/// back with the waker of that poll where its `poll_ready` answered `Pending`. A clone that is out,
/// a cell that is empty, and a cell that is closed read no wait parked.
///
/// A member that parks on a pending flush leaves the waker of that poll here, apart from any door's
/// wait, in the same hold as its put, and it stays while the clone is out for another act. A
/// flush's take reads whether it wakes the poll's waker already: where it does, it stays, and no
/// waker is cloned. A close wakes it, and so does a pass that changes the clone; a vacated cell
/// keeps it as the waker of the member that waits for a clone; and the flush's next poll that is
/// done takes it away. A sample reads no wait parked for it.
///
/// While the cell is empty, it keeps the waker of the member that waits for its clone: the member
/// looks through [`look`](Self::look), and the enlistment's [`fill`](Self::fill) wakes it.
///
/// A clone that is out names the item its act is for, by the item's first place: an emit's poll
/// until its send returns, a `begun`, a `requeued`, and a member's own `settled` whose mark waited
/// in its claim's place, name one; a flush, and a `settled` whose mark its member held, name none.
/// A close answers the place that an act in flight names, and the driver may leave that one item's
/// `settled` mark here, [`withhold`](Self::withhold): it leaves the cell as that act ends, for the
/// team's late marks. So the node below is told that item's `settled` after the act that was in
/// flight.
///
/// An act ends where its clone comes back, or is let go: where the cell was closed meanwhile, and
/// holds that act's mark, the mark joins the team's late marks inside that same door, under the
/// cell's lock. So no instant lies between the act's end and the mark's place among the late marks,
/// and the flusher's last drain finds the mark of every act that ended before it. The lock order is
/// fixed: the claims' lock, where one is held, then a downstream cell's lock, then the late marks'.
/// No door takes a cell's lock while it holds the late marks', nor the claims' while it holds a
/// cell's.
///
/// It keeps `Slot`'s rules: a clone that comes back to a closed cell is handed back, and whoever
/// brought it lets it go, once the lock is let go; a closed cell stays closed; no clone, no waker
/// and no mark is dropped, and no code of a caller's runs, under its lock.
pub(crate) struct DownstreamCell<D, Origin> {
  state: Mutex<Down<D, Origin>>,
}

enum Down<D, Origin> {
  /// No clone is here: with the waker of the member that waits for one, where one does; whether
  /// one was here, whose member let it go since its own code panicked; and when its member last
  /// owed the team's late marks a mark for want of a clone.
  Empty {
    /// The waker of the member that waits for a clone.
    waiting: Option<Waker>,
    /// Whether the cell was vacated: the driver's sample fills it again.
    vacated: bool,
    /// The late marks' count of drains at the last mark that this generation pushed there while
    /// the cell held no clone: the sample refills the cell only once a drain has passed it.
    owed_at: Option<u64>,
  },
  /// The clone rests here: with the waker of a door's wait that is parked in it, where one is; and
  /// the waker of a member that waits on a flush of it, where one does.
  Resting(D, Option<Waker>, Option<Waker>),
  /// The clone is out, for one act: with the first place of the item that act is for, where it
  /// names one; and the waker of a member that waited on a flush of it, which stays here while the
  /// clone is out.
  Out(Option<Position>, Option<Waker>),
  /// Closed: no clone rests here again. Where the clone was out for an act that names an item,
  /// that act is still in flight.
  Closed(InFlight<Origin>),
}

impl<D, Origin> Down<D, Origin> {
  /// The waker of each wait that is kept here.
  const fn wakers(&mut self) -> [Option<&mut Waker>; 2] {
    match self {
      Self::Empty { waiting, .. } => [waiting.as_mut(), None],
      Self::Resting(_, parked, waiter) => [parked.as_mut(), waiter.as_mut()],
      Self::Out(_, waiter) => [None, waiter.as_mut()],
      Self::Closed(_) => [None, None],
    }
  }
}

/// What a closed downstream cell holds of an act that was in flight at its close.
enum InFlight<Origin> {
  /// Nothing is out, or the clone is out for an act that names no item.
  Nothing,
  /// The clone is out for an act that names the item first received at this place.
  Act(Position),
  /// The same, with that item's `settled` mark, which the driver left here.
  Withheld(Owed<Origin>),
}

/// A mark that is owed to the node below: an item's `settled`, or a stream's `ended`. Whoever lets
/// one go untold lets what it holds of a caller's go under catches, by
/// [`let_go`](Self::let_go) or [`discard`](Self::discard).
///
/// A stream's `ended` waits among the team's late marks alone: never in a claim's place, and never
/// in a closed downstream cell.
pub(crate) enum Owed<Origin> {
  /// The item emits nothing more.
  Settled {
    /// What the item's outputs are filed under.
    origin: Origin,
    /// Where the item was first received.
    at: Position,
    /// What became of the item.
    fate: Fate,
    /// Whether the item came to a turn: such an item names its stream's fate.
    counts: bool,
    /// The item's stream, which hears that the mark was told; none for an item that has none.
    stream: Option<std::sync::Arc<dyn Streamed<Origin>>>,
  },
  /// The stream emits nothing more.
  Ended(Ending<Origin>),
}

impl<Origin> Owed<Origin> {
  /// Where the item that names the mark was first received.
  pub(crate) const fn at(&self) -> Position {
    match self {
      Self::Settled { at, .. } | Self::Ended(Ending { at, .. }) => *at,
    }
  }

  /// What is left of the mark once nobody tells it.
  pub(crate) fn goes(self) -> Left<Origin> {
    match self {
      Self::Settled { origin, stream, .. } => Left {
        origins: [Some(origin), None],
        stream,
      },
      Self::Ended(Ending { origin, .. }) => Left {
        origins: [Some(origin), None],
        stream: None,
      },
    }
  }

  /// Lets the mark go, untold: what a caller's drop panicked with goes into `caught`, as a `Drop`.
  pub(crate) fn let_go(self, caught: &mut Vec<Caught>) {
    self.goes().let_go(caught);
  }

  /// Lets the mark go, untold, with nobody to tell. It never unwinds.
  pub(crate) fn discard(self) {
    self.goes().discard();
  }
}

/// A mark that nobody tells: what it holds goes, each under a catch of its own.
impl<O: Send> Goes for Owed<O> {
  fn go(self: Box<Self>, caught: &mut Vec<Caught>) {
    let owed = *self;
    owed.let_go(caught);
  }
}

/// What a law, or a model, builds of a mark, and reads of it.
#[cfg(test)]
impl<Origin> Owed<Origin> {
  /// The `settled` mark of an item that has no stream.
  pub(crate) const fn settled(origin: Origin, at: Position, fate: Fate) -> Self {
    Self::Settled {
      origin,
      at,
      fate,
      counts: true,
      stream: None,
    }
  }

  /// What it is told under.
  pub(crate) const fn origin(&self) -> &Origin {
    match self {
      Self::Settled { origin, .. } | Self::Ended(Ending { origin, .. }) => origin,
    }
  }

  /// The fate it tells.
  pub(crate) const fn fate(&self) -> Fate {
    match self {
      Self::Settled { fate, .. } | Self::Ended(Ending { fate, .. }) => *fate,
    }
  }
}

/// What is left of a mark once it was told, or once nobody tells it: the origins that go, and the
/// handle on the item's stream. Its holder lets it go last, after every wake, reply and mark.
#[must_use = "it is let go under a catch"]
pub(crate) struct Left<Origin> {
  /// The item's origin, and, where the mark completed its stream's fate, the origin that named it.
  pub(crate) origins: [Option<Origin>; 2],
  /// The item's stream, where it has one.
  pub(crate) stream: Option<std::sync::Arc<dyn Streamed<Origin>>>,
}

impl<Origin> Left<Origin> {
  /// Lets each go, under a catch of its own: what a drop panicked with goes into `caught`, as a
  /// `Drop`.
  pub(crate) fn let_go(self, caught: &mut Vec<Caught>) {
    let Self { origins, stream } = self;
    for origin in origins.into_iter().flatten() {
      let_go(origin, CallbackKind::Drop, caught);
    }
    if let Some(stream) = stream {
      let_go(stream, CallbackKind::Drop, caught);
    }
  }

  /// Lets each go, under a catch of its own, with nobody to tell.
  pub(crate) fn discard(self) {
    let Self { origins, stream } = self;
    origins.into_iter().flatten().for_each(discard);
    if let Some(stream) = stream {
      discard(stream);
    }
  }
}

impl<Origin: 'static> Left<Origin> {
  /// Leaves each to a guard: the origins in `origins`, and the stream's handle in `rest`.
  pub(crate) fn leave_to(self, origins: &mut Vec<Origin>, rest: &mut Vec<Spent>) {
    let Self {
      origins: left,
      stream,
    } = self;
    origins.extend(left.into_iter().flatten());
    if let Some(stream) = stream {
      let mut spent = Spent::default();
      spent.push(One(stream));
      rest.push(spent);
    }
  }
}

/// What a closed downstream cell hands back to whoever brought its clone: the clone, the waker it
/// came back with, and what became of the mark that the driver left for the act that was in
/// flight. Whoever is handed it does what the mark calls for FIRST, and only then lets the clone
/// and the waker go: their drops are callers' code, which may wait for what the mark's raise leads
/// to.
pub(crate) struct Back<D, Origin> {
  /// The clone, which never rests in a closed cell.
  pub(crate) clone: D,
  /// The waker it came back with.
  pub(crate) parked: Option<Waker>,
  /// What became of the mark left for the act it was out for.
  pub(crate) mark: Moved<Origin>,
}

/// What a closed downstream cell hands back to the put of a flush's poll: what it hands back to a
/// put, and the waker of the member that would have waited on that flush.
pub(crate) type FlushedBack<D, Origin> = (Back<D, Origin>, Option<Waker>);

/// What became of the mark that a closed downstream cell held for the act in flight, once that act
/// ended.
pub(crate) enum Moved<Origin> {
  /// The cell held none.
  Nothing,
  /// It joined the team's late marks, under the cell's lock: whoever ended the act calls the
  /// flusher's waker after it, before it lets go of anything of a caller's.
  Late,
  /// The late marks were closed: the team has finished, and whoever ended the act lets the mark
  /// go, untold.
  Finished(Owed<Origin>),
}

/// Ends the act in flight of a cell whose lock its caller holds: where the cell is closed, and
/// holds the mark that the driver left for that act, the mark joins `late`, whose lock is taken
/// inside the cell's. The cell then reads closed, with nothing out.
fn end_act<D, Origin>(state: &mut Down<D, Origin>, late: &LateMarks<Origin>) -> Moved<Origin> {
  let Down::Closed(in_flight) = state else {
    return Moved::Nothing;
  };
  match mem::replace(in_flight, InFlight::Nothing) {
    InFlight::Withheld(owed) => match late.push(owed) {
      Ok(()) => Moved::Late,
      Err(owed) => Moved::Finished(owed),
    },
    InFlight::Nothing | InFlight::Act(_) => Moved::Nothing,
  }
}

/// What a close of a downstream cell answers: the clone that rested there, and the first place of
/// the item that an act in flight names, where one does.
pub(crate) struct Closing<D> {
  /// The clone that rested there: its caller's to let go.
  pub(crate) rested: Option<D>,
  /// The first place of the item that the act in flight names.
  pub(crate) in_flight: Option<Position>,
}

/// A downstream cell's word, as one sample reads it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Word {
  /// A door's wait is parked in the clone that rests there, or its member waits there for a flush.
  pub(crate) parked: bool,
  /// The cell was vacated, and is not filled again yet.
  pub(crate) vacated: bool,
  /// The cell is vacated, and may be refilled now: no mark its generation owed the late marks
  /// waits there undrained.
  pub(crate) refill: bool,
}

/// What a look into a downstream cell found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Looked {
  /// A clone is here: it rests, or is out with its member.
  Filled,
  /// No clone is here: none was put here yet, or the cell was vacated. The waker of the look is
  /// kept, and the fill wakes it.
  Empty,
  /// The cell is closed.
  Closed,
}

impl<D, Origin> DownstreamCell<D, Origin> {
  /// An empty cell.
  pub(crate) fn new() -> Self {
    Self {
      state: Mutex::new(Down::Empty {
        waiting: None,
        vacated: false,
        owed_at: None,
      }),
    }
  }

  /// The enlistment, or the refill of a vacated cell: `clone` rests here, with no wait parked in
  /// it, the word "vacated" is cleared, and the member that waits for it is woken, outside the
  /// lock. A cell that is not empty hands `clone` back. What the wake, or the waker's drop,
  /// panicked with goes into `caught`, as a `Waker`.
  pub(crate) fn fill(&self, clone: D, caught: &mut Vec<Caught>) -> Result<(), D> {
    let waiting = {
      let mut state = lock(&self.state);
      let Down::Empty { waiting, .. } = &mut *state else {
        return Err(clone);
      };
      let waiting = waiting.take();
      *state = Down::Resting(clone, None, None);
      waiting
    };
    if let Some(waiting) = waiting {
      wake_parked(waiting, caught);
    }
    Ok(())
  }

  /// Whether a clone is here: a member that waits for its enlistment, or for the refill of a
  /// vacated cell, looks through this door. Where it answers [`Looked::Empty`], it keeps `waker`,
  /// which the fill wakes: cloned with no lock held, under a catch, and only where `will_wake`
  /// reads another than the one kept. What it replaced is let go once the lock is let go, under a
  /// catch, and what its drop panicked with goes into `caught`, as a `Waker`.
  ///
  /// The waker is the door's, and so may be any party's: a clone of it that panics leaves the cell
  /// as it was, and what it panicked with is handed back, held, for the door to answer for.
  pub(crate) fn look(
    &self,
    waker: &Waker,
    caught: &mut Vec<Caught>,
  ) -> Result<Looked, Held<Box<dyn Any + Send>>> {
    {
      let state = lock(&self.state);
      match &*state {
        Down::Resting(..) | Down::Out(..) => return Ok(Looked::Filled),
        Down::Closed(_) => return Ok(Looked::Closed),
        Down::Empty {
          waiting: Some(kept),
          ..
        } if kept.will_wake(waker) => return Ok(Looked::Empty),
        Down::Empty { .. } => {}
      }
    }
    let fresh = catch_unwind(AssertUnwindSafe(|| clone_waker(waker))).map_err(Held::new)?;
    let (looked, replaced) = {
      let mut state = lock(&self.state);
      match &mut *state {
        Down::Empty { waiting, .. } => (Looked::Empty, waiting.replace(fresh)),
        Down::Resting(..) | Down::Out(..) => (Looked::Filled, Some(fresh)),
        Down::Closed(_) => (Looked::Closed, Some(fresh)),
      }
    };
    if let Some(replaced) = replaced {
      let_go(replaced, CallbackKind::Waker, caught);
    }
    Ok(looked)
  }

  /// The clone, out for one act: one poll of a door, or one mark. `place` is the first place of
  /// the item that act is for, where it names one: an emit's poll, a `begun`, a `requeued`, and a
  /// member's own `settled` whose mark waited in its claim's place, name one; a flush, and a
  /// `settled` whose mark its member held, name none. It answers the clone with the waker of the
  /// door's wait that is parked in it, where one is. The waker of a member that waits on a flush of
  /// it stays in the cell, where a close finds it.
  pub(crate) fn take(&self, place: Option<Position>) -> Taken<(D, Option<Waker>)> {
    let mut state = lock(&self.state);
    match mem::replace(&mut *state, Down::Out(place, None)) {
      Down::Resting(clone, parked, waiter) => {
        *state = Down::Out(place, waiter);
        Taken::Held((clone, parked))
      }
      Down::Out(out, waiter) => {
        *state = Down::Out(out, waiter);
        Taken::Nothing
      }
      Down::Empty {
        waiting,
        vacated,
        owed_at,
      } => {
        *state = Down::Empty {
          waiting,
          vacated,
          owed_at,
        };
        Taken::Nothing
      }
      Down::Closed(in_flight) => {
        *state = Down::Closed(in_flight);
        Taken::Closed
      }
    }
  }

  /// The clone, out for one poll of its flush, which names no item, as [`take`](Self::take) takes
  /// it out; and whether the waker of a member that waits on a flush of it, which stays in the
  /// cell, wakes `waker` already. That is read in the same hold, with `will_wake`, which compares
  /// the two wakers and calls neither: so a poll that waits again with the same waker clones
  /// nothing.
  pub(crate) fn take_flushing(&self, waker: &Waker) -> Taken<(D, Option<Waker>, bool)> {
    let mut state = lock(&self.state);
    match mem::replace(&mut *state, Down::Out(None, None)) {
      Down::Resting(clone, parked, waiter) => {
        let kept = waiter
          .as_ref()
          .is_some_and(|waiter| waiter.will_wake(waker));
        *state = Down::Out(None, waiter);
        Taken::Held((clone, parked, kept))
      }
      was => {
        let taken = if matches!(was, Down::Closed(_)) {
          Taken::Closed
        } else {
          Taken::Nothing
        };
        *state = was;
        taken
      }
    }
  }

  /// The clone comes back, with the waker of a door's wait that is pending in it, where one is; and
  /// the waker of a member that waits on a flush of it, which stayed in the cell, rests with it
  /// again.
  ///
  /// A closed cell hands both back: whoever brought them lets the clone and the waker go. The mark
  /// that the driver left there for the act the clone was out for, where it left one, joins `late`
  /// in this door, under the cell's lock, before the clone is handed back. The cell then reads
  /// closed, with nothing out. A cell whose clone is not out hands them back too: its caller's
  /// defect.
  pub(crate) fn put(
    &self,
    clone: D,
    parked: Option<Waker>,
    late: &LateMarks<Origin>,
  ) -> Result<(), Back<D, Origin>> {
    let mut state = lock(&self.state);
    if let Down::Out(_, waiter) = &mut *state {
      let waiter = waiter.take();
      *state = Down::Resting(clone, parked, waiter);
      return Ok(());
    }
    let mark = end_act(&mut state, late);
    let closed = matches!(*state, Down::Closed(_));
    drop(state);
    debug_assert!(
      closed,
      "a clone comes back only to the cell it was taken out of"
    );
    Err(Back {
      clone,
      parked,
      mark,
    })
  }

  /// The clone comes back from a poll of its flush, as [`put`](Self::put) brings it back, and with
  /// the waiter of that flush, in the same hold: `Some`, its member parks on that flush, and the
  /// waker rests here with the clone, so that a close finds it and wakes it; `None`, the flush is
  /// done, and no waiter rests here. Answers the waiter that rested here before, for its caller to
  /// let go once the lock is let go. A closed cell hands back what `put` hands back, and the waiter
  /// with it.
  pub(crate) fn put_flushed(
    &self,
    clone: D,
    parked: Option<Waker>,
    waiter: Option<Waker>,
    late: &LateMarks<Origin>,
  ) -> Result<Option<Waker>, FlushedBack<D, Origin>> {
    let mut state = lock(&self.state);
    if let Down::Out(_, before) = &mut *state {
      let before = before.take();
      *state = Down::Resting(clone, parked, waiter);
      return Ok(before);
    }
    let mark = end_act(&mut state, late);
    let closed = matches!(*state, Down::Closed(_));
    drop(state);
    debug_assert!(
      closed,
      "a clone comes back only to the cell it was taken out of"
    );
    Err((
      Back {
        clone,
        parked,
        mark,
      },
      waiter,
    ))
  }

  /// The act that the clone is out for has ended, and the clone stays out for one that names no
  /// item: from now on a close names no act in flight. A cell that was closed meanwhile answers as
  /// [`put`](Self::put) does: the mark that the driver left there for that act, where it left one,
  /// joins `late` under the cell's lock, and the cell reads closed, with nothing out; its member
  /// lets the clone go. A cell whose clone is not out answers so too: its caller's defect.
  pub(crate) fn end_named_act(&self, late: &LateMarks<Origin>) -> Result<(), Moved<Origin>> {
    let mut state = lock(&self.state);
    if let Down::Out(place, _) = &mut *state {
      *place = None;
      return Ok(());
    }
    let mark = end_act(&mut state, late);
    let closed = matches!(*state, Down::Closed(_));
    drop(state);
    debug_assert!(
      closed,
      "an act ends only in the cell whose clone is out for it"
    );
    Err(mark)
  }

  /// The member's clone, out for an act, was let go, since its own code panicked: it does not come
  /// back. From out, the cell reads empty again, with the word "vacated", until the driver's sample
  /// fills it with a fresh clone. A cell that was closed meanwhile answers as [`put`](Self::put)
  /// does: it reads closed, with nothing out, and the mark that the driver left there for the act
  /// the clone was out for, where it left one, joins `late` under the cell's lock. A cell whose
  /// clone is not out answers so too: its caller's defect.
  pub(crate) fn vacate(&self, late: &LateMarks<Origin>) -> Result<(), Moved<Origin>> {
    let mut state = lock(&self.state);
    if let Down::Out(_, waiter) = &mut *state {
      // A member that waited on a flush waits on in the empty cell: a refill, or a close, wakes it.
      let waiting = waiter.take();
      *state = Down::Empty {
        waiting,
        vacated: true,
        owed_at: None,
      };
      return Ok(());
    }
    let mark = end_act(&mut state, late);
    let closed = matches!(*state, Down::Closed(_));
    drop(state);
    debug_assert!(
      closed,
      "a cell is vacated only by the member whose clone was out"
    );
    Err(mark)
  }

  /// Owes `owed`, a `settled` mark of this generation's that found no clone here, to `late`, whose
  /// lock is taken inside this cell's. Where the cell holds no clone, the late marks' count of
  /// drains at the push is kept here, and the sample refills the cell only once a drain has passed
  /// it: so a generation never adds a batch to the late marks while its earlier batch waits there
  /// undrained. Where a clone rests here again, the mark is handed back, to be told on that clone.
  pub(crate) fn owe(
    &self,
    owed: Owed<Origin>,
    late: &LateMarks<Origin>,
  ) -> Result<Moved<Origin>, Owed<Origin>> {
    let mut state = lock(&self.state);
    match &mut *state {
      Down::Resting(..) => Err(owed),
      Down::Empty { owed_at, .. } => Ok(match late.push_counted(owed) {
        Ok(drains) => {
          *owed_at = Some(drains);
          Moved::Late
        }
        Err(owed) => Moved::Finished(owed),
      }),
      Down::Out(..) | Down::Closed(_) => Ok(match late.push(owed) {
        Ok(()) => Moved::Late,
        Err(owed) => Moved::Finished(owed),
      }),
    }
  }

  /// The sample's refill of a vacated cell: as [`fill`](Self::fill), and only once a drain of
  /// `late` has passed the last mark that this generation owed there while the cell held no clone.
  /// A cell that is not vacated, or whose marks wait undrained, hands `clone` back.
  ///
  /// The check reads the cell's own last owed count under its lock, which every owe of the
  /// generation takes, against the late marks' published count of drains, which takes no lock: so a
  /// mark owed meanwhile holds the refill back, and the refill takes one lock.
  pub(crate) fn refill(
    &self,
    clone: D,
    late: &LateMarks<Origin>,
    caught: &mut Vec<Caught>,
  ) -> Result<(), D> {
    let waiting = {
      let mut state = lock(&self.state);
      let Down::Empty {
        waiting,
        vacated: true,
        owed_at,
      } = &mut *state
      else {
        return Err(clone);
      };
      if owed_at.is_some_and(|at| !late.drained_past(at)) {
        return Err(clone);
      }
      let waiting = waiting.take();
      *state = Down::Resting(clone, None, None);
      waiting
    };
    if let Some(waiting) = waiting {
      wake_parked(waiting, caught);
    }
    Ok(())
  }

  /// Whether the cell was vacated, and is not filled again yet: the word a sample reads.
  #[cfg(test)]
  pub(crate) fn is_vacated(&self) -> bool {
    matches!(&*lock(&self.state), Down::Empty { vacated: true, .. })
  }

  /// Whether the cell is closed: a member whose clone is out reads it after another party's code
  /// ran, before its next call of the downstream.
  pub(crate) fn is_closed(&self) -> bool {
    matches!(&*lock(&self.state), Down::Closed(_))
  }

  /// Whether a door's wait is parked in the clone that rests here: the word a sample reads.
  pub(crate) fn is_parked(&self) -> bool {
    matches!(&*lock(&self.state), Down::Resting(_, Some(_), _))
  }

  /// Detaches any parked flush waiter or refill waiter resting in this cell without disturbing a
  /// clone's `poll_ready` wait, answering the detached waker for the caller to drop outside the
  /// lock under a catch.
  pub(crate) fn clear_waiter(&self) -> Option<Waker> {
    let mut state = lock(&self.state);
    match &mut *state {
      Down::Resting(_, _, waiter) => waiter.take(),
      Down::Empty { waiting, .. } => waiting.take(),
      Down::Out(..) | Down::Closed(_) => None,
    }
  }

  /// Whether a flush waiter or refill waiter is currently stored in this cell.
  pub(crate) fn has_waiter(&self) -> bool {
    matches!(
      &*lock(&self.state),
      Down::Resting(_, _, Some(_))
        | Down::Empty {
          waiting: Some(_),
          ..
        }
    )
  }

  /// The origin of a mark withheld in this closed cell for an act still in flight, if any.
  #[cfg(test)]
  pub(crate) fn withheld_origin(&self) -> Option<Origin>
  where
    Origin: Copy,
  {
    match &*lock(&self.state) {
      Down::Closed(InFlight::Withheld(owed)) => Some(*owed.origin()),
      _ => None,
    }
  }

  /// The cell's word, as a sample reads it, in one hold of the lock: whether a door's wait is
  /// parked in the clone that rests here; whether the cell was vacated, and is not filled again
  /// yet; and whether it may be refilled now, since a drain of `late` has passed the last mark its
  /// generation owed there, read from the late marks' published count of drains, with no lock of
  /// theirs.
  pub(crate) fn word(&self, late: &LateMarks<Origin>) -> Word {
    let state = lock(&self.state);
    let (vacated, refill) = match &*state {
      Down::Empty {
        vacated: true,
        owed_at,
        ..
      } => (true, owed_at.is_none_or(|at| late.drained_past(at))),
      Down::Empty { .. } | Down::Resting(..) | Down::Out(..) | Down::Closed(_) => (false, false),
    };
    Word {
      parked: matches!(
        &*state,
        Down::Resting(_, Some(_), _) | Down::Resting(_, _, Some(_))
      ),
      vacated,
      refill,
    }
  }

  /// Leaves `owed`, the `settled` mark of the item that the act in flight names, in this closed
  /// cell: the clone brings it back after that act, to be told then. Where the cell does not read
  /// closed with an act in flight for that item's place, `owed` is handed back, and its caller
  /// tells it at once.
  pub(crate) fn withhold(&self, owed: Owed<Origin>) -> Result<(), Owed<Origin>> {
    let mut state = lock(&self.state);
    match &mut *state {
      Down::Closed(in_flight @ InFlight::Act(_)) => {
        if matches!(in_flight, InFlight::Act(place) if *place == owed.at()) {
          *in_flight = InFlight::Withheld(owed);
          Ok(())
        } else {
          Err(owed)
        }
      }
      Down::Closed(InFlight::Nothing | InFlight::Withheld(_))
      | Down::Empty { .. }
      | Down::Resting(..)
      | Down::Out(..) => Err(owed),
    }
  }

  /// Where a clone rests with a door's wait parked in it: `fresh` rests in its place, with none,
  /// and the old one is answered; then the member is woken, outside the lock, through the waker
  /// that its wait was parked with; and so is a member that waits on a flush of the old clone,
  /// whose next poll flushes the fresh one, where its waker is another: one wake for each waiter.
  /// Otherwise `fresh` is handed back. Either way, what it answers is its caller's to let go. What
  /// a wake, or a waker's drop, panicked with goes into `caught`, as a `Waker`.
  ///
  /// Its caller makes `fresh` only where [`is_parked`](Self::is_parked) read `true`: so a pass that
  /// finds nothing clones nothing, and no code of the downstream's runs under the cell's lock.
  pub(crate) fn pass_on(&self, fresh: D, caught: &mut Vec<Caught>) -> Result<D, D> {
    let (old, parked, waiter) = {
      let mut state = lock(&self.state);
      let Down::Resting(clone, parked, waiter) = &mut *state else {
        return Err(fresh);
      };
      let Some(parked) = parked.take() else {
        return Err(fresh);
      };
      (mem::replace(clone, fresh), parked, waiter.take())
    };
    wake_each(Some(parked), waiter, caught);
    Ok(old)
  }

  /// The member's stop is raised: each wait that is kept here with another waker than `member`, the
  /// member's own, is woken, one wake for each waiter, and `member` takes its waker's place. What a
  /// body holds beside its door may poll only what was woken, and the door's own poll is what reads
  /// the stop. The waits stay, as they were.
  ///
  /// It is called behind the stop's own word: a wait that comes later reads the stop once its waker
  /// is here. What a wake, or a waker's drop, panicked with goes into `caught`, as a `Waker`.
  pub(crate) fn rouse(&self, member: &Waker, caught: &mut Vec<Caught>) {
    // The member's waker is the crate's own: its clone and its drop are a count.
    let mut own = [Some(member.clone()), Some(member.clone())];
    let [first, second] = {
      let mut state = lock(&self.state);
      let mut spare = own.iter_mut();
      state.wakers().map(|kept| {
        let kept = kept.filter(|kept| !kept.will_wake(member))?;
        let own = spare.next()?.take()?;
        Some(mem::replace(kept, own))
      })
    };
    wake_each(first, second, caught);
  }

  /// Closes the cell, and answers the clone that rested here, and the first place of the item that
  /// an act in flight names, where the clone is out for one. Whatever waited here is woken, outside
  /// the lock: a member that waits for its enlistment, a door's wait that is parked in the clone,
  /// and a member that waits on a flush of it, one wake for each waiter. What the wake, or the
  /// waker's drop, panicked with goes into `caught`, as a `Waker`. A cell that is closed already
  /// stays as it is, and answers nothing.
  pub(crate) fn close(&self, caught: &mut Vec<Caught>) -> Closing<D> {
    let was = {
      let mut state = lock(&self.state);
      if matches!(*state, Down::Closed(_)) {
        return Closing {
          rested: None,
          in_flight: None,
        };
      }
      let place = match &*state {
        Down::Out(place, _) => *place,
        Down::Empty { .. } | Down::Resting(..) | Down::Closed(_) => None,
      };
      let in_flight = place.map_or(InFlight::Nothing, InFlight::Act);
      mem::replace(&mut *state, Down::Closed(in_flight))
    };
    let (rested, waiting, waiter, in_flight) = match was {
      Down::Empty { waiting, .. } => (None, waiting, None, None),
      Down::Resting(clone, parked, waiter) => (Some(clone), parked, waiter, None),
      Down::Out(place, waiter) => (None, None, waiter, place),
      Down::Closed(_) => (None, None, None, None),
    };
    wake_each(waiting, waiter, caught);
    Closing { rested, in_flight }
  }
}

impl<D, Origin> Default for DownstreamCell<D, Origin> {
  fn default() -> Self {
    Self::new()
  }
}

impl<D, Origin> Drop for DownstreamCell<D, Origin> {
  /// Never unwinds: a clone that still rests here, a waker that is kept here, and a mark that was
  /// left here, are let go under a catch, with nobody to tell. Nobody shares the cell by now, so
  /// its state is read with no lock.
  fn drop(&mut self) {
    let state = self.state.get_mut().unwrap_or_else(PoisonError::into_inner);
    match mem::replace(state, Down::Closed(InFlight::Nothing)) {
      Down::Resting(clone, parked, waiter) => {
        discard(clone);
        if let Some(parked) = parked {
          discard(parked);
        }
        if let Some(waiter) = waiter {
          discard(waiter);
        }
      }
      Down::Out(_, Some(waiter)) => discard(waiter),
      Down::Empty {
        waiting: Some(waiting),
        ..
      } => discard(waiting),
      Down::Closed(InFlight::Withheld(owed)) => owed.discard(),
      Down::Empty { waiting: None, .. }
      | Down::Out(_, None)
      | Down::Closed(InFlight::Nothing | InFlight::Act(_)) => {}
    }
  }
}

/// The team's late marks: each `settled` mark that a generation owes once its downstream cell
/// holds no clone to tell it on; and each `ended` of a stream that no clone is at hand to tell. One
/// lock around a list that is open, or closed.
///
/// Its lock is the last that any door takes: a downstream cell's door, the claims' door, and a
/// stream's own words, may push a mark while they hold their own lock, and no door takes another
/// lock while it holds this one.
///
/// Whoever pushes a mark calls the team's flusher's waker after it, and the flusher tells each mark
/// in its next round that has its clone, on that clone, with the fate it was pushed with. So once a
/// generation's downstream cell is closed, that generation calls the downstream no more: every
/// `settled` it still owes is the team's to tell. A push that finds the list closed is handed back:
/// the team has finished, and the pusher lets the mark go, untold, under a catch.
///
/// The team's finish closes the list, and what is left in it then is told by nobody; and so is a
/// mark that the flusher's last round holds untold when the finish closes the flusher's cell. A
/// mark is left so only on these roads, and no other; and on each road where an item's mark stays
/// untold, its stream's `ended` does too:
/// - the mark that a reclaim withheld for an act still in flight on its member's clone, inside the
///   node below's own code, where that act returns after that round;
/// - the mark of a claim that a member held in its own hands when the team gave that member up,
///   where the member comes back after that round;
/// - a mark owed where the flusher's cell holds no clone at the team's last flush, and the clone
///   made for that flush panics too: the downstream itself is broken at the team's end. A pooled
///   team owes no mark there, since no member of it is enlisted before that cell is filled; a
///   producer of a keyed team can give an item up before any member is enlisted;
/// - under an aborting stop, any mark that has not been told when the finish closes the flusher's
///   cell: one that reaches the list after the flusher's last round, such as that of a member's
///   own settle while its cell is vacated, and one that a round already holds, drained from here
///   or settled from a late lend, but has not told. An abort asks for no last flush, its finish
///   waits for no flusher, and a round tells nothing once that cell reads closed. At the node
///   below its item stays begun and is never settled, as its producer-end accounting shows; an
///   application that needs every item settled offers such items again itself, for example at its
///   next start;
/// - at a stop that waits for no list, an aborting one, or a graceful one whose team lost its last
///   member or had none: what a producer's call was still closing as the stop made its last flush,
///   or finished with none. What that call took out of a stream's queue is settled with no mark: by
///   the finish, where the call handed it over behind the last round; by the call itself, on its
///   own thread, where it found the list closed. And that stream's `ended` may be told by nobody.
///
/// The node below is told no `settled` for an item on these roads, and no `ended` for its stream:
/// once its producer has ended, it reads that item, and that stream, as given up.
///
/// Its count of drains is published beside the lock, and read with no lock: a sample reads it
/// under a downstream cell's lock, and takes no lock of the team's for it.
pub(crate) struct LateMarks<Origin> {
  /// `None` once closed.
  list: Mutex<Option<Vec<Owed<Origin>>>>,
  /// How many drains the list has had. It moves under the list's lock, once a drain has swapped
  /// the list out, and a push reads it under that lock: so a mark pushed when it read `n` is taken
  /// by the drain that makes it `n + 1`, and a reading past `n` comes after that drain's swap.
  /// Every ordering of it is `SeqCst`.
  drains: AtomicU64,
}

impl<Origin> LateMarks<Origin> {
  pub(crate) fn new() -> Self {
    Self {
      list: Mutex::new(Some(Vec::new())),
      drains: AtomicU64::new(0),
    }
  }

  /// Owes `owed`: it waits in the list until a round of the flusher drains it. A closed list hands
  /// it back.
  pub(crate) fn push(&self, owed: Owed<Origin>) -> Result<(), Owed<Origin>> {
    self.push_counted(owed).map(drop)
  }

  /// Owes `owed`, as [`push`](Self::push) does, and answers the list's count of drains at the push:
  /// the mark is drained once the count has passed it.
  pub(crate) fn push_counted(&self, owed: Owed<Origin>) -> Result<u64, Owed<Origin>> {
    let mut list = lock(&self.list);
    match list.as_mut() {
      Some(marks) => {
        marks.push(owed);
        Ok(self.drains.load(Ordering::SeqCst))
      }
      None => Err(owed),
    }
  }

  /// Whether a drain has come since the list's count of drains read `at`: one load, and no lock.
  pub(crate) fn drained_past(&self, at: u64) -> bool {
    self.drains.load(Ordering::SeqCst) > at
  }

  /// Swaps the list with `into`, which is empty: `into` takes every mark that is owed, and the list
  /// keeps `into`'s room, so that both keep their room; the count of drains moves. A closed list
  /// leaves `into` as it is.
  pub(crate) fn drain(&self, into: &mut Vec<Owed<Origin>>) {
    debug_assert!(
      into.is_empty(),
      "the late marks are drained into an empty list"
    );
    let mut list = lock(&self.list);
    if let Some(marks) = list.as_mut() {
      mem::swap(marks, into);
      self.drains.fetch_add(1, Ordering::SeqCst);
    }
  }

  /// The room of the list's buffer, for a law that reads that equal batches grow it no more.
  #[cfg(all(test, not(loom)))]
  pub(crate) fn room(&self) -> usize {
    lock(&self.list).as_ref().map_or(0, Vec::capacity)
  }

  /// How many marks wait in the list, for a law that reads it. None once it is closed.
  #[cfg(test)]
  pub(crate) fn waiting(&self) -> usize {
    lock(&self.list).as_ref().map_or(0, Vec::len)
  }

  /// Closes the list, and answers the marks that are left in it: they are told by nobody. A list
  /// that is closed already answers none.
  pub(crate) fn close(&self) -> Vec<Owed<Origin>> {
    let left = lock(&self.list).take();
    left.unwrap_or_default()
  }
}

impl<Origin> Default for LateMarks<Origin> {
  fn default() -> Self {
    Self::new()
  }
}

impl<Origin> Drop for LateMarks<Origin> {
  /// Never unwinds: each mark that is left is let go, untold, under a catch, with nobody to tell.
  /// Nobody shares the list by now, so it is read with no lock.
  fn drop(&mut self) {
    let list = self.list.get_mut().unwrap_or_else(PoisonError::into_inner);
    list.take().into_iter().flatten().for_each(Owed::discard);
  }
}

/// Where a pooled generation's receiver rests, with its place in each lane's line while it waits.
/// It is generic over the channel, and knows nothing of what the channel carries.
///
/// What rests is one of two: the receiver; or a parked wait, a future of the crate's own that owns
/// the receiver, a batch and a quota. So no code of a member's holds a receiver, or a wait, between
/// two polls: the cell owns the whole wait, and the driver can pass it on, or close it, whatever
/// the member is doing.
///
/// A parked wait is never dropped before it completes. Whoever lets it go, a pass, a close, a
/// member whose wait comes back to a closed cell, or the cell's own drop, asks it to end and polls
/// it once, so that it ends as a wait that completes does: no code of another party's runs inside
/// an unwind.
pub(crate) struct ReceiverCell<T, L: Lane, Y: Policy<L>> {
  slot: Slot<Resting<T, L, Y>>,
  /// How the cell asks a wait that it lets go to end: made once, with the cell.
  asks: Arc<Asks>,
}

/// What rests in a receiver cell.
enum Resting<T, L: Lane, Y: Policy<L>> {
  /// The receiver, with no wait.
  Receiver(Receiver<T, L, Y>),
  /// A wait for work, parked: it owns the receiver. It was parked with this number, by which its
  /// cell asks it to end; its member's poll left this waker beside it; and it waits under the
  /// quota of this version.
  Parked(Parked<T, L, Y>, u64, Waker, u64),
}

/// A wait for work, parked: a future that owns its receiver, its batch and its quota, and answers
/// all of them back, with how the receive ended.
type Parked<T, L, Y> = Pin<Box<dyn Future<Output = Waited<T, L, Y>> + Send>>;

/// What a parked wait answers: its receiver, its batch, and how its receive ended; and what the
/// receive's drop panicked with, where it did.
struct Waited<T, L: Lane, Y: Policy<L>> {
  receiver: Receiver<T, L, Y>,
  batch: Vec<Received<T, L>>,
  end: End,
  /// The receive of a wait that was asked to end leaves the channel's lines in its drop, and gives
  /// again the notice it held there: it runs another party's waker.
  left: Option<Box<dyn Any + Send>>,
}

/// How a parked wait's receive ended.
enum End {
  /// It answered so.
  Answered(Result<NonZeroUsize, RecvManyError>),
  /// A poll of it panicked, with this.
  Panicked(Box<dyn Any + Send>),
  /// The wait's cell asked it to end: the receive was not polled again.
  Asked,
}

/// What a take answers for a wait that ended so, with `left`, what the drop of its receive panicked
/// with, where it did: each payload goes into `caught`, as a `Waker`. `None` where the wait was
/// asked to end, and its receive was not polled again.
fn took(end: End, left: Option<Box<dyn Any + Send>>, caught: &mut Vec<Caught>) -> Option<Took> {
  let took = match end {
    End::Answered(Ok(_)) => Some(Took::Work),
    End::Answered(Err(RecvManyError::Ended)) => Some(Took::Ended),
    End::Answered(Err(RecvManyError::EmptyQuota)) => Some(Took::Defect),
    End::Panicked(payload) => {
      caught.push(Caught::new(CallbackKind::Waker, payload));
      Some(Took::Work)
    }
    End::Asked => None,
  };
  if let Some(payload) = left {
    caught.push(Caught::new(CallbackKind::Waker, payload));
  }
  took
}

/// How a receiver cell asks a wait that it lets go to end: made once, with the cell, and shared
/// with each wait that the cell parks. Each wait is parked with the next number, counted from 1,
/// and reads, at the top of each of its polls, whether its number is at or below the floor.
///
/// A word that every wait read alike would be read by a wait that the member parks after a pass
/// has taken the old wait out, and before the pass polls it: that wait would end at once. So a
/// wait is asked by its own number. The floor is the highest number that was let go, and 0 while
/// none was: letting the wait numbered `n` go raises it to `n`, and it never falls. A wait is
/// parked only from the receiver that rests in its cell, so every wait numbered below `n` left the
/// cell before wait `n` was parked: it has ended, or is being let go itself. A wait parked later
/// is numbered above `n`, and is not asked.
///
/// The count does not go round within a cell's life: a cell parks one wait at most for each poll
/// of its member, and 2^64 parks is beyond any run. A wait numbered 0 would mean that it went
/// round, which a debug build asserts never comes.
struct Asks {
  /// The number of the next wait to be parked: 1 at first.
  next: AtomicU64,
  /// The highest number of a wait that was let go, 0 while none was. Every wait numbered at or
  /// below it is asked to end.
  floor: AtomicU64,
}

/// How one poll of the wait for work ended, where it did not park.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Took {
  /// The batch holds what a take brought: nothing, where a panic was caught before any item came.
  Work,
  /// A stream came with no item to work: its state is dropped, or rests again. A channel's take
  /// brings none.
  State,
  /// A `finish` is owed: an open stream's, or, in a pooled team, this member's. A channel's take
  /// brings none.
  Finish,
  /// As many listings as one poll may spend were worth nothing: the member reads its stop, and
  /// takes again. A channel's take brings none.
  Yield,
  /// The channel is closed, and empty: the end of the member's work.
  Ended,
  /// The cell is closed: the generation was reclaimed.
  Closed,
  /// The cell was never filled, or its receiver is out: nothing was polled.
  Unfilled,
  /// The quota admitted no lane: a defect of the crate's own.
  Defect,
}

impl<T: Send + 'static, L: Lane, Y: Policy<L>> ReceiverCell<T, L, Y> {
  /// An empty cell.
  pub(crate) fn new() -> Self {
    Self {
      slot: Slot::new(),
      asks: Arc::new(Asks {
        next: AtomicU64::new(1),
        floor: AtomicU64::new(0),
      }),
    }
  }

  /// The enlistment: `receiver` rests here. A cell that is not empty hands it back.
  pub(crate) fn fill(&self, receiver: Receiver<T, L, Y>) -> Result<(), Receiver<T, L, Y>> {
    self
      .slot
      .fill(Resting::Receiver(receiver))
      .map_err(|resting| match resting {
        Resting::Receiver(receiver) => receiver,
        Resting::Parked(..) => unreachable!("a refused fill hands back the receiver it was given"),
      })
  }

  /// One poll of the wait for work, into `batch`, which is empty, under `quota`, the quota of
  /// `version`. A take that finds work never parks; a wait that parks rests here, with that
  /// version, and is polled again by the next call. A next call under a quota of another version
  /// asks that wait to end, as a wait that is let go is asked; takes its receiver and its batch
  /// back; and takes again under the quota it was handed: so each take reads the quota of its own
  /// call.
  ///
  /// What another party's waker panicked with, inside a take or where a wait is let go, goes into
  /// `caught`, as a `Waker`: no item is lost by it.
  pub(crate) fn poll_take(
    &self,
    cx: &mut Context<'_>,
    batch: &mut Vec<Received<T, L>>,
    quota: &Quota<L>,
    version: u64,
    caught: &mut Vec<Caught>,
  ) -> Poll<Took> {
    debug_assert!(batch.is_empty(), "a take begins with an empty batch");
    match self.slot.take() {
      Taken::Held(Resting::Receiver(receiver)) => {
        self.try_take(cx, receiver, batch, quota, version, caught)
      }
      Taken::Held(Resting::Parked(wait, number, kept, parked)) if parked == version => {
        self.poll_wait(cx, wait, number, Some(kept), version, batch, caught)
      }
      Taken::Held(Resting::Parked(wait, number, kept, parked)) => {
        let_go(kept, CallbackKind::Waker, caught);
        self.take_again(cx, wait, number, parked, batch, quota, version, caught)
      }
      Taken::Nothing => Poll::Ready(Took::Unfilled),
      Taken::Closed => Poll::Ready(Took::Closed),
    }
  }

  /// Lets a parked wait go, and rests `fresh` in its place: the wait's notice, where it held one,
  /// goes to the next receive in line. Then the member is woken, through the waker its wait was
  /// parked with: it may have parked that wait after the reading that called for the pass. Answers
  /// whether a wait was parked. Where a receiver rests, or nothing does, `fresh` is let go, and
  /// nothing changes.
  ///
  /// The wait is let go as [`close`](Self::close) lets it go, and its caller receives the same:
  /// what the receive's drop, the receiver's, the wake or the waker's drop panicked with goes into
  /// `caught`, as a `Waker`.
  pub(crate) fn pass_on(&self, fresh: Receiver<T, L, Y>, caught: &mut Vec<Caught>) -> bool {
    let swapped = self.slot.swap_where(Resting::Receiver(fresh), |resting| {
      matches!(resting, Resting::Parked(..))
    });
    match swapped {
      Ok(wait) => {
        self.let_go_waking(wait, caught);
        true
      }
      Err(fresh) => {
        self.let_go_of(fresh, caught);
        false
      }
    }
  }

  /// Lets go of what rests, and closes the cell; then the member whose wait was parked here is
  /// woken, through the waker it was parked with.
  ///
  /// A parked wait is not dropped: it is asked to end, and polled once, here, outside the cell's
  /// lock, so that it ends as a wait that completes does. Its receive is let go under a catch of
  /// its own, inside the wait; then its receiver, and each item of its batch, each under a catch of
  /// its own, outside any unwind. What the receive's drop, the receiver's, the wake or the waker's
  /// drop panicked with goes into `caught`, as a `Waker`, as when a wait completes; what an item's
  /// drop panicked with, as a `Drop`.
  pub(crate) fn close(&self, caught: &mut Vec<Caught>) {
    if let Some(resting) = self.slot.close() {
      self.let_go_waking(resting, caught);
    }
  }

  /// Whether a wait for work is parked here.
  #[cfg(test)]
  pub(crate) fn is_parked(&self) -> bool {
    self
      .slot
      .peek(|resting| matches!(resting, Resting::Parked(..)))
      .unwrap_or(false)
  }

  /// A receiver rests: one take that never waits, and a wait that parks where it found nothing.
  fn try_take(
    &self,
    cx: &mut Context<'_>,
    receiver: Receiver<T, L, Y>,
    batch: &mut Vec<Received<T, L>>,
    quota: &Quota<L>,
    version: u64,
    caught: &mut Vec<Caught>,
  ) -> Poll<Took> {
    #[cfg(all(test, not(loom)))]
    tests::before_a_dequeue();
    // A take runs the wakers of the producers it made room for, and raises the first panic of one
    // once all have run: the items it took are in `batch` by then, and the receiver is whole.
    let took = match catch_unwind(AssertUnwindSafe(|| receiver.try_recv_many(batch, quota))) {
      Ok(Ok(0)) => {
        let (wait, number) = park(receiver, mem::take(batch), quota.clone(), &self.asks);
        return self.poll_wait(cx, wait, number, None, version, batch, caught);
      }
      Ok(Ok(_)) => Took::Work,
      Ok(Err(RecvManyError::Ended)) => Took::Ended,
      Ok(Err(RecvManyError::EmptyQuota)) => Took::Defect,
      Err(payload) => {
        caught.push(Caught::new(CallbackKind::Waker, payload));
        Took::Work
      }
    };
    self.rest(
      Resting::Receiver(receiver),
      Poll::Ready(took),
      batch,
      caught,
    )
  }

  /// One poll of a parked wait, which was parked with `number`, and beside which its member's last
  /// poll kept `kept`. `Pending`: it rests here again, beside the waker of this poll. `Ready`: its
  /// receiver rests here again, and its batch is the caller's.
  ///
  /// A kept waker that `will_wake` reads as another than this poll's is let go BEFORE the wait is
  /// polled: so the receive in the wait holds the last clone of the waker it is polled again with,
  /// and drops it there, as it would with no cell beside it.
  #[allow(
    clippy::too_many_arguments,
    reason = "one poll of one wait, with what rests beside it, and the two lists"
  )]
  fn poll_wait(
    &self,
    cx: &mut Context<'_>,
    mut wait: Parked<T, L, Y>,
    number: u64,
    kept: Option<Waker>,
    version: u64,
    batch: &mut Vec<Received<T, L>>,
    caught: &mut Vec<Caught>,
  ) -> Poll<Took> {
    let kept = match kept {
      Some(kept) if kept.will_wake(cx.waker()) => Some(kept),
      replaced => {
        if let Some(replaced) = replaced {
          let_go(replaced, CallbackKind::Waker, caught);
        }
        None
      }
    };
    let polled = wait.as_mut().poll(cx);
    let Poll::Ready(waited) = polled else {
      let waker = match kept {
        Some(kept) => kept,
        // The closure clones another party's waker alone, and touches nothing of the crate's.
        None => match catch_unwind(AssertUnwindSafe(|| clone_waker(cx.waker()))) {
          Ok(fresh) => fresh,
          Err(payload) => {
            // The wait rests here all the same, with a waker that wakes nobody: the clone's
            // panic goes on to this poll's caller, and whoever ends that member lets the wait go.
            let _ = self.rest(
              Resting::Parked(wait, number, Waker::noop().clone(), version),
              Poll::Pending,
              batch,
              caught,
            );
            resume_unwind(payload);
          }
        },
      };
      return self.rest(
        Resting::Parked(wait, number, waker, version),
        Poll::Pending,
        batch,
        caught,
      );
    };
    // What the wait owned has moved out of it: what is left of it holds nothing.
    drop(wait);
    if let Some(kept) = kept {
      let_go(kept, CallbackKind::Waker, caught);
    }
    let Waited {
      receiver,
      batch: taken,
      end,
      left,
    } = waited;
    *batch = taken;
    // A wait is asked to end only by whoever lets it go, or by a take under a new quota, and its
    // member never polls it again. Were one polled, it reads as a take of nothing, which its caller
    // looks at again.
    let took = took(end, left, caught).unwrap_or(Took::Work);
    self.rest(
      Resting::Receiver(receiver),
      Poll::Ready(took),
      batch,
      caught,
    )
  }

  /// A take under a quota of `version`, where the wait that rests here was parked under the quota
  /// of `parked`, another. The wait is asked to end, as [`finish`](Self::finish) asks one, and
  /// polled once, here: its receive is let go inside it, under a catch of its own, and it hands its
  /// receiver and its batch back. Then the take begins again, under `quota`: what the old wait's
  /// receive took is this take's work, and else the receiver takes, or parks a wait of `version`.
  #[allow(
    clippy::too_many_arguments,
    reason = "the old wait, the new quota, and the two lists"
  )]
  fn take_again(
    &self,
    cx: &mut Context<'_>,
    mut wait: Parked<T, L, Y>,
    number: u64,
    parked: u64,
    batch: &mut Vec<Received<T, L>>,
    quota: &Quota<L>,
    version: u64,
    caught: &mut Vec<Caught>,
  ) -> Poll<Took> {
    // The wait is polled below, on this thread: it reads the floor this store raised.
    self.asks.floor.fetch_max(number, Ordering::Relaxed);
    let Poll::Ready(waited) = wait.as_mut().poll(&mut Context::from_waker(Waker::noop())) else {
      // A wait reads whether it is asked at the top of each of its polls, so none is pending once
      // asked. Were one, it rests here again as it was, and this take waits on.
      return self.rest(
        Resting::Parked(wait, number, Waker::noop().clone(), parked),
        Poll::Pending,
        batch,
        caught,
      );
    };
    // What the wait owned has moved out of it: what is left of it holds nothing.
    drop(wait);
    let Waited {
      receiver,
      batch: taken,
      end,
      left,
    } = waited;
    *batch = taken;
    match took(end, left, caught) {
      Some(took) => self.rest(
        Resting::Receiver(receiver),
        Poll::Ready(took),
        batch,
        caught,
      ),
      None if !batch.is_empty() => self.rest(
        Resting::Receiver(receiver),
        Poll::Ready(Took::Work),
        batch,
        caught,
      ),
      None => self.try_take(cx, receiver, batch, quota, version, caught),
    }
  }

  /// Rests `resting` here again, and answers `answer`. A cell that was closed meanwhile hands it
  /// back: it is let go at once, as [`close`](Self::close) lets it go, and the answer is `Closed`;
  /// but where the batch holds an item, it is still `Work`, and the member's lend meets its closed
  /// claims.
  fn rest(
    &self,
    resting: Resting<T, L, Y>,
    answer: Poll<Took>,
    batch: &[Received<T, L>],
    caught: &mut Vec<Caught>,
  ) -> Poll<Took> {
    let Err(resting) = self.slot.put(resting) else {
      return answer;
    };
    self.let_go_of(resting, caught);
    match answer {
      Poll::Ready(Took::Work) if !batch.is_empty() => Poll::Ready(Took::Work),
      Poll::Ready(
        Took::Work
        | Took::State
        | Took::Finish
        | Took::Yield
        | Took::Ended
        | Took::Closed
        | Took::Unfilled
        | Took::Defect,
      )
      | Poll::Pending => Poll::Ready(Took::Closed),
    }
  }
}

impl<T, L: Lane, Y: Policy<L>> ReceiverCell<T, L, Y> {
  /// Lets go of what rested here, outside the cell's lock: a receiver under a catch; and a parked
  /// wait's kept waker, under a catch, and then the wait, as [`finish`](Self::finish) lets it go.
  /// The waker goes first, so that the receive in the wait holds the last clone of its waker, and
  /// drops it inside the wait's own catch. What any of them panicked with goes into `caught`.
  fn let_go_of(&self, resting: Resting<T, L, Y>, caught: &mut Vec<Caught>) {
    match resting {
      Resting::Receiver(receiver) => let_go(receiver, CallbackKind::Waker, caught),
      Resting::Parked(wait, number, kept, _) => {
        let_go(kept, CallbackKind::Waker, caught);
        self.finish(wait, number, caught);
      }
    }
  }

  /// Lets go of what rested here, as [`let_go_of`](Self::let_go_of) does; but where a wait was
  /// parked, its member is woken first, through the waker its wait was parked with, before that
  /// waker is let go and the wait after it.
  fn let_go_waking(&self, resting: Resting<T, L, Y>, caught: &mut Vec<Caught>) {
    match resting {
      Resting::Receiver(receiver) => let_go(receiver, CallbackKind::Waker, caught),
      Resting::Parked(wait, number, kept, _) => {
        wake_parked(kept, caught);
        self.finish(wait, number, caught);
      }
    }
  }

  /// Lets go of `wait`, parked with `number`, before it completes. It is asked to end, and polled
  /// once, here, so that it ends as a wait that completes does: its receive is let go under a
  /// catch of its own, inside the wait, while the wait still owns its receiver and its batch. Then
  /// the receiver, and each item of the batch, are let go here, each under a catch of its own. A
  /// wait that was dropped instead would drop its receive in its own drop, and its receiver and its
  /// batch inside the unwind of a receive whose drop panicked.
  ///
  /// What the receiver's drop panicked with goes into `caught`, as a `Waker`; what an item's drop
  /// panicked with, as a `Drop`; and last, what the receive's drop panicked with, as a `Waker`.
  fn finish(&self, mut wait: Parked<T, L, Y>, number: u64, caught: &mut Vec<Caught>) {
    // The wait is polled below, on this thread: it reads the floor this store raised.
    self.asks.floor.fetch_max(number, Ordering::Relaxed);
    let Poll::Ready(waited) = wait.as_mut().poll(&mut Context::from_waker(Waker::noop())) else {
      // A wait reads whether it is asked at the top of each of its polls, so none is pending once
      // asked. Were one, it is let go as it stands, under a catch.
      let_go(wait, CallbackKind::Waker, caught);
      return;
    };
    // What the wait owned has moved out of it: what is left of it holds nothing.
    drop(wait);
    let Waited {
      receiver,
      batch,
      end,
      left,
    } = waited;
    let_go(receiver, CallbackKind::Waker, caught);
    for received in batch {
      let_go(received, CallbackKind::Drop, caught);
    }
    // An asked wait ends `Asked`, with nothing to answer; were its end a panic's, that payload is
    // kept all the same.
    if let End::Panicked(payload) = end {
      caught.push(Caught::new(CallbackKind::Waker, payload));
    }
    if let Some(payload) = left {
      caught.push(Caught::new(CallbackKind::Waker, payload));
    }
  }
}

impl<T: Send + 'static, L: Lane, Y: Policy<L>> Default for ReceiverCell<T, L, Y> {
  fn default() -> Self {
    Self::new()
  }
}

impl<T, L: Lane, Y: Policy<L>> Drop for ReceiverCell<T, L, Y> {
  /// Never unwinds: what still rests here is let go as `close` lets it go, a parked wait asked to
  /// end and polled once, each part under a catch of its own, with nobody to tell. Its slot then
  /// reads closed, and lets nothing go.
  fn drop(&mut self) {
    if let Some(resting) = self.slot.close() {
      let mut caught = Vec::new();
      self.let_go_of(resting, &mut caught);
      for caught in caught {
        dispose(caught.into_payload());
      }
    }
  }
}

/// The wait for work, parked over `receiver`, `batch` and `quota`, which it owns.
///
/// `fairlane` runs, inside a take, the wakers of the producers the take made room for, and raises a
/// waker's panic again once every waker has run; the items it took stay in the batch it was
/// handed. So the wait polls its receive under a catch, and ends with its receiver, its batch and
/// what it caught, whatever a waker did: written as a receive awaited plainly, it would drop its
/// batch in its own unwind.
///
/// A wait that is asked to end holds its receive in the channel's lines still, with the notice it
/// may have been given: the receive's drop leaves them, and gives that notice again, which runs
/// another party's waker. So the receive is dropped under a catch of its own, while the wait still
/// owns its receiver and its batch, and what that drop panicked with comes back beside them. A
/// receive whose poll panicked left its lines in that unwind, and has no notice left to give.
///
/// The wait is parked with the next number of `asks`, which it answers beside itself. A wait that
/// reads, at the top of a poll, that its number is at or below the floor was asked to end by
/// whoever lets it go: it polls its receive no more, and ends as above.
fn park<T: Send + 'static, L: Lane, Y: Policy<L>>(
  receiver: Receiver<T, L, Y>,
  mut batch: Vec<Received<T, L>>,
  quota: Quota<L>,
  asks: &Arc<Asks>,
) -> (Parked<T, L, Y>, u64) {
  let number = asks.next.fetch_add(1, Ordering::Relaxed);
  debug_assert_ne!(number, 0, "the count of a cell's waits went round");
  let asks = Arc::clone(asks);
  let wait: Parked<T, L, Y> = Box::pin(async move {
    let mut receive = receiver.recv_many(&mut batch, quota);
    // The catch wraps one poll of the receive alone: every item the receive took stays in
    // `batch`, whatever the poll raised.
    let end = poll_fn(|cx| {
      if asks.floor.load(Ordering::Relaxed) >= number {
        return Poll::Ready(End::Asked);
      }
      match catch_unwind(AssertUnwindSafe(|| Pin::new(&mut receive).poll(cx))) {
        Ok(Poll::Pending) => Poll::Pending,
        Ok(Poll::Ready(answer)) => Poll::Ready(End::Answered(answer)),
        Err(payload) => Poll::Ready(End::Panicked(payload)),
      }
    })
    .await;
    // The closure owns the receive alone, whose drop leaves the receiver and the batch whole.
    let left = catch_unwind(AssertUnwindSafe(move || drop(receive))).err();
    Waited {
      receiver,
      batch,
      end,
      left,
    }
  });
  (wait, number)
}

/// Drains every queued item from `receiver` into `batch`, catching any producer waker panic under
/// [`CallbackKind::Waker`].
pub(crate) fn sweep<T, L: Lane, Y: Policy<L>>(
  receiver: &Receiver<T, L, Y>,
  batch: &mut Vec<Received<T, L>>,
  caught: &mut Vec<Caught>,
) {
  let quota = Quota::<L>::up_to(64);
  loop {
    let before = batch.len();
    // A take runs the wakers of producers it freed room for, and raises the first panic once all
    // have run: the items it took are already in `batch`, and the receiver stays whole.
    match catch_unwind(AssertUnwindSafe(|| receiver.try_recv_many(batch, &quota))) {
      Ok(Ok(0) | Err(RecvManyError::Ended | RecvManyError::EmptyQuota)) => break,
      Ok(Ok(_)) => {}
      Err(payload) => {
        caught.push(Caught::new(CallbackKind::Waker, payload));
        if batch.len() == before {
          break;
        }
      }
    }
  }
}

#[cfg(all(test, not(loom)))]
pub(crate) mod tests;
