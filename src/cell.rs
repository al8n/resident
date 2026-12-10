#![allow(dead_code, reason = "driven from step 2")]
//! The cells a generation's member and its supervisor's driver share: one protocol, [`Slot`], and
//! the cells built on it.
//!
//! A cell holds one thing of the member's, which the member takes out for one poll, or one mark,
//! and puts back; the driver can pass it on, and close the cell, whatever the member is doing.

use core::mem;

use crate::sync::{Mutex, lock};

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
  /// Nothing rests here: the cell was never filled, or its thing is out.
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

/// Where a generation's clone of the downstream rests while no poll of a door, and no mark, has it
/// out; with the word a sample reads, whether a door's wait is parked in that clone.
///
/// The word comes out with the clone, and goes back with it: a mark puts the clone back with the
/// word it found, and a door's poll with `true` where its `poll_ready` answered `Pending`. A clone
/// that is out, a cell that is empty, and a cell that is closed all read `false`.
pub(crate) struct DownstreamCell<D> {
  slot: Slot<(D, bool)>,
}

impl<D> DownstreamCell<D> {
  /// An empty cell.
  pub(crate) fn new() -> Self {
    Self { slot: Slot::new() }
  }

  /// The enlistment: `clone` rests here, with no wait parked in it.
  pub(crate) fn fill(&self, clone: D) -> Result<(), D> {
    self.slot.fill((clone, false)).map_err(|(clone, _)| clone)
  }

  /// The clone, out for one poll of a door, or for one mark; and whether a wait was parked in it.
  pub(crate) fn take(&self) -> Taken<(D, bool)> {
    self.slot.take()
  }

  /// The clone comes back. `parked`: a door's wait is pending in it.
  pub(crate) fn put(&self, clone: D, parked: bool) -> Result<(), D> {
    self.slot.put((clone, parked)).map_err(|(clone, _)| clone)
  }

  /// Whether a door's wait is parked in the clone that rests here: the word a sample reads.
  pub(crate) fn is_parked(&self) -> bool {
    self.slot.peek(|&(_, parked)| parked).unwrap_or(false)
  }

  /// Where a clone rests with a wait parked in it: `fresh` rests in its place, with none, and the
  /// old one is answered. Otherwise `fresh` is handed back. Either way, what it answers is its
  /// caller's to let go.
  ///
  /// Its caller makes `fresh` only where [`is_parked`](Self::is_parked) read `true`: so a pass that
  /// finds nothing clones nothing, and no code of the downstream's runs under the cell's lock.
  pub(crate) fn pass_on(&self, fresh: D) -> Result<D, D> {
    self
      .slot
      .swap_where((fresh, false), |&(_, parked)| parked)
      .map(|(old, _)| old)
      .map_err(|(fresh, _)| fresh)
  }

  /// Takes the clone that rests, and closes the cell.
  pub(crate) fn close(&self) -> Option<D> {
    self.slot.close().map(|(clone, _)| clone)
  }
}

impl<D> Default for DownstreamCell<D> {
  fn default() -> Self {
    Self::new()
  }
}

#[cfg(all(test, not(loom)))]
mod tests;
