//! Shared words for an item's place and what an act leaves to run after locks are let go: wakes,
//! stream endings, values dropped last, and the port through which an item's guard reaches its
//! stream.

use core::{mem, task::Waker};

use crate::{
  CallbackKind, Fate, OutcomeKind,
  catch::{Caught, discard, dispose, let_go, wake_caught},
};

/// Where an item was first received, and how it stands to its stream.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Position {
  /// Its lane's index, in the caller's vocabulary.
  pub(crate) lane: usize,
  /// Its ordinal: in its lane, or in its stream where it has one.
  pub(crate) ordinal: u64,
  /// Whether it ends its stream.
  pub(crate) last: bool,
  /// Whether it has a stream.
  pub(crate) streamed: bool,
}

impl Position {
  /// The place of an item that has no stream: `ordinal` of the lane at `lane`.
  pub(crate) const fn in_lane(lane: usize, ordinal: u64) -> Self {
    Self {
      lane,
      ordinal,
      last: false,
      streamed: false,
    }
  }
}

/// A stream's fate, to be told once: under the origin and the place of the item that names it.
pub(crate) struct Ending<O> {
  /// What the item that names it was filed under. Whoever tells the fate lets it go, under a catch.
  pub(crate) origin: O,
  /// Where that item stands.
  pub(crate) at: Position,
  /// What became of the stream.
  pub(crate) fate: Fate,
}

/// The wakes that a door owes. A door answers them, and its caller makes them once every lock of
/// the team's is let go. One wake needs no allocation.
#[must_use = "a wake that is owed is made once the locks are let go"]
pub(crate) struct Wakes {
  one: Option<Waker>,
  more: Vec<Waker>,
}

impl Wakes {
  /// No wake.
  pub(crate) const fn none() -> Self {
    Self {
      one: None,
      more: Vec::new(),
    }
  }

  /// Whether no wake is owed.
  pub(crate) const fn is_none(&self) -> bool {
    self.one.is_none() && self.more.is_empty()
  }

  /// `waker` is owed a wake too, after those that are owed already.
  pub(crate) fn push(&mut self, waker: Waker) {
    if self.is_none() {
      self.one = Some(waker);
    } else {
      self.more.push(waker);
    }
  }

  /// Every wake of `other` is owed too, after those that are owed already.
  pub(crate) fn join(&mut self, other: Self) {
    for waker in other.one.into_iter().chain(other.more) {
      self.push(waker);
    }
  }

  /// Wakes each, in order, and then lets each go, each under a catch: what a wake, or a waker's
  /// drop, panicked with goes into `caught`, as a `Waker`. It is called with no lock held.
  pub(crate) fn wake(self, caught: &mut Vec<Caught>) {
    for waker in self.one.iter().chain(&self.more) {
      wake_caught(waker, caught);
    }
    for waker in self.one.into_iter().chain(self.more) {
      let_go(waker, CallbackKind::Waker, caught);
    }
  }
}

/// A value of the caller's that an act lets go last, its type erased.
pub(crate) trait Goes: Send {
  /// Lets it go, under a catch: what its drop panicked with goes into `caught`. It never unwinds.
  fn go(self: Box<Self>, caught: &mut Vec<Caught>);
}

/// One value, which is let go under a catch, as a `Drop`.
pub(crate) struct One<T>(pub(crate) T);

impl<T: Send> Goes for One<T> {
  fn go(self: Box<Self>, caught: &mut Vec<Caught>) {
    let Self(value) = *self;
    let_go(value, CallbackKind::Drop, caught);
  }
}

/// Values of one kind, each of which is let go under a catch of its own, as a `Drop`.
pub(crate) struct Each<T>(pub(crate) Vec<T>);

impl<T: Send> Goes for Each<T> {
  fn go(self: Box<Self>, caught: &mut Vec<Caught>) {
    let Self(values) = *self;
    for value in values {
      let_go(value, CallbackKind::Drop, caught);
    }
  }
}

/// What an act lets go last, once every wake, reply and mark that it owes is made: values of the
/// caller's, in the order they came.
///
/// Dropped as it is, it lets each go under a catch, with nobody to tell.
#[derive(Default)]
pub(crate) struct Spent(Vec<Box<dyn Goes>>);

impl Spent {
  /// Whether it holds nothing.
  pub(crate) const fn is_empty(&self) -> bool {
    self.0.is_empty()
  }

  /// `value` goes too, after what goes already.
  pub(crate) fn push(&mut self, value: impl Goes + 'static) {
    self.0.push(Box::new(value));
  }

  /// What `other` holds goes too, after what goes already.
  pub(crate) fn join(&mut self, mut other: Self) {
    self.0.append(&mut other.0);
  }

  /// Lets each go, in order, each under a catch of its own: what one panicked with goes into
  /// `caught`.
  pub(crate) fn let_go(mut self, caught: &mut Vec<Caught>) {
    for value in mem::take(&mut self.0) {
      value.go(caught);
    }
  }
}

impl Drop for Spent {
  /// Never unwinds: each goes under a catch, with nobody to tell.
  fn drop(&mut self) {
    let mut caught = Vec::new();
    for value in mem::take(&mut self.0) {
      value.go(&mut caught);
    }
    for caught in caught {
      dispose(caught.into_payload());
    }
  }
}

/// What a run of the table's answers leaves to its runner, which does it once its own item is
/// settled and told: each stream's fate that the run completed, to be told; how many claims it
/// handed to the team's late lends, to be worked off; and what goes last. Empty, it allocates
/// nothing.
///
/// Dropped as it is, it tells nothing, and lets each origin go under a catch, with nobody to tell.
#[must_use = "its runner tells each fate, works off what was handed, and lets the rest go"]
pub(crate) struct After<O> {
  /// Each fate that is to be told.
  pub(crate) endings: Vec<Ending<O>>,
  /// How many claims were handed to the late lends.
  pub(crate) handed: usize,
  /// What goes last.
  pub(crate) spent: Spent,
}

impl<O> Default for After<O> {
  fn default() -> Self {
    Self {
      endings: Vec::new(),
      handed: 0,
      spent: Spent::default(),
    }
  }
}

impl<O> Drop for After<O> {
  /// Never unwinds: each origin goes under a catch, with nobody to tell, and then the rest does.
  fn drop(&mut self) {
    for Ending { origin, .. } in self.endings.drain(..) {
      discard(origin);
    }
  }
}

/// A stream, as the guard of one of its items reaches it: the types of its queue and its state
/// erased.
pub(crate) trait Streamed<O>: Send + Sync {
  /// The item at `at` is about to be settled as `kind`; `counts`: it names the stream's fate, as an
  /// item that came to a turn does. It is called before the claim's `settle`. Where the stream's
  /// table must hear of it, the table is told here, and what its answer leaves is the caller's.
  fn settling(
    &self,
    at: Position,
    kind: OutcomeKind,
    counts: bool,
    caught: &mut Vec<Caught>,
  ) -> After<O>;

  /// The `settled` mark of the item at `at` was told: its call returned, or panicked. Answers an
  /// origin that goes, where one does; and the stream's fate, where this mark completed it.
  fn told(&self, origin: O, at: Position, counts: bool) -> (Option<O>, Option<Ending<O>>);
}
