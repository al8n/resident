//! A member's identity: its place in its team, and which state of that place; and its side of a
//! turn's doors.

use core::{any::Any, cell::RefCell, fmt, mem, panic::AssertUnwindSafe};
use std::panic::catch_unwind;

use crate::{
  AlreadySettled, CallbackKind, Claim, Outcome,
  claim::Claims,
  ledger::{Input, Ledger},
  work::Doors,
};

/// A member's place in its team: from 0 to the team's width, less one.
///
/// It names a place, and outlives the states built there: a rebuilt member keeps its index, and
/// takes the next [`Generation`]. Its `Display` is the number.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct MemberIndex(u32);

impl MemberIndex {
  /// The number.
  #[allow(dead_code, reason = "driven from part 1e")]
  pub(crate) const fn get(self) -> u32 {
    self.0
  }

  /// The place `index`.
  #[allow(dead_code, reason = "called from the supervisor, which part 1e drives")]
  pub(crate) const fn new(index: u32) -> Self {
    Self(index)
  }
}

impl fmt::Display for MemberIndex {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt::Display::fmt(&self.0, f)
  }
}

/// Which state of a member's place: 0 for the state built at the launch, and one more at each
/// rebuild.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Generation(u64);

impl Generation {
  /// The number: 0 at the launch, and one more at each rebuild.
  pub const fn get(self) -> u64 {
    self.0
  }

  /// Whether this is the state built at the launch, and not a rebuild.
  pub const fn is_first(self) -> bool {
    self.0 == 0
  }

  /// The generation `generation`.
  #[allow(dead_code, reason = "called from the supervisor, which part 1e drives")]
  pub(crate) const fn new(generation: u64) -> Self {
    Self(generation)
  }
}

/// One state of one member: its place in the team, and which state of that place.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Member {
  index: MemberIndex,
  generation: Generation,
}

impl Member {
  /// The member's place in its team.
  pub const fn index(&self) -> MemberIndex {
    self.index
  }

  /// Which state of that place: 0 at the launch, and one more at each rebuild.
  pub const fn generation(&self) -> Generation {
    self.generation
  }

  /// The state `generation` of the place `index`.
  #[allow(dead_code, reason = "called from the supervisor, which part 1e drives")]
  pub(crate) const fn new(index: MemberIndex, generation: Generation) -> Self {
    Self { index, generation }
  }
}

/// One caught panic of a caller's own call, with the call's name.
#[allow(dead_code, reason = "driven from step 2")]
pub(crate) struct Caught {
  /// The call that panicked.
  pub(crate) call: CallbackKind,
  /// What it panicked with.
  pub(crate) payload: Box<dyn Any + Send>,
}

/// A member's side of a turn's doors: its ledger, its claims, and what a caller's `settle` or
/// `is_withdrawn` panicked with at those doors.
#[allow(dead_code, reason = "driven from part 1e")]
pub(crate) struct MemberDoors<'t, G: Claim> {
  ledger: &'t mut Ledger,
  claims: &'t Claims<G>,
  /// What a caller's `settle` or `is_withdrawn` panicked with, at these doors, each under the name
  /// of its call. It is the member's own, and shared with nobody: `is_withdrawn` has `&self`.
  caught: RefCell<Vec<Caught>>,
}

#[allow(dead_code, reason = "driven from part 1e")]
impl<'t, G: Claim> MemberDoors<'t, G> {
  /// The doors of one turn of `ledger`'s, over `claims`.
  pub(crate) fn new(ledger: &'t mut Ledger, claims: &'t Claims<G>) -> Self {
    Self {
      ledger,
      claims,
      caught: RefCell::new(Vec::new()),
    }
  }

  /// Takes out what a caller's code panicked with at these doors, each with the name of its call,
  /// for whoever tells the observer.
  pub(crate) fn caught(&mut self) -> Vec<Caught> {
    mem::take(self.caught.get_mut())
  }
}

impl<O, G: Claim> Doors<O, G::Answer> for MemberDoors<'_, G> {
  fn is_answered(&self, at: usize) -> bool {
    !self.claims.holds(at)
  }

  /// A caller's `is_withdrawn` that panics reads `false`, and its payload is kept under that
  /// call's name: no code of a claim's unwinds a body. A withdrawal reads `true` only where the
  /// claim is still unsettled after the reading: a settlement by the supervisor during the reading
  /// comes first, and a `settle` that the reading made, where its claim came back to a closed cell,
  /// is kept under its own name.
  fn is_withdrawn(&self, at: usize) -> bool {
    let mut settled = Vec::new();
    let read = catch_unwind(AssertUnwindSafe(|| {
      self.claims.read(at, &mut settled, G::is_withdrawn)
    }));
    let mut caught = self.caught.borrow_mut();
    caught.extend(settled.into_iter().map(|payload| Caught {
      call: CallbackKind::Settle,
      payload,
    }));
    match read {
      Ok(withdrawn) => withdrawn == Some(true) && self.claims.holds(at),
      Err(panic) => {
        caught.push(Caught {
          call: CallbackKind::IsWithdrawn,
          payload: panic,
        });
        false
      }
    }
  }

  /// ONE take: looking first and taking afterwards would leave room for the supervisor to settle
  /// the claim in between, and both would then say that they settled it.
  fn answer(&mut self, at: usize, answer: G::Answer) -> Result<(), AlreadySettled<G::Answer>> {
    let Some(claim) = self.claims.take(at) else {
      return Err(AlreadySettled::new(answer));
    };
    if let Err(panic) = claim.settle(Outcome::Answered(answer)) {
      self.caught.get_mut().push(Caught {
        call: CallbackKind::Settle,
        payload: panic,
      });
    }
    // Empty, and so with nothing allocated: an answer calls for nothing.
    let mut recorded = Vec::new();
    self.ledger.handle(Input::Answered(at), &mut recorded);
    debug_assert!(
      recorded.is_empty(),
      "an answer is recorded, and calls for nothing"
    );
    Ok(())
  }
}

#[cfg(test)]
mod tests;
