#![allow(dead_code, reason = "driven from part 1e")]
//! A member's ledger: what each claim of a turn reads, and what the suspects of one lost turn
//! share.

use crate::{
  Member,
  sync::{AtomicBool, Ordering},
};

/// What the suspects of one lost turn share: which state was lost, and whether one of them has
/// been blamed alone, which explains the loss.
pub(crate) struct LostBatch {
  member: Member,
  explained: AtomicBool,
}

impl LostBatch {
  /// The batch of `member`'s lost state.
  pub(crate) fn new(member: Member) -> Self {
    Self {
      member,
      explained: AtomicBool::new(false),
    }
  }

  /// Which state was lost.
  pub(crate) const fn member(&self) -> Member {
    self.member
  }

  /// Sets the bit. `true` where it was clear: this suspect is the first of its batch to be blamed
  /// alone.
  pub(crate) fn explain(&self) -> bool {
    !self.explained.swap(true, Ordering::AcqRel)
  }
}
