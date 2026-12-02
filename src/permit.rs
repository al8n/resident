//! Why a team refused an item.

use core::fmt;

use crate::{Death, Displacement, Loss, Stopping};

/// An item and its claim, handed back with the reason the team refused them.
pub struct Returned<I, G> {
  /// The item that was not sent.
  pub item: I,
  /// Its claim, unsettled.
  pub claim: G,
  /// Why the team refused it.
  pub refused: Refused,
}

impl<I, G> fmt::Debug for Returned<I, G> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("Returned")
      .field("refused", &self.refused)
      .finish_non_exhaustive()
  }
}

impl<I, G> fmt::Display for Returned<I, G> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt::Display::fmt(&self.refused, f)
  }
}

impl<I, G> std::error::Error for Returned<I, G> {}

/// Why a team refused an item: the same four words as the outcomes the item would have read.
#[derive(Debug)]
#[non_exhaustive]
pub enum Refused {
  /// The item was displaced: its [`Displacement`] says why.
  Displaced(Displacement),
  /// The item's fingerprint was blamed before.
  Quarantined(Loss),
  /// The team died: no member is left to serve the item.
  Stranded(Death),
  /// The team is stopping.
  Stopped(Stopping),
}

impl fmt::Display for Refused {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(match self {
      Self::Displaced(_) => "the team refused the item: it was displaced",
      Self::Quarantined(_) => "the team refused the item: its fingerprint was blamed before",
      Self::Stranded(_) => "the team refused the item: no member is left to serve it",
      Self::Stopped(_) => "the team refused the item: the team is stopping",
    })
  }
}

impl std::error::Error for Refused {}

/// Why a door that never waits took no room.
#[derive(Debug)]
pub enum TryRefused {
  /// The lane has no room now.
  Full,
  /// The team refused, as a door that waits would have been refused.
  Refused(Refused),
}

impl fmt::Display for TryRefused {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Full => f.write_str("the lane is full"),
      Self::Refused(refused) => fmt::Display::fmt(refused, f),
    }
  }
}

impl std::error::Error for TryRefused {}
