//! Why a team refused an item, and the capacity permits through which items are sent.

use core::{convert::Infallible, fmt};

use crate::{
  Claim, Death, Displacement, Loss, Stopping, TeamLane, Unanswered,
  keyed::producer::Joined,
  policy::TeamPolicy,
  pooled::{Band, Inlet, InletPermit, Owned},
};

/// Capacity held in one lane of a team's queue, borrowed from its producer, for one send.
///
/// Dropping an unsent permit releases its unit of capacity back to the lane.
pub struct Permit<'a, I, G: Claim, L: TeamLane> {
  inlet: &'a Inlet<I, G, L, TeamPolicy<Band<L>>>,
  permit: InletPermit<'a, I, G, L, TeamPolicy<Band<L>>>,
}

impl<'a, I, G: Claim, L: TeamLane> Permit<'a, I, G, L> {
  /// Wraps a borrowed channel permit over `inlet`.
  pub(crate) const fn new(
    inlet: &'a Inlet<I, G, L, TeamPolicy<Band<L>>>,
    permit: InletPermit<'a, I, G, L, TeamPolicy<Band<L>>>,
  ) -> Self {
    Self { inlet, permit }
  }

  /// Commits `item` and its `claim` into the reserved slot. Never waits.
  ///
  /// # Errors
  ///
  /// [`Returned`], handing back `item` and `claim` unsettled, where the item's fingerprint is
  /// quarantined or the team refused the send; and where the lane reads another index than it did
  /// at the reserve, as [`Refused::Stopped`] says.
  #[expect(
    clippy::result_large_err,
    reason = "a send handed back is the cold path, and its type is the public one"
  )]
  pub fn send(self, item: I, claim: G) -> Result<(), Returned<I, G>> {
    self.inlet.send(self.permit, item, claim)
  }
}

impl<I, G: Claim, L: TeamLane> fmt::Debug for Permit<'_, I, G, L> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("Permit").finish_non_exhaustive()
  }
}

/// The team-specific owned permit behind [`OwnedPermit`].
enum OwnedKind<I, G: Claim, L: TeamLane> {
  Pooled(Owned<I, G, L, TeamPolicy<Band<L>>>),
  Keyed(Joined<I, G>),
}

/// Owned capacity held in one lane of a team's queue, for one send.
///
/// Keeps the team's input open until the send returns or the permit is dropped. Dropping an unsent
/// permit releases its unit of capacity back to the lane.
pub struct OwnedPermit<I, G: Claim, L: TeamLane> {
  kind: OwnedKind<I, G, L>,
}

impl<I, G: Claim, L: TeamLane> OwnedPermit<I, G, L> {
  /// Wraps a pooled owned channel permit.
  pub(crate) const fn new(owned: Owned<I, G, L, TeamPolicy<Band<L>>>) -> Self {
    Self {
      kind: OwnedKind::Pooled(owned),
    }
  }

  /// Wraps a keyed stream's owned permit.
  pub(crate) const fn joined(joined: Joined<I, G>) -> Self {
    Self {
      kind: OwnedKind::Keyed(joined),
    }
  }

  /// The keyed stream id this permit joined (`None` for a pooled permit).
  #[cfg(test)]
  pub(crate) fn stream_id(&self) -> Option<crate::streams::StreamId> {
    match &self.kind {
      OwnedKind::Pooled(_) => None,
      OwnedKind::Keyed(joined) => joined.stream_id(),
    }
  }

  /// Commits `item` and its `claim` into the reserved slot. Never waits.
  ///
  /// # Errors
  ///
  /// [`Returned`], handing back `item` and `claim` unsettled, where the item's fingerprint is
  /// quarantined or the team refused the send; and where the lane reads another index than it did
  /// at the reserve, as [`Refused::Stopped`] says.
  #[expect(
    clippy::result_large_err,
    reason = "a send handed back is the cold path, and its type is the public one"
  )]
  pub fn send(self, item: I, claim: G) -> Result<(), Returned<I, G>> {
    match self.kind {
      OwnedKind::Pooled(owned) => owned.send(item, claim),
      OwnedKind::Keyed(joined) => joined.send(item, claim),
    }
  }
}

impl<I, G: Claim, L: TeamLane> fmt::Debug for OwnedPermit<I, G, L> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("OwnedPermit").finish_non_exhaustive()
  }
}

/// An item and its claim, handed back with the reason the team refused them.
#[derive(vitrina::View)]
#[view(view = none, new(vis = pub(crate)), get(by = ref, const))]
pub struct Returned<I, G> {
  /// The item that was not sent.
  item: I,
  /// Its claim, unsettled.
  claim: G,
  /// Why the team refused it.
  refused: Refused,
}

impl<I, G> Returned<I, G> {
  /// The item, its claim, and why the team refused it.
  ///
  /// ```
  /// use resident::{Claim, Permit, Priority, Refused};
  ///
  /// fn send_or_keep<I, G: Claim>(
  ///   permit: Permit<'_, I, G, Priority>,
  ///   item: I,
  ///   claim: G,
  /// ) -> Option<(I, G)> {
  ///   let Err(returned) = permit.send(item, claim) else {
  ///     return None;
  ///   };
  ///   let (item, claim, refused) = returned.into_parts();
  ///   match refused {
  ///     Refused::Quarantined(_) => None,
  ///     _ => Some((item, claim)),
  ///   }
  /// }
  /// ```
  pub fn into_parts(self) -> (I, G, Refused) {
    (self.item, self.claim, self.refused)
  }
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

/// Why a team refused an item: the same words as the outcomes the item would have read.
#[derive(Debug, vitrina::View)]
#[view(view = none, unwrap, try_unwrap)]
#[non_exhaustive]
pub enum Refused {
  /// The item was displaced: its [`Displacement`] says why.
  Displaced(Displacement),
  /// The item's fingerprint was blamed before.
  Quarantined(Loss),
  /// The team died: no member is left to serve the item.
  Stranded(Death),
  /// The team is stopping. A message whose lane read another index than its permit's comes back as
  /// an aborting stop reads too, although the team goes on: the observer hears of that defect, as
  /// [`Event::Defect`](crate::Event::Defect) says.
  Stopped(Stopping),
}

impl Refused {
  /// Maps a team's refusal outcome to its public [`Refused`] reason.
  pub(crate) fn of(outcome: Unanswered<Infallible>) -> Self {
    match outcome {
      Unanswered::Stranded(death) => Self::Stranded(death),
      Unanswered::Stopped(stopping) => Self::Stopped(stopping),
      Unanswered::Displaced(displacement) => Self::Displaced(displacement),
      Unanswered::Quarantined(loss) => Self::Quarantined(loss),
      Unanswered::Blamed(_)
      | Unanswered::Faulted(_)
      | Unanswered::Forgotten
      | Unanswered::Withdrawn
      | Unanswered::Dropped => Self::Stopped(Stopping::Aborting),
    }
  }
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
#[derive(Debug, vitrina::View)]
#[view(view = none, unwrap, try_unwrap)]
#[non_exhaustive]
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
