//! A member's identity: its place in its team, and which state of that place.

use core::fmt;

/// A member's place in its team: from 0 to the team's width, less one.
///
/// It names a place, and outlives the states built there: a rebuilt member keeps its index, and
/// takes the next [`Generation`]. Its `Display` is the number.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct MemberIndex(u32);

impl MemberIndex {
  /// The place `index`.
  #[allow(dead_code, reason = "used from part 1c")]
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
  #[allow(dead_code, reason = "used from part 1c")]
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
  #[allow(dead_code, reason = "used from part 1c")]
  pub(crate) const fn new(index: MemberIndex, generation: Generation) -> Self {
    Self { index, generation }
  }
}

#[cfg(test)]
mod tests;
