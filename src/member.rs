//! A member's identity: its place in its team, and which state of that place; and its side of a
//! turn's doors.

use core::fmt;

mod asking;
mod doors;
mod exit;
mod hands;
mod runners;
mod steps;
mod way;

#[cfg(all(test, not(loom)))]
pub(crate) use asking::{Ask, BuildEnd, End, Lending, Outbox};
pub(crate) use asking::{CallEnd, Cleanup, FinishEnd, TAKES_PER_POLL};
#[cfg(test)]
pub(crate) use doors::MemberDoors;
pub(crate) use exit::ExitGuard;
#[cfg(all(test, not(loom)))]
pub(crate) use hands::Hands;
#[cfg(test)]
pub(crate) use hands::hand_back;
pub(crate) use hands::{Ended, Nowhere, Opened, Shares};
#[cfg(all(test, not(loom)))]
use hands::{FAULT_UNWRITTEN, Lent, Ran, SUSPECTS_FULL};
#[cfg(all(debug_assertions, not(loom)))]
pub(crate) use runners::on_member_thread;
pub(crate) use runners::{
  LaunchSlot, TaskArgs, ThreadArgs, catch_once, member_loop, task_loop, tell_caught, thread_name,
};
#[cfg(all(test, not(loom)))]
pub(crate) use steps::Loop;
#[cfg(all(test, not(loom)))]
use steps::Phase;
#[cfg(all(test, not(loom)))]
use way::change_parked_clone;
#[cfg(all(test, loom))]
pub(crate) use way::settled_mark;
#[cfg(test)]
pub(crate) use way::{DoorState, Downward, Mark};
pub(crate) use way::{Filed, Stepped};

/// A member's place in its team: from 0 to the team's width, less one.
///
/// It names a place, and outlives the states built there: a rebuilt member keeps its index, and
/// takes the next [`Generation`]. Its `Display` is the number.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct MemberIndex(u32);

impl MemberIndex {
  /// The number.
  pub(crate) const fn get(self) -> u32 {
    self.0
  }

  /// The place `index`.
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
  pub(crate) const fn new(index: MemberIndex, generation: Generation) -> Self {
    Self { index, generation }
  }
}

#[cfg(all(test, not(loom)))]
use runners::flush_outbox;
#[cfg(all(test, not(loom)))]
use way::Out;

#[cfg(all(test, not(loom)))]
mod tests;
