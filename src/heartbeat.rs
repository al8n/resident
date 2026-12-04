#![allow(dead_code, reason = "driven from part 1e")]
//! What one sample reads of a member: its heartbeat, its run word, and where it stood. The cells
//! that publish them are a later part's.

use fairlane::Moment;

use crate::{Activity, Generation, Member, ledger::Stage};

/// What one reading of a member's heartbeat says.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct Reading {
  /// What the member is doing.
  pub(crate) activity: Activity,
  /// The stage it names: in a call, and through the drop of a state that stage lost.
  pub(crate) stage: Option<Stage>,
  /// Whether a call into the body is running.
  pub(crate) call: bool,
  /// Whether a door is open. The stall watch reads it for one thing: whom a fence blames. The
  /// pass-on of what a member's waits had parked reads the cells' own word, `Sample::parked`.
  pub(crate) door: bool,
  /// Its count of progress.
  pub(crate) count: u64,
}

impl Reading {
  /// What a build's word starts as: `Working`, in no stage, in no call, with a count of zero.
  pub(crate) const BUILD: Self = Self {
    activity: Activity::Working,
    stage: None,
    call: false,
    door: false,
    count: 0,
  };
}

/// What one reading of a generation's run word says.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct Run {
  /// Whether the member was woken, and has not begun a poll since.
  pub(crate) woken: bool,
  /// Whether the member is inside a poll.
  pub(crate) in_poll: bool,
  /// Its count of polls.
  pub(crate) polls: u64,
}

/// The last reading of one generation's heartbeat, and when it was first seen.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Seen {
  /// The generation whose word was read.
  pub(crate) generation: Generation,
  /// What the word read.
  pub(crate) heartbeat: Reading,
  /// When a sample first read it.
  pub(crate) at: Moment,
}

/// What one sample read of one member.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Sample {
  /// The generation whose words were read.
  pub(crate) member: Member,
  /// Its heartbeat.
  pub(crate) heartbeat: Reading,
  /// Its run word.
  pub(crate) run: Run,
  /// Whether a door's wait is parked in one of its cells: the downstream cell's word, or a reserve
  /// in its request cell, also one that a let-go door left there.
  pub(crate) parked: bool,
  /// Its count of turns.
  pub(crate) turns: u64,
  /// What its claims held.
  pub(crate) in_hand: usize,
}

/// Where a member stood through a proof's last sample period, by its run word.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Standing {
  /// Woken, and not run: no poll began.
  Woken,
  /// Inside one poll that did not return.
  InPoll,
  /// Parked: neither woken nor inside a poll.
  Parked,
  /// Running: a poll began within the period.
  Running,
}

impl Standing {
  /// Where a member stood between two readings of its run word, one period apart. On one count of
  /// polls: woken and outside a poll at both is `Woken`; inside a poll at both is `InPoll`; any
  /// other marks are `Parked`. On another count it is `Running`.
  pub(crate) const fn between(before: Run, after: Run) -> Self {
    if before.polls != after.polls {
      Self::Running
    } else if before.in_poll && after.in_poll {
      Self::InPoll
    } else if before.woken && !before.in_poll && after.woken && !after.in_poll {
      Self::Woken
    } else {
      Self::Parked
    }
  }
}

#[cfg(test)]
mod tests;
