#![allow(dead_code, reason = "team record shared by driver and handles")]
//! What the supervisor keeps of one member, and the doors through which its state is written: a
//! state leaves service only through its generation's reclaim.

use core::{convert::Infallible, time::Duration};

use fairlane::Moment;

use super::{Action, ConsecutiveLosses, Judged, Watching};
use crate::{Generation, Member, MemberIndex, MemberState, Unanswered};

/// What the supervisor keeps of one member.
#[derive(Debug, Clone)]
pub(super) struct Record {
  pub(super) index: MemberIndex,
  /// Where the member stands: written through the doors below, and read through `state`.
  state: MemberState,
  pub(super) generation: Generation,
  /// Whether the supervisor has done with this generation: it has taken its end.
  pub(super) done: bool,
  pub(super) losses: ConsecutiveLosses,
  /// When this generation's build began.
  pub(super) spawned: Moment,
  /// At the launch: when this generation reported that its state stands.
  pub(super) built: Option<Moment>,
  /// The build timeout this generation's build was spawned with; `Duration::MAX` where it had
  /// none. A fence at it waits as long again for a task that never yields.
  pub(super) build_limit: Duration,
  /// What the last sample of this generation read in its claims; 0 where none was read.
  pub(super) in_hand: usize,
  /// What the samples of the generation it is at have read.
  pub(super) watch: Watching,
  /// What a fence that won decided, until this generation's end.
  pub(super) judged: Option<Judged>,
}

/// The proof that a generation's reclaim was answered. A state that has left service is written
/// with it, and with nothing else.
#[must_use = "a generation that was reclaimed is given the state it left for"]
pub(super) struct Departed(usize);

impl Departed {
  /// The member's place.
  pub(super) const fn at(&self) -> usize {
    self.0
  }
}

impl Record {
  /// The record of the member at `index`, whose first generation starts to build at `now`.
  pub(super) fn new(index: MemberIndex, now: Moment) -> Self {
    Self {
      index,
      state: MemberState::Building,
      generation: Generation::new(0),
      done: false,
      losses: ConsecutiveLosses::new(),
      spawned: now,
      built: None,
      build_limit: Duration::MAX,
      in_hand: 0,
      watch: Watching::default(),
      judged: None,
    }
  }

  /// The member, at its generation.
  pub(super) const fn member(&self) -> Member {
    Member::new(self.index, self.generation)
  }

  /// Where the member stands.
  pub(super) const fn state(&self) -> MemberState {
    self.state
  }

  /// Writes a state of the kind it has: in service to in service, or out of it to out of it.
  pub(super) fn stay(&mut self, state: MemberState) {
    debug_assert_eq!(
      in_service(self.state),
      in_service(state),
      "a state leaves service only through its reclaim, and comes back only through a rebuild"
    );
    self.state = state;
  }

  /// The member's next generation starts to build: the one way back into service.
  pub(super) fn rebuild(&mut self, generation: Generation, now: Moment) {
    debug_assert!(
      !in_service(self.state),
      "a generation is built again only once the one before it has left service"
    );
    self.generation = generation;
    self.done = false;
    self.state = MemberState::Building;
    self.spawned = now;
    self.built = None;
    self.in_hand = 0;
    self.judged = None;
  }

  /// The generation leaves service. Its reclaim is answered here, and nowhere else: every cell of
  /// the generation is closed, `outcome` settles what its claims hold, and the supervisor has done
  /// with it.
  pub(super) fn depart(
    &mut self,
    outcome: Option<Unanswered<Infallible>>,
    actions: &mut Vec<Action>,
  ) -> Departed {
    self.done = true;
    actions.push(Action::Reclaim {
      member: self.member(),
      outcome,
    });
    Departed(self.index.get() as usize)
  }

  /// The state that a reclaimed generation left for.
  pub(super) fn land(&mut self, departed: Departed, state: MemberState) {
    debug_assert_eq!(
      departed.at(),
      self.index.get() as usize,
      "a generation lands with the proof of its own reclaim"
    );
    debug_assert!(!in_service(state), "a reclaimed generation leaves service");
    self.state = state;
  }
}

/// Whether a member in `state` is in service: its generation's cells are open.
const fn in_service(state: MemberState) -> bool {
  matches!(
    state,
    MemberState::Building | MemberState::Serving | MemberState::Leaving
  )
}

#[cfg(test)]
mod tests;
