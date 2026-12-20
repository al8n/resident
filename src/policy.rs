#![allow(
  dead_code,
  reason = "used by the pooled team's channel and live options"
)]
//! The team's lane policy, over a clock it chooses: monotonic in production, and manual under
//! `test-util`.

use core::{num::NonZeroU32, time::Duration};

use fairlane::{
  Clock, DEFAULT_MAX_WAIT, DEFAULT_PASS_LIMIT, Elapsed, FirstOf, Lane, LaneView, Moment, Monotonic,
  PassLimit, Policy,
};
use typenum::Unsigned;

use crate::sync::Arc;

/// The clock a team's policy reads: monotonic everywhere, or a manual clock handed in by a test.
#[derive(Debug, Clone)]
pub(crate) enum TeamClock {
  /// The machine's monotonic clock, started with the team.
  Monotonic(Monotonic),
  /// A manual clock controlled by a test.
  #[cfg(feature = "test-util")]
  Manual(fairlane::ManualClock),
}

impl TeamClock {
  /// A monotonic clock whose moment zero is now.
  pub(crate) fn monotonic() -> Self {
    Self::Monotonic(Monotonic::new())
  }

  /// A clock backed by `clock`.
  #[cfg(feature = "test-util")]
  pub(crate) const fn manual(clock: fairlane::ManualClock) -> Self {
    Self::Manual(clock)
  }
}

impl Default for TeamClock {
  fn default() -> Self {
    Self::monotonic()
  }
}

impl Clock for TeamClock {
  #[inline]
  fn now(&self) -> Moment {
    match self {
      Self::Monotonic(clock) => clock.now(),
      #[cfg(feature = "test-util")]
      Self::Manual(clock) => clock.now(),
    }
  }
}

/// The inner pair of starvation rules for a team's channel.
type Inner<L> = FirstOf<PassLimit<L>, Elapsed<L, TeamClock>>;

/// A team's starvation policy over its lanes: pass limit first, then elapsed wait over a
/// [`TeamClock`].
///
/// Cloning shares the live settings with the team's channel without holding a channel sender.
#[derive(Debug)]
pub(crate) struct TeamPolicy<L: Lane>(Arc<Inner<L>>);

impl<L: Lane> Clone for TeamPolicy<L> {
  fn clone(&self) -> Self {
    Self(Arc::clone(&self.0))
  }
}

impl<L: Lane> TeamPolicy<L> {
  /// Builds the policy over `clock`, configuring each lane's pass limit and longest wait.
  pub(crate) fn new(
    clock: TeamClock,
    mut pass_limit: impl FnMut(L) -> Option<NonZeroU32>,
    mut max_wait: impl FnMut(L) -> Option<Duration>,
  ) -> Self {
    let passes = PassLimit::new(DEFAULT_PASS_LIMIT);
    let elapsed = Elapsed::with_clock(DEFAULT_MAX_WAIT, clock);
    for index in 0..L::N::USIZE {
      if let Some(lane) = L::from_index(index) {
        passes.set_limit(lane, pass_limit(lane));
        elapsed.set_max_wait(lane, max_wait(lane));
      }
    }
    Self(Arc::new(FirstOf::new(passes, elapsed)))
  }

  /// Replaces `lane`'s pass limit, live.
  pub(crate) fn set_pass_limit(&self, lane: L, limit: Option<NonZeroU32>) {
    self.0.first().set_limit(lane, limit);
  }

  /// Replaces `lane`'s longest wait, live.
  pub(crate) fn set_max_wait(&self, lane: L, max_wait: Option<Duration>) {
    self.0.second().set_max_wait(lane, max_wait);
  }

  /// `lane`'s current pass limit.
  #[cfg(all(test, not(loom)))]
  pub(crate) fn pass_limit(&self, lane: L) -> Option<NonZeroU32> {
    self.0.first().limit(lane)
  }

  /// `lane`'s current longest wait.
  #[cfg(all(test, not(loom)))]
  pub(crate) fn max_wait(&self, lane: L) -> Option<Duration> {
    self.0.second().max_wait(lane)
  }
}

impl<L: Lane> Policy<L> for TeamPolicy<L> {
  type Stamp = <Inner<L> as Policy<L>>::Stamp;

  #[inline]
  fn stamp(&self) -> Self::Stamp {
    self.0.stamp()
  }

  #[inline]
  fn owed(&self, view: &LaneView<L, Self::Stamp>) -> Option<L> {
    self.0.owed(view)
  }
}

#[cfg(all(test, not(loom)))]
mod tests {
  use core::{num::NonZeroU32, time::Duration};

  use fairlane::{LaneView, Policy};

  use super::{TeamClock, TeamPolicy};
  use crate::Priority;

  #[test]
  fn live_settings_change_shared_clones() {
    let policy = TeamPolicy::<Priority>::new(
      TeamClock::monotonic(),
      |_| NonZeroU32::new(4),
      |_| Some(Duration::from_secs(5)),
    );
    let handle = policy.clone();
    assert_eq!(policy.pass_limit(Priority::Batch), NonZeroU32::new(4));
    assert_eq!(
      policy.max_wait(Priority::Batch),
      Some(Duration::from_secs(5))
    );

    handle.set_pass_limit(Priority::Batch, None);
    handle.set_max_wait(Priority::Batch, Some(Duration::from_millis(250)));

    assert_eq!(policy.pass_limit(Priority::Batch), None);
    assert_eq!(
      policy.max_wait(Priority::Batch),
      Some(Duration::from_millis(250))
    );
  }

  #[test]
  fn pass_limit_marks_a_passed_over_lane_owed() {
    let policy = TeamPolicy::<Priority>::new(
      TeamClock::monotonic(),
      |lane| match lane {
        Priority::Interactive => None,
        Priority::Batch => NonZeroU32::new(2),
      },
      |_| None,
    );
    let now = policy.stamp();
    let view = LaneView::new(now)
      .with_lane(Priority::Interactive, 1, Some(now), 0)
      .with_lane(Priority::Batch, 1, Some(now), 2);
    assert_eq!(policy.owed(&view), Some(Priority::Batch));
  }

  #[cfg(feature = "test-util")]
  #[test]
  fn manual_clock_drives_elapsed_wait() {
    let clock = fairlane::ManualClock::new();
    let policy = TeamPolicy::<Priority>::new(
      TeamClock::manual(clock.clone()),
      |_| None,
      |lane| match lane {
        Priority::Interactive => None,
        Priority::Batch => Some(Duration::from_secs(2)),
      },
    );
    let committed = policy.stamp();
    clock.advance(Duration::from_secs(2));
    let at_limit = policy.stamp();
    let view = LaneView::new(at_limit)
      .with_lane(Priority::Interactive, 1, Some(at_limit), 0)
      .with_lane(Priority::Batch, 1, Some(committed), 0);
    assert_eq!(policy.owed(&view), None);

    clock.advance(Duration::from_nanos(1));
    let overdue = policy.stamp();
    let view = LaneView::new(overdue)
      .with_lane(Priority::Interactive, 1, Some(overdue), 0)
      .with_lane(Priority::Batch, 1, Some(committed), 0);
    assert_eq!(policy.owed(&view), Some(Priority::Batch));
  }
}
