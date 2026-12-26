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

/// The channel asks a policy once whether it reads stamps, and records none where the answer is
/// no: the team's policy answers what the two rules it wraps answer.
#[test]
fn a_teams_policy_needs_the_stamps_its_rules_read() {
  let policy = TeamPolicy::<Priority>::new(TeamClock::monotonic(), |_| None, |_| None);
  assert_eq!(policy.needs_stamp(), policy.0.needs_stamp());
  assert!(policy.needs_stamp());
}
