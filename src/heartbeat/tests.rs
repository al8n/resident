use super::*;

const fn run(woken: bool, in_poll: bool, polls: u64) -> Run {
  Run {
    woken,
    in_poll,
    polls,
  }
}

#[test]
fn a_standing_is_read_from_two_samples_of_one_count_or_of_two() {
  assert_eq!(
    Standing::between(run(true, false, 4), run(true, false, 4)),
    Standing::Woken
  );
  assert_eq!(
    Standing::between(run(false, true, 4), run(true, true, 4)),
    Standing::InPoll
  );
  assert_eq!(
    Standing::between(run(false, false, 4), run(false, false, 4)),
    Standing::Parked
  );
  assert_eq!(
    Standing::between(run(true, false, 4), run(true, false, 5)),
    Standing::Running
  );
}

#[test]
fn a_build_starts_working_in_no_stage_and_no_call() {
  assert_eq!(Reading::BUILD.activity, Activity::Working);
  assert!(Reading::BUILD.stage.is_none());
  assert!(!Reading::BUILD.call);
  assert!(!Reading::BUILD.door);
  assert_eq!(Reading::BUILD.count, 0);
}
