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
  let working = Reading {
    activity: Activity::Working,
    stage: None,
    call: false,
    door: false,
    count: 0,
  };
  assert_eq!(Reading::BUILD, working);
}

#[test]
fn every_reading_keeps_its_word() {
  let activities = [
    Activity::Idle,
    Activity::Working,
    Activity::Emitting,
    Activity::Requesting,
  ];
  let stages = [
    None,
    Some(Stage::Work),
    Some(Stage::Prepare),
    Some(Stage::Advance),
  ];
  for activity in activities {
    for stage in stages {
      for call in [false, true] {
        for door in [false, true] {
          for count in [0, 1, (1 << 57) - 1] {
            let read = Reading {
              activity,
              stage,
              call,
              door,
              count,
            };
            assert_eq!(reading(word(read)), read);
            assert_eq!(
              reading(word(read) | MARK),
              read,
              "the mark is no part of a reading"
            );
          }
        }
      }
    }
  }
}

#[test]
fn a_write_moves_the_count_from_the_word_its_member_kept() {
  let heartbeat = Heartbeat::new();
  let beat = Beat::new();
  assert_eq!(heartbeat.read(), Reading::BUILD);
  assert_eq!(beat.reading(), Reading::BUILD);

  assert_eq!(
    heartbeat.set(&beat, Activity::Emitting, Some(Stage::Work), true, true),
    Ok(())
  );
  let emitting = Reading {
    activity: Activity::Emitting,
    stage: Some(Stage::Work),
    call: true,
    door: true,
    count: 1,
  };
  assert_eq!(heartbeat.read(), emitting);
  assert_eq!(beat.reading(), emitting);

  assert_eq!(heartbeat.progress(&beat), Ok(()));
  let progressed = Reading {
    count: 2,
    ..emitting
  };
  assert_eq!(heartbeat.read(), progressed);
  assert_eq!(beat.reading(), progressed);
  assert!(!heartbeat.is_fenced());

  // A fence from a word that no longer stands fails.
  assert!(!heartbeat.fence(emitting));
  assert!(heartbeat.fence(progressed));
  assert!(heartbeat.is_fenced());
  assert_eq!(heartbeat.read(), progressed);
}

#[test]
fn r17_a_write_that_meets_the_fence_writes_nothing() {
  let heartbeat = Heartbeat::new();
  let beat = Beat::new();
  assert!(heartbeat.fence(Reading::BUILD));
  assert!(heartbeat.is_fenced());

  assert_eq!(
    heartbeat.set(&beat, Activity::Idle, None, false, false),
    Err(Fenced)
  );
  assert_eq!(heartbeat.progress(&beat), Err(Fenced));
  assert_eq!(heartbeat.read(), Reading::BUILD);
  assert_eq!(beat.reading(), Reading::BUILD);
  // The mark is never cleared, and a second fence finds it.
  assert!(!heartbeat.fence(Reading::BUILD));
  assert!(heartbeat.is_fenced());
}

#[test]
fn r25_a_poll_clears_the_woken_mark_before_it_looks() {
  let word = RunWord::new();
  assert_eq!(word.read(), run(false, false, 0));
  word.wake();
  assert!(word.is_woken());
  word.enter();
  assert_eq!(word.read(), run(false, true, 1));
  assert!(!word.is_woken());

  // A wake that lands inside the poll asks for the member's next poll: its end leaves the mark.
  word.wake();
  word.leave();
  assert_eq!(word.read(), run(true, false, 1));
  assert!(word.is_woken());
}
