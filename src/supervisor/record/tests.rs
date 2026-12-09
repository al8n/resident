use super::*;
use crate::Stopping;

#[test]
fn a_departure_answers_one_reclaim_and_is_done_with() {
  let mut record = Record::new(MemberIndex::new(2), Moment::from_nanos(0));
  let outcome = Unanswered::Stopped(Stopping::Aborting);
  let mut actions = Vec::new();
  let departed = record.depart(Some(outcome.clone()), &mut actions);
  assert_eq!(departed.at(), 2);
  assert!(record.done);
  assert_eq!(
    actions,
    [Action::Reclaim {
      member: Member::new(MemberIndex::new(2), Generation::new(0)),
      outcome: Some(outcome),
    }]
  );
  record.land(departed, MemberState::Exited);
}

#[test]
fn a_reclaimed_generation_lands_in_the_state_it_left_for() {
  let mut record = Record::new(MemberIndex::new(0), Moment::from_nanos(0));
  assert_eq!(record.state(), MemberState::Building);
  let departed = record.depart(None, &mut Vec::new());
  assert_eq!(record.state(), MemberState::Building);
  record.land(departed, MemberState::Backoff);
  assert_eq!(record.state(), MemberState::Backoff);
}
