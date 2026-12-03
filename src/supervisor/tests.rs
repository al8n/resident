use super::*;

const fn generation(number: u64) -> Generation {
  Generation::new(number)
}

#[test]
fn a_loss_adds_one_to_its_stage_or_to_no_stage() {
  let mut losses = ConsecutiveLosses::new();
  losses.add(Some(Stage::Advance));
  assert_eq!(losses.total(), 1);
  losses.add(Some(Stage::Advance));
  assert_eq!(losses.total(), 2);
  losses.add(None);
  assert_eq!(losses.total(), 3);
}

#[test]
fn the_total_is_the_largest_stage_count_and_the_losses_in_no_stage() {
  let mut losses = ConsecutiveLosses::new();
  losses.add(Some(Stage::Prepare));
  losses.add(Some(Stage::Prepare));
  losses.add(Some(Stage::Advance));
  losses.add(None);
  assert_eq!(losses.total(), 3);
}

#[test]
fn an_ok_clears_its_own_stage_and_no_stage_but_no_other() {
  let mut losses = ConsecutiveLosses::new();
  losses.add(Some(Stage::Advance));
  losses.add(Some(Stage::Advance));
  losses.add(Some(Stage::Prepare));
  losses.add(None);
  losses.clear(Stage::Prepare, generation(2));
  assert_eq!(losses.total(), 2);
  losses.clear(Stage::Advance, generation(2));
  assert_eq!(losses.total(), 0);
}

#[test]
fn an_explained_loss_leaves_the_count_for_work_unless_a_later_ok_took_it_out() {
  let mut losses = ConsecutiveLosses::new();
  losses.add(Some(Stage::Work));
  losses.explain(generation(0));
  assert_eq!(losses.total(), 0);
  losses.explain(generation(0));
  assert_eq!(losses.total(), 0);

  losses.add(Some(Stage::Work));
  losses.clear(Stage::Work, generation(3));
  losses.add(Some(Stage::Work));
  losses.explain(generation(2));
  assert_eq!(losses.total(), 1);
  losses.explain(generation(3));
  assert_eq!(losses.total(), 0);
}

#[test]
fn a_forgiven_loss_is_its_generations_alone_and_is_forgiven_once() {
  let mut losses = ConsecutiveLosses::new();
  assert!(!losses.is_forgiven(generation(1)));
  losses.forgive(generation(1));
  assert!(!losses.is_forgiven(generation(2)));
  assert!(losses.is_forgiven(generation(1)));
  assert!(!losses.is_forgiven(generation(1)));
}

#[test]
fn the_delay_doubles_from_the_second_loss_up_to_its_maximum() {
  let (backoff, max_backoff) = (Duration::from_secs(1), Duration::from_secs(60));
  let delays = [0, 1, 2, 3, 4, 7, 8].map(|count| delay(count, backoff, max_backoff));
  assert_eq!(delays, [0, 0, 1, 2, 4, 32, 60].map(Duration::from_secs));
}

#[test]
fn the_delay_saturates() {
  assert_eq!(delay(u32::MAX, Duration::MAX, Duration::MAX), Duration::MAX);
  assert_eq!(
    delay(u32::MAX, Duration::from_secs(1), Duration::from_secs(60)),
    Duration::from_secs(60)
  );
}
