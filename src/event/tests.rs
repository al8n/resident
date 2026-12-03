use core::num::NonZeroUsize;

use fairlane::Moment;

use super::*;
use crate::{Generation, MemberIndex, Override, TeamOptions, Width};

fn member(index: u32) -> Member {
  Member::new(MemberIndex::new(index), Generation::new(0))
}

fn loss(label: &str, kind: LossKind, reason: &str) -> Loss {
  Loss::new(
    Utf8Bytes::from(label),
    member(2),
    kind,
    1,
    1,
    Moment::from_nanos(0),
    Utf8Bytes::from(reason),
  )
}

#[test]
fn a_loss_names_its_member_its_team_and_what_was_said() {
  let loss = loss("decode", LossKind::Panicked, "index out of bounds");
  assert_eq!(
    loss.to_string(),
    "member 2 of `decode` lost its state: its body panicked: index out of bounds"
  );
}

#[test]
fn a_loss_where_nothing_was_said_ends_with_its_kind() {
  let loss = loss("decode", LossKind::Starved, "");
  assert_eq!(
    loss.to_string(),
    "member 2 of `decode` lost its state: it was woken, and not run, past its stall timeout"
  );
}

#[test]
fn a_loss_reads_back_what_it_was_made_of() {
  let loss = Loss::new(
    Utf8Bytes::from("decode"),
    member(3),
    LossKind::Declared,
    4,
    2,
    Moment::from_nanos(7),
    Utf8Bytes::from("corrupt"),
  );
  assert_eq!(loss.member(), member(3));
  assert_eq!(loss.kind(), LossKind::Declared);
  assert_eq!(loss.consecutive_losses(), 4);
  assert_eq!(loss.in_hand(), 2);
  assert_eq!(loss.at(), Moment::from_nanos(7));
  assert_eq!(loss.reason().as_str(), "corrupt");
}

#[test]
fn two_losses_of_two_teams_differ() {
  assert_ne!(
    loss("decode", LossKind::Crashed, ""),
    loss("embed", LossKind::Crashed, "")
  );
}

#[test]
fn a_watch_reads_each_timeout_with_its_tier() {
  let options = TeamOptions::new(
    "caption",
    Width::Fixed(NonZeroUsize::MIN),
    Limit::After(Duration::from_secs(30)),
    Limit::After(Duration::from_secs(180)),
  )
  .with_stall_timeout(
    Override::Declaration,
    Limit::After(Duration::from_secs(120)),
  )
  .with_stall_timeout(Override::Document, Limit::Unlimited);
  let watch = Watch::new(
    options.stall_timeout().effective(),
    options.build_timeout().effective(),
  );
  assert_eq!(
    watch.to_string(),
    "stall timeout: unlimited (from the deployment document); build timeout: 3m (from the team \
     kind's default)"
  );
}

#[test]
fn a_stall_has_one_of_three_causes() {
  let (silence, busy) = (Duration::from_secs(9), Duration::from_secs(4));
  let in_call = Stall::in_call(member(1), silence, busy, 2);
  assert!(!in_call.is_starved());
  assert!(!in_call.is_in_poll());
  let starved = Stall::starved(member(1), silence, busy, 2);
  assert!(starved.is_starved());
  assert!(!starved.is_in_poll());
  let in_poll = Stall::in_poll(member(1), silence, busy, 2);
  assert!(!in_poll.is_starved());
  assert!(in_poll.is_in_poll());
  assert_eq!(in_poll.member(), member(1));
  assert_eq!(in_poll.silence(), silence);
  assert_eq!(in_poll.busy_duration(), busy);
  assert_eq!(in_poll.in_hand(), 2);
}
