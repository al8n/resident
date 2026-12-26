use core::num::NonZeroUsize;

use fairlane::Moment;

use super::*;
use crate::{Generation, MemberIndex, Override, TeamOptions, Width};

fn member(index: u32) -> Member {
  Member::new(MemberIndex::new(index), Generation::new(0))
}

fn loss(label: &str, kind: LossKind, reason: &str) -> Loss {
  Loss::new(
    Utf8Bytes::copy_from_str(label),
    member(2),
    kind,
    1,
    Utf8Bytes::copy_from_str(reason),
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
    "member 2 of `decode` lost its state: it was woken, and not run, when its stall timeout was reached"
  );
}

#[test]
fn a_loss_reads_back_what_it_was_made_of() {
  let loss = Loss::new(
    Utf8Bytes::from("decode"),
    member(3),
    LossKind::Declared,
    2,
    Utf8Bytes::from("corrupt"),
  );
  assert_eq!(loss.member(), member(3));
  assert_eq!(loss.kind(), LossKind::Declared);
  assert_eq!(loss.in_hand(), 2);
  assert_eq!(loss.reason().as_str(), "corrupt");
}

#[test]
fn a_loss_report_reads_back_its_loss_its_count_and_its_moment() {
  let loss = loss("decode", LossKind::Panicked, "index out of bounds");
  let report = LossReport::new(loss.clone(), 4, Moment::from_nanos(7));
  assert_eq!(report.loss(), &loss);
  assert_eq!(report.consecutive_losses(), 4);
  assert_eq!(report.at(), Moment::from_nanos(7));
}

#[test]
fn a_retirement_and_a_death_read_back_their_causes() {
  let retirement = Retirement::new(member(1), RetirementCause::Never(Utf8Bytes::from("gone")));
  assert_eq!(retirement.member(), member(1));
  assert_eq!(
    retirement.cause(),
    &RetirementCause::Never(Utf8Bytes::from("gone"))
  );

  let death = Death::new(member(1), DeathCause::Retired(retirement.clone()));
  assert_eq!(death.member(), member(1));
  assert_eq!(death.cause(), &DeathCause::Retired(retirement));

  let stall = Stall::in_call(member(0), Duration::from_secs(3), Duration::from_secs(3), 0);
  let death = Death::new(member(0), DeathCause::OutOfService(stall.clone()));
  assert_eq!(death.cause(), &DeathCause::OutOfService(stall));
}

#[test]
fn a_callback_panic_names_the_call_that_panicked() {
  let panic = CallbackPanic::new(CallbackKind::IsWithdrawn, Utf8Bytes::from("poisoned"));
  assert_eq!(panic.call(), CallbackKind::IsWithdrawn);
  assert_eq!(panic.reason().as_str(), "poisoned");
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
fn a_stall_has_one_of_four_causes() {
  let (silence, busy) = (Duration::from_secs(9), Duration::from_secs(4));
  let in_call = Stall::in_call(member(1), silence, busy, 2);
  assert!(!in_call.is_starved());
  assert!(!in_call.is_in_poll());
  assert!(!in_call.is_busy());
  let starved = Stall::starved(member(1), silence, busy, 2);
  assert!(starved.is_starved());
  assert!(!starved.is_in_poll());
  assert!(!starved.is_busy());
  let in_poll = Stall::in_poll(member(1), silence, busy, 2);
  assert!(!in_poll.is_starved());
  assert!(in_poll.is_in_poll());
  assert!(!in_poll.is_busy());
  let turn = Stall::busy(member(1), silence, busy, 2);
  assert!(turn.is_busy());
  assert!(!turn.is_starved());
  assert!(!turn.is_in_poll());
  assert_eq!(in_poll.member(), member(1));
  assert_eq!(in_poll.silence(), silence);
  assert_eq!(in_poll.busy_duration(), busy);
  assert_eq!(in_poll.in_hand(), 2);
}

#[test]
fn a_caught_panic_reads_its_message_and_its_call() {
  let caught = CallbackPanic::caught(CallbackKind::Settle, Box::new("a static message"));
  assert_eq!(caught.call(), CallbackKind::Settle);
  assert_eq!(caught.reason().as_str(), "a static message");

  let owned = String::from("an owned message");
  let caught = CallbackPanic::caught(CallbackKind::Drop, Box::new(owned));
  assert_eq!(caught.call(), CallbackKind::Drop);
  assert_eq!(caught.reason().as_str(), "an owned message");

  let caught = CallbackPanic::caught(CallbackKind::Waker, Box::new(7_u32));
  assert_eq!(caught.call(), CallbackKind::Waker);
  assert_eq!(caught.reason().as_str(), "");
}

/// An observer that keeps each event it hears, and then panics.
#[derive(Default)]
struct Panics(std::sync::Mutex<Vec<Event>>);

impl Observer for Panics {
  fn observe(&self, event: &Event) {
    self.0.lock().unwrap().push(event.clone());
    panic!("an observer that panics");
  }
}

#[test]
fn an_observer_that_panics_is_told_once() {
  let observer = Panics::default();
  let event = Event::Detached(member(1));
  let told = std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| tell(&observer, &event)));
  assert!(told.is_ok());
  let heard = observer.0.lock().unwrap().clone();
  assert_eq!(
    heard,
    [
      event,
      Event::CallbackPanicked(CallbackPanic::new(
        CallbackKind::Observe,
        Utf8Bytes::from("an observer that panics")
      )),
    ]
  );
}
