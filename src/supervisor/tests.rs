use core::num::NonZeroUsize;

use super::*;
use crate::{DEFAULT_BACKOFF, DEFAULT_MAX_BACKOFF, Override, Width, ledger::TurnKind};

const LABEL: &str = "decode";

const fn secs(seconds: u64) -> Moment {
  Moment::from_nanos(seconds * 1_000_000_000)
}

const fn member(index: u32, generation: u64) -> Member {
  Member::new(MemberIndex::new(index), Generation::new(generation))
}

/// A team with a stall timeout of a minute, no build timeout, and the other defaults.
fn team() -> TeamOptions {
  TeamOptions::new(
    LABEL,
    Width::Fixed(NonZeroUsize::MIN),
    Limit::After(Duration::from_secs(60)),
    Limit::Unlimited,
  )
}

fn width(members: usize) -> NonZeroUsize {
  NonZeroUsize::new(members).expect("a team has a member")
}

/// A team of `members`, launched at 0 s, every member built at 1 s: it runs.
fn running(team: &TeamOptions, members: usize, kind: MemberKind) -> Supervisor {
  let (mut supervisor, _) = Supervisor::launch(team, width(members), kind, secs(0));
  for index in 0..members {
    supervisor.handle(secs(1), built(member(index as u32, 0)));
  }
  assert_eq!(supervisor.phase(), Phase::Running);
  supervisor
}

/// The same team, whose member 0 lost its first state at 5 s, and whose rebuild began then.
fn rebuilding(members: usize) -> Supervisor {
  let mut supervisor = running(&team(), members, MemberKind::Task);
  supervisor.handle(secs(5), lost(member(0, 0), TurnKind::Fresh, 1, None));
  supervisor.handle(secs(5), fired(Timer::Rebuild(MemberIndex::new(0))));
  assert_eq!(supervisor.state(MemberIndex::new(0)), MemberState::Building);
  supervisor
}

/// Builds the next generation of the member at `index`: its backoff ends at `now`, and the build
/// stands. It answers that generation.
fn rebuilt(supervisor: &mut Supervisor, index: u32, now: Moment) -> Member {
  supervisor.handle(now, fired(Timer::Rebuild(MemberIndex::new(index))));
  let next = member(index, supervisor.generation(MemberIndex::new(index)).get());
  supervisor.handle(now, built(next));
  assert_eq!(
    supervisor.state(MemberIndex::new(index)),
    MemberState::Serving
  );
  next
}

const fn built(member: Member) -> Input {
  Input::Fact(Fact::Built(member))
}

const fn fired(timer: Timer) -> Input {
  Input::Fired(timer)
}

/// A turn of `member`'s lost by a panic, with `left` claims in hand.
fn lost(member: Member, turn: TurnKind, left: usize, explains: Option<Member>) -> Input {
  Input::Fact(Fact::Lost {
    member,
    kind: LossKind::Panicked,
    turn,
    left,
    blamed: false,
    explains,
    reason: Utf8Bytes::from("oops"),
  })
}

fn unbuilt(member: Member, unbuilt: Result<Unbuilt<Utf8Bytes>, Utf8Bytes>) -> Input {
  Input::Fact(Fact::Unbuilt(member, unbuilt))
}

fn loss(member: Member, kind: LossKind, in_hand: usize, reason: &str) -> Loss {
  Loss::new(
    Utf8Bytes::from(LABEL),
    member,
    kind,
    in_hand,
    Utf8Bytes::from(reason),
  )
}

/// The loss that `lost` makes.
fn panicked(member: Member, in_hand: usize) -> Loss {
  loss(member, LossKind::Panicked, in_hand, "oops")
}

fn reclaimed(loss: &Loss) -> Action {
  Action::Reclaim {
    member: loss.member(),
    outcome: Some(Unanswered::Displaced(Displacement::Lost(loss.clone()))),
  }
}

const fn never_enlisted(member: Member) -> Action {
  Action::Reclaim {
    member,
    outcome: None,
  }
}

fn told_lost(loss: Loss, count: u32, at: Moment) -> Action {
  Action::Tell(Event::Lost(LossReport::new(loss, count, at)))
}

const fn retired(member: Member, cause: RetirementCause) -> Retirement {
  Retirement::new(member, cause)
}

fn told_retired(retirement: &Retirement) -> Action {
  Action::Tell(Event::Retired(retirement.clone()))
}

/// Row D1's four actions, for a team that died with `death`.
fn died(death: &Death) -> [Action; 4] {
  let stranded = Unanswered::Stranded(death.clone());
  [
    Action::Refuse(stranded.clone()),
    Action::Close,
    Action::Sweep(stranded),
    Action::Tell(Event::Died(death.clone())),
  ]
}

const fn rebuild_at(index: u32, at: Moment) -> Action {
  Action::Arm(Timer::Rebuild(MemberIndex::new(index)), at)
}

const fn sample(member: Member, in_hand: usize) -> Sample {
  Sample {
    member,
    heartbeat: Reading::BUILD,
    run: Run {
      woken: false,
      in_poll: false,
      polls: 0,
    },
    parked: false,
    turns: 0,
    in_hand,
  }
}

const fn generation(number: u64) -> Generation {
  Generation::new(number)
}

const fn stop(stopping: Stopping, limit: Option<u64>) -> Input {
  Input::Stop {
    stopping,
    limit: match limit {
      Some(seconds) => Some(Duration::from_secs(seconds)),
      None => None,
    },
  }
}

const fn exited(member: Member, finished: usize) -> Input {
  Input::Fact(Fact::Exited {
    member,
    stopping: Stopping::Graceful,
    finished,
  })
}

const fn stopped(member: Member, stopping: Stopping) -> Action {
  Action::Reclaim {
    member,
    outcome: Some(Unanswered::Stopped(stopping)),
  }
}

const fn finish(finished: usize, detached: usize) -> Action {
  Action::Finish { finished, detached }
}

fn defect() -> Action {
  Action::Tell(Event::Defect(Defect::new(FLUSHER_ENDED)))
}

const fn flusher(generation: u64, woken: bool, polls: u64) -> Input {
  Input::Sampled {
    members: Vec::new(),
    flusher: Some((
      generation,
      Run {
        woken,
        in_poll: false,
        polls,
      },
    )),
  }
}

/// A team of one that died at 5 s: its member lost its state at a restart limit of one.
fn dead() -> Supervisor {
  let mut supervisor = running(&team().with_restart_limit(1), 1, MemberKind::Task);
  supervisor.handle(secs(5), lost(member(0, 0), TurnKind::Fresh, 1, None));
  assert_eq!(supervisor.phase(), Phase::Dead);
  supervisor
}

/// Feeds `input` at `now`, and keeps `armed` as the timers that are armed: a `Fired` takes its
/// timer out.
fn feed(
  supervisor: &mut Supervisor,
  armed: &mut Vec<Timer>,
  now: Moment,
  input: Input,
) -> Vec<Action> {
  if let Input::Fired(timer) = input {
    armed.retain(|held| *held != timer);
  }
  let actions = supervisor.handle(now, input);
  track(armed, &actions);
  actions
}

/// The timers `actions` leave armed, after `armed`.
fn track(armed: &mut Vec<Timer>, actions: &[Action]) {
  for action in actions {
    match *action {
      Action::Arm(timer, _) if !armed.contains(&timer) => armed.push(timer),
      Action::Disarm(timer) => armed.retain(|held| *held != timer),
      _ => {}
    }
  }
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

#[test]
fn l1_the_launch_tells_watched_first_then_spawns_each_member() {
  let team = team().with_build_timeout(Override::Document, Limit::After(Duration::from_secs(120)));
  let (supervisor, actions) = Supervisor::launch(&team, width(2), MemberKind::Thread, secs(0));
  assert_eq!(
    actions,
    [
      Action::Tell(Event::Watched(Watch::new(
        team.stall_timeout().effective(),
        team.build_timeout().effective()
      ))),
      Action::Spawn(member(0, 0)),
      Action::Arm(Timer::BuildTimeout(member(0, 0)), secs(120)),
      Action::Spawn(member(1, 0)),
      Action::Arm(Timer::BuildTimeout(member(1, 0)), secs(120)),
      Action::Arm(Timer::Sample, secs(1)),
    ]
  );
  assert_eq!(supervisor.phase(), Phase::Launching);
  assert_eq!(supervisor.state(MemberIndex::new(1)), MemberState::Building);
}

#[test]
fn l2_a_launch_whose_every_member_is_built_stands() {
  let (mut supervisor, _) = Supervisor::launch(&team(), width(2), MemberKind::Task, secs(0));
  assert!(supervisor.handle(secs(1), built(member(0, 0))).is_empty());
  assert_eq!(
    supervisor.handle(secs(2), built(member(1, 0))),
    [
      Action::Enlist(member(0, 0)),
      Action::Enlist(member(1, 0)),
      Action::SpawnFlusher,
      Action::Tell(Event::Built(Built::new(
        member(0, 0),
        Duration::from_secs(1)
      ))),
      Action::Tell(Event::Built(Built::new(
        member(1, 0),
        Duration::from_secs(2)
      ))),
      Action::Staff,
    ]
  );
  assert_eq!(supervisor.phase(), Phase::Running);
  assert_eq!(supervisor.state(MemberIndex::new(1)), MemberState::Serving);
}

#[test]
fn l3_a_launch_with_a_member_not_built_is_refused_naming_the_lowest() {
  let (mut supervisor, _) = Supervisor::launch(&team(), width(3), MemberKind::Task, secs(0));
  let busy = Ok(Unbuilt::Later(Utf8Bytes::from("busy")));
  assert_eq!(
    supervisor.handle(secs(1), unbuilt(member(2, 0), busy)),
    [never_enlisted(member(2, 0))]
  );
  let no_thread = Input::Unspawned {
    member: member(1, 0),
    reason: Utf8Bytes::from("no thread"),
  };
  assert_eq!(
    supervisor.handle(secs(1), no_thread),
    [never_enlisted(member(1, 0))]
  );
  assert_eq!(
    supervisor.handle(secs(2), built(member(0, 0))),
    [
      never_enlisted(member(0, 0)),
      Action::Signal(member(0, 0)),
      Action::Unstaff(MemberIndex::new(1)),
      Action::Disarm(Timer::Sample),
      Action::Finish {
        finished: 0,
        detached: 0
      },
    ]
  );
  assert_eq!(supervisor.phase(), Phase::Stopped);
  assert_eq!(supervisor.state(MemberIndex::new(0)), MemberState::Exited);
}

#[test]
fn l4_a_stop_in_launching_signals_every_member_and_finishes() {
  let (mut supervisor, _) = Supervisor::launch(&team(), width(2), MemberKind::Task, secs(0));
  assert!(supervisor.handle(secs(1), built(member(0, 0))).is_empty());
  let stop = Input::Stop {
    stopping: Stopping::Graceful,
    limit: None,
  };
  assert_eq!(
    supervisor.handle(secs(2), stop),
    [
      never_enlisted(member(0, 0)),
      Action::Signal(member(0, 0)),
      never_enlisted(member(1, 0)),
      Action::Signal(member(1, 0)),
      Action::Cancel(member(1, 0)),
      Action::Disarm(Timer::Sample),
      Action::Finish {
        finished: 0,
        detached: 0
      },
    ]
  );
  assert_eq!(supervisor.phase(), Phase::Stopped);
}

#[test]
fn l4_a_thread_still_building_at_a_stop_in_launching_is_left_behind() {
  let (mut supervisor, _) = Supervisor::launch(&team(), width(2), MemberKind::Thread, secs(0));
  assert!(supervisor.handle(secs(1), built(member(0, 0))).is_empty());
  assert_eq!(
    supervisor.handle(secs(2), stop(Stopping::Aborting, None)),
    [
      never_enlisted(member(0, 0)),
      Action::Signal(member(0, 0)),
      never_enlisted(member(1, 0)),
      Action::Signal(member(1, 0)),
      Action::Tell(Event::Detached(member(1, 0))),
      Action::Disarm(Timer::Sample),
      finish(0, 1),
    ]
  );
  assert_eq!(supervisor.state(MemberIndex::new(0)), MemberState::Exited);
  assert_eq!(supervisor.state(MemberIndex::new(1)), MemberState::Detached);
}

#[test]
fn s0_a_fact_of_a_generation_that_is_done_with_is_dropped() {
  let mut supervisor = running(&team(), 1, MemberKind::Task);
  supervisor.handle(secs(5), lost(member(0, 0), TurnKind::Fresh, 1, None));
  assert!(
    supervisor
      .handle(secs(5), Input::Fact(Fact::Crashed(member(0, 0))))
      .is_empty()
  );
  assert!(supervisor.handle(secs(5), built(member(0, 7))).is_empty());
  assert!(
    supervisor
      .handle(secs(5), fired(Timer::BuildTimeout(member(0, 0))))
      .is_empty()
  );
  assert_eq!(supervisor.consecutive_losses(MemberIndex::new(0)), 1);
}

#[test]
fn s1_a_rebuild_that_stands_is_enlisted_and_its_limit_disarmed() {
  let team = team().with_build_timeout(Override::Document, Limit::After(Duration::from_secs(120)));
  let mut supervisor = running(&team, 1, MemberKind::Task);
  supervisor.handle(secs(5), lost(member(0, 0), TurnKind::Fresh, 1, None));
  supervisor.handle(secs(5), fired(Timer::Rebuild(MemberIndex::new(0))));
  assert_eq!(
    supervisor.handle(secs(8), built(member(0, 1))),
    [
      Action::Disarm(Timer::BuildTimeout(member(0, 1))),
      Action::Enlist(member(0, 1)),
      Action::Tell(Event::Built(Built::new(
        member(0, 1),
        Duration::from_secs(3)
      ))),
    ]
  );
  assert_eq!(supervisor.state(MemberIndex::new(0)), MemberState::Serving);
}

#[test]
fn s2_a_rebuild_that_answers_later_is_a_loss_in_no_stage() {
  let mut supervisor = rebuilding(1);
  let busy = Ok(Unbuilt::Later(Utf8Bytes::from("busy")));
  assert_eq!(
    supervisor.handle(secs(6), unbuilt(member(0, 1), busy)),
    [
      never_enlisted(member(0, 1)),
      told_lost(loss(member(0, 1), LossKind::Unbuilt, 0, "busy"), 2, secs(6)),
      rebuild_at(0, secs(7)),
    ]
  );
}

#[test]
fn s2b_no_thread_for_a_rebuild_is_a_loss_in_no_stage() {
  let mut supervisor = rebuilding(1);
  let no_thread = Input::Unspawned {
    member: member(0, 1),
    reason: Utf8Bytes::from("no thread"),
  };
  assert_eq!(
    supervisor.handle(secs(6), no_thread),
    [
      never_enlisted(member(0, 1)),
      told_lost(
        loss(member(0, 1), LossKind::Unspawned, 0, "no thread"),
        2,
        secs(6)
      ),
      rebuild_at(0, secs(7)),
    ]
  );
}

#[test]
fn s2c_a_rebuild_that_dies_is_a_loss_in_no_stage() {
  let mut supervisor = rebuilding(1);
  assert_eq!(
    supervisor.handle(secs(6), Input::Fact(Fact::Crashed(member(0, 1)))),
    [
      never_enlisted(member(0, 1)),
      told_lost(loss(member(0, 1), LossKind::Crashed, 0, ""), 2, secs(6)),
      rebuild_at(0, secs(7)),
    ]
  );
}

#[test]
fn s3_a_rebuild_that_answers_never_retires_its_member() {
  let mut supervisor = rebuilding(2);
  let never = Ok(Unbuilt::Never(Utf8Bytes::from("no licence")));
  let retirement = retired(
    member(0, 1),
    RetirementCause::Never(Utf8Bytes::from("no licence")),
  );
  assert_eq!(
    supervisor.handle(secs(6), unbuilt(member(0, 1), never)),
    [never_enlisted(member(0, 1)), told_retired(&retirement)]
  );
  assert_eq!(supervisor.state(MemberIndex::new(0)), MemberState::Retired);
}

#[test]
fn s4_a_rebuild_that_panics_retires_its_member() {
  let mut supervisor = rebuilding(2);
  let retirement = retired(
    member(0, 1),
    RetirementCause::Panicked(Utf8Bytes::from("boom")),
  );
  assert_eq!(
    supervisor.handle(secs(6), unbuilt(member(0, 1), Err(Utf8Bytes::from("boom")))),
    [never_enlisted(member(0, 1)), told_retired(&retirement)]
  );
}

#[test]
fn s4_a_poisoned_team_dies_at_the_panic_and_not_at_a_later_backoff() {
  let mut supervisor = rebuilding(2);
  supervisor.handle(secs(6), lost(member(1, 0), TurnKind::Fresh, 1, None));
  assert_eq!(supervisor.state(MemberIndex::new(1)), MemberState::Backoff);
  let panicked_build = retired(
    member(0, 1),
    RetirementCause::Panicked(Utf8Bytes::from("boom")),
  );
  let poisoned = retired(member(1, 0), RetirementCause::Poisoned);
  let death = Death::new(member(1, 0), DeathCause::Retired(poisoned.clone()));
  let mut expected = vec![
    never_enlisted(member(0, 1)),
    told_retired(&panicked_build),
    Action::Disarm(Timer::Rebuild(MemberIndex::new(1))),
    told_retired(&poisoned),
  ];
  expected.extend(died(&death));
  assert_eq!(
    supervisor.handle(secs(7), unbuilt(member(0, 1), Err(Utf8Bytes::from("boom")))),
    expected
  );
  assert_eq!(supervisor.phase(), Phase::Dead);
}

#[test]
fn s5_a_lost_state_is_reclaimed_counted_and_told() {
  let mut supervisor = running(&team(), 1, MemberKind::Task);
  let loss = panicked(member(0, 0), 3);
  assert_eq!(
    supervisor.handle(secs(5), lost(member(0, 0), TurnKind::Fresh, 3, None)),
    [
      reclaimed(&loss),
      told_lost(loss, 1, secs(5)),
      rebuild_at(0, secs(5))
    ]
  );
  assert_eq!(supervisor.state(MemberIndex::new(0)), MemberState::Backoff);
}

#[test]
fn s5a_a_suspect_that_explains_a_counted_loss_takes_it_out_of_the_count() {
  let mut supervisor = running(&team(), 2, MemberKind::Task);
  supervisor.handle(secs(5), lost(member(0, 0), TurnKind::Fresh, 2, None));
  assert_eq!(supervisor.consecutive_losses(MemberIndex::new(0)), 1);
  let suspect = panicked(member(1, 0), 1);
  assert_eq!(
    supervisor.handle(
      secs(6),
      lost(member(1, 0), TurnKind::Suspect, 1, Some(member(0, 0)))
    ),
    [
      reclaimed(&suspect),
      told_lost(suspect, 0, secs(6)),
      rebuild_at(1, secs(6))
    ]
  );
  assert_eq!(supervisor.consecutive_losses(MemberIndex::new(0)), 0);
}

#[test]
fn s5a_an_explanation_that_comes_before_its_loss_forgives_that_loss() {
  let mut supervisor = running(&team(), 2, MemberKind::Task);
  let suspect = panicked(member(1, 0), 1);
  assert_eq!(
    supervisor.handle(
      secs(5),
      lost(member(1, 0), TurnKind::Suspect, 1, Some(member(0, 0)))
    ),
    [
      reclaimed(&suspect),
      told_lost(suspect, 0, secs(5)),
      rebuild_at(1, secs(5))
    ]
  );
  let own = panicked(member(0, 0), 2);
  assert_eq!(
    supervisor.handle(secs(6), lost(member(0, 0), TurnKind::Fresh, 2, None)),
    [
      reclaimed(&own),
      told_lost(own, 0, secs(6)),
      rebuild_at(0, secs(6))
    ]
  );
}

#[test]
fn s6_a_serving_member_that_dies_is_lost_with_what_it_last_held() {
  let mut supervisor = running(&team(), 1, MemberKind::Task);
  let sampled = Input::Sampled {
    members: vec![sample(member(0, 0), 2)],
    flusher: None,
  };
  assert!(supervisor.handle(secs(4), sampled).is_empty());
  let crash = loss(member(0, 0), LossKind::Crashed, 2, "");
  assert_eq!(
    supervisor.handle(secs(5), Input::Fact(Fact::Crashed(member(0, 0)))),
    [
      reclaimed(&crash),
      told_lost(crash, 1, secs(5)),
      rebuild_at(0, secs(5))
    ]
  );
}

#[test]
fn s7_a_counted_loss_at_the_restart_limit_retires_its_member() {
  let mut supervisor = running(&team().with_restart_limit(1), 2, MemberKind::Task);
  let loss = panicked(member(0, 0), 1);
  let retirement = retired(member(0, 0), RetirementCause::RestartLimit);
  assert_eq!(
    supervisor.handle(secs(5), lost(member(0, 0), TurnKind::Fresh, 1, None)),
    [
      reclaimed(&loss),
      told_lost(loss, 1, secs(5)),
      told_retired(&retirement)
    ]
  );
}

#[test]
fn s7_otherwise_the_member_waits_out_its_delay() {
  let mut supervisor = running(&team(), 1, MemberKind::Task);
  let mut current = member(0, 0);
  for _ in 0..2 {
    supervisor.handle(secs(5), lost(current, TurnKind::Fresh, 1, None));
    current = rebuilt(&mut supervisor, 0, secs(5));
  }
  let third = panicked(current, 1);
  assert_eq!(
    supervisor.handle(secs(9), lost(current, TurnKind::Fresh, 1, None)),
    [
      reclaimed(&third),
      told_lost(third, 3, secs(9)),
      rebuild_at(0, secs(11))
    ]
  );
}

#[test]
fn s8_a_backoff_that_ends_builds_the_next_generation() {
  let team = team().with_build_timeout(Override::Document, Limit::After(Duration::from_secs(120)));
  let mut supervisor = running(&team, 1, MemberKind::Task);
  supervisor.handle(secs(5), lost(member(0, 0), TurnKind::Fresh, 1, None));
  assert_eq!(
    supervisor.handle(secs(5), fired(Timer::Rebuild(MemberIndex::new(0)))),
    [
      Action::Spawn(member(0, 1)),
      Action::Arm(Timer::BuildTimeout(member(0, 1)), secs(125)),
    ]
  );
  assert_eq!(supervisor.state(MemberIndex::new(0)), MemberState::Building);
  assert_eq!(supervisor.generation(MemberIndex::new(0)), generation(1));
}

#[test]
fn s14_a_stages_first_ok_clears_its_count() {
  let mut supervisor = running(&team(), 1, MemberKind::Task);
  supervisor.handle(secs(5), lost(member(0, 0), TurnKind::Fresh, 1, None));
  let next = rebuilt(&mut supervisor, 0, secs(5));
  let recovered = Input::Fact(Fact::Recovered {
    member: next,
    stage: Stage::Work,
  });
  assert!(supervisor.handle(secs(6), recovered).is_empty());
  assert_eq!(supervisor.consecutive_losses(MemberIndex::new(0)), 0);
}

#[test]
fn d1_the_last_member_to_leave_service_kills_the_team() {
  let mut supervisor = running(&team().with_restart_limit(1), 1, MemberKind::Task);
  let loss = panicked(member(0, 0), 1);
  let retirement = retired(member(0, 0), RetirementCause::RestartLimit);
  let death = Death::new(member(0, 0), DeathCause::Retired(retirement.clone()));
  let mut expected = vec![
    reclaimed(&loss),
    told_lost(loss, 1, secs(5)),
    told_retired(&retirement),
  ];
  expected.extend(died(&death));
  assert_eq!(
    supervisor.handle(secs(5), lost(member(0, 0), TurnKind::Fresh, 1, None)),
    expected
  );
  assert_eq!(supervisor.phase(), Phase::Dead);
}

#[test]
fn p2_nothing_is_built_once_a_build_has_panicked() {
  let mut supervisor = rebuilding(2);
  let panicked_build = retired(
    member(0, 1),
    RetirementCause::Panicked(Utf8Bytes::from("boom")),
  );
  assert_eq!(
    supervisor.handle(secs(6), unbuilt(member(0, 1), Err(Utf8Bytes::from("boom")))),
    [never_enlisted(member(0, 1)), told_retired(&panicked_build)]
  );
  let last = panicked(member(1, 0), 1);
  let poisoned = retired(member(1, 0), RetirementCause::Poisoned);
  let death = Death::new(member(1, 0), DeathCause::Retired(poisoned.clone()));
  let mut expected = vec![
    reclaimed(&last),
    told_lost(last, 1, secs(7)),
    told_retired(&poisoned),
  ];
  expected.extend(died(&death));
  let actions = supervisor.handle(secs(7), lost(member(1, 0), TurnKind::Fresh, 1, None));
  assert!(
    !actions
      .iter()
      .any(|action| matches!(action, Action::Arm(Timer::Rebuild(_), _)))
  );
  assert_eq!(actions, expected);
}

#[test]
fn p3_a_state_that_fails_on_every_call_retires_its_member() {
  let mut supervisor = running(&team(), 1, MemberKind::Task);
  let index = MemberIndex::new(0);
  let mut current = member(0, 0);
  let mut counts = Vec::new();
  let mut deaths = 0;
  'batches: for _ in 0..2 {
    let batch = current;
    supervisor.handle(secs(10), lost(current, TurnKind::Fresh, 4, None));
    counts.push(supervisor.consecutive_losses(index));
    current = rebuilt(&mut supervisor, 0, secs(10));
    for suspect in 0..4 {
      let explains = (suspect == 0).then_some(batch);
      supervisor.handle(secs(10), lost(current, TurnKind::Suspect, 1, explains));
      deaths += 1;
      counts.push(supervisor.consecutive_losses(index));
      if supervisor.state(index) == MemberState::Retired {
        break 'batches;
      }
      current = rebuilt(&mut supervisor, 0, secs(10));
    }
  }
  assert_eq!(counts, [1, 0, 1, 2, 3, 4, 3, 4, 5]);
  assert_eq!(deaths, 7);
  assert_eq!(supervisor.state(index), MemberState::Retired);
}

#[test]
fn p3_a_returned_prepare_clears_nothing_of_advance() {
  let mut supervisor = running(&team(), 1, MemberKind::Task);
  let index = MemberIndex::new(0);
  let mut current = member(0, 0);
  let mut counts = Vec::new();
  for _ in 0..5 {
    supervisor.handle(secs(10), lost(current, TurnKind::Advance, 1, None));
    counts.push(supervisor.consecutive_losses(index));
    if supervisor.state(index) == MemberState::Retired {
      break;
    }
    current = rebuilt(&mut supervisor, 0, secs(10));
    let recovered = Input::Fact(Fact::Recovered {
      member: current,
      stage: Stage::Prepare,
    });
    supervisor.handle(secs(10), recovered);
  }
  assert_eq!(counts, [1, 2, 3, 4, 5]);
  assert_eq!(supervisor.state(index), MemberState::Retired);
}

#[test]
fn p5_the_delay_is_read_from_the_consecutive_losses() {
  let mut supervisor = running(&team(), 1, MemberKind::Task);
  let mut current = member(0, 0);
  let mut waits = Vec::new();
  for count in 1..=4 {
    let now = secs(10 * count);
    let actions = supervisor.handle(now, lost(current, TurnKind::Fresh, 1, None));
    waits.extend(actions.iter().filter_map(|action| match *action {
      Action::Arm(Timer::Rebuild(_), at) => Some(at.saturating_since(now)),
      _ => None,
    }));
    current = rebuilt(&mut supervisor, 0, now);
  }
  assert_eq!(waits, [0, 1, 2, 4].map(Duration::from_secs));
  assert_eq!(
    delay(0, DEFAULT_BACKOFF, DEFAULT_MAX_BACKOFF),
    Duration::ZERO
  );
  assert!(
    (0..64).all(|count| delay(count, DEFAULT_BACKOFF, DEFAULT_MAX_BACKOFF) <= DEFAULT_MAX_BACKOFF)
  );
}

#[test]
fn p6_died_names_the_member_that_left_last() {
  let mut supervisor = running(&team().with_restart_limit(1), 2, MemberKind::Task);
  let first = supervisor.handle(secs(5), lost(member(0, 0), TurnKind::Fresh, 1, None));
  assert!(
    !first
      .iter()
      .any(|action| matches!(action, Action::Tell(Event::Died(_))))
  );
  let last = panicked(member(1, 0), 1);
  let retirement = retired(member(1, 0), RetirementCause::RestartLimit);
  let death = Death::new(member(1, 0), DeathCause::Retired(retirement.clone()));
  let mut expected = vec![
    reclaimed(&last),
    told_lost(last, 1, secs(6)),
    told_retired(&retirement),
  ];
  expected.extend(died(&death));
  assert_eq!(
    supervisor.handle(secs(6), lost(member(1, 0), TurnKind::Fresh, 1, None)),
    expected
  );
  let afterwards = [
    supervisor.handle(secs(7), fired(Timer::Sample)),
    supervisor.handle(secs(8), Input::Fact(Fact::Crashed(member(0, 0)))),
  ];
  assert!(
    !afterwards
      .iter()
      .flatten()
      .any(|action| matches!(action, Action::Tell(Event::Died(_))))
  );
}

#[test]
fn t1_a_graceful_stop_refuses_closes_and_arms_its_deadline() {
  let mut supervisor = running(&team(), 3, MemberKind::Task);
  supervisor.handle(secs(5), lost(member(1, 0), TurnKind::Fresh, 1, None));
  supervisor.handle(secs(5), lost(member(2, 0), TurnKind::Fresh, 1, None));
  supervisor.handle(secs(5), fired(Timer::Rebuild(MemberIndex::new(2))));
  assert_eq!(
    supervisor.handle(secs(10), stop(Stopping::Graceful, Some(30))),
    [
      Action::Refuse(Unanswered::Stopped(Stopping::Graceful)),
      Action::Close,
      Action::Arm(Timer::Deadline, secs(40)),
      Action::Disarm(Timer::Rebuild(MemberIndex::new(1))),
      Action::Signal(member(2, 1)),
    ]
  );
  assert_eq!(supervisor.phase(), Phase::Graceful);
  assert_eq!(supervisor.state(MemberIndex::new(0)), MemberState::Leaving);
  assert_eq!(supervisor.state(MemberIndex::new(1)), MemberState::Exited);
  assert_eq!(supervisor.state(MemberIndex::new(2)), MemberState::Building);
}

#[test]
fn t2_a_graceful_stop_with_nobody_to_read_its_end_sweeps_and_flushes_last() {
  let mut supervisor = running(&team(), 1, MemberKind::Task);
  supervisor.handle(secs(5), lost(member(0, 0), TurnKind::Fresh, 1, None));
  assert_eq!(
    supervisor.handle(secs(5), stop(Stopping::Graceful, None)),
    [
      Action::Refuse(Unanswered::Stopped(Stopping::Graceful)),
      Action::Close,
      Action::Disarm(Timer::Rebuild(MemberIndex::new(0))),
      Action::Sweep(Unanswered::Stopped(Stopping::Graceful)),
      Action::Flush { last: true },
    ]
  );
}

#[test]
fn t3_the_last_member_to_leave_sweeps_and_flushes_last() {
  let mut supervisor = running(&team(), 2, MemberKind::Task);
  supervisor.handle(secs(5), stop(Stopping::Graceful, None));
  assert_eq!(
    supervisor.handle(secs(6), exited(member(0, 0), 1)),
    [stopped(member(0, 0), Stopping::Graceful)]
  );
  assert_eq!(
    supervisor.handle(secs(7), exited(member(1, 0), 2)),
    [
      stopped(member(1, 0), Stopping::Graceful),
      Action::Sweep(Unanswered::Stopped(Stopping::Graceful)),
      Action::Flush { last: true },
    ]
  );
}

#[test]
fn t4_a_deadline_that_fires_aborts_the_stop_with_no_grace_left() {
  let mut supervisor = running(&team(), 1, MemberKind::Task);
  supervisor.handle(secs(5), stop(Stopping::Graceful, Some(10)));
  assert_eq!(
    supervisor.handle(secs(15), fired(Timer::Deadline)),
    [
      Action::Refuse(Unanswered::Stopped(Stopping::Aborting)),
      Action::Close,
      Action::Sweep(Unanswered::Stopped(Stopping::Aborting)),
      Action::Signal(member(0, 0)),
      stopped(member(0, 0), Stopping::Aborting),
      Action::Cancel(member(0, 0)),
      Action::Disarm(Timer::Sample),
      finish(0, 0),
    ]
  );
  assert_eq!(supervisor.phase(), Phase::Stopped);
}

#[test]
fn t5_an_aborting_stop_lets_go_of_what_is_queued_and_arms_its_grace() {
  let mut supervisor = running(&team(), 2, MemberKind::Thread);
  assert_eq!(
    supervisor.handle(secs(10), stop(Stopping::Aborting, Some(5))),
    [
      Action::Refuse(Unanswered::Stopped(Stopping::Aborting)),
      Action::Close,
      Action::Sweep(Unanswered::Stopped(Stopping::Aborting)),
      Action::Signal(member(0, 0)),
      Action::Signal(member(1, 0)),
      Action::Arm(Timer::Grace, secs(15)),
    ]
  );
  assert_eq!(supervisor.phase(), Phase::Aborting);
  assert_eq!(supervisor.state(MemberIndex::new(1)), MemberState::Leaving);
}

#[test]
fn t6_at_the_graces_end_a_thread_still_there_is_left_behind() {
  let mut supervisor = running(&team(), 2, MemberKind::Thread);
  supervisor.handle(secs(10), stop(Stopping::Aborting, Some(5)));
  assert_eq!(
    supervisor.handle(secs(11), exited(member(0, 0), 1)),
    [stopped(member(0, 0), Stopping::Aborting)]
  );
  assert_eq!(
    supervisor.handle(secs(15), fired(Timer::Grace)),
    [
      stopped(member(1, 0), Stopping::Aborting),
      Action::Tell(Event::Detached(member(1, 0))),
      Action::Disarm(Timer::Sample),
      finish(1, 1),
    ]
  );
  assert_eq!(supervisor.state(MemberIndex::new(1)), MemberState::Detached);
}

#[test]
fn t6_the_last_member_to_exit_in_an_aborting_stop_ends_it() {
  let mut supervisor = running(&team(), 1, MemberKind::Task);
  supervisor.handle(secs(10), stop(Stopping::Aborting, Some(5)));
  assert_eq!(
    supervisor.handle(secs(11), exited(member(0, 0), 0)),
    [
      stopped(member(0, 0), Stopping::Aborting),
      Action::Disarm(Timer::Sample),
      Action::Disarm(Timer::Grace),
      finish(0, 0),
    ]
  );
}

#[test]
fn t7_a_loss_in_a_stop_builds_nothing() {
  let mut supervisor = running(&team(), 2, MemberKind::Task);
  supervisor.handle(secs(5), stop(Stopping::Graceful, None));
  let loss = panicked(member(0, 0), 1);
  assert_eq!(
    supervisor.handle(secs(6), lost(member(0, 0), TurnKind::Fresh, 1, None)),
    [reclaimed(&loss), told_lost(loss, 0, secs(6))]
  );
  assert_eq!(supervisor.state(MemberIndex::new(0)), MemberState::Exited);
  assert_eq!(supervisor.consecutive_losses(MemberIndex::new(0)), 0);
}

#[test]
fn t8_a_graceful_stop_of_a_dead_team_asks_for_the_last_flush() {
  let mut supervisor = dead();
  assert_eq!(
    supervisor.handle(secs(20), stop(Stopping::Graceful, Some(10))),
    [
      Action::Flush { last: true },
      Action::Arm(Timer::Deadline, secs(30))
    ]
  );
  assert_eq!(supervisor.phase(), Phase::Dead);
}

#[test]
fn t8_an_aborting_stop_of_a_dead_team_finishes() {
  let mut supervisor = dead();
  assert_eq!(
    supervisor.handle(secs(20), stop(Stopping::Aborting, None)),
    [Action::Disarm(Timer::Sample), finish(0, 0)]
  );
}

#[test]
fn t9_a_stop_after_the_team_stopped_answers_nothing() {
  let mut supervisor = dead();
  supervisor.handle(secs(20), stop(Stopping::Aborting, None));
  assert!(
    supervisor
      .handle(secs(21), stop(Stopping::Graceful, None))
      .is_empty()
  );
}

#[test]
fn t10_a_second_graceful_stop_arms_only_an_earlier_deadline() {
  let mut supervisor = running(&team(), 1, MemberKind::Task);
  supervisor.handle(secs(10), stop(Stopping::Graceful, Some(60)));
  assert!(
    supervisor
      .handle(secs(11), stop(Stopping::Graceful, Some(120)))
      .is_empty()
  );
  assert_eq!(
    supervisor.handle(secs(12), stop(Stopping::Graceful, Some(10))),
    [Action::Arm(Timer::Deadline, secs(22))]
  );
}

#[test]
fn t10_a_stop_of_an_aborting_team_answers_nothing() {
  let mut supervisor = running(&team(), 1, MemberKind::Task);
  supervisor.handle(secs(10), stop(Stopping::Aborting, Some(60)));
  assert!(
    supervisor
      .handle(secs(11), stop(Stopping::Graceful, Some(1)))
      .is_empty()
  );
  assert!(
    supervisor
      .handle(secs(12), stop(Stopping::Aborting, Some(1)))
      .is_empty()
  );
}

#[test]
fn t11_the_last_flush_returned_finishes_the_stop() {
  let mut supervisor = running(&team(), 1, MemberKind::Task);
  supervisor.handle(secs(5), stop(Stopping::Graceful, None));
  supervisor.handle(secs(6), exited(member(0, 0), 3));
  assert_eq!(
    supervisor.handle(secs(7), Input::Fact(Fact::Flushed)),
    [Action::Disarm(Timer::Sample), finish(3, 0)]
  );
}

#[test]
fn f1_a_flusher_that_ends_unasked_is_replaced() {
  let mut supervisor = running(&team(), 1, MemberKind::Task);
  assert_eq!(
    supervisor.handle(secs(5), Input::Fact(Fact::FlusherEnded(0))),
    [
      Action::SpawnFlusher,
      Action::Flush { last: false },
      defect()
    ]
  );
  assert!(
    supervisor
      .handle(secs(6), Input::Fact(Fact::FlusherEnded(0)))
      .is_empty()
  );
}

#[test]
fn f2_a_flusher_that_ends_after_the_last_flush_was_asked_ends_the_stop() {
  let mut supervisor = running(&team(), 1, MemberKind::Task);
  supervisor.handle(secs(5), stop(Stopping::Graceful, None));
  supervisor.handle(secs(6), exited(member(0, 0), 0));
  assert_eq!(
    supervisor.handle(secs(7), Input::Fact(Fact::FlusherEnded(0))),
    [defect(), Action::Disarm(Timer::Sample), finish(0, 0)]
  );
}

#[test]
fn f3_a_flusher_woken_and_not_run_for_a_sample_period_is_replaced() {
  let mut supervisor = running(&team(), 1, MemberKind::Task);
  assert!(supervisor.handle(secs(2), flusher(0, true, 4)).is_empty());
  assert!(supervisor.handle(secs(3), flusher(0, true, 5)).is_empty());
  assert_eq!(
    supervisor.handle(secs(4), flusher(0, true, 5)),
    [Action::SpawnFlusher, Action::Flush { last: false }]
  );
  assert!(supervisor.handle(secs(5), flusher(0, true, 5)).is_empty());
}

#[test]
fn s15_a_live_number_is_kept_and_a_moved_timeout_is_watched_again() {
  let mut supervisor = running(&team(), 1, MemberKind::Task);
  assert!(
    supervisor
      .handle(secs(5), Input::Changed(Change::RestartLimit(1)))
      .is_empty()
  );
  let limit = Limit::After(Duration::from_secs(10));
  let watch = Watch::new(
    team()
      .stall_timeout()
      .clone()
      .with(Tier::Live, limit)
      .effective(),
    team().build_timeout().effective(),
  );
  assert_eq!(
    supervisor.handle(secs(6), Input::Changed(Change::StallTimeout(Some(limit)))),
    [Action::Tell(Event::Watched(watch))]
  );
  let loss = panicked(member(0, 0), 1);
  let retirement = retired(member(0, 0), RetirementCause::RestartLimit);
  let death = Death::new(member(0, 0), DeathCause::Retired(retirement.clone()));
  let mut expected = vec![
    reclaimed(&loss),
    told_lost(loss, 1, secs(7)),
    told_retired(&retirement),
  ];
  expected.extend(died(&death));
  assert_eq!(
    supervisor.handle(secs(7), lost(member(0, 0), TurnKind::Fresh, 1, None)),
    expected
  );
}

#[test]
fn p7_finish_happens_once_and_nothing_follows_it() {
  let mut supervisor = running(&team(), 2, MemberKind::Task);
  supervisor.handle(secs(10), stop(Stopping::Aborting, Some(5)));
  let end = supervisor.handle(secs(15), fired(Timer::Grace));
  assert!(matches!(end.last(), Some(Action::Finish { .. })));
  let afterwards = [
    supervisor.handle(secs(16), stop(Stopping::Graceful, Some(1))),
    supervisor.handle(secs(17), stop(Stopping::Aborting, None)),
    supervisor.handle(secs(18), fired(Timer::Sample)),
    supervisor.handle(secs(19), Input::Fact(Fact::Flushed)),
    supervisor.handle(secs(20), Input::Changed(Change::RestartLimit(3))),
    supervisor.handle(secs(21), Input::Fact(Fact::Crashed(member(0, 0)))),
  ];
  assert!(afterwards.iter().all(Vec::is_empty));
  assert_eq!(supervisor.phase(), Phase::Stopped);
}

#[test]
fn p10_every_armed_timer_is_fired_or_disarmed() {
  let team = team().with_build_timeout(Override::Document, Limit::After(Duration::from_secs(120)));
  let (mut supervisor, launched) = Supervisor::launch(&team, width(2), MemberKind::Task, secs(0));
  let mut armed = Vec::new();
  track(&mut armed, &launched);
  let script = [
    (secs(1), built(member(0, 0))),
    (secs(1), built(member(1, 0))),
    (secs(1), fired(Timer::Sample)),
    (secs(5), lost(member(0, 0), TurnKind::Fresh, 1, None)),
    (secs(5), fired(Timer::Rebuild(MemberIndex::new(0)))),
    (secs(6), stop(Stopping::Aborting, Some(5))),
  ];
  for (now, input) in script {
    feed(&mut supervisor, &mut armed, now, input);
  }
  let end = feed(&mut supervisor, &mut armed, secs(11), fired(Timer::Grace));
  assert!(matches!(end.last(), Some(Action::Finish { .. })));
  assert!(armed.is_empty(), "{armed:?}");
}

#[test]
fn o3_the_first_event_is_watched() {
  let team = team();
  let (mut supervisor, launched) = Supervisor::launch(&team, width(1), MemberKind::Task, secs(0));
  let first = Watch::new(
    team.stall_timeout().effective(),
    team.build_timeout().effective(),
  );
  assert_eq!(launched.first(), Some(&Action::Tell(Event::Watched(first))));
  let limit = Limit::After(Duration::from_secs(5));
  let moved = supervisor.handle(secs(1), Input::Changed(Change::BuildTimeout(Some(limit))));
  let watch = Watch::new(
    team.stall_timeout().effective(),
    team
      .build_timeout()
      .clone()
      .with(Tier::Live, limit)
      .effective(),
  );
  assert_eq!(moved, [Action::Tell(Event::Watched(watch))]);
  assert!(
    supervisor
      .handle(secs(2), Input::Changed(Change::BuildTimeout(Some(limit))))
      .is_empty()
  );
  assert!(
    supervisor
      .handle(
        secs(3),
        Input::Changed(Change::Backoff(Duration::from_secs(2)))
      )
      .is_empty()
  );
}

#[test]
fn o4_a_clear_lets_the_tier_below_decide_again() {
  let team = team().with_stall_timeout(Override::Document, Limit::After(Duration::from_secs(90)));
  let mut supervisor = running(&team, 1, MemberKind::Task);
  let live = supervisor.handle(
    secs(5),
    Input::Changed(Change::StallTimeout(Some(Limit::After(
      Duration::from_secs(10),
    )))),
  );
  assert!(matches!(
    live.as_slice(),
    [Action::Tell(Event::Watched(watch))] if watch.stall_timeout().tier() == Tier::Live
  ));
  let cleared = supervisor.handle(secs(6), Input::Changed(Change::StallTimeout(None)));
  let [Action::Tell(Event::Watched(watch))] = cleared.as_slice() else {
    panic!("a cleared live word is watched again: {cleared:?}");
  };
  assert_eq!(
    watch.stall_timeout().value(),
    Limit::After(Duration::from_secs(90))
  );
  assert_eq!(watch.stall_timeout().tier(), Tier::Document);
}

#[test]
fn no_member_reads_building_once_finish_is_answered() {
  for kind in [MemberKind::Task, MemberKind::Thread] {
    let mut supervisor = running(&team(), 2, kind);
    supervisor.handle(secs(5), lost(member(0, 0), TurnKind::Fresh, 1, None));
    supervisor.handle(secs(5), fired(Timer::Rebuild(MemberIndex::new(0))));
    supervisor.handle(secs(6), stop(Stopping::Graceful, None));
    supervisor.handle(secs(7), exited(member(1, 0), 0));
    let (closed, detached) = match kind {
      MemberKind::Task => (Action::Cancel(member(0, 1)), 0),
      MemberKind::Thread => (Action::Tell(Event::Detached(member(0, 1))), 1),
    };
    assert_eq!(
      supervisor.handle(secs(8), Input::Fact(Fact::Flushed)),
      [
        never_enlisted(member(0, 1)),
        closed,
        Action::Disarm(Timer::Sample),
        finish(0, detached),
      ]
    );
    assert!((0..2).all(|index| supervisor.state(MemberIndex::new(index)) != MemberState::Building));
  }
}
