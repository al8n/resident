use core::num::NonZeroUsize;

use proptest::prelude::*;

use super::*;
use crate::{DEFAULT_BACKOFF, DEFAULT_MAX_BACKOFF, Override, Width, ledger::TurnKind};

const LABEL: &str = "decode";

const fn secs(seconds: u64) -> Moment {
  Moment::from_nanos(seconds * 1_000_000_000)
}

/// The moment `by` after `now`, for a law's own inputs: they stand far from the clock's last
/// moment, where the supervisor's own deadlines answer none.
fn after(now: Moment, by: Duration) -> Moment {
  let nanos = u64::try_from(by.as_nanos()).expect("a law's duration fits a clock");
  Moment::from_nanos(now.as_nanos() + nanos)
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
    Utf8Bytes::copy_from_str(reason),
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

/// The four actions of a team that died with `death`.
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
    limit: seconds(limit),
    grace: None,
  }
}

/// A graceful stop whose deadline comes after `deadline` seconds, with a grace of `grace`.
const fn stop_by(deadline: u64, grace: Option<u64>) -> Input {
  Input::Stop {
    stopping: Stopping::Graceful,
    limit: seconds(Some(deadline)),
    grace: seconds(grace),
  }
}

const fn seconds(seconds: Option<u64>) -> Option<Duration> {
  match seconds {
    Some(seconds) => Some(Duration::from_secs(seconds)),
    None => None,
  }
}

const fn exited(member: Member) -> Input {
  Input::Fact(Fact::Exited {
    member,
    stopping: Stopping::Graceful,
  })
}

const fn stopped(member: Member, stopping: Stopping) -> Action {
  Action::Reclaim {
    member,
    outcome: Some(Unanswered::Stopped(stopping)),
  }
}

const fn finish(detached: usize) -> Action {
  Action::Finish { detached }
}

fn defect() -> Action {
  Action::Tell(Event::Defect(Defect::new(FLUSHER_ENDED)))
}

fn spent() -> Action {
  Action::Tell(Event::Defect(Defect::new(FLUSHERS_SPENT)))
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
    downstream_faults: 0,
  }
}

/// A call into the body, in `work`, with no door open.
const CALL: Reading = Reading {
  activity: Activity::Working,
  stage: Some(Stage::Work),
  call: true,
  door: false,
  count: 5,
};

/// A wait on the downstream, inside a call, with its door open.
const EMITTING: Reading = Reading {
  activity: Activity::Emitting,
  stage: Some(Stage::Work),
  call: true,
  door: true,
  count: 6,
};

/// A wait on a service, inside a call, with its door open.
const REQUESTING: Reading = Reading {
  activity: Activity::Requesting,
  stage: Some(Stage::Work),
  call: true,
  door: true,
  count: 7,
};

const fn run(woken: bool, in_poll: bool, polls: u64) -> Run {
  Run {
    woken,
    in_poll,
    polls,
  }
}

/// A run word inside one poll that does not end: a thread's, through its whole call.
const IN_CALL: Run = run(false, true, 9);

/// One sample of `member`, on turn 1, with no door's wait parked.
const fn read(member: Member, heartbeat: Reading, run: Run, in_hand: usize) -> Sample {
  Sample {
    member,
    heartbeat,
    run,
    parked: false,
    turns: 1,
    in_hand,
  }
}

fn sampled(members: Vec<Sample>) -> Input {
  Input::Sampled {
    members,
    flusher: None,
    downstream_faults: 0,
  }
}

/// `member` read inside a call that does not move, holding `in_hand`.
fn calling(member: Member, in_hand: usize) -> Input {
  sampled(vec![read(member, CALL, IN_CALL, in_hand)])
}

/// Member 0 read inside one poll under `heartbeat`, with a door's wait parked in one of its cells.
fn waiting_in_a_poll(heartbeat: Reading) -> Input {
  sampled(vec![Sample {
    parked: true,
    ..read(member(0, 0), heartbeat, run(false, true, 7), 1)
  }])
}

/// A team that tells no notice: its stall watch fences alone.
fn quiet() -> TeamOptions {
  team().with_stall_notice(None)
}

/// A team of `members` whose member 0 was fenced at 70 s, in a call that two samples read at 10 s
/// and at 70 s, holding `in_hand`.
fn fenced_in_a_call(members: usize, kind: MemberKind, in_hand: usize) -> Supervisor {
  let mut supervisor = running(&quiet(), members, kind);
  supervisor.handle(secs(10), calling(member(0, 0), in_hand));
  assert_eq!(
    supervisor.handle(secs(70), calling(member(0, 0), in_hand)),
    [Action::Fence {
      member: member(0, 0),
      from: CALL
    }]
  );
  supervisor.handle(secs(70), Input::Fenced(member(0, 0)));
  supervisor
}

/// The stall of a member fenced in such a call: a minute of silence, two samples of work.
fn stalled_in_a_call(member: Member, in_hand: usize) -> Stall {
  Stall::in_call(
    member,
    Duration::from_secs(60),
    Duration::from_secs(2),
    in_hand,
  )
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
fn an_explained_loss_leaves_the_count_of_no_stage_where_work_holds_none() {
  let mut losses = ConsecutiveLosses::new();
  losses.add(None);
  losses.explain(generation(0));
  assert_eq!(losses.total(), 0);

  losses.add(Some(Stage::Work));
  losses.add(None);
  losses.explain(generation(0));
  assert_eq!(losses.total(), 1);
  losses.explain(generation(0));
  assert_eq!(losses.total(), 0);
  losses.explain(generation(0));
  assert_eq!(losses.total(), 0);

  losses.add(None);
  losses.clear(Stage::Work, generation(3));
  losses.add(None);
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
fn the_delay_doubles_past_thirty_one_doublings() {
  assert_eq!(
    delay(34, Duration::from_nanos(1), Duration::from_secs(10)),
    Duration::from_nanos(1 << 32)
  );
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
fn a_deadline_past_the_clocks_last_moment_is_no_moment() {
  let last = Moment::from_nanos(u64::MAX);
  let two = Duration::from_nanos(2);
  assert_eq!(later(Moment::from_nanos(u64::MAX - 1), two), None);
  assert_eq!(later(Moment::from_nanos(u64::MAX - 2), two), Some(last));
  assert_eq!(later(Moment::from_nanos(0), Duration::MAX), None);
  assert_eq!(
    later(Moment::from_nanos(0), Duration::from_nanos(u64::MAX)),
    Some(last)
  );
  assert_eq!(later(last, Duration::ZERO), Some(last));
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
  let (mut supervisor, _) = Supervisor::launch(&team(), width(3), MemberKind::Thread, secs(0));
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
      Action::Finish { detached: 0 },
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
    grace: None,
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
      Action::Finish { detached: 0 },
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
      finish(1),
    ]
  );
  assert_eq!(supervisor.state(MemberIndex::new(0)), MemberState::Exited);
  assert_eq!(supervisor.state(MemberIndex::new(1)), MemberState::Detached);
}

#[test]
fn l4_a_thread_fenced_in_its_build_at_a_stop_in_launching_is_left_behind() {
  let team = quiet().with_build_timeout(Override::Document, Limit::After(Duration::from_secs(10)));
  let (mut supervisor, _) = Supervisor::launch(&team, width(2), MemberKind::Thread, secs(0));
  supervisor.handle(secs(10), fired(Timer::BuildTimeout(member(0, 0))));
  assert_eq!(
    supervisor.handle(secs(10), Input::Fenced(member(0, 0))),
    [never_enlisted(member(0, 0))]
  );
  assert_eq!(
    supervisor.handle(secs(11), stop(Stopping::Graceful, None)),
    [
      Action::Signal(member(0, 0)),
      Action::Tell(Event::Detached(member(0, 0))),
      never_enlisted(member(1, 0)),
      Action::Signal(member(1, 0)),
      Action::Tell(Event::Detached(member(1, 0))),
      Action::Disarm(Timer::Sample),
      Action::Disarm(Timer::BuildTimeout(member(1, 0))),
      finish(2),
    ]
  );
  assert_eq!(supervisor.state(MemberIndex::new(0)), MemberState::Detached);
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
  let mut supervisor = running(&team(), 1, MemberKind::Thread);
  supervisor.handle(secs(5), lost(member(0, 0), TurnKind::Fresh, 1, None));
  supervisor.handle(secs(5), fired(Timer::Rebuild(MemberIndex::new(0))));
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
fn s2b_no_thread_is_a_thread_members_report_alone() {
  let mut supervisor = running(&team().with_restart_limit(2), 1, MemberKind::Task);
  supervisor.handle(secs(5), Input::Fact(Fact::Crashed(member(0, 0))));
  assert_eq!(supervisor.consecutive_losses(MemberIndex::new(0)), 1);
  supervisor.handle(secs(5), fired(Timer::Rebuild(MemberIndex::new(0))));
  let no_thread = Input::Unspawned {
    member: member(0, 1),
    reason: Utf8Bytes::from("no thread"),
  };
  assert!(supervisor.handle(secs(6), no_thread).is_empty());
  assert_eq!(supervisor.consecutive_losses(MemberIndex::new(0)), 1);
  assert_eq!(supervisor.state(MemberIndex::new(0)), MemberState::Building);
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

/// A task team of two with a build timeout of 10 s, whose member 0 crashed at 5 s and began its
/// rebuild then, and was fenced at that build's limit at 15 s: it is `Cancelling`.
fn fenced_in_a_rebuild() -> Supervisor {
  let team = quiet().with_build_timeout(Override::Document, Limit::After(Duration::from_secs(10)));
  let mut supervisor = running(&team, 2, MemberKind::Task);
  supervisor.handle(secs(5), Input::Fact(Fact::Crashed(member(0, 0))));
  supervisor.handle(secs(5), fired(Timer::Rebuild(MemberIndex::new(0))));
  supervisor.handle(secs(15), fired(Timer::BuildTimeout(member(0, 1))));
  supervisor.handle(secs(15), Input::Fenced(member(0, 1)));
  assert_eq!(
    supervisor.state(MemberIndex::new(0)),
    MemberState::Cancelling
  );
  supervisor
}

#[test]
fn s4_a_fenced_rebuild_that_panicked_retires_and_builds_no_more() {
  let mut supervisor = fenced_in_a_rebuild();
  let cause = RetirementCause::Panicked(Utf8Bytes::from("boom"));
  let panicked_build = retired(member(0, 1), cause);
  assert_eq!(
    supervisor.handle(
      secs(16),
      unbuilt(member(0, 1), Err(Utf8Bytes::from("boom")))
    ),
    [told_retired(&panicked_build)]
  );
  assert!(
    supervisor
      .handle(secs(20), fired(Timer::Rebuild(MemberIndex::new(0))))
      .is_empty()
  );
  let later = supervisor.handle(secs(21), lost(member(1, 0), TurnKind::Fresh, 1, None));
  assert!(
    !later
      .iter()
      .any(|action| matches!(action, Action::Arm(Timer::Rebuild(_), _) | Action::Spawn(_)))
  );
}

#[test]
fn s3_a_fenced_rebuild_that_answers_never_retires() {
  let mut supervisor = fenced_in_a_rebuild();
  let never = retired(
    member(0, 1),
    RetirementCause::Never(Utf8Bytes::from("gone")),
  );
  let gone = Ok(Unbuilt::Never(Utf8Bytes::from("gone")));
  assert_eq!(
    supervisor.handle(secs(16), unbuilt(member(0, 1), gone)),
    [told_retired(&never)]
  );
  assert!(
    supervisor
      .handle(secs(20), fired(Timer::Rebuild(MemberIndex::new(0))))
      .is_empty()
  );
}

#[test]
fn s3_a_fenced_rebuild_that_answers_never_in_a_stop_retires() {
  let mut supervisor = fenced_in_a_rebuild();
  let count = supervisor.consecutive_losses(MemberIndex::new(0));
  supervisor.handle(secs(16), stop(Stopping::Graceful, None));
  assert_eq!(
    supervisor.state(MemberIndex::new(0)),
    MemberState::Cancelling
  );
  let never = retired(
    member(0, 1),
    RetirementCause::Never(Utf8Bytes::from("gone")),
  );
  let gone = Ok(Unbuilt::Never(Utf8Bytes::from("gone")));
  assert_eq!(
    supervisor.handle(secs(17), unbuilt(member(0, 1), gone)),
    [told_retired(&never)]
  );
  assert_eq!(supervisor.consecutive_losses(MemberIndex::new(0)), count);
}

#[test]
fn s4_a_fenced_rebuild_that_panicked_in_a_stop_retires() {
  let mut supervisor = fenced_in_a_rebuild();
  let count = supervisor.consecutive_losses(MemberIndex::new(0));
  supervisor.handle(secs(16), stop(Stopping::Aborting, Some(30)));
  assert_eq!(
    supervisor.state(MemberIndex::new(0)),
    MemberState::Cancelling
  );
  let cause = RetirementCause::Panicked(Utf8Bytes::from("boom"));
  let panicked_build = retired(member(0, 1), cause);
  assert_eq!(
    supervisor.handle(
      secs(17),
      unbuilt(member(0, 1), Err(Utf8Bytes::from("boom")))
    ),
    [told_retired(&panicked_build)]
  );
  assert_eq!(supervisor.consecutive_losses(MemberIndex::new(0)), count);
}

#[test]
fn s7_an_unbuilt_end_of_a_member_fenced_in_service_retires_nobody() {
  let mut supervisor = fenced_in_a_call(2, MemberKind::Task, 1);
  supervisor.handle(secs(71), lost(member(1, 0), TurnKind::Fresh, 1, None));
  assert_eq!(supervisor.state(MemberIndex::new(1)), MemberState::Backoff);
  let panicked = unbuilt(member(0, 0), Err(Utf8Bytes::from("boom")));
  assert_eq!(
    supervisor.handle(secs(72), panicked),
    [rebuild_at(0, secs(72))]
  );
  assert_eq!(supervisor.state(MemberIndex::new(0)), MemberState::Backoff);
  assert_eq!(supervisor.state(MemberIndex::new(1)), MemberState::Backoff);
  assert_eq!(supervisor.phase(), Phase::Running);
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
fn s5a_an_explained_loss_counted_in_no_stage_leaves_its_members_count() {
  let mut supervisor = running(&team(), 2, MemberKind::Task);
  supervisor.handle(secs(5), Input::Fact(Fact::Crashed(member(0, 0))));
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
    downstream_faults: 0,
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
    supervisor.handle(secs(6), exited(member(0, 0))),
    [stopped(member(0, 0), Stopping::Graceful)]
  );
  assert_eq!(
    supervisor.handle(secs(7), exited(member(1, 0))),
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
      finish(0),
    ]
  );
  assert_eq!(supervisor.phase(), Phase::Stopped);
}

#[test]
fn t4_a_deadline_with_a_grace_leaves_its_members_that_long() {
  let mut supervisor = running(&team(), 2, MemberKind::Task);
  supervisor.handle(secs(5), stop_by(10, Some(3)));
  // The deadline takes nobody out: the members are told, and the grace begins there.
  assert_eq!(
    supervisor.handle(secs(15), fired(Timer::Deadline)),
    [
      Action::Refuse(Unanswered::Stopped(Stopping::Aborting)),
      Action::Close,
      Action::Sweep(Unanswered::Stopped(Stopping::Aborting)),
      Action::Signal(member(0, 0)),
      Action::Signal(member(1, 0)),
      Action::Arm(Timer::Grace, secs(18)),
    ]
  );
  assert_eq!(supervisor.phase(), Phase::Aborting);
  // One returns inside it; the other is taken out at its end.
  assert_eq!(
    supervisor.handle(secs(16), exited(member(0, 0))),
    [stopped(member(0, 0), Stopping::Aborting)]
  );
  assert_eq!(
    supervisor.handle(secs(18), fired(Timer::Grace)),
    [
      stopped(member(1, 0), Stopping::Aborting),
      Action::Cancel(member(1, 0)),
      Action::Disarm(Timer::Sample),
      finish(0),
    ]
  );
}

#[test]
fn t4_a_deadlines_grace_waits_for_no_last_flush() {
  let mut supervisor = running(&team(), 1, MemberKind::Task);
  supervisor.handle(secs(5), stop_by(10, Some(3)));
  // Its one member has left: the last flush is asked for, and has not returned.
  supervisor.handle(secs(6), exited(member(0, 0)));
  assert_eq!(
    supervisor.handle(secs(15), fired(Timer::Deadline)),
    [
      Action::Refuse(Unanswered::Stopped(Stopping::Aborting)),
      Action::Close,
      Action::Sweep(Unanswered::Stopped(Stopping::Aborting)),
      Action::Arm(Timer::Grace, secs(18)),
      Action::Disarm(Timer::Sample),
      Action::Disarm(Timer::Grace),
      finish(0),
    ]
  );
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
fn t5_an_abort_asked_for_in_a_graceful_stop_brings_its_own_grace() {
  // The abort's grace; and the last action of its answer.
  let table = [
    (Some(2), Action::Arm(Timer::Grace, secs(13))),
    (None, finish(0)),
  ];
  for (grace, last) in table {
    let mut supervisor = running(&team(), 1, MemberKind::Task);
    supervisor.handle(secs(10), stop_by(60, Some(30)));
    let begun = supervisor.handle(secs(11), stop(Stopping::Aborting, grace));
    assert_eq!(begun.last(), Some(&last), "{grace:?}");
    // The deadline begins nothing after it.
    assert!(
      supervisor
        .handle(secs(12), fired(Timer::Deadline))
        .is_empty(),
      "{grace:?}"
    );
  }
}

#[test]
fn t6_at_the_graces_end_a_thread_still_there_is_left_behind() {
  let mut supervisor = running(&team(), 2, MemberKind::Thread);
  supervisor.handle(secs(10), stop(Stopping::Aborting, Some(5)));
  assert_eq!(
    supervisor.handle(secs(11), exited(member(0, 0))),
    [stopped(member(0, 0), Stopping::Aborting)]
  );
  assert_eq!(
    supervisor.handle(secs(15), fired(Timer::Grace)),
    [
      stopped(member(1, 0), Stopping::Aborting),
      Action::Tell(Event::Detached(member(1, 0))),
      Action::Disarm(Timer::Sample),
      finish(1),
    ]
  );
  assert_eq!(supervisor.state(MemberIndex::new(1)), MemberState::Detached);
}

#[test]
fn t6_the_last_member_to_exit_in_an_aborting_stop_ends_it() {
  let mut supervisor = running(&team(), 1, MemberKind::Task);
  supervisor.handle(secs(10), stop(Stopping::Aborting, Some(5)));
  assert_eq!(
    supervisor.handle(secs(11), exited(member(0, 0))),
    [
      stopped(member(0, 0), Stopping::Aborting),
      Action::Disarm(Timer::Sample),
      Action::Disarm(Timer::Grace),
      finish(0),
    ]
  );
}

#[test]
fn t6_no_member_is_fenced_in_an_aborting_stop() {
  let team = quiet().with_stall_timeout(Override::Document, Limit::After(Duration::from_secs(1)));
  let mut supervisor = running(&team, 1, MemberKind::Thread);
  supervisor.handle(secs(5), stop(Stopping::Aborting, Some(30)));
  assert!(
    supervisor
      .handle(secs(10), calling(member(0, 0), 1))
      .is_empty()
  );
  assert!(
    supervisor
      .handle(secs(11), calling(member(0, 0), 1))
      .is_empty()
  );
  assert_eq!(
    supervisor.handle(secs(35), fired(Timer::Grace)),
    [
      stopped(member(0, 0), Stopping::Aborting),
      Action::Tell(Event::Detached(member(0, 0))),
      Action::Disarm(Timer::Sample),
      finish(1),
    ]
  );
}

#[test]
fn t6_an_abort_waits_for_no_fenced_member() {
  let short = quiet().with_stall_timeout(Override::Document, Limit::After(Duration::from_secs(1)));
  let mut supervisor = running(&short, 1, MemberKind::Task);
  supervisor.handle(secs(10), calling(member(0, 0), 1));
  supervisor.handle(secs(11), calling(member(0, 0), 1));
  supervisor.handle(secs(11), Input::Fenced(member(0, 0)));
  let aborted = Unanswered::Stopped(Stopping::Aborting);
  assert_eq!(
    supervisor.handle(secs(11), stop(Stopping::Aborting, Some(30))),
    [
      Action::Refuse(aborted.clone()),
      Action::Close,
      Action::Sweep(aborted),
      Action::Signal(member(0, 0)),
      Action::Arm(Timer::Grace, secs(41)),
      Action::Disarm(Timer::Sample),
      Action::Disarm(Timer::Grace),
      finish(0),
    ]
  );
  assert_eq!(supervisor.phase(), Phase::Stopped);
}

#[test]
fn t6_the_grace_ends_at_the_last_leaving_members_end_beside_a_fenced_peer() {
  let short = quiet().with_stall_timeout(Override::Document, Limit::After(Duration::from_secs(1)));
  let mut supervisor = running(&short, 2, MemberKind::Task);
  supervisor.handle(secs(10), calling(member(0, 0), 1));
  supervisor.handle(secs(11), calling(member(0, 0), 1));
  supervisor.handle(secs(11), Input::Fenced(member(0, 0)));
  let aborted = Unanswered::Stopped(Stopping::Aborting);
  assert_eq!(
    supervisor.handle(secs(11), stop(Stopping::Aborting, Some(10))),
    [
      Action::Refuse(aborted.clone()),
      Action::Close,
      Action::Sweep(aborted),
      Action::Signal(member(0, 0)),
      Action::Signal(member(1, 0)),
      Action::Arm(Timer::Grace, secs(21)),
    ]
  );
  // No sample comes between: one at 12 s would take member 0 out of service.
  assert_eq!(
    supervisor.handle(secs(12), exited(member(1, 0))),
    [
      stopped(member(1, 0), Stopping::Aborting),
      Action::Disarm(Timer::Sample),
      Action::Disarm(Timer::Grace),
      finish(0),
    ]
  );
  assert_eq!(
    supervisor.state(MemberIndex::new(0)),
    MemberState::Cancelling
  );
}

#[test]
fn t6_the_grace_waits_for_a_member_that_still_builds() {
  let mut supervisor = rebuilding(2);
  let aborted = Unanswered::Stopped(Stopping::Aborting);
  assert_eq!(
    supervisor.handle(secs(6), stop(Stopping::Aborting, Some(10))),
    [
      Action::Refuse(aborted.clone()),
      Action::Close,
      Action::Sweep(aborted),
      Action::Signal(member(0, 1)),
      Action::Signal(member(1, 0)),
      Action::Arm(Timer::Grace, secs(16)),
    ]
  );
  assert_eq!(
    supervisor.handle(secs(7), exited(member(1, 0))),
    [stopped(member(1, 0), Stopping::Aborting)]
  );
  assert_eq!(supervisor.phase(), Phase::Aborting);
  assert_eq!(
    supervisor.handle(secs(8), exited(member(0, 1))),
    [
      never_enlisted(member(0, 1)),
      Action::Disarm(Timer::Sample),
      Action::Disarm(Timer::Grace),
      finish(0),
    ]
  );
}

#[test]
fn t6_a_stale_end_fact_leaves_the_grace() {
  let mut supervisor = running(&team(), 2, MemberKind::Task);
  supervisor.handle(secs(5), Input::Fact(Fact::Crashed(member(0, 0))));
  let next = rebuilt(&mut supervisor, 0, secs(5));
  supervisor.handle(secs(11), stop(Stopping::Aborting, Some(30)));
  assert!(
    supervisor
      .handle(secs(13), Input::Fact(Fact::Crashed(member(0, 0))))
      .is_empty()
  );
  assert_eq!(supervisor.phase(), Phase::Aborting);
  assert_eq!(
    supervisor.handle(secs(14), exited(next)),
    [stopped(next, Stopping::Aborting)]
  );
  assert_eq!(
    supervisor.handle(secs(15), exited(member(1, 0))),
    [
      stopped(member(1, 0), Stopping::Aborting),
      Action::Disarm(Timer::Sample),
      Action::Disarm(Timer::Grace),
      finish(0),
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
fn t8_a_dead_teams_deadline_finishes_whatever_its_grace() {
  let mut supervisor = dead();
  supervisor.handle(secs(20), stop_by(10, Some(5)));
  assert_eq!(
    supervisor.handle(secs(30), fired(Timer::Deadline)),
    [Action::Disarm(Timer::Sample), finish(0)]
  );
}

#[test]
fn t8_an_aborting_stop_of_a_dead_team_finishes() {
  let mut supervisor = dead();
  assert_eq!(
    supervisor.handle(secs(20), stop(Stopping::Aborting, None)),
    [Action::Disarm(Timer::Sample), finish(0)]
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
fn t10_the_earlier_deadline_stands_with_its_own_grace() {
  // The deadline and the grace of the first stop, and of a second one a second later; and what
  // stands: the deadline's moment, and its grace.
  let table = [
    ((60, Some(5)), (29, Some(9)), (40, Some(9))),
    ((30, Some(5)), (59, Some(1)), (40, Some(5))),
    ((30, Some(5)), (59, None), (40, Some(5))),
    ((60, Some(5)), (29, None), (40, None)),
    ((30, None), (59, Some(5)), (40, None)),
    // At one moment, the shorter grace, and none is the shortest.
    ((30, Some(5)), (29, Some(2)), (40, Some(2))),
    ((30, Some(2)), (29, Some(5)), (40, Some(2))),
    ((30, Some(5)), (29, None), (40, None)),
    ((30, None), (29, Some(5)), (40, None)),
  ];
  for (first, second, (due, grace)) in table {
    let mut supervisor = running(&team(), 1, MemberKind::Task);
    let mut armed: Vec<Action> = Vec::new();
    for (now, (deadline, grace)) in [(10, first), (11, second)] {
      armed.extend(supervisor.handle(secs(now), stop_by(deadline, grace)));
    }
    let last = armed
      .iter()
      .rfind(|action| matches!(action, Action::Arm(Timer::Deadline, _)));
    assert_eq!(
      last,
      Some(&Action::Arm(Timer::Deadline, secs(due))),
      "{first:?}, then {second:?}"
    );
    let begun = supervisor
      .handle(secs(due), fired(Timer::Deadline))
      .into_iter()
      .find(|action| matches!(action, Action::Arm(Timer::Grace, _)));
    assert_eq!(
      begun,
      grace.map(|grace| Action::Arm(Timer::Grace, secs(due + grace))),
      "{first:?}, then {second:?}"
    );
  }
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
  supervisor.handle(secs(6), exited(member(0, 0)));
  assert_eq!(
    supervisor.handle(secs(7), Input::Fact(Fact::Flushed(0))),
    [Action::Disarm(Timer::Sample), finish(0)]
  );
}

#[test]
fn t11_the_last_flush_of_a_replaced_flusher_is_dropped() {
  let mut supervisor = running(&team(), 1, MemberKind::Task);
  supervisor.handle(secs(5), stop(Stopping::Graceful, None));
  supervisor.handle(secs(6), exited(member(0, 0)));
  supervisor.handle(secs(7), flusher(0, true, 4));
  assert_eq!(
    supervisor.handle(secs(8), flusher(0, true, 4)),
    [Action::SpawnFlusher, Action::Flush { last: true }]
  );
  assert!(
    supervisor
      .handle(secs(9), Input::Fact(Fact::Flushed(0)))
      .is_empty()
  );
  assert_eq!(
    supervisor.handle(secs(10), Input::Fact(Fact::Flushed(1))),
    [Action::Disarm(Timer::Sample), finish(0)]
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
fn f2_a_flusher_that_ends_after_the_last_flush_was_asked_is_replaced() {
  let mut supervisor = running(&team(), 1, MemberKind::Task);
  supervisor.handle(secs(5), stop(Stopping::Graceful, None));
  supervisor.handle(secs(6), exited(member(0, 0)));
  // An end is no `Flushed`: the next flusher is asked for the last flush, and the stop goes on.
  assert_eq!(
    supervisor.handle(secs(7), Input::Fact(Fact::FlusherEnded(0))),
    [Action::SpawnFlusher, Action::Flush { last: true }, defect()]
  );
  assert_eq!(supervisor.phase(), Phase::Graceful);
  assert_eq!(
    supervisor.handle(secs(8), Input::Fact(Fact::Flushed(1))),
    [Action::Disarm(Timer::Sample), finish(0)]
  );
}

#[test]
fn f1_a_flusher_that_ends_with_no_generation_left_stops_the_team() {
  let mut supervisor = running(&team(), 2, MemberKind::Task);
  supervisor.flusher.spawned = u64::MAX;
  assert_eq!(
    supervisor.handle(secs(5), Input::Fact(Fact::FlusherEnded(0))),
    [
      Action::SpawnFlusher,
      Action::Flush { last: false },
      defect()
    ]
  );
  let aborted = Unanswered::Stopped(Stopping::Aborting);
  assert_eq!(
    supervisor.handle(secs(6), Input::Fact(Fact::FlusherEnded(u64::MAX))),
    [
      defect(),
      spent(),
      Action::Refuse(aborted.clone()),
      Action::Close,
      Action::Sweep(aborted),
      Action::Signal(member(0, 0)),
      Action::Signal(member(1, 0)),
      stopped(member(0, 0), Stopping::Aborting),
      Action::Cancel(member(0, 0)),
      stopped(member(1, 0), Stopping::Aborting),
      Action::Cancel(member(1, 0)),
      Action::Disarm(Timer::Sample),
      finish(0),
    ]
  );
  assert_eq!(supervisor.phase(), Phase::Stopped);
}

#[test]
fn f3_a_flusher_that_stands_with_no_generation_left_stops_the_team() {
  let mut supervisor = running(&team(), 1, MemberKind::Task);
  supervisor.flusher.spawned = u64::MAX;
  supervisor.handle(secs(2), flusher(0, true, 4));
  assert_eq!(
    supervisor.handle(secs(3), flusher(0, true, 4)),
    [Action::SpawnFlusher, Action::Flush { last: false }]
  );
  supervisor.handle(secs(4), flusher(u64::MAX, true, 4));
  let aborted = Unanswered::Stopped(Stopping::Aborting);
  assert_eq!(
    supervisor.handle(secs(5), flusher(u64::MAX, true, 4)),
    [
      spent(),
      Action::Refuse(aborted.clone()),
      Action::Close,
      Action::Sweep(aborted),
      Action::Signal(member(0, 0)),
      stopped(member(0, 0), Stopping::Aborting),
      Action::Cancel(member(0, 0)),
      Action::Disarm(Timer::Sample),
      finish(0),
    ]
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
    supervisor.handle(secs(19), Input::Fact(Fact::Flushed(0))),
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

/// A sample, a rebuild, a deadline and a grace whose moment lies past the clock's last one arm no
/// timer. The grace is not over at once: it ends with the early end that follows an input, once
/// nobody is left that it waits for.
#[test]
fn no_timer_is_armed_for_a_moment_the_clock_cannot_read() {
  let mut supervisor = running(&team(), 2, MemberKind::Task);
  supervisor.handle(secs(5), lost(member(0, 0), TurnKind::Fresh, 1, None));
  let next = rebuilt(&mut supervisor, 0, secs(5));
  let eve = Moment::from_nanos(u64::MAX - 1);
  let last = Moment::from_nanos(u64::MAX);
  assert!(supervisor.handle(eve, fired(Timer::Sample)).is_empty());
  let own = panicked(next, 1);
  assert_eq!(
    supervisor.handle(eve, lost(next, TurnKind::Fresh, 1, None)),
    [reclaimed(&own), told_lost(own, 2, eve)]
  );
  assert_eq!(supervisor.state(MemberIndex::new(0)), MemberState::Backoff);
  assert_eq!(
    supervisor.handle(eve, stop(Stopping::Graceful, Some(5))),
    [
      Action::Refuse(Unanswered::Stopped(Stopping::Graceful)),
      Action::Close,
    ]
  );
  let aborted = Unanswered::Stopped(Stopping::Aborting);
  assert_eq!(
    supervisor.handle(eve, stop(Stopping::Aborting, Some(30))),
    [
      Action::Refuse(aborted.clone()),
      Action::Close,
      Action::Sweep(aborted),
      Action::Signal(member(1, 0)),
    ]
  );
  assert_eq!(supervisor.phase(), Phase::Aborting);
  assert_eq!(
    supervisor.handle(last, exited(member(1, 0))),
    [stopped(member(1, 0), Stopping::Aborting), finish(0)]
  );
}

/// A grace whose end the clock cannot read has no timer to go off. Fired all the same, as its
/// driver does once the runtime sets no timer, it is over as any other. In service there is none.
#[test]
fn a_grace_that_armed_no_timer_is_over_once_it_is_fired() {
  let mut supervisor = running(&team(), 2, MemberKind::Task);
  assert!(supervisor.handle(secs(4), fired(Timer::Grace)).is_empty());
  let endless = Input::Stop {
    stopping: Stopping::Aborting,
    limit: Some(Duration::MAX),
    grace: None,
  };
  let aborted = Unanswered::Stopped(Stopping::Aborting);
  assert_eq!(
    supervisor.handle(secs(5), endless),
    [
      Action::Refuse(aborted.clone()),
      Action::Close,
      Action::Sweep(aborted),
      Action::Signal(member(0, 0)),
      Action::Signal(member(1, 0)),
    ]
  );
  assert_eq!(
    supervisor.handle(secs(6), fired(Timer::Grace)),
    [
      stopped(member(0, 0), Stopping::Aborting),
      Action::Cancel(member(0, 0)),
      stopped(member(1, 0), Stopping::Aborting),
      Action::Cancel(member(1, 0)),
      Action::Disarm(Timer::Sample),
      finish(0),
    ]
  );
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
    supervisor.handle(secs(7), exited(member(1, 0)));
    let (closed, detached) = match kind {
      MemberKind::Task => (Action::Cancel(member(0, 1)), 0),
      MemberKind::Thread => (Action::Tell(Event::Detached(member(0, 1))), 1),
    };
    assert_eq!(
      supervisor.handle(secs(8), Input::Fact(Fact::Flushed(0))),
      [
        never_enlisted(member(0, 1)),
        closed,
        Action::Disarm(Timer::Sample),
        finish(detached),
      ]
    );
    assert!((0..2).all(|index| supervisor.state(MemberIndex::new(index)) != MemberState::Building));
  }
}

#[test]
fn s9_a_silence_past_the_notice_is_told_once() {
  let mut supervisor = running(&team(), 1, MemberKind::Task);
  assert!(
    supervisor
      .handle(secs(10), calling(member(0, 0), 1))
      .is_empty()
  );
  let stall = Stall::in_call(
    member(0, 0),
    Duration::from_secs(30),
    Duration::from_secs(2),
    1,
  );
  assert_eq!(
    supervisor.handle(secs(40), calling(member(0, 0), 1)),
    [Action::Tell(Event::Slow(stall))]
  );
  assert!(
    supervisor
      .handle(secs(41), calling(member(0, 0), 1))
      .is_empty()
  );
}

#[test]
fn s9_a_member_woken_and_not_run_past_the_notice_is_told_starved() {
  let mut supervisor = running(&team(), 1, MemberKind::Task);
  let woken = || sampled(vec![read(member(0, 0), EMITTING, run(true, false, 4), 1)]);
  supervisor.handle(secs(10), woken());
  supervisor.handle(secs(11), woken());
  let stall = Stall::starved(member(0, 0), Duration::from_secs(30), Duration::ZERO, 1);
  assert_eq!(
    supervisor.handle(secs(40), woken()),
    [Action::Tell(Event::Slow(stall))]
  );
}

/// Under a wait's word the notice measures a wake on one heartbeat, as the fence does. A new
/// heartbeat starts the measure again, and its notice with it.
#[test]
fn s9_a_wake_under_a_wait_is_measured_on_one_heartbeat() {
  let team = quiet()
    .with_stall_notice(Some(Duration::from_secs(10)))
    .with_stall_timeout(Override::Document, Limit::Unlimited);
  let (mut supervisor, _) = Supervisor::launch(&team, width(1), MemberKind::Task, secs(0));
  supervisor.handle(secs(0), built(member(0, 0)));
  let woken = |heartbeat| sampled(vec![read(member(0, 0), heartbeat, run(true, false, 7), 1)]);
  assert!(supervisor.handle(secs(0), woken(EMITTING)).is_empty());
  assert_eq!(
    supervisor.handle(secs(9), woken(REQUESTING)),
    [Action::PassOn {
      member: member(0, 0),
      standing: Standing::Woken
    }]
  );
  assert!(supervisor.handle(secs(10), woken(REQUESTING)).is_empty());
  let starved = Stall::starved(member(0, 0), Duration::from_secs(10), Duration::ZERO, 1);
  assert_eq!(
    supervisor.handle(secs(19), woken(REQUESTING)),
    [Action::Tell(Event::Slow(starved.clone()))]
  );
  assert!(supervisor.handle(secs(20), woken(EMITTING)).is_empty());
  assert_eq!(
    supervisor.handle(secs(30), woken(EMITTING)),
    [Action::Tell(Event::Slow(starved))]
  );
}

#[test]
fn s9_a_call_woken_on_every_count_is_told_at_its_notice() {
  let team = team().with_stall_notice(Some(Duration::from_secs(3)));
  let mut supervisor = running(&team, 1, MemberKind::Task);
  let woken = |polls| sampled(vec![read(member(0, 0), CALL, run(true, false, polls), 1)]);
  assert!(supervisor.handle(secs(10), woken(1)).is_empty());
  assert!(supervisor.handle(secs(11), woken(2)).is_empty());
  let turn = Stall::busy(
    member(0, 0),
    Duration::from_secs(2),
    Duration::from_secs(3),
    1,
  );
  assert_eq!(
    supervisor.handle(secs(12), woken(3)),
    [Action::Tell(Event::Slow(turn))]
  );
  let call = Stall::in_call(
    member(0, 0),
    Duration::from_secs(3),
    Duration::from_secs(4),
    1,
  );
  assert_eq!(
    supervisor.handle(secs(13), woken(4)),
    [Action::Tell(Event::Slow(call))]
  );
  assert!(supervisor.handle(secs(14), woken(5)).is_empty());
}

#[test]
fn s9_a_polls_silence_is_read_within_one_heartbeat() {
  let team = team().with_stall_notice(Some(Duration::from_secs(10)));
  let mut supervisor = running(&team, 1, MemberKind::Task);
  let polling = |heartbeat| sampled(vec![read(member(0, 0), heartbeat, run(false, true, 7), 1)]);
  let progress = |count| polling(Reading { count, ..CALL });
  assert!(supervisor.handle(secs(10), progress(1)).is_empty());
  assert!(supervisor.handle(secs(19), progress(2)).is_empty());
  assert!(supervisor.handle(secs(20), polling(EMITTING)).is_empty());
  assert!(supervisor.handle(secs(21), polling(EMITTING)).is_empty());
  let stall = Stall::in_poll(
    member(0, 0),
    Duration::from_secs(10),
    Duration::from_secs(2),
    1,
  );
  assert_eq!(
    supervisor.handle(secs(30), polling(EMITTING)),
    [Action::Tell(Event::Slow(stall))]
  );
}

#[test]
fn s9_a_call_woken_once_is_not_yet_starved() {
  let team = team().with_stall_notice(Some(Duration::ZERO));
  let mut supervisor = running(&team, 1, MemberKind::Task);
  let call = |woken, in_poll| sampled(vec![read(member(0, 0), CALL, run(woken, in_poll, 4), 1)]);
  supervisor.handle(secs(10), call(false, true));
  let silent = Stall::in_call(
    member(0, 0),
    Duration::from_secs(1),
    Duration::from_secs(2),
    1,
  );
  assert_eq!(
    supervisor.handle(secs(11), call(true, false)),
    [Action::Tell(Event::Slow(silent))]
  );
  let starved = Stall::starved(
    member(0, 0),
    Duration::from_secs(1),
    Duration::from_secs(3),
    1,
  );
  assert_eq!(
    supervisor.handle(secs(12), call(true, false)),
    [
      Action::Tell(Event::Slow(starved)),
      Action::PassOn {
        member: member(0, 0),
        standing: Standing::Woken
      },
    ]
  );
}

#[test]
fn s9_one_sample_never_proves_a_calls_silence() {
  let team = team().with_stall_notice(Some(Duration::ZERO));
  let mut supervisor = running(&team, 1, MemberKind::Task);
  let reading = |heartbeat| sampled(vec![read(member(0, 0), heartbeat, IN_CALL, 1)]);
  supervisor.handle(secs(10), reading(Reading { count: 1, ..CALL }));
  assert!(supervisor.handle(secs(11), reading(CALL)).is_empty());
  let silent = Stall::in_call(
    member(0, 0),
    Duration::from_secs(1),
    Duration::from_secs(3),
    1,
  );
  assert_eq!(
    supervisor.handle(secs(12), reading(CALL)),
    [Action::Tell(Event::Slow(silent))]
  );
}

#[test]
fn s9_a_wait_inside_a_poll_once_is_not_yet_silent() {
  let team = team().with_stall_notice(Some(Duration::ZERO));
  let mut supervisor = running(&team, 1, MemberKind::Task);
  let polling = || sampled(vec![read(member(0, 0), EMITTING, run(false, true, 7), 1)]);
  assert!(supervisor.handle(secs(10), polling()).is_empty());
  let half = Duration::from_millis(500);
  let silent = Stall::in_poll(member(0, 0), half, Duration::ZERO, 1);
  assert_eq!(
    supervisor.handle(after(secs(10), half), polling()),
    [Action::Tell(Event::Slow(silent))]
  );
}

#[test]
fn s9b_a_turn_that_works_past_the_notice_is_told_once() {
  let team = team().with_stall_notice(Some(Duration::from_secs(3)));
  let mut supervisor = running(&team, 1, MemberKind::Task);
  let progress = |count| {
    let heartbeat = Reading { count, ..CALL };
    sampled(vec![read(member(0, 0), heartbeat, IN_CALL, 1)])
  };
  assert!(supervisor.handle(secs(10), progress(1)).is_empty());
  assert!(supervisor.handle(secs(11), progress(2)).is_empty());
  let stall = Stall::busy(member(0, 0), Duration::ZERO, Duration::from_secs(3), 1);
  assert_eq!(
    supervisor.handle(secs(12), progress(3)),
    [Action::Tell(Event::Slow(stall))]
  );
  assert!(supervisor.handle(secs(13), progress(4)).is_empty());
}

/// A sample that reads `Working` credits its turn the time since that generation's sample before
/// it, and a sample period at most. Two samples half a period apart credit half a period.
#[test]
fn s9b_a_sample_credits_no_more_than_the_time_since_the_sample_before() {
  let team = team().with_stall_notice(Some(Duration::from_secs(2)));
  let mut supervisor = running(&team, 1, MemberKind::Task);
  let progress = |count| {
    let heartbeat = Reading { count, ..CALL };
    sampled(vec![read(member(0, 0), heartbeat, IN_CALL, 1)])
  };
  let half = Duration::from_millis(500);
  assert!(supervisor.handle(secs(10), progress(1)).is_empty());
  assert!(
    supervisor
      .handle(after(secs(10), half), progress(2))
      .is_empty()
  );
  let stall = Stall::busy(member(0, 0), Duration::ZERO, Duration::from_secs(2), 1);
  assert_eq!(
    supervisor.handle(secs(11), progress(3)),
    [Action::Tell(Event::Slow(stall))]
  );
  assert!(supervisor.handle(secs(12), progress(4)).is_empty());
}

#[test]
fn s9b_a_turns_notice_differs_from_a_silences_at_one_sample() {
  let team = team().with_stall_notice(Some(Duration::from_secs(2)));
  let mut supervisor = running(&team, 1, MemberKind::Task);
  assert!(
    supervisor
      .handle(secs(10), calling(member(0, 0), 1))
      .is_empty()
  );
  let two = Duration::from_secs(2);
  assert_eq!(
    supervisor.handle(secs(12), calling(member(0, 0), 1)),
    [
      Action::Tell(Event::Slow(Stall::in_call(member(0, 0), two, two, 1))),
      Action::Tell(Event::Slow(Stall::busy(member(0, 0), two, two, 1))),
    ]
  );
}

#[test]
fn s9c_a_call_silent_past_the_stall_timeout_is_fenced() {
  let mut supervisor = running(&quiet(), 1, MemberKind::Task);
  assert!(
    supervisor
      .handle(secs(10), calling(member(0, 0), 1))
      .is_empty()
  );
  assert!(
    supervisor
      .handle(secs(69), calling(member(0, 0), 1))
      .is_empty()
  );
  assert_eq!(
    supervisor.handle(secs(70), calling(member(0, 0), 1)),
    [Action::Fence {
      member: member(0, 0),
      from: CALL
    }]
  );
}

#[test]
fn s9d_a_member_woken_and_not_run_for_a_period_is_passed_on_once() {
  let mut supervisor = running(&quiet(), 1, MemberKind::Task);
  let woken = || sampled(vec![read(member(0, 0), EMITTING, run(true, false, 4), 1)]);
  assert!(supervisor.handle(secs(10), woken()).is_empty());
  assert_eq!(
    supervisor.handle(secs(11), woken()),
    [Action::PassOn {
      member: member(0, 0),
      standing: Standing::Woken
    }]
  );
  assert!(supervisor.handle(secs(12), woken()).is_empty());
}

/// A team of one, sampled twice, a period apart, with three readings: member 1's, which names no
/// member of the team; member 0's, woken and not run; and a second of member 0's, on another
/// heartbeat, which would pass nothing on. It answers what the first two alone answer.
#[test]
fn a_sample_reads_each_member_once_whatever_its_order() {
  let readings = [
    read(member(1, 0), CALL, IN_CALL, 1),
    read(member(0, 0), EMITTING, run(true, false, 4), 1),
    read(member(0, 0), CALL, IN_CALL, 2),
  ];
  let mut every_reading = running(&quiet(), 1, MemberKind::Task);
  let mut the_first_two = running(&quiet(), 1, MemberKind::Task);
  let passed = Action::PassOn {
    member: member(0, 0),
    standing: Standing::Woken,
  };
  for (now, answer) in [(secs(10), Vec::new()), (secs(11), vec![passed])] {
    assert_eq!(
      the_first_two.handle(now, sampled(readings[..2].to_vec())),
      answer
    );
    assert_eq!(
      every_reading.handle(now, sampled(readings.to_vec())),
      answer
    );
  }
}

#[test]
fn s9d_a_door_left_parked_under_working_for_a_period_is_passed_on() {
  let mut supervisor = running(&quiet(), 1, MemberKind::Task);
  let open = working(true, true, Some(Stage::Work));
  let parked = || {
    sampled(vec![Sample {
      parked: true,
      ..read(member(0, 0), open, run(false, false, 3), 1)
    }])
  };
  let passed = Action::PassOn {
    member: member(0, 0),
    standing: Standing::Parked,
  };
  assert!(supervisor.handle(secs(10), parked()).is_empty());
  assert_eq!(
    supervisor.handle(secs(11), parked()),
    core::slice::from_ref(&passed)
  );
  assert!(supervisor.handle(secs(12), parked()).is_empty());
  assert_eq!(supervisor.handle(secs(13), parked()), [passed]);
}

#[test]
fn s9e_no_fence_where_the_stall_timeout_is_unlimited() {
  let team = quiet().with_stall_timeout(Override::Document, Limit::Unlimited);
  let mut supervisor = running(&team, 1, MemberKind::Task);
  let woken = || sampled(vec![read(member(0, 0), EMITTING, run(true, false, 4), 1)]);
  assert!(supervisor.handle(secs(10), woken()).is_empty());
  assert_eq!(
    supervisor.handle(secs(11), woken()),
    [Action::PassOn {
      member: member(0, 0),
      standing: Standing::Woken
    }]
  );
  assert!(supervisor.handle(secs(1_000), woken()).is_empty());
}

#[test]
fn s9e_a_wait_woken_and_not_run_past_the_stall_timeout_is_fenced() {
  let mut supervisor = running(&quiet(), 1, MemberKind::Task);
  let woken = || sampled(vec![read(member(0, 0), EMITTING, run(true, false, 4), 1)]);
  supervisor.handle(secs(10), woken());
  supervisor.handle(secs(11), woken());
  assert_eq!(
    supervisor.handle(secs(70), woken()),
    [Action::Fence {
      member: member(0, 0),
      from: EMITTING
    }]
  );
}

#[test]
fn s9f_a_poll_that_stands_under_a_wait_past_the_stall_timeout_is_fenced() {
  let mut supervisor = running(&quiet(), 1, MemberKind::Task);
  let polling = || sampled(vec![read(member(0, 0), EMITTING, run(false, true, 7), 1)]);
  assert!(supervisor.handle(secs(10), polling()).is_empty());
  assert!(supervisor.handle(secs(11), polling()).is_empty());
  assert_eq!(
    supervisor.handle(secs(70), polling()),
    [Action::Fence {
      member: member(0, 0),
      from: EMITTING
    }]
  );
}

#[test]
fn s10_a_task_fenced_in_its_call_is_cancelled_and_its_lone_item_blamed() {
  let mut supervisor = running(&quiet(), 1, MemberKind::Task);
  supervisor.handle(secs(10), calling(member(0, 0), 1));
  supervisor.handle(secs(70), calling(member(0, 0), 1));
  let stalled = loss(member(0, 0), LossKind::Stalled, 1, "");
  assert_eq!(
    supervisor.handle(secs(70), Input::Fenced(member(0, 0))),
    [
      Action::Reclaim {
        member: member(0, 0),
        outcome: Some(Unanswered::Blamed(stalled.clone())),
      },
      Action::Cancel(member(0, 0)),
      told_lost(stalled, 1, secs(70)),
    ]
  );
  assert_eq!(supervisor.consecutive_losses(MemberIndex::new(0)), 1);
  assert_eq!(
    supervisor.state(MemberIndex::new(0)),
    MemberState::Cancelling
  );
}

#[test]
fn s10_a_fence_counts_the_loss_it_tells() {
  let mut supervisor = fenced_in_a_call(2, MemberKind::Task, 1);
  assert_eq!(supervisor.consecutive_losses(MemberIndex::new(0)), 1);
  supervisor.handle(secs(75), stop(Stopping::Graceful, None));
  assert!(
    supervisor
      .handle(secs(80), Input::Fact(Fact::Crashed(member(0, 0))))
      .is_empty()
  );
  assert_eq!(supervisor.state(MemberIndex::new(0)), MemberState::Exited);
  assert_eq!(supervisor.consecutive_losses(MemberIndex::new(0)), 1);
}

#[test]
fn s10_a_fence_spends_the_mark_of_a_loss_explained_before_it() {
  let mut supervisor = running(&quiet(), 2, MemberKind::Task);
  supervisor.handle(
    secs(5),
    lost(member(1, 0), TurnKind::Suspect, 1, Some(member(0, 0))),
  );
  supervisor.handle(secs(10), calling(member(0, 0), 1));
  supervisor.handle(secs(70), calling(member(0, 0), 1));
  let stalled = loss(member(0, 0), LossKind::Stalled, 1, "");
  assert_eq!(
    supervisor.handle(secs(70), Input::Fenced(member(0, 0))),
    [
      Action::Reclaim {
        member: member(0, 0),
        outcome: Some(Unanswered::Blamed(stalled.clone())),
      },
      Action::Cancel(member(0, 0)),
      told_lost(stalled, 0, secs(70)),
    ]
  );
  assert_eq!(supervisor.consecutive_losses(MemberIndex::new(0)), 0);
  assert_eq!(
    supervisor.handle(secs(71), Input::Fact(Fact::Crashed(member(0, 0)))),
    [rebuild_at(0, secs(71))]
  );
  assert_eq!(supervisor.consecutive_losses(MemberIndex::new(0)), 0);
}

#[test]
fn s5a_an_explanation_takes_out_a_loss_its_fence_counted() {
  let mut supervisor = fenced_in_a_call(2, MemberKind::Task, 1);
  assert_eq!(supervisor.consecutive_losses(MemberIndex::new(0)), 1);
  let suspect = panicked(member(1, 0), 1);
  assert_eq!(
    supervisor.handle(
      secs(71),
      lost(member(1, 0), TurnKind::Suspect, 1, Some(member(0, 0)))
    ),
    [
      reclaimed(&suspect),
      told_lost(suspect, 0, secs(71)),
      rebuild_at(1, secs(71))
    ]
  );
  assert_eq!(supervisor.consecutive_losses(MemberIndex::new(0)), 0);
  assert_eq!(
    supervisor.handle(secs(72), Input::Fact(Fact::Crashed(member(0, 0)))),
    [rebuild_at(0, secs(72))]
  );
  assert_eq!(supervisor.consecutive_losses(MemberIndex::new(0)), 0);
}

#[test]
fn s11_the_end_of_a_cancelled_task_counts_its_loss_once() {
  let mut supervisor = fenced_in_a_call(1, MemberKind::Task, 1);
  assert_eq!(supervisor.consecutive_losses(MemberIndex::new(0)), 1);
  assert_eq!(
    supervisor.handle(secs(71), Input::Fact(Fact::Crashed(member(0, 0)))),
    [rebuild_at(0, secs(71))]
  );
  assert_eq!(supervisor.consecutive_losses(MemberIndex::new(0)), 1);
}

#[test]
fn s11_an_end_fact_of_another_kind_is_read_as_that_end() {
  let mut supervisor = fenced_in_a_call(1, MemberKind::Task, 1);
  assert_eq!(
    supervisor.handle(secs(71), lost(member(0, 0), TurnKind::Fresh, 1, None)),
    [rebuild_at(0, secs(71))]
  );
  assert_eq!(supervisor.consecutive_losses(MemberIndex::new(0)), 1);
}

#[test]
fn s11_a_lost_read_as_the_end_still_explains_the_loss_it_names() {
  let mut supervisor = running(&quiet(), 2, MemberKind::Task);
  supervisor.handle(secs(5), lost(member(1, 0), TurnKind::Fresh, 1, None));
  assert_eq!(supervisor.consecutive_losses(MemberIndex::new(1)), 1);
  supervisor.handle(secs(10), calling(member(0, 0), 1));
  supervisor.handle(secs(70), calling(member(0, 0), 1));
  supervisor.handle(secs(70), Input::Fenced(member(0, 0)));
  assert_eq!(supervisor.consecutive_losses(MemberIndex::new(0)), 1);
  let suspect = lost(member(0, 0), TurnKind::Suspect, 1, Some(member(1, 0)));
  assert_eq!(
    supervisor.handle(secs(71), suspect),
    [rebuild_at(0, secs(71))]
  );
  assert_eq!(supervisor.consecutive_losses(MemberIndex::new(0)), 0);
  assert_eq!(supervisor.consecutive_losses(MemberIndex::new(1)), 0);
}

#[test]
fn s11_an_end_that_explains_a_loss_retires_nobody() {
  let mut supervisor = running(&quiet().with_restart_limit(2), 2, MemberKind::Task);
  supervisor.handle(secs(5), lost(member(1, 0), TurnKind::Fresh, 1, None));
  rebuilt(&mut supervisor, 1, secs(5));
  supervisor.handle(secs(6), lost(member(0, 0), TurnKind::Fresh, 1, None));
  let fenced = rebuilt(&mut supervisor, 0, secs(6));
  supervisor.handle(secs(10), calling(fenced, 1));
  supervisor.handle(secs(70), calling(fenced, 1));
  let stalled = loss(fenced, LossKind::Stalled, 1, "");
  assert_eq!(
    supervisor.handle(secs(70), Input::Fenced(fenced)),
    [
      Action::Reclaim {
        member: fenced,
        outcome: Some(Unanswered::Blamed(stalled.clone())),
      },
      Action::Cancel(fenced),
      told_lost(stalled, 2, secs(70)),
    ]
  );
  assert_eq!(supervisor.consecutive_losses(MemberIndex::new(0)), 2);
  let suspect = lost(fenced, TurnKind::Suspect, 1, Some(member(1, 0)));
  assert_eq!(
    supervisor.handle(secs(71), suspect),
    [rebuild_at(0, secs(71))]
  );
  assert_eq!(supervisor.state(MemberIndex::new(0)), MemberState::Backoff);
  assert_eq!(supervisor.consecutive_losses(MemberIndex::new(0)), 1);
  assert_eq!(supervisor.consecutive_losses(MemberIndex::new(1)), 0);
}

/// The restart limit is read at the next counted loss, and a fence counts its loss: a limit changed
/// between the fence and its generation's end does not move the member's verdict.
#[test]
fn s7_a_fenced_loss_retires_by_the_limit_in_force_at_its_count() {
  let mut supervisor = running(&quiet().with_restart_limit(1), 2, MemberKind::Task);
  supervisor.handle(secs(10), calling(member(0, 0), 1));
  supervisor.handle(secs(70), calling(member(0, 0), 1));
  let stalled = loss(member(0, 0), LossKind::Stalled, 1, "");
  assert_eq!(
    supervisor.handle(secs(70), Input::Fenced(member(0, 0))),
    [
      Action::Reclaim {
        member: member(0, 0),
        outcome: Some(Unanswered::Blamed(stalled.clone())),
      },
      Action::Cancel(member(0, 0)),
      told_lost(stalled, 1, secs(70)),
    ]
  );
  assert!(
    supervisor
      .handle(secs(71), Input::Changed(Change::RestartLimit(2)))
      .is_empty()
  );
  let retirement = retired(member(0, 0), RetirementCause::RestartLimit);
  assert_eq!(
    supervisor.handle(secs(72), Input::Fact(Fact::Crashed(member(0, 0)))),
    [told_retired(&retirement)]
  );
  assert_eq!(supervisor.state(MemberIndex::new(0)), MemberState::Retired);
}

/// A member's verdict reads the count where it runs. A fence's count that reached the limit is no
/// verdict: an explanation of an older loss of the member's, between the fence and the end, has
/// left the count, and the member is built again.
#[test]
fn s7_a_fenced_end_reads_the_count_as_it_then_stands() {
  let mut supervisor = running(&quiet().with_restart_limit(2), 2, MemberKind::Task);
  supervisor.handle(secs(5), lost(member(0, 0), TurnKind::Fresh, 2, None));
  let fenced = rebuilt(&mut supervisor, 0, secs(5));
  supervisor.handle(secs(10), calling(fenced, 1));
  supervisor.handle(secs(70), calling(fenced, 1));
  let stalled = loss(fenced, LossKind::Stalled, 1, "");
  assert_eq!(
    supervisor.handle(secs(70), Input::Fenced(fenced)),
    [
      Action::Reclaim {
        member: fenced,
        outcome: Some(Unanswered::Blamed(stalled.clone())),
      },
      Action::Cancel(fenced),
      told_lost(stalled, 2, secs(70)),
    ]
  );
  assert_eq!(supervisor.consecutive_losses(MemberIndex::new(0)), 2);
  let suspect = panicked(member(1, 0), 1);
  assert_eq!(
    supervisor.handle(
      secs(71),
      lost(member(1, 0), TurnKind::Suspect, 1, Some(member(0, 0)))
    ),
    [
      reclaimed(&suspect),
      told_lost(suspect, 0, secs(71)),
      rebuild_at(1, secs(71))
    ]
  );
  assert_eq!(supervisor.consecutive_losses(MemberIndex::new(0)), 1);
  assert_eq!(
    supervisor.handle(secs(72), Input::Fact(Fact::Crashed(fenced))),
    [rebuild_at(0, secs(72))]
  );
  assert_eq!(supervisor.state(MemberIndex::new(0)), MemberState::Backoff);
  assert_eq!(supervisor.consecutive_losses(MemberIndex::new(0)), 1);
}

#[test]
fn s11_a_cancelled_task_that_never_yields_goes_out_of_service() {
  let mut supervisor = fenced_in_a_call(2, MemberKind::Task, 1);
  assert!(
    supervisor
      .handle(secs(129), calling(member(0, 0), 1))
      .is_empty()
  );
  assert_eq!(
    supervisor.handle(secs(130), calling(member(0, 0), 1)),
    [Action::Tell(Event::OutOfService(stalled_in_a_call(
      member(0, 0),
      1
    )))]
  );
  assert_eq!(
    supervisor.state(MemberIndex::new(0)),
    MemberState::OutOfService
  );
  assert_eq!(supervisor.consecutive_losses(MemberIndex::new(0)), 1);
}

#[test]
fn s11_a_cancelled_task_is_judged_at_a_sample_that_names_nobody() {
  let mut supervisor = fenced_in_a_call(2, MemberKind::Task, 1);
  assert!(supervisor.handle(secs(129), sampled(Vec::new())).is_empty());
  assert_eq!(
    supervisor.handle(secs(130), sampled(Vec::new())),
    [Action::Tell(Event::OutOfService(stalled_in_a_call(
      member(0, 0),
      1
    )))]
  );
  assert_eq!(
    supervisor.state(MemberIndex::new(0)),
    MemberState::OutOfService
  );
}

#[test]
fn s12_a_thread_fenced_in_its_call_goes_out_of_service() {
  let mut supervisor = running(&quiet(), 2, MemberKind::Thread);
  supervisor.handle(secs(10), calling(member(0, 0), 2));
  supervisor.handle(secs(70), calling(member(0, 0), 2));
  let stalled = loss(member(0, 0), LossKind::Stalled, 2, "");
  assert_eq!(
    supervisor.handle(secs(70), Input::Fenced(member(0, 0))),
    [
      reclaimed(&stalled),
      Action::Tell(Event::OutOfService(stalled_in_a_call(member(0, 0), 2))),
    ]
  );
  assert_eq!(
    supervisor.state(MemberIndex::new(0)),
    MemberState::OutOfService
  );
}

#[test]
fn s12_a_thread_fenced_in_a_graceful_stop_lets_the_stop_flush_last() {
  let mut supervisor = running(&quiet(), 1, MemberKind::Thread);
  supervisor.handle(secs(5), stop(Stopping::Graceful, None));
  supervisor.handle(secs(10), calling(member(0, 0), 1));
  supervisor.handle(secs(70), calling(member(0, 0), 1));
  let stalled = loss(member(0, 0), LossKind::Stalled, 1, "");
  assert_eq!(
    supervisor.handle(secs(70), Input::Fenced(member(0, 0))),
    [
      Action::Reclaim {
        member: member(0, 0),
        outcome: Some(Unanswered::Blamed(stalled)),
      },
      Action::Tell(Event::OutOfService(stalled_in_a_call(member(0, 0), 1))),
      Action::Sweep(Unanswered::Stopped(Stopping::Graceful)),
      Action::Flush { last: true },
    ]
  );
}

#[test]
fn s10_a_task_fenced_in_a_graceful_stop_lets_the_stop_flush_last() {
  let mut supervisor = running(&quiet(), 1, MemberKind::Task);
  supervisor.handle(secs(5), stop(Stopping::Graceful, None));
  supervisor.handle(secs(10), calling(member(0, 0), 1));
  supervisor.handle(secs(70), calling(member(0, 0), 1));
  let stalled = loss(member(0, 0), LossKind::Stalled, 1, "");
  assert_eq!(
    supervisor.handle(secs(70), Input::Fenced(member(0, 0))),
    [
      Action::Reclaim {
        member: member(0, 0),
        outcome: Some(Unanswered::Blamed(stalled.clone())),
      },
      Action::Cancel(member(0, 0)),
      told_lost(stalled, 0, secs(70)),
      Action::Sweep(Unanswered::Stopped(Stopping::Graceful)),
      Action::Flush { last: true },
    ]
  );
}

#[test]
fn s13_a_late_return_is_the_loss_and_the_member_is_rebuilt() {
  let mut supervisor = fenced_in_a_call(2, MemberKind::Thread, 1);
  let stalled = loss(member(0, 0), LossKind::Stalled, 1, "");
  assert_eq!(
    supervisor.handle(secs(80), Input::Fact(Fact::Late(member(0, 0)))),
    [told_lost(stalled, 1, secs(80)), rebuild_at(0, secs(80))]
  );
}

#[test]
fn s13_a_late_return_tells_the_very_loss_its_claims_read() {
  let mut supervisor = running(&quiet(), 2, MemberKind::Thread);
  supervisor.handle(secs(10), calling(member(0, 0), 1));
  supervisor.handle(secs(70), calling(member(0, 0), 1));
  let stalled = loss(member(0, 0), LossKind::Stalled, 1, "");
  assert_eq!(
    supervisor.handle(secs(70), Input::Fenced(member(0, 0))),
    [
      Action::Reclaim {
        member: member(0, 0),
        outcome: Some(Unanswered::Blamed(stalled.clone())),
      },
      Action::Tell(Event::OutOfService(stalled_in_a_call(member(0, 0), 1))),
    ]
  );
  assert_eq!(
    supervisor.handle(secs(80), Input::Fact(Fact::Late(member(0, 0)))),
    [told_lost(stalled, 1, secs(80)), rebuild_at(0, secs(80))]
  );
}

#[test]
fn s13_a_late_return_in_a_stop_tells_its_loss_with_the_count_unmoved() {
  let mut supervisor = fenced_in_a_call(2, MemberKind::Thread, 1);
  supervisor.handle(secs(75), stop(Stopping::Graceful, None));
  let stalled = loss(member(0, 0), LossKind::Stalled, 1, "");
  assert_eq!(
    supervisor.handle(secs(80), Input::Fact(Fact::Late(member(0, 0)))),
    [told_lost(stalled, 0, secs(80))]
  );
  assert_eq!(supervisor.state(MemberIndex::new(0)), MemberState::Exited);
  assert_eq!(supervisor.consecutive_losses(MemberIndex::new(0)), 0);
}

#[test]
fn s13_a_lost_read_as_the_end_tells_the_fences_loss() {
  let mut supervisor = running(&quiet(), 2, MemberKind::Thread);
  let idle = Reading {
    activity: Activity::Idle,
    stage: None,
    call: false,
    door: false,
    count: 3,
  };
  let waiting = || sampled(vec![read(member(0, 0), idle, run(false, true, 7), 0)]);
  supervisor.handle(secs(10), waiting());
  assert_eq!(
    supervisor.handle(secs(70), waiting()),
    [Action::Fence {
      member: member(0, 0),
      from: idle
    }]
  );
  supervisor.handle(secs(70), Input::Fenced(member(0, 0)));
  let lost = Input::Fact(Fact::Lost {
    member: member(0, 0),
    kind: LossKind::Panicked,
    turn: TurnKind::Fresh,
    left: 0,
    blamed: false,
    explains: None,
    reason: Utf8Bytes::from("decode failed"),
  });
  assert_eq!(
    supervisor.handle(secs(80), lost),
    [
      told_lost(loss(member(0, 0), LossKind::Stalled, 0, ""), 1, secs(80)),
      rebuild_at(0, secs(80)),
    ]
  );
}

#[test]
fn s13b_an_end_tells_what_the_fenced_claims_held() {
  let mut supervisor = fenced_in_a_call(2, MemberKind::Thread, 2);
  assert_eq!(
    supervisor.handle(secs(80), Input::Fact(Fact::Crashed(member(0, 0)))),
    [
      told_lost(loss(member(0, 0), LossKind::Stalled, 2, ""), 1, secs(80)),
      rebuild_at(0, secs(80)),
    ]
  );
  let mut supervisor = fenced_in_a_call(2, MemberKind::Thread, 2);
  assert_eq!(
    supervisor.handle(secs(80), lost(member(0, 0), TurnKind::Fresh, 3, None)),
    [
      told_lost(loss(member(0, 0), LossKind::Stalled, 2, ""), 1, secs(80)),
      rebuild_at(0, secs(80)),
    ]
  );
}

#[test]
fn s13_a_late_return_is_a_threads_alone() {
  let mut supervisor = fenced_in_a_call(2, MemberKind::Task, 1);
  supervisor.handle(secs(130), calling(member(0, 0), 1));
  assert_eq!(
    supervisor.state(MemberIndex::new(0)),
    MemberState::OutOfService
  );
  assert!(
    supervisor
      .handle(secs(135), Input::Fact(Fact::Late(member(0, 0))))
      .is_empty()
  );
  assert_eq!(supervisor.consecutive_losses(MemberIndex::new(0)), 1);
  assert_eq!(
    supervisor.handle(secs(140), Input::Fact(Fact::Crashed(member(0, 0)))),
    [rebuild_at(0, secs(140))]
  );
  assert_eq!(supervisor.consecutive_losses(MemberIndex::new(0)), 1);
}

#[test]
fn s13b_the_end_of_a_task_that_never_yielded_counts_its_loss_once() {
  let mut supervisor = fenced_in_a_call(2, MemberKind::Task, 1);
  supervisor.handle(secs(130), calling(member(0, 0), 1));
  assert_eq!(
    supervisor.handle(secs(140), Input::Fact(Fact::Crashed(member(0, 0)))),
    [rebuild_at(0, secs(140))]
  );
  assert_eq!(supervisor.consecutive_losses(MemberIndex::new(0)), 1);
}

#[test]
fn s13b_a_thread_out_of_service_that_dies_is_its_loss() {
  let mut supervisor = fenced_in_a_call(2, MemberKind::Thread, 1);
  let stalled = loss(member(0, 0), LossKind::Stalled, 1, "");
  assert_eq!(
    supervisor.handle(secs(80), Input::Fact(Fact::Crashed(member(0, 0)))),
    [told_lost(stalled, 1, secs(80)), rebuild_at(0, secs(80))]
  );
}

#[test]
fn s13b_the_end_of_a_member_out_of_service_in_a_stop_builds_nothing() {
  let mut supervisor = fenced_in_a_call(2, MemberKind::Thread, 1);
  supervisor.handle(secs(75), stop(Stopping::Graceful, None));
  let stalled = loss(member(0, 0), LossKind::Stalled, 1, "");
  assert_eq!(
    supervisor.handle(secs(80), Input::Fact(Fact::Crashed(member(0, 0)))),
    [told_lost(stalled, 0, secs(80))]
  );
  assert_eq!(supervisor.state(MemberIndex::new(0)), MemberState::Exited);
}

#[test]
fn s0_a_fenced_generations_facts_but_its_end_are_dropped() {
  let mut supervisor = fenced_in_a_call(2, MemberKind::Task, 1);
  let recovered = Input::Fact(Fact::Recovered {
    member: member(0, 0),
    stage: Stage::Work,
  });
  assert!(supervisor.handle(secs(71), recovered).is_empty());
  assert!(supervisor.handle(secs(72), built(member(0, 0))).is_empty());
  assert!(
    supervisor
      .handle(secs(73), Input::Fenced(member(1, 0)))
      .is_empty()
  );
  assert_eq!(
    supervisor.state(MemberIndex::new(0)),
    MemberState::Cancelling
  );
  assert_eq!(
    supervisor.handle(secs(74), Input::Fact(Fact::Crashed(member(0, 0)))),
    [rebuild_at(0, secs(74))]
  );
  assert!(
    supervisor
      .handle(secs(75), Input::Fact(Fact::Late(member(0, 0))))
      .is_empty()
  );
  assert_eq!(supervisor.consecutive_losses(MemberIndex::new(0)), 1);
}

#[test]
fn s0_a_fenced_that_another_input_came_before_is_dropped() {
  let mut supervisor = running(&quiet(), 1, MemberKind::Task);
  supervisor.handle(secs(10), calling(member(0, 0), 1));
  supervisor.handle(secs(70), calling(member(0, 0), 1));
  supervisor.handle(secs(70), fired(Timer::Sample));
  assert!(
    supervisor
      .handle(secs(70), Input::Fenced(member(0, 0)))
      .is_empty()
  );
  assert_eq!(supervisor.state(MemberIndex::new(0)), MemberState::Serving);
}

/// A team of `members` with a build timeout of 10 s, whose member 0 lost its state at 5 s and
/// began its rebuild then.
fn rebuilding_with_a_limit(members: usize, kind: MemberKind) -> Supervisor {
  let team = quiet().with_build_timeout(Override::Document, Limit::After(Duration::from_secs(10)));
  let mut supervisor = running(&team, members, kind);
  supervisor.handle(secs(5), lost(member(0, 0), TurnKind::Fresh, 1, None));
  supervisor.handle(secs(5), fired(Timer::Rebuild(MemberIndex::new(0))));
  supervisor
}

#[test]
fn b1_a_build_past_its_limit_is_fenced_from_the_word_it_started_with() {
  let mut supervisor = rebuilding_with_a_limit(1, MemberKind::Task);
  assert_eq!(
    supervisor.handle(secs(15), fired(Timer::BuildTimeout(member(0, 1)))),
    [Action::Fence {
      member: member(0, 1),
      from: Reading::BUILD
    }]
  );
}

#[test]
fn b1_a_build_timeout_for_a_build_that_reported_is_dropped() {
  let mut supervisor = rebuilding_with_a_limit(1, MemberKind::Task);
  supervisor.handle(secs(8), built(member(0, 1)));
  assert!(
    supervisor
      .handle(secs(15), fired(Timer::BuildTimeout(member(0, 1))))
      .is_empty()
  );
}

/// By the team's clock, a build whose limit lies past the clock's last moment is never past it, and
/// no timer is armed for it. A limit that the clock can just read is exact: the fence comes at it,
/// and its silence is the whole limit.
#[test]
fn b1_a_build_limit_past_the_clocks_last_moment_is_not_armed() {
  let team = quiet().with_build_timeout(Override::Document, Limit::After(Duration::from_nanos(2)));
  let last = Moment::from_nanos(u64::MAX);
  let eve = Moment::from_nanos(u64::MAX - 1);
  let mut supervisor = running(&team, 2, MemberKind::Thread);
  supervisor.handle(eve, lost(member(0, 0), TurnKind::Fresh, 1, None));
  assert_eq!(
    supervisor.handle(eve, fired(Timer::Rebuild(MemberIndex::new(0)))),
    [Action::Spawn(member(0, 1))]
  );
  assert!(
    supervisor
      .handle(last, fired(Timer::BuildTimeout(member(0, 1))))
      .is_empty()
  );
  assert_eq!(supervisor.state(MemberIndex::new(0)), MemberState::Building);

  let sooner = Moment::from_nanos(u64::MAX - 2);
  let mut supervisor = running(&team, 2, MemberKind::Thread);
  supervisor.handle(sooner, lost(member(0, 0), TurnKind::Fresh, 1, None));
  assert_eq!(
    supervisor.handle(sooner, fired(Timer::Rebuild(MemberIndex::new(0)))),
    [
      Action::Spawn(member(0, 1)),
      Action::Arm(Timer::BuildTimeout(member(0, 1)), last),
    ]
  );
  assert_eq!(
    supervisor.handle(last, fired(Timer::BuildTimeout(member(0, 1)))),
    [Action::Fence {
      member: member(0, 1),
      from: Reading::BUILD
    }]
  );
  let refused = loss(member(0, 1), LossKind::BuildTimedOut, 0, "");
  let two = Duration::from_nanos(2);
  assert_eq!(
    supervisor.handle(last, Input::Fenced(member(0, 1))),
    [
      never_enlisted(member(0, 1)),
      told_lost(refused, 2, last),
      Action::Tell(Event::OutOfService(Stall::in_call(
        member(0, 1),
        two,
        two,
        0
      ))),
    ]
  );
}

#[test]
fn b2_a_task_fenced_in_its_first_build_is_a_report_not_built() {
  let team = quiet().with_build_timeout(Override::Document, Limit::After(Duration::from_secs(10)));
  let (mut supervisor, _) = Supervisor::launch(&team, width(1), MemberKind::Task, secs(0));
  supervisor.handle(secs(10), fired(Timer::BuildTimeout(member(0, 0))));
  assert_eq!(
    supervisor.handle(secs(10), Input::Fenced(member(0, 0))),
    [
      never_enlisted(member(0, 0)),
      Action::Cancel(member(0, 0)),
      Action::Unstaff(MemberIndex::new(0)),
      Action::Disarm(Timer::Sample),
      finish(0),
    ]
  );
  assert_eq!(supervisor.state(MemberIndex::new(0)), MemberState::Exited);
}

#[test]
fn b2_a_task_fenced_in_its_rebuild_is_cancelled_and_its_loss_told() {
  let mut supervisor = rebuilding_with_a_limit(1, MemberKind::Task);
  supervisor.handle(secs(15), fired(Timer::BuildTimeout(member(0, 1))));
  let refused = loss(member(0, 1), LossKind::BuildTimedOut, 0, "");
  assert_eq!(
    supervisor.handle(secs(15), Input::Fenced(member(0, 1))),
    [
      never_enlisted(member(0, 1)),
      Action::Cancel(member(0, 1)),
      told_lost(refused, 2, secs(15)),
    ]
  );
  assert_eq!(supervisor.consecutive_losses(MemberIndex::new(0)), 2);
  assert_eq!(
    supervisor.state(MemberIndex::new(0)),
    MemberState::Cancelling
  );
}

#[test]
fn b3_a_thread_fenced_in_its_rebuild_goes_out_of_service() {
  let mut supervisor = rebuilding_with_a_limit(2, MemberKind::Thread);
  supervisor.handle(secs(15), fired(Timer::BuildTimeout(member(0, 1))));
  let refused = loss(member(0, 1), LossKind::BuildTimedOut, 0, "");
  let stall = Stall::in_call(
    member(0, 1),
    Duration::from_secs(10),
    Duration::from_secs(10),
    0,
  );
  assert_eq!(
    supervisor.handle(secs(15), Input::Fenced(member(0, 1))),
    [
      never_enlisted(member(0, 1)),
      told_lost(refused, 2, secs(15)),
      Action::Tell(Event::OutOfService(stall)),
    ]
  );
  assert_eq!(supervisor.consecutive_losses(MemberIndex::new(0)), 2);
  assert_eq!(
    supervisor.state(MemberIndex::new(0)),
    MemberState::OutOfService
  );
}

#[test]
fn s13_a_thread_fenced_in_its_build_is_told_and_counted_no_more_at_its_return() {
  for end in [Fact::Late(member(0, 1)), Fact::Crashed(member(0, 1))] {
    let mut supervisor = rebuilding_with_a_limit(2, MemberKind::Thread);
    supervisor.handle(secs(15), fired(Timer::BuildTimeout(member(0, 1))));
    supervisor.handle(secs(15), Input::Fenced(member(0, 1)));
    assert_eq!(supervisor.consecutive_losses(MemberIndex::new(0)), 2);
    assert_eq!(
      supervisor.handle(secs(20), Input::Fact(end)),
      [rebuild_at(0, secs(21))]
    );
    assert_eq!(supervisor.consecutive_losses(MemberIndex::new(0)), 2);
  }
}

#[test]
fn l3_a_thread_fenced_in_its_first_build_is_left_behind() {
  let team = quiet().with_build_timeout(Override::Document, Limit::After(Duration::from_secs(10)));
  let (mut supervisor, _) = Supervisor::launch(&team, width(2), MemberKind::Thread, secs(0));
  assert_eq!(
    supervisor.handle(secs(1), built(member(1, 0))),
    [Action::Disarm(Timer::BuildTimeout(member(1, 0)))]
  );
  supervisor.handle(secs(10), fired(Timer::BuildTimeout(member(0, 0))));
  assert_eq!(
    supervisor.handle(secs(10), Input::Fenced(member(0, 0))),
    [
      never_enlisted(member(0, 0)),
      never_enlisted(member(1, 0)),
      Action::Signal(member(1, 0)),
      Action::Tell(Event::Detached(member(0, 0))),
      Action::Unstaff(MemberIndex::new(0)),
      Action::Disarm(Timer::Sample),
      finish(1),
    ]
  );
  assert_eq!(supervisor.state(MemberIndex::new(0)), MemberState::Detached);
}

/// A heartbeat that is `Working`, `call` and `door` as given, in `stage`.
const fn working(call: bool, door: bool, stage: Option<Stage>) -> Reading {
  Reading {
    activity: Activity::Working,
    stage,
    call,
    door,
    count: 3,
  }
}

#[test]
fn blame_a_working_member_woken_and_not_run_is_starved() {
  assert_eq!(
    blame(CALL, Standing::Woken),
    (LossKind::Starved, None, false)
  );
}

#[test]
fn blame_a_call_inside_one_poll_is_its_own() {
  assert_eq!(
    blame(CALL, Standing::InPoll),
    (LossKind::Stalled, Some(Stage::Work), true)
  );
}

#[test]
fn blame_a_call_parked_or_running_with_no_door_open_is_its_own() {
  for standing in [Standing::Parked, Standing::Running] {
    assert_eq!(
      blame(CALL, standing),
      (LossKind::Stalled, Some(Stage::Work), true)
    );
  }
}

#[test]
fn blame_a_call_parked_or_running_beside_an_open_door_is_nobodys() {
  let beside = working(true, true, Some(Stage::Work));
  for standing in [Standing::Parked, Standing::Running] {
    assert_eq!(blame(beside, standing), (LossKind::Stalled, None, false));
  }
}

#[test]
fn blame_work_outside_a_call_is_nobodys_and_keeps_its_stage() {
  for standing in [Standing::InPoll, Standing::Parked, Standing::Running] {
    assert_eq!(
      blame(working(false, false, Some(Stage::Advance)), standing),
      (LossKind::Stalled, Some(Stage::Advance), false)
    );
    assert_eq!(
      blame(working(false, false, None), standing),
      (LossKind::Stalled, None, false)
    );
  }
}

#[test]
fn blame_a_wait_woken_and_not_run_is_starved() {
  assert_eq!(
    blame(EMITTING, Standing::Woken),
    (LossKind::Starved, None, false)
  );
}

#[test]
fn blame_a_wait_inside_one_poll_is_nobodys() {
  assert_eq!(
    blame(EMITTING, Standing::InPoll),
    (LossKind::Stalled, None, false)
  );
}

#[test]
fn p4_nothing_is_built_beside_a_thread_out_of_service() {
  let mut supervisor = running(&quiet(), 2, MemberKind::Thread);
  supervisor.handle(secs(10), calling(member(0, 0), 1));
  supervisor.handle(secs(70), calling(member(0, 0), 1));
  let fenced = supervisor.handle(secs(70), Input::Fenced(member(0, 0)));
  assert_eq!(
    supervisor.state(MemberIndex::new(0)),
    MemberState::OutOfService
  );
  assert!(
    !fenced
      .iter()
      .any(|action| matches!(action, Action::Arm(Timer::Rebuild(_), _) | Action::Spawn(_)))
  );
  let stalled = loss(member(0, 0), LossKind::Stalled, 1, "");
  assert_eq!(
    supervisor.handle(secs(80), Input::Fact(Fact::Late(member(0, 0)))),
    [told_lost(stalled, 1, secs(80)), rebuild_at(0, secs(80))]
  );
  assert_eq!(supervisor.consecutive_losses(MemberIndex::new(0)), 1);
}

#[test]
fn p16_a_proof_reads_one_generation() {
  let (mut supervisor, _) = Supervisor::launch(&quiet(), width(1), MemberKind::Task, secs(0));
  supervisor.handle(secs(0), built(member(0, 0)));
  assert!(
    supervisor
      .handle(secs(0), calling(member(0, 0), 1))
      .is_empty()
  );
  supervisor.handle(secs(50), lost(member(0, 0), TurnKind::Fresh, 1, None));
  let next = rebuilt(&mut supervisor, 0, secs(50));
  assert_eq!(next, member(0, 1));
  assert!(supervisor.handle(secs(60), calling(next, 1)).is_empty());
}

#[test]
fn s8_a_member_whose_generations_are_spent_retires() {
  let mut supervisor = running(&team(), 2, MemberKind::Task);
  supervisor.members[0].generation = Generation::new(u64::MAX);
  let last = member(0, u64::MAX);
  supervisor.handle(secs(5), lost(last, TurnKind::Fresh, 1, None));
  let retirement = retired(last, RetirementCause::RestartLimit);
  assert_eq!(
    supervisor.handle(secs(5), fired(Timer::Rebuild(MemberIndex::new(0)))),
    [told_retired(&retirement)]
  );
}

#[test]
fn t3_the_last_leaving_member_to_exit_flushes_last_beside_a_cancelling_peer() {
  let mut supervisor = fenced_in_a_call(2, MemberKind::Task, 1);
  assert_eq!(
    supervisor.state(MemberIndex::new(0)),
    MemberState::Cancelling
  );
  supervisor.handle(secs(75), stop(Stopping::Graceful, None));
  assert_eq!(
    supervisor.handle(secs(80), exited(member(1, 0))),
    [
      stopped(member(1, 0), Stopping::Graceful),
      Action::Sweep(Unanswered::Stopped(Stopping::Graceful)),
      Action::Flush { last: true },
    ]
  );
}

#[test]
fn t3_the_last_leaving_member_lost_in_a_graceful_stop_flushes_last() {
  for crashed in [false, true] {
    let mut supervisor = fenced_in_a_call(2, MemberKind::Task, 1);
    supervisor.handle(secs(75), stop(Stopping::Graceful, None));
    let (input, ended) = if crashed {
      let crash = loss(member(1, 0), LossKind::Crashed, 0, "");
      (Input::Fact(Fact::Crashed(member(1, 0))), crash)
    } else {
      let lost_state = panicked(member(1, 0), 1);
      (lost(member(1, 0), TurnKind::Fresh, 1, None), lost_state)
    };
    assert_eq!(
      supervisor.handle(secs(80), input),
      [
        reclaimed(&ended),
        told_lost(ended, 0, secs(80)),
        Action::Sweep(Unanswered::Stopped(Stopping::Graceful)),
        Action::Flush { last: true },
      ]
    );
    assert!(
      supervisor
        .handle(secs(81), Input::Fact(Fact::Crashed(member(0, 0))))
        .is_empty()
    );
  }
}

#[test]
fn t5_an_aborting_stop_signals_a_fenced_member_too() {
  let mut supervisor = fenced_in_a_call(2, MemberKind::Thread, 1);
  assert_eq!(
    supervisor.state(MemberIndex::new(0)),
    MemberState::OutOfService
  );
  let aborted = Unanswered::Stopped(Stopping::Aborting);
  assert_eq!(
    supervisor.handle(secs(75), stop(Stopping::Aborting, Some(5))),
    [
      Action::Refuse(aborted.clone()),
      Action::Close,
      Action::Sweep(aborted),
      Action::Signal(member(0, 0)),
      Action::Signal(member(1, 0)),
      Action::Arm(Timer::Grace, secs(80)),
    ]
  );
}

#[test]
fn s5a_an_explanation_in_a_stop_moves_no_count() {
  let mut supervisor = running(&team(), 2, MemberKind::Task);
  supervisor.handle(secs(5), lost(member(0, 0), TurnKind::Fresh, 1, None));
  assert_eq!(supervisor.consecutive_losses(MemberIndex::new(0)), 1);
  supervisor.handle(secs(6), stop(Stopping::Graceful, None));
  let suspect = lost(member(1, 0), TurnKind::Suspect, 1, Some(member(0, 0)));
  supervisor.handle(secs(7), suspect);
  assert_eq!(supervisor.consecutive_losses(MemberIndex::new(0)), 1);
}

#[test]
fn s11_a_build_fenced_late_waits_its_build_timeout_once_more() {
  let mut supervisor = rebuilding_with_a_limit(2, MemberKind::Task);
  supervisor.handle(secs(25), fired(Timer::BuildTimeout(member(0, 1))));
  supervisor.handle(secs(25), Input::Fenced(member(0, 1)));
  assert_eq!(
    supervisor.state(MemberIndex::new(0)),
    MemberState::Cancelling
  );
  assert!(
    supervisor
      .handle(secs(34), calling(member(0, 1), 0))
      .is_empty()
  );
  let stall = Stall::in_call(
    member(0, 1),
    Duration::from_secs(20),
    Duration::from_secs(20),
    0,
  );
  assert_eq!(
    supervisor.handle(secs(35), calling(member(0, 1), 0)),
    [Action::Tell(Event::OutOfService(stall))]
  );
}

#[test]
fn s9c_one_sample_never_fences_even_at_a_zero_stall_timeout() {
  let team = quiet().with_stall_timeout(Override::Document, Limit::After(Duration::ZERO));
  let mut supervisor = running(&team, 3, MemberKind::Task);
  let once = || {
    sampled(vec![
      read(member(0, 0), CALL, IN_CALL, 1),
      read(member(1, 0), EMITTING, run(true, false, 4), 1),
      read(member(2, 0), EMITTING, run(false, true, 7), 1),
    ])
  };
  assert!(supervisor.handle(secs(10), once()).is_empty());
  let fence = |index, from| Action::Fence {
    member: member(index, 0),
    from,
  };
  assert_eq!(
    supervisor.handle(after(secs(10), Duration::from_millis(500)), once()),
    [fence(0, CALL), fence(1, EMITTING), fence(2, EMITTING)]
  );
}

/// Under a wait's word a fence stands on the standing that its limit proved, from two samples on
/// one count of polls and one heartbeat, and asks no sample period of it. Under a stall timeout
/// shorter than the period, a wait woken and not run is told starved, and one inside a poll is told
/// so.
#[test]
fn s9e_and_s9f_tell_the_standing_that_the_limit_proved() {
  let team = quiet().with_stall_timeout(Override::Document, Limit::After(Duration::ZERO));
  let mut supervisor = running(&team, 3, MemberKind::Thread);
  let once = || {
    sampled(vec![
      read(member(0, 0), CALL, IN_CALL, 1),
      read(member(1, 0), EMITTING, run(true, false, 4), 1),
      read(member(2, 0), EMITTING, run(false, true, 7), 1),
    ])
  };
  assert!(supervisor.handle(secs(10), once()).is_empty());
  let half = Duration::from_millis(500);
  let fence = |index, from| Action::Fence {
    member: member(index, 0),
    from,
  };
  assert_eq!(
    supervisor.handle(after(secs(10), half), once()),
    [fence(0, CALL), fence(1, EMITTING), fence(2, EMITTING)]
  );
  let starved = loss(member(1, 0), LossKind::Starved, 1, "");
  let woken = Stall::starved(member(1, 0), half, Duration::ZERO, 1);
  assert_eq!(
    supervisor.handle(after(secs(10), half), Input::Fenced(member(1, 0))),
    [
      reclaimed(&starved),
      Action::Tell(Event::OutOfService(woken))
    ]
  );
  let stalled = loss(member(2, 0), LossKind::Stalled, 1, "");
  let in_poll = Stall::in_poll(member(2, 0), half, Duration::ZERO, 1);
  assert_eq!(
    supervisor.handle(after(secs(10), half), Input::Fenced(member(2, 0))),
    [
      reclaimed(&stalled),
      Action::Tell(Event::OutOfService(in_poll))
    ]
  );
}

#[test]
fn s9d_a_wait_counts_its_period_from_when_it_stood_parked() {
  let mut supervisor = running(&quiet(), 1, MemberKind::Task);
  let polling = sampled(vec![read(member(0, 0), EMITTING, run(false, true, 7), 1)]);
  assert!(supervisor.handle(secs(10), polling).is_empty());
  assert!(
    supervisor
      .handle(secs(11), waiting_in_a_poll(EMITTING))
      .is_empty()
  );
  assert_eq!(
    supervisor.handle(secs(12), waiting_in_a_poll(EMITTING)),
    [Action::PassOn {
      member: member(0, 0),
      standing: Standing::InPoll
    }]
  );
}

#[test]
fn s9d_a_second_doors_wait_in_one_poll_is_passed_on() {
  let mut supervisor = running(&quiet(), 1, MemberKind::Task);
  let passed = Action::PassOn {
    member: member(0, 0),
    standing: Standing::InPoll,
  };
  assert!(
    supervisor
      .handle(secs(10), waiting_in_a_poll(EMITTING))
      .is_empty()
  );
  assert_eq!(
    supervisor.handle(secs(11), waiting_in_a_poll(EMITTING)),
    core::slice::from_ref(&passed)
  );
  assert!(
    supervisor
      .handle(secs(12), waiting_in_a_poll(REQUESTING))
      .is_empty()
  );
  assert_eq!(
    supervisor.handle(secs(13), waiting_in_a_poll(REQUESTING)),
    [passed]
  );
}

/// A door that was let go clears the door bit at once, and the reserve it parked rests in its cell
/// until the member's next act: `CALL` has no door open.
#[test]
fn s9d_a_let_go_doors_reserve_is_passed_on() {
  let mut supervisor = running(&quiet(), 1, MemberKind::Task);
  let reserved = || {
    sampled(vec![Sample {
      parked: true,
      ..read(member(0, 0), CALL, IN_CALL, 1)
    }])
  };
  assert!(supervisor.handle(secs(10), reserved()).is_empty());
  assert_eq!(
    supervisor.handle(secs(11), reserved()),
    [Action::PassOn {
      member: member(0, 0),
      standing: Standing::InPoll
    }]
  );
}

#[test]
fn s9d_a_poll_with_no_wait_parked_passes_nothing_on() {
  let mut supervisor = running(&quiet(), 1, MemberKind::Task);
  let polling = || sampled(vec![read(member(0, 0), EMITTING, run(false, true, 7), 1)]);
  for second in 10..13 {
    assert!(supervisor.handle(secs(second), polling()).is_empty());
  }
}

#[test]
fn s9b_an_idle_wait_never_tells_slow() {
  let mut supervisor = running(&quiet(), 1, MemberKind::Task);
  for second in 10..13 {
    supervisor.handle(secs(second), calling(member(0, 0), 1));
  }
  let notice = Change::StallNotice(Some(Duration::from_secs(2)));
  assert!(
    supervisor
      .handle(secs(13), Input::Changed(notice))
      .is_empty()
  );
  let idle = Reading {
    activity: Activity::Idle,
    stage: None,
    call: false,
    door: false,
    count: 9,
  };
  let waiting = sampled(vec![read(member(0, 0), idle, run(false, false, 9), 0)]);
  assert!(supervisor.handle(secs(14), waiting).is_empty());
}

#[test]
fn s13_an_end_that_explains_a_loss_is_not_counted() {
  let mut supervisor = running(&quiet().with_restart_limit(2), 2, MemberKind::Thread);
  supervisor.handle(secs(5), lost(member(1, 0), TurnKind::Fresh, 1, None));
  rebuilt(&mut supervisor, 1, secs(5));
  supervisor.handle(secs(6), lost(member(0, 0), TurnKind::Fresh, 1, None));
  let fenced = rebuilt(&mut supervisor, 0, secs(6));
  assert_eq!(supervisor.consecutive_losses(MemberIndex::new(0)), 1);
  supervisor.handle(secs(10), calling(fenced, 1));
  supervisor.handle(secs(70), calling(fenced, 1));
  supervisor.handle(secs(70), Input::Fenced(fenced));
  assert_eq!(
    supervisor.state(MemberIndex::new(0)),
    MemberState::OutOfService
  );
  let suspect = lost(fenced, TurnKind::Suspect, 1, Some(member(1, 0)));
  assert_eq!(
    supervisor.handle(secs(80), suspect),
    [
      told_lost(loss(fenced, LossKind::Stalled, 1, ""), 1, secs(80)),
      rebuild_at(0, secs(80)),
    ]
  );
  assert_eq!(supervisor.consecutive_losses(MemberIndex::new(0)), 1);
  assert_eq!(supervisor.consecutive_losses(MemberIndex::new(1)), 0);
}

#[test]
fn s9d_a_member_woken_after_a_parked_pass_is_passed_on_once_more() {
  let mut supervisor = running(&quiet(), 1, MemberKind::Task);
  let open = working(true, true, Some(Stage::Work));
  let beside = |woken| {
    sampled(vec![Sample {
      parked: true,
      ..read(member(0, 0), open, run(woken, false, 3), 1)
    }])
  };
  let passed = |standing| Action::PassOn {
    member: member(0, 0),
    standing,
  };
  assert!(supervisor.handle(secs(10), beside(false)).is_empty());
  assert_eq!(
    supervisor.handle(secs(11), beside(false)),
    [passed(Standing::Parked)]
  );
  assert!(supervisor.handle(secs(12), beside(true)).is_empty());
  assert_eq!(
    supervisor.handle(secs(13), beside(true)),
    [passed(Standing::Woken)]
  );
  assert!(supervisor.handle(secs(14), beside(true)).is_empty());
}

#[test]
fn s9d_a_wait_counts_its_period_within_one_heartbeat() {
  let mut supervisor = running(&quiet(), 1, MemberKind::Task);
  let half = Duration::from_millis(500);
  assert!(
    supervisor
      .handle(secs(10), waiting_in_a_poll(EMITTING))
      .is_empty()
  );
  assert!(
    supervisor
      .handle(after(secs(10), half), waiting_in_a_poll(REQUESTING))
      .is_empty()
  );
  assert!(
    supervisor
      .handle(secs(11), waiting_in_a_poll(REQUESTING))
      .is_empty()
  );
  assert_eq!(
    supervisor.handle(after(secs(11), half), waiting_in_a_poll(REQUESTING)),
    [Action::PassOn {
      member: member(0, 0),
      standing: Standing::InPoll
    }]
  );
}

#[test]
fn s9d_a_zero_period_passes_on_at_the_second_matching_reading() {
  let team = quiet().with_sample_period(Duration::ZERO);
  let mut supervisor = running(&team, 1, MemberKind::Task);
  let woken = || sampled(vec![read(member(0, 0), EMITTING, run(true, false, 4), 1)]);
  assert!(supervisor.handle(secs(10), woken()).is_empty());
  assert_eq!(
    supervisor.handle(after(secs(10), Duration::from_millis(1)), woken()),
    [Action::PassOn {
      member: member(0, 0),
      standing: Standing::Woken
    }]
  );
}

#[test]
fn s12_a_call_woken_and_not_run_reports_the_calls_own_silence() {
  let mut supervisor = running(&quiet(), 2, MemberKind::Thread);
  let call = |woken| sampled(vec![read(member(0, 0), CALL, run(woken, false, 4), 1)]);
  supervisor.handle(secs(10), call(false));
  supervisor.handle(secs(69), call(true));
  supervisor.handle(secs(70), call(true));
  let starved = loss(member(0, 0), LossKind::Starved, 1, "");
  let stall = Stall::starved(
    member(0, 0),
    Duration::from_secs(60),
    Duration::from_secs(3),
    1,
  );
  assert_eq!(
    supervisor.handle(secs(70), Input::Fenced(member(0, 0))),
    [
      reclaimed(&starved),
      Action::Tell(Event::OutOfService(stall))
    ]
  );
}

/// A proof reads where the member stood through its whole last sample period. Its count of polls
/// moved within that period, so the member ran: a wake that two samples nearer than a period read
/// is no starvation, the call's own code stands, and its lone item is blamed.
#[test]
fn s9c_a_proof_reads_where_the_member_stood_through_a_whole_period() {
  let team = quiet().with_stall_timeout(Override::Document, Limit::After(Duration::from_secs(10)));
  let (mut supervisor, _) = Supervisor::launch(&team, width(1), MemberKind::Task, secs(0));
  supervisor.handle(secs(0), built(member(0, 0)));
  let call = |woken, in_poll, polls| {
    sampled(vec![read(
      member(0, 0),
      CALL,
      run(woken, in_poll, polls),
      1,
    )])
  };
  assert!(supervisor.handle(secs(0), call(false, true, 7)).is_empty());
  assert!(supervisor.handle(secs(9), call(false, true, 7)).is_empty());
  let half = Duration::from_millis(500);
  assert!(
    supervisor
      .handle(after(secs(9), half), call(true, false, 8))
      .is_empty()
  );
  assert_eq!(
    supervisor.handle(secs(10), call(true, false, 8)),
    [Action::Fence {
      member: member(0, 0),
      from: CALL
    }]
  );
  let stalled = loss(member(0, 0), LossKind::Stalled, 1, "");
  assert_eq!(
    supervisor.handle(secs(10), Input::Fenced(member(0, 0))),
    [
      Action::Reclaim {
        member: member(0, 0),
        outcome: Some(Unanswered::Blamed(stalled.clone())),
      },
      Action::Cancel(member(0, 0)),
      told_lost(stalled, 1, secs(10)),
    ]
  );
}

/// No loss moves a count, or arms a rebuild, outside `Running`. Two threads are fenced in one
/// sample, and the team is dead once both are out of service: the late return of one, and the death
/// of the other, each tell the loss that its claims were settled with, with the count unmoved, and
/// leave their member `Exited`.
#[test]
fn s7_a_loss_in_a_dead_team_moves_no_count_and_arms_nothing() {
  let mut supervisor = running(&quiet(), 2, MemberKind::Thread);
  let both = || {
    sampled(vec![
      read(member(0, 0), CALL, IN_CALL, 1),
      read(member(1, 0), CALL, IN_CALL, 1),
    ])
  };
  supervisor.handle(secs(10), both());
  assert_eq!(
    supervisor.handle(secs(70), both()),
    [
      Action::Fence {
        member: member(0, 0),
        from: CALL
      },
      Action::Fence {
        member: member(1, 0),
        from: CALL
      },
    ]
  );
  supervisor.handle(secs(70), Input::Fenced(member(0, 0)));
  supervisor.handle(secs(70), Input::Fenced(member(1, 0)));
  assert_eq!(supervisor.phase(), Phase::Dead);
  let stalled = loss(member(0, 0), LossKind::Stalled, 1, "");
  assert_eq!(
    supervisor.handle(secs(80), Input::Fact(Fact::Late(member(0, 0)))),
    [told_lost(stalled, 0, secs(80))]
  );
  assert_eq!(
    supervisor.handle(secs(81), Input::Fact(Fact::Crashed(member(1, 0)))),
    [told_lost(
      loss(member(1, 0), LossKind::Stalled, 1, ""),
      0,
      secs(81)
    )]
  );
  for index in 0..2 {
    assert_eq!(
      supervisor.state(MemberIndex::new(index)),
      MemberState::Exited
    );
    assert_eq!(supervisor.consecutive_losses(MemberIndex::new(index)), 0);
  }
}

#[test]
fn p26_a_build_that_never_returns_is_refused_at_its_limit() {
  let team = quiet().with_build_timeout(Override::Document, Limit::After(Duration::from_secs(10)));
  let mut supervisor = running(&team, 1, MemberKind::Task);
  supervisor.handle(secs(5), lost(member(0, 0), TurnKind::Fresh, 1, None));
  let mut now = secs(5);
  for generation in 1..=4 {
    let building = member(0, generation);
    supervisor.handle(now, fired(Timer::Rebuild(MemberIndex::new(0))));
    now = after(now, Duration::from_secs(10));
    assert_eq!(
      supervisor.handle(now, fired(Timer::BuildTimeout(building))),
      [Action::Fence {
        member: building,
        from: Reading::BUILD
      }]
    );
    let refused = loss(building, LossKind::BuildTimedOut, 0, "");
    let count = u32::try_from(generation).expect("a small count") + 1;
    assert_eq!(
      supervisor.handle(now, Input::Fenced(building)),
      [
        never_enlisted(building),
        Action::Cancel(building),
        told_lost(refused, count, now),
      ]
    );
    assert_eq!(supervisor.consecutive_losses(MemberIndex::new(0)), count);
    let end = supervisor.handle(now, Input::Fact(Fact::Crashed(building)));
    assert_eq!(supervisor.consecutive_losses(MemberIndex::new(0)), count);
    if generation < 4 {
      assert!(matches!(
        end.as_slice(),
        [Action::Arm(Timer::Rebuild(_), _)]
      ));
    } else {
      let retirement = retired(building, RetirementCause::RestartLimit);
      let death = Death::new(building, DeathCause::Retired(retirement.clone()));
      let mut expected = vec![told_retired(&retirement)];
      expected.extend(died(&death));
      assert_eq!(end, expected);
    }
  }
  assert_eq!(supervisor.phase(), Phase::Dead);
}

/// The model of the cells: the generations whose cells are open, and those enlisted.
#[derive(Debug, Default)]
struct Cells {
  open: Vec<Member>,
  enlisted: Vec<Member>,
}

impl Cells {
  /// Takes one answer in: a `Spawn` opens a generation's cells, an `Enlist` fills an open
  /// generation's, a `Reclaim` closes an open generation's, so that each is reclaimed once, and
  /// `Finish` finds none open.
  fn answer(&mut self, actions: &[Action]) {
    for action in actions {
      match *action {
        Action::Spawn(member) => self.open.push(member),
        Action::Enlist(member) => {
          assert!(
            self.open.contains(&member),
            "{member:?} is enlisted, and its cells are not open"
          );
          self.enlisted.push(member);
        }
        Action::Reclaim { member, .. } => {
          assert!(
            self.open.contains(&member),
            "{member:?} is reclaimed, and its cells are not open"
          );
          self.open.retain(|open| *open != member);
          self.enlisted.retain(|enlisted| *enlisted != member);
        }
        Action::Finish { .. } => assert!(
          self.open.is_empty(),
          "cells are open at `Finish`: {:?}",
          self.open
        ),
        _ => {}
      }
    }
  }

  /// Every open generation is its member's, in a state whose cells are open.
  fn follow(&self, supervisor: &Supervisor) {
    for member in &self.open {
      let index = member.index();
      assert_eq!(
        supervisor.generation(index),
        member.generation(),
        "{member:?} is open, and is not its member's generation"
      );
      assert!(
        matches!(
          supervisor.state(index),
          MemberState::Building | MemberState::Serving | MemberState::Leaving
        ),
        "{member:?} is open, in {:?}",
        supervisor.state(index)
      );
    }
  }
}

#[test]
fn p31_the_cells_follow_the_state() {
  let (mut supervisor, launched) =
    Supervisor::launch(&quiet(), width(1), MemberKind::Task, secs(0));
  let mut cells = Cells::default();
  cells.answer(&launched);
  cells.follow(&supervisor);
  let script = [
    (secs(1), built(member(0, 0))),
    (secs(5), lost(member(0, 0), TurnKind::Fresh, 1, None)),
    (secs(5), fired(Timer::Rebuild(MemberIndex::new(0)))),
    (
      secs(6),
      unbuilt(member(0, 1), Ok(Unbuilt::Later(Utf8Bytes::from("busy")))),
    ),
    (secs(7), fired(Timer::Rebuild(MemberIndex::new(0)))),
    (secs(8), built(member(0, 2))),
    (secs(10), calling(member(0, 2), 1)),
    (secs(70), calling(member(0, 2), 1)),
    (secs(70), Input::Fenced(member(0, 2))),
    (secs(71), Input::Fact(Fact::Crashed(member(0, 2)))),
    (secs(72), stop(Stopping::Aborting, Some(5))),
  ];
  let mut finished = false;
  for (now, input) in script {
    let actions = supervisor.handle(now, input);
    cells.answer(&actions);
    cells.follow(&supervisor);
    finished |= actions
      .iter()
      .any(|action| matches!(action, Action::Finish { .. }));
  }
  assert!(finished);
}

/// One drawn input: its kind, a member's index and generation, a number to build the rest from,
/// and the milliseconds since the input before.
type Draw = (u8, u32, u64, u64, u64);

/// The team the property drives: short limits, so that its fences, its notices and its
/// retirements come within sixty inputs.
fn drawn_team() -> TeamOptions {
  TeamOptions::new(
    LABEL,
    Width::Fixed(NonZeroUsize::MIN),
    Limit::After(Duration::from_secs(2)),
    Limit::After(Duration::from_secs(3)),
  )
  .with_stall_notice(Some(Duration::from_secs(1)))
  .with_restart_limit(3)
}

/// A sample of `member`, its words drawn from few values, so that two samples often read the same.
fn drawn_sample(member: Member, number: u64) -> Sample {
  let heartbeats = [
    CALL,
    EMITTING,
    working(true, true, Some(Stage::Prepare)),
    working(false, false, Some(Stage::Advance)),
    working(false, false, None),
    Reading {
      activity: Activity::Idle,
      stage: None,
      call: false,
      door: false,
      count: 1,
    },
    Reading {
      activity: Activity::Requesting,
      stage: Some(Stage::Work),
      call: true,
      door: true,
      count: 2,
    },
  ];
  let runs = [
    run(true, false, 1),
    run(false, true, 1),
    run(false, false, 1),
    run(true, false, 2),
    run(false, true, 2),
    run(false, false, 2),
  ];
  Sample {
    member,
    heartbeat: heartbeats[(number % 7) as usize],
    run: runs[(number / 7 % 6) as usize],
    parked: (number / 42).is_multiple_of(2),
    turns: number / 84 % 2,
    in_hand: (number / 168 % 3) as usize,
  }
}

/// One input, built from drawn numbers: of thirty-two kinds, a build that stands is eight, a
/// sample six, and a stop one.
fn drawn(draw: Draw) -> Input {
  let (kind, index, generation_number, number, _) = draw;
  let named = member(index, generation_number);
  let other = member(1 - index, number % 4);
  let text = Utf8Bytes::from("drawn");
  let limit = |number: u64| match number % 3 {
    0 => None,
    1 => Some(Limit::Unlimited),
    _ => Some(Limit::After(Duration::from_millis(number % 4_000))),
  };
  let stopping = if number.is_multiple_of(2) {
    Stopping::Graceful
  } else {
    Stopping::Aborting
  };
  match kind {
    0..=7 => built(named),
    8 => unbuilt(named, Ok(Unbuilt::Later(text))),
    9 => unbuilt(named, Ok(Unbuilt::Never(text))),
    10 => unbuilt(named, Err(text)),
    11 => Input::Unspawned {
      member: named,
      reason: text,
    },
    12..=13 => Input::Fact(Fact::Lost {
      member: named,
      kind: if number.is_multiple_of(2) {
        LossKind::Panicked
      } else {
        LossKind::Declared
      },
      turn: [
        TurnKind::Fresh,
        TurnKind::Suspect,
        TurnKind::Stream,
        TurnKind::Prepare,
        TurnKind::Advance,
      ][(number % 5) as usize],
      left: (number % 4) as usize,
      blamed: number.is_multiple_of(3),
      explains: number.is_multiple_of(7).then_some(other),
      reason: text,
    }),
    14 => Input::Fact(Fact::Crashed(named)),
    15 => Input::Fact(Fact::Recovered {
      member: named,
      stage: [Stage::Work, Stage::Prepare, Stage::Advance][(number % 3) as usize],
    }),
    16 => Input::Fact(Fact::Late(named)),
    17 => Input::Fact(Fact::Exited {
      member: named,
      stopping,
    }),
    18 => Input::Fact(Fact::Flushed(number % 3)),
    19 => Input::Fact(Fact::FlusherEnded(number % 3)),
    20..=25 => Input::Sampled {
      members: vec![drawn_sample(named, number), drawn_sample(other, number / 5)],
      flusher: Some((
        number % 3,
        run(
          number.is_multiple_of(2),
          (number / 2).is_multiple_of(2),
          number / 4 % 3,
        ),
      )),
      downstream_faults: 0,
    },
    26 => Input::Fenced(named),
    27..=29 => Input::Fired(match number % 5 {
      0 => Timer::Rebuild(named.index()),
      1 => Timer::Sample,
      2 => Timer::Deadline,
      3 => Timer::Grace,
      _ => Timer::BuildTimeout(named),
    }),
    30 => Input::Stop {
      stopping,
      limit: (!number.is_multiple_of(3)).then(|| Duration::from_millis(number % 5_000)),
      grace: number
        .is_multiple_of(4)
        .then(|| Duration::from_millis(number % 3_000)),
    },
    _ => Input::Changed(match number % 6 {
      0 => Change::RestartLimit(u32::try_from(number % 4).unwrap_or(0) + 1),
      1 => Change::Backoff(Duration::from_millis(number % 2_000)),
      2 => Change::MaxBackoff(Duration::from_millis(number % 9_000)),
      3 => Change::StallNotice(
        number
          .is_multiple_of(2)
          .then(|| Duration::from_millis(number % 3_000)),
      ),
      4 => Change::StallTimeout(limit(number / 6)),
      _ => Change::BuildTimeout(limit(number / 6)),
    }),
  }
}

/// Feeds `draws` to a team of two members of `kind`, and to its twin, and reads every law after
/// each input. Half the runs start from a team that stands; the other half draw its launch too.
/// Where an answer fenced, the next draw feeds the first fence's `Fenced` half the time, as a
/// driver whose swap won; the others wait their turn, or are dropped by another input.
fn drive(kind: MemberKind, draws: &[Draw]) {
  let team = drawn_team();
  let (mut supervisor, launched) = Supervisor::launch(&team, width(2), kind, secs(0));
  let (mut twin, twinned) = Supervisor::launch(&team, width(2), kind, secs(0));
  assert_eq!(launched, twinned);
  let mut cells = Cells::default();
  cells.answer(&launched);
  let standing: [Draw; 2] = [(0, 0, 0, 1, 1), (0, 1, 0, 1, 1)];
  let start: &[Draw] = if draws.first().is_some_and(|draw| draw.3.is_multiple_of(2)) {
    &standing
  } else {
    &[]
  };
  let mut now = secs(0);
  let mut generations = [0; 2];
  let mut retired = [false; 2];
  let mut deaths = 0;
  let mut finished = false;
  let mut fences: Vec<Member> = Vec::new();
  for &draw in start.iter().chain(draws) {
    now = after(now, Duration::from_millis(draw.4));
    let phase = supervisor.phase();
    let states = [
      supervisor.state(MemberIndex::new(0)),
      supervisor.state(MemberIndex::new(1)),
    ];
    let feeds = fences.first().copied().filter(|_| draw.3 >> 63 == 0);
    let input = || match feeds {
      Some(fenced) => Input::Fenced(fenced),
      None => drawn(draw),
    };
    let actions = supervisor.handle(now, input());
    // The same moments and inputs give the same actions.
    assert_eq!(actions, twin.handle(now, input()));
    // Nothing follows `Finish`, and `Finish` is the last action of its answer.
    if finished {
      assert!(actions.is_empty(), "{actions:?} follows `Finish`");
    }
    if let Some(at) = actions
      .iter()
      .position(|action| matches!(action, Action::Finish { .. }))
    {
      assert_eq!(at + 1, actions.len(), "`Finish` is not last in {actions:?}");
      finished = true;
    }
    for action in &actions {
      match *action {
        Action::Spawn(member) => {
          let at = member.index().get() as usize;
          // A member is built again from its backoff alone.
          assert_eq!(states[at], MemberState::Backoff, "{member:?} is spawned");
          // Nothing is built once a stop began, the team died, or that member retired.
          assert!(
            phase == Phase::Running && !retired[at],
            "{member:?} is spawned in {phase:?}"
          );
        }
        // No loss arms a rebuild outside `Running`.
        Action::Arm(Timer::Rebuild(index), _) => {
          assert_eq!(phase, Phase::Running, "the rebuild of {index:?} is armed");
        }
        Action::Tell(Event::Retired(ref retirement)) => {
          retired[retirement.member().index().get() as usize] = true;
        }
        Action::Tell(Event::Died(_)) => deaths += 1,
        // A loss is told with its member's count as it stands once the answer is taken.
        Action::Tell(Event::Lost(ref report)) => {
          let index = report.loss().member().index();
          assert_eq!(
            report.consecutive_losses(),
            supervisor.consecutive_losses(index),
            "{report:?} tells a count that does not stand"
          );
        }
        _ => {}
      }
    }
    // The team dies once at most.
    assert!(deaths <= 1, "the team died {deaths} times");
    // The generations only grow.
    for (index, last) in (0..2).zip(generations.iter_mut()) {
      let current = supervisor.generation(MemberIndex::new(index)).get();
      assert!(current >= *last, "member {index} went back to {current}");
      *last = current;
    }
    // The cells follow the state, and none is open at `Finish`.
    cells.answer(&actions);
    cells.follow(&supervisor);
    let fenced: Vec<Member> = actions
      .iter()
      .filter_map(|action| match *action {
        Action::Fence { member, .. } => Some(member),
        _ => None,
      })
      .collect();
    if !fenced.is_empty() {
      fences = fenced;
    } else if feeds.is_some() {
      fences.remove(0);
    } else {
      fences.clear();
    }
  }
}

proptest! {
  /// The machine is total, and the laws that `drive` checks hold after every input, over random
  /// sequences of sixty inputs, for a team of two tasks and one of two threads.
  #[test]
  #[cfg_attr(miri, ignore)]
  fn the_machine_is_total_and_its_invariants_hold(
    draws in proptest::collection::vec(
      (0_u8..32, 0_u32..2, 0_u64..4, any::<u64>(), 1_u64..2_000),
      60,
    ),
  ) {
    drive(MemberKind::Task, &draws);
    drive(MemberKind::Thread, &draws);
  }
}

#[test]
fn downstream_faults_at_restart_limit_abort_with_stranded() {
  let options = team().with_restart_limit(3);
  let mut supervisor = running(&options, 2, MemberKind::Thread);
  let below = supervisor.handle(
    secs(1),
    Input::Sampled {
      members: Vec::new(),
      flusher: None,
      downstream_faults: 2,
    },
  );
  assert!(below.is_empty());
  assert_eq!(supervisor.phase(), Phase::Running);

  let actions = supervisor.handle(
    secs(2),
    Input::Sampled {
      members: Vec::new(),
      flusher: None,
      downstream_faults: 3,
    },
  );
  let death = Death::new(member(0, 0), DeathCause::Downstream);
  let stranded = Unanswered::Stranded(death.clone());
  // The words first, as at every other death: an observer that hears it finds the team refusing.
  assert_eq!(actions[..4], died(&death));
  assert!(actions.contains(&Action::Reclaim {
    member: member(0, 0),
    outcome: Some(stranded.clone()),
  }));
  assert!(actions.contains(&Action::Reclaim {
    member: member(1, 0),
    outcome: Some(stranded),
  }));
  assert_eq!(supervisor.phase(), Phase::Stopped);
}

#[test]
fn downstream_faults_of_zero_never_kill_even_with_zero_restart_limit() {
  let options = team().with_restart_limit(0);
  let mut supervisor = running(&options, 1, MemberKind::Thread);
  let actions = supervisor.handle(
    secs(1),
    Input::Sampled {
      members: Vec::new(),
      flusher: None,
      downstream_faults: 0,
    },
  );
  assert!(actions.is_empty());
  assert_eq!(supervisor.phase(), Phase::Running);
}

#[test]
fn downstream_faults_are_ignored_during_launch() {
  let options = team().with_restart_limit(1);
  let (mut supervisor, _) = Supervisor::launch(
    &options,
    NonZeroUsize::MIN,
    MemberKind::Thread,
    Moment::from_nanos(0),
  );
  let actions = supervisor.handle(
    secs(1),
    Input::Sampled {
      members: Vec::new(),
      flusher: None,
      downstream_faults: 5,
    },
  );
  assert!(actions.is_empty());
  assert_eq!(supervisor.phase(), Phase::Launching);
}
