use core::time::Duration;

use fairlane::Moment;
use proptest::{
  prelude::*,
  test_runner::{RngSeed, TestRunner},
};

use super::super::{
  Sim,
  field::{PrepEvent, Trace, WindowField},
  freeze::landings,
  plan::{Act, BuildAct, FAIL, Gate, Plan},
  run::{DrawnStop, Script, Timed, drawn_stop},
};
use crate::{
  DeathCause, Displacement, Event, Fate, Generation, LossKind, Member, MemberIndex, MemberState,
  OutcomeKind, Priority, Refused, RetirementCause, Stopping, Unanswered,
  driver::Fact,
  fixtures::Entry as Logged,
  keyed::{Mobility, Movable, Pinned},
  ledger::Stage,
  member::Mark,
  supervisor::{Action, MemberKind, Timer},
};

const SECOND: Duration = Duration::from_secs(1);
const STALL: u64 = 4;
const LAST_TICK: u64 = 24;

const fn at(period: u64) -> Moment {
  Moment::from_nanos(period * 1_000_000_000)
}

const fn secs(seconds: u64) -> Duration {
  Duration::from_secs(seconds)
}

fn both(law: impl Fn(MemberKind)) {
  law(MemberKind::Thread);
  law(MemberKind::Task);
}

fn end<M: Mobility<Trace>>(sim: &mut Sim<WindowField<M>>) {
  sim.end_input();
  let next = Duration::from_nanos(sim.now().as_nanos()) + SECOND;
  sim.advance(next);
  sim.finished();
}

fn count_prep(events: &[PrepEvent], target: PrepEvent) -> usize {
  events.iter().filter(|&&ev| ev == target).count()
}

fn step_until_prepared<M: Mobility<Trace>>(
  sim: &mut Sim<WindowField<M>>,
  member: MemberIndex,
  want: usize,
) {
  let mut steps = 0_u32;
  while sim.table().readings().prepared < want {
    assert!(
      sim.step_member(member),
      "member {member} stopped before prepared reached {want}"
    );
    steps += 1;
    assert!(steps < 256, "member {member} never reached prepared {want}");
  }
}

const PIPELINED_PREPARE_ACTS: &[&[Act]] = &[
  &[],
  &[Act::Fail],
  &[Act::Lose],
  &[Act::Panic],
  &[Act::Stall(Gate(u32::MAX))],
];

const PIPELINED_PREPARE_AGAIN_ACTS: &[&[Act]] = &[&[], &[Act::Fail], &[Act::Lose]];

const PIPELINED_ADVANCE_ACTS: &[&[Act]] = &[
  &[],
  &[Act::Emit],
  &[Act::Forget],
  &[Act::Fail],
  &[Act::Lose],
  &[Act::Panic],
  &[Act::Emit, Act::Panic],
  &[Act::GiveUpStream],
  &[Act::Emit, Act::GiveUpStream],
  &[Act::Stall(Gate(u32::MAX))],
];

#[derive(Debug, Clone)]
struct DrawnPipelinedItem {
  period: u64,
  lane: Priority,
  key: u64,
  scope: Option<u64>,
  ends: bool,
  drop_reserve: bool,
  prepare: usize,
  prepare_again: usize,
  advance: usize,
  let_go: bool,
  fingerprint: u8,
}

#[derive(Debug, Clone, Copy)]
enum DrawnExtra {
  GiveUp {
    period: u64,
    key: u64,
    scope: Option<u64>,
  },
  Release {
    period: u64,
    scope: u64,
  },
}

#[derive(Debug, Clone, Copy)]
enum DrawnEnd {
  Input,
  Abort { period: u64, grace: u64 },
}

#[derive(Debug, Clone)]
struct DrawnPipelined {
  pinned: bool,
  width: usize,
  window: usize,
  depth: usize,
  max_streams: Option<usize>,
  room: usize,
  items: Vec<DrawnPipelinedItem>,
  extras: Vec<DrawnExtra>,
  end: DrawnEnd,
  seed: u64,
}

fn drawn_pipelined_item(stall: bool) -> impl Strategy<Value = DrawnPipelinedItem> {
  let prepare_len = if stall {
    PIPELINED_PREPARE_ACTS.len()
  } else {
    PIPELINED_PREPARE_ACTS.len() - 1
  };
  let advance_len = if stall {
    PIPELINED_ADVANCE_ACTS.len()
  } else {
    PIPELINED_ADVANCE_ACTS.len() - 1
  };
  (
    1..=6_u64,
    any::<bool>(),
    1..=4_u64,
    0..=3_u64,
    any::<bool>(),
    0..5_u8,
    0..prepare_len,
    0..PIPELINED_PREPARE_AGAIN_ACTS.len(),
    0..advance_len,
    any::<bool>(),
    0..3_u8,
  )
    .prop_map(
      |(
        period,
        batch,
        key,
        scope,
        ends,
        drop_draw,
        prepare,
        prepare_again,
        advance,
        let_go,
        fingerprint,
      )| DrawnPipelinedItem {
        period,
        lane: if batch {
          Priority::Batch
        } else {
          Priority::Interactive
        },
        key,
        scope: (scope > 0).then_some(scope),
        ends,
        drop_reserve: drop_draw == 0,
        prepare,
        prepare_again,
        advance,
        let_go,
        fingerprint,
      },
    )
}

fn drawn_extra() -> impl Strategy<Value = DrawnExtra> {
  prop_oneof![
    (1..=7_u64, 1..=4_u64, 0..=3_u64).prop_map(|(period, key, scope)| DrawnExtra::GiveUp {
      period,
      key,
      scope: (scope > 0).then_some(scope),
    }),
    (1..=7_u64, 1..=3_u64).prop_map(|(period, scope)| DrawnExtra::Release { period, scope }),
  ]
}

fn drawn_pipelined(stall: bool, abort: bool) -> impl Strategy<Value = DrawnPipelined> {
  let end = if abort {
    prop_oneof![
      Just(DrawnEnd::Input),
      (2..=8_u64, 0..=2_u64).prop_map(|(period, grace)| DrawnEnd::Abort { period, grace }),
    ]
    .boxed()
  } else {
    Just(DrawnEnd::Input).boxed()
  };
  (
    any::<bool>(),
    1..=3_usize,
    1..=3_usize,
    1..=3_usize,
    0..=4_usize,
    1..=2_usize,
    proptest::collection::vec(drawn_pipelined_item(stall), 0..=12),
    proptest::collection::vec(drawn_extra(), 0..=4),
    end,
    any::<u64>(),
  )
    .prop_map(
      |(pinned, width, window, depth, max_streams, room, items, extras, end, seed)| {
        DrawnPipelined {
          pinned,
          width,
          window,
          depth,
          max_streams: (max_streams > 0).then_some(max_streams),
          room,
          items,
          extras,
          end,
          seed,
        }
      },
    )
}

fn build_drawn_pipelined(
  drawn: &DrawnPipelined,
  kind: MemberKind,
  freeze: Option<(MemberIndex, u64)>,
) -> (Plan, Script) {
  let mut plan = Plan::standing(kind, drawn.width)
    .window(drawn.window)
    .depth(drawn.depth)
    .max_streams(drawn.max_streams)
    .room(drawn.room);
  plan.stall_timeout = Duration::from_secs(STALL);
  plan.restart_limit = 3;

  let mut acts: Vec<(Moment, Timed)> = (1..=LAST_TICK)
    .map(|period| (at(period), Timed::Drain))
    .collect();
  for (id, item) in (1_u64..).zip(&drawn.items) {
    plan = plan.address(id, item.key, item.scope, item.ends);
    plan = plan.prepare_acts(id, PIPELINED_PREPARE_ACTS[item.prepare]);
    plan = plan.prepare_acts_again(id, PIPELINED_PREPARE_AGAIN_ACTS[item.prepare_again]);
    plan = plan.acts(id, PIPELINED_ADVANCE_ACTS[item.advance]);
    if item.fingerprint > 0 {
      plan = plan.fingerprint(id, item.fingerprint);
    }
    if item.let_go {
      plan = plan.let_go_before_send(id);
    }
    if item.drop_reserve {
      acts.push((at(item.period), Timed::Reserve(item.lane, id)));
      let drop_at = (item.period + 1).min(7);
      acts.push((at(drop_at), Timed::DropHeld(id)));
    } else {
      acts.push((at(item.period), Timed::Send(item.lane, id)));
    }
  }
  for &extra in &drawn.extras {
    match extra {
      DrawnExtra::GiveUp { period, key, scope } => {
        acts.push((at(period), Timed::GiveUp(key, scope)));
      }
      DrawnExtra::Release { period, scope } => {
        acts.push((at(period), Timed::ReleaseScope(scope)));
      }
    }
  }
  match drawn.end {
    DrawnEnd::Input => {
      if freeze.is_none() {
        acts.push((at(8), Timed::EndInput));
      }
    }
    DrawnEnd::Abort { period, grace } => {
      acts.push((at(period), Timed::Abort(Duration::from_secs(grace))));
    }
  }
  acts.sort_by_key(|&(moment, _)| moment);
  let script = Script {
    acts,
    steps: 40_000,
    freeze,
  };
  (plan, script)
}

fn run_drawn_pipelined(
  drawn: &DrawnPipelined,
  kind: MemberKind,
  freeze: Option<(MemberIndex, u64)>,
) -> bool {
  let (plan, script) = build_drawn_pipelined(drawn, kind, freeze);
  let label = format!("{kind:?}, {drawn:?}, frozen {freeze:?}");
  if drawn.pinned {
    let sim = Sim::<WindowField<Pinned>>::run_pipelined(plan, script, drawn.seed, &label);
    !sim.frozen_moments().is_empty()
  } else {
    let sim = Sim::<WindowField<Movable>>::run_pipelined(plan, script, drawn.seed, &label);
    !sim.frozen_moments().is_empty()
  }
}

fn drawn_pipelined_freeze_point(
  drawn: &DrawnPipelined,
  kind: MemberKind,
  member: u32,
  pick: usize,
) -> (MemberIndex, u64) {
  let width = u32::try_from(drawn.width).expect("width fits in u32");
  let (plan, script) = build_drawn_pipelined(drawn, kind, None);
  let label = format!("{kind:?}, {drawn:?}, traced");
  if drawn.pinned {
    let traced = Sim::<WindowField<Pinned>>::run_pipelined_traced(plan, script, drawn.seed, &label);
    for offset in 0..width {
      let target = MemberIndex::new((member + offset) % width);
      let counts = landings(traced.places(target));
      if !counts.is_empty() {
        return (target, counts[pick % counts.len()]);
      }
    }
  } else {
    let traced =
      Sim::<WindowField<Movable>>::run_pipelined_traced(plan, script, drawn.seed, &label);
    for offset in 0..width {
      let target = MemberIndex::new((member + offset) % width);
      let counts = landings(traced.places(target));
      if !counts.is_empty() {
        return (target, counts[pick % counts.len()]);
      }
    }
  }
  (MemberIndex::new(member % width), 1)
}

fn check_pipelined_random_freezes(kind: MemberKind) {
  let mut runner = TestRunner::new(pipelined_properties());
  let froze = core::cell::Cell::new(0_usize);
  let total = core::cell::Cell::new(0_usize);
  let strategy = (drawn_pipelined(false, false), 0..3_u32, any::<usize>());
  runner
    .run(&strategy, |(drawn, member, pick)| {
      total.set(total.get() + 1);
      let target = drawn_pipelined_freeze_point(&drawn, kind, member, pick);
      if run_drawn_pipelined(&drawn, kind, Some(target)) {
        froze.set(froze.get() + 1);
      }
      Ok(())
    })
    .expect("pipelined random freeze schedule holds");
  let (froze, total) = (froze.get(), total.get());
  assert!(
    froze > 0,
    "{kind:?}: at least one random-freeze run must freeze (0 of {total} froze)"
  );
  assert!(
    froze * 2 >= total,
    "{kind:?}: most random-freeze runs must freeze ({froze} of {total} froze)"
  );
}

/// A drawn run, and the graceful stop that ends it. Its items share two keys, so that more of its
/// streams wait behind another.
fn drawn_pipelined_stop() -> impl Strategy<Value = (DrawnPipelined, DrawnStop)> {
  (drawn_pipelined(true, false), drawn_stop()).prop_map(|(mut drawn, stop)| {
    for item in &mut drawn.items {
      item.key = 1 + item.key % 2;
    }
    (drawn, stop)
  })
}

fn run_drawn_pipelined_stop(drawn: &DrawnPipelined, stop: &DrawnStop, kind: MemberKind) {
  let (plan, script) = build_drawn_pipelined(drawn, kind, None);
  let script = script.stopped(stop);
  let label = format!("{kind:?}, {drawn:?}, {stop:?}");
  if drawn.pinned {
    let _ = Sim::<WindowField<Pinned>>::run_pipelined(plan, script, drawn.seed, &label);
  } else {
    let _ = Sim::<WindowField<Movable>>::run_pipelined(plan, script, drawn.seed, &label);
  }
}

fn pipelined_reference(kind: MemberKind) -> (Plan, Script) {
  let mut plan = Plan::standing(kind, 3)
    .window(2)
    .depth(3)
    .max_streams(Some(3))
    .room(1)
    .address(1, 1, Some(1), false)
    .address(2, 1, Some(1), true)
    .address(3, 2, Some(1), false)
    .address(4, 2, Some(1), true)
    .address(5, 2, Some(2), true)
    .address(6, 3, Some(1), false)
    .address(7, 3, Some(1), true)
    .address(8, 1, Some(2), true)
    .prepare_acts(1, &[Act::Lose])
    .prepare_acts(2, &[Act::Fail])
    .acts(1, &[Act::Emit])
    .acts(2, &[Act::Emit])
    .acts(3, &[Act::Emit, Act::Panic])
    .acts(4, &[Act::Emit])
    .acts(6, &[Act::Forget])
    .acts(8, &[Act::Emit]);
  plan.stall_timeout = Duration::from_secs(STALL);

  let mut acts: Vec<(Moment, Timed)> = (1..=LAST_TICK)
    .map(|tick| (at(tick), Timed::Drain))
    .collect();
  acts.extend([
    (at(1), Timed::Send(Priority::Batch, 1)),
    (at(1), Timed::Send(Priority::Interactive, 3)),
    (at(2), Timed::Send(Priority::Batch, 2)),
    (at(2), Timed::Reserve(Priority::Batch, 4)),
    (at(3), Timed::Send(Priority::Batch, 5)),
    (at(3), Timed::DropHeld(4)),
    (at(4), Timed::Send(Priority::Batch, 6)),
    (at(5), Timed::GiveUp(3, Some(1))),
    (at(5), Timed::Send(Priority::Batch, 7)),
    (at(6), Timed::ReleaseScope(1)),
    (at(7), Timed::Send(Priority::Batch, 8)),
    (at(8), Timed::EndInput),
  ]);
  acts.sort_by_key(|&(moment, _)| moment);
  let script = Script {
    acts,
    steps: 40_000,
    freeze: None,
  };
  (plan, script)
}

#[test]
#[should_panic(expected = "prepare")]
fn prepare_acts_rejects_door_acts() {
  let _ = Plan::standing(MemberKind::Thread, 2).prepare_acts(1, &[Act::Emit]);
}

fn check_pipelined_same_seed(kind: MemberKind) {
  let seeds: &[u64] = if cfg!(miri) {
    &[7]
  } else {
    &[7, 1_234_567, u64::MAX]
  };
  for &seed in seeds {
    let label = format!("Pipelined {kind:?} Movable seed {seed}");
    let (p1, s1) = pipelined_reference(kind);
    let (p2, s2) = pipelined_reference(kind);
    let first = Sim::<WindowField<Movable>>::run_pipelined(p1, s1, seed, &label);
    let second = Sim::<WindowField<Movable>>::run_pipelined(p2, s2, seed, &label);
    assert_eq!(first.events(), second.events(), "{label}");
    assert_eq!(first.below().sent(), second.below().sent(), "{label}");
    assert_eq!(first.prep_events(), second.prep_events(), "{label}");
    for id in [1, 2, 3, 5, 6, 7, 8] {
      assert_eq!(first.outcome(id), second.outcome(id), "{label} item {id}");
    }

    let label = format!("Pipelined {kind:?} Pinned seed {seed}");
    let (p1, s1) = pipelined_reference(kind);
    let (p2, s2) = pipelined_reference(kind);
    let first = Sim::<WindowField<Pinned>>::run_pipelined(p1, s1, seed, &label);
    let second = Sim::<WindowField<Pinned>>::run_pipelined(p2, s2, seed, &label);
    assert_eq!(first.events(), second.events(), "{label}");
    assert_eq!(first.below().sent(), second.below().sent(), "{label}");
    assert_eq!(first.prep_events(), second.prep_events(), "{label}");
  }
}

#[test]
fn pipelined_same_seed_gives_the_same_run() {
  check_pipelined_same_seed(MemberKind::Thread);
}

#[test]
fn task_pipelined_same_seed_gives_the_same_run() {
  check_pipelined_same_seed(MemberKind::Task);
}

fn pipelined_freeze_sweep<M: Mobility<Trace>>(kind: MemberKind, tag: &str) {
  let (plan, _) = pipelined_reference(kind);
  let mut unfrozen = Sim::<WindowField<M>>::pipelined(plan);
  unfrozen.trace_places();
  unfrozen.launch();
  let mut ended = false;
  for tick in 1..=LAST_TICK {
    unfrozen.advance(Duration::from_secs(tick));
    unfrozen.below().drain(1);
    match tick {
      1 => {
        unfrozen.send(Priority::Batch, 1);
        unfrozen.send(Priority::Interactive, 3);
      }
      2 => {
        unfrozen.send(Priority::Batch, 2);
        let _ = unfrozen.reserve(Priority::Batch, 4);
      }
      3 => {
        unfrozen.send(Priority::Batch, 5);
        if unfrozen.field.held_permits.contains_key(&4) {
          unfrozen.drop_reserve(4);
        }
      }
      4 => {
        unfrozen.send(Priority::Batch, 6);
      }
      5 => {
        let _ = unfrozen.give_up(3, Some(1));
        unfrozen.send(Priority::Batch, 7);
      }
      6 => {
        let _ = unfrozen.release_scopes(|&s| s == 1);
      }
      7 => {
        unfrozen.send(Priority::Batch, 8);
      }
      8 if !ended => {
        unfrozen.end_input();
        ended = true;
      }
      _ => {}
    }
    unfrozen.settle();
    if unfrozen.is_done() {
      break;
    }
  }
  unfrozen.finished();

  let members = if cfg!(miri) { 1 } else { 3 };
  for index in (0..members).map(MemberIndex::new) {
    let counts = landings(unfrozen.places(index));
    let counts = if cfg!(miri) {
      counts.get(counts.len() / 2).copied().into_iter().collect()
    } else {
      counts
    };
    for count in counts {
      let (plan, mut script) = pipelined_reference(kind);
      script
        .acts
        .retain(|(_, act)| !matches!(act, Timed::EndInput));
      script.freeze = Some((index, count));
      let label = format!("{tag} {kind:?} freeze ({index}, {count})");
      let _ = Sim::<WindowField<M>>::run_pipelined(plan, script, 7, &label);
    }
  }
}

#[test]
fn pipelined_one_member_frozen_at_each_instant_of_a_run() {
  pipelined_freeze_sweep::<Movable>(MemberKind::Thread, "Movable");
  pipelined_freeze_sweep::<Pinned>(MemberKind::Thread, "Pinned");
}

#[test]
fn task_pipelined_one_member_frozen_at_each_instant_of_a_run() {
  pipelined_freeze_sweep::<Movable>(MemberKind::Task, "Movable");
  pipelined_freeze_sweep::<Pinned>(MemberKind::Task, "Pinned");
}

fn pipelined_properties() -> ProptestConfig {
  if cfg!(miri) {
    ProptestConfig {
      cases: 2,
      rng_seed: RngSeed::Fixed(0x5EED),
      failure_persistence: None,
      ..ProptestConfig::default()
    }
  } else {
    ProptestConfig::with_cases(64)
  }
}

proptest! {
  #![proptest_config(pipelined_properties())]

  #[test]
  fn pipelined_every_schedule_ends_on_its_oracles(drawn in drawn_pipelined(true, true)) {
    let _ = run_drawn_pipelined(&drawn, MemberKind::Thread, None);
  }

  #[test]
  fn task_pipelined_every_schedule_ends_on_its_oracles(drawn in drawn_pipelined(true, true)) {
    let _ = run_drawn_pipelined(&drawn, MemberKind::Task, None);
  }

  #[test]
  fn pipelined_a_graceful_stop_ends_whatever_is_held(
    (drawn, stop) in drawn_pipelined_stop(),
    task in any::<bool>(),
  ) {
    let kind = if task {
      MemberKind::Task
    } else {
      MemberKind::Thread
    };
    run_drawn_pipelined_stop(&drawn, &stop, kind);
  }
}

#[test]
fn pipelined_freeze_holds_over_random_schedules() {
  check_pipelined_random_freezes(MemberKind::Thread);
}

#[test]
fn task_pipelined_freeze_holds_over_random_schedules() {
  check_pipelined_random_freezes(MemberKind::Task);
}

/// A release, or an item of a later scope, closes a stream whose state rests with a member that
/// hangs in the `prepare` of the stream's next item: the drop of that state is owed to the member,
/// and listed with it alone. The member is lost, and its lists with it: the stream is listed nowhere
/// from then on.
#[test]
fn a_closed_stream_leaves_the_lists_with_its_lost_member() {
  let item = |period, scope, prepare| DrawnPipelinedItem {
    period,
    lane: Priority::Interactive,
    key: 1,
    scope,
    ends: false,
    drop_reserve: false,
    prepare,
    prepare_again: 0,
    advance: 0,
    let_go: false,
    fingerprint: 0,
  };
  let closed_by = |items, extras| DrawnPipelined {
    pinned: true,
    width: 1,
    window: 1,
    depth: 1,
    max_streams: None,
    room: 1,
    items,
    extras,
    end: DrawnEnd::Input,
    seed: 0,
  };
  let release = DrawnExtra::Release {
    period: 3,
    scope: 3,
  };
  let later = DrawnPipelinedItem {
    drop_reserve: true,
    ..item(2, Some(1), 0)
  };
  let released = closed_by(
    vec![item(3, Some(3), 4), item(1, Some(3), 0)],
    vec![release],
  );
  let superseded = closed_by(vec![item(2, None, 4), item(1, None, 0), later], Vec::new());
  for drawn in [released, superseded] {
    both(|kind| {
      let _ = run_drawn_pipelined(&drawn, kind, None);
    });
  }
}

#[test]
fn items_are_prepared_side_by_side_and_advanced_in_order() {
  both(|kind| {
    let g1 = Gate(1);
    let mut plan = Plan::standing(kind, 4)
      .window(4)
      .depth(64)
      .prepare_acts(1, &[Act::Stall(g1)]);
    for id in 0..40_u64 {
      plan = plan.address(id, 1, None, id == 39);
    }
    let mut sim = Sim::<WindowField<Movable>>::pipelined(plan);
    sim.launch();

    for id in 0..40_u64 {
      sim.send(Priority::Batch, id);
    }
    sim.settle();
    assert_eq!(
      sim.prepare_calls(1),
      1,
      "item 1 must enter prepare and wait at its gate"
    );
    assert_eq!(
      sim.prepare_calls(2),
      1,
      "item 2 must enter prepare while item 1 still waits at its gate"
    );

    sim.open(g1);
    sim.settle();
    for id in 0..40_u64 {
      assert_eq!(sim.outcome(id), Some(Ok(id)), "item {id} answered");
    }
    let stream = sim.stream_of(0).expect("stream opened");
    let seen = sim.seen_by_stream(stream);
    let ids: Vec<u64> = seen.iter().map(|&(id, ..)| id).collect();
    let expected: Vec<u64> = (0..40).collect();
    assert_eq!(ids, expected);
    assert!(seen.last().expect("non-empty").1);
    assert_eq!(sim.ended_fate(stream).map(|(f, _)| f), Some(Fate::Whole));
    end(&mut sim);
  });
}

#[test]
fn a_prepare_that_fails_reaches_its_advance() {
  both(|kind| {
    let mut plan = Plan::standing(kind, 2)
      .window(4)
      .depth(16)
      .prepare_acts(7, &[Act::Fail]);
    for id in 1..=10_u64 {
      plan = plan.address(id, 1, None, id == 10);
    }
    let mut sim = Sim::<WindowField<Movable>>::pipelined(plan);
    sim.launch();
    for id in 1..=10_u64 {
      sim.send(Priority::Batch, id);
    }
    sim.settle();

    assert_eq!(
      sim.prepare_calls(7),
      1,
      "a recoverable fault is not retried"
    );
    assert_eq!(sim.advance_made(7), Some(Err(FAIL)));
    assert_eq!(sim.advance_made(6), Some(Ok(6)));
    assert_eq!(sim.advance_made(8), Some(Ok(8)));
    assert!(
      !sim
        .events()
        .iter()
        .any(|(_, ev)| matches!(ev, Event::Lost(_))),
      "no loss for recoverable prepare fault"
    );
    for id in 1..=10_u64 {
      assert_eq!(sim.outcome(id), Some(Ok(id)), "item {id}");
    }
    let stream = sim.stream_of(1).expect("stream");
    let ids: Vec<u64> = sim
      .seen_by_stream(stream)
      .into_iter()
      .map(|(id, ..)| id)
      .collect();
    assert_eq!(ids, (1..=10).collect::<Vec<_>>());
    end(&mut sim);
  });
}

#[test]
fn a_prepare_lost_by_its_own_word_is_made_again() {
  both(|kind| {
    let g5 = Gate(5);
    let mut plan = Plan::standing(kind, 2)
      .window(2)
      .depth(8)
      .prepare_acts(5, &[Act::Stall(g5), Act::Lose])
      .prepare_acts_again(5, &[]);
    for id in 1..=6_u64 {
      plan = plan.address(id, 1, None, id == 6);
    }
    let mut sim = Sim::<WindowField<Movable>>::pipelined(plan);
    sim.launch();
    for id in 1..=6_u64 {
      sim.send(Priority::Batch, id);
    }
    sim.settle();
    // Items 5 and 6 are in the window (queue is now empty), with 5 waiting at g5.
    assert_eq!(sim.prepare_calls(5), 1);
    assert_eq!(sim.prepare_calls(6), 1);

    sim.open(g5);
    sim.settle();

    let callers = sim.prepare_callers(5);
    assert_eq!(callers.len(), 2, "item 5 prepared twice: {callers:?}");
    assert_ne!(
      callers[0].index(),
      callers[1].index(),
      "another member must prepare item 5 again: {callers:?}"
    );
    for id in 1..=6_u64 {
      assert_eq!(sim.outcome(id), Some(Ok(id)), "item {id}");
    }
    let stream = sim.stream_of(1).expect("stream");
    let ids: Vec<u64> = sim
      .seen_by_stream(stream)
      .into_iter()
      .map(|(id, ..)| id)
      .collect();
    assert_eq!(ids, vec![1, 2, 3, 4, 5, 6]);
    let lost: Vec<_> = sim
      .events()
      .iter()
      .filter_map(|(_, ev)| match ev {
        Event::Lost(report) => Some(report.loss().kind()),
        _ => None,
      })
      .collect();
    assert_eq!(lost, vec![LossKind::Declared]);
    end(&mut sim);
  });
}

#[test]
fn a_prepare_that_is_lost_twice_ends_its_stream() {
  both(|kind| {
    let g5 = Gate(5);
    let mut plan = Plan::standing(kind, 2)
      .window(2)
      .depth(8)
      .prepare_acts(5, &[Act::Stall(g5), Act::Lose])
      .prepare_acts_again(5, &[Act::Lose]);
    for id in 1..=7_u64 {
      plan = plan.address(id, 1, None, id == 7);
    }
    let mut sim = Sim::<WindowField<Movable>>::pipelined(plan);
    sim.launch();
    for id in 1..=7_u64 {
      sim.send(Priority::Batch, id);
    }
    sim.settle();
    // Window of 2 holds item 5 (stalled at g5) and item 6 (prepared); item 7 stays queued.
    assert_eq!(sim.prepare_calls(5), 1);
    assert_eq!(sim.prepare_calls(6), 1);
    assert_eq!(sim.prepare_calls(7), 0);

    sim.open(g5);
    sim.settle();
    sim.advance(secs(2));

    assert_eq!(
      sim.prepare_calls(5),
      2,
      "item 5 must be prepared twice and never a third time"
    );
    for id in [5, 6, 7] {
      assert!(
        matches!(
          sim.outcome(id),
          Some(Err(Unanswered::Displaced(Displacement::Lost(_))))
        ),
        "item {id} reads Displaced(Lost), got {:?}",
        sim.outcome(id)
      );
    }
    for id in 1..=7_u64 {
      assert!(
        !matches!(sim.outcome(id), Some(Err(Unanswered::Blamed(_)))),
        "nobody is blamed for item {id}"
      );
    }
    let stream = sim.stream_of(1).expect("stream");
    let seen: Vec<u64> = sim
      .seen_by_stream(stream)
      .into_iter()
      .map(|(id, ..)| id)
      .collect();
    assert_eq!(seen, vec![1, 2, 3, 4]);
    end(&mut sim);
  });
}

#[test]
fn a_front_lost_once_in_a_full_window_is_made_again() {
  both(|kind| {
    let g1 = Gate(1);
    let g2 = Gate(2);
    let plan = Plan::standing(kind, 3)
      .window(2)
      .depth(8)
      .address(1, 1, None, false)
      .address(2, 1, None, false)
      .address(3, 1, None, true)
      .prepare_acts(1, &[Act::Stall(g1), Act::Lose])
      .prepare_acts_again(1, &[])
      .prepare_acts(2, &[Act::Stall(g2)]);
    let mut sim = Sim::<WindowField<Movable>>::pipelined(plan);
    sim.launch();
    for id in [1, 2, 3] {
      sim.send(Priority::Batch, id);
    }
    sim.settle();
    assert_eq!(sim.prepare_calls(1), 1);
    assert_eq!(sim.prepare_calls(2), 1);
    assert_eq!(sim.prepare_calls(3), 0);

    // Front loses while the window of 2 is full (item 2 still preparing at g2).
    sim.open(g1);
    sim.settle();
    assert_eq!(
      sim.prepare_calls(1),
      2,
      "front waiting cell must be asked even while window is full"
    );

    sim.open(g2);
    sim.settle();
    for id in [1, 2, 3] {
      assert_eq!(sim.outcome(id), Some(Ok(id)), "item {id}");
    }
    let stream = sim.stream_of(1).expect("stream");
    let ids: Vec<u64> = sim
      .seen_by_stream(stream)
      .into_iter()
      .map(|(id, ..)| id)
      .collect();
    assert_eq!(ids, vec![1, 2, 3]);
    end(&mut sim);
  });
}

#[test]
fn an_earlier_item_lost_once_behind_the_last_take() {
  both(|kind| {
    let g1 = Gate(1);
    let g2 = Gate(2);
    let plan = Plan::standing(kind, 3)
      .window(4)
      .depth(8)
      .address(1, 1, None, false)
      .address(2, 1, None, true)
      .prepare_acts(1, &[Act::Stall(g1), Act::Lose])
      .prepare_acts_again(1, &[])
      .prepare_acts(2, &[Act::Stall(g2)]);
    let mut sim = Sim::<WindowField<Movable>>::pipelined(plan);
    sim.launch();
    sim.send(Priority::Batch, 1);
    sim.send(Priority::Batch, 2);
    sim.settle();
    assert_eq!(sim.prepare_calls(1), 1);
    assert_eq!(sim.prepare_calls(2), 1);

    // Ending item 2 has already been taken; earlier item 1 loses once and must still be asked.
    sim.open(g1);
    sim.settle();
    assert_eq!(
      sim.prepare_calls(1),
      2,
      "waiting cell must be asked even after the ending item was taken"
    );

    sim.open(g2);
    sim.settle();
    assert_eq!(sim.outcome(1), Some(Ok(1)));
    assert_eq!(sim.outcome(2), Some(Ok(2)));
    let stream = sim.stream_of(1).expect("stream");
    let seen = sim.seen_by_stream(stream);
    assert_eq!(seen.len(), 2);
    assert_eq!(seen[0].0, 1);
    assert!(!seen[0].1);
    assert_eq!(seen[1].0, 2);
    assert!(seen[1].1);
    assert_eq!(sim.ended_fate(stream).map(|(f, _)| f), Some(Fate::Whole));
    end(&mut sim);
  });
}

#[test]
fn a_prepare_that_panics_ends_its_stream() {
  both(|kind| {
    let g2 = Gate(2);
    let g3 = Gate(3);
    let plan = Plan::standing(kind, 2)
      .window(2)
      .depth(8)
      .address(2, 10, Some(1), false)
      .address(3, 10, Some(1), false)
      .address(4, 10, Some(1), true)
      .address(5, 10, Some(2), true)
      .prepare_acts(2, &[Act::Stall(g2)])
      .prepare_acts(3, &[Act::Stall(g3), Act::Panic])
      .fingerprint(3, 0x33)
      .fingerprint(5, 0x33);
    let mut sim = Sim::<WindowField<Movable>>::pipelined(plan);
    sim.launch();
    for id in [2, 3, 4] {
      sim.send(Priority::Batch, id);
    }
    sim.settle();
    let m2 = sim.prepare_callers(2)[0].index();
    assert_eq!(sim.prepare_calls(3), 1);
    assert_eq!(sim.prepare_calls(4), 0);

    // Let item 2 finish prepare and rest in the window without advancing it.
    sim.open(g2);
    step_until_prepared(&mut sim, m2, 1);
    sim.hold(m2);

    // Item 3 panics while item 2 rests prepared in the window and item 4 is queued.
    sim.open(g3);
    sim.settle();
    sim.release(m2);
    sim.settle();

    assert!(matches!(sim.outcome(3), Some(Err(Unanswered::Blamed(_)))));
    assert!(matches!(
      sim.outcome(2),
      Some(Err(Unanswered::Displaced(Displacement::Lost(_))))
    ));
    assert!(matches!(
      sim.outcome(4),
      Some(Err(Unanswered::Displaced(Displacement::Lost(_))))
    ));
    let stream = sim.stream_of(2).expect("stream");
    assert!(
      sim.seen_by_stream(stream).is_empty(),
      "none of 2, 3, 4 may be advanced"
    );
    assert_eq!(
      sim.ended_fate(stream).map(|(f, _)| f),
      Some(Fate::GivenUp(OutcomeKind::Blamed))
    );

    // Same content sent again in a later scope reads Quarantined.
    sim.send(Priority::Batch, 5);
    assert!(
      matches!(sim.refusal(5), Some(Refused::Quarantined(_))),
      "blamed prepare content must be quarantined, got {:?}",
      sim.refusal(5)
    );
    end(&mut sim);
  });
}

#[test]
fn a_refused_item_takes_what_is_prepared_before_it() {
  both(|kind| {
    let g0 = Gate(10);
    let plan = Plan::standing(kind, 2)
      .window(4)
      .depth(8)
      .address(0, 10, None, false)
      .address(1, 10, None, false)
      .address(2, 10, None, false)
      .address(3, 10, None, false)
      .address(4, 10, None, true)
      .acts(0, &[Act::Stall(g0)])
      .let_go_before_send(3);
    let mut sim = Sim::<WindowField<Movable>>::pipelined(plan);
    sim.launch();

    // Advance item 0 to its gate, and prepare items 1 and 2 into the window.
    for id in [0, 1, 2] {
      sim.send(Priority::Batch, id);
    }
    sim.settle();
    assert_eq!(sim.table().readings().prepared, 2);

    // Item 3 is withdrawn before its take; window of 4 holds 0 (advancing), 1 & 2 (prepared), and
    // 3 (taken and refused), leaving 4 queued.
    sim.send(Priority::Batch, 3);
    sim.send(Priority::Batch, 4);
    sim.settle();

    sim.open(g0);
    sim.settle();

    // All outcomes and drops are verified before stopping the team.
    assert_eq!(sim.outcome(0), Some(Ok(0)));
    assert_eq!(sim.outcome(3), Some(Err(Unanswered::Withdrawn)));
    for id in [1, 2, 4] {
      assert_eq!(
        sim.outcome(id),
        Some(Err(Unanswered::Displaced(Displacement::Withdrawn))),
        "item {id}"
      );
    }
    let stream = sim.stream_of(0).expect("stream");
    let seen: Vec<u64> = sim
      .seen_by_stream(stream)
      .into_iter()
      .map(|(id, ..)| id)
      .collect();
    assert_eq!(seen, vec![0], "none of 1, 2, 3, 4 may be advanced");
    let prep = sim.prep_events();
    for id in [1, 2] {
      assert_eq!(count_prep(&prep, PrepEvent::Made(id)), 1);
      assert_eq!(count_prep(&prep, PrepEvent::Advanced(id)), 0);
      assert_eq!(count_prep(&prep, PrepEvent::LetGo(id)), 1);
    }
    end(&mut sim);
  });
}

#[test]
fn a_prepare_that_hangs_is_blamed_and_rests_nothing() {
  both(|kind| {
    let g_s2 = Gate(1);
    let g_dummy = Gate(2);
    let g5 = Gate(5);
    let g_rebuild = Gate(99);
    let mut plan = Plan::standing(kind, 2)
      .window(4)
      .depth(8)
      .address(10, 20, None, false)
      .address(11, 20, None, true)
      .address(99, 99, None, true)
      .address(5, 10, None, false)
      .address(6, 10, None, true)
      .acts(10, &[Act::Stall(g_s2)])
      .prepare_acts(99, &[Act::Stall(g_dummy)])
      .prepare_acts(5, &[Act::Stall(g5)]);
    plan.stall_timeout = secs(STALL);
    if kind == MemberKind::Task {
      plan = plan.build(0, 1, BuildAct::Stall(g_rebuild));
    }
    let mut sim = Sim::<WindowField<Movable>>::pipelined(plan);
    sim.launch();

    // Send item 10 of movable stream S2 (key 20): whoever advances it owns S2 and waits at g_s2.
    sim.send(Priority::Batch, 10);
    sim.settle();
    let s2 = sim.stream_of(10).expect("s2");
    let owner = sim.seen_by_stream(s2)[0].3.index();
    let other = if owner == MemberIndex::new(0) {
      MemberIndex::new(1)
    } else {
      MemberIndex::new(0)
    };
    assert_eq!(owner, MemberIndex::new(0));

    // Park `other` at g_dummy on a one-item stream, then finish S2's item 10 so `owner` is the
    // sole free member in line and takes item 5's prepare on S1 (key 10).
    sim.send(Priority::Batch, 99);
    sim.settle();
    sim.open(g_s2);
    sim.settle();
    assert_eq!(sim.outcome(10), Some(Ok(10)));

    sim.send(Priority::Batch, 5);
    sim.settle();
    assert_eq!(
      sim.prepare_callers(5),
      &[Member::new(owner, Generation::new(0))]
    );

    // Free `other` so it prepares item 6 on S1.
    sim.open(g_dummy);
    sim.settle();
    assert_eq!(sim.outcome(99), Some(Ok(99)));
    sim.send(Priority::Batch, 6);
    sim.settle();
    assert_eq!(sim.prepare_calls(6), 1);

    // Advance past stall timeout so `owner` is fenced and reclaimed.
    sim.advance(secs(STALL + 2));
    assert!(matches!(sim.outcome(5), Some(Err(Unanswered::Blamed(_)))));
    assert!(matches!(
      sim.outcome(6),
      Some(Err(Unanswered::Displaced(Displacement::Lost(_))))
    ));
    if kind == MemberKind::Thread {
      assert_eq!(sim.state(owner), MemberState::OutOfService);
    }

    // Open g5 so a hanging thread's prepare returns behind the fence and drops what it made.
    sim.open(g5);
    sim.settle();

    // Send S2's next item: `other` advances it on the same stream state.
    sim.send(Priority::Batch, 11);
    sim.settle();
    assert_eq!(sim.outcome(11), Some(Ok(11)));
    assert_eq!(sim.worker(11).map(|m| m.index()), Some(other));
    let seen_s2 = sim.seen_by_stream(s2);
    assert_eq!(seen_s2.len(), 2);
    assert_eq!(seen_s2[0].2, seen_s2[1].2, "movable stream keeps its state");
    assert_eq!(seen_s2[1].3.index(), other);

    if kind == MemberKind::Task {
      sim.open(g_rebuild);
      sim.advance(secs(STALL + 4));
      assert_eq!(sim.current_member(owner).generation(), Generation::new(1));
      assert_eq!(sim.state(owner), MemberState::Serving);
    } else {
      assert!(
        sim
          .events()
          .iter()
          .any(|(_, ev)| matches!(ev, Event::OutOfService(_))),
        "stalled thread was reported OutOfService"
      );
    }

    let prep = sim.prep_events();
    let made5 = count_prep(&prep, PrepEvent::Made(5));
    let let_go5 = count_prep(&prep, PrepEvent::LetGo(5));
    assert_eq!(made5, let_go5, "what item 5 made is let go once");
    assert_eq!(count_prep(&prep, PrepEvent::Advanced(5)), 0);
    if kind == MemberKind::Thread {
      assert_eq!(made5, 1);
    }

    // Item 5 must never receive Mark::Requeued behind its Settled mark.
    let entries = sim.log_entries();
    let mut saw_settled = false;
    for entry in entries {
      if let Logged::Mark(mark, filing) = entry
        && filing.origin == 5
      {
        if matches!(mark, Mark::Settled(_)) {
          saw_settled = true;
        }
        assert!(
          !(saw_settled && mark == Mark::Requeued),
          "no requeued behind settled for item 5"
        );
      }
    }
    end(&mut sim);
  });
}

#[test]
fn an_advance_that_is_lost_ends_its_stream() {
  both(|kind| {
    for loss_act in [Act::Panic, Act::Lose] {
      let g12 = Gate(12);
      let g16 = Gate(16);
      let mut plan = Plan::standing(kind, 2)
        .window(5)
        .depth(8)
        .acts(12, &[Act::Stall(g12), loss_act])
        .prepare_acts(16, &[Act::Stall(g16)]);
      for id in 12..=17_u64 {
        plan = plan.address(id, 1, None, id == 17);
      }
      let mut sim = Sim::<WindowField<Movable>>::pipelined(plan);
      sim.launch();
      for id in 12..=17_u64 {
        sim.send(Priority::Batch, id);
      }
      sim.settle();
      assert_eq!(sim.table().readings().prepared, 3);
      assert_eq!(sim.prepare_calls(16), 1);
      assert_eq!(sim.prepare_calls(17), 0);

      // Item 12's advance fails while 13..=15 are prepared, 16 is preparing, and 17 is queued.
      sim.open(g12);
      sim.settle();
      assert_eq!(sim.outcome(16), None, "16 still waits in its prepare");
      assert_eq!(count_prep(&sim.prep_events(), PrepEvent::LetGo(16)), 0);

      // Item 16 comes back from prepare and is handed over as Displaced(Lost), dropping its value.
      sim.open(g16);
      sim.settle();

      match loss_act {
        Act::Panic => assert!(matches!(sim.outcome(12), Some(Err(Unanswered::Blamed(_))))),
        Act::Lose => assert!(matches!(
          sim.outcome(12),
          Some(Err(Unanswered::Displaced(Displacement::Lost(_))))
        )),
        _ => unreachable!(),
      }
      for id in 13..=17_u64 {
        assert!(
          matches!(
            sim.outcome(id),
            Some(Err(Unanswered::Displaced(Displacement::Lost(_))))
          ),
          "item {id} ({loss_act:?}), got {:?}",
          sim.outcome(id)
        );
      }
      let stream = sim.stream_of(12).expect("stream");
      let seen: Vec<u64> = sim
        .seen_by_stream(stream)
        .into_iter()
        .map(|(id, ..)| id)
        .collect();
      assert_eq!(seen, vec![12], "none of 13..=17 may be advanced");
      let prep = sim.prep_events();
      for id in 13..=16_u64 {
        assert_eq!(count_prep(&prep, PrepEvent::Made(id)), 1);
        assert_eq!(count_prep(&prep, PrepEvent::Advanced(id)), 0);
        assert_eq!(count_prep(&prep, PrepEvent::LetGo(id)), 1);
      }
      end(&mut sim);
    }
  });
}

fn run_owner_lost_in_prepare<M: Mobility<Trace>>(kind: MemberKind, pinned: bool) {
  let g1 = Gate(1);
  let g_dummy = Gate(2);
  let g10 = Gate(10);
  let plan = Plan::standing(kind, 2)
    .window(4)
    .depth(8)
    .address(1, 10, None, false)
    .address(2, 10, None, false)
    .address(3, 10, None, true)
    .address(99, 99, None, true)
    .address(10, 20, None, true)
    .acts(1, &[Act::Stall(g1)])
    .prepare_acts(99, &[Act::Stall(g_dummy)])
    .prepare_acts(10, &[Act::Stall(g10), Act::Panic]);
  let mut sim = Sim::<WindowField<M>>::pipelined(plan);
  sim.launch();

  // A owns S (key 10) and waits at g1; park B at g_dummy so A is sole free member when g1 opens.
  sim.send(Priority::Batch, 1);
  sim.settle();
  let s = sim.stream_of(1).expect("stream S");
  let a = sim.seen_by_stream(s)[0].3.index();
  let b = if a == MemberIndex::new(0) {
    MemberIndex::new(1)
  } else {
    MemberIndex::new(0)
  };
  sim.send(Priority::Batch, 99);
  sim.settle();
  sim.open(g1);
  sim.settle();
  assert_eq!(sim.outcome(1), Some(Ok(1)));

  // A takes prepare for T (key 20) and waits at g10; then free B to prepare two items of S.
  sim.send(Priority::Batch, 10);
  sim.settle();
  assert_eq!(
    sim.prepare_callers(10),
    &[Member::new(a, Generation::new(0))]
  );
  sim.open(g_dummy);
  sim.settle();
  assert_eq!(sim.outcome(99), Some(Ok(99)));

  sim.send(Priority::Batch, 2);
  sim.send(Priority::Batch, 3);
  sim.settle();
  assert_eq!(sim.table().readings().prepared, 2);
  assert_eq!(sim.outcome(2), None);
  assert_eq!(sim.outcome(3), None);

  // A panics in prepare for T.
  sim.open(g10);
  sim.settle();

  if pinned {
    assert!(matches!(
      sim.outcome(2),
      Some(Err(Unanswered::Displaced(Displacement::Lost(_))))
    ));
    assert!(matches!(
      sim.outcome(3),
      Some(Err(Unanswered::Displaced(Displacement::Lost(_))))
    ));
    let seen: Vec<u64> = sim
      .seen_by_stream(s)
      .into_iter()
      .map(|(id, ..)| id)
      .collect();
    assert_eq!(seen, vec![1]);
  } else {
    assert_eq!(sim.outcome(2), Some(Ok(2)));
    assert_eq!(sim.outcome(3), Some(Ok(3)));
    let seen = sim.seen_by_stream(s);
    assert_eq!(seen.len(), 3);
    assert_eq!(seen[0].0, 1);
    assert_eq!(seen[1].0, 2);
    assert_eq!(seen[2].0, 3);
    assert_eq!(seen[0].2, seen[1].2, "item 2 keeps S's state");
    assert_eq!(seen[1].2, seen[2].2, "item 3 keeps S's state");
    assert_eq!(seen[1].3.index(), b, "B advances item 2");
    assert_eq!(seen[2].3.index(), b, "B advances item 3");
  }
  end(&mut sim);
}

#[test]
fn an_owner_lost_in_a_prepare_leaves_its_own_streams() {
  both(|kind| {
    run_owner_lost_in_prepare::<Movable>(kind, false);
    run_owner_lost_in_prepare::<Pinned>(kind, true);
  });
}

#[test]
fn a_state_that_fails_on_every_advance_retires() {
  both(|kind| {
    let mut plan = Plan::standing(kind, 1).window(2).depth(8);
    plan.restart_limit = 5;
    for id in 1..=5_u64 {
      plan = plan.address(id, id, None, true).acts(id, &[Act::Panic]);
    }
    let mut sim = Sim::<WindowField<Movable>>::pipelined(plan);
    sim.launch();

    let mut now = 0_u64;
    for id in 1..=5_u64 {
      sim.send(Priority::Batch, id);
      now += 20;
      sim.advance(secs(now));
    }

    let retired: Vec<_> = sim
      .events()
      .iter()
      .filter_map(|(_, ev)| match ev {
        Event::Retired(r) => Some(r.cause().clone()),
        _ => None,
      })
      .collect();
    assert_eq!(retired, vec![RetirementCause::RestartLimit]);
    assert!(
      sim.events().iter().any(|(_, ev)| matches!(
        ev,
        Event::Died(death) if matches!(death.cause(), DeathCause::Retired(_))
      )),
      "team must die after sole member retires at fifth advance loss"
    );
    assert_eq!(sim.state(MemberIndex::new(0)), MemberState::Retired);
    end(&mut sim);
  });
}

#[test]
fn an_encoder_that_always_loses_retires() {
  both(|kind| {
    let mut plan = Plan::standing(kind, 1).window(2).depth(8);
    plan.restart_limit = 5;
    for pair in 0..5_u64 {
      let odd = pair * 2 + 1;
      let even = pair * 2 + 2;
      plan = plan
        .address(odd, odd, None, true)
        .prepare_acts(odd, &[Act::Lose])
        .prepare_acts_again(odd, &[Act::Fail])
        .address(even, even, None, true)
        .prepare_acts(even, &[Act::Fail]);
    }
    let mut sim = Sim::<WindowField<Movable>>::pipelined(plan);
    sim.launch();

    let mut now = 0_u64;
    for pair in 0..5_u64 {
      let odd = pair * 2 + 1;
      let even = pair * 2 + 2;
      sim.send(Priority::Batch, odd);
      now += 20;
      sim.advance(secs(now));
      if sim.state(MemberIndex::new(0)) == MemberState::Retired {
        break;
      }
      sim.send(Priority::Batch, even);
      now += 20;
      sim.advance(secs(now));
    }

    let retired: Vec<_> = sim
      .events()
      .iter()
      .filter_map(|(_, ev)| match ev {
        Event::Retired(r) => Some(r.cause().clone()),
        _ => None,
      })
      .collect();
    assert_eq!(retired, vec![RetirementCause::RestartLimit]);
    assert!(
      sim.events().iter().any(|(_, ev)| matches!(
        ev,
        Event::Died(death) if matches!(death.cause(), DeathCause::Retired(_))
      )),
      "team must die after sole member retires at fifth prepare loss"
    );
    assert_eq!(sim.state(MemberIndex::new(0)), MemberState::Retired);
    end(&mut sim);
  });
}

#[test]
fn a_member_that_only_prepares_is_not_charged_for_its_builds() {
  both(|kind| {
    let g_init = Gate(1);
    let mut plan = Plan::standing(kind, 2)
      .window(4)
      .depth(16)
      .address(99, 99, None, true)
      .prepare_acts(99, &[Act::Stall(g_init)])
      .address(1, 10, None, false);
    plan.restart_limit = 5;
    plan.stall_timeout = secs(300);
    for round in 0..5_u64 {
      let hold_id = 300 + round;
      let panic_id = 100 + round;
      let ok_id = 200 + round;
      let g_b = Gate(10 + u32::try_from(round).unwrap());
      plan = plan
        .address(hold_id, 10, None, false)
        .acts(hold_id, &[Act::Stall(g_b)])
        .address(panic_id, panic_id, None, true)
        .prepare_acts(panic_id, &[Act::Panic])
        .address(ok_id, 10, None, round == 4)
        .build(0, round * 2 + 1, BuildAct::Later);
    }
    let mut sim = Sim::<WindowField<Movable>>::pipelined(plan);
    sim.launch();

    let a = MemberIndex::new(0);
    let b = MemberIndex::new(1);

    // Park A (m0, front of line) at g_init so B (m1) prepares and advances item 1 and owns S.
    sim.send(Priority::Batch, 99);
    sim.settle();
    assert_eq!(
      sim.prepare_callers(99),
      &[Member::new(a, Generation::new(0))]
    );
    sim.send(Priority::Batch, 1);
    sim.settle();
    assert_eq!(sim.outcome(1), Some(Ok(1)));
    let s = sim.stream_of(1).expect("stream S");
    assert_eq!(sim.seen_by_stream(s)[0].3.index(), b);
    sim.open(g_init);
    sim.settle();
    assert_eq!(sim.outcome(99), Some(Ok(99)));

    let mut now = 0_u64;
    for round in 0..5_u64 {
      let hold_id = 300 + round;
      let panic_id = 100 + round;
      let ok_id = 200 + round;
      let g_b = Gate(10 + u32::try_from(round).unwrap());

      // Park B in advance on its own stream S so A is the sole free member.
      sim.send(Priority::Batch, hold_id);
      sim.settle();

      // A panics in prepare; its first rebuild says Later; its next rebuild succeeds.
      sim.send(Priority::Batch, panic_id);
      sim.settle();
      now += 10;
      sim.advance(secs(now));
      assert_eq!(sim.state(a), MemberState::Serving, "round {round} built");

      // A prepares an item of B's own stream S, returning Ok (clearing prepare and outside counts);
      // B advances it once g_b opens so A never advances any stream.
      sim.send(Priority::Batch, ok_id);
      sim.settle();
      assert_eq!(
        sim.prepare_callers(ok_id),
        &[Member::new(a, Generation::new((round + 1) * 2))]
      );
      sim.open(g_b);
      sim.settle();
      assert_eq!(sim.outcome(hold_id), Some(Ok(hold_id)));
      assert_eq!(sim.outcome(ok_id), Some(Ok(ok_id)));
    }

    assert_eq!(sim.state(a), MemberState::Serving);
    assert!(
      !sim
        .events()
        .iter()
        .any(|(_, ev)| matches!(ev, Event::Retired(_) | Event::Died(_))),
      "A must never retire"
    );
    for &(_, _, _, who) in &sim.seen_by_stream(s) {
      assert_eq!(who.index(), b, "B advances every item of S");
    }
    end(&mut sim);
  });
}

#[test]
fn a_stream_that_waits_in_line_is_not_prepared() {
  both(|kind| {
    let g1 = Gate(1);
    let plan = Plan::standing(kind, 3)
      .window(4)
      .depth(8)
      .address(1, 10, None, false)
      .address(2, 10, None, true)
      .address(3, 10, None, false)
      .address(4, 10, None, false)
      .address(5, 10, None, false)
      .address(6, 10, None, true)
      .acts(1, &[Act::Stall(g1)]);
    let mut sim = Sim::<WindowField<Movable>>::pipelined(plan);
    sim.launch();

    sim.send(Priority::Batch, 1);
    sim.send(Priority::Batch, 2);
    sim.settle();
    for id in 3..=6_u64 {
      sim.send(Priority::Batch, id);
    }
    sim.settle();

    let s1 = sim.stream_of(1).expect("s1");
    let s2 = sim.stream_of(3).expect("s2");
    assert_ne!(s1, s2);
    for id in 3..=6_u64 {
      assert_eq!(
        sim.prepare_calls(id),
        0,
        "waiting stream item {id} must not be prepared before s1 leaves"
      );
      assert_eq!(sim.outcome(id), None);
    }

    sim.open(g1);
    sim.settle();
    for id in 1..=6_u64 {
      assert_eq!(sim.outcome(id), Some(Ok(id)), "item {id}");
    }
    let seen1 = sim.seen_by_stream(s1);
    let seen2 = sim.seen_by_stream(s2);
    assert_eq!(
      seen2.iter().map(|&(id, ..)| id).collect::<Vec<_>>(),
      vec![3, 4, 5, 6]
    );
    assert!(seen2[3].1);
    assert_ne!(
      seen1[0].2, seen2[0].2,
      "promoted stream runs on a fresh state"
    );
    end(&mut sim);
  });
}

#[test]
fn a_release_discards_a_window_by_name() {
  both(|kind| {
    let g1 = Gate(1);
    let g2 = Gate(2);
    let g3 = Gate(3);
    let plan = Plan::standing(kind, 3)
      .window(3)
      .depth(8)
      .address(1, 10, Some(1), false)
      .address(2, 10, Some(1), false)
      .address(3, 10, Some(1), false)
      .address(4, 10, Some(1), true)
      .prepare_acts(1, &[Act::Stall(g1)])
      .prepare_acts(2, &[Act::Stall(g2)])
      .prepare_acts(3, &[Act::Stall(g3)]);
    let mut sim = Sim::<WindowField<Movable>>::pipelined(plan);
    sim.launch();

    for id in 1..=4_u64 {
      sim.send(Priority::Batch, id);
    }
    sim.settle();
    let m1 = sim.prepare_callers(1)[0].index();
    let m2 = sim.prepare_callers(2)[0].index();
    assert_eq!(sim.prepare_calls(3), 1);
    assert_eq!(sim.prepare_calls(4), 0);

    // Rest items 1 and 2 into the window without advancing either.
    sim.open(g1);
    step_until_prepared(&mut sim, m1, 1);
    sim.hold(m1);
    sim.open(g2);
    step_until_prepared(&mut sim, m2, 2);
    sim.hold(m2);
    assert_eq!(sim.table().readings().prepared, 2);

    assert_eq!(sim.release_scopes(|&sc| sc == 1), 1);
    sim.release(m1);
    sim.release(m2);
    sim.settle();

    assert_eq!(sim.outcome(3), None, "item 3 still waits at g3");
    assert_eq!(count_prep(&sim.prep_events(), PrepEvent::LetGo(3)), 0);
    for id in [1, 2, 4] {
      assert_eq!(
        sim.outcome(id),
        Some(Err(Unanswered::Displaced(Displacement::Released))),
        "item {id}"
      );
    }

    sim.open(g3);
    sim.settle();
    assert_eq!(
      sim.outcome(3),
      Some(Err(Unanswered::Displaced(Displacement::Released)))
    );
    let stream = sim.stream_of(1).expect("stream");
    assert!(sim.seen_by_stream(stream).is_empty());
    let prep = sim.prep_events();
    for id in [1, 2, 3] {
      assert_eq!(count_prep(&prep, PrepEvent::Made(id)), 1);
      assert_eq!(count_prep(&prep, PrepEvent::Advanced(id)), 0);
      assert_eq!(count_prep(&prep, PrepEvent::LetGo(id)), 1);
    }
    end(&mut sim);
  });
}

#[test]
fn an_abort_takes_in_no_prepare_that_comes_back() {
  both(|kind| {
    let g1 = Gate(1);
    let plan = Plan::standing(kind, 2)
      .window(2)
      .depth(8)
      .address(1, 10, None, true)
      .prepare_acts(1, &[Act::Stall(g1)]);
    let mut sim = Sim::<WindowField<Movable>>::pipelined(plan);
    sim.launch();

    sim.send(Priority::Batch, 1);
    sim.settle();
    assert_eq!(sim.prepare_calls(1), 1);

    // Abort with grace while prepare waits at g1; then open g1 within the grace.
    sim.stop(Stopping::Aborting, Some(secs(10)));
    sim.advance(secs(1));
    sim.open(g1);
    sim.settle();
    sim.advance(secs(2));

    assert_eq!(
      sim.outcome(1),
      Some(Err(Unanswered::Stopped(Stopping::Aborting)))
    );
    let prep = sim.prep_events();
    assert_eq!(count_prep(&prep, PrepEvent::Made(1)), 1);
    assert_eq!(count_prep(&prep, PrepEvent::Advanced(1)), 0);
    assert_eq!(count_prep(&prep, PrepEvent::LetGo(1)), 1);
    assert!(sim.is_done());
    sim.finished();
  });
}

#[test]
fn a_graceful_stop_advances_what_its_windows_hold() {
  both(|kind| {
    let g1 = Gate(1);
    let g2 = Gate(2);
    let plan = Plan::standing(kind, 2)
      .window(2)
      .depth(8)
      .address(1, 10, None, false)
      .address(2, 10, None, false)
      .address(3, 10, None, true)
      .prepare_acts(1, &[Act::Stall(g1)])
      .prepare_acts(2, &[Act::Stall(g2)]);
    let mut sim = Sim::<WindowField<Movable>>::pipelined(plan);
    sim.launch();

    for id in [1, 2, 3] {
      sim.send(Priority::Batch, id);
    }
    sim.settle();
    let m1 = sim.prepare_callers(1)[0].index();
    assert_eq!(sim.prepare_calls(2), 1);
    assert_eq!(sim.prepare_calls(3), 0);

    // One prepared, one being prepared at g2, one queued.
    sim.open(g1);
    step_until_prepared(&mut sim, m1, 1);
    sim.hold(m1);

    sim.end_input();
    sim.release(m1);
    sim.advance(secs(1));
    assert!(
      !sim.table().lists.has_ended(),
      "a graceful stop keeps the team open while a window holds items"
    );
    assert_eq!(
      sim.state(m1),
      MemberState::Leaving,
      "the stream's owner stays until its window is empty"
    );
    sim.open(g2);
    sim.advance(secs(2));

    for id in [1, 2, 3] {
      assert_eq!(sim.outcome(id), Some(Ok(id)), "item {id}");
    }
    let stream = sim.stream_of(1).expect("stream");
    let ids: Vec<u64> = sim
      .seen_by_stream(stream)
      .into_iter()
      .map(|(id, ..)| id)
      .collect();
    assert_eq!(ids, vec![1, 2, 3]);
    assert!(sim.is_done());
    sim.finished();
  });
}

#[test]
fn a_body_gives_up_its_stream_from_its_advance() {
  both(|kind| {
    for before_answer in [true, false] {
      let g3 = Gate(3);
      let g5 = Gate(5);
      let acts3: &[Act] = if before_answer {
        &[Act::Stall(g3), Act::GiveUpStream]
      } else {
        &[Act::Stall(g3), Act::AnswerNow, Act::GiveUpStream]
      };
      let plan = Plan::standing(kind, 2)
        .window(3)
        .depth(8)
        .address(3, 10, None, false)
        .address(4, 10, None, false)
        .address(5, 10, None, false)
        .address(6, 10, None, true)
        .acts(3, acts3)
        .prepare_acts(5, &[Act::Stall(g5)]);
      let mut sim = Sim::<WindowField<Movable>>::pipelined(plan);
      sim.launch();

      for id in 3..=6_u64 {
        sim.send(Priority::Batch, id);
      }
      sim.settle();
      let stream = sim.stream_of(3).expect("stream");
      let owner = sim.seen_by_stream(stream)[0].3;
      assert_eq!(sim.table().readings().prepared, 1);
      assert_eq!(sim.prepare_calls(5), 1);
      assert_eq!(sim.prepare_calls(6), 0);

      sim.open(g3);
      sim.settle();
      sim.open(g5);
      sim.settle();

      assert_eq!(sim.outcome(3), Some(Ok(3)));
      for id in [4, 5, 6] {
        assert_eq!(
          sim.outcome(id),
          Some(Err(Unanswered::Displaced(Displacement::GivenUp))),
          "item {id} (before_answer={before_answer})"
        );
      }
      assert_eq!(
        sim.current_member(owner.index()),
        owner,
        "same generation serves on"
      );
      assert_eq!(sim.state(owner.index()), MemberState::Serving);
      assert!(
        !sim
          .events()
          .iter()
          .any(|(_, ev)| matches!(ev, Event::Lost(_))),
        "no member loss on give_up_stream"
      );
      assert_eq!(
        sim.ended_fate(stream).map(|(f, _)| f),
        Some(Fate::GivenUp(OutcomeKind::Displaced))
      );
      let ended_count = sim
        .log_entries()
        .into_iter()
        .filter(|entry| matches!(entry, Logged::Ended(_, _)))
        .count();
      assert_eq!(ended_count, 1, "ended comes once");
      end(&mut sim);
    }
  });
}

#[test]
fn a_caller_that_lets_go_behind_the_take_is_worked_through() {
  both(|kind| {
    let g1 = Gate(1);
    let plan = Plan::standing(kind, 2)
      .window(2)
      .depth(8)
      .address(1, 10, None, true)
      .prepare_acts(1, &[Act::Stall(g1)])
      .acts(1, &[Act::Withdrawn]);
    let mut sim = Sim::<WindowField<Movable>>::pipelined(plan);
    sim.launch();

    sim.send(Priority::Batch, 1);
    sim.settle();
    assert_eq!(sim.prepare_calls(1), 1);

    // Caller lets go while item 1 is inside prepare.
    sim.let_go(1);
    sim.open(g1);
    sim.settle();

    let stream = sim.stream_of(1).expect("stream");
    let seen: Vec<u64> = sim
      .seen_by_stream(stream)
      .into_iter()
      .map(|(id, ..)| id)
      .collect();
    assert_eq!(seen, vec![1], "item 1 must be advanced");
    assert_eq!(
      sim.withdrawn_reads(1),
      &[true],
      "advance reads item 1 as withdrawn"
    );
    assert_eq!(sim.outcome(1), Some(Ok(1)));
    end(&mut sim);
  });
}

#[test]
fn a_front_behind_a_starved_owner_is_advanced_by_another() {
  both(|kind| {
    let g1 = Gate(1);
    let g2 = Gate(2);
    let mut plan = Plan::standing(kind, 2)
      .window(4)
      .depth(8)
      .address(1, 10, None, false)
      .address(2, 10, None, true)
      .acts(1, &[Act::Stall(g1)])
      .prepare_acts(2, &[Act::Stall(g2)]);
    plan.stall_timeout = secs(300);
    let mut sim = Sim::<WindowField<Movable>>::pipelined(plan);
    sim.launch();

    // A enters advance(1) on S and waits at g1; B takes prepare(2) and waits at g2.
    sim.send(Priority::Batch, 1);
    sim.settle();
    let s = sim.stream_of(1).expect("stream S");
    let a = sim.seen_by_stream(s)[0].3.index();
    let b = if a == MemberIndex::new(0) {
      MemberIndex::new(1)
    } else {
      MemberIndex::new(0)
    };
    sim.send(Priority::Batch, 2);
    sim.settle();
    assert_eq!(
      sim.prepare_callers(2),
      &[Member::new(b, Generation::new(0))]
    );

    // Let A finish advance(1) and park; hold A while parked, then let B rest item 2 so S's front
    // is prepared and wakes parked A without A running.
    sim.open(g1);
    sim.settle();
    assert_eq!(sim.outcome(1), Some(Ok(1)));

    sim.hold(a);
    sim.open(g2);
    sim.settle();
    assert_eq!(sim.table().readings().prepared, 1);
    assert_eq!(sim.prepare_calls(2), 1);
    assert_eq!(sim.outcome(2), None);

    // Within two sample periods B advances S on the same state with what was prepared.
    sim.advance(secs(2));
    assert_eq!(sim.outcome(2), Some(Ok(2)));
    assert_eq!(sim.prepare_calls(2), 1);
    assert_eq!(sim.advance_made(2), Some(Ok(2)));
    let seen = sim.seen_by_stream(s);
    assert_eq!(seen.len(), 2);
    assert_eq!(seen[0].2, seen[1].2, "same stream state");
    assert_eq!(seen[1].3.index(), b, "B advanced S");

    sim.release(a);
    end(&mut sim);
  });
}

#[test]
fn two_kinds_of_listing_wake_two_members() {
  both(|kind| {
    for freeze_b in [false, true] {
      let g_prep = Gate(1);
      let g_adv = Gate(2);
      let g_prep2 = Gate(3);
      let plan = Plan::standing(kind, 4)
        .window(2)
        .depth(8)
        .address(1, 10, None, true)
        .address(2, 20, None, true)
        .prepare_acts(1, &[Act::Stall(g_prep)])
        .acts(1, &[Act::Stall(g_adv)])
        .prepare_acts(2, &[Act::Stall(g_prep2)]);
      let mut sim = Sim::<WindowField<Movable>>::pipelined(plan);
      sim.launch();

      // Send item 1: A (front of line) takes prepare(1); B, C, D stay waiting in line.
      sim.send(Priority::Batch, 1);
      sim.settle();
      let a = sim.prepare_callers(1)[0].index();
      let others: Vec<MemberIndex> = (0..4_u32)
        .map(MemberIndex::new)
        .filter(|&m| m != a)
        .collect();
      let b = others[0];
      let c = others[1];
      let d = others[2];

      // Hold B, C, D; step A until it rests stream 1's front, then stop running A.
      for m in [b, c, d] {
        sim.hold(m);
      }
      sim.open(g_prep);
      step_until_prepared(&mut sim, a, 1);
      sim.hold(a);

      // Before anybody looks, send stream 2's first item.
      sim.send(Priority::Batch, 2);

      let s1 = sim.stream_of(1).expect("s1");
      if freeze_b {
        sim.freeze(b);
        sim.release(c);
        sim.release(d);
        sim.advance(secs(2));
      } else {
        sim.release(b);
        sim.release(c);
        sim.release(d);
        sim.settle();
      }

      let adv1 = sim.seen_by_stream(s1);
      let prep2 = sim.prepare_callers(2);
      assert_eq!(
        adv1.len(),
        1,
        "stream 1's front must be taken for advance (freeze_b={freeze_b})"
      );
      assert_eq!(
        prep2.len(),
        1,
        "stream 2's first item must be taken for prepare (freeze_b={freeze_b})"
      );
      let m_adv = adv1[0].3.index();
      let m_prep = prep2[0].index();
      assert_ne!(m_adv, a, "A still stands");
      assert_ne!(m_prep, a, "A still stands");
      assert_ne!(m_adv, m_prep, "two distinct members take one each");
      if freeze_b {
        assert_ne!(m_adv, b, "frozen B took nothing");
        assert_ne!(m_prep, b, "frozen B took nothing");
      }

      sim.open(g_adv);
      sim.open(g_prep2);
      sim.release(a);
      sim.settle();
      assert_eq!(sim.outcome(1), Some(Ok(1)));
      assert_eq!(sim.outcome(2), Some(Ok(2)));

      if freeze_b {
        sim.stop(Stopping::Aborting, Some(Duration::ZERO));
        sim.advance(secs(4));
        sim.finished();
      } else {
        end(&mut sim);
      }
    }
  });
}

fn sample_to_fence_pipelined<M: Mobility<Trace>>(
  sim: &mut Sim<WindowField<M>>,
  sample: Moment,
  index: MemberIndex,
) {
  let (timer, due) = sim.next_timer(sample).expect("a timer is armed");
  assert_eq!((timer, due), (Timer::Sample, sample));
  sim.armed.retain(|&(armed, ..)| armed != timer);
  let now = due.max(sim.now());
  sim.set_now(now);
  sim.due = Some(timer);
  while !matches!(
    sim.answer.front(),
    Some(Action::Fence { member, .. }) if member.index() == index
  ) {
    assert!(sim.driver_step(), "the sample fences member {index}");
    sim.audit("the driver");
  }
}

#[test]
fn a_task_rests_what_it_prepared_before_it_yields() {
  let g_b = Gate(1);
  let g_a = Gate(2);
  let mut plan = Plan::standing(MemberKind::Task, 2)
    .window(2)
    .depth(8)
    .address(1, 10, None, true)
    .address(2, 20, None, false)
    .address(3, 20, None, true)
    .prepare_acts(1, &[Act::Panic])
    .acts(2, &[Act::Stall(g_b)])
    .prepare_acts(3, &[Act::Stall(g_a)]);
  plan.backoff = Duration::ZERO;
  plan.stall_timeout = secs(10);
  let mut sim = Sim::<WindowField<Movable>>::pipelined(plan);
  sim.launch();

  // A's gen 0 panics in prepare(1), then rebuilds as gen 1.
  sim.send(Priority::Batch, 1);
  sim.settle();
  sim.advance(secs(1));
  let a = sim.prepare_callers(1)[0].index();
  let b = if a == MemberIndex::new(0) {
    MemberIndex::new(1)
  } else {
    MemberIndex::new(0)
  };
  assert_eq!(sim.gens[sim.current(a)].member.generation().get(), 1);

  // Hold A so B takes stream 20 and waits at gate g_b in advance(2).
  sim.hold(a);
  sim.send(Priority::Batch, 2);
  sim.settle();
  let s2 = sim.stream_of(2).expect("stream 20 opened");
  assert_eq!(sim.seen_by_stream(s2).len(), 1);
  assert_eq!(sim.seen_by_stream(s2)[0].3.index(), b);

  // Release A to take prepare(3) on gen 1 and wait at gate g_a.
  sim.send(Priority::Batch, 3);
  sim.release(a);
  sim.settle();
  assert_eq!(
    sim.prepare_callers(3),
    &[Member::new(a, Generation::new(1))]
  );

  // Open g_a and step A until it yields behind `Recovered` for `Stage::Prepare`.
  sim.open(g_a);
  let mut steps = 0_u32;
  while !sim.facts.iter().any(|fact| {
    matches!(
      fact,
      Fact::Recovered {
        member,
        stage: Stage::Prepare,
      } if *member == Member::new(a, Generation::new(1))
    )
  }) {
    assert!(sim.step_member(a), "A stopped before emitting Recovered");
    steps += 1;
    assert!(steps < 256, "A never emitted Recovered");
  }
  sim.hold(a);

  // At that yield, item 3 must already rest in its window and have told `requeued`.
  assert_eq!(
    sim.table().readings().prepared,
    1,
    "item 3 must rest prepared before yielding behind Recovered"
  );
  let requeued_3 = sim.log_entries().into_iter().any(|entry| {
    matches!(
      entry,
      Logged::Mark(Mark::Requeued, filing) if filing.origin == 3
    )
  });
  assert!(
    requeued_3,
    "item 3 must be told requeued before yielding behind Recovered"
  );

  // Run A no further and open B's gate: B advances item 3 long before A is fenced.
  sim.open(g_b);
  sim.settle();
  assert_eq!(sim.outcome(2), Some(Ok(2)));
  assert_eq!(sim.outcome(3), Some(Ok(3)));
  let seen = sim.seen_by_stream(s2);
  let ids: Vec<u64> = seen.iter().map(|&(id, ..)| id).collect();
  assert_eq!(ids, vec![2, 3]);
  assert_eq!(seen[1].3.index(), b);
  assert_eq!(sim.state(a), MemberState::Serving);

  sim.release(a);
  end(&mut sim);
}

#[test]
fn a_prepare_that_returns_behind_its_fence_rests_nothing() {
  let g1 = Gate(1);
  let mut plan = Plan::standing(MemberKind::Task, 1)
    .window(2)
    .depth(8)
    .address(1, 10, None, true)
    .address(2, 20, None, true)
    .prepare_acts(1, &[Act::Stall(g1)]);
  plan.stall_timeout = secs(5);
  plan.backoff = Duration::ZERO;
  let mut sim = Sim::<WindowField<Movable>>::pipelined(plan);
  sim.launch();

  let m0 = MemberIndex::new(0);
  sim.advance(Duration::from_millis(500));
  sim.send(Priority::Batch, 1);
  sim.settle();
  let g0 = sim.current(m0);
  assert_eq!(
    sim.prepare_callers(1),
    &[Member::new(m0, Generation::new(0))]
  );

  // Fire the 6 s sample and execute `Action::Fence` alone, before reclaim or cancel.
  sim.advance(secs(5));
  sample_to_fence_pipelined(&mut sim, at(6), m0);
  assert!(sim.driver_step(), "fence runs on {m0}");
  sim.audit("the driver");

  // Another stream asks meanwhile; open g1 and let fenced gen 0's poll run on to its own end.
  sim.send(Priority::Batch, 2);
  sim.open(g1);
  while sim.can_move(g0) {
    sim.member_step(g0);
    sim.audit("a member");
  }
  assert!(sim.gens[g0].ended, "fenced task poll ran to its own end");
  assert_eq!(
    sim.table().readings().prepared,
    0,
    "fenced generation must rest nothing"
  );
  let requeued_1 = sim.log_entries().into_iter().any(|entry| {
    matches!(
      entry,
      Logged::Mark(Mark::Requeued, filing) if filing.origin == 1
    )
  });
  assert!(
    !requeued_1,
    "fenced generation must tell no requeued for item 1"
  );
  assert_eq!(
    sim.prepare_calls(2),
    0,
    "fenced generation must take nothing from the other stream"
  );
  assert_eq!(sim.outcome(1), None);
  assert_eq!(sim.outcome(2), None);

  // Let the driver reclaim item 1 as Blamed(Stalled), cancel gen 0, rebuild gen 1, and serve 2.
  sim.advance(secs(6));
  assert!(
    matches!(
      sim.outcome(1),
      Some(Err(Unanswered::Blamed(ref loss))) if loss.kind() == LossKind::Stalled
    ),
    "item 1 must read Blamed(Stalled), got {:?}",
    sim.outcome(1)
  );
  let prep = sim.prep_events();
  assert_eq!(count_prep(&prep, PrepEvent::Made(1)), 1);
  assert_eq!(count_prep(&prep, PrepEvent::LetGo(1)), 1);
  assert_eq!(count_prep(&prep, PrepEvent::Advanced(1)), 0);

  let gen1 = Member::new(m0, Generation::new(1));
  assert_eq!(sim.outcome(2), Some(Ok(2)));
  assert_eq!(sim.prepare_callers(2), &[gen1]);
  let s2 = sim.stream_of(2).expect("stream 20 opened");
  let seen = sim.seen_by_stream(s2);
  assert_eq!(seen.len(), 1);
  assert_eq!(seen[0].0, 2);
  assert_eq!(seen[0].3, gen1);
  assert_eq!(sim.ended_fate(s2).map(|(f, _)| f), Some(Fate::Whole));
  end(&mut sim);
}
