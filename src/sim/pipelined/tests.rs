use core::time::Duration;

use fairlane::Moment;
use proptest::{prelude::*, test_runner::RngSeed};

use super::super::{
  Sim,
  field::{Trace, WindowField},
  freeze::landings,
  plan::{Act, Gate, Plan},
  run::{Script, Timed},
};
use crate::{
  MemberIndex, Priority,
  keyed::{Mobility, Movable, Pinned},
  supervisor::MemberKind,
};

const SECOND: Duration = Duration::from_secs(1);
const STALL: u64 = 4;
const LAST_TICK: u64 = 24;

const fn at(period: u64) -> Moment {
  Moment::from_nanos(period * 1_000_000_000)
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
) {
  let (plan, script) = build_drawn_pipelined(drawn, kind, freeze);
  let label = format!("{kind:?}, {drawn:?}, frozen {freeze:?}");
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

#[test]
fn pipelined_same_seed_gives_the_same_run() {
  let seeds: &[u64] = if cfg!(miri) {
    &[7]
  } else {
    &[7, 1_234_567, u64::MAX]
  };
  for &seed in seeds {
    let label = format!("Pipelined Movable seed {seed}");
    let (p1, s1) = pipelined_reference(MemberKind::Thread);
    let (p2, s2) = pipelined_reference(MemberKind::Thread);
    let first = Sim::<WindowField<Movable>>::run_pipelined(p1, s1, seed, &label);
    let second = Sim::<WindowField<Movable>>::run_pipelined(p2, s2, seed, &label);
    assert_eq!(first.events(), second.events(), "{label}");
    assert_eq!(first.below().sent(), second.below().sent(), "{label}");
    assert_eq!(first.prep_events(), second.prep_events(), "{label}");
    for id in [1, 2, 3, 5, 6, 7, 8] {
      assert_eq!(first.outcome(id), second.outcome(id), "{label} item {id}");
    }

    let label = format!("Pipelined Pinned seed {seed}");
    let (p1, s1) = pipelined_reference(MemberKind::Thread);
    let (p2, s2) = pipelined_reference(MemberKind::Thread);
    let first = Sim::<WindowField<Pinned>>::run_pipelined(p1, s1, seed, &label);
    let second = Sim::<WindowField<Pinned>>::run_pipelined(p2, s2, seed, &label);
    assert_eq!(first.events(), second.events(), "{label}");
    assert_eq!(first.below().sent(), second.below().sent(), "{label}");
    assert_eq!(first.prep_events(), second.prep_events(), "{label}");
  }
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
    run_drawn_pipelined(&drawn, MemberKind::Thread, None);
  }

  #[test]
  fn pipelined_freeze_holds_over_random_schedules(
    drawn in drawn_pipelined(false, false),
    member in 0..3_u32,
    count in 1..400_u64,
  ) {
    let width = u32::try_from(drawn.width).expect("width fits in u32");
    run_drawn_pipelined(&drawn, MemberKind::Thread, Some((MemberIndex::new(member % width), count)));
  }
}
