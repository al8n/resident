use core::time::Duration;
use std::sync::Arc;

use fairlane::Moment;
use proptest::{prelude::*, test_runner::RngSeed};
use smol_bytes::Utf8Bytes;

use super::{
  Sim,
  freeze::landings,
  member::{At, Gen},
  plan::{Act, DropAct, FAIL, Gate, PANIC, Plan},
  run::{Script, Timed},
};
use crate::{
  Displacement, Event, Fate, Generation, Loss, LossKind, LossReport, Member, MemberIndex,
  MemberState, OutcomeKind, Priority, RetirementCause, ShutdownReport, Stall, Stopping, Unanswered,
  cell::Taken,
  fixtures::LABEL,
  member::Mark,
  supervisor::{Action, MemberKind, Timer},
};

const SECOND: Duration = Duration::from_secs(1);

/// Nanoseconds in a second.
const NANOS: u64 = 1_000_000_000;

const fn secs(seconds: u64) -> Duration {
  Duration::from_secs(seconds)
}

const fn millis(millis: u64) -> Duration {
  Duration::from_millis(millis)
}

/// The moment `seconds` after the launch.
const fn at(seconds: u64) -> Moment {
  Moment::from_nanos(seconds * NANOS)
}

/// Runs `law` for a team of threads, and again for a team of tasks.
fn both(law: impl Fn(MemberKind)) {
  law(MemberKind::Thread);
  law(MemberKind::Task);
}

/// The end of a law whose team is not stopped otherwise: the input ends, one more sample period
/// passes, and the run's last readings hold.
fn end(sim: &mut Sim) {
  sim.end_input();
  let next = Duration::from_nanos(sim.now().as_nanos()) + SECOND;
  sim.advance(next);
  sim.finished();
}

/// A loss of `member`'s, of the tests' team.
fn loss(member: Member, kind: LossKind, in_hand: usize, reason: &str) -> Loss {
  Loss::new(
    Utf8Bytes::from(LABEL),
    member,
    kind,
    in_hand,
    Utf8Bytes::from(reason),
  )
}

/// Every loss told, with the moment it was told at.
fn losses(sim: &Sim) -> Vec<(Moment, LossReport)> {
  sim
    .events()
    .iter()
    .filter_map(|(at, event)| match event {
      Event::Lost(report) => Some((*at, report.clone())),
      _ => None,
    })
    .collect()
}

/// Whether no item of `ids` reads `Blamed`.
fn nobody_blamed(sim: &Sim, ids: &[u64]) -> bool {
  ids
    .iter()
    .all(|&id| !matches!(sim.outcome(id), Some(Err(Unanswered::Blamed(_)))))
}

/// The one member of `members`.
fn only(members: Vec<MemberIndex>) -> MemberIndex {
  assert_eq!(members.len(), 1, "one member: {members:?}");
  members[0]
}

/// The member of a team of `width` whose claims hold an item.
fn holder(sim: &Sim, width: u32) -> MemberIndex {
  (0..width)
    .map(MemberIndex::new)
    .find(|&index| sim.claims(index).in_hand() > 0)
    .expect("a member holds an item")
}

/// The stop's report, with the moment it was told at, where one was told.
fn stopped(sim: &Sim) -> Option<(Moment, ShutdownReport)> {
  sim.events().iter().find_map(|(at, event)| match event {
    Event::Stopped(report) => Some((*at, report.clone())),
    _ => None,
  })
}

/// Every stall told as out of service, in order.
fn out_of_service(sim: &Sim) -> Vec<Stall> {
  sim
    .events()
    .iter()
    .filter_map(|(_, event)| match event {
      Event::OutOfService(stall) => Some(stall.clone()),
      _ => None,
    })
    .collect()
}

/// The marks the node below was told of the item `id`, in order.
fn marks_of(sim: &Sim, id: u64) -> Vec<Mark> {
  sim
    .below()
    .marks()
    .into_iter()
    .filter(|(_, filing)| filing.origin == id)
    .map(|(mark, _)| mark)
    .collect()
}

#[test]
fn a_panic_blames_its_one_item_and_its_member_is_rebuilt() {
  both(|kind| {
    let (x, y) = (1, 2);
    let mut sim = Sim::new(Plan::standing(kind, 2).acts(x, &[Act::Panic]));
    sim.launch();
    sim.send(Priority::Batch, x);
    sim.settle();
    let Some(Err(Unanswered::Blamed(lost))) = sim.outcome(x) else {
      panic!(
        "{kind:?}: the item that panicked is blamed: {:?}",
        sim.outcome(x)
      );
    };
    let worker = lost.member();
    assert_eq!(lost, loss(worker, LossKind::Panicked, 1, PANIC));
    let told = losses(&sim);
    assert_eq!(told.len(), 1, "{kind:?}");
    assert_eq!(told[0].1.loss(), &lost);
    assert_eq!(told[0].1.consecutive_losses(), 1);

    sim.advance(SECOND);
    let next = Member::new(worker.index(), Generation::new(1));
    assert!(
      sim
        .events()
        .iter()
        .any(|(_, event)| matches!(event, Event::Built(built) if built.member() == next)),
      "{kind:?}: the member is built again"
    );
    sim.send(Priority::Batch, y);
    sim.settle();
    assert_eq!(sim.outcome(y), Some(Ok(y)));
    end(&mut sim);
  });
}

#[test]
fn a_declared_loss_a_kept_fault_and_a_forgotten_item_read_so() {
  both(|kind| {
    let (x, y, z) = (1, 2, 3);
    let plan = Plan::standing(kind, 2)
      .batch(1)
      .acts(x, &[Act::Lose])
      .acts(y, &[Act::Fail])
      .acts(z, &[Act::Forget]);
    let mut sim = Sim::new(plan);
    sim.launch();
    for id in [x, y, z] {
      sim.send(Priority::Batch, id);
    }
    sim.settle();
    sim.advance(SECOND);
    assert!(
      matches!(
        sim.outcome(x),
        Some(Err(Unanswered::Displaced(Displacement::Lost(lost))))
          if matches!(lost.kind(), LossKind::Declared)
      ),
      "{kind:?}: a declared loss displaces its item: {:?}",
      sim.outcome(x)
    );
    assert_eq!(
      sim.outcome(y),
      Some(Err(Unanswered::Faulted(Arc::new(FAIL))))
    );
    assert_eq!(sim.outcome(z), Some(Err(Unanswered::Forgotten)));
    assert!(nobody_blamed(&sim, &[x, y, z]), "{kind:?}");
    end(&mut sim);
  });
}

#[test]
fn a_withdrawn_item_is_never_handed_to_its_body() {
  both(|kind| {
    let x = 1;
    let mut sim = Sim::new(Plan::standing(kind, 2).acts(x, &[Act::Panic]));
    sim.launch();
    sim.send(Priority::Batch, x);
    sim.let_go(x);
    sim.settle();
    assert_eq!(sim.outcome(x), Some(Err(Unanswered::Withdrawn)));
    assert!(losses(&sim).is_empty(), "{kind:?}");
    assert_eq!(
      marks_of(&sim, x),
      [Mark::Settled(Fate::GivenUp(OutcomeKind::Withdrawn))]
    );
    end(&mut sim);
  });
}

#[test]
fn p3_a_state_that_fails_on_every_call_retires_at_its_seventh_suspect() {
  both(|kind| {
    let ids = 1..=8;
    let plan = ids
      .clone()
      .fold(Plan::standing(kind, 1).batch(4), |plan, id| {
        plan.acts(id, &[Act::Panic])
      });
    let mut sim = Sim::new(plan);
    sim.launch();
    for id in ids {
      sim.send(Priority::Batch, id);
    }
    sim.settle();
    sim.advance(secs(13));

    let told = losses(&sim);
    let counts: Vec<u32> = told
      .iter()
      .map(|(_, report)| report.consecutive_losses())
      .collect();
    assert_eq!(counts, [1, 0, 1, 2, 3, 4, 3, 4, 5], "{kind:?}");
    let moments: Vec<u64> = told.iter().map(|(at, _)| at.as_nanos() / NANOS).collect();
    assert_eq!(moments, [0, 0, 0, 0, 1, 3, 7, 9, 13], "{kind:?}");
    // A suspect blamed alone, the first of its lost batch, explains that batch's loss.
    assert_eq!(
      sim.explained(),
      [false, true, false, false, false, false, true, false, false],
      "{kind:?}"
    );

    // After the ninth loss the member retires at its restart limit, and then the team dies.
    let events = sim.events();
    let ninth = events
      .iter()
      .rposition(|(_, event)| matches!(event, Event::Lost(_)))
      .expect("losses are told");
    let after: Vec<&Event> = events[ninth + 1..].iter().map(|(_, event)| event).collect();
    let retired = after.iter().position(|event| {
      matches!(event, Event::Retired(retirement) if matches!(retirement.cause(), RetirementCause::RestartLimit))
    });
    let died = after
      .iter()
      .position(|event| matches!(event, Event::Died(_)));
    assert!(
      matches!((retired, died), (Some(retired), Some(died)) if retired < died),
      "{kind:?}: the member retires, and then the team dies: {after:?}"
    );
    for id in 1..=7 {
      let Some(Err(Unanswered::Blamed(lost))) = sim.outcome(id) else {
        panic!("{kind:?}: item {id} is blamed: {:?}", sim.outcome(id));
      };
      assert_eq!(lost.in_hand(), 1, "{kind:?}");
      assert!(
        told.iter().any(|(_, report)| report.loss() == &lost),
        "{kind:?}: item {id} is blamed by its own loss"
      );
    }
    assert!(
      matches!(sim.outcome(8), Some(Err(Unanswered::Stranded(_)))),
      "{kind:?}: {:?}",
      sim.outcome(8)
    );

    sim.end_input();
    sim.advance(secs(14));
    sim.finished();
  });
}

#[test]
fn p32_a_woken_waiter_that_never_runs_is_passed_over() {
  both(|kind| {
    let x = 1;
    let mut sim = Sim::new(Plan::standing(kind, 3));
    sim.launch();
    sim.advance(millis(500));
    sim.send(Priority::Batch, x);
    let b = only(sim.woken());
    sim.freeze(b);
    sim.settle();

    sim.advance(secs(1));
    assert_eq!(sim.outcome(x), None, "{kind:?}");
    sim.advance(secs(2));
    assert_eq!(sim.outcome(x), Some(Ok(x)), "{kind:?}");

    sim.advance(secs(61));
    let frozen = Member::new(b, Generation::new(0));
    match kind {
      MemberKind::Task => {
        let told = losses(&sim);
        assert_eq!(told.len(), 1, "{kind:?}");
        let (moment, report) = &told[0];
        assert_eq!(report.loss(), &loss(frozen, LossKind::Starved, 0, ""));
        assert_eq!(report.consecutive_losses(), 1);
        assert_eq!(*moment, at(61));
      }
      MemberKind::Thread => {
        let stalls = out_of_service(&sim);
        assert_eq!(stalls.len(), 1, "{kind:?}");
        assert_eq!(stalls[0].member(), frozen);
        assert_eq!(stalls[0].silence(), secs(60));
        assert_eq!(stalls[0].in_hand(), 0);
        assert!(losses(&sim).is_empty(), "{kind:?}");
      }
    }
    assert!(nobody_blamed(&sim, &[x]), "{kind:?}");
    end(&mut sim);
  });
}

#[test]
fn p32_c_a_wake_passes_through_every_frozen_waiter() {
  both(|kind| {
    let x = 1;
    let mut sim = Sim::new(Plan::standing(kind, 3));
    sim.launch();
    sim.advance(millis(500));
    sim.send(Priority::Batch, x);
    let b = only(sim.woken());
    sim.freeze(b);
    let others: Vec<MemberIndex> = (0..3)
      .map(MemberIndex::new)
      .filter(|&index| index != b)
      .collect();
    for &index in &others {
      sim.hold(index);
    }

    // The pass at 2 s woke one of the two that are held.
    sim.advance(secs(2));
    let c = only(
      sim
        .woken()
        .into_iter()
        .filter(|index| others.contains(index))
        .collect(),
    );
    sim.freeze(c);
    let third = *others
      .iter()
      .find(|&&index| index != c)
      .expect("a third member");
    sim.release(third);
    sim.settle();

    sim.advance(secs(3));
    assert_eq!(sim.outcome(x), None, "{kind:?}");
    sim.advance(secs(4));
    assert_eq!(sim.outcome(x), Some(Ok(x)), "{kind:?}");

    // The stop waits for the two frozen waiters, each of which is fenced in its turn: the first
    // at 61 s, the second at 63 s.
    sim.end_input();
    sim.advance(secs(64));
    sim.finished();
  });
}

#[test]
fn p24_a_member_frozen_in_a_door_leaves_nothing_behind() {
  let (x, y) = (1, 2);
  let plan = Plan::standing(MemberKind::Task, 3)
    .batch(1)
    .room(0)
    .acts(x, &[Act::Emit])
    .acts(y, &[Act::Emit]);
  let mut sim = Sim::new(plan);
  sim.launch();
  sim.send(Priority::Batch, x);
  sim.settle();
  sim.send(Priority::Batch, y);
  sim.settle();
  // Two members stand in their doors.
  assert_eq!(sim.below().permits(), 2);

  sim.advance(millis(500));
  sim.below().widen(1);
  let f = only(sim.woken());
  sim.freeze(f);
  sim.settle();
  assert_eq!(sim.claims(f).in_hand(), 1);

  sim.advance(secs(1));
  assert_eq!(sim.outcome(y), None);
  assert_eq!(sim.below().idle_grants().len(), 1);
  sim.advance(secs(2));
  assert_eq!(sim.outcome(y), Some(Ok(y)));
  assert!(sim.below().idle_grants().is_empty());

  sim.advance(secs(61));
  let frozen = Member::new(f, Generation::new(0));
  let starved = loss(frozen, LossKind::Starved, 1, "");
  assert_eq!(
    sim.outcome(x),
    Some(Err(Unanswered::Displaced(Displacement::Lost(starved))))
  );
  // The driver's clone, the flusher's, and two cells'.
  assert_eq!(sim.below().clones(), 4);

  sim.end_input();
  sim.advance(secs(62));
  assert_eq!(
    stopped(&sim).map(|(_, report)| report),
    Some(ShutdownReport::new(1, 0))
  );
  assert_eq!(sim.below().clones(), 0);
  assert!(sim.below().ended());
  sim.finished();
}

#[test]
fn p32_c_a_unit_granted_to_a_door_left_unpolled_is_back() {
  let (x, y) = (1, 2);
  let gate = Gate(1);
  let plan = Plan::standing(MemberKind::Task, 3)
    .batch(1)
    .room(0)
    .acts(x, &[Act::PollEmit, Act::Await(gate)])
    .acts(y, &[Act::Emit]);
  let mut sim = Sim::new(plan);
  sim.launch();
  sim.send(Priority::Batch, x);
  sim.settle();
  sim.send(Priority::Batch, y);
  sim.settle();
  assert_eq!(sim.below().permits(), 2);

  // The member with `x` is woken by the grant, polls its own future alone, and parks.
  sim.advance(millis(500));
  sim.below().widen(1);
  sim.settle();
  assert_eq!(sim.below().idle_grants().len(), 1);

  sim.advance(secs(1));
  assert_eq!(sim.outcome(y), None);
  sim.advance(secs(2));
  assert_eq!(sim.outcome(y), Some(Ok(y)));

  sim.advance(secs(61));
  let Some(Err(Unanswered::Displaced(Displacement::Lost(lost)))) = sim.outcome(x) else {
    panic!(
      "the item in a door left unpolled is displaced: {:?}",
      sim.outcome(x)
    );
  };
  assert_eq!(lost, loss(lost.member(), LossKind::Stalled, 1, ""));
  assert!(nobody_blamed(&sim, &[x, y]));
  end(&mut sim);
}

/// Fires the sample due at `sample`, the next armed timer, as `advance` does; then moves the driver
/// alone, with the audit after each step, until the next action of its answer passes on member
/// `index`'s waits.
fn sample_to_the_pass(sim: &mut Sim, sample: Moment, index: MemberIndex) {
  let (timer, due) = sim.next_timer(sample).expect("a timer is armed");
  assert_eq!((timer, due), (Timer::Sample, sample));
  sim.armed.retain(|&(armed, ..)| armed != timer);
  let now = due.max(sim.now());
  sim.set_now(now);
  sim.due = Some(timer);
  while !matches!(
    sim.answer.front(),
    Some(Action::PassOn { member, .. }) if member.index() == index
  ) {
    assert!(
      sim.driver_step(),
      "the sample passes member {index}'s waits on"
    );
    sim.audit("the driver");
  }
}

/// Moves member `index` alone: one step, and then more until `until` holds of its generation, with
/// the audit after each step.
fn step_until(sim: &mut Sim, index: MemberIndex, until: impl Fn(&Gen) -> bool) {
  let g = sim.current(index);
  loop {
    assert!(sim.can_move(g), "member {index} can move");
    sim.member_step(g);
    sim.audit("a member");
    if until(&sim.gens[g]) {
      return;
    }
  }
}

#[test]
fn s9d_a_pass_wakes_a_member_that_parked_again() {
  both(|kind| {
    let (x, y) = (1, 2);
    let mut sim = Sim::new(Plan::standing(kind, 1));
    sim.launch();
    sim.advance(millis(500));
    sim.send(Priority::Batch, x);
    let b = only(sim.woken());
    sim.hold(b);
    sim.advance(secs(1));

    // The sample of 2 s proves `B` woken and not run for a whole period.
    sample_to_the_pass(&mut sim, at(2), b);

    // Between the proof and the pass, `B` runs: it takes `x`, answers it, flushes, finds nothing
    // more, and parks a new wait.
    sim.release(b);
    step_until(&mut sim, b, Gen::waits_for_work);
    assert_eq!(sim.outcome(x), Some(Ok(x)), "{kind:?}");
    let g = sim.current(b);
    assert!(sim.gens[g].receiver.is_parked(), "{kind:?}");

    // The pass lets that new wait go, and wakes `B`.
    assert!(sim.driver_step(), "{kind:?}");
    sim.audit("the driver");
    assert!(!sim.gens[g].receiver.is_parked(), "{kind:?}");
    assert_eq!(sim.woken(), [b], "{kind:?}");

    sim.send(Priority::Batch, y);
    sim.settle();
    assert_eq!(sim.outcome(y), Some(Ok(y)), "{kind:?}");
    end(&mut sim);
  });
}

#[test]
fn s9d_a_pass_wakes_a_member_that_parked_its_door_again() {
  both(|kind| {
    let (x, y, z) = (1, 2, 3);
    let plan = Plan::standing(kind, 1)
      .batch(1)
      .room(1)
      .acts(x, &[Act::Emit])
      .acts(y, &[Act::Emit])
      .acts(z, &[Act::Emit]);
    let mut sim = Sim::new(plan);
    sim.launch();
    for id in [x, y, z] {
      sim.send(Priority::Batch, id);
    }
    sim.settle();
    // `B` stands in `y`'s door: `x`'s output holds the one unit below.
    let b = MemberIndex::new(0);
    assert_eq!(sim.outcome(x), Some(Ok(x)), "{kind:?}");
    assert!(sim.downstream(b).is_parked(), "{kind:?}");

    sim.advance(millis(500));
    sim.below().drain(1);
    assert_eq!(sim.woken(), [b], "{kind:?}");
    sim.hold(b);
    sim.advance(secs(1));

    // The sample of 2 s proves `B` woken and not run for a whole period.
    sample_to_the_pass(&mut sim, at(2), b);

    // Between the proof and the pass, `B` runs: it sends `y`'s output, answers `y`, takes `z`, and
    // parks in `z`'s door.
    sim.release(b);
    step_until(&mut sim, b, Gen::is_parked);
    assert_eq!(sim.outcome(y), Some(Ok(y)), "{kind:?}");
    assert_eq!(sim.claims(b).in_hand(), 1, "{kind:?}");
    assert!(sim.downstream(b).is_parked(), "{kind:?}");

    // The pass lets go of the clone that `z`'s door parked its wait in, and wakes `B`.
    assert!(sim.driver_step(), "{kind:?}");
    sim.audit("the driver");
    assert!(!sim.downstream(b).is_parked(), "{kind:?}");
    assert_eq!(sim.woken(), [b], "{kind:?}");

    sim.settle();
    sim.below().drain(1);
    sim.settle();
    assert_eq!(sim.outcome(z), Some(Ok(z)), "{kind:?}");
    end(&mut sim);
  });
}

#[test]
fn p22_a_member_that_hangs_in_a_graceful_stop_is_settled() {
  let x = 1;
  let gate = Gate(1);
  let mut sim = Sim::new(Plan::standing(MemberKind::Thread, 2).acts(x, &[Act::Stall(gate)]));
  sim.launch();
  sim.send(Priority::Batch, x);
  sim.settle();
  let m = holder(&sim, 2);
  let other = MemberIndex::new(1 - m.get());

  sim.advance(millis(500));
  sim.end_input();
  sim.advance(secs(1));
  assert_eq!(sim.state(other), MemberState::Exited);
  assert_eq!(sim.outcome(x), None);
  assert!(stopped(&sim).is_none());

  sim.advance(secs(61));
  let hung = Member::new(m, Generation::new(0));
  assert_eq!(
    sim.outcome(x),
    Some(Err(Unanswered::Blamed(loss(
      hung,
      LossKind::Stalled,
      1,
      ""
    ))))
  );
  let events = sim.events();
  let out = events
    .iter()
    .position(|(_, event)| matches!(event, Event::OutOfService(stall) if stall.member() == hung));
  let stop = events
    .iter()
    .position(|(_, event)| matches!(event, Event::Stopped(_)));
  assert!(
    matches!((out, stop), (Some(out), Some(stop)) if out < stop),
    "the member is out of service, and then the team stops"
  );
  assert_eq!(
    stopped(&sim).map(|(_, report)| report),
    Some(ShutdownReport::new(0, 0))
  );
  assert_eq!(sim.below().clones(), 0);
  assert!(sim.below().ended());
  sim.finished();
}

#[test]
fn e41_a_hang_before_the_call_finds_every_claim_lent() {
  let ids = [1, 2, 3, 4];
  let plan = Plan::standing(MemberKind::Thread, 2)
    .batch(4)
    .let_go_before_send(1);
  let mut sim = Sim::new(plan);
  sim.launch();
  for id in ids {
    sim.send(Priority::Batch, id);
  }
  let m = sim.woken()[0];
  sim.run_to(m, At::Before);
  assert_eq!(sim.claims(m).in_hand(), 4);
  sim.freeze(m);
  sim.settle();

  sim.advance(secs(61));
  let hung = Member::new(m, Generation::new(0));
  let lost = loss(hung, LossKind::Stalled, 4, "");
  for id in ids {
    // The first too: nothing refused it.
    assert_eq!(
      sim.outcome(id),
      Some(Err(Unanswered::Displaced(Displacement::Lost(lost.clone())))),
      "item {id}"
    );
  }
  assert!(nobody_blamed(&sim, &ids));
  end(&mut sim);
}

#[test]
fn e29_a_grace_between_a_take_and_its_lend_reads_stopped() {
  let (a, b) = (1, 2);
  let mut sim = Sim::new(Plan::standing(MemberKind::Thread, 1).batch(2));
  sim.launch();
  sim.send(Priority::Batch, a);
  sim.send(Priority::Batch, b);
  let m = MemberIndex::new(0);
  sim.run_to(m, At::Lend);
  sim.hold(m);

  sim.stop(Stopping::Aborting, Some(secs(1)));
  sim.advance(secs(1));
  sim.advance(secs(2));
  let left = Member::new(m, Generation::new(0));
  assert!(
    sim
      .events()
      .iter()
      .any(|(_, event)| matches!(event, Event::Detached(member) if *member == left)),
    "the member is left behind"
  );
  assert_eq!(
    stopped(&sim).map(|(_, report)| report),
    Some(ShutdownReport::new(0, 1))
  );
  assert_eq!((sim.outcome(a), sim.outcome(b)), (None, None));

  sim.release(m);
  sim.settle();
  let aborted = Some(Err(Unanswered::Stopped(Stopping::Aborting)));
  assert_eq!(sim.outcome(a), aborted);
  assert_eq!(sim.outcome(b), aborted);
  assert_eq!(sim.facts_waiting(), 0, "the member sends no fact");
  sim.finished();
}

#[test]
fn a_culprit_is_found_alone_among_its_batch() {
  both(|kind| {
    let (a, b, c) = (1, 2, 3);
    let plan = Plan::standing(kind, 2).batch(3).acts(b, &[Act::Panic]);
    let mut sim = Sim::new(plan);
    sim.launch();
    for id in [a, b, c] {
      sim.send(Priority::Batch, id);
    }
    sim.settle();
    sim.advance(SECOND);
    assert_eq!(sim.outcome(a), Some(Ok(a)), "{kind:?}");
    assert_eq!(sim.outcome(c), Some(Ok(c)), "{kind:?}");
    assert!(
      matches!(sim.outcome(b), Some(Err(Unanswered::Blamed(_)))),
      "{kind:?}: {:?}",
      sim.outcome(b)
    );
    let counts: Vec<u32> = losses(&sim)
      .iter()
      .map(|(_, report)| report.consecutive_losses())
      .collect();
    assert_eq!(counts, [1, 0], "{kind:?}");
    assert_eq!(sim.explained(), [false, true], "{kind:?}");
    let asked_again = |fate| {
      [
        Mark::Begun,
        Mark::Requeued,
        Mark::Begun,
        Mark::Settled(fate),
      ]
    };
    assert_eq!(
      marks_of(&sim, b),
      asked_again(Fate::GivenUp(OutcomeKind::Blamed)),
      "{kind:?}"
    );
    assert_eq!(marks_of(&sim, c), asked_again(Fate::Whole), "{kind:?}");
    end(&mut sim);
  });
}

#[test]
fn an_aborting_stop_settles_what_is_queued_and_what_is_in_hand() {
  let (a, b, c, d) = (1, 2, 3, 4);
  let (first, second) = (Gate(1), Gate(2));
  let plan = Plan::standing(MemberKind::Thread, 2)
    .batch(1)
    .acts(a, &[Act::Stall(first)])
    .acts(b, &[Act::Stall(second)]);
  let mut sim = Sim::new(plan);
  sim.launch();
  sim.send(Priority::Batch, a);
  sim.send(Priority::Batch, b);
  sim.settle();
  // Nobody is free.
  sim.send(Priority::Batch, c);
  sim.send(Priority::Batch, d);
  sim.settle();

  sim.stop(Stopping::Aborting, Some(secs(2)));
  sim.advance(secs(1));
  let aborted = Some(Err(Unanswered::Stopped(Stopping::Aborting)));
  assert_eq!(sim.outcome(c), aborted);
  assert_eq!(sim.outcome(d), aborted);

  sim.open(first);
  sim.settle();
  assert_eq!(sim.outcome(a), Some(Ok(a)));
  let left = sim.worker(a).expect("a member answered `a`");
  assert_eq!(sim.state(left.index()), MemberState::Exited);

  sim.advance(secs(3));
  assert_eq!(sim.outcome(b), aborted);
  let detached = sim
    .events()
    .iter()
    .filter(|(_, event)| matches!(event, Event::Detached(_)))
    .count();
  assert_eq!(detached, 1);
  // No hook ran: the member that answered `a` left at its stop signal.
  assert_eq!(
    stopped(&sim).map(|(_, report)| report),
    Some(ShutdownReport::new(0, 1))
  );
  assert_eq!(sim.below().clones(), 0);
  sim.finished();
}

#[test]
fn a_graceful_stop_serves_what_is_queued() {
  both(|kind| {
    let (a, b, c) = (1, 2, 3);
    let gate = Gate(1);
    let plan = Plan::standing(kind, 1)
      .batch(1)
      .acts(a, &[Act::Stall(gate)])
      .acts(b, &[Act::Emit]);
    let mut sim = Sim::new(plan);
    sim.launch();
    for id in [a, b, c] {
      sim.send(Priority::Batch, id);
    }
    sim.settle();
    sim.end_input();

    sim.advance(secs(1));
    sim.open(gate);
    sim.settle();
    for id in [a, b, c] {
      assert_eq!(sim.outcome(id), Some(Ok(id)), "{kind:?}");
    }
    assert!(
      sim.below().sent().iter().any(|&(_, (item, _))| item == b),
      "{kind:?}: the output of `b` reached the node below"
    );
    assert_eq!(
      stopped(&sim),
      Some((at(1), ShutdownReport::new(1, 0))),
      "{kind:?}"
    );
    assert!(sim.below().ended(), "{kind:?}");
    sim.finished();
  });
}

#[test]
fn d107_a_stop_report_counts_every_hook_that_returned() {
  let (x, y) = (1, 2);
  let (gate, never) = (Gate(1), Gate(2));
  let plan = Plan::standing(MemberKind::Thread, 2)
    .batch(1)
    .acts(x, &[Act::Stall(gate)]);
  let mut sim = Sim::new(plan);
  sim.launch();
  sim.send(Priority::Batch, x);
  sim.send(Priority::Batch, y);
  sim.settle();
  let n = sim.worker(y).expect("a member worked `y`");
  sim.open(gate);
  sim.settle();
  assert_eq!(sim.outcome(x), Some(Ok(x)));
  assert_eq!(sim.outcome(y), Some(Ok(y)));
  let m = sim.worker(x).expect("a member worked `x`");
  assert_ne!(m.index(), n.index());

  sim.set_drop(n, DropAct::Stall(never));
  sim.end_input();
  // At 1 s the stop is read: `M`'s hook returns, and it leaves; `N`'s hook returns, and its
  // state's drop does not.
  sim.advance(secs(1));
  assert_eq!(sim.state(m.index()), MemberState::Exited);
  assert!(stopped(&sim).is_none());

  sim.advance(secs(62));
  let stalls = out_of_service(&sim);
  assert_eq!(stalls.len(), 1);
  assert_eq!(stalls[0].member(), n);
  assert_eq!(stalls[0].in_hand(), 0);
  assert_eq!(
    stopped(&sim).map(|(_, report)| report),
    Some(ShutdownReport::new(2, 0))
  );
  sim.finished();
}

#[test]
fn p32_a_claim_out_in_its_own_settle_is_the_one_thing_left_out() {
  let (x, y) = (1, 2);
  let gate = Gate(1);
  let mut sim = Sim::new(Plan::standing(MemberKind::Thread, 2).acts(x, &[Act::Stall(gate)]));
  sim.launch();
  sim.send(Priority::Batch, x);
  sim.settle();
  let m = holder(&sim, 2);
  // The law holds `x`'s claim, as `M` would inside that claim's own `settle`, until the run's last
  // readings are made.
  let taken = sim
    .claims(m)
    .take(0)
    .expect("`x`'s claim rests in its member's claims");
  sim.leave_out(x);
  sim.freeze(m);

  sim.send(Priority::Batch, y);
  sim.settle();
  assert_eq!(sim.outcome(y), Some(Ok(y)));

  sim.advance(secs(61));
  let hung = Member::new(m, Generation::new(0));
  assert!(
    out_of_service(&sim)
      .iter()
      .any(|stall| stall.member() == hung && stall.in_hand() == 0),
    "the member is fenced, with nothing in hand"
  );

  sim.end_input();
  sim.advance(secs(62));
  assert!(stopped(&sim).is_some());
  assert!(sim.below().ended());
  sim.finished();
  drop(taken);
}

#[test]
fn p32_a_clone_out_in_its_own_poll_is_the_one_end_left_out() {
  let x = 1;
  let gate = Gate(1);
  let mut sim = Sim::new(Plan::standing(MemberKind::Thread, 2).acts(x, &[Act::Stall(gate)]));
  sim.launch();
  sim.send(Priority::Batch, x);
  sim.settle();
  let m = holder(&sim, 2);
  // The law holds `M`'s clone, as `M` would inside the node below's own door, until the run's
  // last readings are made.
  let Taken::Held((clone, _)) = sim.downstream(m).take(None) else {
    panic!("the member's clone rests in its cell");
  };
  sim.leave_out_a_clone();
  sim.freeze(m);

  sim.advance(secs(61));
  let hung = Member::new(m, Generation::new(0));
  assert_eq!(
    sim.outcome(x),
    Some(Err(Unanswered::Blamed(loss(
      hung,
      LossKind::Stalled,
      1,
      ""
    ))))
  );

  sim.end_input();
  sim.advance(secs(62));
  assert!(stopped(&sim).is_some());
  // The one end that is out is inside its own party's code.
  assert_eq!(sim.below().clones(), 1);
  assert!(!sim.below().ended());
  sim.finished();
  drop(clone);
}

/// The reference run's stall timeout, in seconds.
const STALL: u64 = 5;

/// The last tick a reference run may reach: well past every bound its readings ask for.
const LAST_TICK: u64 = 60;

/// The reference run's team: three members of `kind`; a batch cap of two, and each lane's
/// capacity four; a stall timeout of 5 s; the node below has one unit of room. Items 1, 2 and 8
/// emit; item 3 emits and then panics; item 4 has no act; item 5's caller lets go before it is
/// sent; item 6 is forgotten; item 7 panics.
fn reference(kind: MemberKind) -> Plan {
  let mut plan = Plan::standing(kind, 3)
    .batch(2)
    .capacity(4)
    .room(1)
    .acts(1, &[Act::Emit])
    .acts(2, &[Act::Emit])
    .acts(3, &[Act::Emit, Act::Panic])
    .let_go_before_send(5)
    .acts(6, &[Act::Forget])
    .acts(7, &[Act::Panic])
    .acts(8, &[Act::Emit]);
  plan.stall_timeout = secs(STALL);
  plan
}

/// The reference run's sends at tick `tick`, all on the batch lane.
const fn reference_sends(tick: u64) -> &'static [u64] {
  match tick {
    1 => &[1, 2],
    2 => &[3, 4],
    3 => &[5, 6],
    5 => &[7],
    7 => &[8],
    _ => &[],
  }
}

/// Who a reference run freezes.
#[derive(Debug, Clone, Copy)]
enum Freeze {
  Nobody,
  /// The generation of member `index` that makes its place's `count`-th step after the launch's
  /// `Staff`, once it has made it.
  After(MemberIndex, u64),
  /// Every member but `free`, at tick `tick`, after its sends and before its settle.
  AllBut(MemberIndex, u64),
}

/// The tick after which the input ends: tick 8; or, where a member was frozen before tick 8, the
/// first tick at or after the latest freeze's moment, the stall timeout, and two sample periods
/// for each frozen member, where that is later.
fn end_tick(sim: &Sim) -> u64 {
  let frozen = sim.frozen_moments();
  let count = u64::try_from(frozen.len()).expect("a count of members");
  match frozen.into_iter().max() {
    Some(latest) if latest < at(8) => {
      let due = latest.as_nanos() + (STALL + 2 * count) * NANOS;
      due.div_ceil(NANOS).max(8)
    }
    _ => 8,
  }
}

/// One reference run of `kind` that freezes as `freeze` says. Each tick is, in this order: the
/// time is advanced to it; the node below takes one output; that tick's sends; and the team
/// settles. The ticks go on until the team has finished, or until the stall timeout and two
/// sample periods for each frozen member have passed since the sample that read the input's end.
/// The run reads the audit after every step, the freeze law's clauses at every rest, and its last
/// readings at its end.
fn reference_run(kind: MemberKind, freeze: Freeze) -> Sim {
  let mut sim = Sim::new(reference(kind));
  sim.watch_clauses(format!("{kind:?}, {freeze:?}"));
  match freeze {
    Freeze::Nobody => sim.trace_places(),
    Freeze::After(index, count) => sim.freeze_after(index, count),
    Freeze::AllBut(..) => {}
  }
  sim.launch();
  let mut ended = false;
  for tick in 1..=LAST_TICK {
    sim.advance(secs(tick));
    sim.below().drain(1);
    for &id in reference_sends(tick) {
      sim.send(Priority::Batch, id);
    }
    if let Freeze::AllBut(free, frozen_at) = freeze
      && tick == frozen_at
    {
      for index in (0..3).map(MemberIndex::new).filter(|&index| index != free) {
        sim.freeze(index);
      }
    }
    sim.settle();
    if !ended && tick >= end_tick(&sim) {
      sim.end_input();
      ended = true;
    }
    if sim.is_done() {
      break;
    }
    let frozen = u64::try_from(sim.frozen_moments().len()).expect("a count of members");
    if let Some(end) = sim.stop_read_at()
      && sim.now() >= at(end.as_nanos() / NANOS + STALL + 2 * frozen)
    {
      break;
    }
  }
  sim.finish_clause();
  sim.finished();
  sim
}

/// What the reference run reads, unfrozen.
fn reference_reads(sim: &Sim, kind: MemberKind) {
  for id in [1, 2, 4, 8] {
    assert_eq!(sim.outcome(id), Some(Ok(id)), "{kind:?}: item {id}");
  }
  let Some(Err(Unanswered::Displaced(Displacement::Lost(third)))) = sim.outcome(3) else {
    panic!("{kind:?}: item 3 is displaced: {:?}", sim.outcome(3));
  };
  assert!(
    matches!(third.kind(), LossKind::Panicked) && third.in_hand() == 2,
    "{kind:?}: {third:?}"
  );
  assert_eq!(sim.outcome(5), Some(Err(Unanswered::Withdrawn)), "{kind:?}");
  assert_eq!(sim.outcome(6), Some(Err(Unanswered::Forgotten)), "{kind:?}");
  let Some(Err(Unanswered::Blamed(seventh))) = sim.outcome(7) else {
    panic!("{kind:?}: item 7 is blamed: {:?}", sim.outcome(7));
  };
  assert!(
    matches!(seventh.kind(), LossKind::Panicked) && seventh.in_hand() == 1,
    "{kind:?}: {seventh:?}"
  );
  let sent: Vec<u64> = sim.below().sent().iter().map(|&(_, (id, _))| id).collect();
  assert_eq!(sent, [1, 2, 3, 8], "{kind:?}");
  let told = losses(sim);
  assert_eq!(told.len(), 2, "{kind:?}");
  assert_eq!(told[0].1.consecutive_losses(), 1, "{kind:?}");
  let (moment, report) = stopped(sim).expect("the team stops");
  assert_eq!(moment, at(9), "{kind:?}");
  assert_eq!(report.detached(), 0, "{kind:?}");
}

#[test]
fn p32_one_member_frozen_at_each_instant_of_a_run() {
  both(|kind| {
    let unfrozen = reference_run(kind, Freeze::Nobody);
    reference_reads(&unfrozen, kind);
    // Each place to stop on that a member's steps reach, once. Under Miri, a slice of the same
    // enumeration: the first member, at the middle of its places.
    let members = if cfg!(miri) { 1 } else { 3 };
    for index in (0..members).map(MemberIndex::new) {
      let counts = landings(unfrozen.places(index));
      let counts = if cfg!(miri) {
        counts.get(counts.len() / 2).copied().into_iter().collect()
      } else {
        counts
      };
      for count in counts {
        reference_run(kind, Freeze::After(index, count));
      }
    }
  });
}

#[test]
fn p32_c_every_member_but_one_frozen() {
  both(|kind| {
    // Under Miri, a slice of the same enumeration: the first member left free, at tick 5.
    let (members, ticks) = if cfg!(miri) { (1, 5..=5) } else { (3, 1..=8) };
    for free in (0..members).map(MemberIndex::new) {
      for tick in ticks.clone() {
        reference_run(kind, Freeze::AllBut(free, tick));
      }
    }
  });
}

/// The reference run's ticks as a seeded run's own acts: each tick's drain and its sends, and the
/// input's end after tick 8.
fn reference_script() -> Script {
  let mut acts = Vec::new();
  for tick in 1..=LAST_TICK {
    acts.push((at(tick), Timed::Drain));
    for &id in reference_sends(tick) {
      acts.push((at(tick), Timed::Send(Priority::Batch, id)));
    }
    if tick == 8 {
      acts.push((at(tick), Timed::EndInput));
    }
  }
  Script {
    acts,
    steps: 20_000,
    freeze: None,
  }
}

#[test]
fn p11_the_same_seed_gives_the_same_run() {
  // Under Miri, a slice: one kind, and one seed.
  let kinds: &[MemberKind] = if cfg!(miri) {
    &[MemberKind::Thread]
  } else {
    &[MemberKind::Thread, MemberKind::Task]
  };
  let seeds: &[u64] = if cfg!(miri) {
    &[7]
  } else {
    &[7, 1_234_567, u64::MAX]
  };
  let outcomes = |sim: &Sim| (1..=8).map(|id| sim.outcome(id)).collect::<Vec<_>>();
  for &kind in kinds {
    for &seed in seeds {
      let label = format!("{kind:?}, seed {seed}");
      let first = Sim::run(reference(kind), reference_script(), seed, &label);
      let second = Sim::run(reference(kind), reference_script(), seed, &label);
      assert_eq!(first.events(), second.events(), "{label}");
      assert_eq!(outcomes(&first), outcomes(&second), "{label}");
      assert_eq!(first.below().sent(), second.below().sent(), "{label}");
    }
  }
}

/// The acts a drawn item's script holds, by the number drawn for it; `Stall` is last.
const DRAWN_ACTS: [&[Act]; 8] = [
  &[],
  &[Act::Emit],
  &[Act::Emit, Act::Panic],
  &[Act::Panic],
  &[Act::Forget],
  &[Act::Fail],
  &[Act::Lose],
  &[Act::Stall(Gate(u32::MAX))],
];

/// One item of a drawn plan.
#[derive(Debug, Clone)]
struct DrawnItem {
  period: u64,
  lane: Priority,
  acts: usize,
  let_go: bool,
  fingerprint: u8,
}

/// How a drawn plan's input ends.
#[derive(Debug, Clone, Copy)]
enum DrawnEnd {
  Input,
  Abort { period: u64, grace: u64 },
}

/// A drawn plan: its team, its items, its end, and its seed.
#[derive(Debug, Clone)]
struct Drawn {
  kind: MemberKind,
  width: usize,
  batch: usize,
  room: usize,
  items: Vec<DrawnItem>,
  end: DrawnEnd,
  seed: u64,
}

/// An item: the period it is sent at, from 1 to 6; its lane; its acts, with `Stall` among them
/// where `stall` holds; whether its caller lets go before it is sent; and its fingerprint, which is
/// none, 1 or 2.
fn drawn_item(stall: bool) -> impl Strategy<Value = DrawnItem> {
  let acts = if stall {
    DRAWN_ACTS.len()
  } else {
    DRAWN_ACTS.len() - 1
  };
  (1..=6_u64, any::<bool>(), 0..acts, any::<bool>(), 0..3_u8).prop_map(
    |(period, batch, acts, let_go, fingerprint)| DrawnItem {
      period,
      lane: if batch {
        Priority::Batch
      } else {
        Priority::Interactive
      },
      acts,
      let_go,
      fingerprint,
    },
  )
}

/// A plan: the kind of member; a width of 1 to 3; a batch cap of 1 to 3; the node below's room,
/// 1 or 2; up to ten items; its end, the input's at period 8, or, where `abort` holds, an aborting
/// stop at a period from 2 to 8 with a grace of 0 to 2 s; and a seed.
fn drawn(stall: bool, abort: bool) -> impl Strategy<Value = Drawn> {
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
    1..=2_usize,
    proptest::collection::vec(drawn_item(stall), 0..=10),
    end,
    any::<u64>(),
  )
    .prop_map(|(task, width, batch, room, items, end, seed)| Drawn {
      kind: if task {
        MemberKind::Task
      } else {
        MemberKind::Thread
      },
      width,
      batch,
      room,
      items,
      end,
      seed,
    })
}

/// A seeded run of `drawn`'s plan: each lane's capacity 4; a stall timeout of 5 s, a sample period
/// of 1 s, a restart limit of 3 and a backoff of 1 s; one output taken below at each period. It
/// freezes as `freeze` says, and answers the run.
fn drawn_run(drawn: &Drawn, freeze: Option<(MemberIndex, u64)>) -> Sim {
  let mut plan = Plan::standing(drawn.kind, drawn.width)
    .batch(drawn.batch)
    .capacity(4)
    .room(drawn.room);
  plan.stall_timeout = secs(STALL);
  plan.restart_limit = 3;
  let mut acts: Vec<(Moment, Timed)> = (1..=LAST_TICK)
    .map(|period| (at(period), Timed::Drain))
    .collect();
  for (id, item) in (1..).zip(&drawn.items) {
    plan = plan.acts(id, DRAWN_ACTS[item.acts]);
    if item.fingerprint > 0 {
      plan = plan.fingerprint(id, item.fingerprint);
    }
    if item.let_go {
      plan = plan.let_go_before_send(id);
    }
    acts.push((at(item.period), Timed::Send(item.lane, id)));
  }
  match drawn.end {
    DrawnEnd::Input => {
      // A run that freezes a member ends its input by the freeze.
      if freeze.is_none() {
        acts.push((at(8), Timed::EndInput));
      }
    }
    DrawnEnd::Abort { period, grace } => acts.push((at(period), Timed::Abort(secs(grace)))),
  }
  // Of one moment: the drain, then the sends, then the end.
  acts.sort_by_key(|&(moment, _)| moment);
  let label = format!("{drawn:?}, frozen {freeze:?}");
  let script = Script {
    acts,
    steps: 20_000,
    freeze,
  };
  Sim::run(plan, script, drawn.seed, &label)
}

/// The properties' configuration: 64 cases, each a whole team's run. Under Miri, two cases from
/// one fixed seed, with no failure written down.
fn properties() -> ProptestConfig {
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
  #![proptest_config(properties())]

  #[test]
  fn every_schedule_ends_on_its_oracles(drawn in drawn(true, true)) {
    drawn_run(&drawn, None);
  }

  #[test]
  fn p32_holds_over_random_schedules(
    drawn in drawn(false, false),
    member in 0..3_u32,
    count in 1..400_u64,
  ) {
    let width = u32::try_from(drawn.width).expect("a width of three at most");
    drawn_run(&drawn, Some((MemberIndex::new(member % width), count)));
  }
}

/// A drawn run whose member is frozen between the read of its blamed item's fingerprint and the
/// settle that blames it. Two threads; two items of one fingerprint, sent at period 1 in the
/// interactive lane: the first emits and panics, and the second has no act. Member 0 takes the
/// first, and is frozen at the seventeenth step of its place, before that settle. The fence then
/// settles the item, so nothing is quarantined, and the second item is answered.
#[test]
fn p32_a_member_frozen_before_its_blame_quarantines_nothing() {
  let item = |acts| DrawnItem {
    period: 1,
    lane: Priority::Interactive,
    acts,
    let_go: false,
    fingerprint: 1,
  };
  let drawn = Drawn {
    kind: MemberKind::Thread,
    width: 2,
    batch: 1,
    room: 1,
    items: vec![item(2), item(0)],
    end: DrawnEnd::Input,
    seed: 10_228_123_781_138_779_441,
  };
  let sim = drawn_run(&drawn, Some((MemberIndex::new(0), 17)));
  assert!(sim.quarantine.is_empty());
  assert!(matches!(
    sim.outcome(1),
    Some(Err(Unanswered::Displaced(Displacement::Lost(_))))
  ));
  assert_eq!(sim.outcome(2), Some(Ok(2)));
}
