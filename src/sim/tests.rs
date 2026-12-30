use core::time::Duration;
use std::{
  panic::{AssertUnwindSafe, catch_unwind},
  sync::Arc,
};

use fairlane::{Lane, Moment};
use packvec::Utf8Bytes;
use proptest::{
  prelude::*,
  test_runner::{RngSeed, TestRunner},
};

use super::{
  Out, Sim,
  freeze::landings,
  member::{At, Gen},
  plan::{Act, BuildAct, DropAct, FAIL, Gate, HookAct, PANIC, Plan},
  run::{Script, Timed},
};
use crate::{
  Activity, CallbackKind, DeathCause, Displacement, EmitError, Event, Fate, Fingerprint,
  Generation, Limit, Loss, LossKind, LossReport, Member, MemberIndex, MemberState, OutcomeKind,
  Priority, RequestError, RetirementCause, ShutdownReport, Stall, Stopping, Unanswered,
  cell::Taken,
  fixtures::{Entry, LABEL},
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
    Utf8Bytes::copy_from_str(reason),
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

/// The hooks that a stop's report counts, and the threads that it says were left behind.
const fn counted(report: &ShutdownReport) -> (usize, usize) {
  (report.finished(), report.detached())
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
    stopped(&sim).map(|(_, report)| counted(&report)),
    Some((1, 0))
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
    assert!(sim.gens[g].receiver().is_parked(), "{kind:?}");

    // The pass lets that new wait go, and wakes `B`.
    assert!(sim.driver_step(), "{kind:?}");
    sim.audit("the driver");
    assert!(!sim.gens[g].receiver().is_parked(), "{kind:?}");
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
    stopped(&sim).map(|(_, report)| counted(&report)),
    Some((0, 0))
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
    stopped(&sim).map(|(_, report)| counted(&report)),
    Some((0, 1))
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
    stopped(&sim).map(|(_, report)| counted(&report)),
    Some((0, 1))
  );
  assert_eq!(sim.below().clones(), 0);
  sim.finished();
}

#[test]
fn a_deadlines_grace_lets_a_turn_return() {
  // When the team stopped, and how many threads it left behind.
  let ended = |sim: &Sim| stopped(sim).map(|(when, report)| (when, report.detached()));
  both(|kind| {
    // The gate opens inside the grace, or not at all.
    for opens in [true, false] {
      let (x, y) = (1, 2);
      let gate = Gate(1);
      let plan = Plan::standing(kind, 1)
        .batch(1)
        .acts(x, &[Act::Stall(gate)]);
      let mut sim = Sim::new(plan);
      sim.launch();
      sim.send(Priority::Batch, x);
      sim.settle();
      sim.send(Priority::Batch, y);
      sim.settle();

      // Read at 1 s: its deadline is at 3 s, and its grace is over at 5 s.
      sim.stop_by(secs(2), secs(2));
      sim.advance(secs(2));
      assert_eq!((sim.outcome(x), sim.outcome(y)), (None, None), "{kind:?}");
      sim.advance(secs(3));
      // What is queued is let go at the deadline, and the call that runs is not.
      let aborted = Some(Err(Unanswered::Stopped(Stopping::Aborting)));
      assert_eq!(sim.outcome(y), aborted, "{kind:?}");
      assert_eq!(sim.outcome(x), None, "{kind:?}");
      assert_eq!(ended(&sim), None, "{kind:?}");

      sim.advance(secs(4));
      if opens {
        sim.open(gate);
        sim.settle();
        assert_eq!(sim.outcome(x), Some(Ok(x)), "{kind:?}");
        assert_eq!(ended(&sim), Some((at(4), 0)), "{kind:?}");
      } else {
        sim.advance(secs(5));
        assert_eq!(sim.outcome(x), aborted, "{kind:?}");
        let left = usize::from(kind == MemberKind::Thread);
        assert_eq!(ended(&sim), Some((at(5), left)), "{kind:?}");
      }
      sim.finished();
    }
  });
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
      stopped(&sim).map(|(at, report)| (at, counted(&report))),
      Some((at(1), (1, 0))),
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
    stopped(&sim).map(|(_, report)| counted(&report)),
    Some((2, 0))
  );
  sim.finished();
}

#[test]
fn an_item_that_a_stall_blames_is_quarantined() {
  both(|kind| {
    let (x, same) = (1, 2);
    let content = Fingerprint::new([9; 32]);
    let plan = Plan::standing(kind, 2)
      .acts(x, &[Act::Stall(Gate(1))])
      .fingerprint(x, 9)
      .fingerprint(same, 9);
    let mut sim = Sim::new(plan);
    sim.launch();
    sim.send(Priority::Batch, x);
    sim.advance(secs(59));
    assert!(sim.outcome(x).is_none() && sim.quarantine.is_empty());
    let known = Arc::new(std::sync::Mutex::new(None));
    sim.stubs[&x].in_settle({
      let (quarantine, known) = (Arc::clone(&sim.quarantine), Arc::clone(&known));
      move || *known.lock().unwrap() = quarantine.blamed(&content)
    });
    sim.advance(secs(62));
    let Some(Err(Unanswered::Blamed(blamed))) = sim.outcome(x) else {
      panic!("{kind:?}: {:?}", sim.outcome(x));
    };
    assert_eq!(*known.lock().unwrap(), Some(blamed), "{kind:?}");

    // The same content is never worked again.
    sim.send(Priority::Batch, same);
    sim.settle();
    let refused = sim.outcome(same);
    assert!(
      matches!(refused, Some(Err(Unanswered::Quarantined(_)))),
      "{kind:?}: {refused:?}"
    );
    sim.end_input();
    sim.open(Gate(1));
    sim.advance(secs(70));
    sim.finished();
  });
}

#[test]
fn a_hooks_working_time_is_its_own() {
  // How often the time that a member worked without an end was told.
  let told = |sim: &Sim| {
    let events = sim.events();
    events
      .iter()
      .filter(|(_, event)| matches!(event, Event::Slow(stall) if stall.is_busy()))
      .count()
  };
  // A turn works for `turn` seconds, and then its member's hook for four or six: a notice comes at
  // five.
  for (turn, hook, notices) in [(3, 4, 0), (6, 4, 1), (3, 6, 1), (6, 6, 2)] {
    both(|kind| {
      let (x, turns, hooks) = (1, Gate(1), Gate(2));
      let mut plan = Plan::standing(kind, 1).acts(x, &[Act::Stall(turns)]);
      plan.stall_notice = Some(secs(5));
      let mut sim = Sim::new(plan);
      sim.launch();
      sim.send(Priority::Batch, x);
      sim.advance(secs(turn));
      sim.open(turns);
      sim.settle();
      assert_eq!(sim.outcome(x), Some(Ok(x)));
      let member = sim.worker(x).expect("the member worked its item");
      sim.set_hook(member.index(), HookAct::Stall(hooks));
      sim.end_input();
      // The end of the input is read one second later, and the hook begins.
      sim.advance(secs(turn + 1 + hook));
      sim.open(hooks);
      sim.settle();
      assert_eq!(told(&sim), notices, "{kind:?}: {turn} s, then {hook} s");
      sim.advance(secs(turn + 3 + hook));
      assert_eq!(ended(&sim).map(|(_, counted)| counted), Some((1, 0)));
      sim.finished();
    });
  }
}

/// A team of one member of `kind`, over a node below with no room: it worked the item 1, and its
/// hook does `act`. Its input has not ended.
fn hooked(kind: MemberKind, act: HookAct) -> (Sim, Member) {
  let x = 1;
  let mut sim = Sim::new(Plan::standing(kind, 1).room(0));
  sim.launch();
  sim.send(Priority::Batch, x);
  sim.settle();
  assert_eq!(sim.outcome(x), Some(Ok(x)));
  let member = sim.worker(x).expect("the member worked its item");
  sim.set_hook(member.index(), act);
  (sim, member)
}

/// When the team stopped, how many hooks its report counts, and how many threads were left behind.
fn ended(sim: &Sim) -> Option<(Moment, (usize, usize))> {
  stopped(sim).map(|(when, report)| (when, counted(&report)))
}

#[test]
fn a_hook_that_hangs_is_fenced_and_blames_nobody() {
  both(|kind| {
    let (mut sim, member) = hooked(kind, HookAct::Stall(Gate(1)));
    sim.end_input();
    sim.advance(secs(60));
    assert_eq!(ended(&sim), None, "{kind:?}");
    sim.advance(secs(62));
    // A thread's fence is told as its stall, and a task's as its loss.
    let fenced: Vec<_> = match kind {
      MemberKind::Thread => out_of_service(&sim)
        .iter()
        .map(|stall| {
          assert!(!stall.is_in_poll(), "a hook is the body's own call");
          (stall.member(), stall.in_hand())
        })
        .collect(),
      MemberKind::Task => losses(&sim)
        .iter()
        .map(|(_, report)| (report.loss().member(), report.loss().in_hand()))
        .collect(),
    };
    assert_eq!(fenced, [(member, 0)], "{kind:?}");
    assert!(nobody_blamed(&sim, &[1]));
    assert_eq!(
      ended(&sim).map(|(_, counted)| counted),
      Some((0, 0)),
      "{kind:?}"
    );
    sim.finished();
  });
}

#[test]
fn a_tail_waits_on_the_node_belows_time() {
  both(|kind| {
    let output = (1, 30);
    let (mut sim, member) = hooked(kind, HookAct::Emits(output));
    sim.end_input();
    // Two stall timeouts pass, and the node below has no room.
    sim.advance(secs(121));
    assert!(out_of_service(&sim).is_empty(), "{kind:?}");
    assert_eq!(ended(&sim), None, "{kind:?}");
    sim.below().widen(1);
    sim.settle();
    let sent: Vec<_> = sim.below().sent().into_iter().map(|sent| sent.1).collect();
    assert_eq!(sent, [output], "{kind:?}");
    assert!(
      matches!(sim.tail_replies(), [(by, Ok(()))] if *by == member),
      "{kind:?}: {:?}",
      sim.tail_replies()
    );
    assert_eq!(
      ended(&sim).map(|(_, counted)| counted),
      Some((1, 0)),
      "{kind:?}"
    );
    sim.finished();
  });
}

#[test]
fn an_abort_hands_a_waiting_tail_back() {
  both(|kind| {
    let output = (1, 30);
    let (mut sim, _) = hooked(kind, HookAct::Emits(output));
    sim.end_input();
    sim.advance(secs(2));
    assert_eq!(sim.below().permits(), 1, "its hook waits for room");
    sim.stop(Stopping::Aborting, Some(secs(10)));
    sim.advance(secs(3));
    assert!(
      matches!(sim.tail_replies(), [(_, Err(EmitError::Stopping(back)))] if *back == output),
      "{kind:?}: {:?}",
      sim.tail_replies()
    );
    assert_eq!(ended(&sim), Some((at(3), (1, 0))), "{kind:?}");
    sim.finished();
  });
}

#[test]
fn a_deadline_leaves_a_hook_no_time() {
  both(|kind| {
    let output = (1, 30);
    let (mut sim, _) = hooked(kind, HookAct::Emits(output));
    // Read at 1 s: its deadline is at 3 s.
    sim.stop(Stopping::Graceful, Some(secs(2)));
    sim.advance(secs(2));
    assert_eq!(sim.below().permits(), 1, "its hook waits for room");
    assert_eq!(ended(&sim), None, "{kind:?}");
    sim.advance(secs(3));
    let left = usize::from(kind == MemberKind::Thread);
    assert_eq!(ended(&sim), Some((at(3), (0, left))), "{kind:?}");
    match kind {
      // Cancelled where it waited: its output went with it.
      MemberKind::Task => assert!(sim.tail_replies().is_empty()),
      // Left behind: it runs on, and its cell is closed.
      MemberKind::Thread => assert!(
        matches!(sim.tail_replies(), [(_, Err(EmitError::GivenUp(back)))] if *back == output),
        "{:?}",
        sim.tail_replies()
      ),
    }
    sim.finished();
  });
}

#[test]
fn a_deadlines_grace_lets_a_hook_return() {
  both(|kind| {
    let output = (1, 30);
    let (mut sim, _) = hooked(kind, HookAct::Emits(output));
    // Read at 1 s: its deadline is at 3 s, and its grace is over at 5 s.
    sim.stop_by(secs(2), secs(2));
    sim.advance(secs(2));
    assert_eq!(sim.below().permits(), 1, "its hook waits for room");
    sim.advance(secs(3));
    // Woken at the deadline, the hook has its output again, and returns.
    assert!(
      matches!(sim.tail_replies(), [(_, Err(EmitError::Stopping(back)))] if *back == output),
      "{kind:?}: {:?}",
      sim.tail_replies()
    );
    assert_eq!(ended(&sim), Some((at(3), (1, 0))), "{kind:?}");
    sim.finished();
  });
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
  reference_run_of(reference(kind), kind, freeze)
}

fn reference_run_of(plan: Plan, kind: MemberKind, freeze: Freeze) -> Sim {
  let mut sim = Sim::new(plan);
  sim.watch_pooled_clauses(format!("{kind:?}, {freeze:?}"));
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
  window: Option<usize>,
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
    proptest::option::of(1..=4_usize),
  )
    .prop_map(
      |(task, width, batch, room, items, end, seed, window)| Drawn {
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
        window,
      },
    )
}

/// Builds `plan` and `script` for `drawn`, freezing as `freeze` says.
fn build_drawn(drawn: &Drawn, freeze: Option<(MemberIndex, u64)>) -> (Plan, Script) {
  let mut plan = Plan::standing(drawn.kind, drawn.width)
    .batch(drawn.batch)
    .capacity(4)
    .room(drawn.room);
  if let Some(window) = drawn.window {
    plan = plan.ordered(window);
  }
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
  let script = Script {
    acts,
    steps: 20_000,
    freeze,
  };
  (plan, script)
}

/// A seeded run of `drawn`'s plan: each lane's capacity 4; a stall timeout of 5 s, a sample period
/// of 1 s, a restart limit of 3 and a backoff of 1 s; one output taken below at each period. It
/// freezes as `freeze` says, and answers the run.
fn drawn_run(drawn: &Drawn, freeze: Option<(MemberIndex, u64)>) -> Sim {
  let (plan, script) = build_drawn(drawn, freeze);
  let label = format!("{drawn:?}, frozen {freeze:?}");
  Sim::run(plan, script, drawn.seed, &label)
}

/// Draws a freeze landing from an unfrozen traced run of `drawn`.
fn drawn_freeze_point(drawn: &Drawn, member: u32, pick: usize) -> (MemberIndex, u64) {
  let width = u32::try_from(drawn.width).expect("a width of three at most");
  let (plan, script) = build_drawn(drawn, None);
  let label = format!("{drawn:?}, traced");
  let traced = Sim::run_traced(plan, script, drawn.seed, &label);
  for offset in 0..width {
    let target = MemberIndex::new((member + offset) % width);
    let counts = landings(traced.places(target));
    if !counts.is_empty() {
      return (target, counts[pick % counts.len()]);
    }
  }
  (MemberIndex::new(member % width), 1)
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
}

#[test]
fn p32_holds_over_random_schedules() {
  let mut runner = TestRunner::new(properties());
  let froze = core::cell::Cell::new(0_usize);
  let total = core::cell::Cell::new(0_usize);
  let strategy = (drawn(false, false), 0..3_u32, any::<usize>());
  runner
    .run(&strategy, |(drawn, member, pick)| {
      total.set(total.get() + 1);
      let target = drawn_freeze_point(&drawn, member, pick);
      let sim = drawn_run(&drawn, Some(target));
      if !sim.frozen_moments().is_empty() {
        froze.set(froze.get() + 1);
      }
      Ok(())
    })
    .expect("random freeze schedule holds");
  let (froze, total) = (froze.get(), total.get());
  assert!(
    froze > 0,
    "at least one random-freeze run must freeze (0 of {total} froze)"
  );
  assert!(
    froze * 2 >= total,
    "most random-freeze runs must freeze ({froze} of {total} froze)"
  );
}

/// A member frozen between the read of its blamed item's fingerprint and the settle that blames
/// it. Two threads; two items of one fingerprint in the interactive lane: the first emits and
/// panics, and the second has no act. One member takes the first and is frozen right after the
/// quarantine read, before the settle that blames it. The fence then settles the item, so nothing
/// is quarantined, and the second item is answered.
#[test]
fn p32_a_member_frozen_before_its_blame_quarantines_nothing() {
  let mut plan = Plan::standing(MemberKind::Thread, 2)
    .batch(1)
    .room(1)
    .acts(1, &[Act::Emit, Act::Panic])
    .fingerprint(1, 1)
    .fingerprint(2, 1);
  plan.stall_timeout = secs(STALL);
  plan.restart_limit = 3;
  let mut sim = Sim::new(plan);
  sim.launch();
  sim.send(Priority::Interactive, 1);
  let m = only(sim.woken());
  // Run `m` to the actions after its panicking call, then take one step so the fingerprint read
  // runs while the settle that blames item 1 still stands next.
  sim.run_to(m, At::After);
  let g = sim.current(m);
  sim.member_step(g);
  sim.audit("a member");
  assert!(sim.outcome(1).is_none());
  sim.freeze(m);
  assert!(sim.gens[g].frozen);
  sim.below().drain(1);
  sim.send(Priority::Interactive, 2);
  sim.settle();
  sim.advance(secs(STALL + 2));
  end(&mut sim);
  assert!(sim.quarantine.is_empty());
  assert!(matches!(
    sim.outcome(1),
    Some(Err(Unanswered::Displaced(Displacement::Lost(_))))
  ));
  assert_eq!(sim.outcome(2), Some(Ok(2)));
}

/// Fires the sample due at `sample` and advances the driver until `Action::Fence` for `index` is
/// at the front of `sim.answer` (not yet executed).
fn sample_to_fence(sim: &mut Sim, sample: Moment, index: MemberIndex) {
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

/// All `CallbackPanicked` call kinds heard by the observer, in order.
fn panicked_calls(sim: &Sim) -> Vec<CallbackKind> {
  sim
    .events()
    .iter()
    .filter_map(|(_, event)| match event {
      Event::CallbackPanicked(panic) => Some(panic.call()),
      _ => None,
    })
    .collect()
}

/// Comparable summary of one `emit` reply for test assertions.
#[derive(Debug, PartialEq, Eq)]
enum EmitReply {
  Ok,
  Answered(Out),
  Closed(Out),
  Stopping(Out),
  GivenUp(Out),
}

/// Recorded `emit` replies for item `id`, in comparable form.
fn emit_replies(sim: &Sim, id: u64) -> Vec<EmitReply> {
  sim
    .emit_replies(id)
    .iter()
    .map(|reply| match *reply {
      Ok(()) => EmitReply::Ok,
      Err(EmitError::Answered(out)) => EmitReply::Answered(out),
      Err(EmitError::Closed(out)) => EmitReply::Closed(out),
      Err(EmitError::Stopping(out)) => EmitReply::Stopping(out),
      Err(EmitError::GivenUp(out)) => EmitReply::GivenUp(out),
    })
    .collect()
}

/// Position of the first `Entry::Sent` and first `Entry::Mark(Mark::Settled(_), _)` for item `id`
/// in `sim.log`.
fn sent_and_settled_positions(sim: &Sim, id: u64) -> (Option<usize>, Option<(usize, Fate)>) {
  let entries = sim.log.entries();
  let sent = entries
    .iter()
    .position(|entry| matches!(entry, Entry::Sent(filing) if filing.origin == id));
  let settled = entries
    .iter()
    .enumerate()
    .find_map(|(at, entry)| match *entry {
      Entry::Mark(Mark::Settled(fate), filing) if filing.origin == id => Some((at, fate)),
      _ => None,
    });
  (sent, settled)
}

#[test]
fn every_settled_item_is_told_settled_once() {
  // Script 1: member settles while its downstream cell is vacated or closed -> owed to late marks
  // and told once by the flusher.
  {
    let (w, x, y) = (1, 2, 3);
    let plan = Plan::standing(MemberKind::Thread, 1)
      .batch(2)
      .acts(w, &[Act::PanicNextSend, Act::Emit])
      .acts(x, &[Act::Emit]);
    let mut sim = Sim::new(plan);
    sim.launch();
    sim.send(Priority::Batch, w);
    sim.send(Priority::Batch, x);
    sim.settle();
    // `w` vacated the cell and `x` parked in `look`; make the sample's refill clone panic so both
    // cells close with claims open, forcing `x`'s door to owe its settled mark on a closed cell.
    sim.below().panic_next_clone();
    sim.advance(secs(1));
    // Generation 1 rebuilds after backoff and serves `y`.
    sim.advance(secs(2));
    sim.send(Priority::Batch, y);
    sim.settle();
    assert_eq!(sim.outcome(y), Some(Ok(y)));
    assert_eq!(
      marks_of(&sim, x)
        .into_iter()
        .filter(|m| matches!(m, Mark::Settled(_)))
        .collect::<Vec<_>>(),
      [Mark::Settled(Fate::GivenUp(OutcomeKind::Displaced))]
    );
    end(&mut sim);
  }

  // Script 2: late lend (take before reclaim, lend after reclaim) -> flusher settles and tells
  // each mark once.
  {
    let (a, b) = (1, 2);
    let mut plan = Plan::standing(MemberKind::Thread, 2).batch(2);
    plan.stall_timeout = secs(5);
    let mut sim = Sim::new(plan);
    sim.launch();
    sim.send(Priority::Batch, a);
    let m = only(sim.woken());
    let other = MemberIndex::new(1 - m.get());
    sim.hold(other);
    sim.send(Priority::Batch, b);
    sim.run_to(m, At::Lend);
    assert_eq!(sim.gens[sim.current(m)].taken(), 2);
    sim.hold(m);
    sim.release(other);
    sim.advance(secs(7));
    sim.release(m);
    sim.settle();
    for id in [a, b] {
      assert_eq!(
        marks_of(&sim, id),
        [Mark::Settled(Fate::GivenUp(OutcomeKind::Displaced))]
      );
    }
    end(&mut sim);
  }

  // Script 3: reclaim settles claims in hand and tells marks on the driver's own clone.
  {
    let (x, y) = (1, 2);
    let mut plan = Plan::standing(MemberKind::Thread, 2)
      .batch(1)
      .acts(x, &[Act::Stall(Gate(1))]);
    plan.stall_timeout = secs(5);
    let mut sim = Sim::new(plan);
    sim.launch();
    sim.send(Priority::Batch, x);
    sim.settle();
    sim.advance(secs(6));
    assert_eq!(
      marks_of(&sim, x),
      [
        Mark::Begun,
        Mark::Settled(Fate::GivenUp(OutcomeKind::Blamed))
      ]
    );
    sim.send(Priority::Batch, y);
    sim.settle();
    assert_eq!(marks_of(&sim, y), [Mark::Begun, Mark::Settled(Fate::Whole)]);
    end(&mut sim);
  }

  // Script 4: aborting stop untold road (late mark sits in `late` when `Finish` closes it; swept
  // sibling ticket still gets its one `settled` mark).
  {
    let (x, y) = (1, 2);
    let plan = Plan::standing(MemberKind::Thread, 1)
      .batch(1)
      .acts(x, &[Act::PanicNextSend, Act::Emit]);
    let mut sim = Sim::new(plan);
    sim.launch();
    sim.send(Priority::Batch, x);
    let m = MemberIndex::new(0);
    // Step member 0 alone until `x` is settled and its mark is pushed to `late`, before the
    // flusher runs.
    let g = sim.current(m);
    while sim.outcome(x).is_none() {
      assert!(sim.can_move(g));
      sim.member_step(g);
      sim.audit("a member");
    }
    // Queue `y`, hold member 0, and abort with no grace so the driver sweeps `y` and finishes
    // before the flusher drains `x`'s late mark.
    sim.send(Priority::Batch, y);
    sim.hold(m);
    sim.stop(Stopping::Aborting, None);
    let (timer, due) = sim.next_timer(at(1)).expect("sample timer armed");
    assert_eq!(timer, Timer::Sample);
    sim.armed.retain(|&(armed, ..)| armed != timer);
    sim.set_now(due);
    sim.due = Some(timer);
    while sim.driver_step() {
      sim.audit("the driver");
    }
    assert!(sim.is_done());
    assert!(sim.untold_marks.contains(&x));
    assert!(
      !marks_of(&sim, x)
        .iter()
        .any(|m| matches!(m, Mark::Settled(_)))
    );
    assert_eq!(
      marks_of(&sim, y),
      [Mark::Settled(Fate::GivenUp(OutcomeKind::Stopped))]
    );
    sim.release(m);
    sim.finished();
  }

  // Script 5: late-return-after-last-flush untold road (member held between take and lend across
  // `Finish`, while an earlier answered item gets its one `settled` mark).
  {
    let (done, a, b) = (1, 2, 3);
    let mut sim = Sim::new(Plan::standing(MemberKind::Thread, 1).batch(2));
    sim.launch();
    sim.send(Priority::Batch, done);
    sim.settle();
    assert_eq!(
      marks_of(&sim, done),
      [Mark::Begun, Mark::Settled(Fate::Whole)]
    );
    sim.send(Priority::Batch, a);
    sim.send(Priority::Batch, b);
    let m = MemberIndex::new(0);
    sim.run_to(m, At::Lend);
    sim.hold(m);
    sim.stop(Stopping::Aborting, Some(secs(1)));
    sim.advance(secs(2));
    assert!(sim.is_done());
    sim.release(m);
    sim.settle();
    for id in [a, b] {
      assert!(sim.untold_marks.contains(&id));
      assert!(
        !marks_of(&sim, id)
          .iter()
          .any(|m| matches!(m, Mark::Settled(_)))
      );
    }
    sim.finished();
  }
}

#[test]
fn a_reclaimed_items_late_output_precedes_its_fate() {
  let x = 1;
  let mut sim = Sim::new(Plan::standing(MemberKind::Thread, 1).acts(x, &[Act::Emit]));
  sim.launch();
  sim.reclaim_during_send(MemberIndex::new(0), Unanswered::Stopped(Stopping::Aborting));
  sim.send(Priority::Batch, x);
  sim.settle();

  let (sent, settled) = sent_and_settled_positions(&sim, x);
  let sent = sent.expect("late output reached the node below");
  let (settled, fate) = settled.expect("withheld settled mark was told after send");
  assert!(
    sent < settled,
    "late output ({sent}) must precede settled mark ({settled})"
  );
  assert_eq!(fate, Fate::GivenUp(OutcomeKind::Stopped));

  sim.stop(Stopping::Aborting, None);
  sim.advance(secs(1));
  sim.finished();
}

#[test]
fn p25_a_spin_on_a_refused_door_is_silent() {
  // Body 1: loops on `emit` after `Closed`.
  {
    let x = 1;
    let mut plan = Plan::standing(MemberKind::Thread, 1).acts(x, &[Act::SpinEmit]);
    plan.stall_timeout = secs(5);
    let mut sim = Sim::new(plan);
    sim.launch();
    sim.below().close();
    sim.send(Priority::Batch, x);
    let m = MemberIndex::new(0);
    sim.run_to(m, At::SpinEmit);
    // First try reads `Closed`, writes `Working` once, and gives the item up.
    sim.step_spin_try(m, At::SpinEmit);
    assert_eq!(emit_replies(&sim, x), [EmitReply::Closed((x, 0))]);
    let count_after_first = sim.heartbeat(m).count;

    for t in 1..=8 {
      sim.step_spin_try(m, At::SpinEmit);
      sim.advance(secs(t));
      if sim.state(m) == MemberState::OutOfService {
        break;
      }
    }
    assert_eq!(sim.state(m), MemberState::OutOfService);
    assert_eq!(out_of_service(&sim).len(), 1);
    assert_eq!(
      sim.heartbeat(m).count,
      count_after_first,
      "heartbeat count must not move while spinning on refused emit"
    );
    end(&mut sim);
  }

  // Body 2: loops on `answer` for an item it already answered.
  {
    let x = 1;
    let mut plan = Plan::standing(MemberKind::Thread, 1).acts(x, &[Act::SpinAnswer]);
    plan.stall_timeout = secs(5);
    let mut sim = Sim::new(plan);
    sim.launch();
    sim.send(Priority::Batch, x);
    let m = MemberIndex::new(0);
    sim.run_to(m, At::SpinAnswer);
    sim.hold(m);
    assert_eq!(sim.outcome(x), Some(Ok(x)));
    let count_after_first = sim.heartbeat(m).count;

    for t in 1..=8 {
      sim.step_spin_try(m, At::SpinAnswer);
      sim.advance(secs(t));
      if sim.state(m) == MemberState::OutOfService {
        break;
      }
    }
    assert_eq!(sim.state(m), MemberState::OutOfService);
    assert_eq!(out_of_service(&sim).len(), 1);
    assert_eq!(
      sim.heartbeat(m).count,
      count_after_first,
      "heartbeat count must not move while spinning on refused answer"
    );
    end(&mut sim);
  }
}

#[test]
fn r17_a_report_follows_its_last_write() {
  // Arm 1: the member's `Idle` write comes before the fence -> fence fails, observer hears one
  // `Lost(Panicked)`.
  both(|kind| {
    let x = 1;
    let mut plan = Plan::standing(kind, 1).acts(x, &[Act::Panic]);
    plan.stall_timeout = secs(5);
    let mut sim = Sim::new(plan);
    sim.launch();
    sim.send(Priority::Batch, x);
    let m = MemberIndex::new(0);
    sim.run_to(m, At::ReportWrite);
    sim.hold(m);
    sim.advance(secs(5));

    // Stop the driver right before `Action::Fence` executes at 6 s.
    sample_to_fence(&mut sim, at(6), m);
    // Run the member's one `ReportWrite` step (writes `Idle`).
    sim.release(m);
    let g = sim.current(m);
    sim.member_step(g);
    sim.audit("a member");
    assert!(sim.gens[g].is_at(At::ReportSend), "{kind:?}");

    // The pending `Action::Fence` runs with the heartbeat from before that write, and must fail.
    sim.settle();
    let told = losses(&sim);
    assert_eq!(told.len(), 1, "{kind:?}: {told:?}");
    assert!(
      matches!(told[0].1.loss().kind(), LossKind::Panicked),
      "{kind:?}: expected Panicked, got {:?}",
      told[0].1.loss().kind()
    );
    assert!(out_of_service(&sim).is_empty(), "{kind:?}");
    end(&mut sim);
  });

  // Arm 2: the fence comes before the member's `Idle` write -> fence wins, member sends no `Lost`
  // of its own.
  both(|kind| {
    let x = 1;
    let mut plan = Plan::standing(kind, 1).acts(x, &[Act::Panic]);
    plan.stall_timeout = secs(5);
    let mut sim = Sim::new(plan);
    sim.launch();
    sim.send(Priority::Batch, x);
    let m = MemberIndex::new(0);
    sim.run_to(m, At::ReportWrite);
    sim.hold(m);
    sim.advance(secs(5));

    // Execute `Action::Fence` BEFORE `ReportWrite`.
    sample_to_fence(&mut sim, at(6), m);
    assert!(sim.driver_step(), "{kind:?}: fence runs");
    sim.audit("the driver");
    assert!(sim.gens[sim.current(m)].reach.heartbeat().is_fenced());

    // Release the member: its `ReportWrite` meets the fence and sends no `Lost(Panicked)`.
    sim.release(m);
    sim.settle();
    let told = losses(&sim);
    assert!(
      !told
        .iter()
        .any(|(_, report)| matches!(report.loss().kind(), LossKind::Panicked)),
      "{kind:?}: fenced member must not report Panicked: {told:?}"
    );
    assert!(
      told
        .iter()
        .any(|(_, report)| matches!(report.loss().kind(), LossKind::Stalled)),
      "{kind:?}: expected Stalled loss: {told:?}"
    );
    end(&mut sim);
  });
}

#[test]
fn r17_a_fenced_member_takes_no_item() {
  both(|kind| {
    let x = 1;
    let mut plan = Plan::standing(kind, 2).batch(1);
    plan.stall_timeout = secs(5);
    let mut sim = Sim::new(plan);
    sim.launch();
    sim.advance(millis(500));
    sim.send(Priority::Batch, x);
    let b = only(sim.woken());
    let other = MemberIndex::new(1 - b.get());
    sim.hold(b);
    sim.hold(other);
    sim.advance(secs(5));

    // Fire the 6 s sample and execute `Action::Fence` on `b`, stopping before `Input::Fenced` /
    // `Action::Reclaim` closes `b`'s cells.
    sample_to_fence(&mut sim, at(6), b);
    assert!(sim.driver_step(), "{kind:?}: fence runs on {b}");
    sim.audit("the driver");

    // Run `b` alone while `b`'s cells are still open: its wait-entry write meets the fence so it
    // takes nothing.
    sim.release(b);
    let g_b = sim.current(b);
    while sim.can_move(g_b) {
      sim.member_step(g_b);
      sim.audit("a member");
    }

    // Release `other` and settle: `other` takes and answers `x`.
    sim.release(other);
    sim.settle();
    assert_eq!(sim.outcome(x), Some(Ok(x)), "{kind:?}");
    assert_eq!(
      sim.worker(x),
      Some(Member::new(other, Generation::new(0))),
      "{kind:?}"
    );
    end(&mut sim);
  });
}

#[test]
fn p33_inside_a_call_the_heartbeat_is_the_bodys() {
  let (x, y) = (1, 2);
  let (ready, forever) = (Gate(1), Gate(2));
  let mut plan = Plan::standing(MemberKind::Task, 3)
    .batch(1)
    .room(0)
    .acts(x, &[Act::PollEmit, Act::Await(ready), Act::Stall(forever)])
    .acts(y, &[Act::Emit]);
  plan.stall_timeout = secs(5);
  let mut sim = Sim::new(plan);
  sim.launch();
  sim.send(Priority::Batch, x);
  sim.settle();
  let b = holder(&sim, 3);
  sim.send(Priority::Batch, y);
  sim.settle();
  assert_eq!(sim.below().permits(), 2);

  // Ready `b`'s own future quietly, then grant a unit below which wakes `b`. On `b`'s next poll
  // `begin_call_poll` must write `Working` before `b`'s body stalls inside that poll.
  sim.advance(millis(500));
  sim.open_quietly(ready);
  sim.below().widen(1);
  sim.settle();
  assert_eq!(
    sim.heartbeat(b).activity,
    Activity::Working,
    "poll inside a call must write `Working` before body code runs"
  );

  // Within two sample periods the granted unit is passed on and `y` is answered.
  sim.advance(secs(2));
  assert_eq!(sim.outcome(y), Some(Ok(y)));
  assert!(sim.below().idle_grants().is_empty());

  // At the stall timeout + 2 sample periods, `b` is fenced and `x` reads `Blamed`.
  sim.advance(secs(7));
  assert!(
    matches!(
      sim.outcome(x),
      Some(Err(Unanswered::Blamed(lost))) if matches!(lost.kind(), LossKind::Stalled)
    ),
    "item in stalled body beside door must read Blamed: {:?}",
    sim.outcome(x)
  );
  end(&mut sim);
}

#[test]
fn settled_carries_the_items_fate() {
  // 1-4: Answered, Forgotten, Faulted, Blamed.
  {
    let (ans, forg, fault, blame) = (1, 2, 3, 4);
    let plan = Plan::standing(MemberKind::Thread, 1)
      .batch(1)
      .acts(forg, &[Act::Forget])
      .acts(fault, &[Act::Fail])
      .acts(blame, &[Act::Panic]);
    let mut sim = Sim::new(plan);
    sim.launch();
    for id in [ans, forg, fault, blame] {
      sim.send(Priority::Batch, id);
    }
    sim.settle();
    sim.advance(secs(2));
    assert_eq!(
      marks_of(&sim, ans).last(),
      Some(&Mark::Settled(Fate::Whole))
    );
    assert_eq!(
      marks_of(&sim, forg).last(),
      Some(&Mark::Settled(Fate::GivenUp(OutcomeKind::Forgotten)))
    );
    assert_eq!(
      marks_of(&sim, fault).last(),
      Some(&Mark::Settled(Fate::GivenUp(OutcomeKind::Faulted)))
    );
    assert_eq!(
      marks_of(&sim, blame).last(),
      Some(&Mark::Settled(Fate::GivenUp(OutcomeKind::Blamed)))
    );
    end(&mut sim);
  }

  // 5-7: Displaced (at a loss), Quarantined, Withdrawn.
  {
    let (disp, blame, quar, withd) = (1, 2, 3, 4);
    let plan = Plan::standing(MemberKind::Thread, 1)
      .batch(2)
      .acts(disp, &[Act::Emit, Act::Forget])
      .acts(blame, &[Act::Panic])
      .fingerprint(blame, 9)
      .fingerprint(quar, 9)
      .let_go_before_send(withd);
    let mut sim = Sim::new(plan);
    sim.launch();
    sim.send(Priority::Batch, disp);
    sim.send(Priority::Batch, blame);
    sim.settle();
    sim.advance(secs(2));
    sim.send(Priority::Batch, quar);
    sim.send(Priority::Batch, withd);
    sim.settle();
    assert_eq!(
      marks_of(&sim, disp).last(),
      Some(&Mark::Settled(Fate::GivenUp(OutcomeKind::Displaced)))
    );
    assert_eq!(
      marks_of(&sim, quar).last(),
      Some(&Mark::Settled(Fate::GivenUp(OutcomeKind::Quarantined)))
    );
    assert_eq!(
      marks_of(&sim, withd).last(),
      Some(&Mark::Settled(Fate::GivenUp(OutcomeKind::Withdrawn)))
    );
    end(&mut sim);
  }

  // 8: Stopped (by an abort's sweep).
  {
    let (busy, swept) = (1, 2);
    let plan = Plan::standing(MemberKind::Thread, 1)
      .batch(1)
      .acts(busy, &[Act::Stall(Gate(1))]);
    let mut sim = Sim::new(plan);
    sim.launch();
    sim.send(Priority::Batch, busy);
    sim.settle();
    sim.send(Priority::Batch, swept);
    sim.settle();
    sim.stop(Stopping::Aborting, None);
    sim.advance(secs(1));
    assert_eq!(
      marks_of(&sim, swept).last(),
      Some(&Mark::Settled(Fate::GivenUp(OutcomeKind::Stopped)))
    );
    sim.finished();
  }

  // 9: Stranded (by a death's sweep).
  {
    let (killer, stranded) = (1, 2);
    let mut plan = Plan::standing(MemberKind::Thread, 1)
      .batch(1)
      .acts(killer, &[Act::Panic]);
    plan.restart_limit = 1;
    let mut sim = Sim::new(plan);
    sim.launch();
    sim.send(Priority::Batch, killer);
    sim.send(Priority::Batch, stranded);
    sim.settle();
    assert!(matches!(
      sim.outcome(stranded),
      Some(Err(Unanswered::Stranded(_)))
    ));
    assert_eq!(
      marks_of(&sim, stranded).last(),
      Some(&Mark::Settled(Fate::GivenUp(OutcomeKind::Stranded)))
    );
    sim.end_input();
    sim.advance(secs(1));
    sim.finished();
  }
}

#[test]
fn a_downstream_panic_gives_its_item_up() {
  // Case 1 (`poll_ready`) and Case 2 (`send`).
  for (kind_call, arm_act, expect_first_ok) in [
    (CallbackKind::PollReady, Act::PanicNextReady, false),
    (CallbackKind::Send, Act::PanicNextSend, true),
  ] {
    let (x, y) = (1, 2);
    let plan = Plan::standing(MemberKind::Thread, 1)
      .batch(1)
      .acts(x, &[arm_act, Act::Emit, Act::Emit])
      .acts(y, &[Act::Emit]);
    let mut sim = Sim::new(plan);
    sim.launch();
    let made_before = sim.below().clones_made();
    let dropped_before = sim.below().clones_dropped();

    sim.send(Priority::Batch, x);
    sim.settle();

    assert_eq!(
      sim.outcome(x),
      Some(Err(Unanswered::Displaced(Displacement::Undelivered))),
      "{kind_call:?}"
    );
    assert!(nobody_blamed(&sim, &[x]), "{kind_call:?}");
    assert!(sim.quarantine.is_empty(), "{kind_call:?}");
    assert!(losses(&sim).is_empty(), "{kind_call:?}");
    assert_eq!(panicked_calls(&sim), [kind_call]);
    if expect_first_ok {
      assert_eq!(
        emit_replies(&sim, x),
        [EmitReply::Ok, EmitReply::GivenUp((x, 1))],
        "{kind_call:?}"
      );
      let (sent, settled) = sent_and_settled_positions(&sim, x);
      let sent = sent.expect("send recorded output before panic");
      let (settled, fate) = settled.expect("settled mark recorded");
      assert!(sent < settled, "{kind_call:?}");
      assert_eq!(fate, Fate::GivenUp(OutcomeKind::Displaced));
    } else {
      assert_eq!(
        emit_replies(&sim, x),
        [EmitReply::GivenUp((x, 0)), EmitReply::GivenUp((x, 1)),],
        "{kind_call:?}"
      );
      assert_eq!(
        marks_of(&sim, x),
        [
          Mark::Begun,
          Mark::Settled(Fate::GivenUp(OutcomeKind::Displaced))
        ],
        "{kind_call:?}"
      );
    }
    assert_eq!(sim.answer_replies(x), [Err(x)], "{kind_call:?}");
    assert_eq!(sim.given_up_reads(x), [true], "{kind_call:?}");
    assert_eq!(
      sim.gens[sim.current(MemberIndex::new(0))]
        .member
        .generation(),
      Generation::new(0),
      "{kind_call:?}"
    );
    assert!(
      sim.downstream(MemberIndex::new(0)).is_vacated(),
      "{kind_call:?}: panicked clone must vacate the cell"
    );
    assert_eq!(
      sim.below().clones_dropped(),
      dropped_before + 1,
      "{kind_call:?}: panicked clone must be dropped before refill"
    );
    assert_eq!(
      sim.below().clones_made(),
      made_before,
      "{kind_call:?}: no fresh clone exists before the next sample"
    );

    // Next item `y` waits for refill and reaches the node below within two sample periods.
    sim.send(Priority::Batch, y);
    sim.advance(secs(2));
    assert_eq!(sim.outcome(y), Some(Ok(y)), "{kind_call:?}");
    assert!(
      sim.below().sent().iter().any(|&(_, (item, _))| item == y),
      "{kind_call:?}: y reached below"
    );
    assert_eq!(sim.below().clones_dropped(), dropped_before + 1);
    assert_eq!(sim.below().clones_made(), made_before + 1);
    assert_eq!(
      sim.gens[sim.current(MemberIndex::new(0))]
        .member
        .generation(),
      Generation::new(0),
      "{kind_call:?}: member stayed in generation 0"
    );
    end(&mut sim);
  }

  // Case 3: `clone` panics inside `emit` (item `w` leaves a parked wait via `PollEmit`, then item
  // `x`'s first `Emit` clones the parked downstream and panics).
  {
    let (w, x, y) = (1, 2, 3);
    let plan = Plan::standing(MemberKind::Thread, 1)
      .batch(2)
      .room(0)
      .acts(w, &[Act::PollEmit])
      .acts(x, &[Act::PanicNextClone, Act::Emit, Act::Emit])
      .acts(y, &[Act::Emit]);
    let mut sim = Sim::new(plan);
    sim.launch();
    let made_before = sim.below().clones_made();
    let dropped_before = sim.below().clones_dropped();

    sim.send(Priority::Batch, w);
    sim.send(Priority::Batch, x);
    sim.settle();

    assert_eq!(sim.outcome(w), Some(Ok(w)));
    assert_eq!(
      sim.outcome(x),
      Some(Err(Unanswered::Displaced(Displacement::Undelivered)))
    );
    assert!(nobody_blamed(&sim, &[w, x]));
    assert!(sim.quarantine.is_empty());
    assert!(losses(&sim).is_empty());
    assert_eq!(panicked_calls(&sim), [CallbackKind::Clone]);
    assert_eq!(
      emit_replies(&sim, x),
      [EmitReply::GivenUp((x, 0)), EmitReply::GivenUp((x, 1)),]
    );
    assert_eq!(sim.answer_replies(x), [Err(x)]);
    assert_eq!(sim.given_up_reads(x), [true]);
    assert_eq!(
      marks_of(&sim, x),
      [
        Mark::Begun,
        Mark::Settled(Fate::GivenUp(OutcomeKind::Displaced))
      ]
    );
    assert!(
      sim.downstream(MemberIndex::new(0)).is_vacated(),
      "clone panic must vacate the cell"
    );
    assert_eq!(
      sim.below().clones_dropped(),
      dropped_before + 1,
      "panicked clone must be dropped before refill"
    );
    assert_eq!(
      sim.below().clones_made(),
      made_before,
      "no fresh clone exists before the next sample"
    );

    // Widen room below and send `y`: sample refills the vacated cell and `y` goes below within two
    // sample periods on the same generation.
    sim.below().widen(4);
    sim.send(Priority::Batch, y);
    sim.advance(secs(2));
    assert_eq!(sim.outcome(y), Some(Ok(y)));
    assert!(sim.below().sent().iter().any(|&(_, (item, _))| item == y));
    assert_eq!(sim.below().clones_dropped(), dropped_before + 1);
    assert_eq!(sim.below().clones_made(), made_before + 1);
    assert_eq!(
      sim.gens[sim.current(MemberIndex::new(0))]
        .member
        .generation(),
      Generation::new(0)
    );
    end(&mut sim);
  }
}

#[test]
fn an_item_whose_output_was_refused_never_reads_answered() {
  // Case 1: aborting stop while waiting in `emit`.
  {
    let x = 1;
    let plan = Plan::standing(MemberKind::Thread, 1)
      .batch(1)
      .room(0)
      .acts(x, &[Act::Emit]);
    let mut sim = Sim::new(plan);
    sim.launch();
    sim.send(Priority::Batch, x);
    sim.settle();
    assert_eq!(sim.outcome(x), None);

    sim.stop(Stopping::Aborting, Some(secs(5)));
    sim.advance(secs(1));
    assert_eq!(emit_replies(&sim, x), [EmitReply::Stopping((x, 0))]);
    assert_eq!(
      sim.outcome(x),
      Some(Err(Unanswered::Stopped(Stopping::Aborting)))
    );
    assert_eq!(sim.answer_replies(x), [Err(x)]);
    assert_eq!(sim.given_up_reads(x), [true]);
    assert_eq!(
      marks_of(&sim, x),
      [
        Mark::Begun,
        Mark::Settled(Fate::GivenUp(OutcomeKind::Stopped))
      ]
    );
    sim.finished();
  }

  // Case 2: downstream answers `Closed`.
  {
    let x = 1;
    let plan = Plan::standing(MemberKind::Thread, 1)
      .batch(1)
      .acts(x, &[Act::Emit, Act::Emit]);
    let mut sim = Sim::new(plan);
    sim.launch();
    sim.below().close();
    sim.send(Priority::Batch, x);
    sim.settle();

    assert_eq!(
      emit_replies(&sim, x),
      [EmitReply::Closed((x, 0)), EmitReply::GivenUp((x, 1)),]
    );
    assert_eq!(
      sim.outcome(x),
      Some(Err(Unanswered::Displaced(Displacement::Undelivered)))
    );
    assert_eq!(sim.answer_replies(x), [Err(x)]);
    assert_eq!(sim.given_up_reads(x), [true]);
    assert_eq!(
      sim.below().readies().len(),
      1,
      "second emit after Closed must not call downstream"
    );
    end(&mut sim);
  }

  // Case 3: refill that cannot clone closes both cells with claims open while `x`'s door waits in
  // `look`.
  {
    let (w, x) = (1, 2);
    let plan = Plan::standing(MemberKind::Thread, 1)
      .batch(2)
      .acts(w, &[Act::PanicNextSend, Act::Emit])
      .acts(x, &[Act::Emit]);
    let mut sim = Sim::new(plan);
    sim.launch();
    sim.send(Priority::Batch, w);
    sim.send(Priority::Batch, x);
    sim.settle();
    assert_eq!(sim.outcome(x), None);

    sim.below().panic_next_clone();
    sim.advance(secs(1));
    assert_eq!(emit_replies(&sim, x), [EmitReply::GivenUp((x, 0))]);
    assert_eq!(
      sim.outcome(x),
      Some(Err(Unanswered::Displaced(Displacement::Undelivered)))
    );
    assert_eq!(sim.answer_replies(x), [Err(x)]);
    assert_eq!(sim.given_up_reads(x), [true]);
    assert_eq!(
      marks_of(&sim, x),
      [
        Mark::Begun,
        Mark::Settled(Fate::GivenUp(OutcomeKind::Displaced))
      ]
    );
    assert!(
      losses(&sim)
        .iter()
        .any(|(_, report)| matches!(report.loss().kind(), LossKind::Crashed)),
      "member must end as a crash after closed cell with no fence and no stop"
    );
    sim.advance(secs(2));
    end(&mut sim);
  }

  // Case 4: output already went below and its flush is pending when an aborting stop with no grace
  // reclaims the member.
  {
    let x = 1;
    let plan = Plan::standing(MemberKind::Thread, 1)
      .batch(1)
      .room(1)
      .acts(x, &[Act::Emit]);
    let mut sim = Sim::new(plan);
    sim.launch();
    sim.below().hold_flushes();
    sim.send(Priority::Batch, x);
    sim.settle();
    assert_eq!(sim.outcome(x), None);
    assert_eq!(sim.below().sent().len(), 1);

    let m = MemberIndex::new(0);
    sim.hold(m);
    sim.stop(Stopping::Aborting, None);
    sim.advance(secs(1));
    assert!(sim.is_done());

    // The member's door runs on its closed cell with nothing to hand back.
    sim.release(m);
    sim.settle();
    assert_eq!(emit_replies(&sim, x), [EmitReply::Ok]);
    assert_eq!(
      sim.outcome(x),
      Some(Err(Unanswered::Stopped(Stopping::Aborting)))
    );
    assert_eq!(sim.answer_replies(x), [Err(x)]);
    assert_eq!(sim.given_up_reads(x), [true]);
    let (sent, settled) = sent_and_settled_positions(&sim, x);
    let sent = sent.expect("output was sent below");
    let (settled, fate) = settled.expect("settled mark was told");
    assert!(sent < settled);
    assert_eq!(fate, Fate::GivenUp(OutcomeKind::Stopped));
    sim.finished();
  }
}

#[test]
fn a_flusher_whose_first_clone_panicked_tells_what_was_owed() {
  // Script 1: first clone panics once -> enlistment gate holds member until the next sample ->
  // next sample fills flusher cell, enlists member, `x`'s send panics, and flusher tells `x`'s
  // owed `settled` mark once.
  {
    let x = 1;
    let plan = Plan::standing(MemberKind::Thread, 1)
      .batch(1)
      .acts(x, &[Act::PanicNextSend, Act::Emit]);
    let mut sim = Sim::new(plan);
    sim.below().panic_next_clone();
    sim.launch();

    let m = MemberIndex::new(0);
    assert_eq!(sim.record_faults(), 1);
    assert!(
      !sim.is_enlisted(m),
      "no member is enlisted before flusher holds its first clone"
    );
    assert_eq!(panicked_calls(&sim), [CallbackKind::Clone]);

    sim.send(Priority::Batch, x);
    sim.settle();
    assert_eq!(sim.outcome(x), None, "un-enlisted member takes nothing");

    // Next sample retries `flusher::first_clone`, fills the flusher cell, and enlists member 0.
    sim.advance(secs(1));
    assert!(sim.is_enlisted(m));
    assert_eq!(
      sim.outcome(x),
      Some(Err(Unanswered::Displaced(Displacement::Undelivered)))
    );
    assert_eq!(
      marks_of(&sim, x),
      [
        Mark::Begun,
        Mark::Settled(Fate::GivenUp(OutcomeKind::Displaced))
      ]
    );
    end(&mut sim);
  }

  // Script 2: every clone panics -> each sample retries `first_clone`, advancing the team's
  // consecutive downstream panic count by 1 while enlisting nobody.
  {
    let mut sim = Sim::new(Plan::standing(MemberKind::Thread, 1));
    sim.below().panic_all_clones(true);
    sim.launch();

    let m = MemberIndex::new(0);
    assert_eq!(sim.record_faults(), 1);
    assert!(!sim.is_enlisted(m));

    sim.advance(secs(1));
    assert_eq!(sim.record_faults(), 2);
    assert!(!sim.is_enlisted(m));

    sim.advance(secs(2));
    assert_eq!(sim.record_faults(), 3);
    assert!(!sim.is_enlisted(m));

    sim.stop(Stopping::Aborting, None);
    sim.advance(secs(3));
    sim.finished();
  }
}

#[test]
fn a_last_flush_makes_a_fresh_clone_when_flusher_has_none() {
  // Arm 1: flusher cell was never filled, then `flusher::last_flush` succeeds and flushes owed
  // marks before `Round::Flushed`.
  {
    let log = crate::fixtures::Log::default();
    let below = crate::fixtures::Below::<u64>::new(8, &log);
    let driver = below.edge();
    let flusher = crate::flusher::Flusher::new();
    let generation = flusher
      .advance(&mut Vec::new())
      .expect("first flusher generation");
    let (record, _input) = crate::driver::Record::new();
    let late = crate::cell::LateMarks::new();
    let lends = crate::claim::LateLends::<crate::fixtures::Ticket>::new();
    let mut lists = crate::flusher::RoundLists::new();
    let mut caught = Vec::new();

    below.panic_next_clone();
    assert!(!crate::flusher::first_clone(
      &flusher,
      &record,
      || driver.clone(),
      &mut caught
    ));
    assert!(flusher.cell().is_never_filled());
    assert_eq!(record.faults(), 1);
    caught.clear();

    assert!(
      late
        .push(crate::cell::Owed::settled(
          7,
          crate::entry::Position::default(),
          Fate::GivenUp(OutcomeKind::Displaced)
        ))
        .is_ok()
    );

    crate::flusher::last_flush(&flusher, &record, || driver.clone(), &mut caught);
    assert!(caught.is_empty());
    assert!(!flusher.cell().is_never_filled());
    assert_eq!(
      crate::flusher::round::<crate::fixtures::Ticket, u64, _>(
        &flusher,
        generation,
        &late,
        &lends,
        &record,
        &mut lists,
        &mut caught,
      ),
      crate::flusher::Round::Flushed
    );
    assert_eq!(below.marks().len(), 1);
    assert_eq!(
      below.marks()[0].0,
      Mark::Settled(Fate::GivenUp(OutcomeKind::Displaced))
    );
  }

  // Arm 2: last-flush clone panics too -> `Round::Flushed` still completes with no hang, and the
  // panic is counted and caught.
  {
    let log = crate::fixtures::Log::default();
    let below = crate::fixtures::Below::<u64>::new(8, &log);
    let driver = below.edge();
    let flusher = crate::flusher::Flusher::new();
    let generation = flusher
      .advance(&mut Vec::new())
      .expect("first flusher generation");
    let (record, _input) = crate::driver::Record::new();
    let late = crate::cell::LateMarks::new();
    let lends = crate::claim::LateLends::<crate::fixtures::Ticket>::new();
    let mut lists = crate::flusher::RoundLists::new();
    let mut caught = Vec::new();

    below.panic_all_clones(true);
    crate::flusher::last_flush(&flusher, &record, || driver.clone(), &mut caught);
    assert_eq!(record.faults(), 1);
    assert_eq!(caught.len(), 1);
    assert_eq!(caught[0].call, CallbackKind::Clone);
    assert_eq!(
      crate::flusher::round::<crate::fixtures::Ticket, u64, _>(
        &flusher,
        generation,
        &late,
        &lends,
        &record,
        &mut lists,
        &mut caught,
      ),
      crate::flusher::Round::Flushed
    );
  }
}

#[test]
fn a_downstream_that_panics_at_every_send_kills_the_team() {
  let mut plan = Plan::standing(MemberKind::Thread, 1)
    .batch(1)
    .room(8)
    .acts(1, &[Act::PanicNextSend, Act::Emit])
    .acts(2, &[Act::PanicNextSend, Act::Emit])
    .acts(3, &[Act::PanicNextSend, Act::Emit])
    .acts(4, &[Act::Emit]);
  plan.restart_limit = 3;

  let mut sim = Sim::new(plan);
  sim.launch();

  let m0 = MemberIndex::new(0);
  sim.send(Priority::Batch, 1);
  sim.settle();
  assert_eq!(
    sim.outcome(1),
    Some(Err(Unanswered::Displaced(Displacement::Undelivered)))
  );

  // Sample refills the vacated cell; send 2 panics.
  sim.advance(secs(1));
  sim.send(Priority::Batch, 2);
  sim.settle();
  assert_eq!(
    sim.outcome(2),
    Some(Err(Unanswered::Displaced(Displacement::Undelivered)))
  );

  // Sample refills the vacated cell; send 3 panics (consecutive faults reaches 3).
  sim.advance(secs(2));
  sim.send(Priority::Batch, 3);
  sim.settle();
  assert_eq!(
    sim.outcome(3),
    Some(Err(Unanswered::Displaced(Displacement::Undelivered)))
  );

  // Hold member 0 while item 4 is queued, then advance one sample period.
  sim.hold(m0);
  sim.send(Priority::Batch, 4);
  sim.advance(secs(3));

  let death = sim
    .events()
    .iter()
    .find_map(|(_, event)| match event {
      Event::Died(death) => Some(death.clone()),
      _ => None,
    })
    .expect("observer hears Event::Died within one sample period");
  assert_eq!(death.cause(), &DeathCause::Downstream);
  assert_eq!(death.member(), Member::new(m0, Generation::new(0)));
  assert_eq!(
    sim.outcome(4),
    Some(Err(Unanswered::Stranded(death))),
    "queued fourth item is stranded with the downstream death"
  );
  assert!(losses(&sim).is_empty(), "no Event::Lost was told");
  assert!(nobody_blamed(&sim, &[1, 2, 3, 4]));
  assert_eq!(
    sim.gens[sim.current(m0)].member.generation(),
    Generation::new(0),
    "member stays in its first generation"
  );
  assert!(sim.refused, "producers are refused after downstream death");

  sim.release(m0);
  sim.settle();
  sim.finished();
}

#[test]
fn a_send_that_returns_clears_the_downstreams_count() {
  let mut plan = Plan::standing(MemberKind::Thread, 1)
    .batch(1)
    .capacity(32)
    .room(32);
  plan.restart_limit = 3;
  for id in 1..=30u64 {
    if id % 3 == 0 {
      plan = plan.acts(id, &[Act::Emit]);
    } else {
      plan = plan.acts(id, &[Act::PanicNextSend, Act::Emit]);
    }
  }

  let mut sim = Sim::new(plan);
  sim.launch();

  for id in 1..=30u64 {
    sim.send(Priority::Batch, id);
    sim.settle();
    sim.advance(secs(id));
  }

  assert!(
    !sim
      .events()
      .iter()
      .any(|(_, event)| matches!(event, Event::Died(_))),
    "team never dies when every third send succeeds"
  );
  let mut answered = 0usize;
  let mut displaced = 0usize;
  for id in 1..=30u64 {
    match sim.outcome(id) {
      Some(Ok(ans)) if ans == id => answered += 1,
      Some(Err(Unanswered::Displaced(Displacement::Undelivered))) => displaced += 1,
      other => panic!("unexpected outcome for item {id}: {other:?}"),
    }
  }
  assert_eq!(answered, 10);
  assert_eq!(displaced, 20);
  end(&mut sim);
}

#[test]
fn a_door_its_body_holds_open_and_no_longer_polls() {
  let (x, y) = (1, 2);
  let gate = Gate(1);
  let mut plan = Plan::standing(MemberKind::Task, 3)
    .batch(1)
    .room(0)
    .acts(x, &[Act::PollEmit, Act::Await(gate)])
    .acts(y, &[Act::Emit]);
  plan.stall_timeout = secs(5);
  let mut sim = Sim::new(plan);
  sim.launch();

  sim.send(Priority::Batch, x);
  sim.settle();
  sim.send(Priority::Batch, y);
  sim.settle();
  assert_eq!(sim.below().permits(), 2);

  // Downstream grants one unit to the member holding `x`, which wakes and parks on its own gate
  // without polling its emit door again.
  sim.advance(millis(500));
  sim.below().widen(1);
  sim.settle();
  assert_eq!(sim.below().idle_grants().len(), 1);

  // Within two sample periods `PassOn` passes the unit to the other member, which answers `y`.
  sim.advance(secs(2));
  assert_eq!(
    sim.outcome(y),
    Some(Ok(y)),
    "another producer must take the unit within two sample periods"
  );
  assert!(sim.below().idle_grants().is_empty());

  // At the stall timeout, B is fenced with `Stalled` and nobody is blamed.
  sim.advance(secs(7));
  let Some(Err(Unanswered::Displaced(Displacement::Lost(lost)))) = sim.outcome(x) else {
    panic!(
      "item in a door left unpolled must be displaced, not blamed: {:?}",
      sim.outcome(x)
    );
  };
  assert_eq!(lost, loss(lost.member(), LossKind::Stalled, 1, ""));
  assert!(nobody_blamed(&sim, &[x, y]));
  end(&mut sim);
}

#[test]
fn a_cancellation_is_two_instants() {
  let (x, y) = (1, 2);
  let gate = Gate(1);
  let mut plan = Plan::standing(MemberKind::Task, 1)
    .batch(1)
    .room(8)
    .acts(x, &[Act::Stall(gate)])
    .acts(y, &[]);
  plan.stall_timeout = secs(5);
  plan.backoff = Duration::ZERO;
  let mut sim = Sim::new(plan);
  sim.launch();

  let m0 = MemberIndex::new(0);
  sim.advance(millis(500));
  sim.send(Priority::Batch, x);
  sim.settle();
  let g0 = sim.current(m0);

  // Advance to 5 s (4 s silence since 1 s sample), then fire the 6 s sample and stop right after
  // `Action::Fence` sets the fence mark — before `Input::Fenced` / `Action::Reclaim` / `Cancel`.
  sim.advance(secs(5));
  sample_to_fence(&mut sim, at(6), m0);
  assert!(sim.driver_step(), "fence runs on {m0}");
  sim.audit("the driver");

  // Queue `y` and let gen 0's poll run on beside the supervisor while its cells are still open:
  // its `answer` and `CallEnd` meet the fence, so it settles nothing, takes nothing, and ends
  // before gen 1 is spawned.
  sim.send(Priority::Batch, y);
  sim.open(gate);
  while sim.can_move(g0) {
    sim.member_step(g0);
    sim.audit("a member");
  }
  assert!(sim.gens[g0].ended, "fenced task poll ran to its own end");
  assert_eq!(
    sim.gens.len(),
    1,
    "next generation must not start before the cancelled task ends"
  );
  assert_eq!(
    sim.outcome(x),
    None,
    "fenced task poll must not answer its item"
  );
  assert_eq!(
    sim.outcome(y),
    None,
    "fenced task poll must take nothing new"
  );

  // Let the supervisor reclaim `x` as `Blamed(Stalled)`, cancel `g0`, receive `g0`'s end, fire the
  // zero-backoff rebuild timer at 6 s, and build gen 1 to serve `y`.
  sim.advance(secs(6));
  assert!(
    matches!(
      sim.outcome(x),
      Some(Err(Unanswered::Blamed(ref lost))) if lost.kind() == LossKind::Stalled
    ),
    "driver must settle fenced item as Blamed(Stalled): {:?}",
    sim.outcome(x)
  );
  assert_eq!(sim.outcome(y), Some(Ok(y)));
  assert_eq!(sim.worker(y), Some(Member::new(m0, Generation::new(1))));
  assert_eq!(sim.gens.len(), 2);
  end(&mut sim);
}

#[test]
fn a_service_that_was_not_handed_in() {
  // Part 1: one-shot request to an undeclared service answers `RequestError::Undeclared`.
  both(|kind| {
    let x = 1;
    let plan = Plan::standing(kind, 1).acts(x, &[Act::RequestUndeclared]);
    let mut sim = Sim::new(plan);
    sim.launch();
    sim.send(Priority::Batch, x);
    sim.settle();
    assert!(matches!(
      sim.request_replies(x),
      [Err(RequestError::Undeclared)]
    ));
    assert_eq!(sim.outcome(x), Some(Ok(x)));
    end(&mut sim);
  });

  // Part 2: spinning on an undeclared service writes no heartbeat and goes `OutOfService`.
  let x = 1;
  let mut plan = Plan::standing(MemberKind::Thread, 1).acts(x, &[Act::SpinRequestUndeclared]);
  plan.stall_timeout = secs(5);
  let mut sim = Sim::new(plan);
  sim.launch();
  sim.send(Priority::Batch, x);
  let m = MemberIndex::new(0);
  sim.run_to(m, At::SpinRequestUndeclared);
  let count_before = sim.heartbeat(m).count;

  sim.step_spin_try(m, At::SpinRequestUndeclared);
  assert!(matches!(
    sim.request_replies(x),
    [Err(RequestError::Undeclared)]
  ));
  assert_eq!(
    sim.heartbeat(m).count,
    count_before,
    "an undeclared service refusal must not write the heartbeat"
  );

  for t in 1..=8 {
    sim.step_spin_try(m, At::SpinRequestUndeclared);
    sim.advance(secs(t));
    if sim.state(m) == MemberState::OutOfService {
      break;
    }
  }
  assert_eq!(sim.state(m), MemberState::OutOfService);
  assert_eq!(out_of_service(&sim).len(), 1);
  assert_eq!(
    sim.heartbeat(m).count,
    count_before,
    "heartbeat count must not move while spinning on an undeclared service"
  );
  end(&mut sim);
}

#[test]
fn a_grant_that_a_starved_member_keeps() {
  both(|kind| {
    let (x, y) = (1, 2);
    let mut plan = Plan::standing(kind, 2)
      .batch(1)
      .with_service(1)
      .acts(x, &[Act::Request])
      .acts(y, &[Act::Request]);
    plan.stall_timeout = secs(5);
    let mut sim = Sim::new(plan);
    sim.launch();

    let m0 = MemberIndex::new(0);
    let m1 = MemberIndex::new(1);

    // Fill the capacity-1 service so both members park their reserves in line.
    sim
      .service_mut()
      .expect("service declared")
      .hold_capacity(Priority::Batch);

    sim.hold(m1);
    sim.send(Priority::Batch, x);
    sim.settle();
    assert_eq!(
      sim
        .service()
        .expect("service")
        .senders_waiting(Priority::Batch),
      1
    );
    assert_eq!(sim.service().expect("service").producers(), 2);

    sim.release(m1);
    sim.send(Priority::Batch, y);
    sim.settle();
    assert_eq!(
      sim
        .service()
        .expect("service")
        .senders_waiting(Priority::Batch),
      2
    );
    assert_eq!(sim.service().expect("service").producers(), 3);

    // Hold m0 so it is starved when the service grants it the unit.
    sim.hold(m0);
    sim.advance(millis(500));
    sim
      .service_mut()
      .expect("service declared")
      .release_capacity();
    sim.settle();
    assert_eq!(sim.outcome(y), None);

    // Within two sample periods `PassOn` releases m0's parked reserve so m1 takes the unit and
    // completes `y`.
    sim.advance(millis(2500));
    assert_eq!(
      sim.outcome(y),
      Some(Ok(y)),
      "m1 must receive the passed-on service unit within two sample periods ({kind:?})"
    );
    assert!(matches!(sim.request_replies(y), [Ok(2)]));

    // Past the stall timeout, starved m0 is fenced with `LossKind::Starved` (a task rebuilds
    // immediately after cancellation, while a thread stays `OutOfService` until its late return).
    sim.advance(secs(8));
    assert!(
      matches!(
        sim.outcome(x),
        Some(Err(
          Unanswered::Blamed(ref lost) | Unanswered::Displaced(Displacement::Lost(ref lost))
        )) if lost.kind() == LossKind::Starved
      ),
      "m0's item must settle as Starved at the fence ({kind:?}): {:?}",
      sim.outcome(x)
    );

    // Release m0 so a thread member reports its late return and tells `Event::Lost(Starved)`.
    sim.release(m0);
    sim.settle();
    let starved = losses(&sim).into_iter().any(|(_, report)| {
      report.loss().member().index() == m0 && report.loss().kind() == LossKind::Starved
    });
    assert!(
      starved,
      "starved m0 must report LossKind::Starved ({kind:?})"
    );
    end(&mut sim);
  });
}

#[test]
fn a_services_end_of_input() {
  both(|kind| {
    let gate = Gate(1);
    let mut plan = Plan::standing(kind, 2)
      .batch(1)
      .with_service(4)
      .acts(1, &[Act::Request, Act::Stall(gate)])
      .acts(2, &[Act::Request]);
    plan.stall_timeout = secs(5);
    let mut sim = Sim::new(plan);
    sim.launch();

    let m0 = MemberIndex::new(0);
    let m1 = MemberIndex::new(1);
    assert_eq!(sim.service().expect("service").producers(), 1);

    // m0 completes one request and then hangs on `gate`.
    sim.hold(m1);
    sim.send(Priority::Batch, 1);
    sim.settle();
    assert!(matches!(sim.request_replies(1), [Ok(1)]));

    sim.release(m1);
    sim.freeze(m0);

    sim.send(Priority::Batch, 2);
    sim.settle();
    assert_eq!(sim.outcome(2), Some(Ok(2)));
    assert!(matches!(sim.request_replies(2), [Ok(2)]));

    sim.end_input();
    sim.advance(secs(12));
    sim.finished();
    assert!(sim.services.is_closed());
    assert_eq!(
      sim.service().expect("service").producers(),
      0,
      "declared service must see end of input even with a frozen member ({kind:?})"
    );
  });
}

#[test]
fn p32_g_every_declared_service_sees_its_end() {
  fn service_plan(kind: MemberKind) -> Plan {
    let mut plan = Plan::standing(kind, 2)
      .batch(1)
      .capacity(4)
      .room(4)
      .with_service(1);
    plan.stall_timeout = secs(STALL);
    plan.restart_limit = 3;
    for id in 1..=4_u64 {
      plan = plan.acts(id, &[Act::Request]);
    }
    plan
  }

  fn run_service_freeze(kind: MemberKind, freeze: Option<(MemberIndex, u64)>) -> Sim {
    let mut sim = Sim::new(service_plan(kind));
    if let Some((index, count)) = freeze {
      sim.freeze_after(index, count);
      sim.watch_pooled_clauses(format!("{kind:?} service freeze {index} after {count}"));
    } else {
      sim.trace_places();
    }
    sim.launch();
    sim.advance(secs(1));
    sim.send(Priority::Batch, 1);
    sim.send(Priority::Batch, 2);
    sim.settle();
    sim.advance(secs(2));
    sim.send(Priority::Batch, 3);
    sim.send(Priority::Batch, 4);
    sim.settle();
    let end_tick = match sim.frozen_moments().first() {
      Some(&frozen) => {
        let nanos =
          frozen.as_nanos() + u64::try_from((secs(STALL) + SECOND * 2).as_nanos()).expect("nanos");
        Duration::from_nanos(nanos.div_ceil(NANOS) * NANOS).max(secs(3))
      }
      None => secs(3),
    };
    sim.advance(end_tick);
    sim.end_input();
    sim.advance(end_tick + secs(STALL) + SECOND * 4);
    if freeze.is_some() {
      sim.finish_clause();
    }
    sim.finished();
    sim
  }

  // Part 1: freeze at every reachable landing of the request run (sliced under Miri).
  both(|kind| {
    let unfrozen = run_service_freeze(kind, None);
    let members = if cfg!(miri) { 1 } else { 2 };
    for index in (0..members).map(MemberIndex::new) {
      let counts = landings(unfrozen.places(index));
      let counts: Vec<u64> = if cfg!(miri) {
        counts.get(counts.len() / 2).copied().into_iter().collect()
      } else {
        counts
      };
      for count in counts {
        run_service_freeze(kind, Some((index, count)));
      }
    }
  });

  // Part 2: random seeded schedules with a declared capacity-1 service and a frozen member.
  let seeds: &[u64] = if cfg!(miri) { &[1] } else { &[1, 7, 42, 99] };
  both(|kind| {
    for &seed in seeds {
      let script = Script {
        acts: vec![
          (at(1), Timed::Send(Priority::Batch, 1)),
          (at(1), Timed::Send(Priority::Batch, 2)),
          (at(2), Timed::Send(Priority::Batch, 3)),
          (at(2), Timed::Send(Priority::Batch, 4)),
        ],
        steps: 20_000,
        freeze: Some((MemberIndex::new(0), 5 + (seed % 25))),
      };
      Sim::run(
        service_plan(kind),
        script,
        seed,
        &format!("{kind:?} service seed {seed}"),
      );
    }
  });
}

#[test]
fn a_closed_lane_stops_no_other_lane_of_a_team() {
  both(|kind| {
    let mut plan = Plan::standing(kind, 1).batch(1);
    for id in 1..=6 {
      plan = plan.acts(id, &[Act::Emit]);
    }
    let mut sim = Sim::new(plan);
    sim.launch();
    sim.below().close_lane(Priority::Interactive.index());
    let items = [
      (Priority::Interactive, 1),
      (Priority::Batch, 2),
      (Priority::Interactive, 3),
      (Priority::Batch, 4),
      (Priority::Interactive, 5),
      (Priority::Batch, 6),
    ];
    for (lane, id) in items {
      sim.send(lane, id);
      sim.settle();
    }

    let sent: Vec<Out> = sim.below().sent().into_iter().map(|(_, out)| out).collect();
    assert_eq!(sent, [(2, 0), (4, 0), (6, 0)], "{kind:?}");
    let interactive_readies: Vec<u64> = sim
      .below()
      .readies()
      .into_iter()
      .filter(|(_, filing)| filing.lane == Priority::Interactive.index())
      .map(|(_, filing)| filing.origin)
      .collect();
    assert_eq!(
      interactive_readies,
      [1],
      "{kind:?}: closed lane is asked once over three turns"
    );
    for id in [1, 3, 5] {
      assert_eq!(
        sim.outcome(id),
        Some(Err(Unanswered::Displaced(Displacement::Undelivered))),
        "{kind:?}: item {id}"
      );
      assert_eq!(
        marks_of(&sim, id),
        [
          Mark::Begun,
          Mark::Settled(Fate::GivenUp(OutcomeKind::Displaced)),
        ],
        "{kind:?}: item {id}"
      );
    }
    for id in [2, 4, 6] {
      assert_eq!(sim.outcome(id), Some(Ok(id)), "{kind:?}: item {id}");
      assert_eq!(
        marks_of(&sim, id),
        [Mark::Begun, Mark::Settled(Fate::Whole)],
        "{kind:?}: item {id}"
      );
    }
    end(&mut sim);
  });
}

#[test]
fn a_wholly_closed_downstream_ends_no_team() {
  both(|kind| {
    let mut plan = Plan::standing(kind, 1).batch(1);
    for id in 1..=6 {
      plan = plan.acts(id, &[Act::Emit]);
    }
    let mut sim = Sim::new(plan);
    sim.launch();
    sim.below().close();
    let items = [
      (Priority::Interactive, 1),
      (Priority::Batch, 2),
      (Priority::Interactive, 3),
      (Priority::Batch, 4),
      (Priority::Interactive, 5),
      (Priority::Batch, 6),
    ];
    for (lane, id) in items {
      sim.send(lane, id);
      sim.settle();
    }

    assert!(sim.below().sent().is_empty(), "{kind:?}");
    let ready_lanes: Vec<(usize, u64)> = sim
      .below()
      .readies()
      .into_iter()
      .map(|(_, filing)| (filing.lane, filing.origin))
      .collect();
    assert_eq!(
      ready_lanes,
      [
        (Priority::Interactive.index(), 1),
        (Priority::Batch.index(), 2),
      ],
      "{kind:?}: wholly closed downstream is asked once for each lane"
    );
    for id in 1..=6 {
      assert_eq!(
        sim.outcome(id),
        Some(Err(Unanswered::Displaced(Displacement::Undelivered))),
        "{kind:?}: item {id}"
      );
      assert_eq!(
        marks_of(&sim, id),
        [
          Mark::Begun,
          Mark::Settled(Fate::GivenUp(OutcomeKind::Displaced)),
        ],
        "{kind:?}: item {id}"
      );
    }
    assert_eq!(
      sim.state(MemberIndex::new(0)),
      MemberState::Serving,
      "{kind:?}: member stays in service"
    );
    assert!(losses(&sim).is_empty(), "{kind:?}");
    end(&mut sim);
  });
}

/// The ids of the outputs the node below took in, in order.
fn sent_ids(sim: &Sim) -> Vec<u64> {
  sim.below().sent().iter().map(|&(_, (id, _))| id).collect()
}

/// The items whose `settled` mark the node below was told, in order, with their fates.
fn told_below(sim: &Sim) -> Vec<(u64, Fate)> {
  sim
    .below()
    .marks()
    .into_iter()
    .filter_map(|(mark, filing)| match mark {
      Mark::Settled(fate) => Some((filing.origin, fate)),
      _ => None,
    })
    .collect()
}

/// How many panics of a flush the observer heard of.
fn flush_panics(sim: &Sim) -> usize {
  sim
    .events()
    .iter()
    .filter(|(_, event)| {
      matches!(event, Event::CallbackPanicked(panic) if panic.call() == CallbackKind::PollFlush)
    })
    .count()
}

const LOST_BELOW: Fate = Fate::GivenUp(OutcomeKind::Displaced);

#[test]
fn an_ordered_team_that_loses_a_turn_releases_every_output_in_order() {
  both(|kind| {
    // Items 1 to 4 are one turn, which stands still in 3, and then panics there. Meanwhile the
    // others answer what stands behind it.
    let mut plan = Plan::standing(kind, 3).batch(4).ordered(4);
    for id in 1..=8 {
      plan = plan.acts(id, &[Act::Emit]);
    }
    plan = plan.acts(3, &[Act::Emit, Act::Stall(Gate(1)), Act::Panic]);
    let mut sim = Sim::new(plan);
    sim.launch();
    let members: Vec<MemberIndex> = (0..3).map(MemberIndex::new).collect();
    for &index in &members {
      sim.hold(index);
    }
    for id in 1..=4 {
      sim.send(Priority::Batch, id);
    }
    sim.release(members[0]);
    sim.settle();
    assert_eq!(sim.outcome(2), Some(Ok(2)), "{kind:?}");
    assert_eq!(sim.outcome(3), None, "{kind:?}");
    for &index in &members[1..] {
      sim.release(index);
    }
    for id in 5..=8 {
      sim.send(Priority::Batch, id);
    }
    sim.settle();
    assert_eq!(sim.outcome(5), Some(Ok(5)), "{kind:?}");
    assert_eq!(sent_ids(&sim), [1, 2, 3], "{kind:?}: 5 waits behind 3");
    sim.open(Gate(1));
    sim.settle();
    sim.advance(secs(8));
    let told: Vec<u64> = told_below(&sim).into_iter().map(|(id, _)| id).collect();
    assert_eq!(told, [1, 2, 3, 4, 5, 6, 7, 8], "{kind:?}");
    end(&mut sim);
  });
}

#[test]
fn an_ordered_batch_above_the_window_completes() {
  both(|kind| {
    // 1 is left unanswered to the turn's end: so 3 and all behind it stand beyond the window, which
    // starts at 1, in the hands of the member that asks.
    let mut plan = Plan::standing(kind, 1).batch(6).ordered(2);
    for id in 2..=6 {
      plan = plan.acts(id, &[Act::Emit]);
    }
    plan = plan.acts(1, &[Act::Emit, Act::Forget]);
    let mut sim = Sim::new(plan);
    sim.launch();
    sim.hold(MemberIndex::new(0));
    for id in 1..=6 {
      sim.send(Priority::Batch, id);
    }
    sim.release(MemberIndex::new(0));
    sim.settle();
    assert_eq!(sent_ids(&sim), [1, 2, 3, 4, 5, 6], "{kind:?}");
    end(&mut sim);
  });
}

#[test]
fn an_ordered_team_whose_member_retired_completes() {
  both(|kind| {
    // A's turn holds 1 and 2, and stands still in 1; B waits at the window with 3. 1 panics: A is
    // lost, and retires. Both are asked again, in nobody's hands: so B's door opens, and B, the one
    // member left, comes to take them.
    let mut plan = Plan::standing(kind, 2)
      .batch(2)
      .ordered(1)
      .acts(1, &[Act::Stall(Gate(1)), Act::Panic])
      .acts(2, &[Act::Emit])
      .acts(3, &[Act::Emit]);
    plan.restart_limit = 1;
    let mut sim = Sim::new(plan);
    sim.launch();
    let (a, b) = (MemberIndex::new(0), MemberIndex::new(1));
    sim.hold(a);
    sim.hold(b);
    sim.send(Priority::Batch, 1);
    sim.send(Priority::Batch, 2);
    sim.release(a);
    sim.settle();
    assert_eq!(sim.claims(a).in_hand(), 2, "{kind:?}");
    sim.release(b);
    sim.settle();
    sim.send(Priority::Batch, 3);
    sim.settle();
    assert_eq!(sim.claims(b).in_hand(), 1, "{kind:?}");
    assert_eq!(sim.outcome(3), None, "{kind:?}: 3 waits at the window");
    sim.open(Gate(1));
    sim.settle();
    sim.advance(secs(8));
    assert_eq!(sim.state(a), MemberState::Retired, "{kind:?}");
    assert_eq!(sim.outcome(3), Some(Ok(3)), "{kind:?}");
    assert!(
      matches!(sim.outcome(1), Some(Err(Unanswered::Blamed(_)))),
      "{kind:?}"
    );
    assert_eq!(sim.outcome(2), Some(Ok(2)), "{kind:?}");
    assert_eq!(sent_ids(&sim), [2, 3], "{kind:?}");
    let told: Vec<u64> = told_below(&sim).into_iter().map(|(id, _)| id).collect();
    assert_eq!(told, [1, 2, 3], "{kind:?}");
    end(&mut sim);
  });
}

#[test]
fn an_output_behind_a_fenced_member_leaves() {
  both(|kind| {
    let gate = Gate(1);
    let mut plan = Plan::standing(kind, 3)
      .batch(1)
      .ordered(4)
      .acts(1, &[Act::Stall(gate)])
      .acts(2, &[Act::Emit]);
    plan.stall_timeout = secs(3);
    let mut sim = Sim::new(plan);
    sim.launch();
    sim.send(Priority::Batch, 1);
    sim.settle();
    sim.send(Priority::Batch, 2);
    sim.settle();
    assert_eq!(sim.outcome(2), Some(Ok(2)), "{kind:?}");
    assert!(sent_ids(&sim).is_empty(), "{kind:?}: 2 waits behind 1");
    sim.advance(secs(5));
    assert!(sim.outcome(1).is_some(), "{kind:?}");
    assert_eq!(sent_ids(&sim), [2], "{kind:?}");
    sim.open(gate);
    sim.settle();
    end(&mut sim);
  });
}

#[test]
fn an_ordered_member_frozen_at_the_window_leaves_nothing_behind() {
  both(|kind| {
    let gate = Gate(1);
    let hangs = Gate(2);
    let mut plan = Plan::standing(kind, 3)
      .batch(2)
      .ordered(1)
      .acts(1, &[Act::Stall(gate)])
      .acts(2, &[Act::Stall(hangs)])
      .acts(3, &[Act::Emit])
      .acts(4, &[Act::Emit]);
    plan.stall_timeout = secs(5);
    let mut sim = Sim::new(plan);
    sim.launch();
    let members: Vec<MemberIndex> = (0..3).map(MemberIndex::new).collect();
    // A takes 1 and 2, and stands in 1.
    for &index in &members[1..] {
      sim.hold(index);
    }
    sim.hold(members[0]);
    sim.send(Priority::Batch, 1);
    sim.send(Priority::Batch, 2);
    sim.release(members[0]);
    sim.settle();
    assert_eq!(sim.claims(members[0]).in_hand(), 2, "{kind:?}");
    // B takes 3, and waits at the window: 1 is A's.
    sim.release(members[1]);
    sim.release(members[2]);
    sim.settle();
    sim.send(Priority::Batch, 3);
    sim.settle();
    let b = members
      .iter()
      .copied()
      .skip(1)
      .find(|&index| sim.claims(index).in_hand() == 1)
      .expect("another member took 3");
    // A answers 1, which wakes B, and B never runs again; A hangs in 2.
    sim.freeze(b);
    sim.open(gate);
    sim.settle();
    sim.send(Priority::Batch, 4);
    sim.settle();
    sim.advance(secs(9));
    for id in 1..=4 {
      assert!(sim.outcome(id).is_some(), "{kind:?}: item {id}");
    }
    sim.open(hangs);
    sim.settle();
    sim.end_input();
    sim.advance(secs(20));
    sim.finished();
    let told: Vec<u64> = told_below(&sim).into_iter().map(|(id, _)| id).collect();
    assert_eq!(told, [1, 2, 3, 4], "{kind:?}");
  });
}

#[test]
fn a_ready_output_at_the_end_of_a_graceful_stop_leaves() {
  both(|kind| {
    let mut plan = Plan::standing(kind, 2)
      .batch(1)
      .ordered(4)
      .acts(5, &[Act::Stall(Gate(1)), Act::Panic])
      .acts(6, &[Act::Emit]);
    plan.stall_timeout = secs(30);
    let mut sim = Sim::new(plan);
    sim.launch();
    sim.send(Priority::Batch, 5);
    sim.settle();
    sim.send(Priority::Batch, 6);
    sim.settle();
    assert_eq!(sim.outcome(6), Some(Ok(6)), "{kind:?}");
    assert!(sent_ids(&sim).is_empty(), "{kind:?}");
    sim.end_input();
    sim.advance(secs(2));
    assert!(!sim.below().ended(), "{kind:?}");
    sim.open(Gate(1));
    sim.settle();
    sim.advance(secs(6));
    assert!(
      matches!(sim.outcome(5), Some(Err(Unanswered::Blamed(_)))),
      "{kind:?}"
    );
    sim.finished();
    assert_eq!(sent_ids(&sim), [6], "{kind:?}");
    assert!(sim.below().ended(), "{kind:?}");
  });
}

#[test]
fn an_idle_ordered_team_leaves_nothing_behind_an_unwind() {
  both(|kind| {
    // 1 is held back, so that both outputs of 2 leave in the flush behind 1's answer, the last poll
    // that anybody makes.
    let plan = Plan::standing(kind, 2)
      .batch(1)
      .ordered(4)
      .acts(1, &[Act::Stall(Gate(1))])
      .acts(2, &[Act::Emit, Act::Emit]);
    let mut sim = Sim::new(plan);
    sim.launch();
    sim.send(Priority::Batch, 1);
    sim.settle();
    sim.send(Priority::Batch, 2);
    sim.settle();
    sim.below().panic_next_ready();
    sim.open(Gate(1));
    sim.settle();
    let sent: Vec<Out> = sim.below().sent().into_iter().map(|(_, out)| out).collect();
    assert_eq!(sent, [(2, 1)], "{kind:?}");
    assert_eq!(
      told_below(&sim),
      [(1, Fate::Whole), (2, LOST_BELOW)],
      "{kind:?}"
    );
    assert_eq!(flush_panics(&sim), 1, "{kind:?}");
    assert_eq!(sim.outcome(2), Some(Ok(2)), "{kind:?}");
    end(&mut sim);
  });
}

#[test]
fn a_lane_at_its_panic_limit_stops_no_other() {
  both(|kind| {
    let mut plan = Plan::standing(kind, 1).batch(1).ordered(4);
    plan.panic_limit = core::num::NonZeroU32::new(1);
    for id in 1..=6 {
      plan = plan.acts(id, &[Act::Emit]);
    }
    let mut sim = Sim::new(plan);
    sim.launch();
    sim.below().panic_next_ready();
    let items = [
      (Priority::Interactive, 1),
      (Priority::Batch, 2),
      (Priority::Interactive, 3),
      (Priority::Batch, 4),
      (Priority::Interactive, 5),
      (Priority::Batch, 6),
    ];
    for (lane, id) in items {
      sim.send(lane, id);
      sim.settle();
    }
    assert_eq!(sent_ids(&sim), [2, 4, 6], "{kind:?}");
    assert_eq!(sim.outcome(1), Some(Ok(1)), "{kind:?}");
    for id in [3, 5] {
      assert_eq!(
        sim.outcome(id),
        Some(Err(Unanswered::Displaced(Displacement::Undelivered))),
        "{kind:?}: item {id}"
      );
    }
    assert_eq!(told_below(&sim).len(), 6, "{kind:?}");
    end(&mut sim);
  });
}

#[test]
fn an_answer_in_the_middle_of_a_turn_lets_a_later_output_go() {
  both(|kind| {
    // A's turn holds 1, and 2 of the other lane, in which it stands still; B's 3 waits behind 1.
    let (first, second) = (Gate(1), Gate(2));
    let plan = Plan::standing(kind, 2)
      .batch(2)
      .ordered(4)
      .acts(1, &[Act::Stall(first)])
      .acts(2, &[Act::Stall(second)])
      .acts(3, &[Act::Emit]);
    let mut sim = Sim::new(plan);
    sim.launch();
    let (a, b) = (MemberIndex::new(0), MemberIndex::new(1));
    sim.hold(a);
    sim.hold(b);
    sim.send(Priority::Interactive, 1);
    sim.send(Priority::Batch, 2);
    sim.release(a);
    sim.settle();
    assert_eq!(sim.claims(a).in_hand(), 2, "{kind:?}");
    sim.release(b);
    sim.settle();
    sim.send(Priority::Interactive, 3);
    sim.settle();
    assert_eq!(sim.outcome(3), Some(Ok(3)), "{kind:?}");
    assert!(sent_ids(&sim).is_empty(), "{kind:?}: 3 waits behind 1");
    sim.open(first);
    sim.settle();
    assert_eq!(sim.outcome(1), Some(Ok(1)), "{kind:?}");
    assert_eq!(sim.outcome(2), None, "{kind:?}: the turn goes on");
    assert_eq!(sent_ids(&sim), [3], "{kind:?}: behind 1's answer");
    sim.open(second);
    sim.settle();
    end(&mut sim);
  });
}

#[test]
fn p32_c_a_unit_granted_to_a_lane_whose_flush_is_left_unpolled_is_used() {
  both(|kind| {
    let (x, gate) = (1, Gate(1));
    let plan = Plan::standing(kind, 1)
      .batch(1)
      .room(0)
      .ordered(2)
      .acts(x, &[Act::PollEmit, Act::Await(gate)]);
    let mut sim = Sim::new(plan);
    sim.launch();
    sim.send(Priority::Batch, x);
    sim.settle();
    // The member is woken by the grant, polls its own future alone, and waits in it.
    sim.advance(millis(500));
    sim.below().widen(1);
    sim.settle();
    assert_eq!(sim.below().idle_grants().len(), 1, "{kind:?}");
    assert!(sent_ids(&sim).is_empty(), "{kind:?}");
    sim.advance(secs(3));
    assert!(sim.below().idle_grants().is_empty(), "{kind:?}");
    assert_eq!(sent_ids(&sim), [x], "{kind:?}");
    assert_eq!(sim.outcome(x), None, "{kind:?}: the body waits on");
    sim.open(gate);
    sim.settle();
    end(&mut sim);
  });
}

/// The same where the body let go of its door: in the poll that polled it, before the grant; and in
/// a later one, after it. The body waits on, and polls no flush again.
#[test]
fn p32_c_a_unit_granted_to_a_lane_whose_emit_was_let_go_is_used() {
  let (x, first, gate) = (1, Gate(1), Gate(2));
  let before = [Act::PollEmit, Act::LetGo, Act::Await(gate)];
  let after = [
    Act::PollEmit,
    Act::Await(first),
    Act::LetGo,
    Act::Await(gate),
  ];
  for acts in [&before[..], &after[..]] {
    let plan = Plan::standing(MemberKind::Task, 1)
      .batch(1)
      .room(0)
      .ordered(2)
      .acts(x, acts);
    let mut sim = Sim::new(plan);
    sim.launch();
    sim.send(Priority::Batch, x);
    sim.settle();
    sim.below().widen(1);
    sim.settle();
    let later = acts.contains(&Act::Await(first));
    assert_eq!(
      sim.below().idle_grants().len(),
      usize::from(later),
      "{acts:?}"
    );
    sim.open(first);
    sim.settle();
    assert!(sim.below().idle_grants().is_empty(), "{acts:?}");
    assert_eq!(sent_ids(&sim), [x], "{acts:?}");
    assert_eq!(sim.outcome(x), None, "{acts:?}: the body waits on");
    sim.open(gate);
    sim.settle();
    end(&mut sim);
  }
}

/// And where the body goes on to another door, which waits at the window of its own lane, behind an
/// item in the other member's hands. That door takes the place of the first one's waiter in the
/// member's cell, and its wait is the downstream's time: no pass and no timeout ends it.
#[test]
fn p32_c_a_unit_granted_to_a_lane_is_used_while_its_body_waits_at_another_window() {
  let (slow, sent, waits, gate) = (1, 2, 3, Gate(1));
  let plan = Plan::standing(MemberKind::Task, 2)
    .batch(2)
    .room(0)
    .ordered(1)
    .acts(slow, &[Act::Await(gate)])
    .acts(sent, &[Act::PollEmit, Act::LetGo, Act::Forget])
    .acts(waits, &[Act::Emit]);
  let mut sim = Sim::new(plan);
  sim.launch();
  sim.hold(MemberIndex::new(1));
  sim.send(Priority::Batch, slow);
  sim.settle();
  sim.hold(MemberIndex::new(0));
  sim.send(Priority::Interactive, sent);
  sim.send(Priority::Batch, waits);
  sim.release(MemberIndex::new(1));
  sim.settle();
  sim.release(MemberIndex::new(0));
  sim.settle();
  assert!(sent_ids(&sim).is_empty());
  sim.below().widen(1);
  sim.settle();
  assert!(sim.below().idle_grants().is_empty());
  assert_eq!(sent_ids(&sim), [sent]);
  assert_eq!(sim.outcome(slow), None, "it holds the window still");
  sim.below().widen(1);
  sim.open(gate);
  sim.settle();
  assert_eq!(sent_ids(&sim), [sent, waits]);
  end(&mut sim);
}

/// And where the member's clone goes, and the flush's place with it. The flush behind an answer is
/// polled on the member's own clone, with the flusher's waker, and finds no room for a later item's
/// output. In the same poll the body lets go of a door that waited at another lane's window: so the
/// member's clone is changed for a fresh one.
#[test]
fn p32_c_a_unit_granted_behind_a_changed_clone_is_used() {
  let (slow, next, first, waits, second) = (1, 2, 3, 4, 5);
  let (gate, answers, rests) = (Gate(1), Gate(2), Gate(3));
  let plan = Plan::standing(MemberKind::Task, 3)
    .batch(2)
    .room(0)
    .ordered(2)
    .acts(slow, &[Act::Await(gate)])
    .acts(first, &[Act::Await(answers)])
    .acts(waits, &[Act::PollEmit, Act::LetGo, Act::Await(rests)])
    .acts(second, &[Act::Emit]);
  let mut sim = Sim::new(plan);
  sim.launch();
  // A send wakes the member that has waited longest. Member 0 takes the batch lane's oldest item,
  // and keeps it; member 1 answers the next.
  let (b, a) = (MemberIndex::new(1), MemberIndex::new(2));
  sim.send(Priority::Batch, slow);
  sim.settle();
  sim.send(Priority::Batch, next);
  sim.settle();
  assert_eq!(sim.outcome(next), Some(Ok(next)));
  // One turn of member 2's has the interactive lane's oldest item, and the batch lane's third.
  sim.hold(a);
  sim.hold(b);
  sim.send(Priority::Interactive, first);
  sim.send(Priority::Batch, waits);
  sim.release(a);
  sim.settle();
  // Member 1's output for `second` rests in the order, behind `first`.
  sim.send(Priority::Interactive, second);
  sim.release(b);
  sim.settle();
  assert_eq!(sim.outcome(second), Some(Ok(second)));
  assert!(told_below(&sim).is_empty());
  sim.open(answers);
  sim.settle();
  assert_eq!(sim.outcome(first), Some(Ok(first)));
  assert_eq!(told_below(&sim), [(first, Fate::Whole)]);
  assert!(sent_ids(&sim).is_empty());
  sim.below().widen(1);
  sim.settle();
  assert!(sim.below().idle_grants().is_empty());
  assert_eq!(sent_ids(&sim), [second]);
  assert_eq!(sim.outcome(waits), None, "its body waits on");
  sim.open(rests);
  sim.open(gate);
  sim.settle();
  end(&mut sim);
}

#[test]
fn ordered_p32_one_member_frozen_at_each_instant_of_a_short_run() {
  let item = |acts| DrawnItem {
    period: 2,
    lane: Priority::Interactive,
    acts,
    let_go: false,
    fingerprint: 0,
  };
  let mut red = Vec::new();
  // Under Miri, a slice of the same enumeration: one kind, one instant.
  let kinds: &[MemberKind] = if cfg!(miri) {
    &[MemberKind::Task]
  } else {
    &[MemberKind::Thread, MemberKind::Task]
  };
  let counts = if cfg!(miri) { 10..=10 } else { 1..=120 };
  for &kind in kinds {
    for count in counts.clone() {
      let drawn = Drawn {
        kind,
        width: 1,
        batch: 1,
        room: 1,
        items: vec![item(2), item(1)],
        end: DrawnEnd::Input,
        seed: 11841786697410640200,
        window: Some(1),
      };
      let run = catch_unwind(AssertUnwindSafe(|| {
        drawn_run(&drawn, Some((MemberIndex::new(0), count)));
      }));
      if run.is_err() {
        red.push((kind, count));
      }
    }
  }
  assert!(red.is_empty(), "{} runs are red: {red:?}", red.len());
}

#[test]
fn ordered_p32_one_member_frozen_at_each_instant_of_a_run() {
  let mut red = Vec::new();
  // Under Miri, a slice of the same enumeration: one kind, one window, one member, one instant.
  let kinds: &[MemberKind] = if cfg!(miri) {
    &[MemberKind::Task]
  } else {
    &[MemberKind::Thread, MemberKind::Task]
  };
  let windows = if cfg!(miri) { 1..=1 } else { 1..=2 };
  let members = if cfg!(miri) { 1 } else { 3 };
  let counts = if cfg!(miri) { 60..=60 } else { 1..=120 };
  for &kind in kinds {
    for window in windows.clone() {
      for member in (0..members).map(MemberIndex::new) {
        for count in counts.clone() {
          let run = catch_unwind(AssertUnwindSafe(|| {
            reference_run_of(
              reference(kind).ordered(window),
              kind,
              Freeze::After(member, count),
            );
          }));
          if run.is_err() {
            red.push((kind, window, member, count));
          }
        }
      }
    }
  }
  assert!(red.is_empty(), "{} runs are red: {red:?}", red.len());
}

#[test]
fn build_timeout_rebuilds_and_reports_loss() {
  both(|kind| {
    let stall_gate = Gate(1);
    let mut plan = Plan::standing(kind, 2)
      .batch(1)
      .acts(1, &[Act::Lose])
      .build(0, 1, BuildAct::Stall(stall_gate));
    plan.build_timeout = Limit::After(secs(3));
    plan.backoff = secs(1);
    let mut sim = Sim::new(plan);
    sim.launch();

    let m0 = MemberIndex::new(0);
    let m1 = MemberIndex::new(1);
    sim.hold(m1);
    sim.send(Priority::Batch, 1);
    sim.advance(Duration::ZERO);

    // Gen 0 declared a fatal loss; gen 1 spawned at Moment(0) and is stalled inside build.
    assert!(losses(&sim).iter().any(|(_, r)| {
      r.loss().member() == Member::new(m0, Generation::new(0))
        && r.loss().kind() == LossKind::Declared
    }));

    // Advance past build_timeout (3s) so gen 1 is fenced as BuildTimedOut.
    sim.advance(secs(4));
    assert!(
      losses(&sim).iter().any(|(_, r)| {
        r.loss().member() == Member::new(m0, Generation::new(1))
          && r.loss().kind() == LossKind::BuildTimedOut
      }),
      "{kind:?}: expected BuildTimedOut loss, got {:?}",
      losses(&sim)
    );
    if kind == MemberKind::Thread {
      assert!(sim.events().iter().any(|(_, e)| {
        matches!(e, Event::OutOfService(s) if s.member() == Member::new(m0, Generation::new(1)))
      }));
    }
    sim.open(stall_gate);
    sim.settle();

    // Let backoff expire so m0 rebuilds gen 2 and serves a fresh item.
    sim.advance(secs(8));
    assert!(sim.events().iter().any(|(_, e)| {
      matches!(e, Event::Built(b) if b.member() == Member::new(m0, Generation::new(2)))
    }));
    sim.send(Priority::Batch, 2);
    sim.settle();
    assert_eq!(sim.outcome(2), Some(Ok(2)));
    sim.release(m1);
    end(&mut sim);
  });
}

#[test]
fn build_panic_on_rebuild_retires_and_poisons_the_team() {
  both(|kind| {
    let mut plan = Plan::standing(kind, 2)
      .batch(1)
      .acts(1, &[Act::Lose])
      .acts(2, &[Act::Lose])
      .build(0, 1, BuildAct::Panic);
    plan.backoff = secs(5);
    let mut sim = Sim::new(plan);
    sim.launch();

    let m0 = MemberIndex::new(0);
    let m1 = MemberIndex::new(1);
    sim.hold(m1);
    sim.send(Priority::Batch, 1);
    sim.advance(Duration::ZERO);

    // Gen 0 lost state; gen 1 panicked during build, retiring m0 as Panicked and poisoning builds.
    assert!(sim.events().iter().any(|(_, e)| {
      matches!(
        e,
        Event::Retired(r)
          if r.member() == Member::new(m0, Generation::new(1))
            && matches!(r.cause(), RetirementCause::Panicked(_))
      )
    }));

    // Release m1: m1 takes suspect item 1, loses state, and retires as Poisoned.
    sim.release(m1);
    sim.settle();
    assert!(sim.events().iter().any(|(_, e)| {
      matches!(
        e,
        Event::Retired(r)
          if r.member() == Member::new(m1, Generation::new(0))
            && *r.cause() == RetirementCause::Poisoned
      )
    }));
    assert!(sim.events().iter().any(|(_, e)| {
      matches!(
        e,
        Event::Died(d)
          if matches!(d.cause(), DeathCause::Retired(r) if *r.cause() == RetirementCause::Poisoned)
      )
    }));

    end(&mut sim);
  });
}

#[test]
fn rebuild_with_no_thread_reports_unspawned_loss() {
  let mut plan = Plan::standing(MemberKind::Thread, 1)
    .batch(1)
    .acts(1, &[Act::Lose])
    .build(0, 1, BuildAct::NoThread);
  plan.backoff = secs(1);
  let mut sim = Sim::new(plan);
  sim.launch();

  let m0 = MemberIndex::new(0);
  sim.send(Priority::Batch, 1);
  sim.advance(Duration::ZERO);

  assert!(
    losses(&sim).iter().any(|(_, r)| {
      r.loss().member() == Member::new(m0, Generation::new(1))
        && r.loss().kind() == LossKind::Unspawned
    }),
    "expected LossKind::Unspawned on gen 1, got {:?}",
    losses(&sim)
  );

  // After backoff, gen 2 spawns, builds, and serves a fresh item.
  sim.advance(secs(3));
  assert!(sim.events().iter().any(|(_, e)| {
    matches!(e, Event::Built(b) if b.member() == Member::new(m0, Generation::new(2)))
  }));
  sim.send(Priority::Batch, 2);
  sim.settle();
  assert_eq!(sim.outcome(2), Some(Ok(2)));
  end(&mut sim);
}
