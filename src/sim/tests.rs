use core::time::Duration;
use std::sync::Arc;

use fairlane::Moment;
use smol_bytes::Utf8Bytes;

use super::{
  Sim,
  member::At,
  plan::{Act, DropAct, FAIL, Gate, PANIC, Plan},
};
use crate::{
  Displacement, Event, Generation, Loss, LossKind, LossReport, Member, MemberIndex, MemberState,
  Priority, RetirementCause, ShutdownReport, Stall, Stopping, Unanswered, cell::Taken,
  fixtures::LABEL, member::Mark, supervisor::MemberKind,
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
    assert_eq!(marks_of(&sim, x), [Mark::Settled]);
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
    let asked_again = [Mark::Begun, Mark::Requeued, Mark::Begun, Mark::Settled];
    assert_eq!(marks_of(&sim, b), asked_again, "{kind:?}");
    assert_eq!(marks_of(&sim, c), asked_again, "{kind:?}");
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
  let Taken::Held((clone, _)) = sim.downstream(m).take() else {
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
