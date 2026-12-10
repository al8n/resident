use core::time::Duration;
use std::sync::Arc;

use fairlane::Moment;
use smol_bytes::Utf8Bytes;

use super::{
  Sim,
  plan::{Act, FAIL, PANIC, Plan},
};
use crate::{
  Displacement, Event, Generation, Loss, LossKind, LossReport, Member, Priority, Unanswered,
  fixtures::LABEL, member::Mark, supervisor::MemberKind,
};

const SECOND: Duration = Duration::from_secs(1);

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
