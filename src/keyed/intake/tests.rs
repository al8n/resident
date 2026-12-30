use core::{
  cell::{Cell, RefCell},
  task::Waker,
};
use std::{hash::BuildHasher as _, rc::Rc};

use super::*;
use crate::{
  OutcomeKind, Stopping,
  after::{After, Wakes},
  between::Straight,
  fact::Fact,
  fixtures::{
    DropsWith, keyed::KeyedStream, keyed::PipelinedRig, keyed::Rig, keyed::Runner, keyed::Takes,
    keyed::TakesOf, keyed::Window, keyed::answers, keyed::behind_a_look, keyed::lookup, keyed::of,
    keyed::send, table::A, table::B, table::at,
  },
  keyed::Movable,
  member::{End, TAKES_PER_POLL},
  streams::Deferred,
  ways::Ways as _,
};

std::thread_local! {
  /// A law's hook, which the next take of this thread runs between its check-out and its pop.
  static BEHIND_A_CHECK_OUT: RefCell<Option<Box<dyn FnOnce()>>> = const { RefCell::new(None) };
}

/// Runs the law's hook, where one is set on this thread.
pub(super) fn checked_out() {
  if let Some(hook) = BEHIND_A_CHECK_OUT.with(|hook| hook.borrow_mut().take()) {
    hook();
  }
}

/// The key of the laws' stream.
const K: u8 = 1;

/// The item that `tail` is filed under, and its place in its stream.
fn names(tail: &Held<Filed<u64>>) -> Option<(u64, u64)> {
  tail.get().map(|filed| {
    let parent = filed.parent();
    (*parent.origin(), parent.ordinal())
  })
}

/// The same, of what rests with `stream`.
fn at_rest(stream: &KeyedStream<Movable>) -> Option<(u64, u64)> {
  stream.reads_its_state(|rested| rested.and_then(|rested| names(&rested.tail)))
}

#[test]
fn a_state_rests_with_its_tail() {
  let mut rig = Rig::<Movable>::new();
  let (_, mut a) = rig.member(A);
  let (_place, _b) = rig.member(B);
  let (stream, _) = rig.item(of(K).on(A), 10);
  assert!(a.run(answers).is_none());
  assert_eq!(at_rest(&stream), Some((10, 0)));

  // The stream goes to B, with its state, and with what its first item was filed under.
  rig.item(of(K), 11);
  rig.drive(|way, acts| way.pass_over(&(), A, acts));
  let mut intake = TakesOf::<Movable>::over(KeyedSeed {
    me: B,
    table: Arc::clone(&rig.table),
  });
  let mut caught = Vec::new();
  let took = intake.poll_take(&mut Context::from_waker(Waker::noop()), &mut caught);
  assert!(matches!(took, Poll::Ready(Took::Work)));
  assert_eq!(names(&intake.tail), Some((10, 0)));
  assert_eq!(at_rest(&stream), None);

  // Its turn worked the second item.
  intake.worked(Filed::new(11, at(1, false)), &mut caught);
  rig.drive(|_, acts| intake.boundary(None, acts));
  assert_eq!(at_rest(&stream), Some((11, 1)));
  assert!(caught.is_empty() && rig.caught.is_empty());
}

/// Another thread gives the stream up, closes its queue, and has drained the item that this member
/// checked out, by the time this member takes: what it finds is the item behind it, which goes the
/// way of every item that the close drained.
#[test]
fn an_item_behind_the_one_checked_out_is_worked_by_nobody() {
  let mut rig = Rig::<Movable>::new();
  let (_place, _a) = rig.member(A);
  let (stream, first) = rig.item(of(K).on(A), 10);
  let (_, second) = rig.item(of(K), 11);
  let drained = Rc::new(RefCell::new(Vec::new()));
  let kept = Rc::new(RefCell::new(None));
  BEHIND_A_CHECK_OUT.with(|hook| {
    let (table, stream) = (Arc::clone(&rig.table), Arc::clone(&stream));
    let (drained, kept) = (Rc::clone(&drained), Rc::clone(&kept));
    *hook.borrow_mut() = Some(Box::new(move || {
      let key = Arc::new(K);
      let (deferred, _) = table.act(
        |streams| {
          let hash = streams.hasher().hash_one(&key);
          let (found, deferred) = streams.give_up(&key, hash, None);
          assert!(found);
          (deferred, Deferred::default())
        },
        Fates::Late,
        &mut Vec::new(),
      );
      let [crate::streams::Action::Close { outcome, state, .. }] = &deferred.actions[..] else {
        panic!("the stream closes, and no other stands behind it");
      };
      let mut caught = Vec::new();
      let (rests, wakes) = stream.close_with(outcome.clone(), *state);
      assert!(rests.is_none());
      wakes.wake(&mut caught);
      stream.queue().close(&mut caught);
      stream.queue().pop(&mut drained.borrow_mut(), &mut caught);
      assert!(caught.is_empty());
      *kept.borrow_mut() = Some(deferred);
    }));
  });

  let mut intake = TakesOf::<Movable>::over(KeyedSeed {
    me: A,
    table: Arc::clone(&rig.table),
  });
  let mut caught = Vec::new();
  let took = intake.poll_take(&mut Context::from_waker(Waker::noop()), &mut caught);
  // It has the closed stream's state, or none, to let go, and no item.
  assert!(matches!(took, Poll::Ready(Took::State)), "{took:?}");
  assert_eq!(intake.taken(), 0);
  assert_eq!(rig.lends.waiting(), 1);
  assert!(caught.is_empty());

  // The other thread goes on: the item that it drained, and the rest of its close.
  let received = drained.borrow_mut().pop().expect("the first item came out");
  let mut after = After::default();
  let (item, wakes) = (open_from(&stream, received), Wakes::none());
  rig
    .table
    .hand_over(&stream, item, wakes, &mut after, &mut caught);
  let deferred = kept.borrow_mut().take().expect("its hook ran");
  let ((), rest) = rig.table.act(|_| ((), deferred), Fates::Late, &mut caught);
  after.join(rest);
  after.let_go(&mut caught);
  rig.drive(|_, acts| intake.boundary(None, acts));
  drop(rig.round());
  for stub in [first, second] {
    let outcome = stub
      .outcome()
      .map(|outcome| outcome.map_err(|why| why.kind()));
    assert_eq!(outcome, Some(Err(OutcomeKind::Displaced)));
  }
  assert!(caught.is_empty() && rig.caught.is_empty());
  rig.table.audit();
}

/// How often a member looks at the lists whose every pick is gone by the time it checks it out,
/// where its stop is raised behind its 40th look: `run` runs its loop until it parks, or ends.
macro_rules! looks_of_a_churned_member {
  ($rig:expr, $between:ty, $run:expr) => {{
    let mut rig = $rig;
    let (place, mut member) = rig.member(A);
    // Each stream ends with its one item, so that its key's next stream opens once it is given up.
    let asks = of(K).ending();
    rig.item(asks, 0);
    let looks = Rc::new(Cell::new(0_u64));
    behind_a_look({
      let (table, log, looks) = (Arc::clone(&rig.table), rig.log.clone(), Rc::clone(&looks));
      move || {
        looks.set(looks.get() + 1);
        if looks.get() == 40 {
          place.words().stop().raise(&mut Vec::new());
        }
        // It ends by itself, so that a member that never looks at its stop fails, and hangs nothing.
        if looks.get() < 1000 {
          assert!(table.give_up(&Arc::new(K), None, &mut Vec::new()));
          let stream =
            lookup::<Movable, $between>(&table, asks).expect("the key's next stream opens");
          send::<Movable, $between>(&stream, asks, looks.get(), &log);
        }
      }
    });
    let end = $run(&mut member);
    assert!(
      matches!(
        end,
        Some(End::Stated(Fact::Exited {
          stopping: Stopping::Aborting,
          ..
        }))
      ),
      "{end:?}"
    );
    looks.get()
  }};
}

/// A member may pick one stream after another that is gone before it checks it out: it reads its
/// stop, and lets its thread go, as often as one whose takes bring it work.
#[test]
fn a_member_whose_picks_are_gone_reads_its_stop() {
  let most = 40 + u64::try_from(TAKES_PER_POLL).expect("a small count");
  let keyed = looks_of_a_churned_member!(Rig::<Movable>::new(), Straight, |member: &mut Runner<
    TakesOf<Movable>,
  >| member.run(answers));
  assert!((40..=most).contains(&keyed), "{keyed}");
  let pipelined = looks_of_a_churned_member!(
    PipelinedRig::<Movable>::ahead(1),
    Window,
    |member: &mut Runner<Takes<Movable>>| member
      .run(|_| Ok(DropsWith::new(|| {})), |call, _| answers(call))
  );
  assert!((40..=most).contains(&pipelined), "{pipelined}");
}
