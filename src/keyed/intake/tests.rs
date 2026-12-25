use core::task::Waker;

use super::*;
use crate::{
  fixtures::{
    keyed::{KeyedStream, Rig, TakesOf, answers, of},
    table::{A, B, at},
  },
  keyed::Movable,
  ways::Ways as _,
};

/// The key of the law's stream.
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
