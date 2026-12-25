use super::*;
use crate::entry::Position;

/// One poll of `edge`'s `poll_ready`, with `waker`, for the item 7 at the batch lane's ordinal 0.
fn ready(edge: &mut Edge<u64>, waker: &Waker) -> Poll<Result<(), DownstreamClosed<()>>> {
  edge.poll_ready(
    &mut Context::from_waker(waker),
    Parent::filed(&7, Position::in_lane(1, 0), None),
  )
}

/// How often each of `counters` was woken, in order.
fn wakes(counters: &[(Arc<Counter>, Waker)]) -> Vec<usize> {
  counters
    .iter()
    .map(|(counter, _)| counter.wakes())
    .collect()
}

#[test]
fn the_node_below_grants_its_units_in_the_order_of_its_line() {
  let below = Below::<u64>::new(0, &Log::default());
  let mut edges = [below.edge(), below.edge(), below.edge()];
  let counters: Vec<_> = (0..3).map(|_| Counter::waker()).collect();
  for (edge, (_, waker)) in edges.iter_mut().zip(&counters) {
    assert!(ready(edge, waker).is_pending());
  }
  assert_eq!(below.permits(), 3);

  below.widen(1);
  assert_eq!(wakes(&counters), [1, 0, 0]);
  assert_eq!(below.idle_grants(), [0]);
  below.widen(1);
  assert_eq!(wakes(&counters), [1, 1, 0]);
  assert_eq!(below.idle_grants(), [0, 1]);

  // A grant is idle until its edge polls again.
  assert!(matches!(
    ready(&mut edges[0], &counters[0].1),
    Poll::Ready(Ok(()))
  ));
  assert_eq!(below.idle_grants(), [1]);
  assert!(ready(&mut edges[2], &counters[2].1).is_pending());
}

#[test]
fn an_edge_that_is_dropped_gives_back_its_permit_its_place_and_its_unit() {
  let below = Below::<u64>::new(1, &Log::default());
  let (first_wakes, first) = Counter::waker();
  let (second_wakes, second) = Counter::waker();
  let (third_wakes, third) = Counter::waker();

  let mut holder = below.edge();
  assert!(matches!(ready(&mut holder, &first), Poll::Ready(Ok(()))));
  let mut leaver = below.edge();
  assert!(ready(&mut leaver, &second).is_pending());
  let mut waiter = below.edge();
  assert!(ready(&mut waiter, &third).is_pending());
  assert_eq!(below.permits(), 3);

  // The edge that leaves the line gives back its place: the unit passes it by.
  drop(leaver);
  assert_eq!(below.permits(), 2);
  drop(holder);
  assert_eq!(below.permits(), 1);
  assert_eq!(first_wakes.wakes(), 0);
  assert_eq!(second_wakes.wakes(), 0);
  assert_eq!(third_wakes.wakes(), 1);
  assert_eq!(below.idle_grants().len(), 1);

  // A unit granted to an edge that is dropped goes back to the room.
  drop(waiter);
  assert_eq!(below.permits(), 0);
  assert!(below.idle_grants().is_empty());
  let mut next = below.edge();
  assert!(matches!(
    ready(&mut next, Waker::noop()),
    Poll::Ready(Ok(()))
  ));
}

#[test]
fn ended_holds_only_once_an_edge_was_made_and_none_lives() {
  let below = Below::<u64>::new(1, &Log::default());
  assert!(!below.ended());
  let edge = below.edge();
  let clone = edge.clone();
  assert_eq!(below.clones(), 2);
  drop(edge);
  assert!(!below.ended());
  drop(clone);
  assert_eq!(below.clones(), 0);
  assert!(below.ended());
}
