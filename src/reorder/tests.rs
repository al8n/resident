use core::{
  convert::Infallible,
  num::{NonZeroU32, NonZeroUsize},
  task::{Context, Poll},
};

use super::*;
use crate::{
  Build, DownstreamClosed, Event, Fault, Member, Observer, Parts, Priority, Staffed, Turn, Unbuilt,
  Work,
  fixtures::{Below, Edge as Node, Item, Log, Ticket},
  pooled,
  runtime::RuntimeLite,
};

const WINDOW: NonZeroUsize = NonZeroUsize::new(8).unwrap();

#[derive(Clone, Copy, Debug)]
struct FrameId(#[expect(dead_code, reason = "an origin that nobody reads")] u64);
struct Frame;

#[derive(Clone)]
struct One;
impl Downstream<FrameId, Frame> for One {
  fn poll_ready(
    &mut self,
    _: &mut Context<'_>,
    _: Parent<'_, FrameId>,
  ) -> Poll<Result<(), DownstreamClosed<()>>> {
    Poll::Ready(Ok(()))
  }
  fn send(&mut self, _: Parent<'_, FrameId>, _: Frame) -> Result<(), DownstreamClosed<Frame>> {
    Ok(())
  }
}

#[derive(Clone)]
struct Any;
impl<Origin> Downstream<Origin, Frame> for Any {
  fn poll_ready(
    &mut self,
    _: &mut Context<'_>,
    _: Parent<'_, Origin>,
  ) -> Poll<Result<(), DownstreamClosed<()>>> {
    Poll::Ready(Ok(()))
  }
  fn send(&mut self, _: Parent<'_, Origin>, _: Frame) -> Result<(), DownstreamClosed<Frame>> {
    Ok(())
  }
}

struct Maker;
struct Making;
impl Build for Maker {
  type State = Making;
  type Error = Infallible;
  fn build(&self, _: Member) -> Result<Making, Unbuilt<Infallible>> {
    Ok(Making)
  }
}
impl Work for Making {
  type Item = Item;
  type Output = Frame;
  type Answer = u64;
  type Fault = &'static str;
  type Stream = ();
  fn work(&mut self, _: &mut (), turn: &mut Turn<'_, Self>) -> Result<(), Fault<&'static str>> {
    let _ = turn.emit(0, Frame);
    Ok(())
  }
}
struct Nobody;
impl Observer for Nobody {
  fn observe(&self, _: &Event) {}
}

/// The second example of `new`'s doc: the launch fixes the origin, which is the claim's.
#[expect(dead_code, reason = "it is compiled, and never run")]
async fn a_launch_fixes_the_origin<R: RuntimeLite>(
  runtime: R,
  resolved: pooled::Resolved<Priority>,
) {
  let ordered = Reorder::new(WINDOW, Any);
  let launched: Result<Staffed<pooled::Producer<Item, Ticket, Priority>>, _> =
    pooled::threads(runtime, resolved, Parts::new(Maker, ordered, Nobody)).await;
  drop(launched);
}

#[test]
fn the_three_examples_infer_what_they_leave_out() {
  let ordered = Reorder::new(WINDOW, One);
  assert_eq!(
    format!("{ordered:?}"),
    "Reorder { window: 8, panic_limit: None, .. }"
  );
  let alone = Reorder::<_, FrameId, _>::new(WINDOW, Any).with_panic_limit(NonZeroU32::new(3));
  assert_eq!(
    format!("{alone:?}"),
    "Reorder { window: 8, panic_limit: Some(3), .. }"
  );
}

#[test]
fn it_is_send_and_clone_as_its_inner_is() {
  const fn is<T: Clone + Send + 'static>(_: &T) {}
  let log = Log::default();
  let below = Below::<u64>::new(1, &log);
  let ordered: Reorder<Node<u64>, u64, u64> = Reorder::new(WINDOW, below.edge());
  is(&ordered);
}

/// Item `origin`, at `ordinal` of lane `lane`, in the turn of member 0; in a stream where
/// `streamed`.
fn told(origin: &u64, lane: usize, ordinal: u64, streamed: bool) -> Parent<'_, u64> {
  let at = crate::entry::Position {
    lane,
    ordinal,
    last: false,
    streamed,
  };
  let by = Member::new(crate::MemberIndex::new(0), crate::Generation::new(0));
  Parent::filed(origin, at, Some(by))
}

fn cx() -> Context<'static> {
  Context::from_waker(core::task::Waker::noop())
}

/// One output, through all its doors: whether it went.
fn emit(edge: &mut impl Downstream<u64, u64>, parent: Parent<'_, u64>, output: u64) -> bool {
  match edge.poll_ready(&mut cx(), parent) {
    Poll::Ready(Ok(())) => edge.send(parent, output).is_ok(),
    Poll::Ready(Err(_)) | Poll::Pending => false,
  }
}

#[test]
fn begun_and_requeued_go_below_at_once() {
  let log = Log::default();
  let below = Below::<u64>::new(4, &log);
  let mut ordered = Reorder::new(WINDOW, below.edge());
  // Item 0 is told nothing yet: nothing of item 1 but these two may pass it.
  ordered.begun(told(&10, 0, 1, false));
  assert_eq!(below.marks().len(), 1);
  ordered.requeued(told(&10, 0, 1, false));
  assert_eq!(below.marks().len(), 2);
  assert!(emit(&mut ordered, told(&10, 0, 1, false), 7));
  ordered.settled(told(&10, 0, 1, false), Fate::Whole);
  assert_eq!(ordered.poll_flush(&mut cx()), Poll::Ready(()));
  assert_eq!((below.sent().len(), below.marks().len()), (0, 2));
}

#[test]
fn the_limit_is_one_for_every_clone() {
  let log = Log::default();
  let below = Below::<u64>::new(4, &log);
  let mut one = Reorder::new(WINDOW, below.edge());
  let other = one.clone().with_panic_limit(NonZeroU32::new(1));
  let named = "Reorder { window: 8, panic_limit: Some(1), .. }";
  assert_eq!(format!("{one:?}"), named);
  assert_eq!(format!("{other:?}"), named);
  assert!(emit(&mut one, told(&10, 0, 0, false), 7));
  below.panic_next_ready();
  let flush = std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
    let _ = one.poll_flush(&mut cx());
  }));
  assert!(flush.is_err(), "the inner's panic goes on");
  // The lane is closed: its door says so, and a send hands its output back. The other lane is open.
  assert!(matches!(
    one.poll_ready(&mut cx(), told(&11, 0, 1, false)),
    Poll::Ready(Err(_))
  ));
  assert_eq!(
    one
      .send(told(&11, 0, 1, false), 8)
      .map_err(|closed| closed.0),
    Err(8)
  );
  assert!(emit(&mut one, told(&12, 1, 0, false), 9));
  assert_eq!(one.poll_flush(&mut cx()), Poll::Ready(()));
  let sent: Vec<u64> = below.sent().into_iter().map(|(_, output)| output).collect();
  assert_eq!(sent, [9]);
}

#[test]
fn a_tail_leaves_after_its_items_settled() {
  let log = Log::default();
  let below = Below::<u64>::new(4, &log);
  let mut ordered = Reorder::new(WINDOW, below.edge());
  let item = told(&10, 0, 0, false);
  assert!(emit(&mut ordered, item.after_the_last(), 8));
  assert_eq!(ordered.poll_flush(&mut cx()), Poll::Ready(()));
  assert!(below.sent().is_empty(), "its item is not settled yet");
  ordered.settled(item, Fate::Whole);
  assert_eq!(ordered.poll_flush(&mut cx()), Poll::Ready(()));
  assert_eq!((below.sent().len(), below.marks().len()), (1, 1));
}

/// Two streams of one lane, each of which counts from 0: what the node below is told, call by call.
fn two_streams(edge: &mut impl Downstream<u64, u64>, log: &Log) -> Vec<crate::fixtures::Entry> {
  let (a, b) = (told(&10, 0, 0, true), told(&20, 0, 0, true));
  edge.begun(b);
  assert!(emit(edge, b, 21), "the second stream's first item goes");
  edge.settled(b, Fate::Whole);
  edge.begun(a);
  assert!(emit(edge, a, 11));
  edge.requeued(a);
  edge.settled(a, Fate::Whole);
  edge.ended(a, Fate::Whole);
  edge.ended(b, Fate::Whole);
  assert_eq!(edge.poll_flush(&mut cx()), Poll::Ready(()));
  log.entries()
}

#[test]
fn a_stream_goes_past_the_order() {
  let (plain, ordered) = (Log::default(), Log::default());
  let (bare, below) = (Below::<u64>::new(4, &plain), Below::<u64>::new(4, &ordered));
  let mut over = Reorder::new(WINDOW, below.edge());
  let expected = two_streams(&mut bare.edge(), &plain);
  assert_eq!(two_streams(&mut over, &ordered), expected);
  let lanes = over.lanes();
  assert_eq!(lanes.upgrade().map(|lanes| lanes.inners()), Some(0));
}
