use core::{
  convert::Infallible,
  num::{NonZeroU32, NonZeroUsize},
  task::{Context, Poll, Waker},
};
use std::{
  sync::{Arc, Mutex},
  task::Wake,
};

use super::*;
use crate::{
  Build, DownstreamClosed, Event, Fault, Member, Observer, Parts, Priority, Staffed, Turn, Unbuilt,
  Work,
  fixtures::{Below, Counter, Edge as Node, Item, Log, Ticket},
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
  Parent::filed(origin, at, Some(member(0)))
}

/// Item `origin`, at `ordinal` of lane `lane`, in the turn of the member `by`, and in no stream.
fn told_by(by: u32, origin: &u64, lane: usize, ordinal: u64) -> Parent<'_, u64> {
  let at = crate::entry::Position {
    lane,
    ordinal,
    last: false,
    streamed: false,
  };
  Parent::filed(origin, at, Some(member(by)))
}

const fn member(index: u32) -> Member {
  Member::new(crate::MemberIndex::new(index), crate::Generation::new(0))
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
      .map_err(DownstreamClosed::into_inner),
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[cfg_attr(miri, ignore)]
async fn a_tail_leaves_after_every_earlier_item() {
  use std::sync::{
    Arc, Condvar, Mutex, PoisonError,
    atomic::{AtomicBool, AtomicUsize, Ordering},
  };

  use agnostic_lite::tokio::TokioRuntime;
  use futures_channel::oneshot;

  use crate::{
    Deadline, Shutdown, Tail,
    fixtures::{Entry, Filing, resolved},
    member::Mark,
  };

  #[derive(Clone, Default)]
  struct Gate(Arc<(Mutex<bool>, Condvar)>);

  impl Gate {
    fn wait(&self) {
      let (lock, cv) = &*self.0;
      let mut open = lock.lock().unwrap_or_else(PoisonError::into_inner);
      while !*open {
        open = cv.wait(open).unwrap_or_else(PoisonError::into_inner);
      }
    }

    fn open(&self) {
      let (lock, cv) = &*self.0;
      *lock.lock().unwrap_or_else(PoisonError::into_inner) = true;
      cv.notify_all();
    }
  }

  struct OpenOnDrop(Gate);

  impl Drop for OpenOnDrop {
    fn drop(&mut self) {
      self.0.open();
    }
  }

  struct Harness {
    gate: Gate,
    entered: Mutex<Option<oneshot::Sender<()>>>,
    below: Below<u64>,
    sent_before_gate: AtomicUsize,
    tail_emitted: AtomicBool,
  }

  struct TeamBuild(Arc<Harness>);

  struct TeamWork {
    harness: Arc<Harness>,
    last: Option<u64>,
  }

  impl Build for TeamBuild {
    type State = TeamWork;
    type Error = Infallible;

    fn build(&self, _: Member) -> Result<TeamWork, Unbuilt<Infallible>> {
      Ok(TeamWork {
        harness: Arc::clone(&self.0),
        last: None,
      })
    }
  }

  impl Work for TeamWork {
    type Item = Item;
    type Output = u64;
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    fn work(&mut self, _: &mut (), turn: &mut Turn<'_, Self>) -> Result<(), Fault<&'static str>> {
      let id = turn.items()[0].id;
      self.last = Some(id);
      if id == 1 {
        if let Some(tx) = self
          .harness
          .entered
          .lock()
          .unwrap_or_else(PoisonError::into_inner)
          .take()
        {
          let _ = tx.send(());
        }
        self.harness.gate.wait();
        let _ = turn.emit(0, 10);
        let _ = turn.answer(0, 1);
      } else {
        let _ = turn.emit(0, 20);
        let _ = turn.answer(0, id);
      }
      Ok(())
    }

    fn finish(&mut self, _: &mut (), tail: &mut Tail<'_, u64>) {
      if self.last == Some(2) {
        let _open = OpenOnDrop(self.harness.gate.clone());
        let emitted = tail.emit(30).is_ok();
        self.harness.tail_emitted.store(emitted, Ordering::SeqCst);
        self
          .harness
          .sent_before_gate
          .store(self.harness.below.sent().len(), Ordering::SeqCst);
      }
    }
  }

  let log = Log::default();
  let below = Below::<u64>::new(8, &log);
  let gate = Gate::default();
  let _open = OpenOnDrop(gate.clone());
  let (entered_tx, entered_rx) = oneshot::channel();
  let harness = Arc::new(Harness {
    gate,
    entered: Mutex::new(Some(entered_tx)),
    below: below.clone(),
    sent_before_gate: AtomicUsize::new(usize::MAX),
    tail_emitted: AtomicBool::new(false),
  });

  // A window of 2 lets item 2 and its tail enter while item 1 still holds ordinal 0.
  let window = NonZeroUsize::new(2).unwrap();
  let ordered = Reorder::new(window, below.edge());
  let (team, producer) = pooled::threads(
    TokioRuntime,
    resolved(2, 1),
    Parts::new(TeamBuild(Arc::clone(&harness)), ordered, Nobody),
  )
  .await
  .expect("launch succeeds")
  .into_parts();

  let (t1, s1) = Ticket::new(1, &log);
  producer
    .reserve(Priority::Batch)
    .await
    .expect("reserve item 1")
    .send(Item::new(1), t1)
    .expect("send item 1");
  entered_rx.await.expect("item 1 entered its call");

  let (t2, s2) = Ticket::new(2, &log);
  let (settled2_tx, settled2_rx) = oneshot::channel();
  let settled2_tx = Mutex::new(Some(settled2_tx));
  s2.in_settle(move || {
    if let Some(tx) = settled2_tx
      .lock()
      .unwrap_or_else(PoisonError::into_inner)
      .take()
    {
      let _ = tx.send(());
    }
  });
  producer
    .reserve(Priority::Batch)
    .await
    .expect("reserve item 2")
    .send(Item::new(2), t2)
    .expect("send item 2");
  settled2_rx.await.expect("item 2 settled");

  // Input ends: the second member runs `finish`, emits its tail, and opens item 1's gate.
  drop(producer);

  let report = team
    .shutdown(Shutdown::Graceful(Deadline::unlimited()))
    .await;
  assert_eq!((report.finished(), report.detached()), (2, 0));
  assert_eq!((s1.outcome(), s2.outcome()), (Some(Ok(1)), Some(Ok(2))));
  assert!(
    harness.tail_emitted.load(Ordering::SeqCst),
    "second member's tail must be accepted by the order"
  );
  assert_eq!(
    harness.sent_before_gate.load(Ordering::SeqCst),
    0,
    "nothing leaves below while item 1 still waits at its gate"
  );

  let first = Filing {
    origin: 1,
    lane: 1,
    ordinal: 0,
  };
  let second = Filing {
    origin: 2,
    lane: 1,
    ordinal: 1,
  };
  let order: Vec<_> = log
    .entries()
    .into_iter()
    .filter(|entry| {
      matches!(
        entry,
        Entry::Sent(_) | Entry::Mark(Mark::Settled(_), _) | Entry::Tail(_)
      )
    })
    .collect();
  assert_eq!(
    order,
    [
      Entry::Sent(first),
      Entry::Mark(Mark::Settled(Fate::Whole), first),
      Entry::Sent(second),
      Entry::Mark(Mark::Settled(Fate::Whole), second),
      Entry::Tail(second),
    ]
  );
  assert_eq!(below.sent(), [(first, 10), (second, 20), (second, 30)]);
  assert_eq!(
    below.standings().last().map(|s| (s.origin, s.tail)),
    Some((2, true))
  );
}

/// A node that never has room, and keeps no waker.
#[derive(Clone)]
struct Full;

impl Downstream<u64, u64> for Full {
  fn poll_ready(
    &mut self,
    _: &mut Context<'_>,
    _: Parent<'_, u64>,
  ) -> Poll<Result<(), DownstreamClosed<()>>> {
    Poll::Pending
  }

  fn send(&mut self, _: Parent<'_, u64>, output: u64) -> Result<(), DownstreamClosed<u64>> {
    Err(DownstreamClosed::new(output))
  }
}

/// A waker that notes, as it goes, whether the order's locks were free.
struct Notes {
  lanes: Weak<Lanes<Full, u64, u64>>,
  free: Arc<Mutex<Vec<bool>>>,
}

#[expect(
  clippy::manual_noop_waker,
  reason = "waker observes lock state in its Drop impl"
)]
impl Wake for Notes {
  fn wake(self: Arc<Self>) {}
}

impl Drop for Notes {
  fn drop(&mut self) {
    if let Some(lanes) = self.lanes.upgrade() {
      self.free.lock().unwrap().push(lanes.is_free());
    }
  }
}

/// A clone's wait has one place in its lane, at the window and at the lane's end, however often it
/// is polled, and whatever wakers it is polled with: each poll's waker takes the place of the one
/// before it, which goes with no lock held; and the places go with the clone.
#[test]
fn a_wait_has_one_place_however_often_it_is_polled() {
  let mut holds = Reorder::new(NonZeroUsize::MIN, Full);
  let free = Arc::new(Mutex::new(Vec::new()));
  let gone = || std::mem::take(&mut *free.lock().unwrap());
  let fresh = |ordered: &Reorder<Full, u64, u64>| {
    Waker::from(Arc::new(Notes {
      lanes: ordered.lanes(),
      free: Arc::clone(&free),
    }))
  };

  // Member 0 holds the one item that the window lets through, and a member behind it waits.
  holds.begun(told(&10, 0, 0, false));
  let mut waits = holds.clone();
  for poll in 0..4 {
    let waker = fresh(&holds);
    let behind = told_by(1, &11, 0, 1);
    let polled = waits.poll_ready(&mut Context::from_waker(&waker), behind);
    drop(waker);
    assert!(polled.is_pending());
    assert_eq!(holds.waiters(), 1, "poll {poll}");
    assert_eq!(gone(), vec![true; usize::from(poll > 0)], "poll {poll}");
  }
  drop(waits);
  assert_eq!(holds.waiters(), 0);
  assert_eq!(gone(), [true]);

  // Its output finds no room below: the flush waits, and one of another clone beside it.
  assert!(holds.send(told(&10, 0, 0, false), 7).is_ok());
  for poll in 0..4 {
    let waker = fresh(&holds);
    let polled = holds.poll_flush(&mut Context::from_waker(&waker));
    drop(waker);
    assert!(polled.is_pending());
    assert_eq!(holds.waiters(), 1, "poll {poll}");
    assert_eq!(gone(), vec![true; usize::from(poll > 0)], "poll {poll}");
  }
  let mut beside = holds.clone();
  assert!(beside.poll_flush(&mut cx()).is_pending());
  assert!(holds.poll_flush(&mut cx()).is_pending());
  assert_eq!(holds.waiters(), 2);
  assert_eq!(gone(), [true]);
  drop(beside);
  assert_eq!(holds.waiters(), 1);
}

/// A flush may be polled for a party that goes on through another clone. Where the polled clone
/// goes while its flush waits for room, that party is woken, and its next poll uses the room that
/// came.
#[test]
fn a_clone_that_goes_tells_whoever_its_flush_was_polled_with() {
  let log = Log::default();
  let below = Below::<u64>::new(0, &log);
  let mut stays = Reorder::new(WINDOW, below.edge());
  let mut goes = stays.clone();
  assert!(emit(&mut goes, told(&10, 0, 0, false), 7));
  let (count, waker) = Counter::waker();
  let mut cx = Context::from_waker(&waker);
  assert!(goes.poll_flush(&mut cx).is_pending());
  assert_eq!(count.wakes(), 0);

  drop(goes);
  assert_eq!(count.wakes(), 1);
  below.widen(1);
  assert!(stays.poll_flush(&mut cx).is_ready());
  assert_eq!(below.sent().len(), 1);
}
