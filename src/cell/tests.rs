use core::{cell::Cell, task::Waker};
use std::{
  panic::resume_unwind,
  sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
  },
  task::Wake,
};

use fairlane::{DefaultPolicy, LaneOptions, Sender};

use super::*;
use crate::{
  OutcomeKind, Priority,
  claim::message,
  fixtures::{Counter, DropsWith},
};

std::thread_local! {
  /// Whether a law asked that the next clone of another party's waker, on this thread, panic.
  static PANIC_AT_THE_NEXT_CLONE: Cell<bool> = const { Cell::new(false) };
  /// A law's hook, which the next take of a receiver that rests runs on this thread, with the
  /// receiver out of its cell, before its dequeue.
  static BEFORE_A_DEQUEUE: core::cell::RefCell<Option<Box<dyn FnOnce()>>> =
    const { core::cell::RefCell::new(None) };
}

/// A law's hook: the next take of a receiver that rests, on this thread, runs `hook` with the
/// receiver out of its cell, before its dequeue.
pub(crate) fn before_the_next_dequeue(hook: impl FnOnce() + 'static) {
  BEFORE_A_DEQUEUE.with(|hooked| *hooked.borrow_mut() = Some(Box::new(hook)));
}

/// Runs the law's hook, where one was set on this thread.
pub(super) fn before_a_dequeue() {
  let hook = BEFORE_A_DEQUEUE.with(|hooked| hooked.borrow_mut().take());
  if let Some(hook) = hook {
    hook();
  }
}

/// A law's hook: the next clone of another party's waker, on this thread, panics.
pub(crate) fn panic_at_the_next_clone() {
  PANIC_AT_THE_NEXT_CLONE.with(|panics| panics.set(true));
}

/// Whether the next clone of another party's waker, on this thread, was still to panic: no clone
/// was made since a law asked for it. It panics no more.
pub(crate) fn disarm_the_next_clone() -> bool {
  PANIC_AT_THE_NEXT_CLONE.with(|panics| panics.replace(false))
}

/// Panics where a law asked that this clone panic.
pub(super) fn a_clone_may_panic() {
  if PANIC_AT_THE_NEXT_CLONE.with(|panics| panics.replace(false)) {
    panic!("a waker's clone that panics");
  }
}

/// What a `take` found: the thing it holds, or the word for the state it met.
fn took<T>(taken: Taken<T>) -> Result<T, &'static str> {
  match taken {
    Taken::Held(thing) => Ok(thing),
    Taken::Nothing => Err("nothing"),
    Taken::Closed => Err("closed"),
  }
}

fn empty() -> Slot<u32> {
  Slot::new()
}

fn resting(thing: u32) -> Slot<u32> {
  let slot = Slot::new();
  assert_eq!(slot.fill(thing), Ok(()));
  slot
}

fn out(thing: u32) -> Slot<u32> {
  let slot = resting(thing);
  assert_eq!(took(slot.take()), Ok(thing));
  slot
}

fn closed() -> Slot<u32> {
  let slot = Slot::new();
  assert_eq!(slot.close(), None);
  slot
}

/// Puts `thing` into `slot` where its thing is not out, and answers what the defect read as: the
/// thing handed back, or, in a build with `debug_assert!`, the panic that refused it.
fn put_back_unasked(slot: &Slot<u32>, thing: u32) {
  match catch_unwind(AssertUnwindSafe(|| slot.put(thing))) {
    Ok(answer) => assert_eq!(answer, Err(thing)),
    Err(payload) => {
      if !cfg!(debug_assertions) {
        resume_unwind(payload);
      }
    }
  }
}

#[test]
fn r22_a_thing_brought_back_to_a_closed_cell_is_handed_back() {
  let slot = Slot::new();
  assert_eq!(slot.fill(7_u32), Ok(()));
  assert_eq!(took(slot.take()), Ok(7));
  assert_eq!(slot.close(), None);
  assert_eq!(slot.put(7), Err(7));
  assert_eq!(took(slot.take()), Err("closed"));
  assert_eq!(slot.fill(8), Err(8));
  assert_eq!(slot.close(), None);
}

#[test]
fn a_slot_moves_between_its_four_states() {
  // Empty.
  assert_eq!(took(empty().take()), Err("nothing"));
  let slot = empty();
  put_back_unasked(&slot, 1);
  assert_eq!(slot.fill(2), Ok(()));
  assert_eq!(slot.peek(|&thing| thing), Some(2));
  assert_eq!(empty().swap_where(3, |_| true), Err(3));
  assert_eq!(empty().peek(|&thing| thing), None);
  let slot = empty();
  assert_eq!(slot.close(), None);
  assert_eq!(took(slot.take()), Err("closed"));

  // Resting.
  assert_eq!(resting(1).fill(2), Err(2));
  let slot = resting(1);
  put_back_unasked(&slot, 2);
  assert_eq!(slot.peek(|&thing| thing), Some(1));
  assert_eq!(resting(1).close(), Some(1));
  let slot = resting(1);
  assert_eq!(took(slot.take()), Ok(1));
  assert_eq!(took(slot.take()), Err("nothing"));

  // Out.
  assert_eq!(out(1).fill(2), Err(2));
  assert_eq!(out(1).peek(|&thing| thing), None);
  assert_eq!(out(1).swap_where(2, |_| true), Err(2));
  assert_eq!(out(1).close(), None);
  let slot = out(1);
  assert_eq!(slot.put(1), Ok(()));
  assert_eq!(took(slot.take()), Ok(1));

  // Closed.
  assert_eq!(closed().fill(1), Err(1));
  assert_eq!(closed().put(1), Err(1));
  assert_eq!(closed().swap_where(1, |_| true), Err(1));
  assert_eq!(closed().peek(|&thing| thing), None);
  let slot = closed();
  assert_eq!(slot.close(), None);
  assert_eq!(took(slot.take()), Err("closed"));
}

#[test]
fn a_swap_changes_what_rests_only_where_its_test_holds() {
  let slot = resting(1);
  assert_eq!(slot.swap_where(2, |&thing| thing == 9), Err(2));
  assert_eq!(slot.peek(|&thing| thing), Some(1));
  assert_eq!(slot.swap_where(3, |&thing| thing == 1), Ok(1));
  assert_eq!(slot.peek(|&thing| thing), Some(3));
}

/// The clone a downstream cell's `take` brought, and whether a waker came out with it: or the word
/// for the state the take met.
fn came_out(taken: Taken<(u32, Option<Waker>)>) -> Result<(u32, bool), &'static str> {
  took(taken).map(|(clone, parked)| (clone, parked.is_some()))
}

#[test]
fn a_downstream_cell_reads_the_word_of_the_clone_that_rests() {
  let mut caught = Vec::new();
  let cell = DownstreamCell::<u32, u32>::new();
  assert!(!cell.is_parked());
  assert_eq!(cell.fill(1_u32, &mut caught), Ok(()));
  assert!(!cell.is_parked());

  let (_, waker) = Counter::waker();
  assert_eq!(came_out(cell.take(None)), Ok((1, false)));
  assert!(!cell.is_parked());
  assert!(cell.put(1, Some(waker.clone()), &LateMarks::new()).is_ok());
  assert!(cell.is_parked());

  // The waker comes out with its clone, and goes back with it.
  let Taken::Held((clone, parked)) = cell.take(None) else {
    panic!("the clone rests in its cell");
  };
  assert_eq!(clone, 1);
  #[cfg(not(miri))]
  assert!(parked.as_ref().is_some_and(|kept| kept.will_wake(&waker)));
  assert!(!cell.is_parked());
  assert!(cell.put(clone, parked, &LateMarks::new()).is_ok());
  assert_eq!(cell.close(&mut caught).rested, Some(1));
  assert!(!cell.is_parked());
  assert!(caught.is_empty());
}

/// A downstream cell whose clone `1` rests with a wait parked in it, with `waker`.
fn parked(waker: &Waker) -> DownstreamCell<u32, u32> {
  let cell = DownstreamCell::new();
  assert_eq!(cell.fill(1, &mut Vec::new()), Ok(()));
  assert_eq!(came_out(cell.take(None)), Ok((1, false)));
  assert!(cell.put(1, Some(waker.clone()), &LateMarks::new()).is_ok());
  cell
}

#[test]
fn pass_on_changes_a_parked_clone_and_no_other() {
  let mut caught = Vec::new();

  // Parked: the fresh clone rests in its place, with no wait, and the old one is answered.
  let cell = parked(Waker::noop());
  assert_eq!(cell.pass_on(2, &mut caught), Ok(1));
  assert!(!cell.is_parked());
  assert_eq!(came_out(cell.take(None)), Ok((2, false)));

  // At rest, with no wait parked in it.
  let cell = DownstreamCell::<u32, u32>::new();
  assert_eq!(cell.fill(1, &mut caught), Ok(()));
  assert_eq!(cell.pass_on(2, &mut caught), Err(2));
  assert_eq!(came_out(cell.take(None)), Ok((1, false)));

  // Out.
  let cell = parked(Waker::noop());
  let Taken::Held((clone, kept)) = cell.take(None) else {
    panic!("the clone rests in its cell");
  };
  assert_eq!(cell.pass_on(2, &mut caught), Err(2));
  assert!(cell.put(clone, kept, &LateMarks::new()).is_ok());
  assert!(cell.is_parked());

  // Closed.
  let cell = parked(Waker::noop());
  assert_eq!(cell.close(&mut caught).rested, Some(1));
  assert_eq!(cell.pass_on(2, &mut caught), Err(2));
  assert!(caught.is_empty());
}

/// A thing that counts its drops, and whose drop panics, but never in a drop that an unwind runs.
struct Shatters(Arc<AtomicUsize>);

impl Drop for Shatters {
  fn drop(&mut self) {
    self.0.fetch_add(1, Ordering::SeqCst);
    if !std::thread::panicking() {
      panic!("a thing whose drop panics");
    }
  }
}

#[test]
fn a_cell_let_go_unclosed_lets_what_rests_there_go_under_a_catch() {
  let drops = Arc::new(AtomicUsize::new(0));
  let slot = Slot::new();
  assert!(slot.fill(Shatters(Arc::clone(&drops))).is_ok());
  assert!(catch_unwind(AssertUnwindSafe(move || drop(slot))).is_ok());
  assert_eq!(drops.load(Ordering::SeqCst), 1);

  let cell = DownstreamCell::<Shatters, u32>::new();
  assert!(
    cell
      .fill(Shatters(Arc::clone(&drops)), &mut Vec::new())
      .is_ok()
  );
  assert!(catch_unwind(AssertUnwindSafe(move || drop(cell))).is_ok());
  assert_eq!(drops.load(Ordering::SeqCst), 2);
}

/// Compiles where `T` can be shared between threads.
fn shared<T: Send + Sync>() {}

#[test]
fn a_cell_is_shared_wherever_what_it_holds_is_sent() {
  // `Cell` is sent, and is never shared: a cell of one is shared all the same.
  shared::<Slot<Cell<u32>>>();
  shared::<DownstreamCell<Cell<u32>, u32>>();
  shared::<ReceiverCell<Cell<u32>, Priority, DefaultPolicy<Priority>>>();
}

type Cells = ReceiverCell<u32, Priority, DefaultPolicy<Priority>>;

/// A channel of the crate's two lanes, each of which holds `capacity` items.
fn channel(capacity: usize) -> (Sender<u32, Priority>, fairlane::Receiver<u32, Priority>) {
  let capacity = NonZeroUsize::new(capacity).expect("a lane holds an item");
  fairlane::channel(fairlane::Options::from_fn(|_| LaneOptions::new(capacity)))
    .expect("a channel of two lanes is made")
}

/// A receiver cell, filled with `receiver`.
fn filled(receiver: fairlane::Receiver<u32, Priority>) -> Cells {
  let cell = ReceiverCell::new();
  assert!(cell.fill(receiver).is_ok());
  cell
}

/// The items of `batch`, in order.
fn items(batch: &[Received<u32, Priority>]) -> Vec<u32> {
  batch.iter().map(|received| *received.item()).collect()
}

/// One poll of `cell`'s wait for work, with `waker`.
fn poll(
  cell: &Cells,
  waker: &Waker,
  batch: &mut Vec<Received<u32, Priority>>,
  caught: &mut Vec<Caught>,
) -> Poll<Took> {
  cell.poll_take(
    &mut Context::from_waker(waker),
    batch,
    &Quota::up_to(4),
    0,
    caught,
  )
}

#[test]
fn p30_a_parked_wait_that_is_passed_on_gives_its_notice_to_the_next_receive() {
  let (tx, rx) = channel(4);
  let first = filled(rx.clone());
  let second = filled(rx.clone());
  let (first_wakes, first_waker) = Counter::waker();
  let (second_wakes, second_waker) = Counter::waker();
  let mut batch = Vec::new();
  let mut caught = Vec::new();

  assert_eq!(
    poll(&first, &first_waker, &mut batch, &mut caught),
    Poll::Pending
  );
  assert_eq!(
    poll(&second, &second_waker, &mut batch, &mut caught),
    Poll::Pending
  );
  assert!(first.is_parked());
  assert!(second.is_parked());

  // One commit gives one notice: `p` holds it, and `q` waits behind it.
  assert!(tx.try_send(Priority::Batch, 1).is_ok());
  let (p, q, q_wakes, q_waker) = match (first_wakes.wakes(), second_wakes.wakes()) {
    (1, 0) => (&first, &second, &second_wakes, &second_waker),
    (0, 1) => (&second, &first, &first_wakes, &first_waker),
    woken => panic!("one commit gives one notice, and the two wakers read {woken:?}"),
  };

  assert!(p.pass_on(rx.clone(), &mut caught));
  assert!(!p.is_parked());
  assert!(caught.is_empty());
  assert_eq!(q_wakes.wakes(), 1);

  assert_eq!(
    poll(q, q_waker, &mut batch, &mut caught),
    Poll::Ready(Took::Work)
  );
  assert_eq!(items(&batch), [1]);
}

/// A waker that counts its wakes, and panics at each.
#[derive(Default)]
struct Panics(AtomicUsize);

impl Wake for Panics {
  fn wake(self: Arc<Self>) {
    self.0.fetch_add(1, Ordering::SeqCst);
    panic!("a waker that panics");
  }
}

#[test]
fn a_waker_that_panics_inside_a_take_leaves_the_batch_whole() {
  let (tx, rx) = channel(1);
  let cell = filled(rx);
  let mut batch = Vec::new();
  let mut caught = Vec::new();
  assert_eq!(
    poll(&cell, Waker::noop(), &mut batch, &mut caught),
    Poll::Pending
  );

  // Item 1 fills its lane, and a second producer waits for room with a waker that panics.
  assert!(tx.try_send(Priority::Batch, 1).is_ok());
  let mut reserve = tx.reserve(Priority::Batch);
  let panics = Waker::from(Arc::new(Panics::default()));
  assert!(
    Pin::new(&mut reserve)
      .poll(&mut Context::from_waker(&panics))
      .is_pending()
  );

  // The take makes room for that producer, and runs its waker.
  let polled = catch_unwind(AssertUnwindSafe(|| {
    poll(&cell, Waker::noop(), &mut batch, &mut caught)
  }));
  assert_eq!(polled.ok(), Some(Poll::Ready(Took::Work)));
  assert_eq!(items(&batch), [1]);
  assert_eq!(caught.len(), 1);
  assert_eq!(caught[0].call, CallbackKind::Waker);

  // The cell is whole, and so is the producer's grant.
  batch.clear();
  assert_eq!(
    poll(&cell, Waker::noop(), &mut batch, &mut caught),
    Poll::Pending
  );
  assert!(matches!(
    Pin::new(&mut reserve).poll(&mut Context::from_waker(Waker::noop())),
    Poll::Ready(Ok(_))
  ));
}

/// A waker whose last clone, where it is dropped, sends one item with the sender it holds, and then
/// panics, but never in a drop that an unwind runs.
struct Commits(std::sync::Mutex<Option<Sender<u32, Priority>>>);

#[allow(
  clippy::manual_noop_waker,
  reason = "the waker is made for its drop, and is never woken"
)]
impl Wake for Commits {
  fn wake(self: Arc<Self>) {}
}

impl Drop for Commits {
  fn drop(&mut self) {
    let sender = self
      .0
      .get_mut()
      .unwrap_or_else(PoisonError::into_inner)
      .take();
    if let Some(sender) = sender {
      let _ = sender.try_send(Priority::Batch, 1);
    }
    if !std::thread::panicking() {
      panic!("a waker whose drop panics");
    }
  }
}

/// A take under a new quota asks the parked wait to end. Its receive is dropped in its lines, with
/// the notice it was given: that goes to the next wait, whose waker panics. The take has the
/// receiver back all the same, and begins again.
#[test]
fn a_parked_receive_whose_drop_panics_gives_its_receiver_back() {
  let (tx, rx) = channel(4);
  let first = filled(rx.clone());
  let second = filled(rx);
  let mut batch = Vec::new();
  let mut caught = Vec::new();

  // Two waits are parked, and one item gives its notice to the first.
  let (wakes, waker) = Counter::waker();
  assert_eq!(poll(&first, &waker, &mut batch, &mut caught), Poll::Pending);
  let panics = Arc::new(Panics::default());
  assert_eq!(
    poll(
      &second,
      &Waker::from(Arc::clone(&panics)),
      &mut batch,
      &mut caught
    ),
    Poll::Pending
  );
  assert!(tx.try_send(Priority::Batch, 1).is_ok());
  assert_eq!(wakes.wakes(), 1);

  // The first cell's quota is of another version now.
  let polled = catch_unwind(AssertUnwindSafe(|| {
    first.poll_take(
      &mut Context::from_waker(&waker),
      &mut batch,
      &Quota::up_to(4),
      1,
      &mut caught,
    )
  }));
  assert_eq!(polled.ok(), Some(Poll::Ready(Took::Work)));
  assert_eq!(items(&batch), [1]);
  assert_eq!(panics.0.load(Ordering::SeqCst), 1);
  assert_eq!(caught.len(), 1);
  assert_eq!(caught[0].call, CallbackKind::Waker);
  assert_eq!(message(caught[0].payload()).as_str(), "a waker that panics");

  // The cell is whole: its receiver rests in it again, and takes the next item.
  batch.clear();
  caught.clear();
  assert!(tx.try_send(Priority::Batch, 2).is_ok());
  assert_eq!(
    poll(&first, Waker::noop(), &mut batch, &mut caught),
    Poll::Ready(Took::Work)
  );
  assert_eq!(items(&batch), [2]);
  assert!(caught.is_empty());
}

/// A parked wait that is polled with another waker lets the clones of its old one go. The last of
/// them sends an item, whose notice goes to that same receive, and then panics. The panic leaves
/// the channel's poll, and there the receive leaves its lines, and gives its notice to the second
/// wait. What that wait's waker panics with, inside the unwind, is the channel's to let go of: so
/// one panic comes out, and no notice is lost.
#[test]
fn a_parked_receive_whose_poll_panics_gives_its_notice_on() {
  let (tx, rx) = channel(4);
  let first = filled(rx.clone());
  let second = filled(rx);
  let mut batch = Vec::new();
  let mut caught = Vec::new();

  // The first cell's wait parks with a waker whose last clone sends an item where it is dropped,
  // and then panics. The second's parks behind it, with a waker that panics where it is woken.
  let commits = Commits(std::sync::Mutex::new(Some(tx.clone())));
  let commits = Waker::from(Arc::new(commits));
  assert_eq!(
    poll(&first, &commits, &mut batch, &mut caught),
    Poll::Pending
  );
  drop(commits);
  let panics = Arc::new(Panics::default());
  assert_eq!(
    poll(
      &second,
      &Waker::from(Arc::clone(&panics)),
      &mut batch,
      &mut caught
    ),
    Poll::Pending
  );

  let (wakes, waker) = Counter::waker();
  let polled = catch_unwind(AssertUnwindSafe(|| {
    poll(&first, &waker, &mut batch, &mut caught)
  }));
  assert_eq!(polled.ok(), Some(Poll::Ready(Took::Work)));
  assert!(batch.is_empty());
  assert_eq!(wakes.wakes(), 1);
  assert_eq!(panics.0.load(Ordering::SeqCst), 1);
  assert_eq!(caught.len(), 1);
  assert_eq!(caught[0].call, CallbackKind::Waker);
  assert_eq!(
    message(caught[0].payload()).as_str(),
    "a waker whose drop panics"
  );

  // The cell is whole: its receiver rests in it again, and takes the item.
  caught.clear();
  assert_eq!(
    poll(&first, Waker::noop(), &mut batch, &mut caught),
    Poll::Ready(Took::Work)
  );
  assert_eq!(items(&batch), [1]);
  assert!(caught.is_empty());
}

/// What the law below counts of its `Tally` items: their drops, and those that ran while the
/// thread was unwinding.
#[derive(Default)]
struct Tallies {
  dropped: AtomicUsize,
  dropped_unwinding: AtomicUsize,
}

/// An item that counts its drops.
struct Tally(Arc<Tallies>);

impl Drop for Tally {
  fn drop(&mut self) {
    self.0.dropped.fetch_add(1, Ordering::SeqCst);
    if std::thread::panicking() {
      self.0.dropped_unwinding.fetch_add(1, Ordering::SeqCst);
    }
  }
}

/// A waker whose last clone, where it is dropped, sends the item it holds with the sender it holds,
/// and then panics, but never in a drop that an unwind runs.
struct Queues(std::sync::Mutex<Option<Queued>>);

/// What a `Queues` waker sends where it is dropped: the item, and the sender it is sent with.
type Queued = (Sender<Tally, Priority>, Tally);

#[allow(
  clippy::manual_noop_waker,
  reason = "the waker is made for its drop, and is never woken"
)]
impl Wake for Queues {
  fn wake(self: Arc<Self>) {}
}

impl Drop for Queues {
  fn drop(&mut self) {
    let held = self
      .0
      .get_mut()
      .unwrap_or_else(PoisonError::into_inner)
      .take();
    if let Some((sender, item)) = held {
      let _ = sender.try_send(Priority::Batch, item);
    }
    if !std::thread::panicking() {
      panic!("a waker whose drop panics");
    }
  }
}

/// A channel of `Tally` items, of the crate's two lanes, each of which holds four.
fn tallied() -> (Sender<Tally, Priority>, fairlane::Receiver<Tally, Priority>) {
  let four = NonZeroUsize::new(4).expect("four is not zero");
  fairlane::channel(fairlane::Options::from_fn(|_| LaneOptions::new(four)))
    .expect("a channel of two lanes is made")
}

/// How a law lets a parked wait go before it completes.
#[derive(Debug, Clone, Copy)]
enum LetGo {
  Close,
  PassOn,
  Drop,
}

#[test]
fn a_parked_wait_that_is_let_go_lets_its_receiver_go_outside_any_unwind() {
  for how in [LetGo::Close, LetGo::PassOn, LetGo::Drop] {
    let tallies = Arc::new(Tallies::default());
    let (tx, rx) = tallied();
    // The cell holds the channel's one receiver, whose drop drops what is queued.
    let cell = ReceiverCell::<Tally, Priority, DefaultPolicy<Priority>>::new();
    assert!(cell.fill(rx).is_ok());
    let mut batch = Vec::new();
    let mut caught = Vec::new();

    // The wait parks with a waker whose last clone, where it is dropped, queues an item and then
    // panics: so the receive's drop, which lets that clone go, panics.
    let queues = Queues(std::sync::Mutex::new(Some((
      tx.clone(),
      Tally(Arc::clone(&tallies)),
    ))));
    let queues = Waker::from(Arc::new(queues));
    let polled = cell.poll_take(
      &mut Context::from_waker(&queues),
      &mut batch,
      &Quota::up_to(4),
      0,
      &mut caught,
    );
    assert_eq!(polled, Poll::Pending, "{how:?}");
    drop(queues);
    assert!(cell.is_parked(), "{how:?}");

    // A receiver of another channel: the one that the wait owns is its own channel's last.
    let (_other_tx, other_rx) = tallied();
    let mut cell = Some(cell);
    let let_go = catch_unwind(AssertUnwindSafe(|| match how {
      LetGo::Close => {
        if let Some(cell) = &cell {
          cell.close(&mut caught);
        }
      }
      LetGo::PassOn => {
        if let Some(cell) = &cell {
          assert!(cell.pass_on(other_rx, &mut caught));
        }
      }
      LetGo::Drop => drop(cell.take()),
    }));
    assert!(let_go.is_ok(), "{how:?}");

    // The receiver was let go, and with it the item queued by the receive's drop, outside any
    // unwind; what that drop panicked with reached the caller as a `Waker`, where there is one.
    assert_eq!(tallies.dropped.load(Ordering::SeqCst), 1, "{how:?}");
    assert_eq!(
      tallies.dropped_unwinding.load(Ordering::SeqCst),
      0,
      "{how:?}"
    );
    assert!(tx.is_closed(), "{how:?}");
    match how {
      LetGo::Close | LetGo::PassOn => {
        assert_eq!(caught.len(), 1, "{how:?}");
        assert_eq!(caught[0].call, CallbackKind::Waker, "{how:?}");
        assert_eq!(
          message(caught[0].payload()).as_str(),
          "a waker whose drop panics",
          "{how:?}"
        );
      }
      LetGo::Drop => assert!(caught.is_empty(), "{how:?}"),
    }
    assert!(
      cell.as_ref().is_none_or(|cell| !cell.is_parked()),
      "{how:?}"
    );
  }
}

#[test]
fn a_wait_parked_with_one_of_the_last_numbers_is_asked_to_end_when_let_go() {
  // The number below the last a cell can give, and the last.
  for number in [u64::MAX - 1, u64::MAX] {
    for how in [LetGo::Close, LetGo::PassOn, LetGo::Drop] {
      let (tx, rx) = channel(4);
      let cell = filled(rx.clone());
      // The cell's next wait is parked with `number`.
      cell.asks.next.store(number, Ordering::SeqCst);
      let mut batch = Vec::new();
      let mut caught = Vec::new();
      assert_eq!(
        poll(&cell, Waker::noop(), &mut batch, &mut caught),
        Poll::Pending,
        "{number} {how:?}"
      );
      // An item comes while the wait is parked.
      assert!(tx.try_send(Priority::Batch, 1).is_ok());
      match how {
        LetGo::Close => cell.close(&mut caught),
        LetGo::PassOn => assert!(cell.pass_on(rx.clone(), &mut caught), "{number} {how:?}"),
        LetGo::Drop => drop(cell),
      }
      // Asked to end, the wait polled its receive no more: the item is still queued, for the
      // receive that comes next, and nothing was caught.
      assert_eq!(
        rx.try_recv_many(&mut batch, Quota::up_to(4)).ok(),
        Some(1),
        "{number} {how:?}"
      );
      assert_eq!(items(&batch), [1], "{number} {how:?}");
      assert!(caught.is_empty(), "{number} {how:?}");
    }
  }
}

#[test]
fn a_take_that_finds_work_never_parks() {
  let (tx, rx) = channel(4);
  assert!(tx.try_send(Priority::Batch, 1).is_ok());
  let cell = filled(rx);
  let (wakes, waker) = Counter::waker();
  let mut batch = Vec::new();
  let mut caught = Vec::new();
  assert_eq!(
    poll(&cell, &waker, &mut batch, &mut caught),
    Poll::Ready(Took::Work)
  );
  assert_eq!(items(&batch), [1]);
  assert!(!cell.is_parked());
  // The take joined no line: a later commit wakes nobody.
  assert!(tx.try_send(Priority::Batch, 2).is_ok());
  assert_eq!(wakes.wakes(), 0);
}

#[test]
fn a_take_reads_the_end_of_a_closed_channel() {
  let (tx, rx) = channel(4);
  assert!(tx.try_send(Priority::Batch, 1).is_ok());
  assert!(tx.close());
  let cell = filled(rx);
  let mut batch = Vec::new();
  let mut caught = Vec::new();
  assert_eq!(
    poll(&cell, Waker::noop(), &mut batch, &mut caught),
    Poll::Ready(Took::Work)
  );
  assert_eq!(items(&batch), [1]);
  batch.clear();
  assert_eq!(
    poll(&cell, Waker::noop(), &mut batch, &mut caught),
    Poll::Ready(Took::Ended)
  );

  // A wait that parked reads the end once the channel closes.
  let (tx, rx) = channel(4);
  let cell = filled(rx);
  let (wakes, waker) = Counter::waker();
  assert_eq!(poll(&cell, &waker, &mut batch, &mut caught), Poll::Pending);
  assert!(tx.close());
  assert!(wakes.wakes() > 0);
  assert_eq!(
    poll(&cell, &waker, &mut batch, &mut caught),
    Poll::Ready(Took::Ended)
  );
  assert!(!cell.is_parked());
  assert!(caught.is_empty());
}

/// A waker that closes its receiver cell where it is woken: inside a take, while the cell's
/// receiver is out.
struct Closes(Arc<Cells>);

impl Wake for Closes {
  fn wake(self: Arc<Self>) {
    self.0.close(&mut Vec::new());
  }
}

#[test]
fn a_closed_receiver_cell_lets_go_of_what_comes_back() {
  let mut batch = Vec::new();
  let mut caught = Vec::new();

  // What rests is let go at the close: here, the channel's last receiver.
  let (tx, rx) = channel(4);
  let cell = filled(rx);
  cell.close(&mut caught);
  assert!(tx.is_closed());
  assert_eq!(
    poll(&cell, Waker::noop(), &mut batch, &mut caught),
    Poll::Ready(Took::Closed)
  );
  let (_sender, rx) = channel(4);
  let rx = cell.fill(rx).expect_err("a closed cell takes no receiver");
  assert!(!cell.pass_on(rx, &mut caught));
  assert!(caught.is_empty());

  // A cell closed while its receiver is out, inside a take: the receiver that comes back is let
  // go at once, and the batch the take brought is the caller's still.
  let (tx, rx) = channel(1);
  let cell = Arc::new(filled(rx));
  assert!(tx.try_send(Priority::Batch, 1).is_ok());
  let mut reserve = tx.reserve(Priority::Batch);
  let closes = Waker::from(Arc::new(Closes(Arc::clone(&cell))));
  assert!(
    Pin::new(&mut reserve)
      .poll(&mut Context::from_waker(&closes))
      .is_pending()
  );
  assert_eq!(
    poll(&cell, Waker::noop(), &mut batch, &mut caught),
    Poll::Ready(Took::Work)
  );
  assert_eq!(items(&batch), [1]);
  assert!(tx.is_closed());
  batch.clear();
  assert_eq!(
    poll(&cell, Waker::noop(), &mut batch, &mut caught),
    Poll::Ready(Took::Closed)
  );
  assert!(caught.is_empty());
}

/// A waker whose last clone, where it is dropped, closes its receiver cell, as a reclaim does, and
/// then panics, but never in a drop that an unwind runs.
struct Reclaims(Arc<Cells>);

#[allow(
  clippy::manual_noop_waker,
  reason = "the waker is made for its drop, and is never woken"
)]
impl Wake for Reclaims {
  fn wake(self: Arc<Self>) {}
}

impl Drop for Reclaims {
  fn drop(&mut self) {
    self.0.close(&mut Vec::new());
    if !std::thread::panicking() {
      panic!("a waker that closes its cell where it is dropped");
    }
  }
}

#[test]
fn a_cell_closed_inside_a_take_that_brought_nothing_answers_closed() {
  let (tx, rx) = channel(4);
  let cell = Arc::new(filled(rx));
  let mut batch = Vec::new();
  let mut caught = Vec::new();

  // On an empty queue, the take parks its wait with a waker whose last clone closes the cell where
  // it is dropped. Once the test lets its own go, the receive holds every clone of it.
  let reclaims = Waker::from(Arc::new(Reclaims(Arc::clone(&cell))));
  assert_eq!(
    poll(&cell, &reclaims, &mut batch, &mut caught),
    Poll::Pending
  );
  drop(reclaims);
  assert!(cell.is_parked());

  // Polled with another waker, the receive registers it, and lets the clones it held go before
  // any item comes: the last closes the cell while the wait is out, and panics. A clone of the new
  // waker that panics takes the same path, but a waker made with no `unsafe` runs no code of its
  // own in a clone.
  let polled = catch_unwind(AssertUnwindSafe(|| {
    poll(&cell, Waker::noop(), &mut batch, &mut caught)
  }));
  assert_eq!(polled.ok(), Some(Poll::Ready(Took::Closed)));
  assert!(batch.is_empty());
  assert_eq!(caught.len(), 1);
  assert_eq!(caught[0].call, CallbackKind::Waker);
  assert_eq!(
    message(caught[0].payload()).as_str(),
    "a waker that closes its cell where it is dropped"
  );
  // The receiver that came back to the closed cell was let go at once: it was the channel's last.
  assert!(tx.is_closed());
}

/// A waker that counts its wakes, and reads at each one whether `reads` holds.
struct Sees {
  wakes: AtomicUsize,
  saw: AtomicBool,
  reads: Box<dyn Fn() -> bool + Send + Sync>,
}

impl Sees {
  /// A waker that reads `reads` at each of its wakes; and what it counts and reads.
  fn waker(reads: impl Fn() -> bool + Send + Sync + 'static) -> (Arc<Self>, Waker) {
    let sees = Arc::new(Self {
      wakes: AtomicUsize::new(0),
      saw: AtomicBool::new(false),
      reads: Box::new(reads),
    });
    let waker = Waker::from(Arc::clone(&sees));
    (sees, waker)
  }

  /// How often it was woken, and whether its last wake read its reading true.
  fn read(&self) -> (usize, bool) {
    (
      self.wakes.load(Ordering::SeqCst),
      self.saw.load(Ordering::SeqCst),
    )
  }
}

impl Wake for Sees {
  fn wake(self: Arc<Self>) {
    self.wake_by_ref();
  }

  fn wake_by_ref(self: &Arc<Self>) {
    self.saw.store((self.reads)(), Ordering::SeqCst);
    self.wakes.fetch_add(1, Ordering::SeqCst);
  }
}

/// Whether a take of the downstream cell finds it closed, as a member that its wake runs reads it.
fn downstream_closed(
  cell: &Arc<DownstreamCell<u32, u32>>,
) -> impl Fn() -> bool + Send + Sync + 'static {
  let cell = Arc::downgrade(cell);
  move || {
    cell
      .upgrade()
      .is_some_and(|cell| matches!(cell.take(None), Taken::Closed))
  }
}

/// Whether a take of the receiver cell finds it closed, as a member that its wake runs reads it.
fn receiver_closed(cell: &Arc<Cells>) -> impl Fn() -> bool + Send + Sync + 'static {
  let cell = Arc::downgrade(cell);
  move || {
    cell.upgrade().is_some_and(|cell| {
      poll(&cell, Waker::noop(), &mut Vec::new(), &mut Vec::new()) == Poll::Ready(Took::Closed)
    })
  }
}

#[test]
fn s9d_a_pass_wakes_the_waker_its_wait_was_parked_with() {
  let mut caught = Vec::new();

  // A receiver cell, with a wait for work parked in it.
  let (_tx, rx) = channel(4);
  let cell = filled(rx.clone());
  let (wakes, waker) = Counter::waker();
  let mut batch = Vec::new();
  assert_eq!(poll(&cell, &waker, &mut batch, &mut caught), Poll::Pending);
  assert!(cell.pass_on(rx, &mut caught));
  assert_eq!(wakes.wakes(), 1);
  assert!(!cell.is_parked());

  // A downstream cell, with a door's wait parked in its clone.
  let (wakes, waker) = Counter::waker();
  let cell = parked(&waker);
  assert_eq!(cell.pass_on(2, &mut caught), Ok(1));
  assert_eq!(wakes.wakes(), 1);
  assert!(!cell.is_parked());
  assert!(caught.is_empty());
}

#[test]
fn a_fill_wakes_the_member_that_waits_for_it() {
  let mut caught = Vec::new();
  let cell = DownstreamCell::<u32, u32>::new();
  let (wakes, waker) = Counter::waker();
  assert_eq!(cell.look(&waker, &mut caught).ok(), Some(Looked::Empty));
  // A second look through the same waker keeps the one that is kept.
  assert_eq!(cell.look(&waker, &mut caught).ok(), Some(Looked::Empty));
  assert_eq!(wakes.wakes(), 0);

  assert_eq!(cell.fill(1_u32, &mut caught), Ok(()));
  assert_eq!(wakes.wakes(), 1);
  assert_eq!(cell.look(&waker, &mut caught).ok(), Some(Looked::Filled));
  assert!(
    !cell.is_parked(),
    "a member that waits for its enlistment parks no door's wait"
  );
  // A filled cell takes no second fill, and wakes nobody for it.
  assert_eq!(cell.fill(2, &mut caught), Err(2));
  assert_eq!(wakes.wakes(), 1);
  assert!(caught.is_empty());
}

#[test]
fn a_look_whose_waker_clone_panics_hands_the_panic_back_and_keeps_the_kept_waker() {
  let mut caught = Vec::new();
  let cell = DownstreamCell::<u32, u32>::new();
  let (kept_wakes, kept) = Counter::waker();
  assert_eq!(cell.look(&kept, &mut caught).ok(), Some(Looked::Empty));

  // A look through another waker clones it, and that clone panics: the look does not unwind, and
  // hands back what the clone panicked with; the cell keeps the waker it kept.
  let (other_wakes, other) = Counter::waker();
  panic_at_the_next_clone();
  let looked = catch_unwind(AssertUnwindSafe(|| cell.look(&other, &mut caught)));
  match looked {
    Ok(Err(payload)) => {
      let payload = payload
        .into_inner()
        .expect("a look holds the panic it hands back");
      assert_eq!(message(&*payload), "a waker's clone that panics");
    }
    Ok(Ok(looked)) => panic!("the clone panicked, and the look answered {looked:?}"),
    Err(_) => panic!("a look does not unwind"),
  }
  assert!(caught.is_empty());
  assert_eq!(cell.fill(1, &mut caught), Ok(()));
  assert_eq!(kept_wakes.wakes(), 1);
  assert_eq!(other_wakes.wakes(), 0);
  assert!(caught.is_empty());
}

#[test]
fn a_close_wakes_whatever_is_parked() {
  let mut caught = Vec::new();

  // A downstream cell, with a member that waits for its enlistment.
  let cell = Arc::new(DownstreamCell::<u32, u32>::new());
  let (sees, waker) = Sees::waker(downstream_closed(&cell));
  assert_eq!(cell.look(&waker, &mut caught).ok(), Some(Looked::Empty));
  assert_eq!(cell.close(&mut caught).rested, None);
  assert_eq!(sees.read(), (1, true));
  assert_eq!(cell.look(&waker, &mut caught).ok(), Some(Looked::Closed));

  // A downstream cell, with a door's wait parked in its clone.
  let cell = Arc::new(DownstreamCell::<u32, u32>::new());
  let (sees, waker) = Sees::waker(downstream_closed(&cell));
  assert_eq!(cell.fill(1, &mut caught), Ok(()));
  assert_eq!(came_out(cell.take(None)), Ok((1, false)));
  assert!(cell.put(1, Some(waker), &LateMarks::new()).is_ok());
  assert_eq!(cell.close(&mut caught).rested, Some(1));
  assert_eq!(sees.read(), (1, true));

  // A receiver cell, with a wait for work parked in it.
  let (_tx, rx) = channel(4);
  let cell = Arc::new(filled(rx));
  let (sees, waker) = Sees::waker(receiver_closed(&cell));
  let mut batch = Vec::new();
  assert_eq!(poll(&cell, &waker, &mut batch, &mut caught), Poll::Pending);
  cell.close(&mut caught);
  assert_eq!(sees.read(), (1, true));
  assert!(caught.is_empty());
}

/// The place of an item of the lane at `lane`.
const fn place(lane: usize, ordinal: u64) -> Position {
  Position::in_lane(lane, ordinal)
}

/// The mark of the item first received at `first`, given up at a stop, filed under `origin`.
const fn owed(origin: u32, first: Position) -> Owed<u32> {
  Owed::settled(origin, first, Fate::GivenUp(OutcomeKind::Stopped))
}

/// The origin, the place and the fate of a mark, for a law to compare.
const fn read(owed: &Owed<u32>) -> (u32, Position, Fate) {
  (*owed.origin(), owed.at(), owed.fate())
}

#[test]
fn a_reclaim_withholds_the_mark_of_the_act_in_flight() {
  let mut caught = Vec::new();
  let p = place(1, 7);
  let cell = DownstreamCell::<u32, u32>::new();
  assert_eq!(cell.fill(1, &mut caught), Ok(()));
  assert_eq!(came_out(cell.take(Some(p))), Ok((1, false)));

  // The close names the act in flight: P's.
  let closing = cell.close(&mut caught);
  assert_eq!((closing.rested, closing.in_flight), (None, Some(p)));

  // Another item's mark is handed back, and P's rests in the closed cell.
  let other = cell.withhold(owed(8, place(1, 8)));
  assert_eq!(
    other.as_ref().map_err(read),
    Err((8, place(1, 8), owed(8, place(1, 8)).fate()))
  );
  assert!(cell.withhold(owed(7, p)).is_ok());

  // The clone comes back, and P's mark joins the late marks inside that door: the cell then reads
  // closed, with nothing out.
  let late = LateMarks::new();
  let Err(back) = cell.put(1, None, &late) else {
    panic!("a closed cell hands the clone back");
  };
  assert_eq!(back.clone, 1);
  assert!(matches!(back.mark, Moved::Late));
  let mut drained = Vec::new();
  late.drain(&mut drained);
  assert_eq!(
    drained.iter().map(read).collect::<Vec<_>>(),
    [read(&owed(7, p))]
  );
  assert!(cell.withhold(owed(7, p)).is_err());
  assert_eq!(cell.close(&mut caught).in_flight, None);
  assert!(caught.is_empty());
}

#[test]
fn r22_a_clone_brought_back_to_a_closed_downstream_cell_is_handed_back() {
  let mut caught = Vec::new();
  let cell = DownstreamCell::<u32, u32>::new();
  assert_eq!(cell.fill(7, &mut caught), Ok(()));
  assert_eq!(came_out(cell.take(None)), Ok((7, false)));
  let closing = cell.close(&mut caught);
  assert_eq!((closing.rested, closing.in_flight), (None, None));

  let late = LateMarks::new();
  let Err(back) = cell.put(7, None, &late) else {
    panic!("a closed cell hands the clone back");
  };
  assert_eq!(back.clone, 7);
  assert!(matches!(back.mark, Moved::Nothing));
  assert!(late.close().is_empty());
  assert_eq!(came_out(cell.take(None)), Err("closed"));
  assert_eq!(cell.fill(8, &mut caught), Err(8));
  assert_eq!(cell.close(&mut caught).rested, None);
  assert!(caught.is_empty());
}

#[test]
fn a_downstream_cell_moves_between_its_states() {
  let mut caught = Vec::new();
  let empty = DownstreamCell::<u32, u32>::new;
  let resting = || {
    let cell = empty();
    assert_eq!(cell.fill(1, &mut Vec::new()), Ok(()));
    cell
  };
  let out = |named| {
    let cell = resting();
    assert_eq!(came_out(cell.take(named)), Ok((1, false)));
    cell
  };
  let closed = || {
    let cell = empty();
    assert_eq!(cell.close(&mut Vec::new()).rested, None);
    cell
  };

  // Empty.
  assert_eq!(came_out(empty().take(None)), Err("nothing"));
  assert_eq!(
    empty().look(Waker::noop(), &mut caught).ok(),
    Some(Looked::Empty)
  );
  assert_eq!(empty().pass_on(2, &mut caught), Err(2));
  assert!(empty().withhold(owed(1, place(0, 0))).is_err());
  assert!(!empty().is_parked());
  let cell = empty();
  assert_eq!(cell.close(&mut caught).rested, None);
  assert_eq!(came_out(cell.take(None)), Err("closed"));

  // Resting.
  assert_eq!(resting().fill(2, &mut caught), Err(2));
  assert_eq!(
    resting().look(Waker::noop(), &mut caught).ok(),
    Some(Looked::Filled)
  );
  assert_eq!(resting().pass_on(2, &mut caught), Err(2));
  assert!(resting().withhold(owed(1, place(0, 0))).is_err());
  let closing = resting().close(&mut caught);
  assert_eq!((closing.rested, closing.in_flight), (Some(1), None));

  // Out.
  assert_eq!(out(None).fill(2, &mut caught), Err(2));
  assert_eq!(
    out(None).look(Waker::noop(), &mut caught).ok(),
    Some(Looked::Filled)
  );
  assert_eq!(came_out(out(None).take(None)), Err("nothing"));
  assert_eq!(out(None).pass_on(2, &mut caught), Err(2));
  assert!(
    out(Some(place(0, 0)))
      .withhold(owed(1, place(0, 0)))
      .is_err()
  );
  let cell = out(None);
  assert!(cell.put(1, None, &LateMarks::new()).is_ok());
  assert_eq!(came_out(cell.take(None)), Ok((1, false)));
  let closing = out(Some(place(0, 3))).close(&mut caught);
  assert_eq!(
    (closing.rested, closing.in_flight),
    (None, Some(place(0, 3)))
  );

  // Closed.
  assert_eq!(closed().fill(1, &mut caught), Err(1));
  assert_eq!(
    closed().look(Waker::noop(), &mut caught).ok(),
    Some(Looked::Closed)
  );
  assert_eq!(closed().pass_on(1, &mut caught), Err(1));
  assert!(closed().withhold(owed(1, place(0, 0))).is_err());
  assert!(closed().put(1, None, &LateMarks::new()).is_err());
  let cell = closed();
  let closing = cell.close(&mut caught);
  assert_eq!((closing.rested, closing.in_flight), (None, None));
  assert_eq!(came_out(cell.take(None)), Err("closed"));
  assert!(caught.is_empty());
}

#[test]
fn late_marks_are_owed_until_they_are_drained() {
  let late = LateMarks::<u32>::new();
  assert!(late.push(owed(1, place(0, 1))).is_ok());
  assert!(late.push(owed(2, place(0, 2))).is_ok());
  let mut drained = Vec::new();
  late.drain(&mut drained);
  assert_eq!(
    drained.iter().map(read).collect::<Vec<_>>(),
    [read(&owed(1, place(0, 1))), read(&owed(2, place(0, 2)))]
  );
  // The list kept the room of the empty list it was swapped with, and owes nothing more.
  let mut again = Vec::new();
  late.drain(&mut again);
  assert!(again.is_empty());

  // A closed list answers what was left, and hands each later mark back.
  assert!(late.push(owed(3, place(0, 3))).is_ok());
  assert_eq!(
    late.close().iter().map(read).collect::<Vec<_>>(),
    [read(&owed(3, place(0, 3)))]
  );
  assert!(late.push(owed(4, place(0, 4))).is_err());
  assert!(late.close().is_empty());
  let mut after = Vec::new();
  late.drain(&mut after);
  assert!(after.is_empty());
}

#[test]
fn a_vacated_cell_waits_for_its_refill() {
  let mut caught = Vec::new();
  let cell = DownstreamCell::<u32, u32>::new();
  assert!(!cell.is_vacated(), "a cell that was never filled");
  assert_eq!(cell.fill(1, &mut caught), Ok(()));
  assert_eq!(came_out(cell.take(Some(place(0, 1)))), Ok((1, false)));
  // The member let its clone go, since its own code panicked.
  assert!(cell.vacate(&LateMarks::new()).is_ok());
  assert!(cell.is_vacated());

  // Until its refill the cell holds no clone: a take finds none, a look waits, and no door's
  // wait is parked.
  assert!(matches!(cell.take(None), Taken::Nothing));
  let (wakes, waker) = Counter::waker();
  assert_eq!(cell.look(&waker, &mut caught).ok(), Some(Looked::Empty));
  assert!(!cell.is_parked());
  assert_eq!(wakes.wakes(), 0);

  // The refill clears the word, and wakes the member that waits.
  assert_eq!(cell.fill(2, &mut caught), Ok(()));
  assert_eq!(wakes.wakes(), 1);
  assert!(!cell.is_vacated());
  assert_eq!(came_out(cell.take(None)), Ok((2, false)));
  assert!(caught.is_empty());
}

#[test]
fn a_vacated_cell_is_closed_as_an_empty_one_is() {
  let mut caught = Vec::new();
  let cell = DownstreamCell::<u32, u32>::new();
  assert_eq!(cell.fill(1, &mut caught), Ok(()));
  assert_eq!(came_out(cell.take(None)), Ok((1, false)));
  assert!(cell.vacate(&LateMarks::new()).is_ok());
  let (wakes, waker) = Counter::waker();
  assert_eq!(cell.look(&waker, &mut caught).ok(), Some(Looked::Empty));
  // The close wakes the member that waits, and the cell stays closed.
  assert!(cell.close(&mut caught).rested.is_none());
  assert_eq!(wakes.wakes(), 1);
  assert!(!cell.is_vacated());
  assert!(matches!(cell.take(None), Taken::Closed));
  assert_eq!(cell.fill(2, &mut caught), Err(2));
  assert!(caught.is_empty());
}

#[test]
fn a_vacate_after_a_close_hands_back_the_withheld_mark() {
  let mut caught = Vec::new();
  let p = place(1, 7);
  let cell = DownstreamCell::<u32, u32>::new();
  assert_eq!(cell.fill(1, &mut caught), Ok(()));
  assert_eq!(came_out(cell.take(Some(p))), Ok((1, false)));
  let closed = cell.close(&mut caught);
  assert!(closed.rested.is_none());
  assert_eq!(closed.in_flight, Some(p));
  assert!(cell.withhold(owed(7, p)).is_ok());

  // The clone was let go: the mark that the driver left for its act joins the late marks inside
  // that door.
  let late = LateMarks::new();
  match cell.vacate(&late) {
    Err(Moved::Late) => {}
    Err(Moved::Nothing | Moved::Finished(_)) => panic!("the withheld mark joins the late marks"),
    Ok(()) => panic!("a closed cell is not vacated"),
  }
  let mut drained = Vec::new();
  late.drain(&mut drained);
  assert_eq!(
    drained.iter().map(read).collect::<Vec<_>>(),
    [read(&owed(7, p))]
  );
  assert!(!cell.is_vacated());
  // The cell reads closed, with nothing out: a second vacate finds no mark.
  assert!(matches!(cell.vacate(&late), Err(Moved::Nothing)));
  assert!(matches!(cell.take(None), Taken::Closed));
  assert!(caught.is_empty());
}

#[test]
fn a_waker_clone_that_panics_leaves_the_wait_in_its_cell() {
  let (_tx, rx) = channel(4);
  let cell = filled(rx);
  let mut batch = Vec::new();
  let mut caught = Vec::new();

  // The first poll of the wait clones its waker, and that clone panics: the panic goes on to the
  // poll's caller, and the wait rests in the cell all the same, with its receiver.
  let (_, waker) = Counter::waker();
  panic_at_the_next_clone();
  let unwound = catch_unwind(AssertUnwindSafe(|| {
    poll(&cell, &waker, &mut batch, &mut caught)
  }));
  match unwound {
    Ok(polled) => panic!("the clone's panic goes on: {polled:?}"),
    Err(payload) => assert_eq!(message(&*payload), "a waker's clone that panics"),
  }
  assert!(cell.is_parked());
  assert!(caught.is_empty());

  // The next poll goes on from the wait that rests there, with a waker that it keeps.
  let (_, waker) = Counter::waker();
  assert_eq!(poll(&cell, &waker, &mut batch, &mut caught), Poll::Pending);
  assert!(cell.is_parked());
}

#[test]
fn a_kept_waker_stays_where_the_clone_of_its_replacement_panics() {
  let mut caught = Vec::new();
  let (kept_wakes, kept) = Counter::waker();
  let (_, other) = Counter::waker();
  panic_at_the_next_clone();
  match keep(Some(kept.clone()), &other, &mut caught) {
    Err((Some(back), payload)) => {
      assert_eq!(message(&*payload), "a waker's clone that panics");
      // The waker handed back is the kept one: its wake is the kept one's. `will_wake` would say
      // so on most builds, but it only does its best, and reads a clone as another under Miri.
      assert_eq!(kept_wakes.wakes(), 0);
      back.wake();
      assert_eq!(kept_wakes.wakes(), 1);
    }
    Err((None, _)) => panic!("the kept waker is handed back"),
    Ok(_) => panic!("the clone panicked"),
  }
  assert!(caught.is_empty());
}

#[test]
fn a_parked_take_whose_quota_moved_takes_again_under_the_new_quota() {
  let (tx, rx) = channel(4);
  let cell = filled(rx);
  let (_, waker) = Counter::waker();
  let cx = &mut Context::from_waker(&waker);
  let (mut batch, mut caught) = (Vec::new(), Vec::new());
  // The member parks under a cap of four, the quota's first version.
  assert_eq!(
    cell.poll_take(cx, &mut batch, &Quota::up_to(4), 0, &mut caught),
    Poll::Pending
  );
  assert!(cell.is_parked());
  // Four items come, and the cap is lowered to one: the quota's version moves.
  for item in 1..=4 {
    assert!(tx.try_send(Priority::Batch, item).is_ok());
  }
  // The next take reads the new quota: the parked wait ends, and the take receives one item.
  assert_eq!(
    cell.poll_take(cx, &mut batch, &Quota::up_to(1), 1, &mut caught),
    Poll::Ready(Took::Work)
  );
  assert_eq!(items(&batch), [1]);
  assert!(caught.is_empty());
  assert!(!cell.is_parked());
}

#[test]
fn a_flushs_waiter_rests_apart_from_a_doors_wait_and_a_close_wakes_it() {
  let mut caught = Vec::new();
  let late = LateMarks::new();
  let (wakes, waiter) = Counter::waker();

  // A pending flush puts its clone back with its waiter, in the same hold. No door's wait reads
  // parked, so a pass changes nothing; a mark takes the clone out and puts it back, and the waiter
  // stays; and a close wakes it.
  let cell = DownstreamCell::<u32, u32>::new();
  assert_eq!(cell.fill(1, &mut caught), Ok(()));
  assert_eq!(came_out(cell.take(None)), Ok((1, false)));
  assert!(matches!(
    cell.put_flushed(1, None, Some(waiter.clone()), &late),
    Ok(None)
  ));
  assert!(!cell.is_parked());
  assert_eq!(cell.pass_on(2, &mut caught), Err(2));
  assert_eq!(came_out(cell.take(None)), Ok((1, false)));
  assert!(cell.put(1, None, &late).is_ok());
  assert_eq!(wakes.wakes(), 0);
  assert_eq!(cell.close(&mut caught).rested, Some(1));
  assert_eq!(wakes.wakes(), 1);

  // A close while the clone is out for another act wakes it too.
  let cell = DownstreamCell::<u32, u32>::new();
  assert_eq!(cell.fill(1, &mut caught), Ok(()));
  assert_eq!(came_out(cell.take(None)), Ok((1, false)));
  assert!(
    cell
      .put_flushed(1, None, Some(waiter.clone()), &late)
      .is_ok()
  );
  assert_eq!(came_out(cell.take(Some(place(0, 1)))), Ok((1, false)));
  assert!(cell.close(&mut caught).rested.is_none());
  assert_eq!(wakes.wakes(), 2);
  assert!(cell.put(1, None, &late).is_err());

  // A flush that is done takes the waiter away, and hands it back: a close then wakes nobody.
  let cell = DownstreamCell::<u32, u32>::new();
  assert_eq!(cell.fill(1, &mut caught), Ok(()));
  assert_eq!(came_out(cell.take(None)), Ok((1, false)));
  assert!(
    cell
      .put_flushed(1, None, Some(waiter.clone()), &late)
      .is_ok()
  );
  assert_eq!(came_out(cell.take(None)), Ok((1, false)));
  let Ok(Some(before)) = cell.put_flushed(1, None, None, &late) else {
    panic!("the waiter that rested is handed back");
  };
  #[cfg(not(miri))]
  assert!(before.will_wake(&waiter));
  drop(before);
  assert_eq!(cell.close(&mut caught).rested, Some(1));
  assert_eq!(wakes.wakes(), 2);

  // A closed cell hands the waiter back with the clone, unwoken.
  let cell = DownstreamCell::<u32, u32>::new();
  assert_eq!(cell.fill(1, &mut caught), Ok(()));
  assert_eq!(came_out(cell.take(None)), Ok((1, false)));
  assert!(cell.close(&mut caught).rested.is_none());
  let Err((back, Some(_))) = cell.put_flushed(1, None, Some(waiter.clone()), &late) else {
    panic!("a closed cell hands the clone and the waiter back");
  };
  assert_eq!(back.clone, 1);
  assert_eq!(wakes.wakes(), 2);
  assert!(caught.is_empty());
}

#[test]
fn a_pass_wakes_the_waiter_of_a_flush_of_the_clone_it_changes() {
  let mut caught = Vec::new();
  let late = LateMarks::new();
  let (doors, door) = Counter::waker();
  let (wakes, waiter) = Counter::waker();
  // A door's wait is parked in the clone, and a member waits on a flush of it.
  let cell = parked(&door);
  let Taken::Held((clone, kept)) = cell.take(None) else {
    panic!("the clone rests in its cell");
  };
  assert!(
    cell
      .put_flushed(clone, kept, Some(waiter.clone()), &late)
      .is_ok()
  );
  assert!(cell.is_parked());
  // The pass changes the clone, and wakes both: the flush's next poll flushes the fresh one.
  assert_eq!(cell.pass_on(2, &mut caught), Ok(1));
  assert_eq!(doors.wakes(), 1);
  assert_eq!(wakes.wakes(), 1);
  assert!(!cell.is_parked());
  assert_eq!(cell.close(&mut caught).rested, Some(2));
  assert_eq!(doors.wakes(), 1);
  assert_eq!(wakes.wakes(), 1);
  assert!(caught.is_empty());
}

#[test]
fn a_vacated_cell_keeps_a_flushs_waiter_for_its_refill_or_its_close() {
  let mut caught = Vec::new();
  let late = LateMarks::new();
  let (wakes, waiter) = Counter::waker();
  for close in [false, true] {
    let cell = DownstreamCell::<u32, u32>::new();
    assert_eq!(cell.fill(1, &mut caught), Ok(()));
    assert_eq!(came_out(cell.take(None)), Ok((1, false)));
    assert!(
      cell
        .put_flushed(1, None, Some(waiter.clone()), &late)
        .is_ok()
    );
    // The clone is out for an act, and is let go: the cell is vacated, and the waiter waits on.
    assert_eq!(came_out(cell.take(Some(place(0, 1)))), Ok((1, false)));
    assert!(cell.vacate(&late).is_ok());
    let before = wakes.wakes();
    if close {
      assert!(cell.close(&mut caught).rested.is_none());
    } else {
      assert_eq!(cell.fill(2, &mut caught), Ok(()));
    }
    assert_eq!(wakes.wakes(), before + 1);
  }
  assert!(caught.is_empty());
}

#[test]
fn a_flushs_take_reads_whether_its_waiter_wakes_the_polls_waker() {
  let mut caught = Vec::new();
  let late = LateMarks::new();
  let (_, first) = Counter::waker();
  let (_, second) = Counter::waker();
  let cell = DownstreamCell::<u32, u32>::new();
  assert_eq!(cell.fill(1, &mut caught), Ok(()));

  // No waiter rests here yet.
  let Taken::Held((clone, parked, kept)) = cell.take_flushing(&first) else {
    panic!("the clone rests in its cell");
  };
  assert!(!kept);
  assert!(
    cell
      .put_flushed(clone, parked, Some(first.clone()), &late)
      .is_ok()
  );
  // The waiter that rests here wakes the same waker, and no other; either way it stays.
  let Taken::Held((clone, parked, kept)) = cell.take_flushing(&first) else {
    panic!("the clone rests in its cell");
  };
  #[cfg(not(miri))]
  assert!(kept);
  assert!(cell.put(clone, parked, &late).is_ok());
  let Taken::Held((clone, parked, kept)) = cell.take_flushing(&second) else {
    panic!("the clone rests in its cell");
  };
  assert!(!kept);
  assert!(cell.put(clone, parked, &late).is_ok());

  // A clone that is out, and a closed cell, answer as a take does.
  let Taken::Held((clone, parked)) = cell.take(None) else {
    panic!("the clone rests in its cell");
  };
  assert!(matches!(cell.take_flushing(&first), Taken::Nothing));
  assert!(cell.put(clone, parked, &late).is_ok());
  assert_eq!(cell.close(&mut caught).rested, Some(1));
  assert!(matches!(cell.take_flushing(&first), Taken::Closed));
  assert!(caught.is_empty());
}

// `will_wake` compares two wakers by their data and the address of their vtable, which Miri does
// not keep the same from one clone to the next: the law reads that comparison, and runs natively.
#[test]
#[cfg_attr(miri, ignore)]
fn a_pass_and_a_close_wake_one_waiter_once() {
  let mut caught = Vec::new();
  let late = LateMarks::new();
  let (wakes, waker) = Counter::waker();
  for pass in [true, false] {
    // A door's wait is parked in the clone, and a flush of it waits, both with the same waker.
    let cell = parked(&waker);
    let Taken::Held((clone, kept)) = cell.take(None) else {
      panic!("the clone rests in its cell");
    };
    assert!(
      cell
        .put_flushed(clone, kept, Some(waker.clone()), &late)
        .is_ok()
    );
    let before = wakes.wakes();
    if pass {
      assert_eq!(cell.pass_on(2, &mut caught), Ok(1));
    } else {
      assert_eq!(cell.close(&mut caught).rested, Some(1));
    }
    assert_eq!(wakes.wakes(), before + 1, "one wake for one waiter");
  }
  assert!(caught.is_empty());
}

#[test]
fn a_close_and_a_pass_wake_every_waiter_before_a_waker_goes() {
  let mut caught = Vec::new();
  let late = LateMarks::new();
  for pass in [true, false] {
    let (wakes, waiter) = Counter::waker();
    // How often the flush's waiter was woken when the door's waker went.
    let seen = Arc::new(AtomicUsize::new(usize::MAX));
    let cell = DownstreamCell::<u32, u32>::new();
    assert_eq!(cell.fill(1, &mut caught), Ok(()));
    {
      // A door's wait is parked in the clone, with a waker whose last copy the cell keeps; and a
      // member waits on a flush of it, with another.
      let (wakes, seen) = (Arc::clone(&wakes), Arc::clone(&seen));
      let door = DropsWith::waker(move || seen.store(wakes.wakes(), Ordering::SeqCst));
      assert_eq!(came_out(cell.take(None)), Ok((1, false)));
      assert!(
        cell
          .put_flushed(1, Some(door.clone()), Some(waiter.clone()), &late)
          .is_ok()
      );
    }
    if pass {
      assert_eq!(cell.pass_on(2, &mut caught), Ok(1));
    } else {
      assert_eq!(cell.close(&mut caught).rested, Some(1));
    }
    assert_eq!(wakes.wakes(), 1);
    assert_eq!(
      seen.load(Ordering::SeqCst),
      1,
      "every waiter was woken before the door's waker went"
    );
  }
  assert!(caught.is_empty());
}

/// Test reserve that records drops or panics on release.
struct TestReserve {
  id: u32,
  on_drop: Option<Box<dyn FnOnce() + Send>>,
}

impl TestReserve {
  fn new(id: u32) -> Self {
    Self { id, on_drop: None }
  }

  fn with_drop(id: u32, hook: impl FnOnce() + Send + 'static) -> Self {
    Self {
      id,
      on_drop: Some(Box::new(hook)),
    }
  }
}

impl Drop for TestReserve {
  fn drop(&mut self) {
    if let Some(hook) = self.on_drop.take() {
      hook();
    }
  }
}

impl crate::requests::ReleaseReserve for TestReserve {
  fn release(self, caught: &mut Vec<Caught>) {
    let_go(self, CallbackKind::Waker, caught);
  }
}

fn empty_request_cell() -> crate::requests::RequestCell<TestReserve, u32> {
  crate::requests::RequestCell::new()
}

fn reserve_request_cell(id: u32, waker: Waker) -> crate::requests::RequestCell<TestReserve, u32> {
  let cell = empty_request_cell();
  assert!(
    cell
      .park(
        crate::requests::ParkedRequest::Reserve(TestReserve::new(id)),
        waker
      )
      .is_ok()
  );
  cell
}

fn reply_request_cell(id: u32, waker: Waker) -> crate::requests::RequestCell<TestReserve, u32> {
  let cell = empty_request_cell();
  assert!(
    cell
      .park(crate::requests::ParkedRequest::Reply(id), waker)
      .is_ok()
  );
  cell
}

fn closed_request_cell() -> crate::requests::RequestCell<TestReserve, u32> {
  let cell = empty_request_cell();
  assert_eq!(cell.close(&mut Vec::new()), None);
  cell
}

#[test]
fn a_request_cell_moves_between_its_four_states() {
  use crate::requests::{ParkError, ParkedRequest};

  let mut caught = Vec::new();
  let noop = Waker::noop();

  // Empty.
  let cell = empty_request_cell();
  assert!(!cell.is_parked());
  assert!(!cell.has_parked());
  assert!(!cell.is_closed());
  assert!(matches!(cell.take(), Taken::Nothing));
  assert!(!cell.pass_on(&mut caught));
  assert_eq!(cell.close(&mut caught), None);
  assert!(cell.is_closed());
  assert!(matches!(cell.take(), Taken::Closed));

  // Reserve.
  let cell = reserve_request_cell(1, noop.clone());
  assert!(cell.is_parked());
  assert!(cell.has_parked());
  assert!(!cell.is_closed());
  assert!(matches!(
    cell.park(ParkedRequest::Reserve(TestReserve::new(2)), noop.clone()),
    Err(ParkError::Occupied(ParkedRequest::Reserve(res), _)) if res.id == 2
  ));
  assert!(matches!(
    cell.park(ParkedRequest::Reply(9), noop.clone()),
    Err(ParkError::Occupied(ParkedRequest::Reply(9), _))
  ));
  assert!(matches!(
    cell.take(),
    Taken::Held((ParkedRequest::Reserve(res), _)) if res.id == 1
  ));
  assert!(!cell.is_parked());
  assert!(!cell.has_parked());
  assert!(matches!(cell.take(), Taken::Nothing));

  // Reply.
  let cell = reply_request_cell(42, noop.clone());
  assert!(!cell.is_parked(), "a parked reply does not read as parked");
  assert!(cell.has_parked());
  assert!(!cell.is_closed());
  assert!(matches!(
    cell.park(ParkedRequest::Reserve(TestReserve::new(3)), noop.clone()),
    Err(ParkError::Occupied(ParkedRequest::Reserve(res), _)) if res.id == 3
  ));
  assert!(!cell.pass_on(&mut caught), "pass_on leaves a parked reply");
  assert!(cell.has_parked());
  assert!(matches!(
    cell.take(),
    Taken::Held((ParkedRequest::Reply(42), _))
  ));
  assert!(!cell.has_parked());
  assert!(matches!(cell.take(), Taken::Nothing));

  // Closed.
  let cell = closed_request_cell();
  assert!(!cell.is_parked());
  assert!(!cell.has_parked());
  assert!(cell.is_closed());
  assert!(matches!(
    cell.park(ParkedRequest::Reserve(TestReserve::new(4)), noop.clone()),
    Err(ParkError::Closed(ParkedRequest::Reserve(res), _)) if res.id == 4
  ));
  assert!(matches!(
    cell.park(ParkedRequest::Reply(7), noop.clone()),
    Err(ParkError::Closed(ParkedRequest::Reply(7), _))
  ));
  assert!(!cell.pass_on(&mut caught));
  assert_eq!(cell.close(&mut caught), None);
  assert!(matches!(cell.take(), Taken::Closed));
  assert!(caught.is_empty());
}

#[test]
fn a_request_cells_pass_wakes_its_parked_reserve() {
  use crate::requests::{ParkedRequest, RequestCell};

  let mut caught = Vec::new();
  let (wakes, waker) = Counter::waker();
  let wakes_at_release = Arc::new(AtomicUsize::new(usize::MAX));
  let released = Arc::new(AtomicUsize::new(0));
  let cell = RequestCell::<TestReserve, u32>::new();
  {
    let wakes = Arc::clone(&wakes);
    let wakes_at_release = Arc::clone(&wakes_at_release);
    let released = Arc::clone(&released);
    assert!(
      cell
        .park(
          ParkedRequest::Reserve(TestReserve::with_drop(1, move || {
            wakes_at_release.store(wakes.wakes(), Ordering::SeqCst);
            released.fetch_add(1, Ordering::SeqCst);
          })),
          waker.clone(),
        )
        .is_ok()
    );
  }
  assert!(cell.pass_on(&mut caught));
  assert_eq!(released.load(Ordering::SeqCst), 1);
  assert_eq!(
    wakes_at_release.load(Ordering::SeqCst),
    0,
    "the reserve is released before the parked waker is woken"
  );
  assert_eq!(wakes.wakes(), 1);
  assert!(!cell.is_parked());
  assert!(!cell.has_parked());
  assert!(!cell.is_closed());
  assert!(caught.is_empty());

  // A reply stays on pass_on, and wakes nobody.
  assert!(cell.park(ParkedRequest::Reply(99), waker.clone()).is_ok());
  assert!(!cell.pass_on(&mut caught));
  assert_eq!(wakes.wakes(), 1);
  assert!(matches!(
    cell.take(),
    Taken::Held((ParkedRequest::Reply(99), _))
  ));

  // A reserve whose release panics still wakes its parked waker, and records the panic as Waker.
  assert!(
    cell
      .park(
        ParkedRequest::Reserve(TestReserve::with_drop(2, || {
          panic!("next waiter's waker panicked");
        })),
        waker,
      )
      .is_ok()
  );
  assert!(cell.pass_on(&mut caught));
  assert_eq!(wakes.wakes(), 2);
  assert_eq!(caught.len(), 1);
  assert_eq!(caught[0].call, CallbackKind::Waker);
}

#[test]
fn a_request_cells_close_wakes_what_is_parked() {
  use crate::requests::{ParkedRequest, RequestCell};

  let mut caught = Vec::new();

  // Closing over a parked reserve releases it at once (returns None) and wakes its waker once.
  let (wakes, waker) = Counter::waker();
  let released = Arc::new(AtomicUsize::new(0));
  let cell = RequestCell::<TestReserve, u32>::new();
  {
    let released = Arc::clone(&released);
    assert!(
      cell
        .park(
          ParkedRequest::Reserve(TestReserve::with_drop(1, move || {
            released.fetch_add(1, Ordering::SeqCst);
          })),
          waker,
        )
        .is_ok()
    );
  }
  assert_eq!(cell.close(&mut caught), None);
  assert_eq!(released.load(Ordering::SeqCst), 1);
  assert_eq!(wakes.wakes(), 1);
  assert!(cell.is_closed());
  assert!(caught.is_empty());

  // Closing over a parked reply wakes its waker once and hands the reply back undropped.
  let (wakes, waker) = Counter::waker();
  let dropped = Arc::new(AtomicUsize::new(0));
  let cell = RequestCell::<TestReserve, DropsWith>::new();
  let reply = DropsWith::new({
    let dropped = Arc::clone(&dropped);
    move || {
      dropped.fetch_add(1, Ordering::SeqCst);
    }
  });
  assert!(cell.park(ParkedRequest::Reply(reply), waker).is_ok());
  let returned = cell.close(&mut caught);
  assert!(returned.is_some());
  assert_eq!(wakes.wakes(), 1);
  assert_eq!(dropped.load(Ordering::SeqCst), 0);
  assert!(cell.is_closed());
  drop(returned);
  assert_eq!(dropped.load(Ordering::SeqCst), 1);
  assert!(caught.is_empty());
}

#[test]
fn r27_a_reserve_brought_back_to_a_closed_request_cell_is_handed_back() {
  use crate::requests::{ParkError, ParkedRequest, RequestCell};

  let cell = RequestCell::<TestReserve, u32>::new();
  assert!(
    cell
      .park(
        ParkedRequest::Reserve(TestReserve::new(7)),
        Waker::noop().clone()
      )
      .is_ok()
  );
  let Taken::Held((ParkedRequest::Reserve(reserve), waker)) = cell.take() else {
    panic!("the reserve rests in its cell");
  };
  assert_eq!(cell.close(&mut Vec::new()), None);
  assert!(matches!(
    cell.park(ParkedRequest::Reserve(reserve), waker),
    Err(ParkError::Closed(ParkedRequest::Reserve(res), _)) if res.id == 7
  ));
  assert!(cell.is_closed());
  assert!(!cell.is_parked());
  assert!(!cell.has_parked());
}

#[test]
fn a_request_cell_dropped_unclosed_never_unwinds() {
  use crate::requests::{ParkedRequest, RequestCell};

  let reserve_cell = RequestCell::<TestReserve, DropsWith>::new();
  assert!(
    reserve_cell
      .park(
        ParkedRequest::Reserve(TestReserve::with_drop(1, || panic!("reserve drop panic"))),
        DropsWith::waker(|| panic!("waker drop panic")),
      )
      .is_ok()
  );
  assert!(catch_unwind(AssertUnwindSafe(move || drop(reserve_cell))).is_ok());

  let reply_cell = RequestCell::<TestReserve, DropsWith>::new();
  assert!(
    reply_cell
      .park(
        ParkedRequest::Reply(DropsWith::new(|| panic!("reply drop panic"))),
        DropsWith::waker(|| panic!("waker drop panic")),
      )
      .is_ok()
  );
  assert!(catch_unwind(AssertUnwindSafe(move || drop(reply_cell))).is_ok());
}

#[derive(Clone, Copy)]
struct AlphaService;

impl crate::Service for AlphaService {
  type Request = u32;
  type Response = u32;
  type Error = ();
  type Fault = ();
  type Lane = Priority;
}

#[derive(Clone, Copy)]
struct BetaService;

impl crate::Service for BetaService {
  type Request = u32;
  type Response = u32;
  type Error = ();
  type Fault = ();
  type Lane = Priority;
}

#[derive(Clone, Copy)]
struct GammaService;

impl crate::Service for GammaService {
  type Request = u32;
  type Response = u32;
  type Error = ();
  type Fault = ();
  type Lane = Priority;
}

struct DummyServiceReserve;

impl crate::requests::ReleaseReserve for DummyServiceReserve {
  fn release(self, _caught: &mut Vec<Caught>) {}
}

impl<K: crate::Service> crate::requests::ReserveImpl<K> for DummyServiceReserve {
  fn poll_and_send(
    &mut self,
    _cx: &mut core::task::Context<'_>,
    _request: &mut Option<K::Request>,
    _caught: &mut Vec<Caught>,
  ) -> crate::requests::ReservePoll<K> {
    crate::requests::ReservePoll::Pending
  }
}

struct MockServiceHandle {
  started: Arc<AtomicUsize>,
  refusing: Arc<AtomicBool>,
  on_drop: Option<Box<dyn FnOnce() + Send + Sync>>,
}

impl MockServiceHandle {
  fn new(
    started: Arc<AtomicUsize>,
    refusing: Arc<AtomicBool>,
    on_drop: impl FnOnce() + Send + Sync + 'static,
  ) -> Self {
    Self {
      started,
      refusing,
      on_drop: Some(Box::new(on_drop)),
    }
  }
}

impl Drop for MockServiceHandle {
  fn drop(&mut self) {
    if let Some(hook) = self.on_drop.take() {
      hook();
    }
  }
}

impl<K: crate::Service> crate::requests::ServiceHandle<K> for MockServiceHandle {
  fn refusal(&self) -> Option<crate::Refused> {
    if self.refusing.load(Ordering::SeqCst) {
      Some(crate::Refused::Stopped(crate::Stopping::Graceful))
    } else {
      None
    }
  }

  fn start_reserve(
    &self,
    _lane: K::Lane,
  ) -> Result<crate::requests::StartedReserve<K>, Box<crate::Refused>> {
    if let Some(refused) = <Self as crate::requests::ServiceHandle<K>>::refusal(self) {
      return Err(Box::new(refused));
    }
    self.started.fetch_add(1, Ordering::SeqCst);
    Ok(crate::requests::StartedReserve::from_impl(
      DummyServiceReserve,
    ))
  }
}

#[test]
fn a_service_cell_opens_looks_up_reserves_and_closes() {
  use crate::requests::{ServiceCell, ServiceCellBuilder, ServiceRefusal};

  // Empty cell: open, undeclared for every key.
  let empty = ServiceCell::empty();
  assert!(!empty.is_closed());
  assert!(matches!(
    empty.probe::<AlphaService>(),
    Err(ServiceRefusal::Undeclared)
  ));
  assert!(matches!(
    empty.reserve::<AlphaService>(Priority::Batch),
    Err(ServiceRefusal::Undeclared)
  ));
  empty.close();
  assert!(empty.is_closed());

  // Duplicate declaration replaces the earlier handle and returns it; handles drop outside lock.
  let alpha1_started = Arc::new(AtomicUsize::new(0));
  let alpha2_started = Arc::new(AtomicUsize::new(0));
  let beta_started = Arc::new(AtomicUsize::new(0));
  let beta_refusing = Arc::new(AtomicBool::new(false));
  let alpha1_dropped = Arc::new(AtomicUsize::new(0));
  let alpha2_dropped = Arc::new(AtomicUsize::new(0));
  let beta_dropped = Arc::new(AtomicUsize::new(0));
  let closed_seen_in_drop = Arc::new(AtomicBool::new(false));

  let cell_slot: Arc<std::sync::Mutex<Option<Arc<ServiceCell>>>> =
    Arc::new(std::sync::Mutex::new(None));

  let mut builder = ServiceCellBuilder::new();
  let first = builder.insert::<AlphaService>(MockServiceHandle::new(
    Arc::clone(&alpha1_started),
    Arc::new(AtomicBool::new(false)),
    {
      let alpha1_dropped = Arc::clone(&alpha1_dropped);
      move || {
        alpha1_dropped.fetch_add(1, Ordering::SeqCst);
      }
    },
  ));
  assert!(first.is_none());

  let replaced = builder.insert::<AlphaService>(MockServiceHandle::new(
    Arc::clone(&alpha2_started),
    Arc::new(AtomicBool::new(false)),
    {
      let alpha2_dropped = Arc::clone(&alpha2_dropped);
      let closed_seen_in_drop = Arc::clone(&closed_seen_in_drop);
      let cell_slot = Arc::clone(&cell_slot);
      move || {
        if let Some(cell) = cell_slot.lock().unwrap().as_ref() {
          // Reading `is_closed` inside the handle's drop proves the drop runs outside the lock.
          closed_seen_in_drop.store(cell.is_closed(), Ordering::SeqCst);
        }
        alpha2_dropped.fetch_add(1, Ordering::SeqCst);
      }
    },
  ));
  assert!(replaced.is_some());
  assert_eq!(alpha1_dropped.load(Ordering::SeqCst), 0);
  drop(replaced);
  assert_eq!(alpha1_dropped.load(Ordering::SeqCst), 1);

  assert!(
    builder
      .insert::<BetaService>(MockServiceHandle::new(
        Arc::clone(&beta_started),
        Arc::clone(&beta_refusing),
        {
          let beta_dropped = Arc::clone(&beta_dropped);
          move || {
            beta_dropped.fetch_add(1, Ordering::SeqCst);
          }
        },
      ))
      .is_none()
  );

  let cell = Arc::new(builder.build());
  *cell_slot.lock().unwrap() = Some(Arc::clone(&cell));

  // Declared services succeed; undeclared fails at once.
  assert!(cell.probe::<AlphaService>().is_ok());
  assert!(cell.reserve::<AlphaService>(Priority::Batch).is_ok());
  assert_eq!(alpha1_started.load(Ordering::SeqCst), 0);
  assert_eq!(alpha2_started.load(Ordering::SeqCst), 1);
  assert!(matches!(
    cell.probe::<GammaService>(),
    Err(ServiceRefusal::Undeclared)
  ));

  // A refusing service is refused by both probe and reserve without starting a reserve.
  beta_refusing.store(true, Ordering::SeqCst);
  assert!(matches!(
    cell.probe::<BetaService>(),
    Err(ServiceRefusal::Refused(refused))
      if matches!(*refused, crate::Refused::Stopped(crate::Stopping::Graceful))
  ));
  assert!(matches!(
    cell.reserve::<BetaService>(Priority::Batch),
    Err(ServiceRefusal::Refused(refused))
      if matches!(*refused, crate::Refused::Stopped(crate::Stopping::Graceful))
  ));
  assert_eq!(beta_started.load(Ordering::SeqCst), 0);

  // Close releases every handle at once, outside the cell's lock.
  cell.close();
  assert!(cell.is_closed());
  assert!(closed_seen_in_drop.load(Ordering::SeqCst));
  assert_eq!(alpha2_dropped.load(Ordering::SeqCst), 1);
  assert_eq!(beta_dropped.load(Ordering::SeqCst), 1);
  assert!(matches!(
    cell.probe::<AlphaService>(),
    Err(ServiceRefusal::Undeclared)
  ));
  assert!(matches!(
    cell.reserve::<AlphaService>(Priority::Batch),
    Err(ServiceRefusal::Undeclared)
  ));
  // Closing a closed cell does nothing.
  cell.close();
  assert_eq!(alpha2_dropped.load(Ordering::SeqCst), 1);
  assert_eq!(beta_dropped.load(Ordering::SeqCst), 1);
  *cell_slot.lock().unwrap() = None;
}

#[test]
fn a_service_cell_close_and_drop_never_unwind() {
  use crate::requests::ServiceCellBuilder;

  let mut builder = ServiceCellBuilder::new();
  builder.insert::<AlphaService>(MockServiceHandle::new(
    Arc::new(AtomicUsize::new(0)),
    Arc::new(AtomicBool::new(false)),
    || panic!("service handle drop panic on close"),
  ));
  let cell = builder.build();
  assert!(catch_unwind(AssertUnwindSafe(|| cell.close())).is_ok());
  assert!(cell.is_closed());

  let mut builder = ServiceCellBuilder::new();
  builder.insert::<AlphaService>(MockServiceHandle::new(
    Arc::new(AtomicUsize::new(0)),
    Arc::new(AtomicBool::new(false)),
    || panic!("service handle drop panic on drop"),
  ));
  let cell = builder.build();
  assert!(catch_unwind(AssertUnwindSafe(move || drop(cell))).is_ok());
}
