#![allow(
  dead_code,
  reason = "the tests' own parties: a door that only a later law calls is still theirs"
)]
//! The tests' own parties: an item and its claim, the node below with its edges, a suspects lane,
//! and a waker that counts. They write what they do into one log of their law's. They use std's
//! locks alone, so that they compile under `--cfg loom` as they are.

use core::{
  mem,
  num::NonZeroUsize,
  task::{Context, Poll, Waker},
};
use std::{
  collections::{BTreeMap, VecDeque},
  sync::{
    Arc, Mutex, MutexGuard, PoisonError,
    atomic::{AtomicBool, AtomicUsize, Ordering},
  },
  task::Wake,
};

use fairlane::{LaneOptions, Policy, Receiver, Sender};

use crate::{
  Claim, Downstream, DownstreamClosed, Fate, Fingerprint, Limit, Machine, Member, Outcome,
  OutcomeKind, Parent, Priority, TeamOptions, Unanswered, Width,
  driver::Record,
  member::Mark,
  pooled::{self, Band, Banded, Caps, Envelope, Inlet, InletSender, Resolved, Suspects, Unsent},
  quarantine::Quarantine,
  reorder::Reorder,
  ways::Pool,
};

/// A count of the claims that a law's team settled, and what it read at each drop that the law
/// watches: whether every reply was made before the first drop.
#[derive(Clone, Default)]
pub(crate) struct Settling(Arc<Tally>);

/// What a [`Settling`] counts.
#[derive(Default)]
struct Tally {
  /// How many claims were settled.
  settled: AtomicUsize,
  /// Every watched drop, in order: its name, and how many claims were settled by then.
  drops: Mutex<Vec<(&'static str, usize)>>,
}

impl Settling {
  /// A claim that counts its settlement; its origins are watched, as `origin`.
  pub(crate) fn claim(&self) -> CountsSettled {
    CountsSettled(self.clone())
  }

  /// A value whose drop, named `name`, notes how many claims were settled by then.
  pub(crate) fn watch(&self, name: &'static str) -> Watched {
    Watched {
      name,
      settling: self.clone(),
    }
  }

  /// Every watched drop, in order: its name, and how many claims were settled by then.
  pub(crate) fn drops(&self) -> Vec<(&'static str, usize)> {
    lock(&self.0.drops).clone()
  }
}

/// A claim of [`Settling`]'s.
pub(crate) struct CountsSettled(Settling);

impl Claim for CountsSettled {
  type Answer = u64;
  type Fault = Watched;
  type Origin = Watched;

  fn origin(&self) -> Watched {
    self.0.watch("origin")
  }

  fn settle(self, _: Outcome<u64, Watched>) {
    self.0.0.settled.fetch_add(1, Ordering::SeqCst);
  }
}

/// A value of [`Settling`]'s whose drop is noted.
#[derive(Clone)]
pub(crate) struct Watched {
  name: &'static str,
  settling: Settling,
}

impl core::fmt::Display for Watched {
  fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
    f.write_str(self.name)
  }
}

impl Drop for Watched {
  fn drop(&mut self) {
    let tally = &self.settling.0;
    let settled = tally.settled.load(Ordering::SeqCst);
    lock(&tally.drops).push((self.name, settled));
  }
}

/// The label of the tests' teams.
pub(crate) const LABEL: &str = "decode";

/// Locks a lock of the tests', reading through a poison: a law that failed while it held one
/// leaves the next reading whole.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
  mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A waker that counts how often it was woken.
#[derive(Debug, Default)]
pub(crate) struct Counter(AtomicUsize);

impl Counter {
  /// A counter, and a waker that counts on it.
  pub(crate) fn waker() -> (Arc<Self>, Waker) {
    let counter = Arc::new(Self::default());
    let waker = Waker::from(Arc::clone(&counter));
    (counter, waker)
  }

  /// How often its waker was woken.
  pub(crate) fn wakes(&self) -> usize {
    self.0.load(Ordering::SeqCst)
  }
}

impl Wake for Counter {
  fn wake(self: Arc<Self>) {
    self.wake_by_ref();
  }

  fn wake_by_ref(self: &Arc<Self>) {
    self.0.fetch_add(1, Ordering::SeqCst);
  }
}

/// A waker whose drop runs a hook, once, as its last copy goes: a caller's waker whose
/// destructor reads, or waits for, what the crate did before it. A wake of it does nothing.
pub(crate) struct DropsWith(Mutex<Option<Box<dyn FnOnce() + Send>>>);

impl DropsWith {
  /// A value whose drop runs `hook` once.
  pub(crate) fn new(hook: impl FnOnce() + Send + 'static) -> Self {
    Self(Mutex::new(Some(Box::new(hook))))
  }

  /// A waker whose last copy's drop runs `hook`.
  pub(crate) fn waker(hook: impl FnOnce() + Send + 'static) -> Waker {
    Waker::from(Arc::new(Self::new(hook)))
  }
}

#[allow(
  clippy::manual_noop_waker,
  reason = "the waker is made for its drop, and a wake of it does nothing"
)]
impl Wake for DropsWith {
  fn wake(self: Arc<Self>) {}
}

impl Drop for DropsWith {
  fn drop(&mut self) {
    let hook = self
      .0
      .get_mut()
      .unwrap_or_else(PoisonError::into_inner)
      .take();
    if let Some(hook) = hook {
      hook();
    }
  }
}

/// A parent, as the node below records it: its origin, its lane's index, and its ordinal there.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Filing {
  pub(crate) origin: u64,
  pub(crate) lane: usize,
  pub(crate) ordinal: u64,
}

impl Filing {
  /// What `parent` names.
  fn of(parent: Parent<'_, u64>) -> Self {
    Self {
      origin: *parent.origin(),
      lane: parent.lane_index(),
      ordinal: parent.ordinal(),
    }
  }
}

/// What a parent says beside its [`Filing`]: how its item stands to its stream, and in whose turn
/// it is told.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Standing {
  pub(crate) origin: u64,
  pub(crate) last: bool,
  pub(crate) tail: bool,
  pub(crate) by: Option<Member>,
  pub(crate) streamed: bool,
}

impl Standing {
  /// What `parent` says.
  fn of(parent: Parent<'_, u64>) -> Self {
    let (by, streamed) = parent.turn();
    Self {
      origin: *parent.origin(),
      last: parent.is_last(),
      tail: parent.is_tail(),
      by,
      streamed,
    }
  }
}

/// One entry of a law's log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Entry {
  /// The node below was told a mark of the item it names.
  Mark(Mark, Filing),
  /// The node below was told that a stream ended, with its fate, under the item that names it.
  Ended(Fate, Filing),
  /// The node below took an item's output in, filed so.
  Sent(Filing),
  /// The node below took a tail in: an output that a `finish` sent, filed so.
  Tail(Filing),
  /// The node below was polled for a flush.
  Flush,
  /// A ticket was settled: its id, and the outcome's name.
  Settled(u64, OutcomeKind),
  /// A suspects lane of the tests' kept an envelope.
  Envelope,
}

/// One law's log: what its parties did, in the order it came.
#[derive(Debug, Clone, Default)]
pub(crate) struct Log(Arc<Mutex<Vec<Entry>>>);

impl Log {
  fn push(&self, entry: Entry) {
    lock(&self.0).push(entry);
  }

  /// Every entry, in order.
  pub(crate) fn entries(&self) -> Vec<Entry> {
    lock(&self.0).clone()
  }
}

/// What the tests send: an id, and a fingerprint or none, whose reading panics where it is asked
/// to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Item {
  pub(crate) id: u64,
  pub(crate) fingerprint: Option<Fingerprint>,
  pub(crate) fingerprint_panics: bool,
}

impl Item {
  /// The item `id`, with no fingerprint.
  pub(crate) const fn new(id: u64) -> Self {
    Self {
      id,
      fingerprint: None,
      fingerprint_panics: false,
    }
  }

  /// The same item, whose fingerprint is `byte`, thirty-two times.
  pub(crate) const fn with_fingerprint(mut self, byte: u8) -> Self {
    self.fingerprint = Some(Fingerprint::new([byte; 32]));
    self
  }

  /// The same item, whose fingerprint's reading panics.
  pub(crate) const fn whose_fingerprint_panics(mut self) -> Self {
    self.fingerprint_panics = true;
    self
  }
}

std::thread_local! {
  /// How many fingerprints of items this thread read.
  static FINGERPRINTS: core::cell::Cell<usize> = const { core::cell::Cell::new(0) };
}

/// How many fingerprints of items this thread read so far, those whose reading panicked among them.
pub(crate) fn fingerprints_read() -> usize {
  FINGERPRINTS.get()
}

/// What a test's hands read an item's fingerprint with.
pub(crate) fn fingerprint(item: &Item) -> Option<Fingerprint> {
  FINGERPRINTS.set(FINGERPRINTS.get() + 1);
  if item.fingerprint_panics {
    panic!("a fingerprint that panics");
  }
  item.fingerprint
}

/// What a law runs inside one call of a ticket's, once.
#[derive(Default)]
struct InCall(Mutex<Option<Hook>>);

impl InCall {
  /// Runs it, where there is one: it is taken under the lock, and run once that is let go.
  fn run(&self) {
    let hook = lock(&self.0).take();
    if let Some(hook) = hook {
      hook();
    }
  }
}

impl core::fmt::Debug for InCall {
  fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
    f.debug_struct("InCall").finish_non_exhaustive()
  }
}

/// What a ticket's test says of it, and reads of it.
#[derive(Debug, Default)]
pub(crate) struct Stub {
  in_settle: InCall,
  in_reading: InCall,
  withdrawn: AtomicBool,
  settle_panics: AtomicBool,
  reading_panics: AtomicBool,
  origins: AtomicUsize,
  readings: AtomicUsize,
  outcomes: Mutex<Vec<Result<u64, Unanswered<&'static str>>>>,
}

impl Stub {
  /// Its caller lets go of the item.
  pub(crate) fn let_go(&self) {
    self.withdrawn.store(true, Ordering::SeqCst);
  }

  /// Its `settle` runs `hook` first.
  pub(crate) fn in_settle(&self, hook: impl FnOnce() + Send + 'static) {
    *lock(&self.in_settle.0) = Some(Box::new(hook));
  }

  /// Its `is_withdrawn` runs `hook` first.
  pub(crate) fn in_reading(&self, hook: impl FnOnce() + Send + 'static) {
    *lock(&self.in_reading.0) = Some(Box::new(hook));
  }

  /// Its `settle` panics, once it has written its outcome.
  pub(crate) fn panic_in_settle(&self) {
    self.settle_panics.store(true, Ordering::SeqCst);
  }

  /// Its `is_withdrawn` panics.
  pub(crate) fn panic_in_reading(&self) {
    self.reading_panics.store(true, Ordering::SeqCst);
  }

  /// How often its `origin` was called.
  pub(crate) fn origins(&self) -> usize {
    self.origins.load(Ordering::SeqCst)
  }

  /// How often its `is_withdrawn` was called.
  pub(crate) fn readings(&self) -> usize {
    self.readings.load(Ordering::SeqCst)
  }

  /// Every outcome it was settled with: an answer, or why there was none.
  pub(crate) fn outcomes(&self) -> Vec<Result<u64, Unanswered<&'static str>>> {
    lock(&self.outcomes).clone()
  }

  /// The one outcome it was settled with; `None` where it is not settled.
  ///
  /// # Panics
  ///
  /// Where it was settled more than once.
  pub(crate) fn outcome(&self) -> Option<Result<u64, Unanswered<&'static str>>> {
    let outcomes = self.outcomes();
    assert!(
      outcomes.len() <= 1,
      "a ticket is settled once: {outcomes:?}"
    );
    outcomes.into_iter().next()
  }
}

/// A claim of the tests': its answer is a number, its fault a word, and its origin its item's id.
pub(crate) struct Ticket {
  id: u64,
  stub: Arc<Stub>,
  log: Log,
}

impl Ticket {
  /// The ticket of the item `id`, which writes into `log`; and what its test says and reads of it.
  pub(crate) fn new(id: u64, log: &Log) -> (Self, Arc<Stub>) {
    let stub = Arc::new(Stub::default());
    let ticket = Self {
      id,
      stub: Arc::clone(&stub),
      log: log.clone(),
    };
    (ticket, stub)
  }
}

impl Claim for Ticket {
  type Answer = u64;
  type Fault = &'static str;
  type Origin = u64;

  fn origin(&self) -> u64 {
    self.stub.origins.fetch_add(1, Ordering::SeqCst);
    self.id
  }

  fn is_withdrawn(&self) -> bool {
    self.stub.readings.fetch_add(1, Ordering::SeqCst);
    self.stub.in_reading.run();
    if self.stub.reading_panics.load(Ordering::SeqCst) {
      panic!("an `is_withdrawn` that panics");
    }
    self.stub.withdrawn.load(Ordering::SeqCst)
  }

  fn settle(self, outcome: Outcome<u64, &'static str>) {
    self.stub.in_settle.run();
    self.log.push(Entry::Settled(self.id, outcome.kind()));
    let outcome = match outcome {
      Outcome::Answered(answer) => Ok(answer),
      Outcome::Unanswered(why) => Err(why),
    };
    lock(&self.stub.outcomes).push(outcome);
    if self.stub.settle_panics.load(Ordering::SeqCst) {
      panic!("a `settle` that panics");
    }
  }
}

/// What one edge holds of the node below's room.
#[derive(Debug, Default)]
enum Reserve {
  /// Nothing.
  #[default]
  Nothing,
  /// It waits in the line for a unit, with the waker of its last poll.
  Waiting(Waker),
  /// A unit was granted to it, and its edge has not polled since: the grant's own number.
  Granted(u64),
  /// It holds a unit, which its send takes.
  Unit,
}

/// What one edge holds: a permit, from its first poll to its send or its drop; and its reserve.
#[derive(Debug, Default)]
struct Hold {
  permit: bool,
  reserve: Reserve,
}

/// What a body panics with where a law says so: a keyed member's runner catches it, as the crate's
/// own does. Any other panic in a call is an assertion of the law's, and goes on through it.
pub(crate) struct Crash;

/// What a law runs inside one poll of an edge's, as another party would while that poll is still
/// running: once, with the node's lock let go.
type Hook = Box<dyn FnOnce() + Send>;

/// The node below's state, which its edges share with it.
struct Node<O> {
  /// Units of room that nobody holds.
  room: usize,
  /// The edges whose reserves wait for a unit, the oldest first.
  line: VecDeque<u64>,
  /// What each edge holds, by edge, where it holds anything.
  holds: BTreeMap<u64, Hold>,
  /// The outputs it took in and has not drained: each holds a unit.
  held: usize,
  /// Every output it took in, in order, filed under its parent.
  sent: Vec<(Filing, O)>,
  /// Every mark it was told, in order.
  marks: Vec<(Mark, Filing)>,
  /// What the parent of each mark, of each tail, and of each stream's end, said beside its filing, in
  /// order.
  standings: Vec<Standing>,
  /// The waker of each poll of a flush, in order.
  flushes: Vec<Waker>,
  /// The flushes that answered `Pending`, to be woken once flushes go on.
  waiting_flushes: Vec<Waker>,
  /// How many edges live, and whether one was ever made.
  live: usize,
  made: bool,
  next_edge: u64,
  next_grant: u64,
  closed: bool,
  closed_lanes: Vec<usize>,
  flushes_held: bool,
  panic_next_flush: bool,
  panic_next_mark: bool,
  panic_next_ready: bool,
  panic_next_clone: bool,
  /// Every `clone` panics until cleared.
  panic_all_clones: bool,
  /// The next send takes its output in, and then panics.
  panic_next_send: bool,
  /// The next send hands its output back, as a node that closed would.
  refuse_next_send: bool,
  /// Whether an edge's drop panics, but never in a drop that an unwind runs.
  edges_shatter: bool,
  /// How many edges were dropped in total.
  dropped: usize,
  /// How many edges were dropped while their thread was unwinding.
  dropped_unwinding: usize,
  /// Every `poll_ready`, in order: the edge it was polled on, and the parent it was polled for.
  readies: Vec<(u64, Filing)>,
  /// Run by the next `poll_ready` that answers `Pending`, before it answers.
  on_pending_ready: Option<Hook>,
  /// Run by the next `poll_ready` that answers `Ready`, before it answers.
  on_ready: Option<Hook>,
  /// Run by the next `poll_flush`, first, with the node's lock let go, before it panics or
  /// answers.
  on_flush: Option<Hook>,
  /// Run by the next drop of an edge, once it gave back what it held, with the lock let go.
  on_edge_drop: Option<Hook>,
  /// Run by the next `poll_flush` that answers `Pending`, before it answers.
  on_pending_flush: Option<Hook>,
  /// Run by the next `send`, before it takes its output in.
  on_send: Option<Hook>,
  /// Run by the `settled` mark of the item it names, once the mark is recorded.
  on_settled: Option<(u64, Hook)>,
  /// Run by the `requeued` mark of the item it names, once the mark is recorded.
  on_requeued: Option<(u64, Hook)>,
}

impl<O> Node<O> {
  /// One unit is free: it goes to the oldest reserve in line, whose waker goes into `wake`, or back
  /// to the room.
  fn free_one(&mut self, wake: &mut Vec<Waker>) {
    while let Some(edge) = self.line.pop_front() {
      let Some(hold) = self.holds.get_mut(&edge) else {
        continue;
      };
      if !matches!(hold.reserve, Reserve::Waiting(_)) {
        continue;
      }
      let granted = Reserve::Granted(self.next_grant);
      self.next_grant += 1;
      if let Reserve::Waiting(waker) = mem::replace(&mut hold.reserve, granted) {
        wake.push(waker);
      }
      return;
    }
    self.room += 1;
  }
}

/// The node below: what its edges send to, and what a law reads of what they did.
pub(crate) struct Below<O> {
  node: Arc<Mutex<Node<O>>>,
  log: Log,
}

impl<O> Clone for Below<O> {
  fn clone(&self) -> Self {
    Self {
      node: Arc::clone(&self.node),
      log: self.log.clone(),
    }
  }
}

impl<O> Below<O> {
  /// A node with `room` units of room, which writes into `log`.
  pub(crate) fn new(room: usize, log: &Log) -> Self {
    let node = Node {
      room,
      line: VecDeque::new(),
      holds: BTreeMap::new(),
      held: 0,
      sent: Vec::new(),
      marks: Vec::new(),
      standings: Vec::new(),
      flushes: Vec::new(),
      waiting_flushes: Vec::new(),
      live: 0,
      made: false,
      next_edge: 0,
      next_grant: 0,
      closed: false,
      closed_lanes: Vec::new(),
      flushes_held: false,
      panic_next_flush: false,
      panic_next_mark: false,
      panic_next_ready: false,
      panic_next_clone: false,
      panic_all_clones: false,
      panic_next_send: false,
      refuse_next_send: false,
      edges_shatter: false,
      dropped: 0,
      dropped_unwinding: 0,
      readies: Vec::new(),
      on_pending_ready: None,
      on_ready: None,
      on_pending_flush: None,
      on_flush: None,
      on_edge_drop: None,
      on_send: None,
      on_settled: None,
      on_requeued: None,
    };
    Self {
      node: Arc::new(Mutex::new(node)),
      log: log.clone(),
    }
  }

  /// A producer's end of the node: an edge, which starts with nothing pending.
  pub(crate) fn edge(&self) -> Edge<O> {
    Edge::new(&self.node, &self.log)
  }

  /// The node takes up to `n` of the outputs it holds: each frees its unit.
  pub(crate) fn drain(&self, n: usize) {
    let mut wake = Vec::new();
    {
      let mut node = lock(&self.node);
      let drained = n.min(node.held);
      node.held -= drained;
      for _ in 0..drained {
        node.free_one(&mut wake);
      }
    }
    wake.into_iter().for_each(Waker::wake);
  }

  /// `n` more units of room, each granted as a drained output's unit is.
  pub(crate) fn widen(&self, n: usize) {
    let mut wake = Vec::new();
    {
      let mut node = lock(&self.node);
      for _ in 0..n {
        node.free_one(&mut wake);
      }
    }
    wake.into_iter().for_each(Waker::wake);
  }

  /// From now on a reserve answers `Closed`, and a send hands its output back. Every reserve in
  /// line is woken.
  pub(crate) fn close(&self) {
    let wake: Vec<Waker> = {
      let mut node = lock(&self.node);
      node.closed = true;
      let line = mem::take(&mut node.line);
      line
        .into_iter()
        .filter_map(|edge| {
          let hold = node.holds.get_mut(&edge)?;
          match mem::replace(&mut hold.reserve, Reserve::Nothing) {
            Reserve::Waiting(waker) => Some(waker),
            Reserve::Nothing | Reserve::Granted(_) | Reserve::Unit => None,
          }
        })
        .collect()
    };
    wake.into_iter().for_each(Waker::wake);
  }

  /// From now on a reserve for `lane` answers `Closed`, and a send for `lane` hands its output
  /// back. Closing a lane wakes no reserve that waits in the line.
  pub(crate) fn close_lane(&self, lane: usize) {
    let mut node = lock(&self.node);
    if !node.closed_lanes.contains(&lane) {
      node.closed_lanes.push(lane);
    }
  }

  /// From now on a flush answers `Pending`, until [`flushable`](Self::flushable).
  pub(crate) fn hold_flushes(&self) {
    lock(&self.node).flushes_held = true;
  }

  /// Flushes answer `Ready` again, and each that waited is woken.
  pub(crate) fn flushable(&self) {
    let wake = {
      let mut node = lock(&self.node);
      node.flushes_held = false;
      mem::take(&mut node.waiting_flushes)
    };
    wake.into_iter().for_each(Waker::wake);
  }

  /// The next flush panics.
  pub(crate) fn panic_next_flush(&self) {
    lock(&self.node).panic_next_flush = true;
  }

  /// The next mark panics.
  pub(crate) fn panic_next_mark(&self) {
    lock(&self.node).panic_next_mark = true;
  }

  /// The next `poll_ready` panics, before it takes anything.
  pub(crate) fn panic_next_ready(&self) {
    lock(&self.node).panic_next_ready = true;
  }

  /// The next clone of an edge panics, before it is made.
  pub(crate) fn panic_next_clone(&self) {
    lock(&self.node).panic_next_clone = true;
  }

  /// The next `poll_ready` that answers `Pending` runs `hook` before it answers, with the node's
  /// lock let go.
  pub(crate) fn on_pending_ready(&self, hook: impl FnOnce() + Send + 'static) {
    lock(&self.node).on_pending_ready = Some(Box::new(hook));
  }

  /// The next `poll_ready` that answers `Ready` runs `hook` before it answers, with the node's lock
  /// let go.
  pub(crate) fn on_ready(&self, hook: impl FnOnce() + Send + 'static) {
    lock(&self.node).on_ready = Some(Box::new(hook));
  }

  /// The next `poll_flush` that answers `Pending` runs `hook` before it answers, with the node's
  /// lock let go.
  pub(crate) fn on_pending_flush(&self, hook: impl FnOnce() + Send + 'static) {
    lock(&self.node).on_pending_flush = Some(Box::new(hook));
  }

  /// The next `poll_flush` runs `hook` first, with the node's lock let go, before it panics or
  /// answers.
  pub(crate) fn on_flush(&self, hook: impl FnOnce() + Send + 'static) {
    lock(&self.node).on_flush = Some(Box::new(hook));
  }

  /// The next drop of an edge runs `hook` once it gave back what it held, with the lock let go.
  pub(crate) fn on_edge_drop(&self, hook: impl FnOnce() + Send + 'static) {
    lock(&self.node).on_edge_drop = Some(Box::new(hook));
  }

  /// The next send takes its output in, and then panics.
  pub(crate) fn panic_next_send(&self) {
    lock(&self.node).panic_next_send = true;
  }

  /// Every subsequent `clone` panics until cleared.
  pub(crate) fn panic_all_clones(&self, on: bool) {
    lock(&self.node).panic_all_clones = on;
  }

  /// The next send hands its output back, as a node that closed would, and leaves the node open.
  pub(crate) fn refuse_next_send(&self) {
    lock(&self.node).refuse_next_send = true;
  }

  /// The next send runs `hook` before it takes its output in, with the node's lock let go.
  pub(crate) fn on_send(&self, hook: impl FnOnce() + Send + 'static) {
    lock(&self.node).on_send = Some(Box::new(hook));
  }

  /// The `settled` mark of the item `origin` runs `hook` before it returns, once it is recorded,
  /// with the node's lock let go.
  pub(crate) fn on_settled(&self, origin: u64, hook: impl FnOnce() + Send + 'static) {
    lock(&self.node).on_settled = Some((origin, Box::new(hook)));
  }

  /// The `requeued` mark of the item `origin` runs `hook` before it returns, as
  /// [`on_settled`](Self::on_settled) says.
  pub(crate) fn on_requeued(&self, origin: u64, hook: impl FnOnce() + Send + 'static) {
    lock(&self.node).on_requeued = Some((origin, Box::new(hook)));
  }

  /// From now on an edge's drop panics, once it has given back what it holds; but never in a drop
  /// that an unwind runs.
  pub(crate) fn shatter_edges(&self) {
    lock(&self.node).edges_shatter = true;
  }

  /// How many edges were dropped while their thread was unwinding.
  pub(crate) fn dropped_unwinding(&self) -> usize {
    lock(&self.node).dropped_unwinding
  }

  /// Every `poll_ready`, in order: the number of the edge it was polled on, from 1 in the order
  /// the edges were made, and the parent it was polled for.
  pub(crate) fn readies(&self) -> Vec<(u64, Filing)> {
    lock(&self.node).readies.clone()
  }

  /// How many edges live.
  pub(crate) fn clones(&self) -> usize {
    lock(&self.node).live
  }

  /// Whether the node below has been closed.
  pub(crate) fn is_closed(&self) -> bool {
    lock(&self.node).closed
  }

  /// Whether `lane` was closed through [`close_lane`](Self::close_lane).
  pub(crate) fn is_lane_closed(&self, lane: usize) -> bool {
    lock(&self.node).closed_lanes.contains(&lane)
  }

  /// How many edges have been created in total.
  pub(crate) fn clones_made(&self) -> u64 {
    lock(&self.node).next_edge
  }

  /// How many edges have been dropped in total.
  pub(crate) fn clones_dropped(&self) -> usize {
    lock(&self.node).dropped
  }

  /// How many edges hold a permit.
  pub(crate) fn permits(&self) -> usize {
    lock(&self.node)
      .holds
      .values()
      .filter(|hold| hold.permit)
      .count()
  }

  /// The units granted to a reserve whose edge has not polled since, each by its grant's number.
  pub(crate) fn idle_grants(&self) -> Vec<u64> {
    lock(&self.node)
      .holds
      .values()
      .filter_map(|hold| match hold.reserve {
        Reserve::Granted(grant) => Some(grant),
        Reserve::Nothing | Reserve::Waiting(_) | Reserve::Unit => None,
      })
      .collect()
  }

  /// Every output it took in, in order, filed under its parent.
  pub(crate) fn sent(&self) -> Vec<(Filing, O)>
  where
    O: Clone,
  {
    lock(&self.node).sent.clone()
  }

  /// Every mark it was told, in order.
  pub(crate) fn marks(&self) -> Vec<(Mark, Filing)> {
    lock(&self.node).marks.clone()
  }

  /// What the parent of each mark, of each tail, and of each stream's end, said beside its filing, in
  /// order.
  pub(crate) fn standings(&self) -> Vec<Standing> {
    lock(&self.node).standings.clone()
  }

  /// The waker of each poll of a flush, in order.
  pub(crate) fn flushes(&self) -> Vec<Waker> {
    lock(&self.node).flushes.clone()
  }

  /// Whether an edge was made, and none lives: the node saw its producer end.
  pub(crate) fn ended(&self) -> bool {
    let node = lock(&self.node);
    node.made && node.live == 0
  }
}

/// A producer's end of the node below: a `Downstream`, made by [`Below::edge`] and by `Clone`.
pub(crate) struct Edge<O> {
  id: u64,
  node: Arc<Mutex<Node<O>>>,
  log: Log,
}

impl<O> Edge<O> {
  /// A new edge of `node`'s, with nothing pending.
  fn new(node: &Arc<Mutex<Node<O>>>, log: &Log) -> Self {
    let id = {
      let mut node = lock(node);
      node.live += 1;
      node.made = true;
      node.next_edge += 1;
      node.next_edge
    };
    Self {
      id,
      node: Arc::clone(node),
      log: log.clone(),
    }
  }

  /// Records `mark` of the item `parent` names; or panics, where its test said so.
  fn mark(&self, mark: Mark, parent: Parent<'_, u64>) {
    let filing = Filing::of(parent);
    let (panics, hook) = {
      let mut node = lock(&self.node);
      let panics = mem::take(&mut node.panic_next_mark);
      if !panics {
        node.marks.push((mark, filing));
        node.standings.push(Standing::of(parent));
      }
      let place = match mark {
        Mark::Settled(_) => Some(&mut node.on_settled),
        Mark::Requeued => Some(&mut node.on_requeued),
        Mark::Begun => None,
      };
      let hook = place
        .filter(|_| !panics)
        .and_then(|hook| hook.take_if(|(origin, _)| *origin == filing.origin));
      (panics, hook)
    };
    if panics {
      panic!("a mark that panics");
    }
    self.log.push(Entry::Mark(mark, filing));
    // Run with the lock let go.
    if let Some((_, hook)) = hook {
      hook();
    }
  }

  /// What a `poll_ready` of this edge answers, under the node's lock: a unit where it holds one, or
  /// where one is free and no reserve waits before it; else its place in the line, with `cx`'s
  /// waker.
  fn reserve(&self, cx: &Context<'_>, lane: usize) -> Poll<Result<(), DownstreamClosed<()>>> {
    let mut guard = lock(&self.node);
    let node = &mut *guard;
    if node.closed || node.closed_lanes.contains(&lane) {
      return Poll::Ready(Err(DownstreamClosed::new(())));
    }
    let hold = node.holds.entry(self.id).or_default();
    hold.permit = true;
    if let Reserve::Waiting(waker) = &mut hold.reserve {
      waker.clone_from(cx.waker());
      return Poll::Pending;
    }
    if matches!(hold.reserve, Reserve::Unit | Reserve::Granted(_)) {
      hold.reserve = Reserve::Unit;
      return Poll::Ready(Ok(()));
    }
    // A unit, where one is free and no reserve waits before it; else the line.
    if node.room > 0 && node.line.is_empty() {
      node.room -= 1;
      hold.reserve = Reserve::Unit;
      Poll::Ready(Ok(()))
    } else {
      node.line.push_back(self.id);
      hold.reserve = Reserve::Waiting(cx.waker().clone());
      Poll::Pending
    }
  }
}

impl<O> Clone for Edge<O> {
  /// A new edge; or a panic, where its test said so, with the lock let go.
  fn clone(&self) -> Self {
    let panics = {
      let mut node = lock(&self.node);
      node.panic_all_clones || mem::take(&mut node.panic_next_clone)
    };
    if panics {
      panic!("a clone of the downstream that panics");
    }
    Self::new(&self.node, &self.log)
  }
}

impl<O> Drop for Edge<O> {
  /// Gives back what it holds: its permit, its place in the line, and a unit granted to it, which
  /// goes to the next reserve in line, or back to the room. A drop that an unwind runs is counted;
  /// where its test said so, any other then panics.
  fn drop(&mut self) {
    let mut wake = Vec::new();
    let unwinding = std::thread::panicking();
    let (shatters, hook) = {
      let mut guard = lock(&self.node);
      let node = &mut *guard;
      node.live -= 1;
      node.dropped += 1;
      if let Some(hold) = node.holds.remove(&self.id) {
        match hold.reserve {
          Reserve::Nothing => {}
          Reserve::Waiting(_) => node.line.retain(|&edge| edge != self.id),
          Reserve::Granted(_) | Reserve::Unit => node.free_one(&mut wake),
        }
      }
      if unwinding {
        node.dropped_unwinding += 1;
      }
      (node.edges_shatter, node.on_edge_drop.take())
    };
    wake.into_iter().for_each(Waker::wake);
    if let Some(hook) = hook {
      hook();
    }
    if shatters && !unwinding {
      panic!("a clone of the downstream whose drop panics");
    }
  }
}

impl<O: Send + 'static> Downstream<u64, O> for Edge<O> {
  fn poll_ready(
    &mut self,
    cx: &mut Context<'_>,
    parent: Parent<'_, u64>,
  ) -> Poll<Result<(), DownstreamClosed<()>>> {
    if mem::take(&mut lock(&self.node).panic_next_ready) {
      panic!("a poll_ready that panics");
    }
    lock(&self.node).readies.push((self.id, Filing::of(parent)));
    let ready = self.reserve(cx, parent.lane_index());
    // Taken under the lock, and run once it is let go.
    let hook = if ready.is_pending() {
      lock(&self.node).on_pending_ready.take()
    } else {
      lock(&self.node).on_ready.take()
    };
    if let Some(hook) = hook {
      hook();
    }
    ready
  }

  fn send(&mut self, parent: Parent<'_, u64>, output: O) -> Result<(), DownstreamClosed<O>> {
    let filing = Filing::of(parent);
    // Taken under the lock, and run once it is let go.
    let hook = lock(&self.node).on_send.take();
    if let Some(hook) = hook {
      hook();
    }
    let panics = {
      let mut guard = lock(&self.node);
      let node = &mut *guard;
      if node.closed
        || node.closed_lanes.contains(&filing.lane)
        || mem::take(&mut node.refuse_next_send)
      {
        return Err(DownstreamClosed::new(output));
      }
      let hold = node.holds.remove(&self.id);
      assert!(
        matches!(
          hold,
          Some(Hold {
            permit: true,
            reserve: Reserve::Unit
          })
        ),
        "a send follows a `poll_ready` that answered `Ready`"
      );
      node.held += 1;
      node.sent.push((filing, output));
      if parent.is_tail() {
        node.standings.push(Standing::of(parent));
      }
      mem::take(&mut node.panic_next_send)
    };
    self.log.push(if parent.is_tail() {
      Entry::Tail(filing)
    } else {
      Entry::Sent(filing)
    });
    // The output is taken in, and stays below.
    if panics {
      panic!("a send that panics");
    }
    Ok(())
  }

  fn begun(&mut self, parent: Parent<'_, u64>) {
    self.mark(Mark::Begun, parent);
  }

  fn requeued(&mut self, parent: Parent<'_, u64>) {
    self.mark(Mark::Requeued, parent);
  }

  fn settled(&mut self, parent: Parent<'_, u64>, fate: Fate) {
    self.mark(Mark::Settled(fate), parent);
  }

  fn ended(&mut self, parent: Parent<'_, u64>, fate: Fate) {
    lock(&self.node).standings.push(Standing::of(parent));
    self.log.push(Entry::Ended(fate, Filing::of(parent)));
  }

  fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<()> {
    let first = lock(&self.node).on_flush.take();
    if let Some(first) = first {
      first();
    }
    let (panics, held, hook) = {
      let mut node = lock(&self.node);
      node.flushes.push(cx.waker().clone());
      let panics = mem::take(&mut node.panic_next_flush);
      let held = node.flushes_held && !panics;
      let hook = if held {
        node.waiting_flushes.push(cx.waker().clone());
        node.on_pending_flush.take()
      } else {
        None
      };
      (panics, held, hook)
    };
    self.log.push(Entry::Flush);
    if panics {
      panic!("a flush that panics");
    }
    // Run with the lock let go.
    if let Some(hook) = hook {
      hook();
    }
    if held { Poll::Pending } else { Poll::Ready(()) }
  }
}

/// Where a whole team of the tests' sends: into the node below, or into an order before it. Behind
/// an order, the log is what the team told this outlet, and the node below has a log of its own.
pub(crate) enum Outlet<O> {
  Plain(Edge<O>),
  Ordered(Reorder<Edge<O>, u64, O>, Log),
}

impl<O> Clone for Outlet<O> {
  fn clone(&self) -> Self {
    match self {
      Self::Plain(edge) => Self::Plain(edge.clone()),
      Self::Ordered(ordered, log) => Self::Ordered(ordered.clone(), log.clone()),
    }
  }
}

impl<O: Send + 'static> Downstream<u64, O> for Outlet<O> {
  fn poll_ready(
    &mut self,
    cx: &mut Context<'_>,
    parent: Parent<'_, u64>,
  ) -> Poll<Result<(), DownstreamClosed<()>>> {
    match self {
      Self::Plain(edge) => edge.poll_ready(cx, parent),
      Self::Ordered(ordered, _) => ordered.poll_ready(cx, parent),
    }
  }

  fn send(&mut self, parent: Parent<'_, u64>, output: O) -> Result<(), DownstreamClosed<O>> {
    match self {
      Self::Plain(edge) => edge.send(parent, output),
      Self::Ordered(ordered, log) => {
        ordered.send(parent, output)?;
        log.push(Entry::Sent(Filing::of(parent)));
        Ok(())
      }
    }
  }

  fn begun(&mut self, parent: Parent<'_, u64>) {
    match self {
      Self::Plain(edge) => edge.begun(parent),
      Self::Ordered(ordered, log) => {
        log.push(Entry::Mark(Mark::Begun, Filing::of(parent)));
        ordered.begun(parent);
      }
    }
  }

  fn requeued(&mut self, parent: Parent<'_, u64>) {
    match self {
      Self::Plain(edge) => edge.requeued(parent),
      Self::Ordered(ordered, log) => {
        log.push(Entry::Mark(Mark::Requeued, Filing::of(parent)));
        ordered.requeued(parent);
      }
    }
  }

  fn settled(&mut self, parent: Parent<'_, u64>, fate: Fate) {
    match self {
      Self::Plain(edge) => edge.settled(parent, fate),
      Self::Ordered(ordered, log) => {
        log.push(Entry::Mark(Mark::Settled(fate), Filing::of(parent)));
        ordered.settled(parent, fate);
      }
    }
  }

  fn ended(&mut self, parent: Parent<'_, u64>, fate: Fate) {
    match self {
      Self::Plain(edge) => edge.ended(parent, fate),
      Self::Ordered(ordered, log) => {
        log.push(Entry::Ended(fate, Filing::of(parent)));
        ordered.ended(parent, fate);
      }
    }
  }

  fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<()> {
    match self {
      Self::Plain(edge) => edge.poll_flush(cx),
      Self::Ordered(ordered, _) => ordered.poll_flush(cx),
    }
  }
}

/// A suspects lane of the tests': it keeps each envelope it is sent, in order; or, as its test
/// says, hands each back, as full or as closed.
pub(crate) struct Resent<I> {
  kept: Arc<Mutex<Vec<Envelope<I, Ticket>>>>,
  /// `Some(full)`: each envelope is handed back so.
  refusal: Option<bool>,
  log: Log,
}

impl<I> Resent<I> {
  /// A lane that keeps what it is sent, and writes into `log`.
  pub(crate) fn keeping(log: &Log) -> Self {
    Self {
      kept: Arc::default(),
      refusal: None,
      log: log.clone(),
    }
  }

  /// A lane that hands back what it is sent: as full, or as closed.
  pub(crate) fn refusing(full: bool, log: &Log) -> Self {
    Self {
      kept: Arc::default(),
      refusal: Some(full),
      log: log.clone(),
    }
  }

  /// Takes out what it kept, in order.
  pub(crate) fn take(&self) -> Vec<Envelope<I, Ticket>> {
    mem::take(&mut *lock(&self.kept))
  }
}

impl<I> Clone for Resent<I> {
  fn clone(&self) -> Self {
    Self {
      kept: Arc::clone(&self.kept),
      refusal: self.refusal,
      log: self.log.clone(),
    }
  }
}

impl<I> Suspects<I, Ticket> for Resent<I> {
  fn resend(&self, envelope: Envelope<I, Ticket>) -> Result<(), Unsent<I, Ticket>> {
    if let Some(full) = self.refusal {
      return Err(Unsent { envelope, full });
    }
    self.log.push(Entry::Envelope);
    lock(&self.kept).push(envelope);
    Ok(())
  }
}

/// A message of a pooled team of the tests'.
pub(crate) type Message = Banded<Item, Ticket, Priority>;

/// A sender of a pooled team of the tests'.
pub(crate) type Tx = Sender<Message, Band<Priority>>;

/// A receiver of a pooled team of the tests'.
pub(crate) type Rx = Receiver<Message, Band<Priority>>;

/// A pooled team of the tests': of `width` members, over the crate's two lanes, each of which
/// holds eight items, with the batch lane's batch cap `batch`.
pub(crate) fn resolved(width: usize, batch: usize) -> Resolved<Priority> {
  let at_least_one = |n: usize| NonZeroUsize::new(n).expect("a count of at least one");
  let team = TeamOptions::new(
    LABEL,
    Width::Fixed(at_least_one(width)),
    Limit::Unlimited,
    Limit::Unlimited,
  );
  let eight = LaneOptions::new(at_least_one(8));
  pooled::Options::new(team, fairlane::Options::from_fn(|_| eight))
    .with_batch(Priority::Batch, at_least_one(batch))
    .resolve(&Machine::with_cores(NonZeroUsize::MIN))
    .expect("the team resolves")
}

/// Every outcome's name, in the order in which they are declared.
#[cfg(not(loom))]
pub(crate) const KINDS: [OutcomeKind; OutcomeKind::COUNT] = [
  OutcomeKind::Answered,
  OutcomeKind::Blamed,
  OutcomeKind::Quarantined,
  OutcomeKind::Displaced,
  OutcomeKind::Faulted,
  OutcomeKind::Forgotten,
  OutcomeKind::Withdrawn,
  OutcomeKind::Stranded,
  OutcomeKind::Stopped,
  OutcomeKind::Dropped,
];

/// A pooled team's channel, as `resolved` made its lanes.
pub(crate) fn channel(resolved: &Resolved<Priority>) -> (Tx, Rx) {
  fairlane::channel(resolved.bands().clone()).expect("a resolved team's channel is made")
}

/// A pooled team's ways over the two halves of its channel, as `resolved` made its lanes. Its inlet
/// writes into `record`, and its observer hears nothing.
pub(crate) fn pool<I: Send + 'static, G: Claim, Y: Policy<Band<Priority>>>(
  tx: InletSender<I, G, Priority, Y>,
  rx: Receiver<Banded<I, G, Priority>, Band<Priority>, Y>,
  resolved: &Resolved<Priority>,
  record: &crate::sync::Arc<Record>,
) -> Pool<I, G, Priority, Y> {
  let inlet = Inlet::new(
    tx.clone(),
    crate::sync::Arc::clone(record),
    crate::sync::Arc::new(Quarantine::new(0)),
    |_| None,
    Arc::new(()),
  );
  Pool::new(
    tx,
    rx,
    crate::sync::Arc::new(Caps::new(resolved)),
    crate::sync::Arc::new(inlet),
    crate::sync::Arc::clone(record),
  )
}

#[cfg(not(loom))]
pub(crate) mod keyed;
#[cfg(all(feature = "tracing", not(loom)))]
pub(crate) mod listener;
pub(crate) mod table;
#[cfg(not(loom))]
mod tests;
#[cfg(not(loom))]
pub(crate) mod timers;
