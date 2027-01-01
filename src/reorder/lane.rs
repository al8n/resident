//! A lane that a team's members share: the table of lanes, each lane's lock, its waiters, and
//! the flush loop that drives its inner downstream.
//!
//! Two locks exist here: the table of lanes, and one lane's state. Neither is ever held together
//! with the other, nor with any other lock of the crate's. No caller code runs under either lock;
//! `Waker::will_wake` compares two pointers and runs none.

use core::{
  any::Any,
  mem,
  num::{NonZeroU32, NonZeroUsize},
  ops::Deref,
  panic::AssertUnwindSafe,
  task::{Context, Poll, Waker},
};
use std::{
  panic::{catch_unwind, resume_unwind},
  sync::{Arc, PoisonError},
  task::Wake,
};

pub(crate) use super::ordinals::Gate;
use super::ordinals::{Leaving, Ordinals, Returned, Spent, Step};
use crate::{
  Downstream, Fate, Member, Parent,
  after::Position,
  catch::{discard, dispose},
  held::Held,
  sync::{Mutex, lock},
};

/// What the clones of one ordered downstream share.
pub(crate) struct Lanes<S, Origin, O> {
  table: Mutex<Table<S, Origin, O>>,
  window: NonZeroUsize,
}

/// One clone's own handle on what the clones share.
///
/// Its waits stand in the lanes under its number. In one lane a clone has one place for its wait at
/// the window, and one for its flush: a later poll takes the place of the one before, whatever waker
/// it brings, so that an output that waits long holds one waker. Two clones that are polled with one
/// waker have two places. A clone's places go with it, and whoever its flush was polled for is
/// woken: that wait is the downstream's, and not the clone's.
pub(crate) struct Shared<S, Origin, O> {
  lanes: Arc<Lanes<S, Origin, O>>,
  /// The clone's number: no other clone of the order has it, or had it.
  of: u64,
}

struct Table<S, Origin, O> {
  /// By the lane's index; made at its first door.
  lanes: Vec<Option<Arc<Lane<S, Origin, O>>>>,
  /// How many panics of the inner in a row close a lane; none: no lane closes for them.
  panic_limit: Option<NonZeroU32>,
  /// What a poll that answered `Pending` had caught: it goes on through the first poll that is
  /// done.
  resting: Held<Box<dyn Any + Send>>,
  /// The next clone's number.
  next: u64,
}

/// One lane. `Arc` is std's, under loom too: a lane is a `Wake`.
pub(crate) struct Lane<S, Origin, O> {
  index: usize,
  state: Mutex<State<S, Origin, O>>,
}

struct State<S, Origin, O> {
  ordinals: Ordinals<Origin, O>,
  inner: Inner<S>,
  /// The clones' waits, in the order in which they came.
  waiters: Vec<Waiter>,
  /// The outputs that a panic cost this lane in a row, since the last one that went below: a
  /// `send` that returned `Ok`.
  panics: u32,
}

/// The lane's own clone of the inner downstream, with whatever wait is parked in it.
enum Inner<S> {
  /// None was made yet, or the last one unwound. The next poll that has a step to pass on makes
  /// one.
  Missing,
  In(S),
  /// Out, inside one poll of `poll_flush`.
  Out,
}

/// The place of one clone's wait.
struct Waiter {
  waker: Waker,
  wait: For,
  /// The number of the clone that waits.
  of: u64,
}

/// What a waker waits for.
#[derive(Clone, Copy, PartialEq, Eq)]
enum For {
  /// The oldest open ordinal to move, or to leave the hands it is in.
  Window,
  /// Room below.
  Room,
  /// The inner downstream to come back: it was out.
  Turn,
}

/// What a read of the lane table at one index answers.
enum Entry<S, Origin, O> {
  /// The index is beyond the table's end, and the walk is over.
  Past,
  /// No lane was made at that index.
  Empty,
  /// The lane, and the panic limit read in that same hold.
  Lane(Arc<Lane<S, Origin, O>>, Option<NonZeroU32>),
}

/// What was caught in one call: the first panic, which goes on, and the later ones, which are let
/// go at the call's end. The drop of what a panic left is another party's code, and may block: by
/// then the call's words are written, and every wake that it owes is made.
///
/// Each is kept in a `Held`, so that an uncaught unwind never drops one without a catch.
pub(super) struct Thrown {
  first: Held<Box<dyn Any + Send>>,
  later: Vec<Held<Box<dyn Any + Send>>>,
}

impl Thrown {
  pub(super) const fn new() -> Self {
    Self {
      first: Held::empty(),
      later: Vec::new(),
    }
  }

  /// Runs `f` under a catch, keeping what it panicked with.
  pub(super) fn catch<R>(&mut self, f: impl FnOnce() -> R) -> Option<R> {
    match catch_unwind(AssertUnwindSafe(f)) {
      Ok(value) => Some(value),
      Err(payload) => {
        self.keep(payload);
        None
      }
    }
  }

  /// Keeps `payload`: as the first, where there is none yet.
  fn keep(&mut self, payload: Box<dyn Any + Send>) {
    if self.first.get().is_none() {
      let _ = self.first.replace(payload);
    } else {
      self.later.push(Held::new(payload));
    }
  }

  /// Drops `value` under a catch.
  fn drop_val<T>(&mut self, value: T) {
    self.catch(move || drop(value));
  }

  /// Wakes every waker in `wakers`, then drops each waker, each under a catch of its own.
  fn wake_all(&mut self, wakers: Vec<Waker>) {
    for waker in &wakers {
      self.catch(|| waker.wake_by_ref());
    }
    for waker in wakers {
      self.drop_val(waker);
    }
  }

  /// The call's end: lets every later payload go, and answers the first, if any.
  fn take(&mut self) -> Option<Box<dyn Any + Send>> {
    for payload in self.later.drain(..).filter_map(Held::into_inner) {
      dispose(payload);
    }
    self.first.take()
  }

  /// The call's end, as [`take`](Self::take): resumes unwinding with the first payload, if any.
  pub(super) fn finish(mut self) {
    if let Some(payload) = self.take() {
      resume_unwind(payload);
    }
  }
}

/// Whether the inner downstream refused to take more in.
fn refused<E>(answer: &Result<(), E>) -> bool {
  answer.is_err()
}

impl<S, Origin, O> State<S, Origin, O> {
  /// The place of the clone `of`: at the window, where `wait` is for that; else its flush's.
  fn place_of(&self, of: u64, wait: For) -> Option<usize> {
    let at_window = wait == For::Window;
    self
      .waiters
      .iter()
      .position(|kept| kept.of == of && (kept.wait == For::Window) == at_window)
  }

  /// Whether the clone `of` has its place already, with a waker that wakes `waker`: it is for `wait`
  /// from now on, and no waker is cloned for it.
  fn renew(&mut self, of: u64, waker: &Waker, wait: For) -> bool {
    let kept = self
      .place_of(of, wait)
      .and_then(|at| self.waiters.get_mut(at))
      .filter(|kept| kept.waker.will_wake(waker));
    let Some(kept) = kept else {
      return false;
    };
    kept.wait = wait;
    true
  }

  /// The clone `of` waits for `wait` with `waker`, in its own place. Answers the waker that goes,
  /// this one or the one that a poll before left, for its caller to drop with no lock.
  fn join(&mut self, of: u64, waker: Waker, wait: For) -> Option<Waker> {
    if self.renew(of, &waker, wait) {
      return Some(waker);
    }
    if let Some(at) = self.place_of(of, wait) {
      let kept = mem::replace(&mut self.waiters[at], Waiter { waker, wait, of });
      return Some(kept.waker);
    }
    self.waiters.push(Waiter { waker, wait, of });
    None
  }

  /// Moves out every waker that waits for one of `waits`, preserving order.
  fn take(&mut self, waits: &[For], into: &mut Vec<Waker>) {
    let mut i = 0;
    while i < self.waiters.len() {
      if waits.contains(&self.waiters[i].wait) {
        into.push(self.waiters.remove(i).waker);
      } else {
        i += 1;
      }
    }
  }

  /// Moves out the place of the flush of the clone `of`, for a poll of it that has nothing left to
  /// wait for: its waker is dropped with no lock, and not woken. None, where the lane's own waker
  /// took it already.
  fn leave(&mut self, of: u64) -> Option<Waker> {
    let at = self.place_of(of, For::Room)?;
    Some(self.waiters.remove(at).waker)
  }

  /// Moves out every place of the clone `of`, which goes: no poll of it is to come. The waker of
  /// its flush goes into `flushes`, to be woken: whoever polled that flush may go on through
  /// another clone. The one at the window goes into `windows`, unwoken.
  fn forget(&mut self, of: u64, flushes: &mut Vec<Waker>, windows: &mut Vec<Waker>) {
    for kept in self.waiters.extract_if(.., |kept| kept.of == of) {
      if kept.wait == For::Window {
        windows.push(kept.waker);
      } else {
        flushes.push(kept.waker);
      }
    }
  }

  /// Records one output lost to a panic of the inner downstream, closing the lane when the limit
  /// is reached and taking its `Window` waiters out to wake.
  fn count_panic(
    &mut self,
    panic_limit: Option<NonZeroU32>,
    spent: &mut Vec<Spent<Origin, O>>,
    wakes: &mut Vec<Waker>,
  ) {
    self.panics = self.panics.saturating_add(1);
    if panic_limit.is_some_and(|limit| self.panics >= limit.get()) {
      self.ordinals.close(spent);
      self.take(&[For::Window], wakes);
    }
  }
}

impl<S: Send + 'static, Origin: Send + 'static, O: Send + 'static> Wake for Lane<S, Origin, O> {
  fn wake(self: Arc<Self>) {
    self.wake_by_ref();
  }

  /// Every waiter is woken before anything that a wake panicked with goes: nobody is told of it.
  fn wake_by_ref(self: &Arc<Self>) {
    let mut wakers = Vec::new();
    lock(&self.state).take(&[For::Room, For::Turn], &mut wakers);
    let mut thrown = Thrown::new();
    thrown.wake_all(wakers);
    if let Some(payload) = thrown.take() {
      dispose(payload);
    }
  }
}

impl<S, Origin, O> Shared<S, Origin, O> {
  /// The first clone's handle on the shared state of an ordered downstream with `window` and no
  /// panic limit.
  pub(crate) fn new(window: NonZeroUsize) -> Self {
    let lanes = Lanes {
      table: Mutex::new(Table {
        lanes: Vec::new(),
        panic_limit: None,
        resting: Held::empty(),
        next: 1,
      }),
      window,
    };
    Self {
      lanes: Arc::new(lanes),
      of: 0,
    }
  }
}

impl<S, Origin, O> Deref for Shared<S, Origin, O> {
  type Target = Lanes<S, Origin, O>;

  fn deref(&self) -> &Self::Target {
    &self.lanes
  }
}

impl<S, Origin, O> Clone for Shared<S, Origin, O> {
  /// Another clone's handle, under a number of its own, with no wait.
  fn clone(&self) -> Self {
    let of = {
      let mut table = lock(&self.table);
      let next = table.next;
      table.next += 1;
      next
    };
    Self {
      lanes: Arc::clone(&self.lanes),
      of,
    }
  }
}

impl<S, Origin, O> Drop for Shared<S, Origin, O> {
  /// Never unwinds: the clone's places leave each lane, one lane's lock at a time. With no lock
  /// held, the waker of each flush's place is woken, and then every waker goes, each under a catch.
  fn drop(&mut self) {
    let (mut flushes, mut windows) = (Vec::new(), Vec::new());
    let mut at = 0;
    loop {
      match self.lane_at(at) {
        Entry::Past => break,
        Entry::Empty => {}
        Entry::Lane(lane, _) => lock(&lane.state).forget(self.of, &mut flushes, &mut windows),
      }
      at += 1;
    }
    let mut thrown = Thrown::new();
    thrown.wake_all(flushes);
    for waker in windows {
      thrown.drop_val(waker);
    }
    if let Some(payload) = thrown.take() {
      dispose(payload);
    }
  }
}

impl<S, Origin, O> Lanes<S, Origin, O> {
  /// Sets how many panics of the inner downstream in a row close a lane.
  pub(crate) fn set_panic_limit(&self, panic_limit: Option<NonZeroU32>) {
    lock(&self.table).panic_limit = panic_limit;
  }

  /// How many panics of the inner downstream in a row close a lane.
  pub(crate) fn panic_limit(&self) -> Option<NonZeroU32> {
    lock(&self.table).panic_limit
  }

  /// The window that each lane uses.
  pub(crate) const fn window(&self) -> NonZeroUsize {
    self.window
  }

  /// The lane at `index`, making it where none stood. One hold of the table.
  fn lane(&self, index: usize) -> Arc<Lane<S, Origin, O>> {
    let mut table = lock(&self.table);
    if table.lanes.len() <= index {
      table.lanes.resize_with(index + 1, || None);
    }
    if let Some(lane) = &table.lanes[index] {
      return Arc::clone(lane);
    }
    let lane = Arc::new(Lane {
      index,
      state: Mutex::new(State {
        ordinals: Ordinals::new(self.window),
        inner: Inner::Missing,
        waiters: Vec::new(),
        panics: 0,
      }),
    });
    table.lanes[index] = Some(Arc::clone(&lane));
    lane
  }

  /// Reads the lane at `at`, and the table's panic limit, in one hold of the table.
  fn lane_at(&self, at: usize) -> Entry<S, Origin, O> {
    let table = lock(&self.table);
    match table.lanes.get(at) {
      None => Entry::Past,
      Some(None) => Entry::Empty,
      Some(Some(lane)) => Entry::Lane(Arc::clone(lane), table.panic_limit),
    }
  }
}

#[cfg(test)]
impl<S, Origin, O> Shared<S, Origin, O> {
  /// What the clones share, held weakly: a strong handle would keep the lanes' inners alive.
  pub(crate) fn downgrade(&self) -> std::sync::Weak<Lanes<S, Origin, O>> {
    Arc::downgrade(&self.lanes)
  }
}

#[cfg(test)]
impl<S, Origin, O> Lanes<S, Origin, O> {
  /// How many lanes hold an inner of their own now. The table's lock is let go before a lane's.
  pub(crate) fn inners(&self) -> usize {
    let lanes: Vec<_> = lock(&self.table).lanes.iter().flatten().cloned().collect();
    lanes
      .iter()
      .filter(|lane| matches!(lock(&lane.state).inner, Inner::In(_)))
      .count()
  }

  /// How many places of waits the lanes hold now.
  pub(crate) fn waiters(&self) -> usize {
    let lanes: Vec<_> = lock(&self.table).lanes.iter().flatten().cloned().collect();
    lanes
      .iter()
      .map(|lane| lock(&lane.state).waiters.len())
      .sum()
  }

  /// Whether nobody holds the table's lock, nor a lane's.
  pub(crate) fn is_free(&self) -> bool {
    self.table.try_lock().is_ok_and(|table| {
      let mut lanes = table.lanes.iter().flatten();
      lanes.all(|lane| lane.state.try_lock().is_ok())
    })
  }
}

impl<S, Origin, O> Drop for Lanes<S, Origin, O> {
  /// Breaks the ring `Lane -> inner -> node reserve -> bell -> Lane` by emptying every lane under
  /// its own lock, then dropping every inner first, then every waiter, then every buffered output
  /// or origin, and last any resting panic payload, each under a catch of its own.
  fn drop(&mut self) {
    let table = self.table.get_mut().unwrap_or_else(PoisonError::into_inner);
    let lanes = mem::take(&mut table.lanes);
    let resting = table.resting.take();
    let mut inners = Vec::new();
    let mut wakers = Vec::new();
    let mut spent = Vec::new();
    for lane in lanes.into_iter().flatten() {
      let mut state = lock(&lane.state);
      if let Inner::In(inner) = mem::replace(&mut state.inner, Inner::Missing) {
        inners.push(inner);
      }
      state.ordinals.empty(&mut spent);
      wakers.extend(state.waiters.drain(..).map(|kept| kept.waker));
    }
    for inner in inners {
      discard(inner);
    }
    for waker in wakers {
      discard(waker);
    }
    for entry in spent {
      discard(entry);
    }
    if let Some(payload) = resting {
      dispose(payload);
    }
  }
}

impl<S, Origin: Clone, O> Lanes<S, Origin, O> {
  /// Records that `by` holds `ordinal` of `lane` in hand, also where cloning `origin` panics. Wakes
  /// nobody.
  pub(crate) fn begun(&self, lane: usize, ordinal: u64, by: Option<Member>, origin: &Origin) {
    let lane = self.lane(lane);
    let mut thrown = Thrown::new();
    let wants = {
      let mut state = lock(&lane.state);
      if state.ordinals.wants_origin(ordinal, false) {
        true
      } else {
        let _ = state.ordinals.hold(ordinal, by, None);
        false
      }
    };
    if wants {
      let cloned = thrown.catch(|| origin.clone());
      let unused = lock(&lane.state).ordinals.hold(ordinal, by, cloned);
      if let Some(unused) = unused {
        thrown.drop_val(unused);
      }
    }
    thrown.finish();
  }

  /// Records that `ordinal` of `lane` left its member's hands unsettled, and wakes every `Window`
  /// waiter of that lane, also where cloning `origin` panics.
  pub(crate) fn requeued(&self, lane: usize, ordinal: u64, origin: &Origin) {
    let lane = self.lane(lane);
    let mut thrown = Thrown::new();
    let mut wakes = Vec::new();
    let wants = {
      let mut state = lock(&lane.state);
      if state.ordinals.wants_origin(ordinal, false) {
        true
      } else {
        let _ = state.ordinals.hold(ordinal, None, None);
        state.take(&[For::Window], &mut wakes);
        false
      }
    };
    let unused = if wants {
      let cloned = thrown.catch(|| origin.clone());
      let mut state = lock(&lane.state);
      let unused = state.ordinals.hold(ordinal, None, cloned);
      state.take(&[For::Window], &mut wakes);
      unused
    } else {
      None
    };
    thrown.wake_all(wakes);
    if let Some(unused) = unused {
      thrown.drop_val(unused);
    }
    thrown.finish();
  }

  /// Settles `ordinal` of `lane` with `fate`, and wakes every `Window` waiter of that lane. Where
  /// cloning `origin` panics, the ordinal is settled with no origin so the lane goes on, and the
  /// panic goes on after the wakes.
  pub(crate) fn settled(&self, lane: usize, ordinal: u64, fate: Fate, origin: &Origin) {
    let lane = self.lane(lane);
    let mut thrown = Thrown::new();
    let mut wakes = Vec::new();
    let wants = {
      let mut state = lock(&lane.state);
      if state.ordinals.wants_origin(ordinal, false) {
        true
      } else {
        let _ = state.ordinals.settle(ordinal, fate, None);
        state.take(&[For::Window], &mut wakes);
        false
      }
    };
    let unused = if wants {
      let cloned = thrown.catch(|| origin.clone());
      let mut state = lock(&lane.state);
      let unused = state.ordinals.settle(ordinal, fate, cloned);
      state.take(&[For::Window], &mut wakes);
      unused
    } else {
      None
    };
    thrown.wake_all(wakes);
    if let Some(unused) = unused {
      thrown.drop_val(unused);
    }
    thrown.finish();
  }
}

impl<S, Origin: Clone, O> Shared<S, Origin, O> {
  /// Checks whether `by` may send an output for `ordinal` of `lane` now. Where it must wait, `cx`'s
  /// waker takes this clone's place at the `Window`.
  pub(crate) fn gate(
    &self,
    lane: usize,
    ordinal: u64,
    tail: bool,
    by: Option<Member>,
    origin: &Origin,
    cx: &mut Context<'_>,
  ) -> Gate {
    let lane = self.lane(lane);
    let mut thrown = Thrown::new();
    let (gate, unused_origin) = if tail {
      let gate = lock(&lane.state).ordinals.gate(ordinal, by, true);
      (gate, None)
    } else {
      let first = {
        let mut state = lock(&lane.state);
        if state.ordinals.wants_origin(ordinal, false) {
          None
        } else {
          let _ = state.ordinals.hold(ordinal, by, None);
          Some(state.ordinals.gate(ordinal, by, false))
        }
      };
      match first {
        Some(gate) => (gate, None),
        None => {
          let Some(cloned) = thrown.catch(|| origin.clone()) else {
            thrown.finish();
            unreachable!("`catch` recorded a panic that `finish` resumed");
          };
          let mut state = lock(&lane.state);
          let unused = state.ordinals.hold(ordinal, by, Some(cloned));
          let gate = state.ordinals.gate(ordinal, by, false);
          (gate, unused)
        }
      }
    };
    // Keep any unused origin in a `Held` across the uncaught clone of `cx`'s waker so its drop
    // cannot unwind inside that unwind.
    let mut unused_origin = unused_origin.map_or_else(Held::empty, Held::new);
    let gate = if gate == Gate::Wait {
      let waker = cx.waker().clone();
      let (gate, unused_waker) = {
        let mut state = lock(&lane.state);
        let gate = state.ordinals.gate(ordinal, by, tail);
        let unused_waker = if gate == Gate::Wait {
          state.join(self.of, waker, For::Window)
        } else {
          Some(waker)
        };
        (gate, unused_waker)
      };
      if let Some(waker) = unused_waker {
        thrown.drop_val(waker);
      }
      gate
    } else {
      gate
    };
    if let Some(unused) = unused_origin.take() {
      thrown.drop_val(unused);
    }
    thrown.finish();
    gate
  }
}

impl<S, Origin: Clone, O> Lanes<S, Origin, O> {
  /// Buffers `output` at `ordinal` of `lane` (or its tail). Hands `output` back where the lane or
  /// item is closed; where cloning `origin` panics, drops `output` under a catch before resuming.
  pub(crate) fn send(
    &self,
    lane: usize,
    ordinal: u64,
    tail: bool,
    by: Option<Member>,
    output: O,
    origin: &Origin,
  ) -> Result<(), O> {
    let lane = self.lane(lane);
    let mut thrown = Thrown::new();
    let first = {
      let mut state = lock(&lane.state);
      if state.ordinals.wants_origin(ordinal, tail) {
        Err(output)
      } else {
        if !tail {
          let _ = state.ordinals.hold(ordinal, by, None);
        }
        let (sent, unused) = state.ordinals.output(ordinal, tail, output, None);
        debug_assert!(unused.is_none(), "no origin was passed in");
        Ok(sent)
      }
    };
    let output = match first {
      Ok(sent) => return sent,
      Err(output) => output,
    };
    let Some(cloned) = thrown.catch(|| origin.clone()) else {
      thrown.drop_val(output);
      thrown.finish();
      unreachable!("`catch` recorded a panic that `finish` resumed");
    };
    let (sent, unused) = {
      let mut state = lock(&lane.state);
      if tail {
        state.ordinals.output(ordinal, true, output, Some(cloned))
      } else {
        let unused = state.ordinals.hold(ordinal, by, Some(cloned));
        let (sent, none) = state.ordinals.output(ordinal, false, output, None);
        debug_assert!(none.is_none(), "no origin was passed to output");
        (sent, unused)
      }
    };
    if let Some(unused) = unused {
      thrown.drop_val(unused);
    }
    if let Some(payload) = thrown.take() {
      if let Err(output) = sent {
        discard(output);
      }
      resume_unwind(payload);
    }
    sent
  }
}

impl<S, Origin, O> Shared<S, Origin, O>
where
  S: Downstream<Origin, O>,
  Origin: Send + 'static,
  O: Send + 'static,
{
  /// Drives every lane in index order, then polls `own`'s flush. A panic caught during a poll that
  /// ends `Pending` rests in the table until a poll finishes `Ready`.
  pub(crate) fn poll_flush(&self, cx: &mut Context<'_>, own: &mut S) -> Poll<()> {
    let mut thrown = Thrown::new();
    let mut pending = false;
    let mut at = 0;
    loop {
      match self.lane_at(at) {
        Entry::Past => break,
        Entry::Empty => {}
        Entry::Lane(lane, panic_limit) => {
          if drive(&lane, self.of, panic_limit, cx, own, &mut thrown).is_pending() {
            pending = true;
          }
        }
      }
      at += 1;
    }
    if matches!(thrown.catch(|| own.poll_flush(cx)), Some(Poll::Pending)) {
      pending = true;
    }
    if pending {
      if let Some(payload) = thrown.take() {
        let displaced = {
          let mut table = lock(&self.table);
          if table.resting.get().is_none() {
            table.resting.replace(payload)
          } else {
            Some(payload)
          }
        };
        if let Some(payload) = displaced {
          dispose(payload);
        }
      }
      Poll::Pending
    } else {
      let resting = lock(&self.table).resting.take();
      match (resting, thrown.take()) {
        (Some(first), second) => {
          if let Some(second) = second {
            dispose(second);
          }
          resume_unwind(first);
        }
        (None, Some(first)) => resume_unwind(first),
        (None, None) => Poll::Ready(()),
      }
    }
  }
}

/// How the opening hold of [`drive`] resolved.
enum Start<S, Origin, O> {
  /// This poll must join the waiters and needs a clone of `cx`'s waker first.
  NeedWaker,
  /// Another poll holds the inner downstream out; this waker joined for `Turn`.
  Pending(Option<Waker>),
  /// Nothing may leave, so nobody waits for the inner or for room.
  Ready(Option<Waker>),
  /// This poll took the inner downstream and one step out, and waits for room.
  Work(Option<S>, Leaving<Origin>, Step<O>, Option<Waker>),
}

/// How one step against the inner downstream ended.
enum StepOutcome<O> {
  Pending(O),
  Done(Finished<O>),
}

/// How one non-pending step against the inner downstream ended.
enum Finished<O> {
  Sent,
  Marked,
  Closed(O),
  CloneFailed(O),
  OutputPanicked(Option<O>),
  MarkPanicked,
}

/// Drives one lane, for the clone `of`, until nothing more may leave or the inner downstream waits
/// for room.
fn drive<S, Origin, O>(
  lane: &Arc<Lane<S, Origin, O>>,
  of: u64,
  panic_limit: Option<NonZeroU32>,
  cx: &mut Context<'_>,
  own: &mut S,
  thrown: &mut Thrown,
) -> Poll<()>
where
  S: Downstream<Origin, O>,
  Origin: Send + 'static,
  O: Send + 'static,
{
  let mut cached_waker: Option<Waker> = None;
  let (mut hands, mut leaving, mut step) = loop {
    let start = {
      let mut state = lock(&lane.state);
      match &state.inner {
        Inner::Out => {
          if cached_waker.is_none() && !state.renew(of, cx.waker(), For::Turn) {
            Start::NeedWaker
          } else {
            let displaced = cached_waker
              .take()
              .and_then(|waker| state.join(of, waker, For::Turn));
            Start::Pending(displaced)
          }
        }
        Inner::Missing | Inner::In(_) => {
          if !state.ordinals.may_leave() {
            debug_assert!(
              !state.waiters.iter().any(|kept| kept.wait != For::Window),
              "who waits for room or for the inner has something to wait for"
            );
            Start::Ready(cached_waker.take())
          } else if cached_waker.is_none() && !state.renew(of, cx.waker(), For::Room) {
            Start::NeedWaker
          } else if let Some((leaving, step)) = state.ordinals.leave() {
            let displaced = cached_waker
              .take()
              .and_then(|waker| state.join(of, waker, For::Room));
            let hands = match mem::replace(&mut state.inner, Inner::Out) {
              Inner::In(inner) => Some(inner),
              Inner::Missing => None,
              Inner::Out => unreachable!("inner was checked not to be Out"),
            };
            Start::Work(hands, leaving, step, displaced)
          } else {
            debug_assert!(
              !state.waiters.iter().any(|kept| kept.wait != For::Window),
              "who waits for room or for the inner has something to wait for"
            );
            Start::Ready(cached_waker.take())
          }
        }
      }
    };
    match start {
      Start::NeedWaker => {
        cached_waker = Some(cx.waker().clone());
      }
      Start::Pending(displaced) => {
        if let Some(waker) = displaced {
          thrown.drop_val(waker);
        }
        return Poll::Pending;
      }
      Start::Ready(unused) => {
        if let Some(waker) = unused {
          thrown.drop_val(waker);
        }
        return Poll::Ready(());
      }
      Start::Work(hands, leaving, step, displaced) => {
        if let Some(waker) = displaced {
          thrown.drop_val(waker);
        }
        break (hands, leaving, step);
      }
    }
  };

  let mut spent: Vec<Spent<Origin, O>> = Vec::new();
  let bell = Waker::from(Arc::clone(lane));

  loop {
    let mut parent = Parent::filed(
      &leaving.origin,
      Position::in_lane(lane.index, leaving.ordinal),
      None,
    );
    if leaving.tail {
      parent = parent.after_the_last();
    }

    if hands.is_none() {
      hands = thrown.catch(|| own.clone());
    }

    let outcome = match (hands.as_mut(), step) {
      (Some(inner), Step::Output(output)) => {
        match thrown.catch(|| inner.poll_ready(&mut Context::from_waker(&bell), parent)) {
          None => StepOutcome::Done(Finished::OutputPanicked(Some(output))),
          Some(Poll::Pending) => StepOutcome::Pending(output),
          Some(Poll::Ready(answer)) if refused(&answer) => {
            StepOutcome::Done(Finished::Closed(output))
          }
          Some(Poll::Ready(_)) => match thrown.catch(|| inner.send(parent, output)) {
            None => StepOutcome::Done(Finished::OutputPanicked(None)),
            Some(answer) if refused(&answer) => {
              let Err(closed) = answer else {
                unreachable!("refused is true only for Err");
              };
              StepOutcome::Done(Finished::Closed(closed.into_inner()))
            }
            Some(_) => StepOutcome::Done(Finished::Sent),
          },
        }
      }
      (None, Step::Output(output)) => StepOutcome::Done(Finished::CloneFailed(output)),
      (Some(inner), Step::Settled(fate)) => {
        if thrown.catch(|| inner.settled(parent, fate)).is_some() {
          StepOutcome::Done(Finished::Marked)
        } else {
          StepOutcome::Done(Finished::MarkPanicked)
        }
      }
      (None, Step::Settled(fate)) => {
        if thrown.catch(|| own.settled(parent, fate)).is_some() {
          StepOutcome::Done(Finished::Marked)
        } else {
          StepOutcome::Done(Finished::MarkPanicked)
        }
      }
    };

    enum After<S, Origin, O> {
      Pending(Vec<Waker>),
      Next(Leaving<Origin>, Step<O>, Vec<Waker>, Option<S>),
      Done(Vec<Waker>, Option<Waker>, Option<S>),
    }

    let after = {
      let mut state = lock(&lane.state);
      let mut wakes = Vec::new();
      match outcome {
        StepOutcome::Pending(output) => {
          if let Some(origin) = state.ordinals.returned(leaving, Returned::Unsent(output)) {
            spent.push(Spent::Origin(origin));
          }
          state.inner = match hands.take() {
            Some(inner) => Inner::In(inner),
            None => Inner::Missing,
          };
          state.take(&[For::Turn], &mut wakes);
          After::Pending(wakes)
        }
        StepOutcome::Done(finished) => {
          let old_inner = match finished {
            Finished::Sent => {
              if let Some(origin) = state.ordinals.returned(leaving, Returned::Done) {
                spent.push(Spent::Origin(origin));
              }
              state.panics = 0;
              None
            }
            Finished::Marked => {
              if let Some(origin) = state.ordinals.returned(leaving, Returned::Done) {
                spent.push(Spent::Origin(origin));
              }
              None
            }
            Finished::Closed(output) => {
              if let Some(origin) = state.ordinals.returned(leaving, Returned::Lost) {
                spent.push(Spent::Origin(origin));
              }
              spent.push(Spent::Output(output));
              state.ordinals.close(&mut spent);
              state.take(&[For::Window], &mut wakes);
              None
            }
            Finished::CloneFailed(output) => {
              if let Some(origin) = state.ordinals.returned(leaving, Returned::Lost) {
                spent.push(Spent::Origin(origin));
              }
              spent.push(Spent::Output(output));
              state.count_panic(panic_limit, &mut spent, &mut wakes);
              None
            }
            Finished::OutputPanicked(output) => {
              if let Some(origin) = state.ordinals.returned(leaving, Returned::Lost) {
                spent.push(Spent::Origin(origin));
              }
              if let Some(output) = output {
                spent.push(Spent::Output(output));
              }
              state.count_panic(panic_limit, &mut spent, &mut wakes);
              hands.take()
            }
            Finished::MarkPanicked => {
              if let Some(origin) = state.ordinals.returned(leaving, Returned::Done) {
                spent.push(Spent::Origin(origin));
              }
              hands.take()
            }
          };
          if let Some((next_leaving, next_step)) = state.ordinals.leave() {
            After::Next(next_leaving, next_step, wakes, old_inner)
          } else {
            state.inner = match hands.take() {
              Some(inner) => Inner::In(inner),
              None => Inner::Missing,
            };
            // This poll's own place first, unwoken. Whoever else waits, with a waker like it too,
            // waits for a poll of its own.
            let mine = state.leave(of);
            state.take(&[For::Room, For::Turn], &mut wakes);
            After::Done(wakes, mine, old_inner)
          }
        }
      }
    };

    match after {
      After::Pending(wakes) => {
        thrown.wake_all(wakes);
        for entry in spent {
          thrown.drop_val(entry);
        }
        return Poll::Pending;
      }
      After::Next(next_leaving, next_step, wakes, old_inner) => {
        thrown.wake_all(wakes);
        if let Some(old_inner) = old_inner {
          thrown.drop_val(old_inner);
        }
        leaving = next_leaving;
        step = next_step;
      }
      After::Done(wakes, mine, old_inner) => {
        thrown.wake_all(wakes);
        if let Some(mine) = mine {
          thrown.drop_val(mine);
        }
        if let Some(old_inner) = old_inner {
          thrown.drop_val(old_inner);
        }
        for entry in spent {
          thrown.drop_val(entry);
        }
        return Poll::Ready(());
      }
    }
  }
}

#[cfg(all(test, not(loom)))]
mod tests;
