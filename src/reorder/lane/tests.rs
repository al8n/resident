use core::{
  num::{NonZeroU32, NonZeroUsize},
  panic::AssertUnwindSafe,
  task::{Context, Poll, Waker},
  time::Duration,
};
use std::{
  collections::VecDeque,
  panic::{catch_unwind, panic_any},
  sync::{
    Arc, Mutex as StdMutex, PoisonError, Weak,
    atomic::{AtomicUsize, Ordering},
    mpsc,
  },
  task::Wake,
  thread,
};

use super::*;
use crate::{
  DownstreamClosed, Generation, MemberIndex, OutcomeKind,
  fixtures::{Below, Counter, DropsWith, Filing, Log},
  member::Mark,
};

const M_A: Member = member(0, 0);
const M_B: Member = member(1, 0);
const M_C: Member = member(2, 0);

const fn member(index: u32, generation: u64) -> Member {
  Member::new(MemberIndex::new(index), Generation::new(generation))
}

fn window(size: usize) -> NonZeroUsize {
  NonZeroUsize::new(size).expect("a window is above zero")
}

fn limit(n: u32) -> Option<NonZeroU32> {
  NonZeroU32::new(n)
}

fn lock_std<T>(mutex: &StdMutex<T>) -> std::sync::MutexGuard<'_, T> {
  mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// An output that counts its own drops and optionally logs a tag when dropped.
struct TrackedOut {
  id: u64,
  drops: Arc<AtomicUsize>,
  drop_log: Option<(&'static str, Arc<StdMutex<Vec<&'static str>>>)>,
}

impl TrackedOut {
  fn new(id: u64) -> (Self, Arc<AtomicUsize>) {
    let drops = Arc::new(AtomicUsize::new(0));
    let out = Self {
      id,
      drops: Arc::clone(&drops),
      drop_log: None,
    };
    (out, drops)
  }

  fn logged(
    id: u64,
    tag: &'static str,
    log: &Arc<StdMutex<Vec<&'static str>>>,
  ) -> (Self, Arc<AtomicUsize>) {
    let drops = Arc::new(AtomicUsize::new(0));
    let out = Self {
      id,
      drops: Arc::clone(&drops),
      drop_log: Some((tag, Arc::clone(log))),
    };
    (out, drops)
  }
}

impl Drop for TrackedOut {
  fn drop(&mut self) {
    self.drops.fetch_add(1, Ordering::SeqCst);
    if let Some((tag, log)) = &self.drop_log {
      lock_std(log).push(tag);
    }
  }
}

/// A panic payload that records its id when dropped, and can also log and panic inside its drop.
struct TrackedPayload {
  id: usize,
  dropped_ids: Arc<StdMutex<Vec<usize>>>,
  drop_log: Option<(&'static str, Arc<StdMutex<Vec<&'static str>>>)>,
  panic_on_drop: bool,
}

impl Drop for TrackedPayload {
  fn drop(&mut self) {
    lock_std(&self.dropped_ids).push(self.id);
    if let Some((tag, log)) = &self.drop_log {
      lock_std(log).push(tag);
    }
    if self.panic_on_drop && !thread::panicking() {
      panic!("a payload whose drop panics");
    }
  }
}

#[derive(Clone, Copy)]
enum ReadyPlan {
  Ok,
  Panic,
}

#[derive(Clone, Copy)]
enum SendPlan {
  Ok,
  Refuse,
  Panic,
}

struct ScriptedNode {
  room: usize,
  closed: bool,
  full_lanes: Vec<usize>,
  line: VecDeque<(u64, Waker)>,
  ready_plan: VecDeque<ReadyPlan>,
  send_plan: VecDeque<SendPlan>,
  clone_plan: VecDeque<bool>,
  always_panic_ready: bool,
  always_panic_settled: bool,
  always_panic_clone: bool,
  panic_next_settled: bool,
  next_payload: usize,
  payload_drops: Arc<StdMutex<Vec<usize>>>,
  payload_drop_log: Option<(&'static str, Arc<StdMutex<Vec<&'static str>>>)>,
  payload_panic_on_drop: bool,
  edge_drop_log: Option<(&'static str, Arc<StdMutex<Vec<&'static str>>>)>,
  next_edge: u64,
  live: usize,
  clone_attempts: usize,
  readies: Vec<(u64, usize, u64)>,
  sent: Vec<(usize, u64, u64)>,
  kept_outputs: Vec<TrackedOut>,
  marks: Vec<(u64, usize, u64, Fate)>,
  flushes: usize,
}

impl ScriptedNode {
  fn next_payload(&mut self) -> TrackedPayload {
    let id = self.next_payload;
    self.next_payload += 1;
    TrackedPayload {
      id,
      dropped_ids: Arc::clone(&self.payload_drops),
      drop_log: self.payload_drop_log.clone(),
      panic_on_drop: self.payload_panic_on_drop,
    }
  }
}

#[derive(Clone)]
struct ScriptedBelow(Arc<StdMutex<ScriptedNode>>);

impl ScriptedBelow {
  fn new(room: usize) -> Self {
    Self(Arc::new(StdMutex::new(ScriptedNode {
      room,
      closed: false,
      full_lanes: Vec::new(),
      line: VecDeque::new(),
      ready_plan: VecDeque::new(),
      send_plan: VecDeque::new(),
      clone_plan: VecDeque::new(),
      always_panic_ready: false,
      always_panic_settled: false,
      always_panic_clone: false,
      panic_next_settled: false,
      next_payload: 0,
      payload_drops: Arc::new(StdMutex::new(Vec::new())),
      payload_drop_log: None,
      payload_panic_on_drop: false,
      edge_drop_log: None,
      next_edge: 0,
      live: 0,
      clone_attempts: 0,
      readies: Vec::new(),
      sent: Vec::new(),
      kept_outputs: Vec::new(),
      marks: Vec::new(),
      flushes: 0,
    })))
  }

  fn edge(&self) -> ScriptedEdge {
    let id = {
      let mut node = lock_std(&self.0);
      node.next_edge += 1;
      node.live += 1;
      node.next_edge
    };
    ScriptedEdge {
      id,
      node: Arc::clone(&self.0),
      held_unit: false,
    }
  }

  fn widen(&self, n: usize) {
    let mut wakes = Vec::new();
    {
      let mut node = lock_std(&self.0);
      node.room += n;
      for _ in 0..n {
        if let Some((_, waker)) = node.line.pop_front() {
          wakes.push(waker);
        }
      }
    }
    for waker in wakes {
      waker.wake();
    }
  }

  fn close(&self) {
    let wakes: Vec<Waker> = {
      let mut node = lock_std(&self.0);
      node.closed = true;
      node.line.drain(..).map(|(_, waker)| waker).collect()
    };
    for waker in wakes {
      waker.wake();
    }
  }

  fn set_full_lane(&self, lane: usize) {
    lock_std(&self.0).full_lanes.push(lane);
  }

  fn clear_full_lanes(&self) {
    let wakes: Vec<Waker> = {
      let mut node = lock_std(&self.0);
      node.full_lanes.clear();
      node.line.drain(..).map(|(_, waker)| waker).collect()
    };
    for waker in wakes {
      waker.wake();
    }
  }

  fn push_ready(&self, plan: ReadyPlan) {
    lock_std(&self.0).ready_plan.push_back(plan);
  }

  fn push_send(&self, plan: SendPlan) {
    lock_std(&self.0).send_plan.push_back(plan);
  }

  fn push_clone_panic(&self) {
    lock_std(&self.0).clone_plan.push_back(true);
  }

  fn always_panic_ready(&self, on: bool) {
    lock_std(&self.0).always_panic_ready = on;
  }

  fn always_panic_settled(&self, on: bool) {
    lock_std(&self.0).always_panic_settled = on;
  }

  fn always_panic_clone(&self, on: bool) {
    lock_std(&self.0).always_panic_clone = on;
  }

  fn panic_next_settled(&self) {
    lock_std(&self.0).panic_next_settled = true;
  }

  fn log_payload_drops(
    &self,
    tag: &'static str,
    log: &Arc<StdMutex<Vec<&'static str>>>,
    panic_on_drop: bool,
  ) {
    let mut node = lock_std(&self.0);
    node.payload_drop_log = Some((tag, Arc::clone(log)));
    node.payload_panic_on_drop = panic_on_drop;
  }

  fn log_edge_drops(&self, tag: &'static str, log: &Arc<StdMutex<Vec<&'static str>>>) {
    lock_std(&self.0).edge_drop_log = Some((tag, Arc::clone(log)));
  }

  fn sent(&self) -> Vec<(usize, u64, u64)> {
    lock_std(&self.0).sent.clone()
  }

  fn marks(&self) -> Vec<(u64, usize, u64, Fate)> {
    lock_std(&self.0).marks.clone()
  }

  fn readies_len(&self) -> usize {
    lock_std(&self.0).readies.len()
  }

  fn flushes(&self) -> usize {
    lock_std(&self.0).flushes
  }

  fn clone_attempts(&self) -> usize {
    lock_std(&self.0).clone_attempts
  }

  fn live(&self) -> usize {
    lock_std(&self.0).live
  }

  fn payload_drops(&self) -> Vec<usize> {
    let drops = Arc::clone(&lock_std(&self.0).payload_drops);
    let out = lock_std(&drops).clone();
    out
  }
}

struct ScriptedEdge {
  id: u64,
  node: Arc<StdMutex<ScriptedNode>>,
  held_unit: bool,
}

impl Clone for ScriptedEdge {
  fn clone(&self) -> Self {
    let outcome = {
      let mut node = lock_std(&self.node);
      node.clone_attempts += 1;
      let panics = node.always_panic_clone || node.clone_plan.pop_front().unwrap_or(false);
      if panics {
        Err(node.next_payload())
      } else {
        node.next_edge += 1;
        node.live += 1;
        Ok(node.next_edge)
      }
    };
    let id = match outcome {
      Ok(id) => id,
      Err(payload) => panic_any(payload),
    };
    Self {
      id,
      node: Arc::clone(&self.node),
      held_unit: false,
    }
  }
}

impl Drop for ScriptedEdge {
  fn drop(&mut self) {
    let (dropped_wakers, wake, log) = {
      let mut node = lock_std(&self.node);
      node.live -= 1;
      let mut removed = Vec::new();
      let mut i = 0;
      while i < node.line.len() {
        if node.line[i].0 == self.id {
          removed.push(node.line.remove(i).expect("index in bounds").1);
        } else {
          i += 1;
        }
      }
      let wake = if self.held_unit {
        node.room += 1;
        node.line.pop_front().map(|(_, waker)| waker)
      } else {
        None
      };
      (removed, wake, node.edge_drop_log.clone())
    };
    if let Some((tag, log)) = log {
      lock_std(&log).push(tag);
    }
    if let Some(waker) = wake {
      waker.wake();
    }
    drop(dropped_wakers);
  }
}

impl Downstream<u64, TrackedOut> for ScriptedEdge {
  fn poll_ready(
    &mut self,
    cx: &mut Context<'_>,
    parent: Parent<'_, u64>,
  ) -> Poll<Result<(), DownstreamClosed<()>>> {
    enum Action {
      Ready,
      Pending,
      Closed,
      Panic(TrackedPayload),
    }

    let action = {
      let mut node = lock_std(&self.node);
      node
        .readies
        .push((self.id, parent.lane_index(), parent.ordinal()));
      if node.always_panic_ready {
        Action::Panic(node.next_payload())
      } else if let Some(plan) = node.ready_plan.pop_front() {
        match plan {
          ReadyPlan::Ok => {
            if !self.held_unit && node.room > 0 {
              node.room -= 1;
              self.held_unit = true;
            }
            Action::Ready
          }
          ReadyPlan::Panic => Action::Panic(node.next_payload()),
        }
      } else if node.closed {
        Action::Closed
      } else if node.full_lanes.contains(&parent.lane_index()) {
        node.line.retain(|(id, _)| *id != self.id);
        node.line.push_back((self.id, cx.waker().clone()));
        Action::Pending
      } else if self.held_unit {
        Action::Ready
      } else if node.room > 0 {
        node.room -= 1;
        self.held_unit = true;
        Action::Ready
      } else {
        node.line.retain(|(id, _)| *id != self.id);
        node.line.push_back((self.id, cx.waker().clone()));
        Action::Pending
      }
    };
    match action {
      Action::Ready => Poll::Ready(Ok(())),
      Action::Pending => Poll::Pending,
      Action::Closed => Poll::Ready(Err(DownstreamClosed::new(()))),
      Action::Panic(payload) => panic_any(payload),
    }
  }

  fn send(
    &mut self,
    parent: Parent<'_, u64>,
    output: TrackedOut,
  ) -> Result<(), DownstreamClosed<TrackedOut>> {
    enum Action {
      Ok,
      Refuse(TrackedOut),
      Panic(TrackedOut, TrackedPayload),
    }

    let action = {
      let mut node = lock_std(&self.node);
      if let Some(plan) = node.send_plan.pop_front() {
        match plan {
          SendPlan::Ok => {
            self.held_unit = false;
            node
              .sent
              .push((parent.lane_index(), parent.ordinal(), output.id));
            node.kept_outputs.push(output);
            Action::Ok
          }
          SendPlan::Refuse => {
            self.held_unit = false;
            Action::Refuse(output)
          }
          SendPlan::Panic => {
            self.held_unit = false;
            Action::Panic(output, node.next_payload())
          }
        }
      } else if node.closed {
        self.held_unit = false;
        Action::Refuse(output)
      } else {
        self.held_unit = false;
        node
          .sent
          .push((parent.lane_index(), parent.ordinal(), output.id));
        node.kept_outputs.push(output);
        Action::Ok
      }
    };
    match action {
      Action::Ok => Ok(()),
      Action::Refuse(output) => Err(DownstreamClosed::new(output)),
      Action::Panic(output, payload) => {
        drop(output);
        panic_any(payload);
      }
    }
  }

  fn settled(&mut self, parent: Parent<'_, u64>, fate: Fate) {
    let payload = {
      let mut node = lock_std(&self.node);
      node
        .marks
        .push((self.id, parent.lane_index(), parent.ordinal(), fate));
      if node.always_panic_settled || mem::take(&mut node.panic_next_settled) {
        Some(node.next_payload())
      } else {
        None
      }
    };
    if let Some(payload) = payload {
      panic_any(payload);
    }
  }

  fn poll_flush(&mut self, _: &mut Context<'_>) -> Poll<()> {
    lock_std(&self.node).flushes += 1;
    Poll::Ready(())
  }
}

/// A waker whose `wake_by_ref` panics.
struct PanickingWake;

impl Wake for PanickingWake {
  fn wake(self: Arc<Self>) {
    self.wake_by_ref();
  }

  fn wake_by_ref(self: &Arc<Self>) {
    panic!("a waker that panics on wake");
  }
}

#[test]
fn r4_a_step_made_ready_inside_a_send_leaves_in_the_same_poll() {
  let log = Log::default();
  let below = Below::new(4, &log);
  let shared = Arc::new(Shared::new(window(2)));

  shared.begun(0, 0, Some(M_A), &10);
  assert!(shared.send(0, 0, false, Some(M_A), 100_u64, &10).is_ok());
  shared.begun(0, 1, Some(M_B), &11);
  assert!(shared.send(0, 1, false, Some(M_B), 101_u64, &11).is_ok());
  shared.settled(0, 1, Fate::Whole, &11);

  {
    let shared = Arc::clone(&shared);
    below.on_send(move || {
      shared.settled(0, 0, Fate::Whole, &10);
    });
  }

  let mut own = below.edge();
  let mut cx = Context::from_waker(Waker::noop());
  assert_eq!(shared.poll_flush(&mut cx, &mut own), Poll::Ready(()));

  let expected_sent = vec![
    (
      Filing {
        origin: 10,
        lane: 0,
        ordinal: 0,
      },
      100,
    ),
    (
      Filing {
        origin: 11,
        lane: 0,
        ordinal: 1,
      },
      101,
    ),
  ];
  let expected_marks = vec![
    (
      Mark::Settled(Fate::Whole),
      Filing {
        origin: 10,
        lane: 0,
        ordinal: 0,
      },
    ),
    (
      Mark::Settled(Fate::Whole),
      Filing {
        origin: 11,
        lane: 0,
        ordinal: 1,
      },
    ),
  ];
  assert_eq!(below.sent(), expected_sent);
  assert_eq!(below.marks(), expected_marks);

  let readies_before = below.readies().len();
  assert_eq!(shared.poll_flush(&mut cx, &mut own), Poll::Ready(()));
  assert_eq!(below.sent(), expected_sent);
  assert_eq!(below.marks(), expected_marks);
  assert_eq!(below.readies().len(), readies_before);
}

#[test]
fn two_waits_for_room_wake_nobody() {
  let log = Log::default();
  let below = Below::new(0, &log);
  let shared = Shared::new(window(2));

  shared.begun(0, 0, Some(M_A), &10);
  assert!(shared.send(0, 0, false, Some(M_A), 1_u64, &10).is_ok());

  let (a_count, a_waker) = Counter::waker();
  let (b_count, b_waker) = Counter::waker();
  let mut own_a = below.edge();
  let mut own_b = below.edge();
  let other = shared.clone();

  assert_eq!(
    shared.poll_flush(&mut Context::from_waker(&a_waker), &mut own_a),
    Poll::Pending
  );
  assert_eq!(a_count.wakes(), 0);
  assert_eq!(b_count.wakes(), 0);

  assert_eq!(
    other.poll_flush(&mut Context::from_waker(&b_waker), &mut own_b),
    Poll::Pending
  );
  assert_eq!(a_count.wakes(), 0);
  assert_eq!(b_count.wakes(), 0);

  below.widen(1);
  assert_eq!(a_count.wakes(), 1);
  assert_eq!(b_count.wakes(), 1);
}

#[test]
fn a_full_lane_holds_back_no_other() {
  for (full, free) in [(0, 1), (1, 0)] {
    let below = ScriptedBelow::new(4);
    below.set_full_lane(full);
    let shared = Shared::new(window(2));

    let (full_out, _) = TrackedOut::new(10);
    let (free_out, _) = TrackedOut::new(20);
    shared.begun(full, 0, Some(M_A), &1);
    assert!(shared.send(full, 0, false, Some(M_A), full_out, &1).is_ok());
    shared.begun(free, 0, Some(M_B), &2);
    assert!(shared.send(free, 0, false, Some(M_B), free_out, &2).is_ok());

    let mut own = below.edge();
    let (_, waker) = Counter::waker();
    assert_eq!(
      shared.poll_flush(&mut Context::from_waker(&waker), &mut own),
      Poll::Pending
    );
    assert_eq!(below.sent(), vec![(free, 0, 20)]);
  }
}

#[test]
fn a_lane_above_one_that_was_never_made_is_driven() {
  let log = Log::default();
  let below = Below::new(4, &log);
  let shared = Shared::new(window(2));

  shared.begun(1, 0, Some(M_A), &10);
  assert!(shared.send(1, 0, false, Some(M_A), 42_u64, &10).is_ok());

  let mut own = below.edge();
  assert_eq!(
    shared.poll_flush(&mut Context::from_waker(Waker::noop()), &mut own),
    Poll::Ready(())
  );
  assert_eq!(
    below.sent(),
    vec![(
      Filing {
        origin: 10,
        lane: 1,
        ordinal: 0,
      },
      42
    )]
  );
}

#[test]
fn a_waker_whose_drop_panics_leaves_the_lane_whole() {
  let log = Log::default();
  let below = Below::new(4, &log);
  let shared = Shared::new(window(1));

  // Ordinal 0 holds an output and is settled; ordinal 1 is open and held by A so ordinal 2 waits
  // at the window until the lane closes.
  shared.begun(0, 0, Some(M_A), &10);
  assert!(shared.send(0, 0, false, Some(M_A), 100_u64, &10).is_ok());
  shared.settled(0, 0, Fate::Whole, &10);
  shared.begun(0, 1, Some(M_A), &11);

  let bad_waker = DropsWith::waker(|| panic!("window waker drop panicked"));
  assert_eq!(
    shared.gate(
      0,
      2,
      false,
      Some(M_B),
      &12,
      &mut Context::from_waker(&bad_waker)
    ),
    Gate::Wait
  );
  drop(bad_waker);

  below.close();
  let mut own = below.edge();
  let mut cx = Context::from_waker(Waker::noop());
  let unwound = catch_unwind(AssertUnwindSafe(|| shared.poll_flush(&mut cx, &mut own)));
  assert!(unwound.is_err(), "waker drop panic must propagate");

  assert_eq!(
    below.marks(),
    vec![(
      Mark::Settled(Fate::GivenUp(OutcomeKind::Displaced)),
      Filing {
        origin: 10,
        lane: 0,
        ordinal: 0,
      },
    )]
  );
  assert_eq!(shared.poll_flush(&mut cx, &mut own), Poll::Ready(()));
}

#[test]
fn an_unwind_costs_the_one_output_it_was_called_for() {
  let below = ScriptedBelow::new(8);
  let shared = Shared::new(window(4));

  let (x, x_drops) = TrackedOut::new(1);
  let (y, y_drops) = TrackedOut::new(2);
  let (z, z_drops) = TrackedOut::new(3);

  shared.begun(0, 0, Some(M_A), &10);
  assert!(shared.send(0, 0, false, Some(M_A), x, &10).is_ok());
  assert!(shared.send(0, 0, false, Some(M_A), y, &10).is_ok());
  shared.settled(0, 0, Fate::Whole, &10);

  shared.begun(0, 1, Some(M_B), &11);
  assert!(shared.send(0, 1, false, Some(M_B), z, &11).is_ok());
  shared.settled(0, 1, Fate::Whole, &11);

  // `poll_ready` unwinds the first time it is asked for x, and at no other call.
  below.push_ready(ReadyPlan::Panic);

  let mut own = below.edge();
  let mut cx = Context::from_waker(Waker::noop());
  let unwound = catch_unwind(AssertUnwindSafe(|| shared.poll_flush(&mut cx, &mut own)));
  assert!(unwound.is_err(), "first panic must propagate");

  assert_eq!(x_drops.load(Ordering::SeqCst), 1, "x must be dropped once");
  assert_eq!(y_drops.load(Ordering::SeqCst), 0, "y stays sent below");
  assert_eq!(z_drops.load(Ordering::SeqCst), 0, "z stays sent below");
  assert_eq!(below.sent(), vec![(0, 0, 2), (0, 1, 3)]);
  let marks: Vec<(usize, u64, Fate)> = below
    .marks()
    .into_iter()
    .map(|(_, lane, ord, fate)| (lane, ord, fate))
    .collect();
  assert_eq!(
    marks,
    vec![
      (0, 0, Fate::GivenUp(OutcomeKind::Displaced)),
      (0, 1, Fate::Whole),
    ]
  );

  let readies_before = below.readies_len();
  let sent_before = below.sent().len();
  let marks_before = below.marks().len();
  let flushes_before = below.flushes();
  assert_eq!(shared.poll_flush(&mut cx, &mut own), Poll::Ready(()));
  assert_eq!(below.readies_len(), readies_before);
  assert_eq!(below.sent().len(), sent_before);
  assert_eq!(below.marks().len(), marks_before);
  assert_eq!(below.flushes(), flushes_before + 1);
}

#[test]
fn a_limit_of_one_closes_its_lane_at_the_first_panic() {
  let below = ScriptedBelow::new(8);
  let shared = Shared::new(window(1));
  shared.set_panic_limit(limit(1));

  let (o1, o1_drops) = TrackedOut::new(1);
  let (o2, o2_drops) = TrackedOut::new(2);

  shared.begun(0, 0, Some(M_A), &10);
  assert!(shared.send(0, 0, false, Some(M_A), o1, &10).is_ok());
  assert!(shared.send(0, 0, false, Some(M_A), o2, &10).is_ok());
  shared.settled(0, 0, Fate::Whole, &10);
  shared.settled(0, 1, Fate::Whole, &11);

  // Hold ordinal 2 so ordinal 3 waits at the window.
  shared.begun(0, 2, Some(M_A), &12);
  let (waiter_count, waiter_waker) = Counter::waker();
  assert_eq!(
    shared.gate(
      0,
      3,
      false,
      Some(M_B),
      &13,
      &mut Context::from_waker(&waiter_waker)
    ),
    Gate::Wait
  );

  below.push_ready(ReadyPlan::Panic);

  let mut own = below.edge();
  let mut cx = Context::from_waker(Waker::noop());
  let unwound = catch_unwind(AssertUnwindSafe(|| shared.poll_flush(&mut cx, &mut own)));
  assert!(unwound.is_err(), "panic must propagate");

  assert!(below.sent().is_empty());
  assert_eq!(o1_drops.load(Ordering::SeqCst), 1);
  assert_eq!(o2_drops.load(Ordering::SeqCst), 1);
  let marks: Vec<(usize, u64, Fate)> = below
    .marks()
    .into_iter()
    .map(|(_, lane, ord, fate)| (lane, ord, fate))
    .collect();
  assert_eq!(
    marks,
    vec![
      (0, 0, Fate::GivenUp(OutcomeKind::Displaced)),
      (0, 1, Fate::Whole),
    ]
  );
  assert_eq!(
    shared.gate(0, 2, false, Some(M_A), &12, &mut cx),
    Gate::Closed
  );
  assert_eq!(waiter_count.wakes(), 1);

  let readies_before = below.readies_len();
  let marks_before = below.marks().len();
  let flushes_before = below.flushes();
  assert_eq!(shared.poll_flush(&mut cx, &mut own), Poll::Ready(()));
  assert_eq!(below.readies_len(), readies_before);
  assert_eq!(below.marks().len(), marks_before);
  assert_eq!(below.flushes(), flushes_before + 1);
}

#[test]
fn a_limit_counts_the_panics_in_a_row() {
  let below = ScriptedBelow::new(16);
  let shared = Shared::new(window(4));
  shared.set_panic_limit(limit(3));

  let (a, a_drops) = TrackedOut::new(1);
  let (b, b_drops) = TrackedOut::new(2);
  let (c, c_drops) = TrackedOut::new(3);
  let (d, d_drops) = TrackedOut::new(4);
  let (e, e_drops) = TrackedOut::new(5);

  shared.begun(0, 0, Some(M_A), &10);
  for out in [a, b, c, d] {
    assert!(shared.send(0, 0, false, Some(M_A), out, &10).is_ok());
  }
  shared.settled(0, 0, Fate::Whole, &10);
  shared.begun(0, 1, Some(M_B), &11);
  assert!(shared.send(0, 1, false, Some(M_B), e, &11).is_ok());

  // a: poll_ready unwinds; b: send unwinds; c: sent; d: poll_ready unwinds; 0's mark told;
  // e: send unwinds.
  below.push_ready(ReadyPlan::Panic);
  below.push_ready(ReadyPlan::Ok);
  below.push_send(SendPlan::Panic);
  below.push_ready(ReadyPlan::Ok);
  below.push_send(SendPlan::Ok);
  below.push_ready(ReadyPlan::Panic);
  below.push_ready(ReadyPlan::Ok);
  below.push_send(SendPlan::Panic);

  let mut own = below.edge();
  let mut cx = Context::from_waker(Waker::noop());
  let unwound = catch_unwind(AssertUnwindSafe(|| shared.poll_flush(&mut cx, &mut own)));
  assert!(unwound.is_err());

  assert_eq!(
    shared.gate(0, 1, false, Some(M_B), &11, &mut cx),
    Gate::Open
  );
  assert_eq!(below.sent(), vec![(0, 0, 3)]);
  assert_eq!(a_drops.load(Ordering::SeqCst), 1);
  assert_eq!(b_drops.load(Ordering::SeqCst), 1);
  assert_eq!(c_drops.load(Ordering::SeqCst), 0);
  assert_eq!(d_drops.load(Ordering::SeqCst), 1);
  assert_eq!(e_drops.load(Ordering::SeqCst), 1);
  assert_eq!(below.marks().len(), 1);
  assert_eq!(below.marks()[0].3, Fate::GivenUp(OutcomeKind::Displaced));

  // Two panics in a row stand across the poll; a failed clone for f is the third and closes the
  // lane before g is asked of anybody.
  let (f, f_drops) = TrackedOut::new(6);
  let (g, g_drops) = TrackedOut::new(7);
  assert!(shared.send(0, 1, false, Some(M_B), f, &11).is_ok());
  assert!(shared.send(0, 1, false, Some(M_B), g, &11).is_ok());

  below.push_clone_panic();
  let readies_before = below.readies_len();
  let clones_before = below.clone_attempts();
  let unwound = catch_unwind(AssertUnwindSafe(|| shared.poll_flush(&mut cx, &mut own)));
  assert!(unwound.is_err());

  assert_eq!(
    shared.gate(0, 1, false, Some(M_B), &11, &mut cx),
    Gate::Closed
  );
  assert_eq!(f_drops.load(Ordering::SeqCst), 1);
  assert_eq!(g_drops.load(Ordering::SeqCst), 1);
  assert_eq!(below.readies_len(), readies_before);
  assert_eq!(below.clone_attempts(), clones_before + 1);
  assert_eq!(below.sent(), vec![(0, 0, 3)]);
}

#[test]
fn with_no_limit_no_lane_closes() {
  let below = ScriptedBelow::new(128);
  let shared = Shared::new(window(4));
  assert_eq!(shared.panic_limit(), None);

  shared.begun(0, 0, Some(M_A), &10);
  let mut drop_counts = Vec::with_capacity(64);
  for i in 0..64_u64 {
    let (out, drops) = TrackedOut::new(i);
    drop_counts.push(drops);
    assert!(shared.send(0, 0, false, Some(M_A), out, &10).is_ok());
    below.push_ready(ReadyPlan::Panic);
  }

  let mut own = below.edge();
  let mut cx = Context::from_waker(Waker::noop());
  let unwound = catch_unwind(AssertUnwindSafe(|| shared.poll_flush(&mut cx, &mut own)));
  assert!(unwound.is_err());

  for (i, drops) in drop_counts.iter().enumerate() {
    assert_eq!(
      drops.load(Ordering::SeqCst),
      1,
      "output {i} must be dropped once"
    );
  }
  assert_eq!(
    shared.gate(0, 0, false, Some(M_A), &10, &mut cx),
    Gate::Open
  );

  let (last, last_drops) = TrackedOut::new(64);
  assert!(shared.send(0, 0, false, Some(M_A), last, &10).is_ok());
  assert_eq!(shared.poll_flush(&mut cx, &mut own), Poll::Ready(()));
  assert_eq!(last_drops.load(Ordering::SeqCst), 0);
  assert_eq!(below.sent(), vec![(0, 0, 64)]);
}

#[test]
fn each_lane_counts_its_own_panics() {
  let below = ScriptedBelow::new(16);
  let shared = Shared::new(window(4));
  shared.set_panic_limit(limit(2));

  let (a0, _) = TrackedOut::new(1);
  let (b0, _) = TrackedOut::new(2);
  shared.begun(0, 0, Some(M_A), &10);
  assert!(shared.send(0, 0, false, Some(M_A), a0, &10).is_ok());
  shared.begun(1, 0, Some(M_B), &20);
  assert!(shared.send(1, 0, false, Some(M_B), b0, &20).is_ok());

  below.push_ready(ReadyPlan::Panic);
  below.push_ready(ReadyPlan::Panic);

  let mut own = below.edge();
  let mut cx = Context::from_waker(Waker::noop());
  assert!(catch_unwind(AssertUnwindSafe(|| shared.poll_flush(&mut cx, &mut own))).is_err());

  assert_eq!(
    shared.gate(0, 0, false, Some(M_A), &10, &mut cx),
    Gate::Open
  );
  assert_eq!(
    shared.gate(1, 0, false, Some(M_B), &20, &mut cx),
    Gate::Open
  );

  let (a1, _) = TrackedOut::new(3);
  let (b1, _) = TrackedOut::new(4);
  assert!(shared.send(0, 0, false, Some(M_A), a1, &10).is_ok());
  assert!(shared.send(1, 0, false, Some(M_B), b1, &20).is_ok());
  below.push_ready(ReadyPlan::Panic);
  below.push_ready(ReadyPlan::Ok);

  assert!(catch_unwind(AssertUnwindSafe(|| shared.poll_flush(&mut cx, &mut own))).is_err());
  assert_eq!(
    shared.gate(0, 0, false, Some(M_A), &10, &mut cx),
    Gate::Closed
  );
  assert_eq!(
    shared.gate(1, 0, false, Some(M_B), &20, &mut cx),
    Gate::Open
  );
  assert_eq!(below.sent(), vec![(1, 0, 4)]);
}

#[test]
fn a_mark_that_unwinds_is_not_counted() {
  let below = ScriptedBelow::new(8);
  let shared = Shared::new(window(4));
  shared.set_panic_limit(limit(1));

  shared.settled(0, 0, Fate::Whole, &10);
  below.panic_next_settled();

  let mut own = below.edge();
  let mut cx = Context::from_waker(Waker::noop());
  assert!(catch_unwind(AssertUnwindSafe(|| shared.poll_flush(&mut cx, &mut own))).is_err());

  assert_eq!(
    shared.gate(0, 1, false, Some(M_A), &11, &mut cx),
    Gate::Open
  );
  let (out, _) = TrackedOut::new(99);
  assert!(shared.send(0, 1, false, Some(M_A), out, &11).is_ok());
  assert_eq!(shared.poll_flush(&mut cx, &mut own), Poll::Ready(()));
  assert_eq!(below.sent(), vec![(0, 1, 99)]);
}

#[test]
fn a_limit_that_is_set_late_holds_for_every_lane() {
  let below = ScriptedBelow::new(8);
  let shared = Shared::new(window(4));

  shared.begun(0, 0, Some(M_A), &10);
  let (o1, _) = TrackedOut::new(1);
  let (o2, _) = TrackedOut::new(2);
  assert!(shared.send(0, 0, false, Some(M_A), o1, &10).is_ok());
  assert!(shared.send(0, 0, false, Some(M_A), o2, &10).is_ok());
  below.push_ready(ReadyPlan::Panic);
  below.push_ready(ReadyPlan::Panic);

  let mut own = below.edge();
  let mut cx = Context::from_waker(Waker::noop());
  assert!(catch_unwind(AssertUnwindSafe(|| shared.poll_flush(&mut cx, &mut own))).is_err());

  shared.set_panic_limit(limit(2));
  assert_eq!(
    shared.gate(0, 0, false, Some(M_A), &10, &mut cx),
    Gate::Open
  );

  let (o3, o3_drops) = TrackedOut::new(3);
  assert!(shared.send(0, 0, false, Some(M_A), o3, &10).is_ok());
  below.push_ready(ReadyPlan::Panic);
  assert!(catch_unwind(AssertUnwindSafe(|| shared.poll_flush(&mut cx, &mut own))).is_err());
  assert_eq!(o3_drops.load(Ordering::SeqCst), 1);
  assert_eq!(
    shared.gate(0, 0, false, Some(M_A), &10, &mut cx),
    Gate::Closed
  );
}

#[test]
fn an_inner_that_always_unwinds_leaves_nothing_behind() {
  for clone_always_panics in [false, true] {
    let below = ScriptedBelow::new(8);
    if clone_always_panics {
      below.always_panic_clone(true);
    } else {
      below.always_panic_ready(true);
    }
    below.always_panic_settled(true);

    let shared = Shared::new(window(4));
    let mut drop_counts = Vec::new();
    for ord in 0..2_u64 {
      let origin = 10 + ord;
      shared.begun(0, ord, Some(M_A), &origin);
      for k in 0..2_u64 {
        let (out, drops) = TrackedOut::new(ord * 10 + k);
        drop_counts.push(drops);
        assert!(shared.send(0, ord, false, Some(M_A), out, &origin).is_ok());
      }
      shared.settled(0, ord, Fate::Whole, &origin);
    }

    let mut own = below.edge();
    let own_id = own.id;
    let mut cx = Context::from_waker(Waker::noop());
    let payload = catch_unwind(AssertUnwindSafe(|| shared.poll_flush(&mut cx, &mut own)))
      .expect_err("the first panic must propagate");

    let first_id = payload
      .downcast_ref::<TrackedPayload>()
      .expect("payload is TrackedPayload")
      .id;
    assert_eq!(first_id, 0, "the first panic payload must be resumed");

    // Every other payload was already disposed of once before the first payload is dropped.
    let expected_total = if clone_always_panics { 8 } else { 6 };
    let mut dropped_before = below.payload_drops();
    dropped_before.sort_unstable();
    let expected_others: Vec<usize> = (1..expected_total).collect();
    assert_eq!(dropped_before, expected_others);

    drop(payload);
    let mut dropped_after = below.payload_drops();
    dropped_after.sort_unstable();
    let expected_all: Vec<usize> = (0..expected_total).collect();
    assert_eq!(dropped_after, expected_all);

    for (i, drops) in drop_counts.iter().enumerate() {
      assert_eq!(
        drops.load(Ordering::SeqCst),
        1,
        "output {i} must be dropped once"
      );
    }

    let marks = below.marks();
    assert_eq!(marks.len(), 2);
    assert_eq!(marks[0].1, 0);
    assert_eq!(marks[0].2, 0);
    assert_eq!(marks[0].3, Fate::GivenUp(OutcomeKind::Displaced));
    assert_eq!(marks[1].1, 0);
    assert_eq!(marks[1].2, 1);
    assert_eq!(marks[1].3, Fate::GivenUp(OutcomeKind::Displaced));
    if clone_always_panics {
      assert_eq!(marks[0].0, own_id, "mark 0 must be told on own");
      assert_eq!(marks[1].0, own_id, "mark 1 must be told on own");
    } else {
      assert_ne!(marks[0].0, own_id);
      assert_ne!(marks[1].0, own_id);
    }

    let readies_before = below.readies_len();
    let marks_before = below.marks().len();
    let clones_before = below.clone_attempts();
    let flushes_before = below.flushes();
    assert_eq!(shared.poll_flush(&mut cx, &mut own), Poll::Ready(()));
    assert_eq!(below.readies_len(), readies_before);
    assert_eq!(below.marks().len(), marks_before);
    assert_eq!(below.clone_attempts(), clones_before);
    assert_eq!(below.flushes(), flushes_before + 1);
  }
}

#[test]
fn a_panic_waits_for_an_output_that_waits_for_room() {
  // Case 1: 0 holds x and y; no room; poll_ready unwinds at x; y waits for room.
  {
    let below = ScriptedBelow::new(0);
    let shared = Shared::new(window(4));
    let (x, x_drops) = TrackedOut::new(1);
    let (y, _) = TrackedOut::new(2);
    shared.begun(0, 0, Some(M_A), &10);
    assert!(shared.send(0, 0, false, Some(M_A), x, &10).is_ok());
    assert!(shared.send(0, 0, false, Some(M_A), y, &10).is_ok());
    below.push_ready(ReadyPlan::Panic);

    let (wakes, waker) = Counter::waker();
    let mut own = below.edge();
    let mut cx = Context::from_waker(&waker);
    assert_eq!(shared.poll_flush(&mut cx, &mut own), Poll::Pending);
    assert_eq!(x_drops.load(Ordering::SeqCst), 1);
    assert!(below.sent().is_empty());

    below.widen(1);
    assert_eq!(wakes.wakes(), 1);

    let payload = catch_unwind(AssertUnwindSafe(|| shared.poll_flush(&mut cx, &mut own)))
      .expect_err("stored payload must unwind once the poll finishes");
    assert_eq!(
      payload
        .downcast_ref::<TrackedPayload>()
        .expect("TrackedPayload")
        .id,
      0
    );
    assert_eq!(below.sent(), vec![(0, 0, 2)]);
    assert_eq!(shared.poll_flush(&mut cx, &mut own), Poll::Ready(()));
  }

  // Case 2 (twin): lane 0 has nothing left after its unwind, and lane 1 waits for room.
  {
    let below = ScriptedBelow::new(4);
    below.set_full_lane(1);
    let shared = Shared::new(window(4));
    let (x, x_drops) = TrackedOut::new(1);
    let (y, _) = TrackedOut::new(2);
    shared.begun(0, 0, Some(M_A), &10);
    assert!(shared.send(0, 0, false, Some(M_A), x, &10).is_ok());
    shared.begun(1, 0, Some(M_B), &20);
    assert!(shared.send(1, 0, false, Some(M_B), y, &20).is_ok());
    below.push_ready(ReadyPlan::Panic);

    let (wakes, waker) = Counter::waker();
    let mut own = below.edge();
    let mut cx = Context::from_waker(&waker);
    assert_eq!(shared.poll_flush(&mut cx, &mut own), Poll::Pending);
    assert_eq!(x_drops.load(Ordering::SeqCst), 1);
    assert!(below.sent().is_empty());
    // Lane 0 is done, and wakes whoever else waits there: this poll's own waker too, where
    // `will_wake` does not know its clone. It compares the address of their vtable as well, which
    // Miri does not keep the same from one clone to the next.
    let before = wakes.wakes();
    assert!(before <= usize::from(cfg!(miri)));

    below.clear_full_lanes();
    assert_eq!(wakes.wakes(), before + 1);

    let payload = catch_unwind(AssertUnwindSafe(|| shared.poll_flush(&mut cx, &mut own)))
      .expect_err("stored payload must unwind once lane 1 finishes");
    assert_eq!(
      payload
        .downcast_ref::<TrackedPayload>()
        .expect("TrackedPayload")
        .id,
      0
    );
    assert_eq!(below.sent(), vec![(1, 0, 2)]);
    assert_eq!(shared.poll_flush(&mut cx, &mut own), Poll::Ready(()));
  }
}

#[test]
fn a_payload_that_nobody_takes_goes_with_the_last_clone() {
  let drop_log = Arc::new(StdMutex::new(Vec::new()));
  let below = ScriptedBelow::new(0);
  below.log_payload_drops("payload", &drop_log, true);

  let shared = Shared::new(window(4));
  let (x, x_drops) = TrackedOut::new(1);
  let (y, y_drops) = TrackedOut::logged(2, "y", &drop_log);
  shared.begun(0, 0, Some(M_A), &10);
  assert!(shared.send(0, 0, false, Some(M_A), x, &10).is_ok());
  assert!(shared.send(0, 0, false, Some(M_A), y, &10).is_ok());
  below.push_ready(ReadyPlan::Panic);

  {
    let mut own = below.edge();
    let (_, waker) = Counter::waker();
    assert_eq!(
      shared.poll_flush(&mut Context::from_waker(&waker), &mut own),
      Poll::Pending
    );
  }
  assert_eq!(x_drops.load(Ordering::SeqCst), 1);
  assert_eq!(y_drops.load(Ordering::SeqCst), 0);
  assert!(below.payload_drops().is_empty());

  // Log only the lane's inner drop that happens during `Shared`'s drop.
  lock_std(&drop_log).clear();
  below.log_edge_drops("inner", &drop_log);

  drop(shared);

  assert_eq!(below.live(), 0);
  assert_eq!(y_drops.load(Ordering::SeqCst), 1);
  assert_eq!(below.payload_drops(), vec![0]);
  assert_eq!(*lock_std(&drop_log), vec!["inner", "y", "payload"]);
}

#[test]
fn an_unwind_wakes_who_found_the_inner_out() {
  let log = Log::default();
  let below = Below::new(4, &log);
  let shared = Shared::new(window(2));

  shared.begun(0, 0, Some(M_A), &10);
  assert!(shared.send(0, 0, false, Some(M_A), 7_u64, &10).is_ok());
  below.panic_next_send();

  let (other_wakes, other_waker) = Counter::waker();
  let other = Arc::new(shared.clone());
  {
    let other = Arc::clone(&other);
    let mut other_own = below.edge();
    let other_waker = other_waker.clone();
    below.on_send(move || {
      assert_eq!(
        other.poll_flush(&mut Context::from_waker(&other_waker), &mut other_own),
        Poll::Pending
      );
    });
  }

  let mut own = below.edge();
  let mut cx = Context::from_waker(Waker::noop());
  assert!(catch_unwind(AssertUnwindSafe(|| shared.poll_flush(&mut cx, &mut own))).is_err());
  assert_eq!(other_wakes.wakes(), 1);
}

#[test]
fn an_output_that_a_send_took_is_not_sent_again() {
  let log = Log::default();
  let below = Below::new(4, &log);
  let shared = Shared::new(window(2));

  shared.begun(0, 0, Some(M_A), &10);
  assert!(shared.send(0, 0, false, Some(M_A), 42_u64, &10).is_ok());
  shared.settled(0, 0, Fate::Whole, &10);
  below.panic_next_send();

  let mut own = below.edge();
  let mut cx = Context::from_waker(Waker::noop());
  assert!(catch_unwind(AssertUnwindSafe(|| shared.poll_flush(&mut cx, &mut own))).is_err());

  let filing = Filing {
    origin: 10,
    lane: 0,
    ordinal: 0,
  };
  assert_eq!(below.sent(), vec![(filing, 42)]);
  assert_eq!(
    below.marks(),
    vec![(Mark::Settled(Fate::GivenUp(OutcomeKind::Displaced)), filing)]
  );
  assert_eq!(shared.poll_flush(&mut cx, &mut own), Poll::Ready(()));
  assert_eq!(below.sent(), vec![(filing, 42)]);
}

#[test]
fn a_refused_output_gives_its_item_up() {
  let below = ScriptedBelow::new(8);
  let shared = Shared::new(window(2));

  let (o0, o0_drops) = TrackedOut::new(10);
  let (o1, o1_drops) = TrackedOut::new(20);
  shared.begun(0, 0, Some(M_A), &10);
  assert!(shared.send(0, 0, false, Some(M_A), o0, &10).is_ok());
  assert!(shared.send(0, 0, false, Some(M_A), o1, &10).is_ok());
  shared.settled(0, 0, Fate::Whole, &10);
  shared.settled(0, 1, Fate::Whole, &11);

  below.push_send(SendPlan::Refuse);

  let mut own = below.edge();
  let mut cx = Context::from_waker(Waker::noop());
  assert_eq!(shared.poll_flush(&mut cx, &mut own), Poll::Ready(()));

  assert!(below.sent().is_empty());
  assert_eq!(o0_drops.load(Ordering::SeqCst), 1);
  assert_eq!(o1_drops.load(Ordering::SeqCst), 1);
  assert_eq!(
    shared.gate(0, 2, false, Some(M_A), &12, &mut cx),
    Gate::Closed
  );

  // Later marks continue to pass on in order.
  shared.settled(0, 2, Fate::Whole, &12);
  assert_eq!(shared.poll_flush(&mut cx, &mut own), Poll::Ready(()));
  let marks: Vec<(usize, u64, Fate)> = below
    .marks()
    .into_iter()
    .map(|(_, lane, ord, fate)| (lane, ord, fate))
    .collect();
  assert_eq!(
    marks,
    vec![
      (0, 0, Fate::GivenUp(OutcomeKind::Displaced)),
      (0, 1, Fate::Whole),
      (0, 2, Fate::Whole),
    ]
  );
}

#[test]
fn a_close_passes_every_mark_on() {
  let below = ScriptedBelow::new(8);
  let shared = Shared::new(window(1));

  let (o0, o0_drops) = TrackedOut::new(10);
  let (o2, o2_drops) = TrackedOut::new(20);
  shared.begun(0, 0, Some(M_A), &10);
  assert!(shared.send(0, 0, false, Some(M_A), o0, &10).is_ok());
  shared.settled(0, 0, Fate::Whole, &10);
  shared.settled(0, 1, Fate::Whole, &11);
  shared.begun(0, 2, Some(M_A), &12);
  assert!(shared.send(0, 2, false, Some(M_A), o2, &12).is_ok());

  let (waiter_count, waiter_waker) = Counter::waker();
  assert_eq!(
    shared.gate(
      0,
      3,
      false,
      Some(M_B),
      &13,
      &mut Context::from_waker(&waiter_waker)
    ),
    Gate::Wait
  );

  below.close();

  let mut own = below.edge();
  let mut cx = Context::from_waker(Waker::noop());
  assert_eq!(shared.poll_flush(&mut cx, &mut own), Poll::Ready(()));

  assert!(below.sent().is_empty());
  assert_eq!(o0_drops.load(Ordering::SeqCst), 1);
  assert_eq!(o2_drops.load(Ordering::SeqCst), 1);
  assert_eq!(waiter_count.wakes(), 1);
  assert_eq!(
    shared.gate(0, 2, false, Some(M_A), &12, &mut cx),
    Gate::Closed
  );

  shared.settled(0, 2, Fate::Whole, &12);
  shared.settled(0, 3, Fate::Whole, &13);
  assert_eq!(shared.poll_flush(&mut cx, &mut own), Poll::Ready(()));

  let marks: Vec<(usize, u64, Fate)> = below
    .marks()
    .into_iter()
    .map(|(_, lane, ord, fate)| (lane, ord, fate))
    .collect();
  assert_eq!(
    marks,
    vec![
      (0, 0, Fate::GivenUp(OutcomeKind::Displaced)),
      (0, 1, Fate::Whole),
      (0, 2, Fate::GivenUp(OutcomeKind::Displaced)),
      (0, 3, Fate::Whole),
    ]
  );
}

#[test]
fn a_mark_whose_origin_cannot_be_cloned_stops_no_lane() {
  struct FlakyOrigin {
    id: u64,
    panic_on_clone: bool,
  }

  impl Clone for FlakyOrigin {
    fn clone(&self) -> Self {
      if self.panic_on_clone {
        panic!("origin clone panicked");
      }
      Self {
        id: self.id,
        panic_on_clone: false,
      }
    }
  }

  #[derive(Clone, Default)]
  struct RecordsMarks(Arc<StdMutex<Vec<(u64, u64, Fate)>>>);

  impl Downstream<FlakyOrigin, u64> for RecordsMarks {
    fn poll_ready(
      &mut self,
      _: &mut Context<'_>,
      _: Parent<'_, FlakyOrigin>,
    ) -> Poll<Result<(), DownstreamClosed<()>>> {
      Poll::Ready(Ok(()))
    }

    fn send(&mut self, _: Parent<'_, FlakyOrigin>, _: u64) -> Result<(), DownstreamClosed<u64>> {
      Ok(())
    }

    fn settled(&mut self, parent: Parent<'_, FlakyOrigin>, fate: Fate) {
      lock_std(&self.0).push((parent.origin().id, parent.ordinal(), fate));
    }
  }

  let shared = Shared::<RecordsMarks, FlakyOrigin, u64>::new(window(2));
  let bad = FlakyOrigin {
    id: 10,
    panic_on_clone: true,
  };
  let good = FlakyOrigin {
    id: 11,
    panic_on_clone: false,
  };

  assert!(
    catch_unwind(AssertUnwindSafe(|| shared.settled(0, 0, Fate::Whole, &bad))).is_err(),
    "origin clone panic must propagate"
  );
  shared.settled(0, 1, Fate::Whole, &good);

  let mut own = RecordsMarks::default();
  assert_eq!(
    shared.poll_flush(&mut Context::from_waker(Waker::noop()), &mut own),
    Poll::Ready(())
  );
  assert_eq!(*lock_std(&own.0), vec![(11, 1, Fate::Whole)]);
}

/// An origin whose clone panics, but where it holds `true`.
struct Clones(bool);

impl Clone for Clones {
  fn clone(&self) -> Self {
    assert!(self.0, "this origin cannot be cloned");
    Self(true)
  }
}

#[test]
fn failed_origin_clone_in_begun_still_enforces_reorder_window_bound() {
  let shared = Shared::<(), Clones, u64>::new(window(1));
  assert!(
    catch_unwind(AssertUnwindSafe(|| shared.begun(
      0,
      0,
      Some(M_A),
      &Clones(false)
    )))
    .is_err(),
    "the clone's panic goes on out of begun"
  );

  let (_, waker) = Counter::waker();
  assert_eq!(
    shared.gate(
      0,
      1,
      false,
      Some(M_B),
      &Clones(true),
      &mut Context::from_waker(&waker)
    ),
    Gate::Wait,
    "member B waits behind ordinal 0, which member A has in hand"
  );
}

/// Whoever waits behind an item whose origin could not be cloned as it was begun is woken once that
/// item is let go, by a requeue or a settle, whether or not its origin is cloned by then; and the
/// member that has the item in hand never waits on it.
#[test]
fn a_wait_behind_an_item_with_no_origin_ends_as_the_item_is_let_go() {
  type Order = Shared<(), Clones, u64>;
  type Call = (&'static str, fn(&Order));
  fn its_own_door(order: &Order, origin: Clones) {
    let mut cx = Context::from_waker(Waker::noop());
    let _ = order.gate(0, 0, false, Some(M_A), &origin, &mut cx);
  }
  let meanwhile: [Call; 3] = [
    ("no door", |_| {}),
    ("a door with no origin", |order| {
      its_own_door(order, Clones(false))
    }),
    ("a door with its origin", |order| {
      its_own_door(order, Clones(true))
    }),
  ];
  let ends: [Call; 4] = [
    ("requeued", |order| order.requeued(0, 0, &Clones(true))),
    ("requeued with no origin", |order| {
      order.requeued(0, 0, &Clones(false));
    }),
    ("settled", |order| {
      order.settled(0, 0, Fate::Whole, &Clones(true));
    }),
    ("settled with no origin", |order| {
      order.settled(0, 0, Fate::Whole, &Clones(false));
    }),
  ];
  for (door, asks) in meanwhile {
    for (end, lets_go) in ends {
      let case = format!("{door}, then {end}");
      let order = Order::new(window(1));
      let call = |call: &dyn Fn(&Order)| catch_unwind(AssertUnwindSafe(|| call(&order)));
      let (wakes, waker) = Counter::waker();
      let behind = |by| {
        let mut cx = Context::from_waker(&waker);
        order.gate(0, 1, false, Some(by), &Clones(true), &mut cx)
      };

      assert!(call(&|order| order.begun(0, 0, Some(M_A), &Clones(false))).is_err());
      let _ = call(&asks);
      assert_eq!(behind(M_A), Gate::Open, "{case}");
      assert_eq!(behind(M_B), Gate::Wait, "{case}");
      assert_eq!(wakes.wakes(), 0, "{case}");
      let _ = call(&lets_go);
      assert_eq!(wakes.wakes(), 1, "{case}");
      assert_eq!(behind(M_B), Gate::Open, "{case}");
    }
  }
}

#[test]
fn a_waker_that_panics_keeps_no_other_from_being_woken() {
  let shared = Shared::<(), u64, core::convert::Infallible>::new(window(1));
  shared.begun(0, 0, Some(M_A), &10);

  let bad_waker = Waker::from(Arc::new(PanickingWake));
  assert_eq!(
    shared.gate(
      0,
      1,
      false,
      Some(M_B),
      &11,
      &mut Context::from_waker(&bad_waker)
    ),
    Gate::Wait
  );
  let (second_count, second_waker) = Counter::waker();
  let other = shared.clone();
  assert_eq!(
    other.gate(
      0,
      2,
      false,
      Some(M_C),
      &12,
      &mut Context::from_waker(&second_waker)
    ),
    Gate::Wait
  );

  let unwound = catch_unwind(AssertUnwindSafe(|| shared.settled(0, 0, Fate::Whole, &10)));
  assert!(unwound.is_err(), "first waker panic must propagate");
  assert_eq!(second_count.wakes(), 1, "second waiter must still be woken");
}

#[test]
fn the_last_drop_lets_every_inner_go_before_any_output() {
  let drop_log = Arc::new(StdMutex::new(Vec::new()));
  let below = ScriptedBelow::new(0);
  let shared = Shared::new(window(2));

  let (out0, drops0) = TrackedOut::logged(1, "output", &drop_log);
  let (out1, drops1) = TrackedOut::logged(2, "output", &drop_log);
  shared.begun(0, 0, Some(M_A), &10);
  assert!(shared.send(0, 0, false, Some(M_A), out0, &10).is_ok());
  shared.begun(1, 0, Some(M_B), &20);
  assert!(shared.send(1, 0, false, Some(M_B), out1, &20).is_ok());

  {
    let mut own = below.edge();
    let (_, waker) = Counter::waker();
    assert_eq!(
      shared.poll_flush(&mut Context::from_waker(&waker), &mut own),
      Poll::Pending
    );
  }
  assert_eq!(below.live(), 2);

  lock_std(&drop_log).clear();
  below.log_edge_drops("inner", &drop_log);

  drop(shared);

  assert_eq!(
    below.live(),
    0,
    "no inner downstream may outlive the last drop"
  );
  assert_eq!(drops0.load(Ordering::SeqCst), 1);
  assert_eq!(drops1.load(Ordering::SeqCst), 1);
  assert_eq!(
    *lock_std(&drop_log),
    vec!["inner", "inner", "output", "output"]
  );
}

#[test]
fn the_inners_own_flush_is_polled() {
  let log = Log::default();
  let below = Below::new(4, &log);
  let shared = Shared::<_, u64, u64>::new(window(2));

  below.hold_flushes();
  let (wakes, waker) = Counter::waker();
  let mut own = below.edge();
  let mut cx = Context::from_waker(&waker);

  assert_eq!(shared.poll_flush(&mut cx, &mut own), Poll::Pending);
  let flushes = below.flushes();
  assert_eq!(flushes.len(), 1);
  #[cfg(not(miri))]
  assert!(flushes[0].will_wake(&waker));
  flushes[0].wake_by_ref();
  assert_eq!(wakes.wakes(), 1);

  below.flushable();
  assert_eq!(wakes.wakes(), 2);
  assert_eq!(shared.poll_flush(&mut cx, &mut own), Poll::Ready(()));
}

#[test]
fn no_caller_code_runs_under_a_lock() {
  type SharedRe = Shared<ReenterEdge, ReenterOrigin, ReenterOut>;

  struct ReenterState {
    shared: StdMutex<Weak<SharedRe>>,
    reentered: AtomicUsize,
    room: AtomicUsize,
  }

  impl ReenterState {
    fn touch(&self) {
      let Some(shared) = lock_std(&self.shared).upgrade() else {
        return;
      };
      self.reentered.fetch_add(1, Ordering::SeqCst);
      // Ordinal 0 is passed on before re-entry is armed, so `settled` takes both the table lock
      // and the lane lock without cloning the origin again.
      let probe = ReenterOrigin {
        state: Weak::new(),
        id: 0,
      };
      shared.settled(0, 0, Fate::Whole, &probe);
    }
  }

  struct ReenterOrigin {
    state: Weak<ReenterState>,
    id: u64,
  }

  impl Clone for ReenterOrigin {
    fn clone(&self) -> Self {
      if let Some(state) = self.state.upgrade() {
        state.touch();
      }
      Self {
        state: Weak::clone(&self.state),
        id: self.id,
      }
    }
  }

  impl Drop for ReenterOrigin {
    fn drop(&mut self) {
      if let Some(state) = self.state.upgrade() {
        state.touch();
      }
    }
  }

  struct ReenterOut {
    state: Weak<ReenterState>,
  }

  impl Drop for ReenterOut {
    fn drop(&mut self) {
      if let Some(state) = self.state.upgrade() {
        state.touch();
      }
    }
  }

  struct ReenterEdge {
    state: Arc<ReenterState>,
  }

  impl Clone for ReenterEdge {
    fn clone(&self) -> Self {
      self.state.touch();
      Self {
        state: Arc::clone(&self.state),
      }
    }
  }

  impl Drop for ReenterEdge {
    fn drop(&mut self) {
      self.state.touch();
    }
  }

  impl Downstream<ReenterOrigin, ReenterOut> for ReenterEdge {
    fn poll_ready(
      &mut self,
      _: &mut Context<'_>,
      _: Parent<'_, ReenterOrigin>,
    ) -> Poll<Result<(), DownstreamClosed<()>>> {
      self.state.touch();
      let room = self.state.room.load(Ordering::SeqCst);
      if room == 0 {
        Poll::Ready(Err(DownstreamClosed::new(())))
      } else {
        Poll::Ready(Ok(()))
      }
    }

    fn send(
      &mut self,
      _: Parent<'_, ReenterOrigin>,
      output: ReenterOut,
    ) -> Result<(), DownstreamClosed<ReenterOut>> {
      self.state.touch();
      drop(output);
      Ok(())
    }

    fn settled(&mut self, _: Parent<'_, ReenterOrigin>, _: Fate) {
      self.state.touch();
    }

    fn poll_flush(&mut self, _: &mut Context<'_>) -> Poll<()> {
      self.state.touch();
      Poll::Ready(())
    }
  }

  struct ReenterWake {
    state: Weak<ReenterState>,
  }

  impl Wake for ReenterWake {
    fn wake(self: Arc<Self>) {
      self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
      if let Some(state) = self.state.upgrade() {
        state.touch();
      }
    }
  }

  impl Drop for ReenterWake {
    fn drop(&mut self) {
      if let Some(state) = self.state.upgrade() {
        state.touch();
      }
    }
  }

  let (done_tx, done_rx) = mpsc::channel();
  let handle = thread::spawn(move || {
    let state = Arc::new(ReenterState {
      shared: StdMutex::new(Weak::new()),
      reentered: AtomicUsize::new(0),
      room: AtomicUsize::new(1),
    });
    let shared = Arc::new(SharedRe::new(window(1)));
    let mut own = ReenterEdge {
      state: Arc::clone(&state),
    };
    let mut cx = Context::from_waker(Waker::noop());

    // Pass ordinal 0 on before arming re-entry, so every later re-entrant `settled(0, 0, ..)`
    // locks both the table and lane 0 without recursing into `origin.clone()`.
    let init = ReenterOrigin {
      state: Weak::new(),
      id: 0,
    };
    shared.settled(0, 0, Fate::Whole, &init);
    assert_eq!(shared.poll_flush(&mut cx, &mut own), Poll::Ready(()));

    *lock_std(&state.shared) = Arc::downgrade(&shared);

    let origin = |id| ReenterOrigin {
      state: Arc::downgrade(&state),
      id,
    };
    let out = || ReenterOut {
      state: Arc::downgrade(&state),
    };
    let waker = Waker::from(Arc::new(ReenterWake {
      state: Arc::downgrade(&state),
    }));
    let mut w_cx = Context::from_waker(&waker);

    shared.begun(0, 1, Some(M_A), &origin(1));
    assert_eq!(
      shared.gate(0, 2, false, Some(M_B), &origin(2), &mut w_cx),
      Gate::Wait
    );
    assert!(
      shared
        .send(0, 1, false, Some(M_A), out(), &origin(1))
        .is_ok()
    );
    shared.requeued(0, 1, &origin(1));
    shared.begun(0, 1, Some(M_A), &origin(1));
    shared.settled(0, 1, Fate::Whole, &origin(1));
    assert_eq!(shared.poll_flush(&mut w_cx, &mut own), Poll::Ready(()));

    // Exercise close + spent output drop with re-entry armed.
    state.room.store(0, Ordering::SeqCst);
    assert!(
      shared
        .send(0, 2, false, Some(M_B), out(), &origin(2))
        .is_ok()
    );
    shared.settled(0, 2, Fate::Whole, &origin(2));
    assert_eq!(shared.poll_flush(&mut w_cx, &mut own), Poll::Ready(()));

    drop(waker);
    drop(own);
    drop(shared);

    let count = state.reentered.load(Ordering::SeqCst);
    let _ = done_tx.send(count);
  });

  let count = done_rx
    .recv_timeout(Duration::from_secs(10))
    .expect("no caller code may run under a lock");
  handle.join().expect("re-entry test thread must not panic");
  assert!(count > 0, "re-entrant caller hooks must have executed");
}

/// Two clones that are polled with one waker are two waits: the one that finishes the lane tells
/// the other.
#[test]
fn two_flushes_with_one_waker_are_both_told() {
  // The room comes, and the lane's own waker was not called for it yet.
  let below = ScriptedBelow::new(0);
  let shared = Shared::new(window(2));
  shared.begun(0, 0, Some(M_A), &10);
  assert!(
    shared
      .send(0, 0, false, Some(M_A), TrackedOut::new(1).0, &10)
      .is_ok()
  );
  let (wakes, waker) = Counter::waker();
  let mut waits = below.edge();
  let mut finishes = below.edge();
  let other = shared.clone();
  assert_eq!(
    other.poll_flush(&mut Context::from_waker(&waker), &mut waits),
    Poll::Pending
  );
  assert_eq!(wakes.wakes(), 0);
  below.push_ready(ReadyPlan::Ok);
  assert_eq!(
    shared.poll_flush(&mut Context::from_waker(&waker), &mut finishes),
    Poll::Ready(())
  );
  assert_eq!(below.sent(), vec![(0, 0, 1)]);
  assert_eq!(wakes.wakes(), 1);
}

/// The same, where the one that waits found the inner out, inside its own `send`.
#[test]
fn a_flush_that_found_the_inner_out_is_told_by_its_like() {
  let log = Log::default();
  let below = Below::new(4, &log);
  let shared = Shared::new(window(2));
  shared.begun(0, 0, Some(M_A), &10);
  assert!(shared.send(0, 0, false, Some(M_A), 7_u64, &10).is_ok());
  let (wakes, waker) = Counter::waker();
  let other = Arc::new(shared.clone());
  {
    let other = Arc::clone(&other);
    let mut waits = below.edge();
    let waker = waker.clone();
    below.on_send(move || {
      assert_eq!(
        other.poll_flush(&mut Context::from_waker(&waker), &mut waits),
        Poll::Pending
      );
    });
  }
  let mut finishes = below.edge();
  assert_eq!(
    shared.poll_flush(&mut Context::from_waker(&waker), &mut finishes),
    Poll::Ready(())
  );
  assert_eq!(wakes.wakes(), 1);
}

/// A flush that finishes a lane nobody waits at wakes nobody, itself least of all.
#[test]
fn a_flush_that_finishes_alone_wakes_nobody() {
  let below = ScriptedBelow::new(1);
  let shared = Shared::new(window(2));
  shared.begun(0, 0, Some(M_A), &10);
  assert!(
    shared
      .send(0, 0, false, Some(M_A), TrackedOut::new(1).0, &10)
      .is_ok()
  );
  shared.settled(0, 0, Fate::Whole, &10);
  let (wakes, waker) = Counter::waker();
  let mut own = below.edge();
  assert_eq!(
    shared.poll_flush(&mut Context::from_waker(&waker), &mut own),
    Poll::Ready(())
  );
  assert_eq!(below.sent(), vec![(0, 0, 1)]);
  assert_eq!(below.marks().len(), 1);
  assert_eq!(wakes.wakes(), 0);
}

#[test]
fn second_panic_payload_drops_after_owed_window_wake() {
  struct LoggingWake {
    tag: &'static str,
    log: Arc<StdMutex<Vec<&'static str>>>,
  }

  impl Wake for LoggingWake {
    fn wake(self: Arc<Self>) {
      self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
      lock_std(&self.log).push(self.tag);
    }
  }

  let events = Arc::new(StdMutex::new(Vec::<&'static str>::new()));
  let below = ScriptedBelow::new(1);
  {
    let mut node = lock_std(&below.0);
    // Lane 0's settled mark panics first (payload 0, kept in Thrown); lane 1's poll_ready panics
    // second (payload 1, disposed by Thrown).
    node.panic_next_settled = true;
    node.ready_plan.push_back(ReadyPlan::Panic);
    node.payload_drop_log = Some(("payload_dropped", Arc::clone(&events)));
  }

  let shared = Shared::new(window(1));
  shared.set_panic_limit(limit(1));

  // Lane 0: one settled mark ready to leave.
  shared.settled(0, 0, Fate::Whole, &0);

  // Lane 1: member A buffers ordinal 0; member B waits on the window at ordinal 1.
  let (out0, _drops0) = TrackedOut::new(1);
  shared.begun(1, 0, Some(M_A), &10);
  assert!(shared.send(1, 0, false, Some(M_A), out0, &10).is_ok());
  let waiter_b = Waker::from(Arc::new(LoggingWake {
    tag: "window_woken",
    log: Arc::clone(&events),
  }));
  assert_eq!(
    shared.gate(
      1,
      1,
      false,
      Some(M_B),
      &11,
      &mut Context::from_waker(&waiter_b)
    ),
    Gate::Wait
  );

  let mut own = below.edge();
  let (_, flush_waker) = Counter::waker();
  let unwound = catch_unwind(AssertUnwindSafe(|| {
    shared.poll_flush(&mut Context::from_waker(&flush_waker), &mut own)
  }));
  assert!(
    unwound.is_err(),
    "first panic must unwind out of poll_flush"
  );
  // Drop the caught first payload after recording the flush's ordering.
  let recorded = lock_std(&events).clone();
  drop(unwound);
  assert_eq!(
    recorded,
    vec!["window_woken", "payload_dropped"],
    "owed Window wake must precede dropping the second panic payload"
  );
}

/// The lane's own waker, which the node below wakes, makes every wake that it owes before what one
/// of them panicked with goes.
#[test]
fn a_bell_lets_a_payload_go_behind_its_wakes() {
  /// A waker that panics, with a payload that notes, as it goes, how often another was woken.
  struct Throws {
    other: Arc<Counter>,
    found: Arc<StdMutex<Vec<usize>>>,
  }

  impl Wake for Throws {
    fn wake(self: Arc<Self>) {
      self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
      let (other, found) = (Arc::clone(&self.other), Arc::clone(&self.found));
      panic_any(DropsWith::new(move || {
        lock_std(&found).push(other.wakes());
      }));
    }
  }

  let below = ScriptedBelow::new(0);
  let shared = Shared::new(window(1));
  shared.begun(0, 0, Some(M_A), &10);
  let (out, _) = TrackedOut::new(1);
  assert!(shared.send(0, 0, false, Some(M_A), out, &10).is_ok());
  let (second, second_waker) = Counter::waker();
  let found = Arc::new(StdMutex::new(Vec::new()));
  let first_waker = Waker::from(Arc::new(Throws {
    other: Arc::clone(&second),
    found: Arc::clone(&found),
  }));
  let other = shared.clone();
  for (clone, waker) in [(&shared, &first_waker), (&other, &second_waker)] {
    let polled = clone.poll_flush(&mut Context::from_waker(waker), &mut below.edge());
    assert_eq!(polled, Poll::Pending);
  }
  below.widen(1);
  assert_eq!(second.wakes(), 1);
  assert_eq!(*lock_std(&found), [1]);
}
