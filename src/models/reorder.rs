//! A reorder lane's shared state, between two pollers and a node below, between two pollers with
//! one waker, between a window waiter and a settle, and between the last clone's drop and the
//! lane's own waker.

use core::{
  num::NonZeroUsize,
  task::{Context, Poll, Waker},
};
use std::{sync::Arc as StdArc, task::Wake};

use loom::{
  sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
  },
  thread,
};

use super::model;
use crate::{
  Downstream, DownstreamClosed, Fate, Generation, Member, MemberIndex, Parent,
  reorder::lane::{Gate, Shared},
};

/// One event observed by the node below, in order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Event {
  Output(u64, u64),
  Settled(u64, Fate),
}

/// The node below's state, behind loom's mutex.
struct NodeState {
  room: usize,
  line: Option<Waker>,
  log: Vec<Event>,
  live: usize,
  dropped_on: Vec<thread::ThreadId>,
}

/// Handle to the node below shared by its [`Edge`] clones and the thread that grants room.
#[derive(Clone)]
struct Node(Arc<Mutex<NodeState>>);

impl Node {
  fn new(room: usize) -> Self {
    Self(Arc::new(Mutex::new(NodeState {
      room,
      line: None,
      log: Vec::new(),
      live: 0,
      dropped_on: Vec::new(),
    })))
  }

  fn edge(&self) -> Edge {
    self.0.lock().unwrap().live += 1;
    Edge {
      node: Arc::clone(&self.0),
      held: false,
      parked: false,
    }
  }

  /// Adds one unit of room, then takes the parked waker and wakes it with no lock held.
  fn give(&self) {
    let wake = {
      let mut state = self.0.lock().unwrap();
      state.room += 1;
      state.line.take()
    };
    if let Some(waker) = wake {
      waker.wake();
    }
  }

  fn log(&self) -> Vec<Event> {
    self.0.lock().unwrap().log.clone()
  }

  fn live(&self) -> usize {
    self.0.lock().unwrap().live
  }

  fn clear_drops(&self) {
    self.0.lock().unwrap().dropped_on.clear();
  }

  fn dropped_on(&self) -> Vec<thread::ThreadId> {
    self.0.lock().unwrap().dropped_on.clone()
  }
}

/// One clone of the inner downstream in the loom models.
struct Edge {
  node: Arc<Mutex<NodeState>>,
  held: bool,
  parked: bool,
}

impl Clone for Edge {
  fn clone(&self) -> Self {
    self.node.lock().unwrap().live += 1;
    Self {
      node: Arc::clone(&self.node),
      held: false,
      parked: false,
    }
  }
}

impl Drop for Edge {
  fn drop(&mut self) {
    let (wake, discarded) = {
      let mut state = self.node.lock().unwrap();
      state.live -= 1;
      state.dropped_on.push(thread::current().id());
      if self.held {
        state.room += 1;
        (state.line.take(), None)
      } else if self.parked {
        (None, state.line.take())
      } else {
        (None, None)
      }
    };
    if let Some(waker) = wake {
      waker.wake();
    }
    drop(discarded);
  }
}

impl Downstream<u64, u64> for Edge {
  fn poll_ready(
    &mut self,
    cx: &mut Context<'_>,
    _: Parent<'_, u64>,
  ) -> Poll<Result<(), DownstreamClosed<()>>> {
    if self.held {
      return Poll::Ready(Ok(()));
    }
    let prev = {
      let mut state = self.node.lock().unwrap();
      if state.room > 0 {
        state.room -= 1;
        self.held = true;
        self.parked = false;
        return Poll::Ready(Ok(()));
      }
      self.parked = true;
      state.line.replace(cx.waker().clone())
    };
    drop(prev);
    Poll::Pending
  }

  fn send(&mut self, parent: Parent<'_, u64>, output: u64) -> Result<(), DownstreamClosed<u64>> {
    assert!(self.held, "send follows a Ready poll_ready");
    self.held = false;
    self
      .node
      .lock()
      .unwrap()
      .log
      .push(Event::Output(parent.ordinal(), output));
    Ok(())
  }

  fn settled(&mut self, parent: Parent<'_, u64>, fate: Fate) {
    self
      .node
      .lock()
      .unwrap()
      .log
      .push(Event::Settled(parent.ordinal(), fate));
  }
}

/// A waker backed by a std `Arc` around a loom `AtomicBool`.
struct Signal(AtomicBool);

impl Signal {
  fn new() -> StdArc<Self> {
    StdArc::new(Self(AtomicBool::new(false)))
  }

  fn waker(self: &StdArc<Self>) -> Waker {
    Waker::from(StdArc::clone(self))
  }

  fn clear(&self) {
    self.0.store(false, Ordering::SeqCst);
  }

  fn woken(&self) -> bool {
    self.0.load(Ordering::SeqCst)
  }
}

impl Wake for Signal {
  fn wake(self: StdArc<Self>) {
    self.wake_by_ref();
  }

  fn wake_by_ref(self: &StdArc<Self>) {
    self.0.store(true, Ordering::SeqCst);
  }
}

/// A waker that counts its calls.
struct Calls(AtomicUsize);

impl Calls {
  fn made(&self) -> usize {
    self.0.load(Ordering::SeqCst)
  }
}

impl Wake for Calls {
  fn wake(self: StdArc<Self>) {
    self.wake_by_ref();
  }

  fn wake_by_ref(self: &StdArc<Self>) {
    let _ = self.0.fetch_add(1, Ordering::SeqCst);
  }
}

/// Whether the last poll answered `Pending` and its waker was not called since that poll began.
fn asleep(answer: Poll<()>, signal: &Signal) -> bool {
  answer.is_pending() && !signal.woken()
}

#[test]
fn r21_a_pending_output_is_taken_over() {
  model(|| {
    let node = Node::new(0);
    // Each poller is a clone, and hands itself back: it goes once the race is over.
    let shared_a = Shared::<Edge, u64, u64>::new(NonZeroUsize::MIN);
    let shared_b = shared_a.clone();
    shared_a.begun(0, 0, None, &10);
    assert!(shared_a.send(0, 0, false, None, 42, &10).is_ok());

    let waker_a = Signal::new();
    let waker_b = Signal::new();

    let a = {
      let mut own = node.edge();
      let waker_a = StdArc::clone(&waker_a);
      thread::spawn(move || {
        waker_a.clear();
        let _ = shared_a.poll_flush(&mut Context::from_waker(&waker_a.waker()), &mut own);
        shared_a
      })
    };
    let b = {
      let mut own = node.edge();
      let waker_b = StdArc::clone(&waker_b);
      thread::spawn(move || {
        waker_b.clear();
        let ans = shared_b.poll_flush(&mut Context::from_waker(&waker_b.waker()), &mut own);
        (ans, own, shared_b)
      })
    };
    let c = {
      let node = node.clone();
      thread::spawn(move || node.give())
    };

    let _shared_a = a.join().unwrap();
    let (ans_b, mut own_b, shared_b) = b.join().unwrap();
    c.join().unwrap();

    if node.log().is_empty() {
      assert!(
        !asleep(ans_b, &waker_b),
        "B sleeps while the output is still buffered beside room"
      );
    }
    let _ = shared_b.poll_flush(&mut Context::from_waker(&waker_b.waker()), &mut own_b);
    assert_eq!(node.log(), vec![Event::Output(0, 42)]);
  });
}

/// Two clones are polled with one waker, as the flush behind a member's mark and the team's flusher
/// poll theirs. One of the polls takes the inner downstream and passes the output on; the other may
/// find the inner out, and is then owed a call that comes after its poll began.
#[test]
fn two_polls_with_one_waker_are_both_told() {
  model(|| {
    let node = Node::new(1);
    let shared = Shared::<Edge, u64, u64>::new(NonZeroUsize::MIN);
    shared.begun(0, 0, None, &10);
    assert!(shared.send(0, 0, false, None, 42, &10).is_ok());

    let calls = StdArc::new(Calls(AtomicUsize::new(0)));
    let waker = Waker::from(StdArc::clone(&calls));
    let clones = [shared.clone(), shared];
    let polls = clones.map(|shared| {
      let calls = StdArc::clone(&calls);
      let waker = waker.clone();
      let mut own = node.edge();
      thread::spawn(move || {
        let before = calls.made();
        let answer = shared.poll_flush(&mut Context::from_waker(&waker), &mut own);
        (answer, before, shared)
      })
    });

    let answers = polls.map(|poll| poll.join().unwrap());
    assert_eq!(node.log(), vec![Event::Output(0, 42)]);
    for (answer, before, _) in &answers {
      assert!(
        answer.is_ready() || calls.made() > *before,
        "a poll that found the inner out sleeps after it came back"
      );
    }
  });
}

#[test]
fn r4_two_marks_beside_two_polls() {
  model(|| {
    let node = Node::new(2);
    let window = NonZeroUsize::new(2).expect("two is non-zero");
    let shared_a = Shared::<Edge, u64, u64>::new(window);
    let shared_b = shared_a.clone();
    shared_a.begun(0, 0, None, &10);
    assert!(shared_a.send(0, 0, false, None, 100, &10).is_ok());
    shared_a.begun(0, 1, None, &11);
    assert!(shared_a.send(0, 1, false, None, 101, &11).is_ok());

    let waker_a = Signal::new();
    let waker_b = Signal::new();

    let a = {
      let mut own = node.edge();
      let waker_a = StdArc::clone(&waker_a);
      thread::spawn(move || {
        shared_a.settled(0, 0, Fate::Whole, &10);
        waker_a.clear();
        let ans = shared_a.poll_flush(&mut Context::from_waker(&waker_a.waker()), &mut own);
        (ans, own, shared_a)
      })
    };
    let b = {
      let mut own = node.edge();
      let waker_b = StdArc::clone(&waker_b);
      thread::spawn(move || {
        shared_b.settled(0, 1, Fate::Whole, &11);
        waker_b.clear();
        let ans = shared_b.poll_flush(&mut Context::from_waker(&waker_b.waker()), &mut own);
        (ans, own, shared_b)
      })
    };

    let (ans_a, mut own_a, shared_a) = a.join().unwrap();
    let (ans_b, mut own_b, shared_b) = b.join().unwrap();

    let want = vec![
      Event::Output(0, 100),
      Event::Settled(0, Fate::Whole),
      Event::Output(1, 101),
      Event::Settled(1, Fate::Whole),
    ];
    assert!(!asleep(ans_a, &waker_a), "A sleeps beside room");
    assert!(!asleep(ans_b, &waker_b), "B sleeps beside room");
    if ans_a.is_ready() && ans_b.is_ready() {
      assert_eq!(node.log(), want);
    } else {
      if ans_a.is_pending() {
        let _ = shared_a.poll_flush(&mut Context::from_waker(&waker_a.waker()), &mut own_a);
      }
      if ans_b.is_pending() {
        let _ = shared_b.poll_flush(&mut Context::from_waker(&waker_b.waker()), &mut own_b);
      }
      assert_eq!(node.log(), want);
    }
  });
}

#[test]
fn a_window_wait_against_a_settle() {
  model(|| {
    let shared = StdArc::new(Shared::<Edge, u64, u64>::new(NonZeroUsize::MIN));
    let member_a = Member::new(MemberIndex::new(0), Generation::new(0));
    let member_b = Member::new(MemberIndex::new(1), Generation::new(0));
    shared.begun(0, 0, Some(member_a), &10);

    let waker_b = Signal::new();

    let a = {
      let shared = StdArc::clone(&shared);
      thread::spawn(move || {
        shared.settled(0, 0, Fate::Whole, &10);
      })
    };
    let b = {
      let shared = StdArc::clone(&shared);
      let waker_b = StdArc::clone(&waker_b);
      thread::spawn(move || {
        waker_b.clear();
        shared.gate(
          0,
          1,
          false,
          Some(member_b),
          &11,
          &mut Context::from_waker(&waker_b.waker()),
        )
      })
    };

    a.join().unwrap();
    let gate_b = b.join().unwrap();
    let poll_b = match gate_b {
      Gate::Open => Poll::Ready(()),
      Gate::Wait => Poll::Pending,
      Gate::Closed => panic!("the lane was never closed"),
    };
    assert!(
      gate_b == Gate::Open || !asleep(poll_b, &waker_b),
      "B sleeps at the window after ordinal 0 settled"
    );
  });
}

#[test]
fn the_last_clone_against_the_bell() {
  model(|| {
    let node = Node::new(0);
    let shared = Shared::<Edge, u64, u64>::new(NonZeroUsize::MIN);
    shared.begun(0, 0, None, &10);
    assert!(shared.send(0, 0, false, None, 42, &10).is_ok());
    {
      let mut own = node.edge();
      let signal = Signal::new();
      let ans = shared.poll_flush(&mut Context::from_waker(&signal.waker()), &mut own);
      assert!(ans.is_pending());
    }
    node.clear_drops();
    assert_eq!(node.live(), 1);

    let a = thread::spawn(move || {
      let id = thread::current().id();
      drop(shared);
      id
    });
    let c = {
      let node = node.clone();
      thread::spawn(move || node.give())
    };

    let a_id = a.join().unwrap();
    c.join().unwrap();
    assert_eq!(node.live(), 0, "no inner downstream lives after drop");
    assert_eq!(
      node.dropped_on(),
      vec![a_id],
      "every inner downstream drops on the thread that dropped the last clone"
    );
  });
}
