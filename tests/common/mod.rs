//! Public-surface stress scenarios generic over [`agnostic_lite::RuntimeLite`].

use core::{
  future::Future,
  num::NonZeroUsize,
  task::{Context, Poll, Waker},
  time::Duration,
};
use std::{
  collections::{BTreeMap, VecDeque},
  sync::{
    Arc, Condvar, Mutex, MutexGuard, PoisonError,
    atomic::{AtomicUsize, Ordering},
    mpsc,
  },
  task::Wake,
};

use agnostic_lite::RuntimeLite;
use resident::{
  Build, Claim, Deadline, Downstream, DownstreamClosed, Event, Fate, Fault, Limit, Machine, Member,
  MemberIndex, Observer, Outcome, Parent, Parts, Priority, Shutdown, Staffed, TeamOptions, Turn,
  Unanswered, Unbuilt, Width, Work,
  fairlane::{self, LaneOptions},
  pooled,
};

/// Upper bound each stress scenario waits for completion before failing by name.
pub const LIMIT: Duration = Duration::from_secs(60);

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
  mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn nz(n: usize) -> NonZeroUsize {
  NonZeroUsize::new(n).expect("stress test count must be non-zero")
}

/// Thread-safe one-shot gate over a mutex and condition variable.
#[derive(Clone, Default)]
pub struct Gate(Arc<(Mutex<bool>, Condvar)>);

impl Gate {
  pub fn new() -> Self {
    Self::default()
  }

  pub fn wait(&self) {
    let (mutex, cv) = &*self.0;
    let mut open = lock(mutex);
    while !*open {
      open = cv.wait(open).unwrap_or_else(PoisonError::into_inner);
    }
  }

  pub fn open(&self) {
    let (mutex, cv) = &*self.0;
    *lock(mutex) = true;
    cv.notify_all();
  }
}

/// Opens a [`Gate`] on drop so a failing assertion never leaves a worker thread blocked.
pub struct OpenOnDrop(Option<Gate>);

impl OpenOnDrop {
  pub const fn new(gate: Gate) -> Self {
    Self(Some(gate))
  }

  pub fn open(&mut self) {
    if let Some(gate) = self.0.take() {
      gate.open();
    }
  }
}

impl Drop for OpenOnDrop {
  fn drop(&mut self) {
    self.open();
  }
}

/// Shared settlement record for one stress [`Ticket`].
#[derive(Default)]
pub struct Stub {
  outcomes: Mutex<Vec<Result<u64, Unanswered<&'static str>>>>,
  notify: Mutex<Option<mpsc::Sender<u64>>>,
}

impl Stub {
  pub fn outcome(&self) -> Option<Result<u64, Unanswered<&'static str>>> {
    let outcomes = lock(&self.outcomes);
    assert!(
      outcomes.len() <= 1,
      "a claim must be settled at most once: {outcomes:?}"
    );
    outcomes.first().cloned()
  }

  pub fn assert_settled_once_not_dropped(&self, id: u64) {
    let outcomes = lock(&self.outcomes);
    assert_eq!(
      outcomes.len(),
      1,
      "claim {id} must be settled exactly once, got {outcomes:?}"
    );
    assert!(
      !matches!(outcomes[0], Err(Unanswered::Dropped)),
      "claim {id} must not settle as Dropped"
    );
  }
}

/// Public-surface [`Claim`] used by stress scenarios.
pub struct Ticket {
  id: u64,
  stub: Arc<Stub>,
}

impl Ticket {
  pub fn new(id: u64, notify: Option<mpsc::Sender<u64>>) -> (Self, Arc<Stub>) {
    let stub = Arc::new(Stub {
      outcomes: Mutex::new(Vec::new()),
      notify: Mutex::new(notify),
    });
    (
      Self {
        id,
        stub: Arc::clone(&stub),
      },
      stub,
    )
  }
}

impl Claim for Ticket {
  type Answer = u64;
  type Fault = &'static str;
  type Origin = u64;

  fn origin(&self) -> u64 {
    self.id
  }

  fn is_withdrawn(&self) -> bool {
    false
  }

  fn settle(self, outcome: Outcome<u64, &'static str>) {
    let recorded = match outcome {
      Outcome::Answered(answer) => Ok(answer),
      Outcome::Unanswered(why) => Err(why),
    };
    lock(&self.stub.outcomes).push(recorded);
    if let Some(tx) = lock(&self.stub.notify).take() {
      let _ = tx.send(self.id);
    }
  }
}

struct NodeState {
  room: usize,
  next_edge: u64,
  live: usize,
  made: bool,
  line: VecDeque<(u64, Waker)>,
  permits: BTreeMap<u64, bool>,
  on_pending_ready: Option<Box<dyn FnOnce() + Send>>,
}

/// Public-surface downstream node that counts live clones and supports room backpressure.
#[derive(Clone)]
pub struct Below {
  state: Arc<Mutex<NodeState>>,
}

impl Below {
  pub fn new(room: usize) -> Self {
    Self {
      state: Arc::new(Mutex::new(NodeState {
        room,
        next_edge: 0,
        live: 0,
        made: false,
        line: VecDeque::new(),
        permits: BTreeMap::new(),
        on_pending_ready: None,
      })),
    }
  }

  pub fn edge(&self) -> Edge {
    Edge::new(&self.state)
  }

  pub fn on_pending_ready(&self, hook: impl FnOnce() + Send + 'static) {
    lock(&self.state).on_pending_ready = Some(Box::new(hook));
  }

  pub fn widen(&self, units: usize) {
    let mut wake = Vec::new();
    {
      let mut state = lock(&self.state);
      for _ in 0..units {
        if let Some((edge, waker)) = state.line.pop_front() {
          if let Some(has_unit) = state.permits.get_mut(&edge) {
            *has_unit = true;
            wake.push(waker);
          } else {
            state.room += 1;
          }
        } else {
          state.room += 1;
        }
      }
    }
    for waker in wake {
      waker.wake();
    }
  }

  pub fn clones(&self) -> usize {
    lock(&self.state).live
  }

  pub fn ended(&self) -> bool {
    let state = lock(&self.state);
    state.made && state.live == 0
  }
}

/// One producer handle into [`Below`].
pub struct Edge {
  id: u64,
  state: Arc<Mutex<NodeState>>,
}

impl Edge {
  fn new(state: &Arc<Mutex<NodeState>>) -> Self {
    let id = {
      let mut guard = lock(state);
      guard.live += 1;
      guard.made = true;
      guard.next_edge += 1;
      guard.next_edge
    };
    Self {
      id,
      state: Arc::clone(state),
    }
  }
}

impl Clone for Edge {
  fn clone(&self) -> Self {
    Self::new(&self.state)
  }
}

impl Drop for Edge {
  fn drop(&mut self) {
    let wake = {
      let mut state = lock(&self.state);
      state.live -= 1;
      state.line.retain(|&(edge, _)| edge != self.id);
      if state.permits.remove(&self.id) == Some(true) {
        if let Some((edge, waker)) = state.line.pop_front() {
          if let Some(has_unit) = state.permits.get_mut(&edge) {
            *has_unit = true;
            Some(waker)
          } else {
            state.room += 1;
            None
          }
        } else {
          state.room += 1;
          None
        }
      } else {
        None
      }
    };
    if let Some(waker) = wake {
      waker.wake();
    }
  }
}

impl Downstream<u64, u64> for Edge {
  fn poll_ready(
    &mut self,
    cx: &mut Context<'_>,
    _parent: Parent<'_, u64>,
  ) -> Poll<Result<(), fairlane::Closed>> {
    let (ready, hook) = {
      let mut state = lock(&self.state);
      if state.permits.get(&self.id) == Some(&true) {
        (Poll::Ready(Ok(())), None)
      } else if state.room > 0 && state.line.is_empty() {
        state.room -= 1;
        state.permits.insert(self.id, true);
        (Poll::Ready(Ok(())), None)
      } else {
        state.permits.entry(self.id).or_insert(false);
        state.line.retain(|&(edge, _)| edge != self.id);
        state.line.push_back((self.id, cx.waker().clone()));
        let hook = state.on_pending_ready.take();
        (Poll::Pending, hook)
      }
    };
    if let Some(hook) = hook {
      hook();
    }
    ready
  }

  fn send(&mut self, _parent: Parent<'_, u64>, _output: u64) -> Result<(), DownstreamClosed<u64>> {
    let mut state = lock(&self.state);
    assert_eq!(
      state.permits.remove(&self.id),
      Some(true),
      "send must follow a Ready poll_ready"
    );
    Ok(())
  }

  fn begun(&mut self, _parent: Parent<'_, u64>) {}
  fn requeued(&mut self, _parent: Parent<'_, u64>) {}
  fn settled(&mut self, _parent: Parent<'_, u64>, _fate: Fate) {}

  fn poll_flush(&mut self, _cx: &mut Context<'_>) -> Poll<()> {
    Poll::Ready(())
  }
}

/// Observer that forwards events to an optional channel.
#[derive(Clone, Default)]
pub struct ChannelObserver {
  tx: Arc<Mutex<Option<mpsc::Sender<Event>>>>,
}

impl ChannelObserver {
  pub fn new() -> (Self, mpsc::Receiver<Event>) {
    let (tx, rx) = mpsc::channel();
    (
      Self {
        tx: Arc::new(Mutex::new(Some(tx))),
      },
      rx,
    )
  }
}

impl Observer for ChannelObserver {
  fn observe(&self, event: &Event) {
    if let Some(tx) = lock(&self.tx).as_ref() {
      let _ = tx.send(event.clone());
    }
  }
}

/// Closure-backed [`Work`] body for stress scenarios.
struct StressWork<F>
where
  F: FnMut(&[u64], &mut Turn<'_, u64, u64>) -> Result<(), Fault<&'static str>> + Send + 'static,
{
  work: F,
}

impl<F> Work for StressWork<F>
where
  F: FnMut(&[u64], &mut Turn<'_, u64, u64>) -> Result<(), Fault<&'static str>> + Send + 'static,
{
  type Item = u64;
  type Output = u64;
  type Answer = u64;
  type Fault = &'static str;
  type Stream = ();

  fn work(
    &mut self,
    _stream: &mut (),
    items: &[u64],
    turn: &mut Turn<'_, u64, u64>,
  ) -> Result<(), Fault<&'static str>> {
    (self.work)(items, turn)
  }
}

/// Closure-backed [`Build`] factory for stress scenarios.
struct StressBuild<F, W> {
  build: F,
  _work: core::marker::PhantomData<fn() -> W>,
}

impl<F, W> StressBuild<F, W> {
  fn new(build: F) -> Self {
    Self {
      build,
      _work: core::marker::PhantomData,
    }
  }
}

impl<F, W> Build for StressBuild<F, W>
where
  F: Fn(Member) -> Result<W, Unbuilt<&'static str>> + Send + Sync + 'static,
  W: Work + Send + 'static,
{
  type State = W;
  type Error = &'static str;

  fn build(&self, member: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
    (self.build)(member)
  }
}

/// Waker that signals entry and blocks on a [`Gate`] when woken.
struct BlockingWaker {
  entered: Mutex<Option<mpsc::Sender<()>>>,
  gate: Gate,
}

impl BlockingWaker {
  fn pair(gate: Gate) -> (Waker, mpsc::Receiver<()>) {
    let (tx, rx) = mpsc::channel();
    let waker = Waker::from(Arc::new(Self {
      entered: Mutex::new(Some(tx)),
      gate,
    }));
    (waker, rx)
  }
}

impl Wake for BlockingWaker {
  fn wake(self: Arc<Self>) {
    self.wake_by_ref();
  }

  fn wake_by_ref(self: &Arc<Self>) {
    if let Some(tx) = lock(&self.entered).take() {
      let _ = tx.send(());
    }
    self.gate.wait();
  }
}

/// Runs `scenario` on a fresh multi-thread tokio runtime and waits up to [`LIMIT`] on a std
/// channel for completion, panicking by `name` if the limit expires.
pub fn run_bounded<F, Fut>(name: &'static str, scenario: F)
where
  F: FnOnce() -> Fut + Send + 'static,
  Fut: Future<Output = ()> + Send + 'static,
{
  let (done_tx, done_rx) = mpsc::channel::<Result<(), String>>();
  let handle = std::thread::Builder::new()
    .name(format!("stress-{name}"))
    .spawn(move || {
      let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
        let rt = tokio::runtime::Builder::new_multi_thread()
          .worker_threads(4)
          .enable_time()
          .build()
          .expect("build multi-thread tokio runtime");
        rt.block_on(scenario());
      }));
      let msg = result.map_err(|payload| {
        payload
          .downcast_ref::<&str>()
          .map(|s| (*s).to_owned())
          .or_else(|| payload.downcast_ref::<String>().cloned())
          .unwrap_or_else(|| "panic with non-string payload".to_owned())
      });
      let _ = done_tx.send(msg);
    })
    .expect("spawn stress driver thread");

  match done_rx.recv_timeout(LIMIT) {
    Ok(Ok(())) => handle.join().expect("stress driver thread joined cleanly"),
    Ok(Err(panic_msg)) => panic!("stress scenario `{name}` panicked: {panic_msg}"),
    Err(_) => panic!("stress scenario `{name}` exceeded {LIMIT:?} limit"),
  }
}

fn wait_until_clones_zero(below: &Below) {
  let start = std::time::Instant::now();
  while below.clones() != 0 {
    assert!(
      start.elapsed() < LIMIT,
      "node below still holds {} clone(s) after finish",
      below.clones()
    );
    std::thread::sleep(Duration::from_millis(5));
  }
}

/// Three threads; a producer's waker blocks on a gate inside one member's take: the other two
/// members serve every later item while the gate is shut.
pub async fn producers_waker_that_blocks_inside_a_take<R: RuntimeLite>(runtime: R) {
  let below = Below::new(32);
  let (observer, _events) = ChannelObserver::new();
  let setup_gate = Gate::new();
  let mut setup_guard = OpenOnDrop::new(setup_gate.clone());
  let (busy_tx, busy_rx) = mpsc::channel::<()>();

  let busy_tx = Arc::new(Mutex::new(busy_tx));
  let build = StressBuild::new(move |_| {
    let gate = setup_gate.clone();
    let busy_tx = Arc::clone(&busy_tx);
    Ok(StressWork {
      work: move |items: &[u64], turn: &mut Turn<'_, u64, u64>| {
        for (at, &id) in items.iter().enumerate() {
          if id >= 100 {
            let _ = lock(&busy_tx).send(());
            gate.wait();
          }
          let _ = turn.answer(at, id);
        }
        Ok(())
      },
    })
  });

  let team = TeamOptions::new(
    "stress-waker",
    Width::Fixed(nz(3)),
    Limit::Unlimited,
    Limit::Unlimited,
  );
  let lanes = fairlane::Options::<Priority>::from_fn(|lane| match lane {
    Priority::Interactive => LaneOptions::new(nz(16)),
    Priority::Batch => LaneOptions::new(nz(1)),
  });
  let resolved = pooled::Options::new(team, lanes)
    .resolve(&Machine::with_cores(NonZeroUsize::MIN))
    .expect("options resolve");

  let Staffed { team, producer } =
    pooled::threads(runtime, resolved, Parts::new(build, below.edge(), observer))
      .await
      .expect("launch succeeds");

  // Park all three members on setup items so we can fill `Priority::Batch` (capacity 1) and park a
  // producer reserve whose waker blocks on `waker_gate`.
  let mut all_stubs = Vec::new();
  for id in 100..103u64 {
    let (ticket, stub) = Ticket::new(id, None);
    producer
      .reserve(Priority::Interactive)
      .await
      .expect("reserve setup")
      .send(id, ticket)
      .expect("send setup");
    all_stubs.push((id, stub));
  }
  for _ in 0..3 {
    busy_rx
      .recv_timeout(LIMIT)
      .expect("all three members entered setup barrier");
  }

  let (s1_tx, s1_rx) = mpsc::channel();
  let (ticket1, stub1) = Ticket::new(1, Some(s1_tx));
  producer
    .reserve(Priority::Batch)
    .await
    .expect("reserve batch")
    .send(1, ticket1)
    .expect("send batch");
  all_stubs.push((1, stub1));

  // Park a second `Priority::Batch` reserve whose waker blocks on `waker_gate` when woken by the
  // take of item 1.
  let waker_gate = Gate::new();
  let mut waker_guard = OpenOnDrop::new(waker_gate.clone());
  let (blocking_waker, waker_entered_rx) = BlockingWaker::pair(waker_gate);
  let mut blocked_reserve = Box::pin(producer.reserve(Priority::Batch));
  {
    let mut cx = Context::from_waker(&blocking_waker);
    assert!(
      blocked_reserve.as_mut().poll(&mut cx).is_pending(),
      "batch lane of capacity 1 is full"
    );
  }

  // Release the three members: one takes item 1 and blocks inside the producer's waker.
  setup_guard.open();
  waker_entered_rx
    .recv_timeout(LIMIT)
    .expect("one member entered blocking producer waker");

  // While the waker gate is still shut, the other two members serve every later item.
  let (served_tx, served_rx) = mpsc::channel();
  for id in 10..22u64 {
    let (ticket, stub) = Ticket::new(id, Some(served_tx.clone()));
    producer
      .reserve(Priority::Interactive)
      .await
      .expect("reserve later item")
      .send(id, ticket)
      .expect("send later item");
    all_stubs.push((id, stub));
  }
  for _ in 0..12 {
    served_rx
      .recv_timeout(LIMIT)
      .expect("healthy members must serve later items while waker gate is shut");
  }

  // Open the waker gate so the blocked member finishes item 1 and exits cleanly.
  waker_guard.open();
  s1_rx
    .recv_timeout(LIMIT)
    .expect("blocked member finished item 1 after gate opened");

  drop(blocked_reserve);
  drop(producer);
  let report = team
    .shutdown(Shutdown::Graceful(Deadline::unlimited()))
    .await;
  assert_eq!(report.detached(), 0);

  for (id, stub) in all_stubs {
    stub.assert_settled_once_not_dropped(id);
    assert_eq!(stub.outcome(), Some(Ok(id)));
  }
  wait_until_clones_zero(&below);
  assert!(below.ended());
}

/// A downstream whose `poll_ready` has taken a permit and whose member then hangs in its body for
/// good: every claim is settled within the scenario's limit, and after finish the node below
/// counts no clone.
pub async fn member_frozen_in_a_door_leaves_no_clone<R: RuntimeLite>(runtime: R) {
  let below = Below::new(0);
  let (observer, _events) = ChannelObserver::new();
  let hang_gate = Gate::new();
  let mut hang_guard = OpenOnDrop::new(hang_gate.clone());
  let (pending_tx, pending_rx) = mpsc::channel::<()>();

  below.on_pending_ready(move || {
    let _ = pending_tx.send(());
  });

  let build = StressBuild::new(move |_| {
    let gate = hang_gate.clone();
    Ok(StressWork {
      work: move |items: &[u64], turn: &mut Turn<'_, u64, u64>| {
        for (at, &id) in items.iter().enumerate() {
          if id == 1 {
            let _ = turn.emit(at, id);
            gate.wait();
          } else {
            let _ = turn.answer(at, id);
          }
        }
        Ok(())
      },
    })
  });

  let team = TeamOptions::new(
    "stress-door",
    Width::Fixed(nz(2)),
    Limit::After(Duration::from_secs(2)),
    Limit::Unlimited,
  )
  .with_sample_period(Duration::from_millis(200));
  let lanes = fairlane::Options::<Priority>::from_fn(|_| LaneOptions::new(nz(8)));
  let resolved = pooled::Options::new(team, lanes)
    .resolve(&Machine::with_cores(NonZeroUsize::MIN))
    .expect("options resolve");

  let Staffed { team, producer } =
    pooled::threads(runtime, resolved, Parts::new(build, below.edge(), observer))
      .await
      .expect("launch succeeds");

  let (ticket1, stub1) = Ticket::new(1, None);
  producer
    .reserve(Priority::Batch)
    .await
    .expect("reserve item 1")
    .send(1, ticket1)
    .expect("send item 1");

  // Wait until `poll_ready` has taken a permit and returned Pending.
  pending_rx
    .recv_timeout(LIMIT)
    .expect("member entered poll_ready and parked");
  // Widen room below so `emit` finishes and the member then hangs in its body on `hang_gate`.
  below.widen(1);

  let (done2_tx, done2_rx) = mpsc::channel();
  let (ticket2, stub2) = Ticket::new(2, Some(done2_tx));
  producer
    .reserve(Priority::Batch)
    .await
    .expect("reserve item 2")
    .send(2, ticket2)
    .expect("send item 2");
  done2_rx
    .recv_timeout(LIMIT)
    .expect("second member answered item 2");

  drop(producer);
  let _report = team
    .shutdown(Shutdown::Graceful(Deadline::unlimited()))
    .await;

  stub1.assert_settled_once_not_dropped(1);
  stub2.assert_settled_once_not_dropped(2);
  assert_eq!(stub2.outcome(), Some(Ok(2)));

  // While the hung thread is still blocked on `hang_gate`, no clone may remain live.
  wait_until_clones_zero(&below);
  assert!(below.ended());

  hang_guard.open();
}

/// Two threads over a downstream that counts its clones; member 1 hangs in a call for good and
/// goes out of service; the input ends: the team stops gracefully, no clone is left, and the node
/// below sees its producer end.
pub async fn hung_threads_way_to_the_node_below<R: RuntimeLite>(runtime: R) {
  let below = Below::new(8);
  let (observer, events_rx) = ChannelObserver::new();
  let m0_pause = Gate::new();
  let mut m0_guard = OpenOnDrop::new(m0_pause.clone());
  let hang_gate = Gate::new();
  let mut hang_guard = OpenOnDrop::new(hang_gate.clone());
  let m0_held_once = Arc::new(AtomicUsize::new(0));
  let (hung_tx, hung_rx) = mpsc::channel::<()>();

  let hung_tx = Arc::new(Mutex::new(Some(hung_tx)));
  let build = StressBuild::new(move |who: Member| {
    let m0_pause = m0_pause.clone();
    let m0_held_once = Arc::clone(&m0_held_once);
    let hang_gate = hang_gate.clone();
    let hung_tx = Arc::clone(&hung_tx);
    Ok(StressWork {
      work: move |items: &[u64], turn: &mut Turn<'_, u64, u64>| {
        if who.index() == MemberIndex::new(1) {
          if let Some(tx) = lock(&hung_tx).take() {
            let _ = tx.send(());
          }
          hang_gate.wait();
          return Ok(());
        }
        if m0_held_once.fetch_add(1, Ordering::SeqCst) == 0 {
          m0_pause.wait();
        }
        for (at, &id) in items.iter().enumerate() {
          let _ = turn.answer(at, id);
        }
        Ok(())
      },
    })
  });

  let team = TeamOptions::new(
    "stress-hung",
    Width::Fixed(nz(2)),
    Limit::After(Duration::from_secs(2)),
    Limit::Unlimited,
  )
  .with_sample_period(Duration::from_millis(200));
  let lanes = fairlane::Options::<Priority>::from_fn(|_| LaneOptions::new(nz(8)));
  let resolved = pooled::Options::new(team, lanes)
    .resolve(&Machine::with_cores(NonZeroUsize::MIN))
    .expect("options resolve");

  let Staffed { team, producer } =
    pooled::threads(runtime, resolved, Parts::new(build, below.edge(), observer))
      .await
      .expect("launch succeeds");

  // Send two items so one occupies member 0 briefly and the other is guaranteed to reach member 1.
  let (ticket1, stub1) = Ticket::new(1, None);
  producer
    .reserve(Priority::Batch)
    .await
    .expect("reserve 1")
    .send(1, ticket1)
    .expect("send 1");
  let (ticket2, stub2) = Ticket::new(2, None);
  producer
    .reserve(Priority::Batch)
    .await
    .expect("reserve 2")
    .send(2, ticket2)
    .expect("send 2");

  hung_rx
    .recv_timeout(LIMIT)
    .expect("member 1 entered hang gate");
  m0_guard.open();

  // Wait for member 1 to go OutOfService before ending input.
  let deadline = std::time::Instant::now() + LIMIT;
  loop {
    let remaining = deadline
      .checked_duration_since(std::time::Instant::now())
      .expect("member 1 did not go OutOfService within limit");
    let event = events_rx
      .recv_timeout(remaining)
      .expect("observer closed before OutOfService");
    if matches!(event, Event::OutOfService(stall) if stall.member().index() == MemberIndex::new(1))
    {
      break;
    }
  }

  // End input: team stops gracefully, no clone remains, and the node below sees its producer end.
  drop(producer);
  let _report = team
    .shutdown(Shutdown::Graceful(Deadline::unlimited()))
    .await;

  stub1.assert_settled_once_not_dropped(1);
  stub2.assert_settled_once_not_dropped(2);

  // Check while member 1 is still hung on `hang_gate`.
  wait_until_clones_zero(&below);
  assert!(below.ended());

  hang_guard.open();
}
