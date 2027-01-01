//! Public-surface stress scenarios generic over [`agnostic_lite::RuntimeLite`].

use core::{
  convert::Infallible,
  future::{Future, poll_fn},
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
  Activity, AsyncBuild, AsyncTurn, AsyncWork, Build, Calls, Claim, Deadline, Downstream,
  DownstreamClosed, Event, Fate, Fault, Grace, Limit, LossKind, Machine, Member, Observer, Outcome,
  Parent, Parts, Phase, Priority, Reply, Requests, Service, Shutdown, TeamOptions, Turn,
  Unanswered, Unbuilt, Width, Work,
  fairlane::{self, LaneOptions, PerLane},
  keyed::{self, Address, Movable, Partitioner, Pull},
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
      other => panic!("unexpected outcome: {other:?}"),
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
      })),
    }
  }

  pub fn edge(&self) -> Edge {
    Edge::new(&self.state)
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
  ) -> Poll<Result<(), DownstreamClosed<()>>> {
    let mut state = lock(&self.state);
    if state.permits.get(&self.id) == Some(&true) {
      Poll::Ready(Ok(()))
    } else if state.room > 0 && state.line.is_empty() {
      state.room -= 1;
      state.permits.insert(self.id, true);
      Poll::Ready(Ok(()))
    } else {
      state.permits.entry(self.id).or_insert(false);
      state.line.retain(|&(edge, _)| edge != self.id);
      state.line.push_back((self.id, cx.waker().clone()));
      Poll::Pending
    }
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

type StressWorkFn =
  Box<dyn FnMut(&mut Turn<'_, StressWork>) -> Result<(), Fault<&'static str>> + Send>;

/// Closure-backed [`Work`] body for stress scenarios.
struct StressWork {
  work: StressWorkFn,
}

impl StressWork {
  fn new(
    work: impl FnMut(&mut Turn<'_, Self>) -> Result<(), Fault<&'static str>> + Send + 'static,
  ) -> Self {
    Self {
      work: Box::new(work),
    }
  }
}

impl Work for StressWork {
  type Item = u64;
  type Output = u64;
  type Answer = u64;
  type Fault = &'static str;
  type Stream = ();

  fn work(
    &mut self,
    _stream: &mut (),
    turn: &mut Turn<'_, Self>,
  ) -> Result<(), Fault<&'static str>> {
    (self.work)(turn)
  }
}

/// Closure-backed [`Build`] factory for stress scenarios.
struct StressBuild<F> {
  build: F,
}

impl<F> StressBuild<F>
where
  F: Fn(Member) -> Result<StressWork, Unbuilt<&'static str>> + Send + Sync + 'static,
{
  fn new(build: F) -> Self {
    Self { build }
  }
}

impl<F> Build for StressBuild<F>
where
  F: Fn(Member) -> Result<StressWork, Unbuilt<&'static str>> + Send + Sync + 'static,
{
  type State = StressWork;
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

/// Runs `scenario` on a fresh multi-thread tokio runtime with `workers` threads and waits up to
/// [`LIMIT`] on a std channel for completion, panicking by `name` if the limit expires.
#[allow(
  dead_code,
  reason = "used by the stress lane; strict wraps its own bounded runtime"
)]
pub fn run_bounded_workers<F, Fut>(name: &'static str, workers: usize, scenario: F)
where
  F: FnOnce() -> Fut + Send + 'static,
  Fut: Future<Output = ()>,
{
  let (done_tx, done_rx) = mpsc::channel::<Result<(), String>>();
  let handle = std::thread::Builder::new()
    .name(format!("stress-{name}"))
    .spawn(move || {
      let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
        let rt = tokio::runtime::Builder::new_multi_thread()
          .worker_threads(workers)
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

/// Runs `scenario` on a fresh 4-worker multi-thread tokio runtime with [`LIMIT`].
#[allow(
  dead_code,
  reason = "used by the stress lane; strict wraps its own bounded runtime"
)]
pub fn run_bounded<F, Fut>(name: &'static str, scenario: F)
where
  F: FnOnce() -> Fut + Send + 'static,
  Fut: Future<Output = ()>,
{
  run_bounded_workers(name, 4, scenario);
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
    Ok(StressWork::new(move |turn| {
      for (at, &id) in turn.items().iter().enumerate() {
        if id >= 100 {
          let _ = lock(&busy_tx).send(());
          gate.wait();
        }
        let _ = turn.answer(at, id);
      }
      Ok(())
    }))
  });

  let team = TeamOptions::new(
    "stress-waker",
    Width::Fixed(nz(3)),
    Limit::Unlimited,
    Limit::Unlimited,
  );
  let lanes = fairlane::Options::<Priority>::from_fn(|lane| match lane {
    Priority::Interactive => LaneOptions::new(nz(16)),
    _ => LaneOptions::new(nz(1)),
  });
  let resolved = pooled::Options::new(team, lanes)
    .resolve(&Machine::with_cores(NonZeroUsize::MIN))
    .expect("options resolve");

  let (team, producer) =
    pooled::threads(runtime, resolved, Parts::new(build, below.edge(), observer))
      .await
      .expect("launch succeeds")
      .into_parts();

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

/// A member frozen while its `emit` door is pending on its stack: its downstream clone must rest
/// in the cell so another member receives the freed room, every claim settles within the limit,
/// and after finish the node below counts no clone even while the frozen member remains blocked.
pub async fn member_frozen_in_a_door_leaves_no_clone<R: RuntimeLite>(runtime: R) {
  struct FreezeDoorWork {
    hang_gate: Gate,
    pending_tx: Arc<Mutex<Option<mpsc::Sender<()>>>>,
  }

  impl AsyncWork for FreezeDoorWork {
    type Item = u64;
    type Output = u64;
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    async fn work(
      &mut self,
      _stream: &mut (),
      turn: &mut AsyncTurn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      for at in 0..turn.items().len() {
        let id = turn.items()[at];
        if id == 1 {
          let mut door = Box::pin(turn.emit(at, id));
          let gate = self.hang_gate.clone();
          let pending_tx = Arc::clone(&self.pending_tx);
          let mut polled = false;
          poll_fn(|cx| {
            if !polled {
              polled = true;
              assert!(
                door.as_mut().poll(cx).is_pending(),
                "emit door must return Pending when room is zero"
              );
              if let Some(tx) = lock(&pending_tx).take() {
                let _ = tx.send(());
              }
              // Freeze this member while `door` stays pending on its stack.
              gate.wait();
            }
            Poll::Ready(())
          })
          .await;
          drop(door);
        } else {
          let _ = turn.emit(at, id).await;
          let _ = turn.answer(at, id);
        }
      }
      Ok(())
    }
  }

  struct FreezeDoorBuild {
    hang_gate: Gate,
    pending_tx: Arc<Mutex<Option<mpsc::Sender<()>>>>,
  }

  impl AsyncBuild for FreezeDoorBuild {
    type State = FreezeDoorWork;
    type Error = &'static str;

    async fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(FreezeDoorWork {
        hang_gate: self.hang_gate.clone(),
        pending_tx: Arc::clone(&self.pending_tx),
      })
    }
  }

  let below = Below::new(0);
  let (observer, _events) = ChannelObserver::new();
  let hang_gate = Gate::new();
  let mut hang_guard = OpenOnDrop::new(hang_gate.clone());
  let (pending_tx, pending_rx) = mpsc::channel::<()>();

  let build = FreezeDoorBuild {
    hang_gate,
    pending_tx: Arc::new(Mutex::new(Some(pending_tx))),
  };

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

  let (team, producer) =
    pooled::tasks(runtime, resolved, Parts::new(build, below.edge(), observer))
      .await
      .expect("launch succeeds")
      .into_parts();

  let (ticket1, stub1) = Ticket::new(1, None);
  producer
    .reserve(Priority::Batch)
    .await
    .expect("reserve item 1")
    .send(1, ticket1)
    .expect("send item 1");

  // Wait until member 0 polled `emit` to `Pending` and is now frozen on `hang_gate` with the door
  // still pending on its stack.
  pending_rx
    .recv_timeout(LIMIT)
    .expect("member entered poll_ready and froze while door is pending");

  // Grant one unit below: it goes to the frozen member's parked clone, so member 1 can emit item 2
  // only once the supervisor vacates or closes the frozen member's rested clone.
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
    .expect("second member emitted and answered item 2");

  drop(producer);
  let _report = team
    .shutdown(Shutdown::Graceful(Deadline::unlimited()))
    .await;

  stub1.assert_settled_once_not_dropped(1);
  stub2.assert_settled_once_not_dropped(2);
  assert_eq!(stub2.outcome(), Some(Ok(2)));

  // While the frozen member is still blocked on `hang_gate` holding the pending `door`, no clone
  // may remain live.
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
    Ok(StressWork::new(move |turn| {
      if who.index().to_string() == "1" {
        if let Some(tx) = lock(&hung_tx).take() {
          let _ = tx.send(());
        }
        hang_gate.wait();
        return Ok(());
      }
      if m0_held_once.fetch_add(1, Ordering::SeqCst) == 0 {
        m0_pause.wait();
      }
      for (at, &id) in turn.items().iter().enumerate() {
        let _ = turn.answer(at, id);
      }
      Ok(())
    }))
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

  let (team, producer) =
    pooled::threads(runtime, resolved, Parts::new(build, below.edge(), observer))
      .await
      .expect("launch succeeds")
      .into_parts();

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
    if matches!(event, Event::OutOfService(stall) if stall.member().index().to_string() == "1") {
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

/// Async one-shot gate over a mutex and waker list, requiring no extra runtime features.
#[derive(Clone, Default)]
struct AsyncGate(Arc<Mutex<(bool, Vec<Waker>)>>);

impl AsyncGate {
  fn new() -> Self {
    Self::default()
  }

  fn open(&self) {
    let wakers = {
      let mut guard = lock(&self.0);
      guard.0 = true;
      core::mem::take(&mut guard.1)
    };
    for waker in wakers {
      waker.wake();
    }
  }

  fn wait(&self) -> impl Future<Output = ()> + Send + use<> {
    let inner = Arc::clone(&self.0);
    poll_fn(move |cx| {
      let mut guard = lock(&inner);
      if guard.0 {
        Poll::Ready(())
      } else {
        guard.1.push(cx.waker().clone());
        Poll::Pending
      }
    })
  }
}

/// Three tasks on two tokio workers: a spawned sender wakes one idle member into its worker's
/// unstealable LIFO slot and blocks that worker; another member takes and answers the item via
/// `PassOn` while the stall timeout is unlimited, then enabling a stall timeout fences the starved
/// member as `Starved` with nobody blamed.
pub async fn woken_task_that_is_not_run_is_passed_over<R: RuntimeLite>(runtime: R) {
  struct PassWork {
    setup_gate: AsyncGate,
    busy_tx: Arc<Mutex<mpsc::Sender<()>>>,
  }

  impl AsyncWork for PassWork {
    type Item = u64;
    type Output = u64;
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    fn work(
      &mut self,
      _stream: &mut (),
      turn: &mut AsyncTurn<'_, Self>,
    ) -> impl Future<Output = Result<(), Fault<&'static str>>> + Send {
      let setup_gate = self.setup_gate.clone();
      let busy_tx = Arc::clone(&self.busy_tx);
      async move {
        let is_setup = turn.items().iter().any(|&id| id >= 100);
        if is_setup {
          let _ = lock(&busy_tx).send(());
          setup_gate.wait().await;
        }
        for (at, &id) in turn.items().iter().enumerate() {
          let _ = turn.answer(at, id);
        }
        Ok(())
      }
    }
  }

  struct PassBuild {
    setup_gate: AsyncGate,
    busy_tx: Arc<Mutex<mpsc::Sender<()>>>,
  }

  impl AsyncBuild for PassBuild {
    type State = PassWork;
    type Error = &'static str;

    fn build(
      &self,
      _member: Member,
    ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
      let setup_gate = self.setup_gate.clone();
      let busy_tx = Arc::clone(&self.busy_tx);
      async move {
        Ok(PassWork {
          setup_gate,
          busy_tx,
        })
      }
    }
  }

  let below = Below::new(16);
  let (observer, events_rx) = ChannelObserver::new();
  let setup_gate = AsyncGate::new();
  let (busy_tx, busy_rx) = mpsc::channel();
  let build = PassBuild {
    setup_gate: setup_gate.clone(),
    busy_tx: Arc::new(Mutex::new(busy_tx)),
  };

  let team = TeamOptions::new(
    "stress-task-pass",
    Width::Fixed(nz(3)),
    Limit::Unlimited,
    Limit::Unlimited,
  )
  .with_sample_period(Duration::from_millis(200));
  let lanes = fairlane::Options::<Priority>::from_fn(|_| LaneOptions::new(nz(16)));
  let resolved = pooled::Options::new(team, lanes)
    .with_batch(Priority::Batch, nz(1))
    .resolve(&Machine::with_cores(NonZeroUsize::MIN))
    .expect("options resolve");

  let (team, producer) =
    pooled::tasks(runtime, resolved, Parts::new(build, below.edge(), observer))
      .await
      .expect("launch succeeds")
      .into_parts();

  // Run one setup item on each of the 3 members so all 3 are enlisted and then park idle in the
  // receive line.
  let (setup_done_tx, setup_done_rx) = mpsc::channel();
  for id in 100..103u64 {
    let (ticket, _stub) = Ticket::new(id, Some(setup_done_tx.clone()));
    producer
      .reserve(Priority::Batch)
      .await
      .expect("reserve setup")
      .send(id, ticket)
      .expect("send setup");
  }
  for _ in 0..3 {
    busy_rx
      .recv_timeout(LIMIT)
      .expect("all three task members entered setup");
  }
  setup_gate.open();
  for _ in 0..3 {
    setup_done_rx
      .recv_timeout(LIMIT)
      .expect("setup items answered");
  }

  let start = std::time::Instant::now();
  loop {
    let snap = team.snapshot();
    if snap
      .members()
      .iter()
      .all(|m| m.turns() >= 1 && m.activity() == Activity::Idle)
    {
      break;
    }
    assert!(
      start.elapsed() < LIMIT,
      "timed out waiting for all 3 task members to park idle"
    );
    tokio::time::sleep(Duration::from_millis(20)).await;
  }
  tokio::time::sleep(Duration::from_millis(50)).await;

  // Send item 1 from a spawned task on one tokio worker and immediately block that worker so the
  // woken head waiter stays trapped in that worker's unstealable LIFO slot.
  let (s1_tx, s1_rx) = mpsc::channel();
  let (ticket1, stub1) = Ticket::new(1, Some(s1_tx));
  let permit = producer
    .reserve_owned(Priority::Batch)
    .await
    .expect("reserve item 1");
  let blocker_gate = Gate::new();
  let mut blocker_guard = OpenOnDrop::new(blocker_gate.clone());
  let blocker = tokio::spawn(async move {
    permit.send(1, ticket1).expect("send item 1");
    blocker_gate.wait();
  });

  // With `stall_timeout == Unlimited`, ONLY `PassOn` can deliver item 1 to another member while
  // the blocker gate stays shut.
  let passed_over = s1_rx.recv_timeout(Duration::from_secs(5)).is_ok();
  if !passed_over {
    blocker_guard.open();
    let _ = blocker.await;
    panic!("woken task trapped in LIFO slot was not passed over within 5s");
  }
  assert_eq!(stub1.outcome(), Some(Ok(1)));

  // Arm a stall timeout while the blocker gate stays shut: the starved waiter must be fenced with
  // `LossKind::Starved` and nobody blamed.
  team
    .live()
    .set_stall_timeout(Limit::After(Duration::from_secs(2)));
  let deadline = std::time::Instant::now() + Duration::from_secs(12);
  let mut saw_starved = false;
  while std::time::Instant::now() < deadline {
    let remaining = deadline
      .checked_duration_since(std::time::Instant::now())
      .unwrap_or(Duration::ZERO);
    match events_rx.recv_timeout(remaining) {
      Ok(Event::Lost(report)) if report.loss().kind() == LossKind::Starved => {
        saw_starved = true;
        break;
      }
      Ok(_) => {}
      Err(_) => break,
    }
  }

  blocker_guard.open();
  blocker.await.expect("blocker task joined");
  assert!(
    saw_starved,
    "woken task that never ran must be fenced with LossKind::Starved"
  );

  drop(producer);
  let report = team
    .shutdown(Shutdown::Graceful(Deadline::unlimited()))
    .await;
  assert_eq!(report.detached(), 0);
  stub1.assert_settled_once_not_dropped(1);
  assert_eq!(stub1.outcome(), Some(Ok(1)));
  wait_until_clones_zero(&below);
  assert!(below.ended());
}

/// On two tokio workers: gen 0 fails so gen 1 emits `Fact::Recovered` right before taking item 3
/// and blocking its worker synchronously. Because the task yields after `Recovered`, the
/// supervisor escapes that worker's LIFO slot, fences gen 1, and names it `OutOfService` one
/// stall timeout later.
pub async fn task_that_holds_the_supervisors_wake<R: RuntimeLite>(runtime: R) {
  struct TrafficGuard {
    state: Arc<(Mutex<(bool, bool)>, Condvar)>,
    join: Option<std::thread::JoinHandle<()>>,
  }

  impl Drop for TrafficGuard {
    fn drop(&mut self) {
      let (lock_state, cvar) = &*self.state;
      {
        let mut s = lock(lock_state);
        s.1 = true;
        cvar.notify_all();
      }
      if let Some(join) = self.join.take() {
        let _ = join.join();
      }
    }
  }

  struct HoldWakeWork {
    generation: u64,
    in_item2_tx: Arc<Mutex<Option<mpsc::Sender<()>>>>,
    item2_gate: AsyncGate,
    hang_gate: Gate,
    traffic: Arc<(Mutex<(bool, bool)>, Condvar)>,
  }

  impl AsyncWork for HoldWakeWork {
    type Item = u64;
    type Output = Infallible;
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    fn work(
      &mut self,
      _stream: &mut (),
      turn: &mut AsyncTurn<'_, Self>,
    ) -> impl Future<Output = Result<(), Fault<&'static str>>> + Send {
      let generation = self.generation;
      let in_item2_tx = Arc::clone(&self.in_item2_tx);
      let item2_gate = self.item2_gate.clone();
      let hang_gate = self.hang_gate.clone();
      let traffic = Arc::clone(&self.traffic);
      async move {
        let id = turn.items()[0];
        if generation == 0 {
          let _ = turn.answer(0, id);
          return Err(Fault::Fatal("trigger rebuild to gen 1"));
        }
        if id == 2 {
          if let Some(tx) = lock(&in_item2_tx).take() {
            let _ = tx.send(());
          }
          item2_gate.wait().await;
          let _ = turn.answer(0, id);
          return Ok(());
        }
        assert_eq!(id, 3, "unexpected item {id} on gen {generation}");
        // Item 3 runs right after `Recovered` on gen 1 and blocks the worker synchronously.
        {
          let (lock_state, cvar) = &*traffic;
          lock(lock_state).0 = true;
          cvar.notify_all();
        }
        hang_gate.wait();
        let _ = turn.answer(0, id);
        Ok(())
      }
    }
  }

  struct HoldWakeBuild {
    in_item2_tx: Arc<Mutex<Option<mpsc::Sender<()>>>>,
    item2_gate: AsyncGate,
    hang_gate: Gate,
    traffic: Arc<(Mutex<(bool, bool)>, Condvar)>,
  }

  impl AsyncBuild for HoldWakeBuild {
    type State = HoldWakeWork;
    type Error = &'static str;

    fn build(
      &self,
      member: Member,
    ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
      let generation = member.generation().get();
      let in_item2_tx = Arc::clone(&self.in_item2_tx);
      let item2_gate = self.item2_gate.clone();
      let hang_gate = self.hang_gate.clone();
      let traffic = Arc::clone(&self.traffic);
      async move {
        Ok(HoldWakeWork {
          generation,
          in_item2_tx,
          item2_gate,
          hang_gate,
          traffic,
        })
      }
    }
  }

  // On Tokio's multi-thread runtime, if the worker that blocks on item 3 last held the shared
  // time driver and the other worker parked without it, no timer fires until something wakes the
  // runtime. From item 3 on, this plain thread spawns an empty task every 100 ms, as a service
  // with other traffic does, so the second worker wakes to poll the supervisor's sample timer.
  // If the yield after `Fact::Recovered` is absent, the supervisor remains stuck in the blocked
  // worker's unstealable LIFO slot and this thread cannot rescue it.
  let traffic = Arc::new((Mutex::new((false, false)), Condvar::new()));
  let traffic_handle = tokio::runtime::Handle::current();
  let traffic_state = Arc::clone(&traffic);
  let _traffic_guard = TrafficGuard {
    state: Arc::clone(&traffic),
    join: Some(
      std::thread::Builder::new()
        .name("stress-wake-traffic".to_owned())
        .spawn(move || {
          let (lock_state, cvar) = &*traffic_state;
          let mut s = lock(lock_state);
          while !s.0 && !s.1 {
            s = cvar.wait(s).unwrap_or_else(PoisonError::into_inner);
          }
          while !s.1 {
            let (guard, _) = cvar
              .wait_timeout(s, Duration::from_millis(100))
              .unwrap_or_else(PoisonError::into_inner);
            s = guard;
            if s.1 {
              break;
            }
            drop(s);
            drop(traffic_handle.spawn(async {}));
            s = lock(lock_state);
          }
        })
        .expect("spawn stress-wake traffic thread"),
    ),
  };

  let (observer, events_rx) = ChannelObserver::new();
  let (in_item2_tx, in_item2_rx) = mpsc::channel();
  let item2_gate = AsyncGate::new();
  let hang_gate = Gate::new();
  let mut hang_guard = OpenOnDrop::new(hang_gate.clone());

  let build = HoldWakeBuild {
    in_item2_tx: Arc::new(Mutex::new(Some(in_item2_tx))),
    item2_gate: item2_gate.clone(),
    hang_gate,
    traffic: Arc::clone(&traffic),
  };

  let team = TeamOptions::new(
    "stress-hold-wake",
    Width::Fixed(nz(1)),
    Limit::After(Duration::from_secs(2)),
    Limit::Unlimited,
  )
  .with_sample_period(Duration::from_millis(500))
  .with_backoff(Duration::ZERO)
  .with_restart_limit(5);
  let lanes = fairlane::Options::<Priority>::from_fn(|_| LaneOptions::new(nz(8)));
  let resolved = pooled::Options::new(team, lanes)
    .with_batch(Priority::Batch, nz(1))
    .resolve(&Machine::with_cores(NonZeroUsize::MIN))
    .expect("options resolve");

  let (team, producer) = pooled::tasks(runtime, resolved, Parts::new(build, (), observer))
    .await
    .expect("launch succeeds")
    .into_parts();

  // Trigger fatal loss on gen 0 so gen 1 builds and will send `Fact::Recovered` after item 2.
  let (ticket1, _stub1) = Ticket::new(1, None);
  producer
    .reserve(Priority::Batch)
    .await
    .expect("reserve 1")
    .send(1, ticket1)
    .expect("send 1");

  let deadline = std::time::Instant::now() + Duration::from_secs(10);
  loop {
    let remaining = deadline
      .checked_duration_since(std::time::Instant::now())
      .expect("gen 1 did not build in time");
    if let Ok(Event::Built(built)) = events_rx.recv_timeout(remaining)
      && built.member().generation().get() == 1
    {
      break;
    }
  }

  // Send item 2 and wait until gen 1 is inside `work` on item 2, then queue item 3 behind it.
  let (ticket2, stub2) = Ticket::new(2, None);
  producer
    .reserve(Priority::Batch)
    .await
    .expect("reserve 2")
    .send(2, ticket2)
    .expect("send 2");
  in_item2_rx
    .recv_timeout(Duration::from_secs(10))
    .expect("gen 1 entered item 2");

  let (ticket3, stub3) = Ticket::new(3, None);
  producer
    .reserve(Priority::Batch)
    .await
    .expect("reserve 3")
    .send(3, ticket3)
    .expect("send 3");

  // Wait for one sample tick while gen 1 holds item 2 so the supervisor is parked in `race`.
  let wait_sample = std::time::Instant::now();
  while team.snapshot().members()[0].activity() != Activity::Working {
    assert!(
      wait_sample.elapsed() < Duration::from_secs(5),
      "supervisor did not sample gen 1 working on item 2"
    );
    tokio::time::sleep(Duration::from_millis(20)).await;
  }

  // Release item 2: gen 1 sends `Fact::Recovered`, yields (escaping the supervisor from its LIFO
  // slot), then takes item 3 and blocks its worker synchronously.
  item2_gate.open();

  let deadline = std::time::Instant::now() + Duration::from_secs(15);
  let mut saw_oos = false;
  while std::time::Instant::now() < deadline {
    let remaining = deadline
      .checked_duration_since(std::time::Instant::now())
      .unwrap_or(Duration::ZERO);
    match events_rx.recv_timeout(remaining) {
      Ok(Event::OutOfService(stall)) if stall.member().generation().get() == 1 => {
        saw_oos = true;
        break;
      }
      Ok(_) => {}
      Err(_) => break,
    }
  }

  hang_guard.open();
  assert!(
    saw_oos,
    "task that never yields after Recovered must be fenced and named OutOfService"
  );
  assert_eq!(stub2.outcome(), Some(Ok(2)));

  drop(producer);
  let _report = team
    .shutdown(Shutdown::Abort(Grace::after(Duration::ZERO)))
    .await;
  stub3.assert_settled_once_not_dropped(3);
}

/// On two tokio workers: a caller task raises a stop via `Team::shutdown` and immediately blocks
/// its worker thread synchronously; because stopping sets a flag without waking the supervisor
/// directly, the supervisor still wakes on the other worker at its sample tick and stops the team.
pub async fn stop_from_a_caller_that_then_hangs<R: RuntimeLite>(runtime: R) {
  struct IdleWork;

  impl AsyncWork for IdleWork {
    type Item = u64;
    type Output = Infallible;
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    fn work(
      &mut self,
      _stream: &mut (),
      turn: &mut AsyncTurn<'_, Self>,
    ) -> impl Future<Output = Result<(), Fault<&'static str>>> + Send {
      for (at, &id) in turn.items().iter().enumerate() {
        let _ = turn.answer(at, id);
      }
      core::future::ready(Ok(()))
    }
  }

  struct IdleBuild;

  impl AsyncBuild for IdleBuild {
    type State = IdleWork;
    type Error = &'static str;

    fn build(
      &self,
      _member: Member,
    ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
      core::future::ready(Ok(IdleWork))
    }
  }

  let (observer, events_rx) = ChannelObserver::new();
  let team = TeamOptions::new(
    "stress-stop-hang",
    Width::Fixed(nz(1)),
    Limit::Unlimited,
    Limit::Unlimited,
  )
  .with_sample_period(Duration::from_millis(200));
  let lanes = fairlane::Options::<Priority>::from_fn(|_| LaneOptions::new(nz(8)));
  let resolved = pooled::Options::new(team, lanes)
    .resolve(&Machine::with_cores(NonZeroUsize::MIN))
    .expect("options resolve");

  let (team, producer) =
    pooled::tasks::<_, _, Ticket, _, _, _>(runtime, resolved, Parts::new(IdleBuild, (), observer))
      .await
      .expect("launch succeeds")
      .into_parts();

  // Ensure the supervisor is parked in `race(facts_rx.recv(), sleep(200ms))`.
  assert_eq!(team.snapshot().phase(), Phase::Running);
  tokio::time::sleep(Duration::from_millis(50)).await;

  let caller_gate = Gate::new();
  let mut caller_guard = OpenOnDrop::new(caller_gate.clone());
  let caller = tokio::spawn(async move {
    let mut stop = Box::pin(team.shutdown(Shutdown::Abort(Grace::after(Duration::ZERO))));
    {
      let mut cx = Context::from_waker(Waker::noop());
      let _ = stop.as_mut().poll(&mut cx);
    }
    caller_gate.wait();
    stop.await
  });

  // The team must stop and report `Event::Stopped` while the caller worker stays blocked.
  let deadline = std::time::Instant::now() + Duration::from_secs(5);
  let mut saw_stopped = false;
  while std::time::Instant::now() < deadline {
    let remaining = deadline
      .checked_duration_since(std::time::Instant::now())
      .unwrap_or(Duration::ZERO);
    match events_rx.recv_timeout(remaining) {
      Ok(Event::Stopped(_)) => {
        saw_stopped = true;
        break;
      }
      Ok(_) => {}
      Err(_) => break,
    }
  }

  caller_guard.open();
  let report = caller.await.expect("caller task joined");
  drop(producer);
  assert!(
    saw_stopped,
    "team must stop even while the caller that raised the stop hangs"
  );
  assert_eq!(report.detached(), 0);
}

/// Real-thread stress scenario: a caller team holds a service team's [`Requests`] handle; one
/// caller member calls the service and then hangs on a gate while another member keeps serving;
/// the caller stops gracefully (fencing and detaching the hung member). Even while that hung
/// caller thread stays blocked, the caller's finish closes its service cell so the service team
/// sees end of input and reaches [`Phase::Stopped`] on its own.
pub async fn services_end_of_input<R: RuntimeLite + Clone>(runtime: R) {
  #[derive(Clone, Copy)]
  struct EchoSvc;

  impl Service for EchoSvc {
    type Request = u64;
    type Response = u64;
    type Error = &'static str;
    type Fault = &'static str;
    type Lane = Priority;
  }

  struct SvcBuild;
  struct SvcWork;

  impl Build for SvcBuild {
    type State = SvcWork;
    type Error = &'static str;

    fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(SvcWork)
    }
  }

  impl Work for SvcWork {
    type Item = u64;
    type Output = Infallible;
    type Answer = Result<u64, &'static str>;
    type Fault = &'static str;
    type Stream = ();

    fn work(&mut self, _: &mut (), turn: &mut Turn<'_, Self>) -> Result<(), Fault<&'static str>> {
      for (at, &req) in turn.items().iter().enumerate() {
        let _ = turn.answer(at, Ok(req.saturating_add(1)));
      }
      Ok(())
    }
  }

  struct CallerBuild {
    called_service: Gate,
    hang_gate: Gate,
  }

  struct CallerWork {
    called_service: Gate,
    hang_gate: Gate,
  }

  impl Build for CallerBuild {
    type State = CallerWork;
    type Error = &'static str;

    fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(CallerWork {
        called_service: self.called_service.clone(),
        hang_gate: self.hang_gate.clone(),
      })
    }
  }

  impl Calls<EchoSvc> for CallerWork {}

  impl Work for CallerWork {
    type Item = u64;
    type Output = Infallible;
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    fn work(&mut self, _: &mut (), turn: &mut Turn<'_, Self>) -> Result<(), Fault<&'static str>> {
      for (at, &id) in turn.items().iter().enumerate() {
        let resp = turn
          .request(EchoSvc, Priority::Batch, id.saturating_mul(10))
          .expect("service answers request");
        if id == 1 {
          self.called_service.open();
          self.hang_gate.wait();
          return Ok(());
        }
        let _ = turn.answer(at, resp);
      }
      Ok(())
    }
  }

  let (svc_obs, svc_events_rx) = ChannelObserver::new();
  let svc_team_opts = TeamOptions::new(
    "stress-svc-end",
    Width::Fixed(nz(1)),
    Limit::Unlimited,
    Limit::Unlimited,
  )
  .with_sample_period(Duration::from_millis(100));
  let svc_lanes = fairlane::Options::<Priority>::from_fn(|_| LaneOptions::new(nz(8)));
  let svc_resolved = pooled::Options::new(svc_team_opts, svc_lanes)
    .resolve(&Machine::with_cores(NonZeroUsize::MIN))
    .expect("service options resolve");

  let (svc_team, svc_producer) =
    pooled::threads::<_, _, Reply<u64, &'static str, &'static str>, _, _, _>(
      runtime,
      svc_resolved,
      Parts::new(SvcBuild, (), svc_obs),
    )
    .await
    .expect("service team launches")
    .into_parts();

  let called_service = Gate::new();
  let hang_gate = Gate::new();
  let mut hang_guard = OpenOnDrop::new(hang_gate.clone());

  let caller_team_opts = TeamOptions::new(
    "stress-caller-end",
    Width::Fixed(nz(2)),
    Limit::After(Duration::from_secs(2)),
    Limit::Unlimited,
  )
  .with_sample_period(Duration::from_millis(100));
  let caller_lanes = fairlane::Options::<Priority>::from_fn(|_| LaneOptions::new(nz(8)));
  let caller_resolved = pooled::Options::new(caller_team_opts, caller_lanes)
    .with_batch(Priority::Batch, nz(1))
    .resolve(&Machine::with_cores(NonZeroUsize::MIN))
    .expect("caller options resolve");

  let (caller_obs, caller_events_rx) = ChannelObserver::new();
  // Move the sole `Requests` handle into the caller team with no spare clone kept outside.
  let (caller_team, caller_producer) = pooled::threads::<_, _, Ticket, _, _, _>(
    runtime,
    caller_resolved,
    Parts::new(
      CallerBuild {
        called_service: called_service.clone(),
        hang_gate,
      },
      (),
      caller_obs,
    )
    .with_service(EchoSvc, Requests::over(svc_producer)),
  )
  .await
  .expect("caller team launches")
  .into_parts();

  // Item 1 calls the service and then hangs on `hang_gate`.
  let (ticket1, stub1) = Ticket::new(1, None);
  caller_producer
    .reserve(Priority::Batch)
    .await
    .expect("reserve 1")
    .send(1, ticket1)
    .expect("send 1");
  let wait_called = called_service.clone();
  tokio::task::spawn_blocking(move || wait_called.wait())
    .await
    .expect("called_service wait joins");

  // Item 2 is served cleanly by the other caller member while member A stays hung.
  let (ticket2, stub2) = Ticket::new(2, None);
  caller_producer
    .reserve(Priority::Batch)
    .await
    .expect("reserve 2")
    .send(2, ticket2)
    .expect("send 2");
  let deadline = std::time::Instant::now() + Duration::from_secs(10);
  while stub2.outcome().is_none() {
    assert!(
      std::time::Instant::now() < deadline,
      "second caller member must serve item 2 while the first hangs"
    );
    tokio::time::sleep(Duration::from_millis(20)).await;
  }
  assert_eq!(stub2.outcome(), Some(Ok(21)));

  // Stop the caller team gracefully while `hang_gate` stays closed: the hung member is fenced
  // out of service at its stall timeout, and the caller's finish closes its service cell.
  drop(caller_producer);
  let caller_report = caller_team
    .shutdown(Shutdown::Graceful(Deadline::unlimited()))
    .await;
  assert_eq!(caller_report.detached(), 0);
  let caller_events: Vec<Event> = caller_events_rx.try_iter().collect();
  assert!(
    caller_events
      .iter()
      .any(|event| matches!(event, Event::OutOfService(_))),
    "hung caller member must be fenced out of service during graceful stop: {caller_events:?}"
  );
  stub1.assert_settled_once_not_dropped(1);
  stub2.assert_settled_once_not_dropped(2);
  assert!(
    matches!(
      stub1.outcome(),
      Some(Err(Unanswered::Blamed(ref lost))) if lost.kind() == LossKind::Stalled
    ),
    "hung member's item must be settled as Blamed(Stalled): {:?}",
    stub1.outcome()
  );

  // Do NOT call `svc_team.shutdown` before waiting: the service team must stop on its own from
  // end of input while the detached caller thread is still blocked on `hang_gate`.
  let svc_report = tokio::task::spawn_blocking(move || {
    let stop_deadline = std::time::Instant::now() + Duration::from_secs(15);
    loop {
      let remaining = stop_deadline
        .checked_duration_since(std::time::Instant::now())
        .unwrap_or(Duration::ZERO);
      assert!(
        !remaining.is_zero(),
        "service team did not see end of input after caller finished"
      );
      match svc_events_rx.recv_timeout(remaining) {
        Ok(Event::Stopped(report)) => return report,
        Ok(_) => {}
        Err(mpsc::RecvTimeoutError::Timeout) => {
          panic!("service team did not see end of input after caller finished");
        }
        Err(mpsc::RecvTimeoutError::Disconnected) => {
          panic!("service observer channel disconnected before Event::Stopped");
        }
      }
    }
  })
  .await
  .expect("service stop wait joins");

  assert_eq!(svc_report.detached(), 0);
  assert_eq!(svc_team.snapshot().phase(), Phase::Stopped);

  hang_guard.open();
  let final_svc_report = svc_team
    .shutdown(Shutdown::Graceful(Deadline::unlimited()))
    .await;
  assert_eq!(final_svc_report.detached(), 0);
}

/// Four resident threads, eight producers, 64 keys, random endings, give-ups, releases, and later
/// scopes over a body that loses its state occasionally: every committed ticket is settled once
/// (never `Dropped`), and each stream's outputs arrive in order before its single `ended`.
#[allow(dead_code, reason = "called from tests/stress.rs, not tests/strict.rs")]
pub async fn keyed_four_threads_eight_producers_64_keys<R: RuntimeLite>(runtime: R) {
  #[derive(Clone, Copy, Debug)]
  struct KeyedOrigin {
    item_id: u64,
    /// Present for the 32 exclusive per-producer keys (`(key, stream_tag)`), where the producer
    /// assigns a unique tag to each logical stream for exact output-before-one-ended verification.
    tagged_stream: Option<(u64, u64)>,
  }

  struct StressClaim {
    origin: KeyedOrigin,
    stub: Arc<Stub>,
  }

  impl Claim for StressClaim {
    type Answer = u64;
    type Fault = &'static str;
    type Origin = KeyedOrigin;

    fn origin(&self) -> Self::Origin {
      self.origin
    }

    fn is_withdrawn(&self) -> bool {
      false
    }

    fn settle(self, outcome: Outcome<Self::Answer, Self::Fault>) {
      let recorded = match outcome {
        Outcome::Answered(answer) => Ok(answer),
        Outcome::Unanswered(reason) => Err(reason),
        other => panic!("unexpected outcome: {other:?}"),
      };
      lock(&self.stub.outcomes).push(recorded);
    }
  }

  #[derive(Default)]
  struct DownstreamLog {
    /// Highest ordinal emitted per live `stream_seq` (state instance).
    last_ordinal_by_state: BTreeMap<u64, u64>,
    /// Per exclusive `(key, stream_tag)`: highest emitted ordinal, whether `ended` was seen,
    /// count of `ended` calls, and whether any item of the stream had `settled` told.
    tagged_max_ordinal: BTreeMap<(u64, u64), u64>,
    tagged_settled: BTreeMap<(u64, u64), usize>,
    tagged_ended: BTreeMap<(u64, u64), usize>,
    /// Settled item origins (each item settled at most once).
    settled_items: BTreeMap<u64, Fate>,
  }

  #[derive(Clone, Default)]
  struct StressDownstream {
    log: Arc<Mutex<DownstreamLog>>,
  }

  impl Downstream<KeyedOrigin, (u64, u64)> for StressDownstream {
    fn poll_ready(
      &mut self,
      _cx: &mut Context<'_>,
      _parent: Parent<'_, KeyedOrigin>,
    ) -> Poll<Result<(), DownstreamClosed<()>>> {
      Poll::Ready(Ok(()))
    }

    fn send(
      &mut self,
      parent: Parent<'_, KeyedOrigin>,
      output: (u64, u64),
    ) -> Result<(), DownstreamClosed<(u64, u64)>> {
      let (state_seq, item_id) = output;
      let origin = *parent.origin();
      let ordinal = parent.ordinal();
      assert_eq!(origin.item_id, item_id);

      let mut log = lock(&self.log);
      assert!(
        !log.settled_items.contains_key(&item_id),
        "output for item {item_id} arrived after its settled mark"
      );
      if let Some(&prev) = log.last_ordinal_by_state.get(&state_seq) {
        assert!(
          ordinal > prev,
          "stream state {state_seq} emitted ordinal {ordinal} out of order after {prev}"
        );
      }
      log.last_ordinal_by_state.insert(state_seq, ordinal);

      if let Some(tag) = origin.tagged_stream {
        assert_eq!(
          log.tagged_ended.get(&tag).copied().unwrap_or(0),
          0,
          "output for tagged stream {tag:?} arrived after its ended mark"
        );
        if let Some(&prev) = log.tagged_max_ordinal.get(&tag) {
          assert!(
            ordinal > prev,
            "tagged stream {tag:?} emitted ordinal {ordinal} out of order after {prev}"
          );
        }
        log.tagged_max_ordinal.insert(tag, ordinal);
      }
      Ok(())
    }

    fn settled(&mut self, parent: Parent<'_, KeyedOrigin>, fate: Fate) {
      let origin = *parent.origin();
      let mut log = lock(&self.log);
      let earlier = log.settled_items.insert(origin.item_id, fate);
      assert!(
        earlier.is_none(),
        "item {} told settled more than once",
        origin.item_id
      );
      if let Some(tag) = origin.tagged_stream {
        assert_eq!(
          log.tagged_ended.get(&tag).copied().unwrap_or(0),
          0,
          "settled mark for tagged stream {tag:?} arrived after its ended mark"
        );
        *log.tagged_settled.entry(tag).or_insert(0) += 1;
      }
    }

    fn ended(&mut self, parent: Parent<'_, KeyedOrigin>, _fate: Fate) {
      let origin = *parent.origin();
      let mut log = lock(&self.log);
      assert!(
        log.settled_items.contains_key(&origin.item_id),
        "ended under item {} arrived before its settled mark",
        origin.item_id
      );
      if let Some(tag) = origin.tagged_stream {
        let count = log.tagged_ended.entry(tag).or_insert(0);
        *count += 1;
        assert_eq!(*count, 1, "tagged stream {tag:?} told ended more than once");
      }
    }

    fn poll_flush(&mut self, _cx: &mut Context<'_>) -> Poll<()> {
      Poll::Ready(())
    }
  }

  static NEXT_STATE_SEQ: AtomicUsize = AtomicUsize::new(1);

  struct KeyedStreamState {
    seq: u64,
  }

  impl Default for KeyedStreamState {
    fn default() -> Self {
      let seq = u64::try_from(NEXT_STATE_SEQ.fetch_add(1, Ordering::SeqCst))
        .expect("state seq fits in u64");
      Self { seq }
    }
  }

  #[derive(Clone, Copy)]
  struct KeyedStressItem {
    id: u64,
    lose_state: bool,
  }

  struct KeyedStressBuild;
  struct KeyedStressWork;

  impl Build for KeyedStressBuild {
    type State = KeyedStressWork;
    type Error = Infallible;

    fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(KeyedStressWork)
    }
  }

  impl Work for KeyedStressWork {
    type Item = KeyedStressItem;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = KeyedStreamState;

    fn work(
      &mut self,
      stream: &mut Self::Stream,
      turn: &mut Turn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      let item = turn.items()[0];
      if item.lose_state {
        return Err(Fault::Fatal("occasional stress state loss"));
      }
      let _ = turn.emit(0, (stream.seq, item.id));
      let _ = turn.answer(0, item.id);
      Ok(())
    }
  }

  let downstream = StressDownstream::default();
  let team_opts = TeamOptions::new(
    "stress-keyed",
    Width::Fixed(nz(4)),
    Limit::After(Duration::from_secs(10)),
    Limit::Unlimited,
  )
  .with_sample_period(Duration::from_millis(50))
  .with_restart_limit(64)
  .with_backoff(Duration::from_millis(10))
  .with_max_backoff(Duration::from_millis(50));
  let depths = PerLane::from_fn(|_| nz(8));
  let resolved = keyed::Options::new(team_opts, depths)
    .resolve(&Machine::with_cores(NonZeroUsize::MIN))
    .expect("keyed stress options resolve");

  let (observer, _events_rx) = ChannelObserver::new();
  let (team, producer) = keyed::threads::<_, _, StressClaim, _, _, _, u64, u64, Movable, Pull>(
    runtime,
    resolved,
    Partitioner::new(),
    Parts::new(KeyedStressBuild, downstream.clone(), observer),
  )
  .await
  .expect("keyed stress team launches")
  .into_parts();

  // 8 producers across 64 keys: keys 0..32 are exclusive (4 per producer) so every logical stream
  // carries a unique `tagged_stream`; keys 32..64 are shared across all 8 producers for contention.
  let next_item_id = Arc::new(AtomicUsize::new(1));
  let mut handles = Vec::new();
  for p in 0..8_u64 {
    let prod = producer.clone();
    let next_id = Arc::clone(&next_item_id);
    handles.push(tokio::spawn(async move {
      let mut seed =
        0x9E37_79B9_7F4A_7C15_u64 ^ (p.wrapping_add(1).wrapping_mul(0xBF58_476D_1CE4_E5B9));
      let mut next_u64 = move || {
        seed = seed.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = seed;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
      };

      // Per-exclusive-key state: `(current_scope, current_stream_tag, has_open_stream)`.
      // Each producer uses a disjoint scope band `[base .. base + 1000)` for its exclusive keys
      // while shared keys (`32..64`) share scopes `1..=4`, so global `release` calls never end
      // another producer's active exclusive stream behind its back.
      let scope_base = (p + 1) * 1_000;
      let mut exclusive: [(u64, u64, bool); 4] = [(scope_base + 1, 0, false); 4];
      let mut committed: Vec<(u64, Arc<Stub>, Option<(u64, u64)>)> = Vec::new();

      for _ in 0..80 {
        let r = next_u64();
        let lane = if r & 1 == 0 {
          Priority::Batch
        } else {
          Priority::Interactive
        };
        let use_exclusive = (r >> 1) & 1 == 0;
        let ends = ((r >> 2) % 3) == 0;
        let lose_state = ((r >> 5) % 40) == 0;
        let id = u64::try_from(next_id.fetch_add(1, Ordering::Relaxed)).expect("id fits in u64");

        let (key, scope, tagged_stream) = if use_exclusive {
          let slot = usize::try_from((r >> 8) % 4).unwrap();
          let key = p * 4 + u64::try_from(slot).unwrap();
          let (cur_scope, cur_tag, is_open) = &mut exclusive[slot];
          // Occasionally bump to a later scope (starting a new logical stream).
          if ((r >> 12) % 7) == 0 {
            *cur_scope += 1;
            if *is_open {
              *cur_tag += 1;
              *is_open = false;
            }
          }
          let scope = *cur_scope;
          let tag = *cur_tag;
          if ends {
            *cur_tag += 1;
            *is_open = false;
          } else {
            *is_open = true;
          }
          (key, scope, Some((key, tag)))
        } else {
          let key = 32 + ((r >> 8) % 32);
          let scope = 1 + ((r >> 14) % 4);
          (key, scope, None)
        };

        let mut addr = Address::new(key).under(scope);
        if ends {
          addr = addr.ending();
        }
        if let Ok(permit) = prod.reserve(&addr, lane).await {
          let stub = Arc::new(Stub::default());
          let claim = StressClaim {
            origin: KeyedOrigin {
              item_id: id,
              tagged_stream,
            },
            stub: Arc::clone(&stub),
          };
          if permit
            .send(KeyedStressItem { id, lose_state }, claim)
            .is_ok()
          {
            committed.push((id, stub, tagged_stream));
          }
        }

        // Occasional give_up or release on exclusive or shared keys.
        match (r >> 20) % 16 {
          0 => {
            let slot = usize::try_from((r >> 24) % 4).unwrap();
            let key = p * 4 + u64::try_from(slot).unwrap();
            let (cur_scope, cur_tag, is_open) = &mut exclusive[slot];
            let _ = prod.give_up(&Address::new(key).under(*cur_scope));
            if *is_open {
              // Advance scope so the next item on this exclusive key starts a fresh stream cleanly
              // past any tombstone left by the give-up.
              *cur_scope += 1;
              *cur_tag += 1;
              *is_open = false;
            }
          }
          1 => {
            let shared_key = 32 + ((r >> 24) % 32);
            let _ = prod.give_up(&Address::new(shared_key));
          }
          2 => {
            // Release older scopes within this producer's own band, plus one shared scope.
            let min_active = exclusive
              .iter()
              .map(|&(s, _, _)| s)
              .min()
              .unwrap_or(scope_base + 1);
            let shared_scope = 1 + ((r >> 28) % 4);
            let _ = prod.release(|&s| s == shared_scope || (s >= scope_base && s < min_active));
          }
          _ => {}
        }
      }
      committed
    }));
  }

  let mut all_committed = Vec::new();
  for handle in handles {
    all_committed.extend(handle.await.expect("producer task joins"));
  }
  assert!(
    !all_committed.is_empty(),
    "stress run must commit items across 64 keys"
  );

  drop(producer);
  let report = team
    .shutdown(Shutdown::Graceful(Deadline::unlimited()))
    .await;
  assert_eq!(report.detached(), 0);

  let log = lock(&downstream.log);
  let mut expected_tagged: BTreeMap<(u64, u64), usize> = BTreeMap::new();
  for (id, stub, tag) in &all_committed {
    stub.assert_settled_once_not_dropped(*id);
    assert!(
      log.settled_items.contains_key(id),
      "committed item {id} must hear Downstream::settled"
    );
    if let Some(tag) = *tag {
      *expected_tagged.entry(tag).or_insert(0) += 1;
    }
  }
  assert_eq!(
    log.settled_items.len(),
    all_committed.len(),
    "downstream settled marks must equal committed items"
  );
  assert!(
    !expected_tagged.is_empty(),
    "stress run must commit tagged streams"
  );
  assert_eq!(
    log.tagged_settled, expected_tagged,
    "tagged settled marks must match committed items per tagged stream"
  );
  assert_eq!(
    log.tagged_ended.len(),
    expected_tagged.len(),
    "every committed tagged stream must hear Downstream::ended"
  );
  for (&tag, &settled_count) in &expected_tagged {
    assert!(settled_count > 0);
    assert_eq!(
      log.tagged_ended.get(&tag).copied().unwrap_or(0),
      1,
      "tagged stream {tag:?} with {settled_count} settled items must hear Ended once"
    );
  }
}
