//! Deterministic wiring tests for pooled, keyed, and pipelined teams on resident threads and
//! async tasks, over [`Stepper`] and a current-thread paused-clock tokio runtime.

use core::{
  fmt,
  future::{Future, poll_fn, ready},
  num::NonZeroUsize,
  pin::pin,
  task::{Context, Poll, Waker},
  time::Duration,
};
use std::{
  sync::{
    Arc, Condvar, Mutex, MutexGuard, PoisonError,
    atomic::{AtomicUsize, Ordering},
  },
  task::Wake,
};

use fairlane::LaneOptions;

use crate::{
  AsyncBuild, AsyncTurn, AsyncWork, Build, Built, CallbackKind, Death, Downstream,
  DownstreamClosed, Event, Fate, Fault, Fingerprint, Generation, Limit, LossReport, Machine,
  Member, MemberIndex, Observer, Parent, Priority, Retirement, Shutdown, ShutdownReport, Stall,
  Team, TeamOptions, Turn, Unbuilt, Width, Work,
  fixtures::{Item, LABEL, Log, Stub, Ticket, fingerprint},
  pooled::{self, Producer, Resolved},
  test_util::Gate,
};

mod tests;

/// Acquires `mutex`, recovering from poison so a failing assertion never masks a later read.
pub(super) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
  mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Yields on the current-thread runtime so driver, flusher, and stepper tasks run to quiescence.
pub(super) async fn settle() {
  for _ in 0..24 {
    tokio::task::yield_now().await;
  }
}

/// Advances the paused tokio clock one second at a time, settling between each tick so sample and
/// timer steps run deterministically.
pub(super) async fn advance_secs(seconds: u64) {
  settle().await;
  for _ in 0..seconds {
    tokio::time::advance(Duration::from_secs(1)).await;
    settle().await;
  }
}

/// Starts `team.shutdown(how)`, polls it once to raise the stop flag, advances the paused clock by
/// `seconds`, and awaits the resulting [`ShutdownReport`].
pub(super) async fn shutdown_after(team: Team, how: Shutdown, seconds: u64) -> ShutdownReport {
  let mut stop = pin!(team.shutdown(how));
  if let Poll::Ready(report) = poll_fn(|cx| Poll::Ready(stop.as_mut().poll(cx))).await {
    return report;
  }
  advance_secs(seconds).await;
  stop.await
}

/// How long a wait of these tests may last in real time before it reads as a hang. It judges no
/// speed: a panic that a test means can cost a third of a second where the hook prints a backtrace.
const HANG_GUARD: Duration = Duration::from_secs(60);

/// Polls `pred` on the real clock until it reads true, for work that a thread outside the paused
/// clock does.
pub(super) fn wait_until(mut pred: impl FnMut() -> bool, what: &str) {
  let start = std::time::Instant::now();
  while !pred() {
    assert!(
      start.elapsed() < HANG_GUARD,
      "hung for {HANG_GUARD:?} waiting for: {what}"
    );
    std::thread::sleep(Duration::from_millis(2));
  }
}

/// Async variant of [`wait_until`] that yields between checks while a blocking task completes.
pub(super) async fn wait_until_async(mut pred: impl FnMut() -> bool, what: &str) {
  let start = std::time::Instant::now();
  while !pred() {
    assert!(
      start.elapsed() < HANG_GUARD,
      "hung for {HANG_GUARD:?} waiting for: {what}"
    );
    tokio::task::yield_now().await;
    std::thread::sleep(Duration::from_millis(1));
  }
}

pub(super) const fn member(index: u32, generation: u64) -> Member {
  Member::new(MemberIndex::new(index), Generation::new(generation))
}

pub(super) fn nz(n: usize) -> NonZeroUsize {
  NonZeroUsize::new(n).expect("test count must be non-zero")
}

/// Resolves pooled options with the given parameters over [`Priority`].
pub(super) fn resolve_opts(
  team: TeamOptions,
  batch: usize,
  ceiling: usize,
  capacity: usize,
) -> Resolved<Priority> {
  let lane = LaneOptions::new(nz(capacity));
  pooled::Options::new(team, fairlane::Options::from_fn(|_| lane))
    .with_batch(Priority::Batch, nz(batch))
    .with_batch_ceiling(Priority::Batch, nz(ceiling))
    .resolve(&Machine::with_cores(NonZeroUsize::MIN))
    .expect("test options resolve")
}

/// Resolves keyed options with the given per-lane depth and optional stream cap over [`Priority`].
pub(super) fn resolve_keyed_opts(
  team: TeamOptions,
  depth: usize,
  max_streams: Option<usize>,
) -> crate::keyed::Resolved<Priority> {
  let depths = fairlane::PerLane::from_fn(|_| nz(depth));
  crate::keyed::Options::new(team, depths)
    .with_max_streams(max_streams.map(nz))
    .resolve(&Machine::with_cores(NonZeroUsize::MIN))
    .expect("keyed test options resolve")
}

/// Resolves pipelined options with the given per-lane depth, window, and optional stream cap over
/// [`Priority`].
pub(super) fn resolve_pipelined_opts(
  team: TeamOptions,
  depth: usize,
  window: Option<usize>,
  max_streams: Option<usize>,
) -> crate::pipelined::Resolved<Priority> {
  let depths = fairlane::PerLane::from_fn(|_| nz(depth));
  crate::pipelined::Options::new(team, depths)
    .with_window(window.map(nz))
    .with_max_streams(max_streams.map(nz))
    .resolve(&Machine::with_cores(NonZeroUsize::MIN))
    .expect("pipelined test options resolve")
}

/// Standard team options with label `"decode"` and 1s sample period.
pub(super) fn team_opts(width: usize, stall_timeout: Limit, build_timeout: Limit) -> TeamOptions {
  TeamOptions::new(LABEL, Width::Fixed(nz(width)), stall_timeout, build_timeout)
}

/// Reserves and sends one `Item::new(id)` with a fresh [`Ticket`] into `lane`.
pub(super) async fn send_item(
  producer: &Producer<Item, Ticket, Priority>,
  lane: Priority,
  id: u64,
  log: &Log,
) -> Arc<Stub> {
  let (ticket, stub) = Ticket::new(id, log);
  let permit = producer.reserve(lane).await.expect("test reserve succeeds");
  permit
    .send(Item::new(id), ticket)
    .expect("test send succeeds");
  stub
}

/// RAII opener that opens a [`Gate`] on drop so a panicking assertion never leaves a resident hung.
pub(super) struct OpenOnDrop(Option<Gate>);

impl OpenOnDrop {
  pub(super) const fn new(gate: Gate) -> Self {
    Self(Some(gate))
  }

  pub(super) fn open(&mut self) {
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

/// Async one-shot gate over a mutex and waker list, requiring no extra runtime features.
#[derive(Clone, Default)]
pub(super) struct AsyncGate(Arc<Mutex<(bool, Vec<Waker>)>>);

impl AsyncGate {
  pub(super) fn new() -> Self {
    Self::default()
  }

  pub(super) fn open(&self) {
    let wakers = {
      let mut guard = lock(&self.0);
      guard.0 = true;
      core::mem::take(&mut guard.1)
    };
    for waker in wakers {
      waker.wake();
    }
  }

  pub(super) fn wait(&self) -> impl Future<Output = ()> + Send + use<> {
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

/// RAII opener that opens an [`AsyncGate`] on drop.
pub(super) struct OpenAsyncOnDrop(Option<AsyncGate>);

impl OpenAsyncOnDrop {
  pub(super) const fn new(gate: AsyncGate) -> Self {
    Self(Some(gate))
  }

  pub(super) fn open(&mut self) {
    if let Some(gate) = self.0.take() {
      gate.open();
    }
  }
}

impl Drop for OpenAsyncOnDrop {
  fn drop(&mut self) {
    self.open();
  }
}

/// Blocking one-shot gate for synchronous hooks on two-worker task tests.
#[derive(Clone, Default)]
pub(super) struct SyncGate(Arc<(Mutex<bool>, Condvar)>);

impl SyncGate {
  pub(super) fn new() -> Self {
    Self::default()
  }

  pub(super) fn wait(&self) {
    let (mutex, cv) = &*self.0;
    let mut open = lock(mutex);
    while !*open {
      open = cv.wait(open).unwrap_or_else(PoisonError::into_inner);
    }
  }

  pub(super) fn open(&self) {
    let (mutex, cv) = &*self.0;
    *lock(mutex) = true;
    cv.notify_all();
  }
}

/// RAII opener that opens a [`SyncGate`] on drop.
pub(super) struct OpenSyncOnDrop(Option<SyncGate>);

impl OpenSyncOnDrop {
  pub(super) const fn new(gate: SyncGate) -> Self {
    Self(Some(gate))
  }

  pub(super) fn open(&mut self) {
    if let Some(gate) = self.0.take() {
      gate.open();
    }
  }
}

impl Drop for OpenSyncOnDrop {
  fn drop(&mut self) {
    self.open();
  }
}

type EventHook = Box<dyn FnMut(&Event) + Send>;

/// Observer that records every event with its paused-clock offset from `launch`, plus an optional
/// synchronous hook run at the exact moment an event is delivered.
#[derive(Clone)]
pub(super) struct EventLog {
  launch: Option<tokio::time::Instant>,
  events: Arc<Mutex<Vec<(Duration, Event)>>>,
  hook: Arc<Mutex<Option<EventHook>>>,
}

impl EventLog {
  /// Creates a log anchored to the current tokio runtime instant.
  pub(super) fn new() -> Self {
    let launch = tokio::runtime::Handle::try_current()
      .ok()
      .map(|_| tokio::time::Instant::now());
    Self {
      launch,
      events: Arc::default(),
      hook: Arc::default(),
    }
  }

  /// Installs a hook called synchronously whenever `observe` is invoked.
  pub(super) fn on_event(&self, f: impl FnMut(&Event) + Send + 'static) {
    *lock(&self.hook) = Some(Box::new(f));
  }

  /// Snapshot of all observed events in order.
  pub(super) fn events(&self) -> Vec<Event> {
    lock(&self.events)
      .iter()
      .map(|(_, event)| event.clone())
      .collect()
  }

  /// Snapshot of all `(elapsed_since_launch, Event)` pairs in order.
  pub(super) fn timed(&self) -> Vec<(Duration, Event)> {
    lock(&self.events).clone()
  }

  /// Whether `Event::Stopped` has been observed.
  pub(super) fn has_stopped(&self) -> bool {
    lock(&self.events)
      .iter()
      .any(|(_, event)| matches!(event, Event::Stopped(_)))
  }

  /// All observed `Event::Lost` reports.
  pub(super) fn losses(&self) -> Vec<LossReport> {
    lock(&self.events)
      .iter()
      .filter_map(|(_, event)| match event {
        Event::Lost(report) => Some(report.clone()),
        _ => None,
      })
      .collect()
  }

  /// All observed `Event::CallbackPanicked` call kinds.
  pub(super) fn callback_panics(&self) -> Vec<CallbackKind> {
    lock(&self.events)
      .iter()
      .filter_map(|(_, event)| match event {
        Event::CallbackPanicked(panic) => Some(panic.call()),
        _ => None,
      })
      .collect()
  }

  /// All observed `Event::OutOfService` stalls.
  pub(super) fn out_of_service(&self) -> Vec<Stall> {
    lock(&self.events)
      .iter()
      .filter_map(|(_, event)| match event {
        Event::OutOfService(stall) => Some(stall.clone()),
        _ => None,
      })
      .collect()
  }

  /// First observed `Event::Died` payload, if any.
  pub(super) fn died(&self) -> Option<Death> {
    lock(&self.events)
      .iter()
      .find_map(|(_, event)| match event {
        Event::Died(death) => Some(death.clone()),
        _ => None,
      })
  }

  /// All observed `Event::Built` payloads.
  pub(super) fn built(&self) -> Vec<Built> {
    lock(&self.events)
      .iter()
      .filter_map(|(_, event)| match event {
        Event::Built(built) => Some(built.clone()),
        _ => None,
      })
      .collect()
  }

  /// All observed `Event::Retired` payloads.
  pub(super) fn retired(&self) -> Vec<Retirement> {
    lock(&self.events)
      .iter()
      .filter_map(|(_, event)| match event {
        Event::Retired(retirement) => Some(retirement.clone()),
        _ => None,
      })
      .collect()
  }
}

impl Observer for EventLog {
  fn observe(&self, event: &Event) {
    let elapsed = self
      .launch
      .filter(|_| tokio::runtime::Handle::try_current().is_ok())
      .map_or(Duration::ZERO, |launch| {
        tokio::time::Instant::now().saturating_duration_since(launch)
      });
    lock(&self.events).push((elapsed, event.clone()));
    if let Some(hook) = lock(&self.hook).as_mut() {
      hook(event);
    }
  }
}

type WorkFn<O> = Box<dyn FnMut(&mut Turn<'_, FnWork<O>>) -> Result<(), Fault<&'static str>> + Send>;

/// Closure-backed [`Work`] state with an optional drop hook.
pub(super) struct FnWork<O: Send + 'static = (u64, u64)> {
  work: WorkFn<O>,
  on_drop: Option<Box<dyn FnOnce() + Send>>,
}

impl<O: Send + 'static> FnWork<O> {
  pub(super) fn new(
    work: impl FnMut(&mut Turn<'_, Self>) -> Result<(), Fault<&'static str>> + Send + 'static,
  ) -> Self {
    Self {
      work: Box::new(work),
      on_drop: None,
    }
  }

  pub(super) fn with_drop(mut self, on_drop: impl FnOnce() + Send + 'static) -> Self {
    self.on_drop = Some(Box::new(on_drop));
    self
  }
}

impl<O: Send + 'static> Drop for FnWork<O> {
  fn drop(&mut self) {
    if let Some(on_drop) = self.on_drop.take() {
      on_drop();
    }
  }
}

impl<O: Send + 'static> Work for FnWork<O> {
  type Item = Item;
  type Output = O;
  type Answer = u64;
  type Fault = &'static str;
  type Stream = ();

  fn work(
    &mut self,
    _stream: &mut (),
    turn: &mut Turn<'_, Self>,
  ) -> Result<(), Fault<Self::Fault>> {
    (self.work)(turn)
  }

  fn fingerprint(item: &Self::Item) -> Option<Fingerprint> {
    fingerprint(item)
  }
}

type BuildPhantom<S, E> = core::marker::PhantomData<fn() -> Result<S, Unbuilt<E>>>;

/// Closure-backed [`Build`] factory.
pub(super) struct FnBuild<F, S, E = &'static str> {
  build: F,
  _state: BuildPhantom<S, E>,
}

impl<F, S> FnBuild<F, S, &'static str>
where
  F: Fn(Member) -> Result<S, Unbuilt<&'static str>> + Send + Sync + 'static,
{
  pub(super) fn new(build: F) -> Self {
    Self {
      build,
      _state: core::marker::PhantomData,
    }
  }
}

impl<F, S, E> FnBuild<F, S, E>
where
  F: Fn(Member) -> Result<S, Unbuilt<E>> + Send + Sync + 'static,
{
  pub(super) fn with_error(build: F) -> Self {
    Self {
      build,
      _state: core::marker::PhantomData,
    }
  }
}

impl<F, S, E> Build for FnBuild<F, S, E>
where
  F: Fn(Member) -> Result<S, Unbuilt<E>> + Send + Sync + 'static,
  S: Work + Send + 'static,
  E: fmt::Display + Send + 'static,
{
  type State = S;
  type Error = E;

  fn build(&self, member: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
    (self.build)(member)
  }
}

/// Stateless work body that answers every item with its id.
pub(super) struct AnswerWork;

impl Work for AnswerWork {
  type Item = Item;
  type Output = (u64, u64);
  type Answer = u64;
  type Fault = &'static str;
  type Stream = ();

  fn work(
    &mut self,
    _stream: &mut (),
    turn: &mut Turn<'_, Self>,
  ) -> Result<(), Fault<Self::Fault>> {
    for (at, item) in turn.items().iter().enumerate() {
      let _ = turn.answer(at, item.id);
    }
    Ok(())
  }

  fn fingerprint(item: &Self::Item) -> Option<Fingerprint> {
    fingerprint(item)
  }
}

/// Stateless build factory producing [`AnswerWork`].
pub(super) struct AnswerBuild;

impl Build for AnswerBuild {
  type State = AnswerWork;
  type Error = &'static str;

  fn build(&self, _member: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
    Ok(AnswerWork)
  }
}

/// Convenience builder for a team whose members simply answer every item with its id.
pub(super) const fn answer_build() -> AnswerBuild {
  AnswerBuild
}

/// Stateless async work body that answers every item with its id.
pub(super) struct AsyncAnswerWork;

impl AsyncWork for AsyncAnswerWork {
  type Item = Item;
  type Output = (u64, u64);
  type Answer = u64;
  type Fault = &'static str;
  type Stream = ();

  fn work(
    &mut self,
    _stream: &mut (),
    turn: &mut AsyncTurn<'_, Self>,
  ) -> impl Future<Output = Result<(), Fault<Self::Fault>>> + Send {
    for (at, item) in turn.items().iter().enumerate() {
      let _ = turn.answer(at, item.id);
    }
    ready(Ok(()))
  }

  fn fingerprint(item: &Self::Item) -> Option<Fingerprint> {
    fingerprint(item)
  }
}

/// Stateless async build factory producing [`AsyncAnswerWork`].
pub(super) struct AsyncAnswerBuild;

impl AsyncBuild for AsyncAnswerBuild {
  type State = AsyncAnswerWork;
  type Error = &'static str;

  fn build(
    &self,
    _member: Member,
  ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
    ready(Ok(AsyncAnswerWork))
  }
}

/// Convenience builder for a task team whose members simply answer every item with its id.
pub(super) const fn async_answer_build() -> AsyncAnswerBuild {
  AsyncAnswerBuild
}

/// Waker that panics whenever woken.
pub(super) struct PanickingWaker;

impl PanickingWaker {
  pub(super) fn waker() -> Waker {
    Waker::from(Arc::new(Self))
  }
}

impl Wake for PanickingWaker {
  fn wake(self: Arc<Self>) {
    panic!("a waker that panics");
  }

  fn wake_by_ref(self: &Arc<Self>) {
    panic!("a waker that panics");
  }
}

/// Downstream wrapper that panics on the exact `panic_at_clone`-th call to `Clone::clone` (1-based)
/// or on every `send` if `always_panic_send` is true.
pub(super) struct ControlledDownstream<D> {
  inner: D,
  clones: Arc<AtomicUsize>,
  panic_at_clone: Option<usize>,
  always_panic_send: bool,
}

impl<D> ControlledDownstream<D> {
  pub(super) fn panic_on_clone(inner: D, clone_number: usize) -> Self {
    Self {
      inner,
      clones: Arc::new(AtomicUsize::new(0)),
      panic_at_clone: Some(clone_number),
      always_panic_send: false,
    }
  }

  pub(super) fn panic_every_send(inner: D) -> Self {
    Self {
      inner,
      clones: Arc::new(AtomicUsize::new(0)),
      panic_at_clone: None,
      always_panic_send: true,
    }
  }
}

impl<D: Clone> Clone for ControlledDownstream<D> {
  fn clone(&self) -> Self {
    let call = self.clones.fetch_add(1, Ordering::SeqCst) + 1;
    if self.panic_at_clone == Some(call) {
      panic!("clone #{call} panicked");
    }
    Self {
      inner: self.inner.clone(),
      clones: Arc::clone(&self.clones),
      panic_at_clone: self.panic_at_clone,
      always_panic_send: self.always_panic_send,
    }
  }
}

impl<O: Send + 'static, D: Downstream<u64, O>> Downstream<u64, O> for ControlledDownstream<D> {
  fn poll_ready(
    &mut self,
    cx: &mut Context<'_>,
    parent: Parent<'_, u64>,
  ) -> Poll<Result<(), DownstreamClosed<()>>> {
    self.inner.poll_ready(cx, parent)
  }

  fn send(&mut self, parent: Parent<'_, u64>, output: O) -> Result<(), DownstreamClosed<O>> {
    if self.always_panic_send {
      panic!("send always panics");
    }
    self.inner.send(parent, output)
  }

  fn begun(&mut self, parent: Parent<'_, u64>) {
    self.inner.begun(parent);
  }

  fn requeued(&mut self, parent: Parent<'_, u64>) {
    self.inner.requeued(parent);
  }

  fn settled(&mut self, parent: Parent<'_, u64>, fate: Fate) {
    self.inner.settled(parent, fate);
  }

  fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<()> {
    self.inner.poll_flush(cx)
  }
}
