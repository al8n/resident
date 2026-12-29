//! Strict runtime lane: a runtime whose dropped join handle is a breach and whose spawned future
//! wrapper counts any destructor panic.

mod common;

use core::{
  convert::Infallible,
  future::{Future, pending},
  num::NonZeroUsize,
  pin::Pin,
  task::{Context, Poll},
  time::Duration,
};
use std::{
  collections::BTreeMap,
  sync::{
    Arc, Mutex, MutexGuard, PoisonError,
    atomic::{AtomicBool, AtomicUsize, Ordering},
    mpsc,
  },
};

use agnostic_lite::{
  AsyncBlockingSpawner, AsyncSpawner, JoinHandle, LocalRuntimeLite, RuntimeLite, Yielder,
  tokio::TokioRuntime,
};
use resident::{
  AsyncBuild, AsyncPipelined, AsyncTurn, AsyncWork, CallbackKind, Deadline, Displacement,
  Downstream, DownstreamClosed, Event, Fate, Fault, Grace, Limit, LossKind, Machine, Member,
  MemberIndex, OutcomeKind, Parent, Parts, Priority, Shutdown, TeamOptions, Unanswered, Unbuilt,
  Width,
  fairlane::{self, LaneOptions, PerLane},
  keyed::{self, Address, Members, Movable, Partitioner, Pinned, Placer, Pull},
  pipelined, pooled,
};

use common::{Below, ChannelObserver, Gate, LIMIT, OpenOnDrop, Ticket};

static DROPPED_HANDLES: AtomicUsize = AtomicUsize::new(0);
static DROP_PANICS: AtomicUsize = AtomicUsize::new(0);
static STRICT_LOCK: Mutex<()> = Mutex::new(());
/// Whether an `abort` drops a parked future at once, inside its own call, as a runtime may.
static INLINE_ABORTS: AtomicBool = AtomicBool::new(false);
/// How many futures an `abort` dropped inside its own call.
static INLINE_DROPS: AtomicUsize = AtomicUsize::new(0);

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
  mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn nz(n: usize) -> NonZeroUsize {
  NonZeroUsize::new(n).expect("strict test count must be non-zero")
}

/// Join handle that aborts its task and counts a breach if dropped without `abort`, `detach`, or
/// polling to completion.
struct StrictJoinHandle<O> {
  inner: Option<tokio::task::JoinHandle<O>>,
  disarmed: bool,
  /// Where its future rests between two polls, while [`INLINE_ABORTS`] holds.
  parked: Option<Arc<dyn Parked>>,
}

/// The place of a future that its `abort` can drop at once.
trait Parked: Send + Sync {
  /// Drops the future, where it rests here; where it is out for a poll, that poll's end does.
  fn let_go(&self);
}

/// A future between two polls, and whether its task was aborted.
struct InlineSlot<O> {
  future: Option<Pin<Box<dyn Future<Output = O> + Send>>>,
  aborted: bool,
}

impl<O> Parked for Mutex<InlineSlot<O>> {
  fn let_go(&self) {
    let future = {
      let mut slot = lock(self);
      slot.aborted = true;
      slot.future.take()
    };
    if let Some(future) = future {
      INLINE_DROPS.fetch_add(1, Ordering::SeqCst);
      drop(future);
    }
  }
}

/// One poll of the future in `slot`, with the slot's lock let go.
fn poll_inline<O>(slot: &Mutex<InlineSlot<O>>, cx: &mut Context<'_>) -> Poll<O> {
  let Some(mut future) = lock(slot).future.take() else {
    return Poll::Pending;
  };
  let polled = future.as_mut().poll(cx);
  if polled.is_pending() {
    let aborted = {
      let mut slot = lock(slot);
      if slot.aborted {
        Some(future)
      } else {
        slot.future = Some(future);
        None
      }
    };
    drop(aborted);
  }
  polled
}

impl<O> StrictJoinHandle<O> {
  const fn new(handle: tokio::task::JoinHandle<O>) -> Self {
    Self {
      inner: Some(handle),
      disarmed: false,
      parked: None,
    }
  }
}

impl<O> Future for StrictJoinHandle<O> {
  type Output = Result<O, tokio::task::JoinError>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    let handle = this
      .inner
      .as_mut()
      .expect("StrictJoinHandle polled after completion");
    match Pin::new(handle).poll(cx) {
      Poll::Ready(output) => {
        this.disarmed = true;
        this.inner = None;
        Poll::Ready(output)
      }
      Poll::Pending => Poll::Pending,
    }
  }
}

impl<O> JoinHandle<O> for StrictJoinHandle<O> {
  type JoinError = tokio::task::JoinError;

  fn abort(mut self) {
    self.disarmed = true;
    if let Some(parked) = self.parked.take() {
      parked.let_go();
    }
    if let Some(handle) = self.inner.take() {
      handle.abort();
    }
  }

  fn detach(mut self) {
    self.disarmed = true;
    drop(self.inner.take());
  }
}

impl<O> Drop for StrictJoinHandle<O> {
  fn drop(&mut self) {
    if !self.disarmed {
      DROPPED_HANDLES.fetch_add(1, Ordering::SeqCst);
      if let Some(handle) = self.inner.take() {
        handle.abort();
      }
    }
  }
}

/// Counts any panic thrown while dropping a spawned future that was never polled.
struct UnpolledDropGuard<T>(Option<T>);

impl<T> Drop for UnpolledDropGuard<T> {
  fn drop(&mut self) {
    if let Some(value) = self.0.take()
      && std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || drop(value))).is_err()
    {
      DROP_PANICS.fetch_add(1, Ordering::SeqCst);
    }
  }
}

/// Counts any panic thrown while dropping a pinned spawned future in place.
struct PinnedDropGuard<'a, F>(Pin<&'a mut Option<F>>);

impl<F> Drop for PinnedDropGuard<'_, F> {
  fn drop(&mut self) {
    let mut slot = self.0.as_mut();
    if std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| slot.set(None))).is_err() {
      DROP_PANICS.fetch_add(1, Ordering::SeqCst);
    }
  }
}

/// Wraps a spawned future so any panic inside its destructor — unpolled, completed, or aborted —
/// is caught and counted in [`DROP_PANICS`].
fn guard_future<F>(future: F) -> impl Future<Output = F::Output> + Send + 'static
where
  F: Future + Send + 'static,
  F::Output: Send + 'static,
{
  let mut unpolled = UnpolledDropGuard(Some(future));
  async move {
    let inner = unpolled.0.take();
    let slot = core::pin::pin!(inner);
    let mut guard = PinnedDropGuard(slot);
    core::future::poll_fn(|cx| match guard.0.as_mut().as_pin_mut() {
      Some(fut) => match fut.poll(cx) {
        Poll::Ready(output) => {
          let mut slot = guard.0.as_mut();
          if std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| slot.set(None))).is_err() {
            DROP_PANICS.fetch_add(1, Ordering::SeqCst);
          }
          Poll::Ready(output)
        }
        Poll::Pending => Poll::Pending,
      },
      None => Poll::Pending,
    })
    .await
  }
}

/// Spawner over tokio whose handles count plain drops and whose futures count drop panics.
///
/// Leaves [`AsyncSpawner::spawn_detach`] at the trait's default (`drop(Self::spawn(f))`) so any
/// caller using `spawn_detach` triggers a dropped-handle breach.
#[derive(Debug, Clone, Copy, Default)]
struct StrictSpawner;

impl Yielder for StrictSpawner {
  async fn yield_now() {
    tokio::task::yield_now().await;
  }

  async fn yield_now_local() {
    tokio::task::yield_now().await;
  }
}

impl AsyncSpawner for StrictSpawner {
  type JoinHandle<O>
    = StrictJoinHandle<O>
  where
    O: Send + 'static;

  fn spawn<F>(future: F) -> Self::JoinHandle<F::Output>
  where
    F::Output: Send + 'static,
    F: Future + Send + 'static,
  {
    let future = guard_future(future);
    if !INLINE_ABORTS.load(Ordering::SeqCst) {
      return StrictJoinHandle::new(tokio::task::spawn(future));
    }
    let slot = Arc::new(Mutex::new(InlineSlot {
      future: Some(Box::pin(future)),
      aborted: false,
    }));
    let polled = Arc::clone(&slot);
    let mut handle = StrictJoinHandle::new(tokio::task::spawn(core::future::poll_fn(move |cx| {
      poll_inline(&polled, cx)
    })));
    handle.parked = Some(slot);
    handle
  }
}

impl AsyncBlockingSpawner for StrictSpawner {
  type JoinHandle<R>
    = StrictJoinHandle<R>
  where
    R: Send + 'static;

  fn spawn_blocking<F, R>(f: F) -> Self::JoinHandle<R>
  where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
  {
    StrictJoinHandle::new(tokio::task::spawn_blocking(f))
  }
}

/// Unit runtime implementing `agnostic_lite`'s traits over tokio with [`StrictSpawner`].
#[derive(Debug, Clone, Copy, Default)]
struct StrictRuntime;

impl StrictRuntime {
  fn reset() {
    DROPPED_HANDLES.store(0, Ordering::SeqCst);
    DROP_PANICS.store(0, Ordering::SeqCst);
    INLINE_ABORTS.store(false, Ordering::SeqCst);
    INLINE_DROPS.store(0, Ordering::SeqCst);
  }

  fn dropped_handles() -> usize {
    DROPPED_HANDLES.load(Ordering::SeqCst)
  }

  fn drop_panics() -> usize {
    DROP_PANICS.load(Ordering::SeqCst)
  }
}

impl LocalRuntimeLite for StrictRuntime {
  type LocalSpawner = <TokioRuntime as LocalRuntimeLite>::LocalSpawner;
  type BlockingSpawner = StrictSpawner;
  type Instant = <TokioRuntime as LocalRuntimeLite>::Instant;
  type LocalInterval = <TokioRuntime as LocalRuntimeLite>::LocalInterval;
  type LocalSleep = <TokioRuntime as LocalRuntimeLite>::LocalSleep;
  type LocalDelay<F>
    = <TokioRuntime as LocalRuntimeLite>::LocalDelay<F>
  where
    F: Future;
  type LocalTimeout<F>
    = <TokioRuntime as LocalRuntimeLite>::LocalTimeout<F>
  where
    F: Future;

  fn new() -> Self {
    Self
  }

  fn name() -> &'static str {
    "strict"
  }

  fn fqname() -> &'static str {
    "strict"
  }

  fn block_on<F: Future>(_f: F) -> F::Output {
    panic!("StrictRuntime::block_on must not be called")
  }

  fn interval_local(interval: Duration) -> Self::LocalInterval {
    <TokioRuntime as LocalRuntimeLite>::interval_local(interval)
  }

  fn interval_local_at(start: Self::Instant, period: Duration) -> Self::LocalInterval {
    <TokioRuntime as LocalRuntimeLite>::interval_local_at(start, period)
  }

  fn sleep_local(duration: Duration) -> Self::LocalSleep {
    <TokioRuntime as LocalRuntimeLite>::sleep_local(duration)
  }

  fn sleep_local_until(instant: Self::Instant) -> Self::LocalSleep {
    <TokioRuntime as LocalRuntimeLite>::sleep_local_until(instant)
  }

  fn delay_local<F>(duration: Duration, fut: F) -> Self::LocalDelay<F>
  where
    F: Future,
  {
    <TokioRuntime as LocalRuntimeLite>::delay_local(duration, fut)
  }

  fn delay_local_at<F>(deadline: Self::Instant, fut: F) -> Self::LocalDelay<F>
  where
    F: Future,
  {
    <TokioRuntime as LocalRuntimeLite>::delay_local_at(deadline, fut)
  }

  fn timeout_local<F>(duration: Duration, future: F) -> Self::LocalTimeout<F>
  where
    F: Future,
  {
    <TokioRuntime as LocalRuntimeLite>::timeout_local(duration, future)
  }

  fn timeout_local_at<F>(deadline: Self::Instant, future: F) -> Self::LocalTimeout<F>
  where
    F: Future,
  {
    <TokioRuntime as LocalRuntimeLite>::timeout_local_at(deadline, future)
  }
}

impl RuntimeLite for StrictRuntime {
  type Spawner = StrictSpawner;
  type AfterSpawner = <TokioRuntime as RuntimeLite>::AfterSpawner;
  type Interval = <TokioRuntime as RuntimeLite>::Interval;
  type Sleep = <TokioRuntime as RuntimeLite>::Sleep;
  type Delay<F>
    = <TokioRuntime as RuntimeLite>::Delay<F>
  where
    F: Future + Send;
  type Timeout<F>
    = <TokioRuntime as RuntimeLite>::Timeout<F>
  where
    F: Future + Send;

  async fn yield_now() {
    tokio::task::yield_now().await;
  }

  fn interval(interval: Duration) -> Self::Interval {
    <TokioRuntime as RuntimeLite>::interval(interval)
  }

  fn interval_at(start: Self::Instant, period: Duration) -> Self::Interval {
    <TokioRuntime as RuntimeLite>::interval_at(start, period)
  }

  fn sleep(duration: Duration) -> Self::Sleep {
    <TokioRuntime as RuntimeLite>::sleep(duration)
  }

  fn sleep_until(instant: Self::Instant) -> Self::Sleep {
    <TokioRuntime as RuntimeLite>::sleep_until(instant)
  }

  fn delay<F>(duration: Duration, fut: F) -> Self::Delay<F>
  where
    F: Future + Send,
  {
    <TokioRuntime as RuntimeLite>::delay(duration, fut)
  }

  fn delay_at<F>(deadline: Self::Instant, fut: F) -> Self::Delay<F>
  where
    F: Future + Send,
  {
    <TokioRuntime as RuntimeLite>::delay_at(deadline, fut)
  }

  fn timeout<F>(timeout: Duration, fut: F) -> Self::Timeout<F>
  where
    F: Future + Send,
  {
    <TokioRuntime as RuntimeLite>::timeout(timeout, fut)
  }

  fn timeout_at<F>(deadline: Self::Instant, future: F) -> Self::Timeout<F>
  where
    F: Future + Send,
  {
    <TokioRuntime as RuntimeLite>::timeout_at(deadline, future)
  }
}

/// Runs `body` on a fresh thread with a `LIMIT` deadline, resetting and checking [`StrictRuntime`]
/// counters once `body` and all its runtimes have finished.
fn run_strict_sync(name: &'static str, body: impl FnOnce() + Send + 'static) {
  let _serial = lock(&STRICT_LOCK);
  StrictRuntime::reset();

  let (done_tx, done_rx) = mpsc::channel::<Result<(), String>>();
  let handle = std::thread::Builder::new()
    .name(format!("strict-{name}"))
    .spawn(move || {
      let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(body));
      let msg = result.map_err(|payload| {
        payload
          .downcast_ref::<&str>()
          .map(|s| (*s).to_owned())
          .or_else(|| payload.downcast_ref::<String>().cloned())
          .unwrap_or_else(|| "panic with non-string payload".to_owned())
      });
      let _ = done_tx.send(msg);
    })
    .expect("spawn strict driver thread");

  match done_rx.recv_timeout(LIMIT) {
    Ok(Ok(())) => handle.join().expect("strict driver thread joined cleanly"),
    Ok(Err(panic_msg)) => panic!("strict scenario `{name}` panicked: {panic_msg}"),
    Err(_) => panic!("strict scenario `{name}` exceeded {LIMIT:?} limit"),
  }

  assert_eq!(
    StrictRuntime::dropped_handles(),
    0,
    "strict scenario `{name}` dropped a join handle plainly"
  );
  assert_eq!(
    StrictRuntime::drop_panics(),
    0,
    "strict scenario `{name}` panicked inside a spawned future's Drop"
  );
}

/// Runs an async scenario on a fresh multi-thread tokio runtime with `workers` threads, shuts the
/// runtime down cleanly before asserting zero breaches and zero drop panics.
fn run_strict_async<F, Fut>(name: &'static str, workers: usize, scenario: F)
where
  F: FnOnce() -> Fut + Send + 'static,
  Fut: Future<Output = ()>,
{
  run_strict_sync(name, move || {
    let rt = tokio::runtime::Builder::new_multi_thread()
      .worker_threads(workers)
      .enable_time()
      .build()
      .expect("build strict tokio runtime");
    rt.block_on(scenario());
    rt.shutdown_timeout(LIMIT);
  });
}

/// Sets a flag in `map[gen]` on drop so the next generation's build can verify prior cleanup.
struct DropMark {
  generation: u64,
  map: Arc<Mutex<BTreeMap<u64, bool>>>,
}

impl Drop for DropMark {
  fn drop(&mut self) {
    lock(&self.map).insert(self.generation, true);
  }
}

#[test]
#[ignore = "the strict lane's"]
#[cfg_attr(miri, ignore)]
fn a_producers_waker_that_blocks_inside_a_take() {
  run_strict_async("a_producers_waker_that_blocks_inside_a_take", 4, || {
    common::producers_waker_that_blocks_inside_a_take(StrictRuntime)
  });
}

#[test]
#[ignore = "the strict lane's"]
#[cfg_attr(miri, ignore)]
fn a_member_frozen_in_a_door_leaves_no_clone() {
  run_strict_async("a_member_frozen_in_a_door_leaves_no_clone", 4, || {
    common::member_frozen_in_a_door_leaves_no_clone(StrictRuntime)
  });
}

#[test]
#[ignore = "the strict lane's"]
#[cfg_attr(miri, ignore)]
fn a_hung_threads_way_to_the_node_below() {
  run_strict_async("a_hung_threads_way_to_the_node_below", 4, || {
    common::hung_threads_way_to_the_node_below(StrictRuntime)
  });
}

#[test]
#[ignore = "the strict lane's"]
#[cfg_attr(miri, ignore)]
fn a_woken_task_that_is_not_run_is_passed_over() {
  run_strict_async("a_woken_task_that_is_not_run_is_passed_over", 2, || {
    common::woken_task_that_is_not_run_is_passed_over(StrictRuntime)
  });
}

#[test]
#[ignore = "the strict lane's"]
#[cfg_attr(miri, ignore)]
fn a_task_that_holds_the_supervisors_wake() {
  run_strict_async("a_task_that_holds_the_supervisors_wake", 2, || {
    common::task_that_holds_the_supervisors_wake(StrictRuntime)
  });
}

#[test]
#[ignore = "the strict lane's"]
#[cfg_attr(miri, ignore)]
fn a_stop_from_a_caller_that_then_hangs() {
  run_strict_async("a_stop_from_a_caller_that_then_hangs", 2, || {
    common::stop_from_a_caller_that_then_hangs(StrictRuntime)
  });
}

#[test]
#[ignore = "the strict lane's"]
#[cfg_attr(miri, ignore)]
fn a_services_end_of_input() {
  run_strict_async("a_services_end_of_input", 4, || {
    common::services_end_of_input(StrictRuntime)
  });
}

#[test]
#[ignore = "the strict lane's"]
#[cfg_attr(miri, ignore)]
fn a_cancelled_task_settles_nothing_twice() {
  cancelled_task_settles_nothing_twice("a_cancelled_task_settles_nothing_twice", false);
}

/// The same, over a runtime whose `abort` drops a parked future inside its own call: the member's
/// destructors then run on the supervisor's task, and its place is built again all the same.
#[test]
#[ignore = "the strict lane's"]
#[cfg_attr(miri, ignore)]
fn a_cancelled_task_dropped_inside_its_abort_settles_nothing_twice() {
  cancelled_task_settles_nothing_twice(
    "a_cancelled_task_dropped_inside_its_abort_settles_nothing_twice",
    true,
  );
}

/// Cancels one member's task while it is parked, and then another inside a poll; where `inline`,
/// each `abort` drops a parked future at once.
fn cancelled_task_settles_nothing_twice(name: &'static str, inline: bool) {
  struct CancelBody {
    generation: u64,
    _state_mark: DropMark,
    call_marks: Arc<Mutex<BTreeMap<u64, bool>>>,
    stall_gate: Gate,
    in_gen1_tx: Arc<Mutex<Option<mpsc::Sender<()>>>>,
    gen1_saw_stopping: Arc<Mutex<Option<bool>>>,
    gen1_answer_ok: Arc<Mutex<Option<bool>>>,
  }

  impl AsyncWork for CancelBody {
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
      let call_mark = DropMark {
        generation,
        map: Arc::clone(&self.call_marks),
      };
      let stall_gate = self.stall_gate.clone();
      let in_gen1_tx = Arc::clone(&self.in_gen1_tx);
      let gen1_saw_stopping = Arc::clone(&self.gen1_saw_stopping);
      let gen1_answer_ok = Arc::clone(&self.gen1_answer_ok);
      async move {
        let _call_mark = call_mark;
        match generation {
          0 => {
            // Generation 0 parks in its call future until cancelled while parked.
            pending::<()>().await;
          }
          1 => {
            // Generation 1 blocks inside one poll until the supervisor has fenced, reclaimed, and
            // cancelled it, then tries to read `is_stopping` and answer its item.
            if let Some(tx) = lock(&in_gen1_tx).take() {
              let _ = tx.send(());
            }
            stall_gate.wait();
            *lock(&gen1_saw_stopping) = Some(turn.is_stopping());
            let answered = turn.answer(0, 999);
            *lock(&gen1_answer_ok) = Some(answered.is_ok());
          }
          _ => {
            for (at, &id) in turn.items().iter().enumerate() {
              let _ = turn.answer(at, id);
            }
          }
        }
        Ok(())
      }
    }
  }

  struct CancelBuild {
    state_marks: Arc<Mutex<BTreeMap<u64, bool>>>,
    call_marks: Arc<Mutex<BTreeMap<u64, bool>>>,
    stall_gate: Gate,
    in_gen1_tx: Arc<Mutex<Option<mpsc::Sender<()>>>>,
    gen1_saw_stopping: Arc<Mutex<Option<bool>>>,
    gen1_answer_ok: Arc<Mutex<Option<bool>>>,
  }

  impl AsyncBuild for CancelBuild {
    type State = CancelBody;
    type Error = &'static str;

    fn build(
      &self,
      member: Member,
    ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
      let generation = member.generation().get();
      let state_marks = Arc::clone(&self.state_marks);
      let call_marks = Arc::clone(&self.call_marks);
      let stall_gate = self.stall_gate.clone();
      let in_gen1_tx = Arc::clone(&self.in_gen1_tx);
      let gen1_saw_stopping = Arc::clone(&self.gen1_saw_stopping);
      let gen1_answer_ok = Arc::clone(&self.gen1_answer_ok);
      async move {
        if generation > 0 {
          let prev = generation - 1;
          assert_eq!(
            lock(&call_marks).get(&prev).copied(),
            Some(true),
            "cancelled generation {prev}'s call future must end or drop before gen {generation} starts"
          );
          assert_eq!(
            lock(&state_marks).get(&prev).copied(),
            Some(true),
            "cancelled generation {prev}'s state must drop before gen {generation} starts"
          );
        }
        Ok(CancelBody {
          generation,
          _state_mark: DropMark {
            generation,
            map: state_marks,
          },
          call_marks,
          stall_gate,
          in_gen1_tx,
          gen1_saw_stopping,
          gen1_answer_ok,
        })
      }
    }
  }

  run_strict_async(name, 4, move || async move {
    INLINE_ABORTS.store(inline, Ordering::SeqCst);
    let (observer, events_rx) = ChannelObserver::new();
    let state_marks = Arc::new(Mutex::new(BTreeMap::new()));
    let call_marks = Arc::new(Mutex::new(BTreeMap::new()));
    let stall_gate = Gate::new();
    let mut stall_guard = OpenOnDrop::new(stall_gate.clone());
    let (in_gen1_tx, in_gen1_rx) = mpsc::channel();
    let gen1_saw_stopping = Arc::new(Mutex::new(None));
    let gen1_answer_ok = Arc::new(Mutex::new(None));

    let build = CancelBuild {
      state_marks,
      call_marks,
      stall_gate,
      in_gen1_tx: Arc::new(Mutex::new(Some(in_gen1_tx))),
      gen1_saw_stopping: Arc::clone(&gen1_saw_stopping),
      gen1_answer_ok: Arc::clone(&gen1_answer_ok),
    };

    let team = TeamOptions::new(
      "strict-cancel",
      Width::Fixed(nz(1)),
      Limit::After(Duration::from_secs(1)),
      Limit::Unlimited,
    )
    .with_sample_period(Duration::from_millis(200))
    .with_backoff(Duration::ZERO)
    .with_restart_limit(5);
    let lanes = fairlane::Options::<Priority>::from_fn(|_| LaneOptions::new(nz(8)));
    let resolved = pooled::Options::new(team, lanes)
      .with_batch(Priority::Batch, nz(1))
      .resolve(&Machine::with_cores(NonZeroUsize::MIN))
      .expect("options resolve");

    let (team, producer) = pooled::tasks(StrictRuntime, resolved, Parts::new(build, (), observer))
      .await
      .expect("launch succeeds")
      .into_parts();

    // Phase 1: gen 0 stalls while parked, is fenced and cancelled, and gen 1 rebuilds cleanly.
    let (s1_tx, s1_rx) = mpsc::channel();
    let (ticket1, stub1) = Ticket::new(1, Some(s1_tx));
    producer
      .reserve(Priority::Batch)
      .await
      .expect("reserve 1")
      .send(1, ticket1)
      .expect("send 1");

    s1_rx
      .recv_timeout(Duration::from_secs(10))
      .expect("item 1 settled on gen 0 stall");
    assert!(
      matches!(stub1.outcome(), Some(Err(Unanswered::Blamed(ref loss))) if loss.kind() == LossKind::Stalled),
      "expected Blamed(Stalled) for item 1, got {:?}",
      stub1.outcome()
    );

    // Wait for gen 1 to build; under `a-fence-is-set-with-no-swap`, gen 0 never sends `Crashed`
    // and the supervisor fires `OutOfService` / `Died` instead of rebuilding gen 1.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
      let remaining = deadline
        .checked_duration_since(std::time::Instant::now())
        .expect("timed out waiting for gen 1 to build after parked cancel");
      match events_rx.recv_timeout(remaining) {
        Ok(Event::Built(built)) if built.member().generation().get() == 1 => break,
        Ok(Event::OutOfService(stall)) => {
          panic!("parked cancelled task must not go OutOfService: {stall:?}");
        }
        Ok(Event::Died(death)) => {
          panic!("parked cancelled task must not kill the team: {death:?}");
        }
        Ok(_) => {}
        Err(_) => panic!("timed out waiting for gen 1 to build after parked cancel"),
      }
    }

    assert_eq!(
      INLINE_DROPS.load(Ordering::SeqCst),
      usize::from(inline),
      "generation 0 was dropped inside its abort where its runtime does so"
    );

    // Phase 2: gen 1 blocks synchronously inside its poll while the supervisor fences, reclaims,
    // and cancels it; when released, its running poll must see `is_stopping() == true` and its
    // late `answer` must be refused without settling item 2 twice.
    let (s2_tx, s2_rx) = mpsc::channel();
    let (ticket2, stub2) = Ticket::new(2, Some(s2_tx));
    producer
      .reserve(Priority::Batch)
      .await
      .expect("reserve 2")
      .send(2, ticket2)
      .expect("send 2");

    in_gen1_rx
      .recv_timeout(Duration::from_secs(10))
      .expect("gen 1 entered work on item 2");

    // Wait for item 2 to be reclaimed and `Event::Lost` for gen 1 before releasing `stall_gate`.
    s2_rx
      .recv_timeout(Duration::from_secs(10))
      .expect("item 2 settled on gen 1 stall");
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
      let remaining = deadline
        .checked_duration_since(std::time::Instant::now())
        .expect("timed out waiting for gen 1 Lost event");
      match events_rx.recv_timeout(remaining) {
        Ok(Event::Lost(report)) if report.loss().member().generation().get() == 1 => break,
        Ok(_) => {}
        Err(_) => panic!("timed out waiting for gen 1 Lost event"),
      }
    }

    stall_guard.open();

    let (s3_tx, s3_rx) = mpsc::channel();
    let (ticket3, stub3) = Ticket::new(3, Some(s3_tx));
    producer
      .reserve(Priority::Batch)
      .await
      .expect("reserve 3")
      .send(3, ticket3)
      .expect("send 3");
    s3_rx
      .recv_timeout(Duration::from_secs(10))
      .expect("gen 2 served item 3");

    assert_eq!(
      *lock(&gen1_saw_stopping),
      Some(true),
      "fenced task poll running beside supervisor must read is_stopping() == true"
    );
    assert_eq!(
      *lock(&gen1_answer_ok),
      Some(false),
      "fenced task poll's late answer must be refused"
    );
    stub1.assert_settled_once_not_dropped(1);
    stub2.assert_settled_once_not_dropped(2);
    assert!(
      matches!(stub2.outcome(), Some(Err(Unanswered::Blamed(ref loss))) if loss.kind() == LossKind::Stalled),
      "item 2 must read Blamed(Stalled), got {:?}",
      stub2.outcome()
    );
    stub3.assert_settled_once_not_dropped(3);
    assert_eq!(stub3.outcome(), Some(Ok(3)));

    drop(producer);
    let report = team
      .shutdown(Shutdown::Graceful(Deadline::unlimited()))
      .await;
    assert_eq!(report.detached(), 0);
  });
}

/// Two members stand parked, each with one item, at an abort whose grace passes. Every item is
/// settled before the first `abort` runs a member's destructors.
#[test]
#[ignore = "the strict lane's"]
#[cfg_attr(miri, ignore)]
fn a_graces_end_settles_every_item_before_it_drops_a_member() {
  /// Counts, at its drop, the claims settled by then.
  struct CountAtDrop {
    settled: Arc<Mutex<mpsc::Receiver<u64>>>,
    counts: Arc<Mutex<Vec<usize>>>,
    total: Arc<AtomicUsize>,
  }
  impl Drop for CountAtDrop {
    fn drop(&mut self) {
      let fresh = lock(&self.settled).try_iter().count();
      let total = self.total.fetch_add(fresh, Ordering::SeqCst) + fresh;
      lock(&self.counts).push(total);
    }
  }

  struct ParkBody {
    settled: Arc<Mutex<mpsc::Receiver<u64>>>,
    counts: Arc<Mutex<Vec<usize>>>,
    total: Arc<AtomicUsize>,
    entered: mpsc::Sender<()>,
  }
  impl AsyncWork for ParkBody {
    type Item = u64;
    type Output = Infallible;
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    async fn work(
      &mut self,
      _stream: &mut (),
      _turn: &mut AsyncTurn<'_, Self>,
    ) -> Result<(), Fault<&'static str>> {
      let _count = CountAtDrop {
        settled: Arc::clone(&self.settled),
        counts: Arc::clone(&self.counts),
        total: Arc::clone(&self.total),
      };
      let _ = self.entered.send(());
      pending::<()>().await;
      Ok(())
    }
  }

  struct ParkBuild {
    settled: Arc<Mutex<mpsc::Receiver<u64>>>,
    counts: Arc<Mutex<Vec<usize>>>,
    entered: Mutex<mpsc::Sender<()>>,
    total: Arc<AtomicUsize>,
  }
  impl AsyncBuild for ParkBuild {
    type State = ParkBody;
    type Error = &'static str;

    fn build(
      &self,
      _member: Member,
    ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
      let body = ParkBody {
        settled: Arc::clone(&self.settled),
        counts: Arc::clone(&self.counts),
        total: Arc::clone(&self.total),
        entered: lock(&self.entered).clone(),
      };
      async move { Ok(body) }
    }
  }

  let name = "a_graces_end_settles_every_item_before_it_drops_a_member";
  run_strict_async(name, 2, || async {
    INLINE_ABORTS.store(true, Ordering::SeqCst);
    let team = TeamOptions::new(
      "strict-grace",
      Width::Fixed(nz(2)),
      Limit::Unlimited,
      Limit::Unlimited,
    )
    .with_sample_period(Duration::from_millis(100));
    let lanes = fairlane::Options::<Priority>::from_fn(|_| LaneOptions::new(nz(8)));
    let resolved = pooled::Options::new(team, lanes)
      .with_batch(Priority::Batch, nz(1))
      .resolve(&Machine::with_cores(NonZeroUsize::MIN))
      .expect("options resolve");
    let (settled_tx, settled_rx) = mpsc::channel();
    let (entered_tx, entered_rx) = mpsc::channel();
    let counts = Arc::new(Mutex::new(Vec::new()));
    let build = ParkBuild {
      settled: Arc::new(Mutex::new(settled_rx)),
      counts: Arc::clone(&counts),
      entered: Mutex::new(entered_tx),
      total: Arc::new(AtomicUsize::new(0)),
    };
    let (team, producer) = pooled::tasks(StrictRuntime, resolved, Parts::new(build, (), ()))
      .await
      .expect("launch succeeds")
      .into_parts();
    let mut stubs = Vec::new();
    for id in 1..=2 {
      let (ticket, stub) = Ticket::new(id, Some(settled_tx.clone()));
      producer
        .reserve(Priority::Batch)
        .await
        .expect("reserve")
        .send(id, ticket)
        .expect("send");
      stubs.push(stub);
      entered_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("a member holds the item");
    }
    let report = team
      .shutdown(Shutdown::Abort(Grace::after(Duration::from_millis(300))))
      .await;
    assert_eq!(report.detached(), 0);
    for stub in &stubs {
      assert!(
        matches!(stub.outcome(), Some(Err(Unanswered::Stopped(_)))),
        "the grace's end settles what a member holds: {:?}",
        stub.outcome()
      );
    }
    // The aborts follow the report: wait for the two drops.
    let deadline = std::time::Instant::now() + LIMIT;
    while lock(&counts).len() < 2 {
      assert!(
        std::time::Instant::now() < deadline,
        "both members are dropped"
      );
      tokio::task::yield_now().await;
    }
    assert_eq!(*lock(&counts), [2, 2]);
    drop(producer);
  });
}

#[test]
#[ignore = "the strict lane's"]
#[cfg_attr(miri, ignore)]
fn no_handle_is_dropped_plainly() {
  struct SimpleWork {
    stall_gen0: bool,
  }

  impl AsyncWork for SimpleWork {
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
      let stall = self.stall_gen0;
      async move {
        if stall {
          pending::<()>().await;
        }
        for (at, &id) in turn.items().iter().enumerate() {
          let _ = turn.answer(at, id);
        }
        Ok(())
      }
    }
  }

  struct SimpleBuild {
    stall_first: bool,
  }

  impl AsyncBuild for SimpleBuild {
    type State = SimpleWork;
    type Error = &'static str;

    fn build(
      &self,
      member: Member,
    ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
      let stall_gen0 = self.stall_first && member.generation().is_first();
      async move { Ok(SimpleWork { stall_gen0 }) }
    }
  }

  run_strict_sync("no_handle_is_dropped_plainly", || {
    // Part 1: exercises supervisor spawn, member cancel, rebuild, normal serve, and blocking
    // finish teardown.
    {
      let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_time()
        .build()
        .expect("build runtime 1");
      rt.block_on(async {
        let team = TeamOptions::new(
          "strict-handles-1",
          Width::Fixed(nz(1)),
          Limit::After(Duration::from_secs(1)),
          Limit::Unlimited,
        )
        .with_sample_period(Duration::from_millis(200))
        .with_backoff(Duration::ZERO)
        .with_restart_limit(5);
        let lanes = fairlane::Options::<Priority>::from_fn(|_| LaneOptions::new(nz(8)));
        let resolved = pooled::Options::new(team, lanes)
          .with_batch(Priority::Batch, nz(1))
          .resolve(&Machine::with_cores(NonZeroUsize::MIN))
          .expect("resolve 1");

        let (team, producer) = pooled::tasks(
          StrictRuntime,
          resolved,
          Parts::new(SimpleBuild { stall_first: true }, (), ()),
        )
        .await
        .expect("launch 1")
        .into_parts();

        let (s1_tx, s1_rx) = mpsc::channel();
        let (ticket1, stub1) = Ticket::new(1, Some(s1_tx));
        producer
          .reserve(Priority::Batch)
          .await
          .expect("reserve 1")
          .send(1, ticket1)
          .expect("send 1");
        s1_rx
          .recv_timeout(Duration::from_secs(10))
          .expect("item 1 settled by cancel");
        stub1.assert_settled_once_not_dropped(1);

        let (s2_tx, s2_rx) = mpsc::channel();
        let (ticket2, stub2) = Ticket::new(2, Some(s2_tx));
        producer
          .reserve(Priority::Batch)
          .await
          .expect("reserve 2")
          .send(2, ticket2)
          .expect("send 2");
        s2_rx
          .recv_timeout(Duration::from_secs(10))
          .expect("item 2 answered by gen 1");
        assert_eq!(stub2.outcome(), Some(Ok(2)));

        drop(producer);
        let report = team
          .shutdown(Shutdown::Graceful(Deadline::unlimited()))
          .await;
        assert_eq!(report.detached(), 0);
      });
      rt.shutdown_timeout(LIMIT);
    }

    // Part 2: drops a runtime while a 2-member task team is live so `FramedDriver::drop` aborts
    // every live member task handle rather than dropping it plainly.
    {
      let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_time()
        .build()
        .expect("build runtime 2");
      let (_team, _producer) = rt.block_on(async {
        let team = TeamOptions::new(
          "strict-handles-2",
          Width::Fixed(nz(2)),
          Limit::Unlimited,
          Limit::Unlimited,
        );
        let lanes = fairlane::Options::<Priority>::from_fn(|_| LaneOptions::new(nz(8)));
        let resolved = pooled::Options::new(team, lanes)
          .resolve(&Machine::with_cores(NonZeroUsize::MIN))
          .expect("resolve 2");

        let (team, producer) = pooled::tasks::<_, _, Ticket, _, _, _>(
          StrictRuntime,
          resolved,
          Parts::new(SimpleBuild { stall_first: false }, (), ()),
        )
        .await
        .expect("launch 2")
        .into_parts();
        (team, producer)
      });
      rt.shutdown_timeout(LIMIT);
    }
  });
}

#[test]
#[ignore = "the strict lane's"]
#[cfg_attr(miri, ignore)]
fn a_teardown_with_an_item_whose_drop_panics() {
  struct PanicItem {
    id: u64,
    panic_on_drop: bool,
    panicked: Arc<AtomicUsize>,
    dropped_while_unwinding: Arc<AtomicUsize>,
  }

  impl Drop for PanicItem {
    fn drop(&mut self) {
      if std::thread::panicking() {
        self.dropped_while_unwinding.fetch_add(1, Ordering::SeqCst);
        return;
      }
      if self.panic_on_drop {
        self.panicked.fetch_add(1, Ordering::SeqCst);
        panic!("queued item {} panicked in Drop", self.id);
      }
    }
  }

  struct HoldFirstWork {
    entered_tx: Arc<Mutex<Option<mpsc::Sender<()>>>>,
  }

  impl AsyncWork for HoldFirstWork {
    type Item = PanicItem;
    type Output = Infallible;
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    fn work(
      &mut self,
      _stream: &mut (),
      _turn: &mut AsyncTurn<'_, Self>,
    ) -> impl Future<Output = Result<(), Fault<&'static str>>> + Send {
      let entered_tx = Arc::clone(&self.entered_tx);
      async move {
        if let Some(tx) = lock(&entered_tx).take() {
          let _ = tx.send(());
        }
        pending::<()>().await;
        Ok(())
      }
    }
  }

  struct HoldFirstBuild {
    entered_tx: Arc<Mutex<Option<mpsc::Sender<()>>>>,
  }

  impl AsyncBuild for HoldFirstBuild {
    type State = HoldFirstWork;
    type Error = &'static str;

    fn build(
      &self,
      _member: Member,
    ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
      let entered_tx = Arc::clone(&self.entered_tx);
      async move { Ok(HoldFirstWork { entered_tx }) }
    }
  }

  run_strict_sync("a_teardown_with_an_item_whose_drop_panics", || {
    let rt = tokio::runtime::Builder::new_multi_thread()
      .worker_threads(2)
      .enable_time()
      .build()
      .expect("build teardown runtime");

    let panicked = Arc::new(AtomicUsize::new(0));
    let dropped_while_unwinding = Arc::new(AtomicUsize::new(0));
    let (entered_tx, entered_rx) = mpsc::channel();
    let stubs = rt.block_on(async {
      let team = TeamOptions::new(
        "strict-teardown",
        Width::Fixed(nz(1)),
        Limit::Unlimited,
        Limit::Unlimited,
      )
      .with_sample_period(Duration::from_secs(60));
      let lanes = fairlane::Options::<Priority>::from_fn(|_| LaneOptions::new(nz(64)));
      let resolved = pooled::Options::new(team, lanes)
        .with_batch(Priority::Batch, nz(1))
        .resolve(&Machine::with_cores(NonZeroUsize::MIN))
        .expect("resolve teardown");

      let build = HoldFirstBuild {
        entered_tx: Arc::new(Mutex::new(Some(entered_tx))),
      };
      let (team, producer) = pooled::tasks(StrictRuntime, resolved, Parts::new(build, (), ()))
        .await
        .expect("launch teardown")
        .into_parts();

      // Park the sole member in its first turn so the 40 items stay queued in the channel.
      let (blocker_ticket, _blocker_stub) = Ticket::new(0, None);
      producer
        .reserve(Priority::Batch)
        .await
        .expect("reserve blocker")
        .send(
          PanicItem {
            id: 0,
            panic_on_drop: false,
            panicked: Arc::clone(&panicked),
            dropped_while_unwinding: Arc::clone(&dropped_while_unwinding),
          },
          blocker_ticket,
        )
        .expect("send blocker");
      entered_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("member parked on blocker item");

      let mut stubs = Vec::with_capacity(40);
      for id in 1..=40u64 {
        let (ticket, stub) = Ticket::new(id, None);
        producer
          .reserve(Priority::Batch)
          .await
          .expect("reserve queued item")
          .send(
            PanicItem {
              id,
              panic_on_drop: id == 20,
              panicked: Arc::clone(&panicked),
              dropped_while_unwinding: Arc::clone(&dropped_while_unwinding),
            },
            ticket,
          )
          .expect("send queued item");
        stubs.push((id, stub));
      }

      // Drop caller handles so the supervisor and member tasks own the last channel ends.
      drop(producer);
      drop(team);
      stubs
    });

    // Dropping the runtime drops the supervisor and member tasks with all 40 items queued.
    rt.shutdown_timeout(LIMIT);

    assert_eq!(
      panicked.load(Ordering::SeqCst),
      1,
      "the panicking queued item must have run its Drop during teardown"
    );
    assert_eq!(
      dropped_while_unwinding.load(Ordering::SeqCst),
      0,
      "a queued item's panicking Drop must be caught before unwinding teardown into sibling items"
    );
    for (id, stub) in stubs {
      assert_eq!(
        stub.outcome(),
        Some(Err(Unanswered::Dropped)),
        "queued item {id} must still settle as Dropped even when a queued item's Drop panicked"
      );
    }
  });
}

#[test]
#[ignore = "the strict lane's"]
#[cfg_attr(miri, ignore)]
fn a_crash_on_a_task_team() {
  struct PanicCloneOnce<D> {
    inner: D,
    clones: Arc<AtomicUsize>,
    panic_on: usize,
  }

  impl<D> PanicCloneOnce<D> {
    fn new(inner: D, panic_on: usize) -> Self {
      Self {
        inner,
        clones: Arc::new(AtomicUsize::new(0)),
        panic_on,
      }
    }
  }

  impl<D: Clone> Clone for PanicCloneOnce<D> {
    fn clone(&self) -> Self {
      let n = self.clones.fetch_add(1, Ordering::SeqCst) + 1;
      if n == self.panic_on {
        panic!("enlistment clone #{n} panicked");
      }
      Self {
        inner: self.inner.clone(),
        clones: Arc::clone(&self.clones),
        panic_on: self.panic_on,
      }
    }
  }

  impl<D: Downstream<u64, u64>> Downstream<u64, u64> for PanicCloneOnce<D> {
    fn poll_ready(
      &mut self,
      cx: &mut Context<'_>,
      parent: Parent<'_, u64>,
    ) -> Poll<Result<(), DownstreamClosed<()>>> {
      self.inner.poll_ready(cx, parent)
    }

    fn send(&mut self, parent: Parent<'_, u64>, output: u64) -> Result<(), DownstreamClosed<u64>> {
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

  struct AnswerWork {
    served_by: Arc<Mutex<Vec<u64>>>,
    generation: u64,
  }

  impl AsyncWork for AnswerWork {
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
      let served_by = Arc::clone(&self.served_by);
      let generation = self.generation;
      async move {
        lock(&served_by).push(generation);
        for (at, &id) in turn.items().iter().enumerate() {
          let _ = turn.answer(at, id);
        }
        Ok(())
      }
    }
  }

  struct AnswerBuild {
    served_by: Arc<Mutex<Vec<u64>>>,
  }

  impl AsyncBuild for AnswerBuild {
    type State = AnswerWork;
    type Error = &'static str;

    fn build(
      &self,
      member: Member,
    ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
      let served_by = Arc::clone(&self.served_by);
      let generation = member.generation().get();
      async move {
        Ok(AnswerWork {
          served_by,
          generation,
        })
      }
    }
  }

  run_strict_async("a_crash_on_a_task_team", 2, || async {
    let below = Below::new(8);
    let (observer, events_rx) = ChannelObserver::new();
    let served_by = Arc::new(Mutex::new(Vec::new()));
    let saw_crashed = Arc::new(AtomicBool::new(false));

    // Clone #1 is the flusher's first clone; clone #2 is member 0 gen 0's enlistment, which panics
    // once so gen 0 ends via `End::Crash` with no fence mark set.
    let downstream = PanicCloneOnce::new(below.edge(), 2);
    let team = TeamOptions::new(
      "strict-crash",
      Width::Fixed(nz(1)),
      Limit::Unlimited,
      Limit::Unlimited,
    )
    .with_sample_period(Duration::from_millis(200))
    .with_backoff(Duration::ZERO)
    .with_restart_limit(5);
    let lanes = fairlane::Options::<Priority>::from_fn(|_| LaneOptions::new(nz(8)));
    let resolved = pooled::Options::new(team, lanes)
      .with_batch(Priority::Batch, nz(1))
      .resolve(&Machine::with_cores(NonZeroUsize::MIN))
      .expect("resolve crash");

    let build = AnswerBuild {
      served_by: Arc::clone(&served_by),
    };
    let (team, producer) = pooled::tasks(
      StrictRuntime,
      resolved,
      Parts::new(build, downstream, observer),
    )
    .await
    .expect("launch crash")
    .into_parts();

    let (s1_tx, s1_rx) = mpsc::channel();
    let (ticket1, stub1) = Ticket::new(1, Some(s1_tx));
    producer
      .reserve(Priority::Batch)
      .await
      .expect("reserve 1")
      .send(1, ticket1)
      .expect("send 1");

    // Keep the team in `Running` while gen 0 crashes and gen 1 rebuilds to serve item 1.
    let served = s1_rx.recv_timeout(Duration::from_secs(5)).is_ok();
    drop(producer);
    let how = if served {
      Shutdown::Graceful(Deadline::unlimited())
    } else {
      Shutdown::Abort(resident::Grace::after(Duration::ZERO))
    };
    let report = team.shutdown(how).await;
    assert_eq!(report.detached(), 0);

    while let Ok(event) = events_rx.try_recv() {
      if let Event::Lost(report) = event
        && report.loss().kind() == LossKind::Crashed
        && report.loss().member().generation().is_first()
      {
        saw_crashed.store(true, Ordering::SeqCst);
      }
    }

    assert!(
      saw_crashed.load(Ordering::SeqCst),
      "task crash with no fence mark must report Event::Lost(Crashed)"
    );
    assert_eq!(
      stub1.outcome(),
      Some(Ok(1)),
      "rebuilt gen 1 must serve item 1; got {:?}",
      stub1.outcome()
    );
    assert_eq!(*lock(&served_by), vec![1]);
  });
}

#[test]
#[ignore = "the strict lane's"]
#[cfg_attr(miri, ignore)]
fn a_keyed_teams_handles_are_ended() {
  struct KeyedSimpleWork {
    stall_gen0: bool,
  }

  impl AsyncWork for KeyedSimpleWork {
    type Item = u64;
    type Output = Infallible;
    type Answer = u64;
    type Fault = &'static str;
    type Stream = u64;

    fn work(
      &mut self,
      stream: &mut u64,
      turn: &mut AsyncTurn<'_, Self>,
    ) -> impl Future<Output = Result<(), Fault<&'static str>>> + Send {
      let stall = self.stall_gen0;
      let item = turn.items()[0];
      *stream = stream.saturating_add(item);
      let sum = *stream;
      async move {
        if stall {
          pending::<()>().await;
        }
        let _ = turn.answer(0, sum);
        Ok(())
      }
    }
  }

  struct KeyedSimpleBuild {
    stall_first: bool,
  }

  impl AsyncBuild for KeyedSimpleBuild {
    type State = KeyedSimpleWork;
    type Error = &'static str;

    fn build(
      &self,
      member: Member,
    ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
      let stall_gen0 = self.stall_first && member.generation().is_first();
      async move { Ok(KeyedSimpleWork { stall_gen0 }) }
    }
  }

  run_strict_sync("a_keyed_teams_handles_are_ended", || {
    // Part 1: exercises supervisor spawn, keyed member cancel, rebuild, normal serve across a
    // keyed stream, and graceful finish teardown.
    {
      let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_time()
        .build()
        .expect("build runtime 1");
      rt.block_on(async {
        let team = TeamOptions::new(
          "strict-keyed-handles-1",
          Width::Fixed(nz(1)),
          Limit::After(Duration::from_secs(1)),
          Limit::Unlimited,
        )
        .with_sample_period(Duration::from_millis(200))
        .with_backoff(Duration::ZERO)
        .with_restart_limit(5);
        let depth = PerLane::<NonZeroUsize, Priority>::from_fn(|_| nz(8));
        let resolved = keyed::Options::new(team, depth)
          .resolve(&Machine::with_cores(NonZeroUsize::MIN))
          .expect("resolve 1");

        let (team, producer) = keyed::tasks::<_, _, Ticket, _, _, _, u64, u64, Movable, Pull>(
          StrictRuntime,
          resolved,
          Partitioner::new(),
          Parts::new(KeyedSimpleBuild { stall_first: true }, (), ()),
        )
        .await
        .expect("launch 1")
        .into_parts();

        let (s1_tx, s1_rx) = mpsc::channel();
        let (ticket1, stub1) = Ticket::new(1, Some(s1_tx));
        producer
          .reserve(&Address::new(10_u64).ending(), Priority::Batch)
          .await
          .expect("reserve 1")
          .send(1, ticket1)
          .expect("send 1");
        s1_rx
          .recv_timeout(Duration::from_secs(10))
          .expect("item 1 settled by cancel");
        stub1.assert_settled_once_not_dropped(1);

        let (s2_tx, s2_rx) = mpsc::channel();
        let (ticket2, stub2) = Ticket::new(2, Some(s2_tx));
        producer
          .reserve(&Address::new(20_u64), Priority::Batch)
          .await
          .expect("reserve 2")
          .send(2, ticket2)
          .expect("send 2");
        s2_rx
          .recv_timeout(Duration::from_secs(10))
          .expect("item 2 answered by gen 1");
        assert_eq!(stub2.outcome(), Some(Ok(2)));

        let (s3_tx, s3_rx) = mpsc::channel();
        let (ticket3, stub3) = Ticket::new(3, Some(s3_tx));
        producer
          .reserve(&Address::new(20_u64).ending(), Priority::Batch)
          .await
          .expect("reserve 3")
          .send(3, ticket3)
          .expect("send 3");
        s3_rx
          .recv_timeout(Duration::from_secs(10))
          .expect("item 3 answered by gen 1");
        assert_eq!(stub3.outcome(), Some(Ok(5)));

        drop(producer);
        let report = team
          .shutdown(Shutdown::Graceful(Deadline::unlimited()))
          .await;
        assert_eq!(report.detached(), 0);
      });
      rt.shutdown_timeout(LIMIT);
    }

    // Part 2: drops a runtime while a 2-member pinned keyed task team is live so
    // `FramedDriver::drop` aborts every live member task handle rather than dropping it plainly.
    {
      let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_time()
        .build()
        .expect("build runtime 2");
      let (_team, _producer) = rt.block_on(async {
        let team = TeamOptions::new(
          "strict-keyed-handles-2",
          Width::Fixed(nz(2)),
          Limit::Unlimited,
          Limit::Unlimited,
        );
        let depth = PerLane::<NonZeroUsize, Priority>::from_fn(|_| nz(8));
        let resolved = keyed::Options::new(team, depth)
          .resolve(&Machine::with_cores(NonZeroUsize::MIN))
          .expect("resolve 2");

        let (team, producer) = keyed::tasks::<_, _, Ticket, _, _, _, u64, u64, Pinned, Pull>(
          StrictRuntime,
          resolved,
          Partitioner::new().pinned(),
          Parts::new(KeyedSimpleBuild { stall_first: false }, (), ()),
        )
        .await
        .expect("launch 2")
        .into_parts();
        (team, producer)
      });
      rt.shutdown_timeout(LIMIT);
    }
  });
}

/// Over a runtime whose `abort` drops a parked future inside its own call, a pinned keyed task's
/// cancellation and fatal loss settle every claim once, drop every stream state once strictly
/// before its body, and tell the downstream one `ended` for each stream.
#[test]
#[ignore = "the strict lane's"]
#[cfg_attr(miri, ignore)]
fn a_cancelled_keyed_task_dropped_inside_its_abort_leaves_nothing() {
  #[derive(Debug, Clone, Copy, PartialEq, Eq)]
  enum DropEvent {
    Stream(u64, u64),
    Body(u64),
  }

  struct KeyedItem {
    id: u64,
    key: u64,
  }

  type DropLog = Arc<Mutex<Vec<DropEvent>>>;

  #[derive(Default)]
  struct TrackedStream {
    record: Option<(u64, u64, DropLog)>,
  }

  impl Drop for TrackedStream {
    fn drop(&mut self) {
      if let Some((generation, key, log)) = self.record.take() {
        lock(&log).push(DropEvent::Stream(generation, key));
      }
    }
  }

  #[derive(Clone)]
  struct RecordingDownstream {
    ended: Arc<Mutex<Vec<(u64, Fate)>>>,
  }

  impl Downstream<u64, (u64, u64)> for RecordingDownstream {
    fn poll_ready(
      &mut self,
      _cx: &mut Context<'_>,
      _parent: Parent<'_, u64>,
    ) -> Poll<Result<(), DownstreamClosed<()>>> {
      Poll::Ready(Ok(()))
    }

    fn send(
      &mut self,
      _parent: Parent<'_, u64>,
      _output: (u64, u64),
    ) -> Result<(), DownstreamClosed<(u64, u64)>> {
      Ok(())
    }

    fn settled(&mut self, _parent: Parent<'_, u64>, _fate: Fate) {}

    fn ended(&mut self, parent: Parent<'_, u64>, fate: Fate) {
      lock(&self.ended).push((*parent.origin(), fate));
    }

    fn poll_flush(&mut self, _cx: &mut Context<'_>) -> Poll<()> {
      Poll::Ready(())
    }
  }

  struct KeyedCancelBody {
    generation: u64,
    drop_log: Arc<Mutex<Vec<DropEvent>>>,
  }

  impl Drop for KeyedCancelBody {
    fn drop(&mut self) {
      lock(&self.drop_log).push(DropEvent::Body(self.generation));
    }
  }

  impl AsyncWork for KeyedCancelBody {
    type Item = KeyedItem;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = TrackedStream;

    async fn work(
      &mut self,
      stream: &mut Self::Stream,
      turn: &mut AsyncTurn<'_, Self>,
    ) -> Result<(), Fault<&'static str>> {
      let id = turn.items()[0].id;
      let key = turn.items()[0].key;
      if stream.record.is_none() {
        stream.record = Some((self.generation, key, Arc::clone(&self.drop_log)));
      }
      turn.emit(0, (id, 0)).await.expect("emit succeeds");
      match (self.generation, id) {
        (0, 10) => {
          turn.answer(0, id).expect("answer item 10");
          Ok(())
        }
        (0, 1) => {
          pending::<()>().await;
          Ok(())
        }
        (1, 2) => Err(Fault::Fatal("lose gen 1")),
        (2, 3) => {
          turn.answer(0, id).expect("answer item 3");
          Ok(())
        }
        other => panic!("unexpected (generation, id): {other:?}"),
      }
    }
  }

  struct KeyedCancelBuild {
    drop_log: Arc<Mutex<Vec<DropEvent>>>,
  }

  impl AsyncBuild for KeyedCancelBuild {
    type State = KeyedCancelBody;
    type Error = &'static str;

    async fn build(&self, member: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(KeyedCancelBody {
        generation: member.generation().get(),
        drop_log: Arc::clone(&self.drop_log),
      })
    }
  }

  fn wait_built(events_rx: &mpsc::Receiver<Event>, expected_gen: u64) {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
      let remaining = deadline
        .checked_duration_since(std::time::Instant::now())
        .unwrap_or_else(|| panic!("timed out waiting for gen {expected_gen} to build"));
      match events_rx.recv_timeout(remaining) {
        Ok(Event::Built(built)) if built.member().generation().get() == expected_gen => break,
        Ok(Event::OutOfService(stall)) => {
          panic!("task must not go OutOfService before gen {expected_gen}: {stall:?}");
        }
        Ok(Event::Died(death)) => {
          panic!("task must not kill the team before gen {expected_gen}: {death:?}");
        }
        Ok(_) => {}
        Err(_) => panic!("timed out waiting for gen {expected_gen} to build"),
      }
    }
  }

  fn assert_dropped_once_before(log: &[DropEvent], stream: DropEvent, body: DropEvent) {
    let stream_pos: Vec<usize> = log
      .iter()
      .enumerate()
      .filter_map(|(idx, &ev)| (ev == stream).then_some(idx))
      .collect();
    let body_pos: Vec<usize> = log
      .iter()
      .enumerate()
      .filter_map(|(idx, &ev)| (ev == body).then_some(idx))
      .collect();
    assert_eq!(
      stream_pos.len(),
      1,
      "stream {stream:?} must drop exactly once; log={log:?}"
    );
    assert_eq!(
      body_pos.len(),
      1,
      "body {body:?} must drop exactly once; log={log:?}"
    );
    assert!(
      stream_pos[0] < body_pos[0],
      "stream {stream:?} (at {}) must drop strictly before body {body:?} (at {}); log={log:?}",
      stream_pos[0],
      body_pos[0]
    );
  }

  let name = "a_cancelled_keyed_task_dropped_inside_its_abort_leaves_nothing";
  run_strict_async(name, 4, move || async move {
    INLINE_ABORTS.store(true, Ordering::SeqCst);
    let (observer, events_rx) = ChannelObserver::new();
    let drop_log = Arc::new(Mutex::new(Vec::new()));
    let ended = Arc::new(Mutex::new(Vec::new()));

    let team = TeamOptions::new(
      "strict-keyed-cancel",
      Width::Fixed(nz(1)),
      Limit::After(Duration::from_secs(1)),
      Limit::Unlimited,
    )
    .with_sample_period(Duration::from_millis(200))
    .with_backoff(Duration::ZERO)
    .with_restart_limit(5);
    let depth = PerLane::<NonZeroUsize, Priority>::from_fn(|_| nz(8));
    let resolved = keyed::Options::new(team, depth)
      .resolve(&Machine::with_cores(NonZeroUsize::MIN))
      .expect("options resolve");

    let (team, producer) = keyed::tasks::<_, _, Ticket, _, _, _, u64, u64, Pinned, Pull>(
      StrictRuntime,
      resolved,
      Partitioner::new().pinned(),
      Parts::new(
        KeyedCancelBuild {
          drop_log: Arc::clone(&drop_log),
        },
        RecordingDownstream {
          ended: Arc::clone(&ended),
        },
        observer,
      ),
    )
    .await
    .expect("launch succeeds")
    .into_parts();

    // Gen 0: complete item 10 on key 11 (non-ending) so its state rests on Gen 0's pinned shelf,
    // then stall item 1 on key 10 (non-ending) so the supervisor fences and aborts Gen 0 inline.
    let (s10_tx, s10_rx) = mpsc::channel();
    let (ticket10, stub10) = Ticket::new(10, Some(s10_tx));
    producer
      .reserve(&Address::new(11_u64), Priority::Batch)
      .await
      .expect("reserve 10")
      .send(KeyedItem { id: 10, key: 11 }, ticket10)
      .expect("send 10");
    s10_rx
      .recv_timeout(Duration::from_secs(10))
      .expect("item 10 answered by gen 0");
    stub10.assert_settled_once_not_dropped(10);
    assert_eq!(stub10.outcome(), Some(Ok(10)));

    let (s1_tx, s1_rx) = mpsc::channel();
    let (ticket1, stub1) = Ticket::new(1, Some(s1_tx));
    producer
      .reserve(&Address::new(10_u64), Priority::Batch)
      .await
      .expect("reserve 1")
      .send(KeyedItem { id: 1, key: 10 }, ticket1)
      .expect("send 1");
    s1_rx
      .recv_timeout(Duration::from_secs(10))
      .expect("item 1 settled on gen 0 stall");
    stub1.assert_settled_once_not_dropped(1);
    assert!(
      matches!(stub1.outcome(), Some(Err(Unanswered::Blamed(ref loss))) if loss.kind() == LossKind::Stalled),
      "expected Blamed(Stalled) for item 1, got {:?}",
      stub1.outcome()
    );

    wait_built(&events_rx, 1);
    assert!(
      INLINE_DROPS.load(Ordering::SeqCst) >= 1,
      "gen 0 must be dropped inline inside its abort"
    );

    // Gen 1: enter item 2 on key 20 (non-ending) and lose the member via Fault::Fatal, exercising
    // stream-before-body teardown on the normal loss path.
    let (s2_tx, s2_rx) = mpsc::channel();
    let (ticket2, stub2) = Ticket::new(2, Some(s2_tx));
    producer
      .reserve(&Address::new(20_u64), Priority::Batch)
      .await
      .expect("reserve 2")
      .send(KeyedItem { id: 2, key: 20 }, ticket2)
      .expect("send 2");
    s2_rx
      .recv_timeout(Duration::from_secs(10))
      .expect("item 2 settled on gen 1 fatal fault");
    stub2.assert_settled_once_not_dropped(2);
    assert!(
      matches!(
        stub2.outcome(),
        Some(Err(Unanswered::Displaced(Displacement::Lost(ref loss))))
          if loss.kind() == LossKind::Declared
      ),
      "expected Displaced(Lost(Declared)) for item 2, got {:?}",
      stub2.outcome()
    );

    wait_built(&events_rx, 2);

    // Gen 2: complete ending item 3 on key 30 cleanly.
    let (s3_tx, s3_rx) = mpsc::channel();
    let (ticket3, stub3) = Ticket::new(3, Some(s3_tx));
    producer
      .reserve(&Address::new(30_u64).ending(), Priority::Batch)
      .await
      .expect("reserve 3")
      .send(KeyedItem { id: 3, key: 30 }, ticket3)
      .expect("send 3");
    s3_rx
      .recv_timeout(Duration::from_secs(10))
      .expect("item 3 answered by gen 2");
    stub3.assert_settled_once_not_dropped(3);
    assert_eq!(stub3.outcome(), Some(Ok(3)));

    drop(producer);
    let report = team
      .shutdown(Shutdown::Graceful(Deadline::unlimited()))
      .await;
    assert_eq!(report.detached(), 0);

    let drops = lock(&drop_log).clone();
    assert_dropped_once_before(&drops, DropEvent::Stream(0, 11), DropEvent::Body(0));
    assert_dropped_once_before(&drops, DropEvent::Stream(0, 10), DropEvent::Body(0));
    assert_dropped_once_before(&drops, DropEvent::Stream(1, 20), DropEvent::Body(1));
    assert_dropped_once_before(&drops, DropEvent::Stream(2, 30), DropEvent::Body(2));

    let ended_events = lock(&ended).clone();
    let fates_for = |origin: u64| -> Vec<Fate> {
      ended_events
        .iter()
        .filter_map(|&(o, fate)| (o == origin).then_some(fate))
        .collect()
    };
    assert_eq!(
      ended_events.len(),
      4,
      "expected one ended per stream (4 total), got {ended_events:?}"
    );
    let f11 = fates_for(10);
    assert_eq!(f11.len(), 1, "stream 11 must hear one ended: {f11:?}");
    assert!(
      matches!(f11[0], Fate::GivenUp(OutcomeKind::Displaced)),
      "stream 11 fate: {f11:?}"
    );
    let f10 = fates_for(1);
    assert_eq!(f10.len(), 1, "stream 10 must hear one ended: {f10:?}");
    assert!(
      matches!(f10[0], Fate::GivenUp(OutcomeKind::Blamed)),
      "stream 10 fate: {f10:?}"
    );
    let f20 = fates_for(2);
    assert_eq!(f20.len(), 1, "stream 20 must hear one ended: {f20:?}");
    assert!(
      matches!(f20[0], Fate::GivenUp(OutcomeKind::Displaced)),
      "stream 20 fate: {f20:?}"
    );
    let f30 = fates_for(3);
    assert_eq!(f30, vec![Fate::Whole], "stream 30 must end Whole: {f30:?}");
  });
}

#[test]
#[ignore = "the strict lane's"]
#[cfg_attr(miri, ignore)]
fn a_cancelled_pipelined_task_leaves_nothing() {
  cancelled_pipelined_task_leaves_nothing("a_cancelled_pipelined_task_leaves_nothing", false);
}

#[test]
#[ignore = "the strict lane's"]
#[cfg_attr(miri, ignore)]
fn a_cancelled_pipelined_task_dropped_inside_its_abort_leaves_nothing() {
  cancelled_pipelined_task_leaves_nothing(
    "a_cancelled_pipelined_task_dropped_inside_its_abort_leaves_nothing",
    true,
  );
}

fn cancelled_pipelined_task_leaves_nothing(name: &'static str, inline: bool) {
  #[derive(Clone, Default)]
  struct AsyncGate(Arc<Mutex<(bool, Vec<core::task::Waker>)>>);

  impl AsyncGate {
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
      core::future::poll_fn(move |cx| {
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

  struct OpenAsyncOnDrop(Option<AsyncGate>);

  impl Drop for OpenAsyncOnDrop {
    fn drop(&mut self) {
      if let Some(gate) = self.0.take() {
        gate.open();
      }
    }
  }

  struct FixedPlacer;

  impl Placer<u64> for FixedPlacer {
    fn place(&self, key: &u64, members: &Members<'_>) -> Option<MemberIndex> {
      let idx = match *key {
        10 | 20 => 0,
        30 => 1,
        _ => return None,
      };
      members.iter().nth(idx)
    }
  }

  struct StrictItem {
    id: u64,
    key: u64,
    panic_on_drop: bool,
    drops: Arc<Mutex<Vec<u64>>>,
  }

  impl Drop for StrictItem {
    fn drop(&mut self) {
      lock(&self.drops).push(self.id);
      if self.panic_on_drop {
        panic!("item {} drop panic", self.id);
      }
    }
  }

  struct StrictPrepared {
    id: u64,
    panic_on_drop: bool,
    drops: Arc<Mutex<Vec<u64>>>,
  }

  impl Drop for StrictPrepared {
    fn drop(&mut self) {
      lock(&self.drops).push(self.id);
      if self.panic_on_drop {
        panic!("prepared {} drop panic", self.id);
      }
    }
  }

  type DropLog = Arc<Mutex<Vec<u64>>>;

  #[derive(Default)]
  struct StrictStream {
    record: Option<(u64, bool, DropLog)>,
  }

  impl Drop for StrictStream {
    fn drop(&mut self) {
      if let Some((key, panic_on_drop, drops)) = self.record.take() {
        lock(&drops).push(key);
        if panic_on_drop {
          panic!("stream {key} state drop panic");
        }
      }
    }
  }

  #[derive(Clone)]
  struct RecordingDownstream {
    ended: Arc<Mutex<Vec<(u64, Fate)>>>,
  }

  impl Downstream<u64, (u64, u64)> for RecordingDownstream {
    fn poll_ready(
      &mut self,
      _cx: &mut Context<'_>,
      _parent: Parent<'_, u64>,
    ) -> Poll<Result<(), DownstreamClosed<()>>> {
      Poll::Ready(Ok(()))
    }

    fn send(
      &mut self,
      _parent: Parent<'_, u64>,
      _output: (u64, u64),
    ) -> Result<(), DownstreamClosed<(u64, u64)>> {
      Ok(())
    }

    fn settled(&mut self, _parent: Parent<'_, u64>, _fate: Fate) {}

    fn ended(&mut self, parent: Parent<'_, u64>, fate: Fate) {
      lock(&self.ended).push((*parent.origin(), fate));
    }

    fn poll_flush(&mut self, _cx: &mut Context<'_>) -> Poll<()> {
      Poll::Ready(())
    }
  }

  struct FutureDropMark(Arc<AtomicUsize>);

  impl Drop for FutureDropMark {
    fn drop(&mut self) {
      self.0.fetch_add(1, Ordering::SeqCst);
    }
  }

  struct PipelinedCancelBody {
    member: Member,
    panic_on_drop: bool,
    body_drops: Arc<Mutex<Vec<Member>>>,
    prep_drops: Arc<Mutex<Vec<u64>>>,
    stream_drops: Arc<Mutex<Vec<u64>>>,
    prep20_future_drops: Arc<AtomicUsize>,
    in_adv12_tx: Arc<Mutex<Option<mpsc::Sender<()>>>>,
    in_adv30_tx: Arc<Mutex<Option<mpsc::Sender<()>>>>,
    in_prep20_tx: Arc<Mutex<Option<mpsc::Sender<Member>>>>,
    m1_gate: AsyncGate,
  }

  impl Drop for PipelinedCancelBody {
    fn drop(&mut self) {
      lock(&self.body_drops).push(self.member);
      if self.panic_on_drop {
        panic!("body gen {} drop panic", self.member.generation().get());
      }
    }
  }

  impl AsyncPipelined for PipelinedCancelBody {
    type Item = StrictItem;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = StrictStream;
    type Prepared = StrictPrepared;

    fn prepare(
      &mut self,
      item: &Self::Item,
    ) -> impl Future<Output = Result<Self::Prepared, Fault<Self::Fault>>> + Send {
      let id = item.id;
      let member = self.member;
      let prep_drops = Arc::clone(&self.prep_drops);
      let in_prep20_tx = Arc::clone(&self.in_prep20_tx);
      let prep20_future_drops = Arc::clone(&self.prep20_future_drops);
      async move {
        if id == 20 {
          let _mark = FutureDropMark(prep20_future_drops);
          if let Some(tx) = lock(&in_prep20_tx).take() {
            let _ = tx.send(member);
          }
          pending::<()>().await;
        }
        Ok(StrictPrepared {
          id,
          panic_on_drop: id == 12,
          drops: prep_drops,
        })
      }
    }

    fn advance(
      &mut self,
      stream: &mut Self::Stream,
      prepared: Result<Self::Prepared, Self::Fault>,
      turn: &mut pipelined::AsyncTurn<'_, Self>,
    ) -> impl Future<Output = Result<(), Fault<Self::Fault>>> + Send {
      let id = turn.item().id;
      let key = turn.item().key;
      if stream.record.is_none() {
        stream.record = Some((key, key == 10, Arc::clone(&self.stream_drops)));
      }
      let in_adv12_tx = Arc::clone(&self.in_adv12_tx);
      let in_adv30_tx = Arc::clone(&self.in_adv30_tx);
      let m1_gate = self.m1_gate.clone();
      async move {
        let prepared = prepared.expect("prepare returned Ok");
        match id {
          12 => {
            if let Some(tx) = lock(&in_adv12_tx).take() {
              let _ = tx.send(());
            }
            pending::<()>().await;
            drop(prepared);
          }
          30 => {
            if let Some(tx) = lock(&in_adv30_tx).take() {
              let _ = tx.send(());
            }
            m1_gate.wait().await;
            let _ = turn.answer(prepared.id);
          }
          _ => {
            let _ = turn.answer(prepared.id);
          }
        }
        Ok(())
      }
    }
  }

  struct PipelinedCancelBuild {
    body_drops: Arc<Mutex<Vec<Member>>>,
    prep_drops: Arc<Mutex<Vec<u64>>>,
    stream_drops: Arc<Mutex<Vec<u64>>>,
    prep20_future_drops: Arc<AtomicUsize>,
    in_adv12_tx: Arc<Mutex<Option<mpsc::Sender<()>>>>,
    in_adv30_tx: Arc<Mutex<Option<mpsc::Sender<()>>>>,
    in_prep20_tx: Arc<Mutex<Option<mpsc::Sender<Member>>>>,
    m1_gate: AsyncGate,
  }

  impl AsyncBuild for PipelinedCancelBuild {
    type State = PipelinedCancelBody;
    type Error = &'static str;

    fn build(
      &self,
      member: Member,
    ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
      let panic_on_drop = member.index().to_string() == "0" && member.generation().is_first();
      let body = PipelinedCancelBody {
        member,
        panic_on_drop,
        body_drops: Arc::clone(&self.body_drops),
        prep_drops: Arc::clone(&self.prep_drops),
        stream_drops: Arc::clone(&self.stream_drops),
        prep20_future_drops: Arc::clone(&self.prep20_future_drops),
        in_adv12_tx: Arc::clone(&self.in_adv12_tx),
        in_adv30_tx: Arc::clone(&self.in_adv30_tx),
        in_prep20_tx: Arc::clone(&self.in_prep20_tx),
        m1_gate: self.m1_gate.clone(),
      };
      async move { Ok(body) }
    }
  }

  fn wait_built(
    events_rx: &mpsc::Receiver<Event>,
    observed: &mut Vec<Event>,
    index: &str,
    expected_gen: u64,
  ) {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
      let remaining = deadline
        .checked_duration_since(std::time::Instant::now())
        .unwrap_or_else(|| {
          panic!("timed out waiting for member {index} gen {expected_gen} to build")
        });
      match events_rx.recv_timeout(remaining) {
        Ok(event) => {
          let matched = matches!(
            &event,
            Event::Built(built)
              if built.member().index().to_string() == index
                && built.member().generation().get() == expected_gen
          );
          let bad = matches!(&event, Event::OutOfService(_) | Event::Died(_));
          observed.push(event);
          if bad {
            panic!("unexpected stall/death before gen {expected_gen}: {observed:?}");
          }
          if matched {
            break;
          }
        }
        Err(_) => panic!("timed out waiting for member {index} gen {expected_gen} to build"),
      }
    }
  }

  run_strict_sync(name, move || {
    INLINE_ABORTS.store(inline, Ordering::SeqCst);
    let item_drops = Arc::new(Mutex::new(Vec::new()));
    let prep_drops = Arc::new(Mutex::new(Vec::new()));
    let stream_drops = Arc::new(Mutex::new(Vec::new()));
    let body_drops = Arc::new(Mutex::new(Vec::new()));
    let prep20_future_drops = Arc::new(AtomicUsize::new(0));
    let ended = Arc::new(Mutex::new(Vec::new()));
    let (observer, events_rx) = ChannelObserver::new();
    let mut observed = Vec::new();
    let (in_adv12_tx, in_adv12_rx) = mpsc::channel();
    let (in_adv30_tx, in_adv30_rx) = mpsc::channel();
    let (in_prep20_tx, in_prep20_rx) = mpsc::channel();
    let m1_gate = AsyncGate::default();
    let mut m1_guard = OpenAsyncOnDrop(Some(m1_gate.clone()));

    let rt = tokio::runtime::Builder::new_multi_thread()
      .worker_threads(4)
      .enable_time()
      .build()
      .expect("build strict tokio runtime");

    let (stub12, stub13, stub14, stub15, stub20, stub30, prep20_member) = rt.block_on(async {
      let team = TeamOptions::new(
        "strict-pipelined-cancel",
        Width::Fixed(nz(2)),
        Limit::After(Duration::from_secs(1)),
        Limit::Unlimited,
      )
      .with_sample_period(Duration::from_millis(200))
      .with_backoff(Duration::ZERO)
      .with_restart_limit(5);
      let depth = PerLane::<NonZeroUsize, Priority>::from_fn(|_| nz(8));
      let resolved = pipelined::Options::new(team, depth)
        .with_window(Some(nz(4)))
        .resolve(&Machine::with_cores(NonZeroUsize::MIN))
        .expect("options resolve");

      let (team, producer) =
        pipelined::tasks::<_, _, Ticket, _, _, _, u64, u64, Movable, FixedPlacer>(
          StrictRuntime,
          resolved,
          Partitioner::new().with_placer(FixedPlacer),
          Parts::new(
            PipelinedCancelBuild {
              body_drops: Arc::clone(&body_drops),
              prep_drops: Arc::clone(&prep_drops),
              stream_drops: Arc::clone(&stream_drops),
              prep20_future_drops: Arc::clone(&prep20_future_drops),
              in_adv12_tx: Arc::new(Mutex::new(Some(in_adv12_tx))),
              in_adv30_tx: Arc::new(Mutex::new(Some(in_adv30_tx))),
              in_prep20_tx: Arc::new(Mutex::new(Some(in_prep20_tx))),
              m1_gate: m1_gate.clone(),
            },
            RecordingDownstream {
              ended: Arc::clone(&ended),
            },
            observer,
          ),
        )
        .await
        .expect("pipelined tasks launch succeeds")
        .into_parts();

      // Phase 1: member 0 gen 0 parks inside advance(12) on stream 10 while member 1 prepares
      // items 13, 14, and 15 into stream 10's window.
      let (s12_tx, s12_rx) = mpsc::channel();
      let (t12, stub12) = Ticket::new(12, Some(s12_tx));
      producer
        .reserve(&Address::new(10_u64), Priority::Batch)
        .await
        .expect("reserve 12")
        .send(
          StrictItem {
            id: 12,
            key: 10,
            panic_on_drop: true,
            drops: Arc::clone(&item_drops),
          },
          t12,
        )
        .expect("send 12");
      in_adv12_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("member 0 gen 0 entered advance(12)");

      let (s13_tx, s13_rx) = mpsc::channel();
      let (t13, stub13) = Ticket::new(13, Some(s13_tx));
      producer
        .reserve(&Address::new(10_u64), Priority::Batch)
        .await
        .expect("reserve 13")
        .send(
          StrictItem {
            id: 13,
            key: 10,
            panic_on_drop: false,
            drops: Arc::clone(&item_drops),
          },
          t13,
        )
        .expect("send 13");

      let (s14_tx, s14_rx) = mpsc::channel();
      let (t14, stub14) = Ticket::new(14, Some(s14_tx));
      producer
        .reserve(&Address::new(10_u64), Priority::Batch)
        .await
        .expect("reserve 14")
        .send(
          StrictItem {
            id: 14,
            key: 10,
            panic_on_drop: false,
            drops: Arc::clone(&item_drops),
          },
          t14,
        )
        .expect("send 14");

      let (s15_tx, s15_rx) = mpsc::channel();
      let (t15, stub15) = Ticket::new(15, Some(s15_tx));
      producer
        .reserve(&Address::new(10_u64).ending(), Priority::Batch)
        .await
        .expect("reserve 15")
        .send(
          StrictItem {
            id: 15,
            key: 10,
            panic_on_drop: false,
            drops: Arc::clone(&item_drops),
          },
          t15,
        )
        .expect("send 15");

      // Wait until items 13..=15 are prepared in stream 10's window before gen 0 stalls.
      let prep_deadline = std::time::Instant::now() + Duration::from_secs(5);
      while team.snapshot().prepared() < 3 {
        assert!(
          std::time::Instant::now() < prep_deadline,
          "timed out waiting for 13..=15 to be prepared"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
      }

      for (id, rx) in [(12, s12_rx), (13, s13_rx), (14, s14_rx), (15, s15_rx)] {
        rx.recv_timeout(Duration::from_secs(10))
          .unwrap_or_else(|_| panic!("item {id} settled on gen 0 stall"));
      }
      wait_built(&events_rx, &mut observed, "0", 1);
      if inline {
        assert!(
          INLINE_DROPS.load(Ordering::SeqCst) >= 1,
          "gen 0 must be dropped inline inside its abort"
        );
      }

      // Phase 2: hold member 1 briefly in advance(30) so member 0 gen 1 takes prepare(20) on
      // stream 20, then release member 1 immediately so only member 0 gen 1 stalls and cancels.
      let (s30_tx, s30_rx) = mpsc::channel();
      let (t30, stub30) = Ticket::new(30, Some(s30_tx));
      producer
        .reserve(&Address::new(30_u64).ending(), Priority::Batch)
        .await
        .expect("reserve 30")
        .send(
          StrictItem {
            id: 30,
            key: 30,
            panic_on_drop: false,
            drops: Arc::clone(&item_drops),
          },
          t30,
        )
        .expect("send 30");
      in_adv30_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("member 1 entered advance(30)");

      let (s20_tx, s20_rx) = mpsc::channel();
      let (t20, stub20) = Ticket::new(20, Some(s20_tx));
      producer
        .reserve(&Address::new(20_u64).ending(), Priority::Batch)
        .await
        .expect("reserve 20")
        .send(
          StrictItem {
            id: 20,
            key: 20,
            panic_on_drop: false,
            drops: Arc::clone(&item_drops),
          },
          t20,
        )
        .expect("send 20");
      let prep20_member = in_prep20_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("member 0 gen 1 entered prepare(20)");

      if let Some(gate) = m1_guard.0.take() {
        gate.open();
      }
      s30_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("item 30 answered by member 1");
      s20_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("item 20 settled on gen 1 stall");
      wait_built(&events_rx, &mut observed, "0", 2);
      if inline {
        assert!(
          INLINE_DROPS.load(Ordering::SeqCst) >= 2,
          "gen 1 must also be dropped inline inside its abort"
        );
      }

      drop(producer);
      let report = team
        .shutdown(Shutdown::Graceful(Deadline::unlimited()))
        .await;
      assert_eq!(report.detached(), 0);
      (
        stub12,
        stub13,
        stub14,
        stub15,
        stub20,
        stub30,
        prep20_member,
      )
    });

    rt.shutdown_timeout(LIMIT);
    while let Ok(event) = events_rx.try_recv() {
      observed.push(event);
    }

    assert_eq!(prep20_member.index().to_string(), "0");
    assert_eq!(prep20_member.generation().get(), 1);

    // Every claim settled once, never Dropped.
    stub12.assert_settled_once_not_dropped(12);
    assert!(
      matches!(
        stub12.outcome(),
        Some(Err(Unanswered::Blamed(ref loss))) if loss.kind() == LossKind::Stalled
      ),
      "item 12 must read Blamed(Stalled), got {:?}",
      stub12.outcome()
    );
    for (id, stub) in [(13, &stub13), (14, &stub14), (15, &stub15)] {
      stub.assert_settled_once_not_dropped(id);
      assert!(
        matches!(
          stub.outcome(),
          Some(Err(Unanswered::Displaced(Displacement::Lost(_))))
        ),
        "item {id} must read Displaced(Lost), got {:?}",
        stub.outcome()
      );
    }
    stub20.assert_settled_once_not_dropped(20);
    assert!(
      matches!(
        stub20.outcome(),
        Some(Err(Unanswered::Blamed(ref loss))) if loss.kind() == LossKind::Stalled
      ),
      "item 20 must read Blamed(Stalled), got {:?}",
      stub20.outcome()
    );
    stub30.assert_settled_once_not_dropped(30);
    assert_eq!(stub30.outcome(), Some(Ok(30)));

    // Every value is let go once.
    let count_u64 = |list: &[u64], id: u64| list.iter().filter(|&&x| x == id).count();
    let items = lock(&item_drops).clone();
    for id in [12, 13, 14, 15, 20, 30] {
      assert_eq!(
        count_u64(&items, id),
        1,
        "item {id} must drop once; drops={items:?}"
      );
    }
    let preps = lock(&prep_drops).clone();
    for id in [12, 13, 14, 15, 30] {
      assert_eq!(
        count_u64(&preps, id),
        1,
        "prepared {id} must drop once; drops={preps:?}"
      );
    }
    assert_eq!(
      prep20_future_drops.load(Ordering::SeqCst),
      1,
      "cancelled prepare(20) future must drop once"
    );
    let streams = lock(&stream_drops).clone();
    assert_eq!(
      count_u64(&streams, 10),
      1,
      "stream 10 state must drop once; drops={streams:?}"
    );
    assert_eq!(
      count_u64(&streams, 30),
      1,
      "stream 30 state must drop once; drops={streams:?}"
    );
    let bodies = lock(&body_drops).clone();
    for (idx, gen_num) in [("0", 0), ("0", 1), ("0", 2), ("1", 0)] {
      let count = bodies
        .iter()
        .filter(|m| m.index().to_string() == idx && m.generation().get() == gen_num)
        .count();
      assert_eq!(
        count, 1,
        "member {idx} gen {gen_num} body must drop once; bodies={bodies:?}"
      );
    }

    // Observer hears exactly two Drop panics for member 0 gen 0: stream 10's state and body gen 0.
    // Item 12's drop and prepared 12's drop are told to nobody.
    let drop_panics: Vec<String> = observed
      .iter()
      .filter_map(|event| match event {
        Event::CallbackPanicked(p) if p.call() == CallbackKind::Drop => {
          Some(p.reason().as_str().to_owned())
        }
        _ => None,
      })
      .collect();
    assert_eq!(
      drop_panics,
      vec![
        "stream 10 state drop panic".to_owned(),
        "body gen 0 drop panic".to_owned(),
      ],
      "observer must hear only the stream state's and body's Drop panics: {drop_panics:?}"
    );

    // Exactly one `ended` for each stream.
    let ended_events = lock(&ended).clone();
    let stream_fates = |stream: u64| -> Vec<Fate> {
      ended_events
        .iter()
        .filter_map(|&(origin, fate)| {
          let belongs = match stream {
            10 => (12..=15).contains(&origin),
            20 => origin == 20,
            30 => origin == 30,
            _ => false,
          };
          belongs.then_some(fate)
        })
        .collect()
    };
    assert_eq!(
      ended_events.len(),
      3,
      "expected one ended per stream (3 total), got {ended_events:?}"
    );
    assert_eq!(
      stream_fates(10),
      vec![Fate::GivenUp(OutcomeKind::Blamed)],
      "stream 10 ended fate"
    );
    assert_eq!(
      stream_fates(20),
      vec![Fate::GivenUp(OutcomeKind::Blamed)],
      "stream 20 ended fate"
    );
    assert_eq!(stream_fates(30), vec![Fate::Whole], "stream 30 ended fate");
  });
}
