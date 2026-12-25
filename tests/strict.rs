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
  AsyncBuild, AsyncTurn, AsyncWork, Deadline, Displacement, Downstream, DownstreamClosed, Event,
  Fate, Fault, Grace, Limit, LossKind, Machine, Member, OutcomeKind, Parent, Parts, Priority,
  Shutdown, Staffed, TeamOptions, Unanswered, Unbuilt, Width,
  fairlane::{self, LaneOptions, PerLane},
  keyed::{self, Address, Movable, Partitioner, Pinned, Pull},
  pooled,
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

    let Staffed { team, producer } =
      pooled::tasks(StrictRuntime, resolved, Parts::new(build, (), observer))
        .await
        .expect("launch succeeds");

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
    let Staffed { team, producer } =
      pooled::tasks(StrictRuntime, resolved, Parts::new(build, (), ()))
        .await
        .expect("launch succeeds");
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

        let Staffed { team, producer } = pooled::tasks(
          StrictRuntime,
          resolved,
          Parts::new(SimpleBuild { stall_first: true }, (), ()),
        )
        .await
        .expect("launch 1");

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

        let Staffed { team, producer } = pooled::tasks::<_, _, Ticket, _, _, _>(
          StrictRuntime,
          resolved,
          Parts::new(SimpleBuild { stall_first: false }, (), ()),
        )
        .await
        .expect("launch 2");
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
      let Staffed { team, producer } =
        pooled::tasks(StrictRuntime, resolved, Parts::new(build, (), ()))
          .await
          .expect("launch teardown");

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
    let Staffed { team, producer } = pooled::tasks(
      StrictRuntime,
      resolved,
      Parts::new(build, downstream, observer),
    )
    .await
    .expect("launch crash");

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

        let Staffed { team, producer } =
          keyed::tasks::<_, _, Ticket, _, _, _, u64, u64, Movable, Pull>(
            StrictRuntime,
            resolved,
            Partitioner::new(),
            Parts::new(KeyedSimpleBuild { stall_first: true }, (), ()),
          )
          .await
          .expect("launch 1");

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

        let Staffed { team, producer } =
          keyed::tasks::<_, _, Ticket, _, _, _, u64, u64, Pinned, Pull>(
            StrictRuntime,
            resolved,
            Partitioner::new().pinned(),
            Parts::new(KeyedSimpleBuild { stall_first: false }, (), ()),
          )
          .await
          .expect("launch 2");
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

  #[derive(Default)]
  struct TrackedStream {
    record: Option<(u64, u64, Arc<Mutex<Vec<DropEvent>>>)>,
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

    let Staffed { team, producer } = keyed::tasks::<_, _, Ticket, _, _, _, u64, u64, Pinned, Pull>(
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
    .expect("launch succeeds");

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
