//! A runtime whose timers panic where a law says so.

use core::{
  cell::Cell,
  future::Future,
  pin::Pin,
  task::{Context, Poll},
  time::Duration,
};

use agnostic_lite::{
  LocalRuntimeLite, RuntimeLite,
  time::{AsyncLocalSleep, AsyncLocalSleepExt},
  tokio::TokioRuntime,
};
use tokio::time::Instant;

std::thread_local! {
  /// How many of this thread's next resets of a timer panic, and of its next calls that make one.
  static FAULTS: Cell<(u32, u32)> = const { Cell::new((0, 0)) };
  /// How many of this thread's next polls of a timer panic.
  static POLLS: Cell<u32> = const { Cell::new(0) };
  /// How many timers this thread asked for, one that panicked among them.
  static ASKED: Cell<u32> = const { Cell::new(0) };
}

/// From now on, on this thread, the next `resets` resets of a timer panic, and the next `makes`
/// calls that make one.
pub(crate) fn fail(resets: u32, makes: u32) {
  FAULTS.set((resets, makes));
}

/// From now on, on this thread, the next `polls` polls of a timer panic.
pub(crate) fn fail_polls(polls: u32) {
  POLLS.set(polls);
}

/// How many timers this thread asked for so far.
pub(crate) fn asked() -> u32 {
  ASKED.get()
}

/// tokio's timer, whose calls panic where [`fail`] or [`fail_polls`] says so.
pub(crate) struct FaultySleep(Pin<Box<tokio::time::Sleep>>);

impl Future for FaultySleep {
  type Output = Instant;

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    if let Some(left) = POLLS.get().checked_sub(1) {
      POLLS.set(left);
      panic!("a timer whose poll panics");
    }
    let deadline = self.0.deadline();
    self.0.as_mut().poll(cx).map(|()| deadline)
  }
}

impl AsyncLocalSleep for FaultySleep {
  type Instant = Instant;

  fn reset(mut self: Pin<&mut Self>, deadline: Self::Instant) {
    let (resets, makes) = FAULTS.get();
    if let Some(left) = resets.checked_sub(1) {
      FAULTS.set((left, makes));
      panic!("a timer whose reset panics");
    }
    self.0.as_mut().reset(deadline);
  }
}

impl AsyncLocalSleepExt for FaultySleep {
  fn sleep_local(after: Duration) -> Self {
    Self::sleep_local_until(Instant::now() + after)
  }

  fn sleep_local_until(deadline: Self::Instant) -> Self {
    ASKED.set(ASKED.get() + 1);
    let (resets, makes) = FAULTS.get();
    if let Some(left) = makes.checked_sub(1) {
      FAULTS.set((resets, left));
      panic!("a timer that cannot be made");
    }
    Self(Box::pin(tokio::time::sleep_until(deadline)))
  }
}

/// tokio's runtime, over [`FaultySleep`].
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct FaultyTimers;

impl LocalRuntimeLite for FaultyTimers {
  type LocalSpawner = <TokioRuntime as LocalRuntimeLite>::LocalSpawner;
  type BlockingSpawner = <TokioRuntime as LocalRuntimeLite>::BlockingSpawner;
  type Instant = Instant;
  type LocalInterval = <TokioRuntime as LocalRuntimeLite>::LocalInterval;
  type LocalSleep = FaultySleep;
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
    "faulty-timers"
  }

  fn fqname() -> &'static str {
    "faulty-timers"
  }

  fn block_on<F: Future>(f: F) -> F::Output {
    TokioRuntime::block_on(f)
  }

  fn interval_local(interval: Duration) -> Self::LocalInterval {
    TokioRuntime::interval_local(interval)
  }

  fn interval_local_at(start: Self::Instant, period: Duration) -> Self::LocalInterval {
    TokioRuntime::interval_local_at(start, period)
  }

  fn sleep_local(duration: Duration) -> Self::LocalSleep {
    FaultySleep::sleep_local(duration)
  }

  fn sleep_local_until(instant: Self::Instant) -> Self::LocalSleep {
    FaultySleep::sleep_local_until(instant)
  }

  fn delay_local<F: Future>(duration: Duration, fut: F) -> Self::LocalDelay<F> {
    TokioRuntime::delay_local(duration, fut)
  }

  fn delay_local_at<F: Future>(deadline: Self::Instant, fut: F) -> Self::LocalDelay<F> {
    TokioRuntime::delay_local_at(deadline, fut)
  }

  fn timeout_local<F: Future>(duration: Duration, future: F) -> Self::LocalTimeout<F> {
    TokioRuntime::timeout_local(duration, future)
  }

  fn timeout_local_at<F: Future>(deadline: Self::Instant, future: F) -> Self::LocalTimeout<F> {
    TokioRuntime::timeout_local_at(deadline, future)
  }
}

impl RuntimeLite for FaultyTimers {
  type Spawner = <TokioRuntime as RuntimeLite>::Spawner;
  type AfterSpawner = <TokioRuntime as RuntimeLite>::AfterSpawner;
  type Interval = <TokioRuntime as RuntimeLite>::Interval;
  type Sleep = FaultySleep;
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
    TokioRuntime::interval(interval)
  }

  fn interval_at(start: Self::Instant, period: Duration) -> Self::Interval {
    TokioRuntime::interval_at(start, period)
  }

  fn sleep(duration: Duration) -> Self::Sleep {
    FaultySleep::sleep_local(duration)
  }

  fn sleep_until(instant: Self::Instant) -> Self::Sleep {
    FaultySleep::sleep_local_until(instant)
  }

  fn delay<F: Future + Send>(duration: Duration, fut: F) -> Self::Delay<F> {
    TokioRuntime::delay(duration, fut)
  }

  fn delay_at<F: Future + Send>(deadline: Self::Instant, fut: F) -> Self::Delay<F> {
    TokioRuntime::delay_at(deadline, fut)
  }

  fn timeout<F: Future + Send>(duration: Duration, fut: F) -> Self::Timeout<F> {
    TokioRuntime::timeout(duration, fut)
  }

  fn timeout_at<F: Future + Send>(deadline: Self::Instant, future: F) -> Self::Timeout<F> {
    TokioRuntime::timeout_at(deadline, future)
  }
}
