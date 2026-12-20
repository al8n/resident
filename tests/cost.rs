//! Timing measurement for a pooled team of one resident thread at batch 1 and batch 32.
//!
//! Runs with `harness = false` and exits immediately under Miri. Allocation counting awaits a
//! dedicated test allocator decision; this target measures per-item latency only.

#![forbid(unsafe_code)]

#[cfg(not(miri))]
mod run {
  use core::{
    convert::Infallible,
    num::NonZeroUsize,
    task::{Context, Poll},
    time::Duration,
  };
  use std::{
    sync::{
      Arc, Condvar, Mutex,
      atomic::{AtomicUsize, Ordering},
    },
    time::Instant,
  };

  use agnostic_lite::tokio::TokioRuntime;
  use resident::{
    Build, Claim, Deadline, Downstream, DownstreamClosed, Event, Fault, Fingerprint, Limit,
    Machine, Member, Observer, Outcome, Parent, Parts, Priority, Shutdown, Staffed, TeamOptions,
    Turn, Unanswered, Unbuilt, Width, Work,
    fairlane::{self, LaneOptions},
    pooled,
  };

  const WARMUP: usize = 256;
  const ITEMS: usize = 1_000;

  fn nz(n: usize) -> NonZeroUsize {
    NonZeroUsize::new(n).expect("non-zero count")
  }

  #[derive(Clone, Copy)]
  struct CostItem {
    id: u64,
    poison: bool,
    fingerprint: Option<Fingerprint>,
  }

  struct Tracker {
    answered: AtomicUsize,
    blamed: AtomicUsize,
    target: AtomicUsize,
    done: (Mutex<bool>, Condvar),
  }

  impl Tracker {
    fn new() -> Arc<Self> {
      Arc::new(Self {
        answered: AtomicUsize::new(0),
        blamed: AtomicUsize::new(0),
        target: AtomicUsize::new(usize::MAX),
        done: (Mutex::new(false), Condvar::new()),
      })
    }

    fn reset(&self, target: usize) {
      self.answered.store(0, Ordering::SeqCst);
      self.blamed.store(0, Ordering::SeqCst);
      self.target.store(target, Ordering::SeqCst);
      *self.done.0.lock().unwrap_or_else(|e| e.into_inner()) = false;
    }

    fn wait(&self) {
      let (mutex, cv) = &self.done;
      let mut ready = mutex.lock().unwrap_or_else(|e| e.into_inner());
      while !*ready {
        ready = cv.wait(ready).unwrap_or_else(|e| e.into_inner());
      }
    }

    fn signal(&self) {
      let (mutex, cv) = &self.done;
      *mutex.lock().unwrap_or_else(|e| e.into_inner()) = true;
      cv.notify_all();
    }
  }

  struct CostClaim {
    id: u64,
    tracker: Arc<Tracker>,
  }

  impl Claim for CostClaim {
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
      match outcome {
        Outcome::Answered(_) => {
          let done = self.tracker.answered.fetch_add(1, Ordering::SeqCst) + 1;
          if done >= self.tracker.target.load(Ordering::SeqCst) {
            self.tracker.signal();
          }
        }
        Outcome::Unanswered(Unanswered::Blamed(_)) => {
          let blamed = self.tracker.blamed.fetch_add(1, Ordering::SeqCst) + 1;
          if blamed >= self.tracker.target.load(Ordering::SeqCst) {
            self.tracker.signal();
          }
        }
        Outcome::Unanswered(other) => {
          panic!(
            "unexpected unanswered outcome for item {}: {other:?}",
            self.id
          );
        }
      }
    }
  }

  struct CostWork;

  impl Work for CostWork {
    type Item = CostItem;
    type Output = Infallible;
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    fn work(
      &mut self,
      _stream: &mut (),
      items: &[CostItem],
      turn: &mut Turn<'_, Infallible, u64>,
    ) -> Result<(), Fault<&'static str>> {
      for (at, item) in items.iter().enumerate() {
        if item.poison {
          panic!("blamed fingerprint seed");
        }
        let _ = turn.answer(at, item.id);
      }
      Ok(())
    }

    fn fingerprint(item: &CostItem) -> Option<Fingerprint> {
      item.fingerprint
    }
  }

  struct CostBuild;

  impl Build for CostBuild {
    type State = CostWork;
    type Error = &'static str;

    fn build(&self, _member: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(CostWork)
    }
  }

  struct NoopObserver;

  impl Observer for NoopObserver {
    fn observe(&self, _event: &Event) {}
  }

  /// A 256-byte downstream value to measure clone/move cost across member cells.
  #[derive(Clone)]
  struct WideDownstream {
    _bytes: [u8; 256],
  }

  impl WideDownstream {
    const fn new() -> Self {
      Self { _bytes: [0u8; 256] }
    }
  }

  impl Downstream<u64, Infallible> for WideDownstream {
    fn poll_ready(
      &mut self,
      _cx: &mut Context<'_>,
      _parent: Parent<'_, u64>,
    ) -> Poll<Result<(), fairlane::Closed>> {
      Poll::Ready(Ok(()))
    }

    fn send(
      &mut self,
      _parent: Parent<'_, u64>,
      output: Infallible,
    ) -> Result<(), DownstreamClosed<Infallible>> {
      match output {}
    }
  }

  async fn measure_case<D>(label: &str, downstream: D, blame_one: bool)
  where
    D: Downstream<u64, Infallible>,
  {
    let team = TeamOptions::new(
      "cost",
      Width::Fixed(nz(1)),
      Limit::Unlimited,
      Limit::Unlimited,
    )
    .with_sample_period(Duration::from_millis(50));
    let lanes = fairlane::Options::<Priority>::from_fn(|_| LaneOptions::new(nz(128)));
    let resolved = pooled::Options::new(team, lanes)
      .with_batch(Priority::Batch, nz(32))
      .with_batch_ceiling(Priority::Batch, nz(32))
      .resolve(&Machine::with_cores(NonZeroUsize::MIN))
      .expect("options resolve");

    let Staffed { team, producer } = pooled::threads(
      TokioRuntime,
      resolved,
      Parts::new(CostBuild, downstream, NoopObserver),
    )
    .await
    .expect("launch succeeds");

    let tracker = Tracker::new();

    if blame_one {
      tracker.reset(1);
      let permit = producer.reserve(Priority::Batch).await.expect("reserve");
      permit
        .send(
          CostItem {
            id: 0,
            poison: true,
            fingerprint: Some(Fingerprint::new([0xAA; 32])),
          },
          CostClaim {
            id: 0,
            tracker: Arc::clone(&tracker),
          },
        )
        .expect("send poison");
      tracker.wait();
      assert_eq!(tracker.blamed.load(Ordering::SeqCst), 1);
    }

    let fp = blame_one.then(|| Fingerprint::new([0x55; 32]));

    // Warm up at batch 32.
    tracker.reset(WARMUP);
    for id in 1..=(WARMUP as u64) {
      let permit = producer.reserve(Priority::Batch).await.expect("reserve");
      permit
        .send(
          CostItem {
            id,
            poison: false,
            fingerprint: fp,
          },
          CostClaim {
            id,
            tracker: Arc::clone(&tracker),
          },
        )
        .expect("send warmup");
    }
    tracker.wait();

    // Measure 1,000 items at batch 1 and at batch 32.
    for batch in [1usize, 32usize] {
      producer
        .live()
        .set_batch(Priority::Batch, nz(batch))
        .expect("set live batch");
      tracker.reset(ITEMS);
      let start = Instant::now();
      for id in 1..=(ITEMS as u64) {
        let permit = producer.reserve(Priority::Batch).await.expect("reserve");
        permit
          .send(
            CostItem {
              id,
              poison: false,
              fingerprint: fp,
            },
            CostClaim {
              id,
              tracker: Arc::clone(&tracker),
            },
          )
          .expect("send item");
      }
      tracker.wait();
      let elapsed = start.elapsed();
      assert_eq!(tracker.answered.load(Ordering::SeqCst), ITEMS);
      let ns_per_item = elapsed.as_nanos() / (ITEMS as u128);
      println!(
        "cost [{label}] batch={batch}: {ns_per_item} ns/item ({ITEMS} items in {elapsed:?})"
      );
    }

    drop(producer);
    let report = team
      .shutdown(Shutdown::Graceful(Deadline::unlimited()))
      .await;
    assert_eq!(report.detached(), 0);
  }

  pub fn main() {
    let rt = tokio::runtime::Builder::new_multi_thread()
      .worker_threads(2)
      .enable_time()
      .build()
      .expect("build tokio runtime");
    rt.block_on(async {
      measure_case("D=()", (), false).await;
      measure_case("D=256B", WideDownstream::new(), false).await;
      measure_case("D=()+1-blamed", (), true).await;
    });
  }
}

fn main() {
  #[cfg(not(miri))]
  run::main();
}
