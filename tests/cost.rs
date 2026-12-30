//! Allocation-count laws and gated release timings for pooled, keyed, and pipelined teams.
//!
//! Runs with `harness = false` and exits immediately under Miri. Every ordinary `cargo test` run
//! checks the allocation-count laws on the hot paths. Pass `--times` or set `RESIDENT_COST_TIMES`
//! to run and print the nine-round median timing rows.

#[cfg(not(miri))]
mod run {
  use core::{
    cell::Cell,
    convert::Infallible,
    future::{Future, ready},
    num::NonZeroUsize,
    task::{Context, Poll},
    time::Duration,
  };
  use std::{
    alloc::{GlobalAlloc, Layout, System},
    sync::{
      Arc, Barrier, Condvar, Mutex,
      atomic::{AtomicUsize, Ordering},
    },
    time::Instant,
  };

  use agnostic_lite::tokio::TokioRuntime;
  use resident::{
    Activity, AsyncBuild, AsyncPipelined, Build, Claim, Deadline, Downstream, DownstreamClosed,
    Event, Fault, Fingerprint, Limit, Machine, Member, Observer, Outcome, Parent, Parts, Pipelined,
    Priority, Shutdown, Team, TeamOptions, Turn, Unanswered, Unbuilt, Width, Work,
    fairlane::{self, LaneOptions, PerLane},
    keyed::{self, Address, Movable, Partitioner, Pull},
    pipelined, pooled,
  };

  const ROUNDS: usize = 9;
  const MEMBER_ITEMS: usize = 512;
  const KEYED_BACKLOG_ITEMS: usize = 256;
  const PIPELINED_ITEMS: usize = 256;
  const PRODUCER_ITEMS: usize = 512;
  const NEW_STREAMS: usize = 1_000;
  const FAN_STREAMS: usize = 64;
  const FAN_PER_PRODUCER: usize = 128;

  std::thread_local! {
    static ALLOCS: Cell<u64> = const { Cell::new(0) };
    static BYTES: Cell<u64> = const { Cell::new(0) };
  }

  struct Counting;

  fn bump(size: usize) {
    let _ = ALLOCS.try_with(|count| count.set(count.get() + 1));
    let _ = BYTES.try_with(|count| count.set(count.get() + size as u64));
  }

  // SAFETY: every allocation method forwards directly to `System` with the caller's arguments.
  unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
      bump(layout.size());
      // SAFETY: upheld by the `GlobalAlloc::alloc` caller contract.
      unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
      bump(layout.size());
      // SAFETY: upheld by the `GlobalAlloc::alloc_zeroed` caller contract.
      unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
      // SAFETY: upheld by the `GlobalAlloc::dealloc` caller contract.
      unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
      bump(new_size);
      // SAFETY: upheld by the `GlobalAlloc::realloc` caller contract.
      unsafe { System.realloc(ptr, layout, new_size) }
    }
  }

  #[global_allocator]
  static COUNTING: Counting = Counting;

  #[derive(Clone, Copy, Debug, PartialEq, Eq)]
  struct AllocMark {
    allocs: u64,
    bytes: u64,
  }

  impl AllocMark {
    fn now() -> Self {
      Self {
        allocs: ALLOCS.with(Cell::get),
        bytes: BYTES.with(Cell::get),
      }
    }

    fn since(self, before: Self) -> (u64, u64) {
      (self.allocs - before.allocs, self.bytes - before.bytes)
    }
  }

  /// Allocations made by `std::sync` primitives on their first use on this system.
  ///
  /// Futex-backed systems allocate nothing; systems with heap-backed OS locks allocate once per
  /// `Mutex` on first lock and once per `Condvar` on first use.
  #[derive(Clone, Copy, Debug)]
  struct SystemLockAllocs {
    mutex_allocs: u64,
    mutex_bytes: u64,
    condvar_allocs: u64,
    condvar_bytes: u64,
  }

  impl SystemLockAllocs {
    fn measure() -> Self {
      let (mutex_allocs, mutex_bytes) = {
        let lock = Mutex::new(());
        let before = AllocMark::now();
        drop(lock.lock());
        AllocMark::now().since(before)
      };
      let (condvar_allocs, condvar_bytes) = {
        let cvar = Condvar::new();
        let before = AllocMark::now();
        cvar.notify_one();
        AllocMark::now().since(before)
      };
      Self {
        mutex_allocs,
        mutex_bytes,
        condvar_allocs,
        condvar_bytes,
      }
    }

    /// Extra allocations and bytes paid by `mutexes` freshly locked `std::sync::Mutex`es and
    /// `condvars` freshly used `std::sync::Condvar`s.
    const fn overhead(self, mutexes: u64, condvars: u64) -> (u64, u64) {
      (
        mutexes * self.mutex_allocs + condvars * self.condvar_allocs,
        mutexes * self.mutex_bytes + condvars * self.condvar_bytes,
      )
    }
  }

  fn nz(n: usize) -> NonZeroUsize {
    NonZeroUsize::new(n).expect("non-zero count")
  }

  fn runtime(workers: usize) -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
      .worker_threads(workers)
      .enable_time()
      .build()
      .expect("tokio runtime")
  }

  fn wait_idle(team: &Team) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
      let snap = team.snapshot();
      if let Some(member) = snap.members().first()
        && member.activity() == Activity::Idle
        && member.since() >= Duration::from_millis(5)
      {
        return;
      }
      std::thread::sleep(Duration::from_millis(2));
    }
    panic!("member did not settle into Activity::Idle within timeout");
  }

  fn median_u128(mut samples: Vec<u128>) -> (u128, u128, u128) {
    assert!(!samples.is_empty(), "samples must not be empty");
    samples.sort_unstable();
    let min = samples[0];
    let med = samples[samples.len() / 2];
    let max = samples[samples.len() - 1];
    (med, min, max)
  }

  struct Gate {
    state: Mutex<(bool, bool)>,
    changed: Condvar,
    settled: AtomicUsize,
    blamed: AtomicUsize,
    target: AtomicUsize,
    done: (Mutex<bool>, Condvar),
    marks: Mutex<Vec<(AllocMark, AllocMark, usize)>>,
  }

  impl Gate {
    fn new() -> Arc<Self> {
      Arc::new(Self {
        state: Mutex::new((false, false)),
        changed: Condvar::new(),
        settled: AtomicUsize::new(0),
        blamed: AtomicUsize::new(0),
        target: AtomicUsize::new(usize::MAX),
        done: (Mutex::new(false), Condvar::new()),
        marks: Mutex::new(Vec::new()),
      })
    }

    fn reset_round(&self, target: usize) {
      {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.0 = false;
        state.1 = false;
      }
      self.settled.store(0, Ordering::SeqCst);
      self.blamed.store(0, Ordering::SeqCst);
      self.target.store(target, Ordering::SeqCst);
      *self.done.0.lock().unwrap_or_else(|e| e.into_inner()) = false;
    }

    fn enter_and_wait(&self) {
      let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
      state.0 = true;
      self.changed.notify_all();
      while !state.1 {
        state = self.changed.wait(state).unwrap_or_else(|e| e.into_inner());
      }
    }

    fn wait_entered(&self) {
      let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
      while !state.0 {
        state = self.changed.wait(state).unwrap_or_else(|e| e.into_inner());
      }
    }

    fn open(&self) {
      let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
      state.1 = true;
      self.changed.notify_all();
    }

    fn note_settled(&self) {
      let done = self.settled.fetch_add(1, Ordering::SeqCst) + 1;
      if done >= self.target.load(Ordering::SeqCst) {
        let mut ready = self.done.0.lock().unwrap_or_else(|e| e.into_inner());
        *ready = true;
        self.done.1.notify_all();
      }
    }

    fn note_blamed(&self) {
      let blamed = self.blamed.fetch_add(1, Ordering::SeqCst) + 1;
      if blamed >= self.target.load(Ordering::SeqCst) {
        let mut ready = self.done.0.lock().unwrap_or_else(|e| e.into_inner());
        *ready = true;
        self.done.1.notify_all();
      }
    }

    fn wait_done(&self) {
      let mut ready = self.done.0.lock().unwrap_or_else(|e| e.into_inner());
      while !*ready {
        ready = self.done.1.wait(ready).unwrap_or_else(|e| e.into_inner());
      }
    }
  }

  #[derive(Clone, Copy)]
  struct CostItem {
    id: u64,
    hold: bool,
    poison: bool,
    fingerprint: Option<Fingerprint>,
  }

  impl CostItem {
    const fn plain(id: u64) -> Self {
      Self {
        id,
        hold: false,
        poison: false,
        fingerprint: None,
      }
    }

    const fn with_hold(mut self, hold: bool) -> Self {
      self.hold = hold;
      self
    }

    const fn with_fingerprint(mut self, fp: Option<Fingerprint>) -> Self {
      self.fingerprint = fp;
      self
    }
  }

  struct CostClaim {
    id: u64,
    gate: Arc<Gate>,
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
        Outcome::Answered(_) => self.gate.note_settled(),
        Outcome::Unanswered(Unanswered::Blamed(_)) => self.gate.note_blamed(),
        Outcome::Unanswered(other) => {
          panic!(
            "unexpected unanswered outcome for item {}: {other:?}",
            self.id
          );
        }
        other => {
          panic!("unexpected outcome for item {}: {other:?}", self.id);
        }
      }
    }
  }

  struct WatchClaim {
    id: u64,
    gate: Arc<Gate>,
    settled_at: Option<Arc<Mutex<Option<Instant>>>>,
  }

  impl Claim for WatchClaim {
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
      if let Some(slot) = self.settled_at {
        *slot.lock().unwrap_or_else(|e| e.into_inner()) = Some(Instant::now());
      }
      match outcome {
        Outcome::Answered(_) => self.gate.note_settled(),
        other => panic!("unexpected outcome for item {}: {other:?}", self.id),
      }
    }
  }

  struct SmallClaim(Arc<Gate>);

  impl Claim for SmallClaim {
    type Answer = ();
    type Fault = &'static str;
    type Origin = u64;

    fn origin(&self) -> u64 {
      7
    }

    fn is_withdrawn(&self) -> bool {
      false
    }

    fn settle(self, outcome: Outcome<(), &'static str>) {
      match outcome {
        Outcome::Answered(()) => self.0.note_settled(),
        other => panic!("unexpected outcome: {other:?}"),
      }
    }
  }

  struct SmallWork {
    gate: Arc<Gate>,
  }

  impl Work for SmallWork {
    type Item = u64;
    type Output = Infallible;
    type Answer = ();
    type Fault = &'static str;
    type Stream = ();

    fn work(
      &mut self,
      _stream: &mut (),
      turn: &mut Turn<'_, Self>,
    ) -> Result<(), Fault<&'static str>> {
      let items = turn.items();
      if items.contains(&0) {
        self.gate.enter_and_wait();
      }
      let len = items.len();
      for at in 0..len {
        let _ = turn.answer(at, ());
      }
      Ok(())
    }
  }

  struct SmallBuild(Arc<Gate>);

  impl Build for SmallBuild {
    type State = SmallWork;
    type Error = &'static str;

    fn build(&self, _member: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(SmallWork {
        gate: Arc::clone(&self.0),
      })
    }
  }

  struct CostWork {
    gate: Arc<Gate>,
    record_marks: bool,
    marks: Vec<(AllocMark, AllocMark, usize)>,
  }

  impl Drop for CostWork {
    fn drop(&mut self) {
      if self.record_marks {
        self
          .gate
          .marks
          .lock()
          .unwrap_or_else(|e| e.into_inner())
          .append(&mut self.marks);
      }
    }
  }

  impl Work for CostWork {
    type Item = CostItem;
    type Output = Infallible;
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    fn work(
      &mut self,
      _stream: &mut (),
      turn: &mut Turn<'_, Self>,
    ) -> Result<(), Fault<&'static str>> {
      let begins = AllocMark::now();
      let items = turn.items();
      let hold = items.iter().any(|item| item.hold);
      if hold {
        self.gate.enter_and_wait();
      }
      let len = items.len();
      for at in 0..len {
        let item = turn.items()[at];
        if item.poison {
          panic!("blamed fingerprint seed");
        }
        let _ = turn.answer(at, item.id);
      }
      if self.record_marks {
        self.marks.push((begins, AllocMark::now(), len));
      }
      Ok(())
    }

    fn fingerprint(item: &CostItem) -> Option<Fingerprint> {
      item.fingerprint
    }
  }

  struct CostBuild {
    gate: Arc<Gate>,
    record_marks: bool,
  }

  impl Build for CostBuild {
    type State = CostWork;
    type Error = &'static str;

    fn build(&self, _member: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(CostWork {
        gate: Arc::clone(&self.gate),
        record_marks: self.record_marks,
        marks: if self.record_marks {
          Vec::with_capacity(1024)
        } else {
          Vec::new()
        },
      })
    }
  }

  struct CostPipelined {
    gate: Arc<Gate>,
    record_marks: bool,
    marks: Vec<(AllocMark, AllocMark, usize)>,
  }

  impl Drop for CostPipelined {
    fn drop(&mut self) {
      if self.record_marks {
        self
          .gate
          .marks
          .lock()
          .unwrap_or_else(|e| e.into_inner())
          .append(&mut self.marks);
      }
    }
  }

  impl Pipelined for CostPipelined {
    type Item = CostItem;
    type Output = Infallible;
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();
    type Prepared = u64;

    fn prepare(&mut self, item: &CostItem) -> Result<u64, Fault<&'static str>> {
      let begins = AllocMark::now();
      if item.hold {
        self.gate.enter_and_wait();
      }
      if self.record_marks {
        self.marks.push((begins, AllocMark::now(), 0));
      }
      Ok(item.id)
    }

    fn advance(
      &mut self,
      _stream: &mut (),
      prepared: Result<u64, &'static str>,
      turn: &mut pipelined::Turn<'_, Self>,
    ) -> Result<(), Fault<&'static str>> {
      let begins = AllocMark::now();
      let answer = prepared.unwrap_or(turn.item().id);
      let _ = turn.answer(answer);
      if self.record_marks {
        self.marks.push((begins, AllocMark::now(), 1));
      }
      Ok(())
    }

    fn fingerprint(item: &CostItem) -> Option<Fingerprint> {
      item.fingerprint
    }
  }

  struct CostPipelinedBuild {
    gate: Arc<Gate>,
    record_marks: bool,
  }

  impl Build for CostPipelinedBuild {
    type State = CostPipelined;
    type Error = &'static str;

    fn build(&self, _member: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(CostPipelined {
        gate: Arc::clone(&self.gate),
        record_marks: self.record_marks,
        marks: if self.record_marks {
          Vec::with_capacity(1024)
        } else {
          Vec::new()
        },
      })
    }
  }

  struct AsyncGate {
    entered: tokio::sync::Notify,
    open: tokio::sync::Notify,
    entered_flag: std::sync::atomic::AtomicBool,
    open_flag: std::sync::atomic::AtomicBool,
  }

  impl AsyncGate {
    fn new() -> Arc<Self> {
      Arc::new(Self {
        entered: tokio::sync::Notify::new(),
        open: tokio::sync::Notify::new(),
        entered_flag: std::sync::atomic::AtomicBool::new(false),
        open_flag: std::sync::atomic::AtomicBool::new(false),
      })
    }

    fn reset(&self) {
      self.entered_flag.store(false, Ordering::SeqCst);
      self.open_flag.store(false, Ordering::SeqCst);
    }

    async fn enter_and_wait(&self) {
      self.entered_flag.store(true, Ordering::SeqCst);
      self.entered.notify_waiters();
      while !self.open_flag.load(Ordering::SeqCst) {
        self.open.notified().await;
      }
    }

    async fn wait_entered(&self) {
      while !self.entered_flag.load(Ordering::SeqCst) {
        self.entered.notified().await;
      }
    }

    fn open(&self) {
      self.open_flag.store(true, Ordering::SeqCst);
      self.open.notify_waiters();
    }
  }

  struct CostAsyncPipelined {
    gate: Arc<AsyncGate>,
  }

  impl AsyncPipelined for CostAsyncPipelined {
    type Item = CostItem;
    type Output = Infallible;
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();
    type Prepared = u64;

    fn prepare(
      &mut self,
      item: &CostItem,
    ) -> impl Future<Output = Result<u64, Fault<&'static str>>> + Send {
      let id = item.id;
      let hold = item.hold;
      let gate = Arc::clone(&self.gate);
      async move {
        if hold {
          gate.enter_and_wait().await;
        }
        Ok(id)
      }
    }

    fn advance(
      &mut self,
      _stream: &mut (),
      prepared: Result<u64, &'static str>,
      turn: &mut pipelined::AsyncTurn<'_, Self>,
    ) -> impl Future<Output = Result<(), Fault<&'static str>>> + Send {
      let answer = prepared.unwrap_or(turn.item().id);
      let _ = turn.answer(answer);
      ready(Ok(()))
    }

    fn fingerprint(item: &CostItem) -> Option<Fingerprint> {
      item.fingerprint
    }
  }

  struct CostAsyncPipelinedBuild {
    gate: Arc<AsyncGate>,
  }

  impl AsyncBuild for CostAsyncPipelinedBuild {
    type State = CostAsyncPipelined;
    type Error = &'static str;

    fn build(
      &self,
      _member: Member,
    ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
      let gate = Arc::clone(&self.gate);
      ready(Ok(CostAsyncPipelined { gate }))
    }
  }

  struct NoopObserver;

  impl Observer for NoopObserver {
    fn observe(&self, _event: &Event) {}
  }

  /// A 256-byte downstream value to measure clone and move cost across member cells.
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
    ) -> Poll<Result<(), DownstreamClosed<()>>> {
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

  // ── ALLOCATION-COUNT LAWS ─────────────────────────────────────────────────────────────────

  fn law_open_streams_allocates_nothing() {
    let gate = Gate::new();
    gate.reset_round(NEW_STREAMS);
    runtime(2).block_on(async {
      let team = TeamOptions::new(
        "cost",
        Width::Fixed(nz(1)),
        Limit::Unlimited,
        Limit::Unlimited,
      )
      .with_sample_period(Duration::from_millis(50));
      let options =
        keyed::Options::new(team, PerLane::<NonZeroUsize, Priority>::from_fn(|_| nz(8)))
          .resolve(&Machine::with_cores(NonZeroUsize::MIN))
          .expect("options resolve");
      let parts = Parts::new(
        CostBuild {
          gate: Arc::clone(&gate),
          record_marks: false,
        },
        (),
        NoopObserver,
      );
      let (team, producer) = keyed::threads::<_, _, CostClaim, _, _, _, u64, u64, Movable, Pull>(
        TokioRuntime,
        options,
        Partitioner::new(),
        parts,
      )
      .await
      .expect("keyed team")
      .into_parts();

      for key in 0..NEW_STREAMS as u64 {
        let permit = producer
          .reserve(&Address::new(key), Priority::Batch)
          .await
          .expect("room");
        permit
          .send(
            CostItem::plain(key).with_hold(key == 0),
            CostClaim {
              id: key,
              gate: Arc::clone(&gate),
            },
          )
          .map_err(|_| ())
          .expect("sent");
        if key == 0 {
          gate.wait_entered();
        }
      }

      let before = AllocMark::now();
      let open = producer.open_streams();
      let (allocs, bytes) = AllocMark::now().since(before);
      assert_eq!(open, NEW_STREAMS);
      assert_eq!(allocs, 0, "open_streams allocates nothing");
      assert_eq!(bytes, 0, "open_streams allocates zero bytes");

      gate.open();
      gate.wait_done();
      drop(producer);
      let _ = team
        .shutdown(Shutdown::Graceful(Deadline::unlimited()))
        .await;
    });
  }

  fn law_pooled_send_and_turn_allocations() {
    let mut failures = Vec::new();
    let fp = Fingerprint::new([0x55; 32]);
    for with_fp in [false, true] {
      let item_fp = with_fp.then_some(fp);
      for batch in [1usize, 8, 32] {
        if let Err(err) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
          let gate = Gate::new();
          let total = 1 + 4 * batch;
          gate.reset_round(total);
          runtime(2).block_on(async {
            let team = TeamOptions::new(
              "cost",
              Width::Fixed(nz(1)),
              Limit::Unlimited,
              Limit::Unlimited,
            )
            .with_sample_period(Duration::from_millis(50));
            let lanes = fairlane::Options::<Priority>::from_fn(|_| LaneOptions::new(nz(256)));
            let options = pooled::Options::new(team, lanes)
              .with_batch(Priority::Batch, nz(batch))
              .with_batch_ceiling(Priority::Batch, nz(batch))
              .resolve(&Machine::with_cores(NonZeroUsize::MIN))
              .expect("options resolve");
            let parts = Parts::new(
              CostBuild {
                gate: Arc::clone(&gate),
                record_marks: true,
              },
              (),
              NoopObserver,
            );
            let (team, producer) =
              pooled::threads::<_, _, CostClaim, _, _, _>(TokioRuntime, options, parts)
                .await
                .expect("pooled team")
                .into_parts();

            for item in 0..total as u64 {
              let before = AllocMark::now();
              let permit = producer.reserve(Priority::Batch).await.expect("room");
              permit
                .send(
                  CostItem::plain(item)
                    .with_hold(item == 0)
                    .with_fingerprint(item_fp),
                  CostClaim {
                    id: item,
                    gate: Arc::clone(&gate),
                  },
                )
                .map_err(|_| ())
                .expect("sent");
              let (allocs, bytes) = AllocMark::now().since(before);
              if item == 0 {
                gate.wait_entered();
              } else {
                assert_eq!(allocs, 0, "pooled send allocates nothing (batch={batch})");
                assert_eq!(bytes, 0, "pooled send allocates zero bytes (batch={batch})");
              }
            }

            gate.open();
            gate.wait_done();
            drop(producer);
            let _ = team
              .shutdown(Shutdown::Graceful(Deadline::unlimited()))
              .await;
          });

          let marks = gate.marks.lock().unwrap_or_else(|e| e.into_inner());
          let steady: Vec<(u64, u64)> = marks
            .windows(2)
            .skip(1)
            .filter(|pair| pair[0].2 == batch && pair[1].2 == batch)
            .map(|pair| {
              let (whole, _) = pair[1].0.since(pair[0].0);
              let (inside, _) = pair[0].1.since(pair[0].0);
              (whole, inside)
            })
            .collect();
          assert!(
            !steady.is_empty(),
            "pooled with_fp={with_fp} batch={batch}: expected steady-state turns"
          );
          // Steady-state turn: 3 allocations per turn, plus 1 boxed fingerprint per item when set.
          let expected_whole = if with_fp { 3 + batch as u64 } else { 3 };
          // Skip the first full batch when `with_fp` is set, since `prints` grows on its first push.
          let check_slice = if with_fp && steady.len() > 1 {
            &steady[1..]
          } else {
            &steady[..]
          };
          for &(whole, inside) in check_slice {
            assert_eq!(
              inside, 0,
              "pooled with_fp={with_fp} batch={batch}: work body allocates nothing"
            );
            assert_eq!(
              whole, expected_whole,
              "pooled with_fp={with_fp} batch={batch}: turn allocations (all: {steady:?})"
            );
          }
        })) {
          failures.push(format!(
            "with_fp={with_fp} batch={batch}: {}",
            panic_text(err)
          ));
        }
      }
    }
    assert!(
      failures.is_empty(),
      "pooled allocation failures:\n  {}",
      failures.join("\n  ")
    );
  }

  fn law_keyed_send_allocations(system_locks: SystemLockAllocs) {
    let mut failures = Vec::new();

    // Existing stream (listed, active, idle busy, idle waiting): 0 allocations.
    if let Err(err) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
      let gate = Gate::new();
      gate.reset_round(1);
      runtime(2).block_on(async {
        let team = TeamOptions::new(
          "cost",
          Width::Fixed(nz(1)),
          Limit::Unlimited,
          Limit::Unlimited,
        )
        .with_sample_period(Duration::from_millis(5));
        let options =
          keyed::Options::new(team, PerLane::<NonZeroUsize, Priority>::from_fn(|_| nz(16)))
            .resolve(&Machine::with_cores(NonZeroUsize::MIN))
            .expect("options resolve");
        let parts = Parts::new(
          CostBuild {
            gate: Arc::clone(&gate),
            record_marks: false,
          },
          (),
          NoopObserver,
        );
        let (team, producer) = keyed::threads::<_, _, CostClaim, _, _, _, u64, u64, Movable, Pull>(
          TokioRuntime,
          options,
          Partitioner::new(),
          parts,
        )
        .await
        .expect("keyed team")
        .into_parts();

        let addr0 = Address::new(0);
        let addr1 = Address::new(1);

        // Open and drain stream 1 so it becomes owned by member 0, then list it once while
        // member 0 is busy on stream 0 so member 0's own row keeps its BTreeMap root node.
        let p = producer
          .reserve(&addr1, Priority::Batch)
          .await
          .expect("room");
        p.send(
          CostItem::plain(1),
          CostClaim {
            id: 1,
            gate: Arc::clone(&gate),
          },
        )
        .map_err(|_| ())
        .expect("sent");
        gate.wait_done();
        wait_idle(&team);

        gate.reset_round(2);
        let p0_warm = producer
          .reserve(&addr0, Priority::Batch)
          .await
          .expect("room");
        p0_warm
          .send(
            CostItem::plain(2).with_hold(true),
            CostClaim {
              id: 2,
              gate: Arc::clone(&gate),
            },
          )
          .map_err(|_| ())
          .expect("sent");
        gate.wait_entered();

        let p1_warm = producer
          .reserve(&addr1, Priority::Batch)
          .await
          .expect("room");
        p1_warm
          .send(
            CostItem::plain(3),
            CostClaim {
              id: 3,
              gate: Arc::clone(&gate),
            },
          )
          .map_err(|_| ())
          .expect("sent");
        gate.open();
        gate.wait_done();
        wait_idle(&team);

        // Hold member on stream 0 (active).
        gate.reset_round(4);
        let p0 = producer
          .reserve(&addr0, Priority::Batch)
          .await
          .expect("room");
        p0.send(
          CostItem::plain(4).with_hold(true),
          CostClaim {
            id: 4,
            gate: Arc::clone(&gate),
          },
        )
        .map_err(|_| ())
        .expect("sent");
        gate.wait_entered();

        // Send to idle stream 1 while member is busy: 0 allocations.
        let before = AllocMark::now();
        let p1 = producer
          .reserve(&addr1, Priority::Batch)
          .await
          .expect("room");
        p1.send(
          CostItem::plain(5),
          CostClaim {
            id: 5,
            gate: Arc::clone(&gate),
          },
        )
        .map_err(|_| ())
        .expect("sent");
        assert_eq!(
          AllocMark::now().since(before),
          (0, 0),
          "keyed send to idle stream allocates nothing"
        );

        // Send to listed stream 1: 0 allocations.
        let before = AllocMark::now();
        let p1b = producer
          .reserve(&addr1, Priority::Batch)
          .await
          .expect("room");
        p1b
          .send(
            CostItem::plain(6),
            CostClaim {
              id: 6,
              gate: Arc::clone(&gate),
            },
          )
          .map_err(|_| ())
          .expect("sent");
        assert_eq!(
          AllocMark::now().since(before),
          (0, 0),
          "keyed send to listed stream allocates nothing"
        );

        // Send to active stream 0: 0 allocations.
        let before = AllocMark::now();
        let p0b = producer
          .reserve(&addr0, Priority::Batch)
          .await
          .expect("room");
        p0b
          .send(
            CostItem::plain(7),
            CostClaim {
              id: 7,
              gate: Arc::clone(&gate),
            },
          )
          .map_err(|_| ())
          .expect("sent");
        assert_eq!(
          AllocMark::now().since(before),
          (0, 0),
          "keyed send to active stream allocates nothing"
        );

        gate.open();
        gate.wait_done();
        wait_idle(&team);

        // Send to idle stream 1 while member is waiting: 0 allocations.
        gate.reset_round(1);
        let before = AllocMark::now();
        let p1_wait = producer
          .reserve(&addr1, Priority::Batch)
          .await
          .expect("room");
        p1_wait
          .send(
            CostItem::plain(8),
            CostClaim {
              id: 8,
              gate: Arc::clone(&gate),
            },
          )
          .map_err(|_| ())
          .expect("sent");
        assert_eq!(
          AllocMark::now().since(before),
          (0, 0),
          "keyed send to idle stream waking a member allocates nothing"
        );

        gate.wait_done();
        drop(producer);
        let _ = team
          .shutdown(Shutdown::Graceful(Deadline::unlimited()))
          .await;
      });
    })) {
      failures.push(format!("existing stream: {}", panic_text(err)));
    }

    // Opening a stream (8-byte item) makes 4 steady-state allocations of resident's own:
    //   1. the single-lane channel's `Box<[LaneState]>` (`fairlane::bounded`),
    //   2. its ring buffer `Box<[Cell<Envelope>]>`,
    //   3. the channel's shared `Arc<Shared>`,
    //   4. the stream entry's `Arc<Entry>`.
    // On systems whose `std::sync::Mutex` allocates on first lock, opening a stream pays for two
    // `std::sync::Mutex`es on top: `MaxWait`'s setting lock inside the channel's default policy
    // (locked at construction) and `Entry`'s words lock (locked on first admit). `fairlane`'s own
    // channel locks use `parking_lot`, and a new stream creates no `std::sync::Condvar`.
    // Resident's own steady-state bytes are ~3 KB at depth 8, ~18 KB at 128, and ~133 KB at 1,024.
    let (extra_allocs, extra_bytes) = system_locks.overhead(2, 0);
    let expected_allocs = 4 + extra_allocs;
    for (depth, min_bytes, max_bytes) in [
      (8usize, 2_500u64, 5_000u64),
      (128, 17_000, 22_000),
      (1_024, 130_000, 140_000),
    ] {
      let gate = Gate::new();
      let opens = 16usize;
      gate.reset_round(opens);
      let samples = runtime(2).block_on(async {
        let team = TeamOptions::new(
          "cost",
          Width::Fixed(nz(1)),
          Limit::Unlimited,
          Limit::Unlimited,
        )
        .with_sample_period(Duration::from_millis(50));
        let options = keyed::Options::new(
          team,
          PerLane::<NonZeroUsize, Priority>::from_fn(|_| nz(depth)),
        )
        .resolve(&Machine::with_cores(NonZeroUsize::MIN))
        .expect("options resolve");
        let parts = Parts::new(SmallBuild(Arc::clone(&gate)), (), NoopObserver);
        let (team, producer) =
          keyed::threads::<_, _, SmallClaim, _, _, _, u64, u64, Movable, Pull>(
            TokioRuntime,
            options,
            Partitioner::new(),
            parts,
          )
          .await
          .expect("keyed team")
          .into_parts();

        let mut samples = Vec::new();
        for key in 0..opens as u64 {
          let address = Address::new(key);
          let before = AllocMark::now();
          let permit = producer
            .reserve(&address, Priority::Batch)
            .await
            .expect("room");
          permit
            .send(key, SmallClaim(Arc::clone(&gate)))
            .map_err(|_| ())
            .expect("sent");
          let delta = AllocMark::now().since(before);
          if key == 0 {
            gate.wait_entered();
          } else {
            samples.push(delta);
          }
        }

        gate.open();
        gate.wait_done();
        drop(producer);
        let _ = team
          .shutdown(Shutdown::Graceful(Deadline::unlimited()))
          .await;
        samples
      });

      let min_allocs = samples.iter().map(|&(a, _)| a).min().unwrap();
      let min_seen_bytes = samples.iter().map(|&(_, b)| b).min().unwrap();
      let resident_bytes = min_seen_bytes.saturating_sub(extra_bytes);
      if min_allocs != expected_allocs {
        failures.push(format!(
          "depth={depth}: opening a stream took {min_allocs} allocations, expected \
           {expected_allocs} (4 own + {extra_allocs} system lock; samples: {samples:?})"
        ));
      }
      if min_seen_bytes < extra_bytes || !(min_bytes..=max_bytes).contains(&resident_bytes) {
        failures.push(format!(
          "depth={depth}: opening a stream allocated {min_seen_bytes} bytes ({resident_bytes} \
           own + {extra_bytes} system lock), expected own bytes in {min_bytes}..={max_bytes} \
           (samples: {samples:?})"
        ));
      }
    }

    assert!(
      failures.is_empty(),
      "keyed send allocation failures:\n  {}",
      failures.join("\n  ")
    );
  }

  fn law_keyed_turn_allocations() {
    let mut failures = Vec::new();
    let fp = Fingerprint::new([0x55; 32]);
    for with_fp in [false, true] {
      let item_fp = with_fp.then_some(fp);
      if let Err(err) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let gate = Gate::new();
        let items = 12usize;
        gate.reset_round(items);
        runtime(2).block_on(async {
          let team = TeamOptions::new(
            "cost",
            Width::Fixed(nz(1)),
            Limit::Unlimited,
            Limit::Unlimited,
          )
          .with_sample_period(Duration::from_millis(50));
          let options =
            keyed::Options::new(team, PerLane::<NonZeroUsize, Priority>::from_fn(|_| nz(64)))
              .resolve(&Machine::with_cores(NonZeroUsize::MIN))
              .expect("options resolve");
          let parts = Parts::new(
            CostBuild {
              gate: Arc::clone(&gate),
              record_marks: true,
            },
            (),
            NoopObserver,
          );
          let (team, producer) =
            keyed::threads::<_, _, CostClaim, _, _, _, u64, u64, Movable, Pull>(
              TokioRuntime,
              options,
              Partitioner::new(),
              parts,
            )
            .await
            .expect("keyed team")
            .into_parts();

          for id in 0..items as u64 {
            let permit = producer
              .reserve(&Address::new(0), Priority::Batch)
              .await
              .expect("room");
            permit
              .send(
                CostItem::plain(id)
                  .with_hold(id == 0)
                  .with_fingerprint(item_fp),
                CostClaim {
                  id,
                  gate: Arc::clone(&gate),
                },
              )
              .map_err(|_| ())
              .expect("sent");
            if id == 0 {
              gate.wait_entered();
            }
          }

          gate.open();
          gate.wait_done();
          drop(producer);
          let _ = team
            .shutdown(Shutdown::Graceful(Deadline::unlimited()))
            .await;
        });

        let marks = gate.marks.lock().unwrap_or_else(|e| e.into_inner());
        assert_eq!(marks.len(), items);
        let expected_whole = if with_fp { 4 } else { 3 };
        // Skip turn 0 (stream checkout) and turn 1 (first `prints` buffer growth when `with_fp`).
        let skip = if with_fp { 2 } else { 1 };
        for (at, pair) in marks.windows(2).skip(skip).enumerate() {
          let (whole, _) = pair[1].0.since(pair[0].0);
          let (inside, _) = pair[0].1.since(pair[0].0);
          assert_eq!(
            inside, 0,
            "keyed with_fp={with_fp} turn[{at}]: work body allocates nothing"
          );
          assert_eq!(
            whole, expected_whole,
            "keyed with_fp={with_fp} turn[{at}]: turn allocations"
          );
        }
      })) {
        failures.push(format!("with_fp={with_fp}: {}", panic_text(err)));
      }
    }
    assert!(
      failures.is_empty(),
      "keyed turn allocation failures:\n  {}",
      failures.join("\n  ")
    );
  }

  fn law_pipelined_turn_allocations() {
    let gate = Gate::new();
    let items = 12usize;
    gate.reset_round(items);
    runtime(2).block_on(async {
      let team = TeamOptions::new(
        "cost",
        Width::Fixed(nz(1)),
        Limit::Unlimited,
        Limit::Unlimited,
      )
      .with_sample_period(Duration::from_millis(50));
      let options =
        pipelined::Options::new(team, PerLane::<NonZeroUsize, Priority>::from_fn(|_| nz(64)))
          .resolve(&Machine::with_cores(NonZeroUsize::MIN))
          .expect("options resolve");
      let parts = Parts::new(
        CostPipelinedBuild {
          gate: Arc::clone(&gate),
          record_marks: true,
        },
        (),
        NoopObserver,
      );
      let (team, producer) =
        pipelined::threads::<_, _, CostClaim, _, _, _, u64, u64, Movable, Pull>(
          TokioRuntime,
          options,
          Partitioner::new(),
          parts,
        )
        .await
        .expect("pipelined team")
        .into_parts();

      for id in 0..items as u64 {
        let permit = producer
          .reserve(&Address::new(0), Priority::Batch)
          .await
          .expect("room");
        permit
          .send(
            CostItem::plain(id).with_hold(id == 0),
            CostClaim {
              id,
              gate: Arc::clone(&gate),
            },
          )
          .map_err(|_| ())
          .expect("sent");
        if id == 0 {
          gate.wait_entered();
        }
      }

      gate.open();
      gate.wait_done();
      drop(producer);
      let _ = team
        .shutdown(Shutdown::Graceful(Deadline::unlimited()))
        .await;
    });

    let marks = gate.marks.lock().unwrap_or_else(|e| e.into_inner());
    assert_eq!(marks.len(), items * 2);
    let mut prepares = Vec::new();
    let mut advances = Vec::new();
    // Skip item 0's prepare/advance warm-up.
    for pair in marks[2..].windows(2) {
      let (whole, _) = pair[1].0.since(pair[0].0);
      let (inside, _) = pair[0].1.since(pair[0].0);
      match pair[0].2 {
        0 => {
          assert_eq!(inside, 0, "prepare body allocates nothing");
          prepares.push(whole);
        }
        1 => {
          assert_eq!(inside, 0, "advance body allocates nothing");
          advances.push(whole);
        }
        other => panic!("unexpected stage tag {other}"),
      }
    }
    let mut failures = Vec::new();
    if prepares.len() != items - 1 {
      failures.push(format!(
        "expected {} prepare turns, saw {} ({prepares:?})",
        items - 1,
        prepares.len()
      ));
    }
    if advances.len() != items - 2 {
      failures.push(format!(
        "expected {} advance turns, saw {} ({advances:?})",
        items - 2,
        advances.len()
      ));
    }
    for (at, &allocs) in prepares.iter().enumerate() {
      if !(3..=4).contains(&allocs) {
        failures.push(format!(
          "prepare[{at}] allocated {allocs}, expected 3..=4 (all: {prepares:?})"
        ));
      }
    }
    for (at, &allocs) in advances.iter().enumerate() {
      if allocs != 3 {
        failures.push(format!(
          "advance[{at}] allocated {allocs}, expected 3 (all: {advances:?})"
        ));
      }
    }
    assert!(
      failures.is_empty(),
      "pipelined turn allocation failures:\n  {}",
      failures.join("\n  ")
    );
  }

  fn panic_text(payload: Box<dyn core::any::Any + Send>) -> String {
    payload
      .downcast_ref::<&str>()
      .map(|text| (*text).to_owned())
      .or_else(|| payload.downcast_ref::<String>().cloned())
      .unwrap_or_else(|| String::from("panicked without a string message"))
  }

  fn run_allocation_laws() {
    let system_locks = SystemLockAllocs::measure();
    let laws: [(&str, fn(SystemLockAllocs)); 5] = [
      ("open_streams_allocates_nothing", |_| {
        law_open_streams_allocates_nothing();
      }),
      ("pooled_send_and_turn_allocations", |_| {
        law_pooled_send_and_turn_allocations();
      }),
      ("keyed_send_allocations", law_keyed_send_allocations),
      ("keyed_turn_allocations", |_| law_keyed_turn_allocations()),
      ("pipelined_turn_allocations", |_| {
        law_pipelined_turn_allocations();
      }),
    ];
    let mut failures = Vec::new();
    for (name, law) in laws {
      if let Err(payload) =
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| law(system_locks)))
      {
        failures.push(format!("{name}: {}", panic_text(payload)));
      }
    }
    assert!(
      failures.is_empty(),
      "{} allocation law(s) failed (system_locks={system_locks:?}):\n  {}",
      failures.len(),
      failures.join("\n  ")
    );
  }

  // ── GATED RELEASE TIMING ROWS (MEDIAN OF NINE ROUNDS, PRINT ONLY) ─────────────────────────

  async fn time_member_pooled<D>(label: &str, downstream: D, batch: usize, blame_one: bool)
  where
    D: Downstream<u64, Infallible>,
  {
    let gate = Gate::new();
    let team = TeamOptions::new(
      "cost",
      Width::Fixed(nz(1)),
      Limit::Unlimited,
      Limit::Unlimited,
    )
    .with_sample_period(Duration::from_millis(50));
    let lanes = fairlane::Options::<Priority>::from_fn(|_| LaneOptions::new(nz(MEMBER_ITEMS + 64)));
    let resolved = pooled::Options::new(team, lanes)
      .with_batch(Priority::Batch, nz(batch))
      .with_batch_ceiling(Priority::Batch, nz(batch))
      .resolve(&Machine::with_cores(NonZeroUsize::MIN))
      .expect("options resolve");

    let (team, producer) = pooled::threads(
      TokioRuntime,
      resolved,
      Parts::new(
        CostBuild {
          gate: Arc::clone(&gate),
          record_marks: false,
        },
        downstream,
        NoopObserver,
      ),
    )
    .await
    .expect("pooled team")
    .into_parts();

    if blame_one {
      gate.reset_round(1);
      let permit = producer.reserve(Priority::Batch).await.expect("reserve");
      permit
        .send(
          CostItem {
            id: 0,
            hold: false,
            poison: true,
            fingerprint: Some(Fingerprint::new([0xAA; 32])),
          },
          CostClaim {
            id: 0,
            gate: Arc::clone(&gate),
          },
        )
        .map_err(|_| ())
        .expect("send poison");
      gate.wait_done();
      assert_eq!(gate.blamed.load(Ordering::SeqCst), 1);
    }

    let fp = blame_one.then_some(Fingerprint::new([0x55; 32]));
    let mut samples = Vec::with_capacity(ROUNDS);
    for round in 0..ROUNDS {
      gate.reset_round(MEMBER_ITEMS + 1);
      // Hold member on item 0, fill the lane, then time the member draining all items.
      let p0 = producer.reserve(Priority::Batch).await.expect("reserve");
      p0.send(
        CostItem::plain(0).with_hold(true).with_fingerprint(fp),
        CostClaim {
          id: 0,
          gate: Arc::clone(&gate),
        },
      )
      .map_err(|_| ())
      .expect("send");
      gate.wait_entered();

      for id in 1..=(MEMBER_ITEMS as u64) {
        let permit = producer.reserve(Priority::Batch).await.expect("reserve");
        permit
          .send(
            CostItem::plain(id + (round as u64) * 10_000).with_fingerprint(fp),
            CostClaim {
              id,
              gate: Arc::clone(&gate),
            },
          )
          .map_err(|_| ())
          .expect("send");
      }

      let start = Instant::now();
      gate.open();
      gate.wait_done();
      let ns_per_item = start.elapsed().as_nanos() / (MEMBER_ITEMS as u128);
      samples.push(ns_per_item);
    }

    let (med, min, max) = median_u128(samples);
    println!(
      "cost member [{label} batch={batch}]: median {med} ns/item (min {min}, max {max}; \
       {ROUNDS}x{MEMBER_ITEMS})"
    );

    drop(producer);
    let _ = team
      .shutdown(Shutdown::Graceful(Deadline::unlimited()))
      .await;
  }

  async fn time_member_keyed_fallen_behind() {
    // Keyed teams currently serve one item per turn.
    let gate = Gate::new();
    let team = TeamOptions::new(
      "cost-keyed-behind",
      Width::Fixed(nz(1)),
      Limit::Unlimited,
      Limit::Unlimited,
    )
    .with_sample_period(Duration::from_millis(50));
    let resolved = keyed::Options::new(
      team,
      PerLane::<NonZeroUsize, Priority>::from_fn(|_| nz(KEYED_BACKLOG_ITEMS + 16)),
    )
    .resolve(&Machine::with_cores(NonZeroUsize::MIN))
    .expect("options resolve");

    let (team, producer) = keyed::threads::<_, _, CostClaim, _, _, _, u64, u64, Movable, Pull>(
      TokioRuntime,
      resolved,
      Partitioner::new(),
      Parts::new(
        CostBuild {
          gate: Arc::clone(&gate),
          record_marks: false,
        },
        (),
        NoopObserver,
      ),
    )
    .await
    .expect("keyed team")
    .into_parts();

    let mut samples = Vec::with_capacity(ROUNDS);
    for _ in 0..ROUNDS {
      gate.reset_round(KEYED_BACKLOG_ITEMS + 1);
      let p0 = producer
        .reserve(&Address::new(0), Priority::Batch)
        .await
        .expect("reserve");
      p0.send(
        CostItem::plain(0).with_hold(true),
        CostClaim {
          id: 0,
          gate: Arc::clone(&gate),
        },
      )
      .map_err(|_| ())
      .expect("send");
      gate.wait_entered();

      for id in 1..=(KEYED_BACKLOG_ITEMS as u64) {
        let permit = producer
          .reserve(&Address::new(0), Priority::Batch)
          .await
          .expect("reserve");
        permit
          .send(
            CostItem::plain(id),
            CostClaim {
              id,
              gate: Arc::clone(&gate),
            },
          )
          .map_err(|_| ())
          .expect("send");
      }

      let start = Instant::now();
      gate.open();
      gate.wait_done();
      samples.push(start.elapsed().as_nanos() / (KEYED_BACKLOG_ITEMS as u128));
    }

    let (med, min, max) = median_u128(samples);
    println!(
      "cost member [keyed fallen-behind streams=1 batch=1]: median {med} ns/item (min {min}, \
       max {max}; {ROUNDS}x{KEYED_BACKLOG_ITEMS})"
    );

    drop(producer);
    let _ = team
      .shutdown(Shutdown::Graceful(Deadline::unlimited()))
      .await;
  }

  async fn time_member_pipelined_threads() {
    let gate = Gate::new();
    let team = TeamOptions::new(
      "cost-pipelined-threads",
      Width::Fixed(nz(1)),
      Limit::Unlimited,
      Limit::Unlimited,
    )
    .with_sample_period(Duration::from_millis(50));
    let resolved = pipelined::Options::new(
      team,
      PerLane::<NonZeroUsize, Priority>::from_fn(|_| nz(PIPELINED_ITEMS + 16)),
    )
    .resolve(&Machine::with_cores(NonZeroUsize::MIN))
    .expect("options resolve");

    let (team, producer) = pipelined::threads::<_, _, CostClaim, _, _, _, u64, u64, Movable, Pull>(
      TokioRuntime,
      resolved,
      Partitioner::new(),
      Parts::new(
        CostPipelinedBuild {
          gate: Arc::clone(&gate),
          record_marks: false,
        },
        (),
        NoopObserver,
      ),
    )
    .await
    .expect("pipelined team")
    .into_parts();

    let mut samples = Vec::with_capacity(ROUNDS);
    for _ in 0..ROUNDS {
      gate.reset_round(PIPELINED_ITEMS + 1);
      let p0 = producer
        .reserve(&Address::new(0), Priority::Batch)
        .await
        .expect("reserve");
      p0.send(
        CostItem::plain(0).with_hold(true),
        CostClaim {
          id: 0,
          gate: Arc::clone(&gate),
        },
      )
      .map_err(|_| ())
      .expect("send");
      gate.wait_entered();

      for id in 1..=(PIPELINED_ITEMS as u64) {
        let permit = producer
          .reserve(&Address::new(0), Priority::Batch)
          .await
          .expect("reserve");
        permit
          .send(
            CostItem::plain(id),
            CostClaim {
              id,
              gate: Arc::clone(&gate),
            },
          )
          .map_err(|_| ())
          .expect("send");
      }

      let start = Instant::now();
      gate.open();
      gate.wait_done();
      samples.push(start.elapsed().as_nanos() / (PIPELINED_ITEMS as u128));
    }

    let (med, min, max) = median_u128(samples);
    println!(
      "cost member [pipelined threads width=1 streams=1]: median {med} ns/item (min {min}, \
       max {max}; {ROUNDS}x{PIPELINED_ITEMS})"
    );

    drop(producer);
    let _ = team
      .shutdown(Shutdown::Graceful(Deadline::unlimited()))
      .await;
  }

  async fn time_member_pipelined_tasks() {
    let gate = Gate::new();
    let async_gate = AsyncGate::new();
    let team = TeamOptions::new(
      "cost-pipelined-tasks",
      Width::Fixed(nz(1)),
      Limit::Unlimited,
      Limit::Unlimited,
    )
    .with_sample_period(Duration::from_millis(50));
    let resolved = pipelined::Options::new(
      team,
      PerLane::<NonZeroUsize, Priority>::from_fn(|_| nz(PIPELINED_ITEMS + 16)),
    )
    .resolve(&Machine::with_cores(NonZeroUsize::MIN))
    .expect("options resolve");

    let (team, producer) = pipelined::tasks::<_, _, CostClaim, _, _, _, u64, u64, Movable, Pull>(
      TokioRuntime,
      resolved,
      Partitioner::new(),
      Parts::new(
        CostAsyncPipelinedBuild {
          gate: Arc::clone(&async_gate),
        },
        (),
        NoopObserver,
      ),
    )
    .await
    .expect("pipelined tasks team")
    .into_parts();

    let mut samples = Vec::with_capacity(ROUNDS);
    for _ in 0..ROUNDS {
      gate.reset_round(PIPELINED_ITEMS + 1);
      async_gate.reset();
      let p0 = producer
        .reserve(&Address::new(0), Priority::Batch)
        .await
        .expect("reserve");
      p0.send(
        CostItem::plain(0).with_hold(true),
        CostClaim {
          id: 0,
          gate: Arc::clone(&gate),
        },
      )
      .map_err(|_| ())
      .expect("send");
      async_gate.wait_entered().await;

      for id in 1..=(PIPELINED_ITEMS as u64) {
        let permit = producer
          .reserve(&Address::new(0), Priority::Batch)
          .await
          .expect("reserve");
        permit
          .send(
            CostItem::plain(id),
            CostClaim {
              id,
              gate: Arc::clone(&gate),
            },
          )
          .map_err(|_| ())
          .expect("send");
      }

      let start = Instant::now();
      async_gate.open();
      gate.wait_done();
      samples.push(start.elapsed().as_nanos() / (PIPELINED_ITEMS as u128));
    }

    let (med, min, max) = median_u128(samples);
    println!(
      "cost member [pipelined tasks width=1 streams=1]: median {med} ns/item (min {min}, \
       max {max}; {ROUNDS}x{PIPELINED_ITEMS})"
    );

    drop(producer);
    let _ = team
      .shutdown(Shutdown::Graceful(Deadline::unlimited()))
      .await;
  }

  async fn time_producer_pooled() {
    let gate = Gate::new();
    let team = TeamOptions::new(
      "cost-producer-pooled",
      Width::Fixed(nz(1)),
      Limit::Unlimited,
      Limit::Unlimited,
    )
    .with_sample_period(Duration::from_millis(50));
    let lanes =
      fairlane::Options::<Priority>::from_fn(|_| LaneOptions::new(nz(PRODUCER_ITEMS + 64)));
    let resolved = pooled::Options::new(team, lanes)
      .with_batch(Priority::Batch, nz(32))
      .with_batch_ceiling(Priority::Batch, nz(32))
      .resolve(&Machine::with_cores(NonZeroUsize::MIN))
      .expect("options resolve");

    let (team, producer) = pooled::threads(
      TokioRuntime,
      resolved,
      Parts::new(
        CostBuild {
          gate: Arc::clone(&gate),
          record_marks: false,
        },
        (),
        NoopObserver,
      ),
    )
    .await
    .expect("pooled team")
    .into_parts();

    let mut samples = Vec::with_capacity(ROUNDS);
    for _ in 0..ROUNDS {
      gate.reset_round(PRODUCER_ITEMS + 1);
      let p0 = producer.reserve(Priority::Batch).await.expect("reserve");
      p0.send(
        CostItem::plain(0).with_hold(true),
        CostClaim {
          id: 0,
          gate: Arc::clone(&gate),
        },
      )
      .map_err(|_| ())
      .expect("send");
      gate.wait_entered();

      let start = Instant::now();
      for id in 1..=(PRODUCER_ITEMS as u64) {
        let permit = producer.reserve(Priority::Batch).await.expect("reserve");
        permit
          .send(
            CostItem::plain(id),
            CostClaim {
              id,
              gate: Arc::clone(&gate),
            },
          )
          .map_err(|_| ())
          .expect("send");
      }
      samples.push(start.elapsed().as_nanos() / (PRODUCER_ITEMS as u128));

      gate.open();
      gate.wait_done();
    }

    let (med, min, max) = median_u128(samples);
    println!(
      "cost producer [pooled D=() 1-producer]: median {med} ns/item (min {min}, max {max}; \
       {ROUNDS}x{PRODUCER_ITEMS})"
    );

    drop(producer);
    let _ = team
      .shutdown(Shutdown::Graceful(Deadline::unlimited()))
      .await;
  }

  async fn time_producer_keyed_existing_stream() {
    let gate = Gate::new();
    let team = TeamOptions::new(
      "cost-producer-keyed",
      Width::Fixed(nz(1)),
      Limit::Unlimited,
      Limit::Unlimited,
    )
    .with_sample_period(Duration::from_millis(50));
    let resolved = keyed::Options::new(
      team,
      PerLane::<NonZeroUsize, Priority>::from_fn(|_| nz(PRODUCER_ITEMS + 64)),
    )
    .resolve(&Machine::with_cores(NonZeroUsize::MIN))
    .expect("options resolve");

    let (team, producer) = keyed::threads::<_, _, CostClaim, _, _, _, u64, u64, Movable, Pull>(
      TokioRuntime,
      resolved,
      Partitioner::new(),
      Parts::new(
        CostBuild {
          gate: Arc::clone(&gate),
          record_marks: false,
        },
        (),
        NoopObserver,
      ),
    )
    .await
    .expect("keyed team")
    .into_parts();

    // Open stream 1 once so it exists in the table.
    gate.reset_round(1);
    let seed = producer
      .reserve(&Address::new(1), Priority::Batch)
      .await
      .expect("reserve");
    seed
      .send(
        CostItem::plain(0),
        CostClaim {
          id: 0,
          gate: Arc::clone(&gate),
        },
      )
      .map_err(|_| ())
      .expect("send");
    gate.wait_done();

    let mut samples = Vec::with_capacity(ROUNDS);
    for _ in 0..ROUNDS {
      gate.reset_round(PRODUCER_ITEMS + 1);
      let p0 = producer
        .reserve(&Address::new(0), Priority::Batch)
        .await
        .expect("reserve");
      p0.send(
        CostItem::plain(0).with_hold(true),
        CostClaim {
          id: 0,
          gate: Arc::clone(&gate),
        },
      )
      .map_err(|_| ())
      .expect("send");
      gate.wait_entered();

      let addr = Address::new(1);
      let start = Instant::now();
      for id in 1..=(PRODUCER_ITEMS as u64) {
        let permit = producer
          .reserve(&addr, Priority::Batch)
          .await
          .expect("reserve");
        permit
          .send(
            CostItem::plain(id),
            CostClaim {
              id,
              gate: Arc::clone(&gate),
            },
          )
          .map_err(|_| ())
          .expect("send");
      }
      samples.push(start.elapsed().as_nanos() / (PRODUCER_ITEMS as u128));

      gate.open();
      gate.wait_done();
    }

    let (med, min, max) = median_u128(samples);
    println!(
      "cost producer [keyed existing-stream 1-producer]: median {med} ns/item (min {min}, \
       max {max}; {ROUNDS}x{PRODUCER_ITEMS})"
    );

    drop(producer);
    let _ = team
      .shutdown(Shutdown::Graceful(Deadline::unlimited()))
      .await;
  }

  async fn time_new_streams(depth: usize) {
    let mut open_samples = Vec::with_capacity(ROUNDS);
    let mut drain_samples = Vec::with_capacity(ROUNDS);

    for _ in 0..ROUNDS {
      let gate = Gate::new();
      gate.reset_round(NEW_STREAMS + 1);
      let team = TeamOptions::new(
        "cost-new-streams",
        Width::Fixed(nz(1)),
        Limit::Unlimited,
        Limit::Unlimited,
      )
      .with_sample_period(Duration::from_millis(50));
      let resolved = keyed::Options::new(
        team,
        PerLane::<NonZeroUsize, Priority>::from_fn(|_| nz(depth)),
      )
      .resolve(&Machine::with_cores(NonZeroUsize::MIN))
      .expect("options resolve");

      let (team, producer) = keyed::threads::<_, _, CostClaim, _, _, _, u64, u64, Movable, Pull>(
        TokioRuntime,
        resolved,
        Partitioner::new(),
        Parts::new(
          CostBuild {
            gate: Arc::clone(&gate),
            record_marks: false,
          },
          (),
          NoopObserver,
        ),
      )
      .await
      .expect("keyed team")
      .into_parts();

      // Hold member on stream 0 so the producer opens 1,000 new streams alone.
      let p0 = producer
        .reserve(&Address::new(0), Priority::Batch)
        .await
        .expect("reserve");
      p0.send(
        CostItem::plain(0).with_hold(true),
        CostClaim {
          id: 0,
          gate: Arc::clone(&gate),
        },
      )
      .map_err(|_| ())
      .expect("send");
      gate.wait_entered();

      let open_start = Instant::now();
      for key in 1..=(NEW_STREAMS as u64) {
        let permit = producer
          .reserve(&Address::new(key), Priority::Batch)
          .await
          .expect("reserve");
        permit
          .send(
            CostItem::plain(key),
            CostClaim {
              id: key,
              gate: Arc::clone(&gate),
            },
          )
          .map_err(|_| ())
          .expect("send");
      }
      open_samples.push(open_start.elapsed().as_nanos() / (NEW_STREAMS as u128));

      let drain_start = Instant::now();
      gate.open();
      gate.wait_done();
      drain_samples.push(drain_start.elapsed().as_nanos() / (NEW_STREAMS as u128));

      drop(producer);
      let _ = team
        .shutdown(Shutdown::Graceful(Deadline::unlimited()))
        .await;
    }

    let (omed, omin, omax) = median_u128(open_samples);
    let (dmed, dmin, dmax) = median_u128(drain_samples);
    println!(
      "cost producer [keyed {NEW_STREAMS}-new-streams depth={depth}]: median {omed} ns/stream \
       (min {omin}, max {omax}; {ROUNDS}x{NEW_STREAMS})"
    );
    println!(
      "cost member   [keyed {NEW_STREAMS}-new-streams depth={depth}]: median {dmed} ns/stream \
       (min {dmin}, max {dmax}; {ROUNDS}x{NEW_STREAMS})"
    );
  }

  async fn time_urgent_wait_behind_thirty_two(same_stream: bool) {
    let label = if same_stream {
      "keyed urgent-on-batch-stream behind 32 batch streams"
    } else {
      "keyed urgent-on-new-stream behind 32 batch streams"
    };
    let gate = Gate::new();
    let team = TeamOptions::new(
      "cost-urgent-wait",
      Width::Fixed(nz(1)),
      Limit::Unlimited,
      Limit::Unlimited,
    )
    .with_sample_period(Duration::from_millis(50));
    let resolved =
      keyed::Options::new(team, PerLane::<NonZeroUsize, Priority>::from_fn(|_| nz(16)))
        .resolve(&Machine::with_cores(NonZeroUsize::MIN))
        .expect("options resolve");

    let (team, producer) = keyed::threads::<_, _, WatchClaim, _, _, _, u64, u64, Movable, Pull>(
      TokioRuntime,
      resolved,
      Partitioner::new(),
      Parts::new(
        CostBuild {
          gate: Arc::clone(&gate),
          record_marks: false,
        },
        (),
        NoopObserver,
      ),
    )
    .await
    .expect("keyed team")
    .into_parts();

    let mut samples = Vec::with_capacity(ROUNDS);
    for round in 0..ROUNDS {
      let base = (round as u64) * 100;
      let total = 1 + 32 + 1;
      gate.reset_round(total);

      let p0 = producer
        .reserve(&Address::new(base), Priority::Batch)
        .await
        .expect("reserve");
      p0.send(
        CostItem::plain(0).with_hold(true),
        WatchClaim {
          id: 0,
          gate: Arc::clone(&gate),
          settled_at: None,
        },
      )
      .map_err(|_| ())
      .expect("send");
      gate.wait_entered();

      for offset in 1..=32u64 {
        let permit = producer
          .reserve(&Address::new(base + offset), Priority::Batch)
          .await
          .expect("reserve");
        permit
          .send(
            CostItem::plain(offset),
            WatchClaim {
              id: offset,
              gate: Arc::clone(&gate),
              settled_at: None,
            },
          )
          .map_err(|_| ())
          .expect("send");
      }

      let urgent_key = if same_stream { base + 32 } else { base + 33 };
      let settled_at = Arc::new(Mutex::new(None));
      let p_urgent = producer
        .reserve(&Address::new(urgent_key), Priority::Interactive)
        .await
        .expect("reserve");
      p_urgent
        .send(
          CostItem::plain(999),
          WatchClaim {
            id: 999,
            gate: Arc::clone(&gate),
            settled_at: Some(Arc::clone(&settled_at)),
          },
        )
        .map_err(|_| ())
        .expect("send");

      let start = Instant::now();
      gate.open();
      gate.wait_done();
      let done_at = settled_at
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .expect("urgent item settled");
      samples.push(done_at.saturating_duration_since(start).as_nanos());
    }

    let (med, min, max) = median_u128(samples);
    println!("cost wait [{label}]: median {med} ns (min {min}, max {max}; {ROUNDS} rounds)");

    drop(producer);
    let _ = team
      .shutdown(Shutdown::Graceful(Deadline::unlimited()))
      .await;
  }

  fn time_keyed_fan(producers: usize, width: usize) {
    let rt = runtime(producers.max(2));
    rt.block_on(async {
      let gate = Gate::new();
      let team = TeamOptions::new(
        "cost-fan",
        Width::Fixed(nz(width)),
        Limit::Unlimited,
        Limit::Unlimited,
      )
      .with_sample_period(Duration::from_millis(50));
      let resolved = keyed::Options::new(
        team,
        PerLane::<NonZeroUsize, Priority>::from_fn(|_| nz(128)),
      )
      .resolve(&Machine::with_cores(NonZeroUsize::MIN))
      .expect("options resolve");

      let (team, producer) = keyed::threads::<_, _, CostClaim, _, _, _, usize, u64, Movable, Pull>(
        TokioRuntime,
        resolved,
        Partitioner::new(),
        Parts::new(
          CostBuild {
            gate: Arc::clone(&gate),
            record_marks: false,
          },
          (),
          NoopObserver,
        ),
      )
      .await
      .expect("keyed team")
      .into_parts();

      // Warm up all 64 streams once before timing.
      gate.reset_round(FAN_STREAMS);
      for key in 0..FAN_STREAMS {
        let permit = producer
          .reserve(&Address::new(key), Priority::Batch)
          .await
          .expect("reserve");
        permit
          .send(
            CostItem::plain(key as u64),
            CostClaim {
              id: key as u64,
              gate: Arc::clone(&gate),
            },
          )
          .map_err(|_| ())
          .expect("send");
      }
      gate.wait_done();

      let total_items = producers * FAN_PER_PRODUCER;
      let mut samples = Vec::with_capacity(ROUNDS);
      for _ in 0..ROUNDS {
        gate.reset_round(total_items);
        let barrier = Arc::new(Barrier::new(producers + 1));
        let mut handles = Vec::with_capacity(producers);
        for who in 0..producers {
          let prod = producer.clone();
          let g = Arc::clone(&gate);
          let b = Arc::clone(&barrier);
          handles.push(std::thread::spawn(move || {
            let local_rt = tokio::runtime::Builder::new_current_thread()
              .enable_time()
              .build()
              .expect("producer runtime");
            b.wait();
            local_rt.block_on(async {
              for step in 0..FAN_PER_PRODUCER {
                let key = (who * FAN_PER_PRODUCER + step) % FAN_STREAMS;
                let permit = prod
                  .reserve(&Address::new(key), Priority::Batch)
                  .await
                  .expect("reserve");
                permit
                  .send(
                    CostItem::plain(step as u64),
                    CostClaim {
                      id: step as u64,
                      gate: Arc::clone(&g),
                    },
                  )
                  .map_err(|_| ())
                  .expect("send");
              }
            });
          }));
        }

        barrier.wait();
        let start = Instant::now();
        for handle in handles {
          handle.join().expect("producer thread");
        }
        gate.wait_done();
        samples.push(start.elapsed().as_nanos() / (total_items as u128));
      }

      let (med, min, max) = median_u128(samples);
      println!(
        "cost fan [keyed producers={producers} width={width} streams={FAN_STREAMS}]: median \
         {med} ns/item (min {min}, max {max}; {ROUNDS}x{total_items})"
      );

      drop(producer);
      let _ = team
        .shutdown(Shutdown::Graceful(Deadline::unlimited()))
        .await;
    });
  }

  fn run_timings() {
    let rt = runtime(2);
    rt.block_on(async {
      for batch in [1usize, 8, 32] {
        time_member_pooled("pooled D=()", (), batch, false).await;
      }
      time_member_pooled("pooled D=256B", WideDownstream::new(), 32, false).await;
      time_member_pooled("pooled D=()+1-blamed", (), 32, true).await;
      time_member_keyed_fallen_behind().await;
      time_member_pipelined_threads().await;
      time_member_pipelined_tasks().await;

      time_producer_pooled().await;
      time_producer_keyed_existing_stream().await;
      for depth in [8usize, 128, 1_024] {
        time_new_streams(depth).await;
      }

      time_urgent_wait_behind_thirty_two(false).await;
      time_urgent_wait_behind_thirty_two(true).await;
    });

    for producers in [1usize, 8] {
      for width in [1usize, 8, 32] {
        time_keyed_fan(producers, width);
      }
    }
  }

  pub fn main() {
    run_allocation_laws();

    let run_times = std::env::args().any(|arg| arg == "--times")
      || std::env::var_os("RESIDENT_COST_TIMES").is_some();
    if run_times {
      run_timings();
    }
  }
}

fn main() {
  #[cfg(not(miri))]
  run::main();
}
