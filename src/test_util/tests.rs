use core::{
  convert::Infallible,
  future::{Future, poll_fn, ready},
  num::NonZeroUsize,
  pin::pin,
  task::{Context, Poll},
  time::Duration,
};
use std::{
  collections::BTreeSet,
  sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
  },
  thread,
};

use agnostic_lite::tokio::TokioRuntime;
use fairlane::LaneOptions;
use futures_channel::oneshot;

use super::{
  Act, BuildAct, Gate, Passage, Record, Recorder, Script, Scripted, ScriptedBuild, Settlement,
  Stepper, lock, member,
};
use crate::{
  AsyncBuild, AsyncTurn, AsyncWork, Build, CallbackKind, Claim, Deadline, Displacement, Downstream,
  DownstreamClosed, Event, Fate, Fault, Grace, Limit, LossKind, Machine, Member, Observer, Outcome,
  OutcomeKind, Parent, Parts, Priority, Shutdown, TeamOptions, Turn, Unanswered, Unbuilt, Width,
  Work,
  fixtures::{Counter, LABEL},
  pooled,
};

fn nz(n: usize) -> NonZeroUsize {
  NonZeroUsize::new(n).expect("test count is non-zero")
}

fn current_paused_runtime() -> tokio::runtime::Runtime {
  tokio::runtime::Builder::new_current_thread()
    .enable_time()
    .start_paused(true)
    .build()
    .expect("current-thread paused runtime builds")
}

fn resolve_pooled(
  width: usize,
  stall_timeout: Limit,
  build_timeout: Limit,
  batch: usize,
  capacity: usize,
) -> pooled::Resolved<Priority> {
  let mut team = TeamOptions::new(LABEL, Width::Fixed(nz(width)), stall_timeout, build_timeout);
  if matches!(stall_timeout, Limit::Unlimited) {
    team = team.with_stall_notice(None);
  }
  let lane = LaneOptions::new(nz(capacity));
  pooled::Options::new(team, fairlane::Options::from_fn(|_| lane))
    .with_batch(Priority::Batch, nz(batch))
    .with_batch_ceiling(Priority::Batch, nz(batch))
    .resolve(&Machine::with_cores(NonZeroUsize::MIN))
    .expect("test options resolve")
}

struct PassWork;

impl Work for PassWork {
  type Item = u64;
  type Output = Infallible;
  type Answer = u64;
  type Fault = &'static str;
  type Stream = ();

  fn work(
    &mut self,
    _stream: &mut (),
    turn: &mut Turn<'_, Self>,
  ) -> Result<(), Fault<Self::Fault>> {
    for (at, &item) in turn.items().iter().enumerate() {
      let _ = turn.answer(at, item);
    }
    Ok(())
  }
}

struct PassBuild;

impl Build for PassBuild {
  type State = PassWork;
  type Error = &'static str;

  fn build(&self, _member: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
    Ok(PassWork)
  }
}

struct WaitAtGateWork {
  entered: Option<oneshot::Sender<()>>,
  hold: Gate,
}

impl Work for WaitAtGateWork {
  type Item = u64;
  type Output = Infallible;
  type Answer = u64;
  type Fault = &'static str;
  type Stream = ();

  fn work(
    &mut self,
    _stream: &mut (),
    turn: &mut Turn<'_, Self>,
  ) -> Result<(), Fault<Self::Fault>> {
    if let Some(entered) = self.entered.take() {
      let _ = entered.send(());
    }
    self.hold.wait();
    for (at, &item) in turn.items().iter().enumerate() {
      let _ = turn.answer(at, item);
    }
    Ok(())
  }
}

struct WaitAtGateBuild {
  entered: Mutex<Option<oneshot::Sender<()>>>,
  hold: Gate,
}

impl Build for WaitAtGateBuild {
  type State = WaitAtGateWork;
  type Error = &'static str;

  fn build(&self, _member: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
    Ok(WaitAtGateWork {
      entered: lock(&self.entered).take(),
      hold: self.hold.clone(),
    })
  }
}

struct FlagClaim {
  id: u64,
  answered: Arc<AtomicBool>,
}

impl Claim for FlagClaim {
  type Answer = u64;
  type Fault = &'static str;
  type Origin = u64;

  fn origin(&self) -> u64 {
    self.id
  }

  fn settle(self, outcome: Outcome<u64, &'static str>) {
    if matches!(outcome, Outcome::Answered(_)) {
      self.answered.store(true, Ordering::SeqCst);
    }
  }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum StepEntry {
  Built(u32, u64),
  Begun(u64),
  Settled(u64, bool),
}

#[derive(Clone, Default)]
struct ScheduleLog(Arc<Mutex<Vec<StepEntry>>>);

impl ScheduleLog {
  fn push(&self, entry: StepEntry) {
    lock(&self.0).push(entry);
  }

  fn take(&self) -> Vec<StepEntry> {
    lock(&self.0).clone()
  }
}

impl Observer for ScheduleLog {
  fn observe(&self, event: &Event) {
    if let Event::Built(built) = event {
      let who = built.member();
      self.push(StepEntry::Built(who.index().get(), who.generation().get()));
    }
  }
}

struct ScheduleDownstream {
  log: ScheduleLog,
  yield_next: bool,
}

impl ScheduleDownstream {
  fn new(log: ScheduleLog) -> Self {
    Self {
      log,
      yield_next: true,
    }
  }
}

impl Clone for ScheduleDownstream {
  fn clone(&self) -> Self {
    Self {
      log: self.log.clone(),
      yield_next: true,
    }
  }
}

impl Downstream<u64, u64> for ScheduleDownstream {
  fn poll_ready(
    &mut self,
    cx: &mut Context<'_>,
    _parent: Parent<'_, u64>,
  ) -> Poll<Result<(), DownstreamClosed<()>>> {
    if self.yield_next {
      self.yield_next = false;
      cx.waker().wake_by_ref();
      Poll::Pending
    } else {
      Poll::Ready(Ok(()))
    }
  }

  fn send(&mut self, _parent: Parent<'_, u64>, _output: u64) -> Result<(), DownstreamClosed<u64>> {
    self.yield_next = true;
    Ok(())
  }

  fn begun(&mut self, parent: Parent<'_, u64>) {
    self.log.push(StepEntry::Begun(*parent.origin()));
  }
}

struct ScheduleClaim {
  id: u64,
  log: ScheduleLog,
  settled: Arc<AtomicUsize>,
}

impl Claim for ScheduleClaim {
  type Answer = u64;
  type Fault = &'static str;
  type Origin = u64;

  fn origin(&self) -> u64 {
    self.id
  }

  fn settle(self, outcome: Outcome<u64, &'static str>) {
    self.log.push(StepEntry::Settled(
      self.id,
      outcome.kind() == OutcomeKind::Answered,
    ));
    self.settled.fetch_add(1, Ordering::SeqCst);
  }
}

async fn yield_runtime() {
  for _ in 0..24 {
    tokio::task::yield_now().await;
  }
}

async fn stop_gracefully(team: crate::Team) {
  let mut stop = pin!(team.shutdown(Shutdown::Graceful(Deadline::unlimited())));
  if poll_fn(|cx| Poll::Ready(stop.as_mut().poll(cx)))
    .await
    .is_ready()
  {
    return;
  }
  for _ in 0..4 {
    yield_runtime().await;
    tokio::time::advance(Duration::from_secs(1)).await;
    yield_runtime().await;
  }
  let _ = stop.await;
}

#[test]
#[cfg_attr(miri, ignore)]
fn a_gate_opens_for_a_thread_and_a_task() {
  let rt = current_paused_runtime();
  rt.block_on(async {
    // 1. Plain gate: an OS thread in `wait`, and a task's `opened()` polled twice by hand.
    let plain = Gate::new();
    assert!(!plain.is_open());
    assert_eq!(format!("{plain:?}"), "Gate { open: false }");

    let (thread_tx, thread_rx) = oneshot::channel();
    let thread_done = Arc::new(AtomicBool::new(false));
    let plain_for_thread = plain.clone();
    let done_for_thread = Arc::clone(&thread_done);
    let waiter = thread::spawn(move || {
      let _ = thread_tx.send(());
      plain_for_thread.wait();
      done_for_thread.store(true, Ordering::SeqCst);
    });
    thread_rx.await.expect("waiting thread started");

    let (plain_wakes, plain_waker) = Counter::waker();
    let mut plain_cx = Context::from_waker(&plain_waker);
    let mut plain_opened = pin!(plain.opened());
    assert!(plain_opened.as_mut().poll(&mut plain_cx).is_pending());
    assert!(plain_opened.as_mut().poll(&mut plain_cx).is_pending());
    assert_eq!(plain_wakes.wakes(), 0);

    plain.open();
    assert!(plain.is_open());
    assert_eq!(format!("{plain:?}"), "Gate { open: true }");
    // Read the task's wake count before joining the thread so a forgotten wake fails by assertion.
    assert_eq!(plain_wakes.wakes(), 1, "the waker left twice is woken once");
    assert!(plain_opened.as_mut().poll(&mut plain_cx).is_ready());
    plain.open();
    assert_eq!(plain_wakes.wakes(), 1);

    waiter.join().expect("waiting thread finishes");
    assert!(thread_done.load(Ordering::SeqCst));

    // 2. Stepped gate: a stepped resident member in `wait`, and a task's `opened()` polled twice.
    let stepper = Stepper::install(1);
    let gate = stepper.gate();
    assert!(!gate.is_open());

    let (member_tx, member_rx) = oneshot::channel();
    let resolved = resolve_pooled(1, Limit::Unlimited, Limit::Unlimited, 1, 8);
    let build = WaitAtGateBuild {
      entered: Mutex::new(Some(member_tx)),
      hold: gate.clone(),
    };
    let (team, producer) = pooled::threads(
      TokioRuntime,
      resolved,
      Parts::new(build, (), ()).with_stepper(&stepper),
    )
    .await
    .expect("team launches")
    .into_parts();
    let member_answered = Arc::new(AtomicBool::new(false));
    producer
      .reserve(Priority::Batch)
      .await
      .expect("reserve succeeds")
      .send(
        7,
        FlagClaim {
          id: 7,
          answered: Arc::clone(&member_answered),
        },
      )
      .expect("send succeeds");
    member_rx.await.expect("member entered body");
    yield_runtime().await;
    assert!(!member_answered.load(Ordering::SeqCst));

    let (wakes, waker) = Counter::waker();
    let mut cx = Context::from_waker(&waker);
    let mut opened = pin!(gate.opened());
    assert!(opened.as_mut().poll(&mut cx).is_pending());
    assert!(opened.as_mut().poll(&mut cx).is_pending());
    assert_eq!(wakes.wakes(), 0);

    gate.open();
    assert!(gate.is_open());
    assert_eq!(wakes.wakes(), 1, "the waker left twice is woken once");
    assert!(opened.as_mut().poll(&mut cx).is_ready());

    while !member_answered.load(Ordering::SeqCst) {
      tokio::task::yield_now().await;
    }
    drop(producer);
    stop_gracefully(team).await;
  });
}

#[test]
#[cfg_attr(miri, ignore)]
#[should_panic(expected = "a stepper belongs to one team")]
fn a_stepper_is_one_teams() {
  let rt = current_paused_runtime();
  let _guard = rt.enter();
  let stepper = Stepper::install(1);
  let _first = Parts::new(PassBuild, (), ()).with_stepper(&stepper);
  let _second = Parts::new(PassBuild, (), ()).with_stepper(&stepper);
}

#[test]
#[cfg_attr(miri, ignore)]
#[should_panic(expected = "current-thread")]
fn a_stepper_wants_one_thread() {
  let rt = tokio::runtime::Builder::new_multi_thread()
    .worker_threads(2)
    .enable_time()
    .build()
    .expect("multi-thread runtime builds");
  rt.block_on(async {
    let _stepper = Stepper::install(1);
  });
}

#[test]
#[cfg_attr(miri, ignore)]
fn one_seed_is_one_schedule() {
  const ITEMS: u64 = 24;

  let run_with_seed = |seed: u64| -> Vec<StepEntry> {
    let rt = current_paused_runtime();
    rt.block_on(async {
      let stepper = Stepper::install(seed);
      let log = ScheduleLog::default();
      let resolved = resolve_pooled(3, Limit::Unlimited, Limit::Unlimited, 1, 32);
      let parts = Parts::new(
        EmitOneBuild,
        ScheduleDownstream::new(log.clone()),
        log.clone(),
      )
      .with_stepper(&stepper);
      let (team, producer) = pooled::threads(TokioRuntime, resolved, parts)
        .await
        .expect("team launches")
        .into_parts();

      // Let all three members park at their initial wait before queueing items.
      yield_runtime().await;

      let settled = Arc::new(AtomicUsize::new(0));
      for id in 0..ITEMS {
        producer
          .try_reserve(Priority::Batch)
          .expect("lane holds all 24 items")
          .send(
            id,
            ScheduleClaim {
              id,
              log: log.clone(),
              settled: Arc::clone(&settled),
            },
          )
          .expect("send succeeds");
      }

      while settled.load(Ordering::SeqCst) < ITEMS as usize {
        tokio::task::yield_now().await;
      }

      let recorded = log.take();
      drop(producer);
      stop_gracefully(team).await;
      recorded
    })
  };

  let first = run_with_seed(42);
  let second = run_with_seed(42);
  assert_eq!(first, second);
  assert_eq!(
    first
      .iter()
      .filter(|entry| matches!(entry, StepEntry::Settled(_, true)))
      .count(),
    ITEMS as usize
  );

  let mut distinct = BTreeSet::new();
  for seed in 0..16 {
    distinct.insert(run_with_seed(seed));
  }
  assert!(
    distinct.len() >= 2,
    "16 seeds produced {} distinct schedule(s)",
    distinct.len()
  );
}

#[test]
#[cfg_attr(miri, ignore)]
fn two_steppers_do_not_see_each_other() {
  assert_eq!(member(0, 0).index().get(), 0);
  assert_eq!(member(0, 0).generation().get(), 0);

  let first_waiting = Gate::new();
  let release_first = Gate::new();

  let waiting_for_first = first_waiting.clone();
  let release_for_first = release_first.clone();
  let first_thread = thread::spawn(move || {
    let rt = current_paused_runtime();
    rt.block_on(async move {
      let stepper = Stepper::install(11);
      let hold = stepper.gate();
      let (entered_tx, entered_rx) = oneshot::channel();
      let build = WaitAtGateBuild {
        entered: Mutex::new(Some(entered_tx)),
        hold: hold.clone(),
      };
      let resolved = resolve_pooled(1, Limit::Unlimited, Limit::Unlimited, 1, 8);
      let (team, producer) = pooled::threads(
        TokioRuntime,
        resolved,
        Parts::new(build, (), ()).with_stepper(&stepper),
      )
      .await
      .expect("first team launches")
      .into_parts();

      let answered = Arc::new(AtomicBool::new(false));
      producer
        .reserve(Priority::Batch)
        .await
        .expect("reserve succeeds")
        .send(
          1,
          FlagClaim {
            id: 1,
            answered: Arc::clone(&answered),
          },
        )
        .expect("send succeeds");

      entered_rx.await.expect("first member entered body");
      waiting_for_first.open();
      release_for_first.opened().await;
      hold.open();

      while !answered.load(Ordering::SeqCst) {
        tokio::task::yield_now().await;
      }
      drop(producer);
      stop_gracefully(team).await;
    });
  });

  // Wait until the first stepper's member stands at its closed gate before starting the second.
  first_waiting.wait();

  let second_thread = thread::spawn(|| {
    let rt = current_paused_runtime();
    rt.block_on(async {
      let stepper = Stepper::install(29);
      let resolved = resolve_pooled(2, Limit::Unlimited, Limit::Unlimited, 1, 16);
      let (team, producer) = pooled::threads(
        TokioRuntime,
        resolved,
        Parts::new(PassBuild, (), ()).with_stepper(&stepper),
      )
      .await
      .expect("second team launches")
      .into_parts();

      let mut flags = Vec::new();
      for id in 0..8 {
        let answered = Arc::new(AtomicBool::new(false));
        flags.push(Arc::clone(&answered));
        producer
          .reserve(Priority::Batch)
          .await
          .expect("reserve succeeds")
          .send(id, FlagClaim { id, answered })
          .expect("send succeeds");
      }
      while !flags.iter().all(|flag| flag.load(Ordering::SeqCst)) {
        tokio::task::yield_now().await;
      }
      drop(producer);
      stop_gracefully(team).await;
    });
  });

  second_thread
    .join()
    .expect("second team ends cleanly while first waits");
  release_first.open();
  first_thread
    .join()
    .expect("first team finishes once released");
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Key(u64);

impl From<&u64> for Key {
  fn from(&value: &u64) -> Self {
    Self(value)
  }
}

struct ScriptedPassBuild {
  script: Script<Key>,
}

impl Build for ScriptedPassBuild {
  type State = Scripted<PassWork, Key>;
  type Error = &'static str;

  fn build(&self, _member: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
    Ok(Scripted::new(PassWork, self.script.clone()))
  }
}

struct AsyncPassWork;

impl AsyncWork for AsyncPassWork {
  type Item = u64;
  type Output = Infallible;
  type Answer = u64;
  type Fault = &'static str;
  type Stream = ();

  fn work(
    &mut self,
    _stream: &mut (),
    turn: &mut AsyncTurn<'_, Self>,
  ) -> impl Future<Output = Result<(), Fault<Self::Fault>>> + Send {
    for (at, &item) in turn.items().iter().enumerate() {
      let _ = turn.answer(at, item);
    }
    ready(Ok(()))
  }
}

struct ScriptedAsyncPassBuild {
  script: Script<Key>,
}

impl AsyncBuild for ScriptedAsyncPassBuild {
  type State = Scripted<AsyncPassWork, Key>;
  type Error = &'static str;

  fn build(
    &self,
    _member: Member,
  ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
    ready(Ok(Scripted::new(AsyncPassWork, self.script.clone())))
  }
}

struct InspectForgetWork {
  first_answer_ok: Arc<AtomicBool>,
}

impl Work for InspectForgetWork {
  type Item = u64;
  type Output = Infallible;
  type Answer = u64;
  type Fault = &'static str;
  type Stream = ();

  fn work(
    &mut self,
    _stream: &mut (),
    turn: &mut Turn<'_, Self>,
  ) -> Result<(), Fault<Self::Fault>> {
    for (at, &item) in turn.items().iter().enumerate() {
      let result = turn.answer(at, item);
      if at == 0 && result.is_ok() {
        self.first_answer_ok.store(true, Ordering::SeqCst);
      }
    }
    Ok(())
  }
}

struct InspectForgetBuild {
  script: Script<Key>,
  first_answer_ok: Arc<AtomicBool>,
}

impl Build for InspectForgetBuild {
  type State = Scripted<InspectForgetWork, Key>;
  type Error = &'static str;

  fn build(&self, _member: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
    Ok(Scripted::new(
      InspectForgetWork {
        first_answer_ok: Arc::clone(&self.first_answer_ok),
      },
      self.script.clone(),
    ))
  }
}

struct AsyncInspectForgetWork {
  first_answer_ok: Arc<AtomicBool>,
}

impl AsyncWork for AsyncInspectForgetWork {
  type Item = u64;
  type Output = Infallible;
  type Answer = u64;
  type Fault = &'static str;
  type Stream = ();

  fn work(
    &mut self,
    _stream: &mut (),
    turn: &mut AsyncTurn<'_, Self>,
  ) -> impl Future<Output = Result<(), Fault<Self::Fault>>> + Send {
    for (at, &item) in turn.items().iter().enumerate() {
      let result = turn.answer(at, item);
      if at == 0 && result.is_ok() {
        self.first_answer_ok.store(true, Ordering::SeqCst);
      }
    }
    ready(Ok(()))
  }
}

struct AsyncInspectForgetBuild {
  script: Script<Key>,
  first_answer_ok: Arc<AtomicBool>,
}

impl AsyncBuild for AsyncInspectForgetBuild {
  type State = Scripted<AsyncInspectForgetWork, Key>;
  type Error = &'static str;

  fn build(
    &self,
    _member: Member,
  ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
    ready(Ok(Scripted::new(
      AsyncInspectForgetWork {
        first_answer_ok: Arc::clone(&self.first_answer_ok),
      },
      self.script.clone(),
    )))
  }
}

type OutcomeSlot = Arc<Mutex<Option<Outcome<u64, &'static str>>>>;

struct CaptureClaim {
  id: u64,
  slot: OutcomeSlot,
}

impl CaptureClaim {
  fn new(id: u64) -> (Self, OutcomeSlot) {
    let slot = Arc::new(Mutex::new(None));
    (
      Self {
        id,
        slot: Arc::clone(&slot),
      },
      slot,
    )
  }
}

impl Claim for CaptureClaim {
  type Answer = u64;
  type Fault = &'static str;
  type Origin = u64;

  fn origin(&self) -> u64 {
    self.id
  }

  fn settle(self, outcome: Outcome<u64, &'static str>) {
    *lock(&self.slot) = Some(outcome);
  }
}

#[derive(Clone, Default)]
struct EventBag(Arc<Mutex<Vec<Event>>>);

impl EventBag {
  fn events(&self) -> Vec<Event> {
    lock(&self.0).clone()
  }
}

impl Observer for EventBag {
  fn observe(&self, event: &Event) {
    lock(&self.0).push(event.clone());
  }
}

async fn wait_slots(slots: &[OutcomeSlot]) {
  for _ in 0..500 {
    if slots.iter().all(|slot| lock(slot).is_some()) {
      return;
    }
    yield_runtime().await;
    if slots.iter().all(|slot| lock(slot).is_some()) {
      return;
    }
    tokio::time::advance(Duration::from_millis(50)).await;
  }
  panic!("timed out waiting for scripted outcomes");
}

#[test]
#[cfg_attr(miri, ignore)]
fn a_scripted_panic_blames_its_item_alone() {
  // Resident threads face.
  {
    let rt = current_paused_runtime();
    rt.block_on(async {
      let stepper = Stepper::install(10);
      let script = Script::new().at(Key(2), Act::Panic);
      let resolved = resolve_pooled(1, Limit::Unlimited, Limit::Unlimited, 3, 8);
      let (team, producer) = pooled::threads(
        TokioRuntime,
        resolved,
        Parts::new(ScriptedPassBuild { script }, (), ()).with_stepper(&stepper),
      )
      .await
      .expect("team launches")
      .into_parts();
      yield_runtime().await;

      let (c1, s1) = CaptureClaim::new(1);
      let (c2, s2) = CaptureClaim::new(2);
      let (c3, s3) = CaptureClaim::new(3);
      producer
        .try_reserve(Priority::Batch)
        .expect("reserve 1")
        .send(1, c1)
        .expect("send 1");
      producer
        .try_reserve(Priority::Batch)
        .expect("reserve 2")
        .send(2, c2)
        .expect("send 2");
      producer
        .try_reserve(Priority::Batch)
        .expect("reserve 3")
        .send(3, c3)
        .expect("send 3");

      wait_slots(&[Arc::clone(&s1), Arc::clone(&s2), Arc::clone(&s3)]).await;
      assert!(matches!(lock(&s1).take(), Some(Outcome::Answered(1))));
      assert!(matches!(lock(&s3).take(), Some(Outcome::Answered(3))));
      match lock(&s2).take() {
        Some(Outcome::Unanswered(Unanswered::Blamed(loss))) => {
          assert_eq!(loss.kind(), LossKind::Panicked);
          assert!(loss.reason().as_str().contains("the script panicked"));
        }
        other => panic!("expected item 2 blamed by script panic, got {other:?}"),
      }

      drop(producer);
      stop_gracefully(team).await;
    });
  }

  // Async tasks face.
  {
    let rt = current_paused_runtime();
    rt.block_on(async {
      let script = Script::new().at(Key(2), Act::Panic);
      let resolved = resolve_pooled(1, Limit::Unlimited, Limit::Unlimited, 3, 8);
      let (team, producer) = pooled::tasks(
        TokioRuntime,
        resolved,
        Parts::new(ScriptedAsyncPassBuild { script }, (), ()),
      )
      .await
      .expect("task team launches")
      .into_parts();
      yield_runtime().await;

      let (c1, s1) = CaptureClaim::new(1);
      let (c2, s2) = CaptureClaim::new(2);
      let (c3, s3) = CaptureClaim::new(3);
      producer
        .try_reserve(Priority::Batch)
        .expect("reserve 1")
        .send(1, c1)
        .expect("send 1");
      producer
        .try_reserve(Priority::Batch)
        .expect("reserve 2")
        .send(2, c2)
        .expect("send 2");
      producer
        .try_reserve(Priority::Batch)
        .expect("reserve 3")
        .send(3, c3)
        .expect("send 3");

      wait_slots(&[Arc::clone(&s1), Arc::clone(&s2), Arc::clone(&s3)]).await;
      assert!(matches!(lock(&s1).take(), Some(Outcome::Answered(1))));
      assert!(matches!(lock(&s3).take(), Some(Outcome::Answered(3))));
      match lock(&s2).take() {
        Some(Outcome::Unanswered(Unanswered::Blamed(loss))) => {
          assert_eq!(loss.kind(), LossKind::Panicked);
          assert!(loss.reason().as_str().contains("the script panicked"));
        }
        other => panic!("expected item 2 blamed by script panic, got {other:?}"),
      }

      drop(producer);
      stop_gracefully(team).await;
    });
  }
}

#[test]
#[cfg_attr(miri, ignore)]
fn an_act_done_once_lets_the_item_pass_again() {
  // Resident threads face.
  {
    let rt = current_paused_runtime();
    rt.block_on(async {
      let stepper = Stepper::install(12);
      let events = EventBag::default();
      let script = Script::new().once(Key(2), Act::Panic);
      let resolved = resolve_pooled(1, Limit::Unlimited, Limit::Unlimited, 3, 8);
      let (team, producer) = pooled::threads(
        TokioRuntime,
        resolved,
        Parts::new(ScriptedPassBuild { script }, (), events.clone()).with_stepper(&stepper),
      )
      .await
      .expect("team launches")
      .into_parts();
      yield_runtime().await;

      let (c1, s1) = CaptureClaim::new(1);
      let (c2, s2) = CaptureClaim::new(2);
      let (c3, s3) = CaptureClaim::new(3);
      producer
        .try_reserve(Priority::Batch)
        .expect("reserve 1")
        .send(1, c1)
        .expect("send 1");
      producer
        .try_reserve(Priority::Batch)
        .expect("reserve 2")
        .send(2, c2)
        .expect("send 2");
      producer
        .try_reserve(Priority::Batch)
        .expect("reserve 3")
        .send(3, c3)
        .expect("send 3");

      wait_slots(&[Arc::clone(&s1), Arc::clone(&s2), Arc::clone(&s3)]).await;
      assert!(matches!(lock(&s1).take(), Some(Outcome::Answered(1))));
      assert!(matches!(lock(&s2).take(), Some(Outcome::Answered(2))));
      assert!(matches!(lock(&s3).take(), Some(Outcome::Answered(3))));

      drop(producer);
      stop_gracefully(team).await;
      let lost = events
        .events()
        .into_iter()
        .filter(|event| matches!(event, Event::Lost(_)))
        .count();
      assert_eq!(lost, 1);
    });
  }

  // Async tasks face.
  {
    let rt = current_paused_runtime();
    rt.block_on(async {
      let events = EventBag::default();
      let script = Script::new().once(Key(2), Act::Panic);
      let resolved = resolve_pooled(1, Limit::Unlimited, Limit::Unlimited, 3, 8);
      let (team, producer) = pooled::tasks(
        TokioRuntime,
        resolved,
        Parts::new(ScriptedAsyncPassBuild { script }, (), events.clone()),
      )
      .await
      .expect("task team launches")
      .into_parts();
      yield_runtime().await;

      let (c1, s1) = CaptureClaim::new(1);
      let (c2, s2) = CaptureClaim::new(2);
      let (c3, s3) = CaptureClaim::new(3);
      producer
        .try_reserve(Priority::Batch)
        .expect("reserve 1")
        .send(1, c1)
        .expect("send 1");
      producer
        .try_reserve(Priority::Batch)
        .expect("reserve 2")
        .send(2, c2)
        .expect("send 2");
      producer
        .try_reserve(Priority::Batch)
        .expect("reserve 3")
        .send(3, c3)
        .expect("send 3");

      wait_slots(&[Arc::clone(&s1), Arc::clone(&s2), Arc::clone(&s3)]).await;
      assert!(matches!(lock(&s1).take(), Some(Outcome::Answered(1))));
      assert!(matches!(lock(&s2).take(), Some(Outcome::Answered(2))));
      assert!(matches!(lock(&s3).take(), Some(Outcome::Answered(3))));

      drop(producer);
      stop_gracefully(team).await;
      let lost = events
        .events()
        .into_iter()
        .filter(|event| matches!(event, Event::Lost(_)))
        .count();
      assert_eq!(lost, 1);
    });
  }
}

#[test]
#[cfg_attr(miri, ignore)]
fn lose_and_fail_say_what_the_body_said() {
  // `Lose`: returns `Fault::Fatal` (`LossKind::Declared`), which isolates once on the fresh turn
  // and displaces on the suspect turn with the script's message.
  {
    let rt = current_paused_runtime();
    rt.block_on(async {
      let stepper = Stepper::install(14);
      let events = EventBag::default();
      let script = Script::new().at(Key(1), Act::Lose);
      let resolved = resolve_pooled(1, Limit::Unlimited, Limit::Unlimited, 1, 8);
      let (team, producer) = pooled::threads(
        TokioRuntime,
        resolved,
        Parts::new(ScriptedPassBuild { script }, (), events.clone()).with_stepper(&stepper),
      )
      .await
      .expect("team launches")
      .into_parts();

      let (claim, slot) = CaptureClaim::new(1);
      producer
        .reserve(Priority::Batch)
        .await
        .expect("reserve succeeds")
        .send(1, claim)
        .expect("send succeeds");

      wait_slots(&[Arc::clone(&slot)]).await;
      match lock(&slot).take() {
        Some(Outcome::Unanswered(Unanswered::Displaced(Displacement::Lost(loss)))) => {
          assert_eq!(loss.kind(), LossKind::Declared);
          assert_eq!(loss.reason().as_str(), "the script lost its state");
        }
        other => panic!("expected displaced declared loss, got {other:?}"),
      }

      drop(producer);
      stop_gracefully(team).await;
      let losses: Vec<_> = events
        .events()
        .into_iter()
        .filter_map(|event| match event {
          Event::Lost(report) => Some(report),
          _ => None,
        })
        .collect();
      assert_eq!(losses.len(), 2);
      for report in &losses {
        assert_eq!(report.loss().kind(), LossKind::Declared);
        assert_eq!(report.loss().reason().as_str(), "the script lost its state");
      }
    });
  }

  // `Fail`: `Faulted` with the script's message, and no loss.
  {
    let rt = current_paused_runtime();
    rt.block_on(async {
      let events = EventBag::default();
      let script = Script::new().at(Key(1), Act::Fail);
      let resolved = resolve_pooled(1, Limit::Unlimited, Limit::Unlimited, 1, 8);
      let (team, producer) = pooled::tasks(
        TokioRuntime,
        resolved,
        Parts::new(ScriptedAsyncPassBuild { script }, (), events.clone()),
      )
      .await
      .expect("task team launches")
      .into_parts();

      let (claim, slot) = CaptureClaim::new(1);
      producer
        .reserve(Priority::Batch)
        .await
        .expect("reserve succeeds")
        .send(1, claim)
        .expect("send succeeds");

      wait_slots(&[Arc::clone(&slot)]).await;
      match lock(&slot).take() {
        Some(Outcome::Unanswered(Unanswered::Faulted(fault))) => {
          assert_eq!(*fault, "the script failed");
        }
        other => panic!("expected faulted outcome, got {other:?}"),
      }

      drop(producer);
      stop_gracefully(team).await;
      let losses = events
        .events()
        .into_iter()
        .filter(|event| matches!(event, Event::Lost(_)))
        .count();
      assert_eq!(losses, 0);
    });
  }
}

#[test]
#[cfg_attr(miri, ignore)]
fn a_forgotten_item_reads_forgotten() {
  // Resident threads face.
  {
    let rt = current_paused_runtime();
    rt.block_on(async {
      let stepper = Stepper::install(16);
      let first_ok = Arc::new(AtomicBool::new(false));
      let script = Script::new().at(Key(1), Act::Forget);
      let build = InspectForgetBuild {
        script,
        first_answer_ok: Arc::clone(&first_ok),
      };
      let resolved = resolve_pooled(1, Limit::Unlimited, Limit::Unlimited, 2, 8);
      let (team, producer) = pooled::threads(
        TokioRuntime,
        resolved,
        Parts::new(build, (), ()).with_stepper(&stepper),
      )
      .await
      .expect("team launches")
      .into_parts();
      yield_runtime().await;

      let (c1, s1) = CaptureClaim::new(1);
      let (c2, s2) = CaptureClaim::new(2);
      producer
        .try_reserve(Priority::Batch)
        .expect("reserve 1")
        .send(1, c1)
        .expect("send 1");
      producer
        .try_reserve(Priority::Batch)
        .expect("reserve 2")
        .send(2, c2)
        .expect("send 2");

      wait_slots(&[Arc::clone(&s1), Arc::clone(&s2)]).await;
      assert!(matches!(
        lock(&s1).take(),
        Some(Outcome::Unanswered(Unanswered::Forgotten))
      ));
      assert!(matches!(lock(&s2).take(), Some(Outcome::Answered(2))));
      assert!(first_ok.load(Ordering::SeqCst));

      drop(producer);
      stop_gracefully(team).await;
    });
  }

  // Async tasks face.
  {
    let rt = current_paused_runtime();
    rt.block_on(async {
      let first_ok = Arc::new(AtomicBool::new(false));
      let script = Script::new().at(Key(1), Act::Forget);
      let build = AsyncInspectForgetBuild {
        script,
        first_answer_ok: Arc::clone(&first_ok),
      };
      let resolved = resolve_pooled(1, Limit::Unlimited, Limit::Unlimited, 2, 8);
      let (team, producer) = pooled::tasks(TokioRuntime, resolved, Parts::new(build, (), ()))
        .await
        .expect("task team launches")
        .into_parts();
      yield_runtime().await;

      let (c1, s1) = CaptureClaim::new(1);
      let (c2, s2) = CaptureClaim::new(2);
      producer
        .try_reserve(Priority::Batch)
        .expect("reserve 1")
        .send(1, c1)
        .expect("send 1");
      producer
        .try_reserve(Priority::Batch)
        .expect("reserve 2")
        .send(2, c2)
        .expect("send 2");

      wait_slots(&[Arc::clone(&s1), Arc::clone(&s2)]).await;
      assert!(matches!(
        lock(&s1).take(),
        Some(Outcome::Unanswered(Unanswered::Forgotten))
      ));
      assert!(matches!(lock(&s2).take(), Some(Outcome::Answered(2))));
      assert!(first_ok.load(Ordering::SeqCst));

      drop(producer);
      stop_gracefully(team).await;
    });
  }
}

#[test]
#[cfg_attr(miri, ignore)]
fn a_signal_comes_before_the_stall_behind_it() {
  let rt = current_paused_runtime();
  rt.block_on(async {
    let a = Gate::new();
    let b = Gate::new();
    let script = Script::new()
      .at(Key(1), Act::Signal(a.clone()))
      .at(Key(1), Act::Stall(b.clone()));
    let resolved = resolve_pooled(1, Limit::Unlimited, Limit::Unlimited, 1, 8);
    let (team, producer) = pooled::tasks(
      TokioRuntime,
      resolved,
      Parts::new(ScriptedAsyncPassBuild { script }, (), ()),
    )
    .await
    .expect("task team launches")
    .into_parts();

    let (claim, slot) = CaptureClaim::new(1);
    producer
      .reserve(Priority::Batch)
      .await
      .expect("reserve succeeds")
      .send(1, claim)
      .expect("send succeeds");

    a.opened().await;
    yield_runtime().await;
    assert!(
      lock(&slot).is_none(),
      "item 1 stays unsettled while stalled at b"
    );

    b.open();
    wait_slots(&[Arc::clone(&slot)]).await;
    assert!(matches!(lock(&slot).take(), Some(Outcome::Answered(1))));

    drop(producer);
    stop_gracefully(team).await;
  });
}

#[test]
#[cfg_attr(miri, ignore)]
fn a_scripted_build_follows_its_member() {
  // Resident threads face: gen 0 loses its state, gen 1 answers `Later`, gen 2 builds and serves.
  {
    let rt = current_paused_runtime();
    rt.block_on(async {
      let stepper = Stepper::install(20);
      let events = EventBag::default();
      let script = Script::new().once(Key(1), Act::Lose);
      let build = ScriptedBuild::new(ScriptedPassBuild { script })
        .at(member(0, 1), Unbuilt::Later("not ready"));
      let resolved = resolve_pooled(1, Limit::Unlimited, Limit::Unlimited, 1, 8);
      let (team, producer) = pooled::threads(
        TokioRuntime,
        resolved,
        Parts::new(build, (), events.clone()).with_stepper(&stepper),
      )
      .await
      .expect("team launches")
      .into_parts();

      let (c1, s1) = CaptureClaim::new(1);
      producer
        .reserve(Priority::Batch)
        .await
        .expect("reserve 1")
        .send(1, c1)
        .expect("send 1");
      // Gen 0 loses its state (`Declared`) and requeues item 1; gen 1 answers `Later`; gen 2
      // builds and answers the requeued item 1.
      wait_slots(&[Arc::clone(&s1)]).await;
      assert!(matches!(lock(&s1).take(), Some(Outcome::Answered(1))));

      let (c2, s2) = CaptureClaim::new(2);
      producer
        .reserve(Priority::Batch)
        .await
        .expect("reserve 2")
        .send(2, c2)
        .expect("send 2");
      wait_slots(&[Arc::clone(&s2)]).await;
      assert!(matches!(lock(&s2).take(), Some(Outcome::Answered(2))));

      drop(producer);
      stop_gracefully(team).await;

      let observed = events.events();
      let losses: Vec<_> = observed
        .iter()
        .filter_map(|event| match event {
          Event::Lost(report) => Some(report.loss()),
          _ => None,
        })
        .collect();
      assert_eq!(losses.len(), 2);
      assert_eq!(losses[0].kind(), LossKind::Declared);
      assert_eq!(losses[1].kind(), LossKind::Unbuilt);
      assert!(losses[1].reason().as_str().contains("not ready"));
      assert!(
        observed
          .iter()
          .any(|event| matches!(event, Event::Built(built) if built.member() == member(0, 2)))
      );
    });
  }

  // Async tasks face: exercises `AsyncBuild` with `Signal`, `Stall`, and `Refuse(Later)`.
  {
    let rt = current_paused_runtime();
    rt.block_on(async {
      let events = EventBag::default();
      let signalled = Gate::new();
      let release = Gate::new();
      let script = Script::new().once(Key(1), Act::Lose);
      let build = ScriptedBuild::new(ScriptedAsyncPassBuild { script })
        .at(member(0, 1), BuildAct::Signal(signalled.clone()))
        .at(member(0, 1), BuildAct::Stall(release.clone()))
        .at(member(0, 1), Unbuilt::Later("async not ready"));
      let resolved = resolve_pooled(1, Limit::Unlimited, Limit::Unlimited, 1, 8);
      let (team, producer) = pooled::tasks(
        TokioRuntime,
        resolved,
        Parts::new(build, (), events.clone()),
      )
      .await
      .expect("task team launches")
      .into_parts();

      let (c1, s1) = CaptureClaim::new(1);
      producer
        .reserve(Priority::Batch)
        .await
        .expect("reserve 1")
        .send(1, c1)
        .expect("send 1");

      // Gen 0 loses its state and requeues item 1; gen 1 signals and stalls before refusing.
      signalled.opened().await;
      assert!(lock(&s1).is_none());
      release.open();

      wait_slots(&[Arc::clone(&s1)]).await;
      assert!(matches!(lock(&s1).take(), Some(Outcome::Answered(1))));

      let (c2, s2) = CaptureClaim::new(2);
      producer
        .reserve(Priority::Batch)
        .await
        .expect("reserve 2")
        .send(2, c2)
        .expect("send 2");
      wait_slots(&[Arc::clone(&s2)]).await;
      assert!(matches!(lock(&s2).take(), Some(Outcome::Answered(2))));

      drop(producer);
      stop_gracefully(team).await;

      let observed = events.events();
      let losses: Vec<_> = observed
        .iter()
        .filter_map(|event| match event {
          Event::Lost(report) => Some(report.loss()),
          _ => None,
        })
        .collect();
      assert_eq!(losses.len(), 2);
      assert_eq!(losses[0].kind(), LossKind::Declared);
      assert_eq!(losses[1].kind(), LossKind::Unbuilt);
      assert!(losses[1].reason().as_str().contains("async not ready"));
      assert!(
        observed
          .iter()
          .any(|event| matches!(event, Event::Built(built) if built.member() == member(0, 2)))
      );
    });
  }
}

#[derive(Clone)]
struct CountingOriginClaim {
  id: u64,
  origin_calls: Arc<AtomicUsize>,
  settled: Arc<AtomicBool>,
}

impl Claim for CountingOriginClaim {
  type Answer = u64;
  type Fault = &'static str;
  type Origin = u64;

  fn origin(&self) -> u64 {
    self.origin_calls.fetch_add(1, Ordering::SeqCst);
    self.id
  }

  fn settle(self, _outcome: Outcome<u64, &'static str>) {
    self.settled.store(true, Ordering::SeqCst);
  }
}

#[derive(Clone, Default)]
struct SinkDownstream(Arc<Mutex<Vec<(u64, u64)>>>);

impl Downstream<u64, u64> for SinkDownstream {
  fn poll_ready(
    &mut self,
    _cx: &mut Context<'_>,
    _parent: Parent<'_, u64>,
  ) -> Poll<Result<(), DownstreamClosed<()>>> {
    Poll::Ready(Ok(()))
  }

  fn send(&mut self, parent: Parent<'_, u64>, output: u64) -> Result<(), DownstreamClosed<u64>> {
    lock(&self.0).push((*parent.origin(), output));
    Ok(())
  }
}

struct EmitOneWork;

impl Work for EmitOneWork {
  type Item = u64;
  type Output = u64;
  type Answer = u64;
  type Fault = &'static str;
  type Stream = ();

  fn work(
    &mut self,
    _stream: &mut (),
    turn: &mut Turn<'_, Self>,
  ) -> Result<(), Fault<Self::Fault>> {
    for (at, &item) in turn.items().iter().enumerate() {
      turn.emit(at, item * 10).expect("emit succeeds");
      let _ = turn.answer(at, item);
    }
    Ok(())
  }
}

struct EmitOneBuild;

impl Build for EmitOneBuild {
  type State = EmitOneWork;
  type Error = &'static str;

  fn build(&self, _member: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
    Ok(EmitOneWork)
  }
}

struct PanickingSettleClaim {
  id: u64,
  settled: Arc<AtomicBool>,
}

impl Claim for PanickingSettleClaim {
  type Answer = u64;
  type Fault = &'static str;
  type Origin = u64;

  fn origin(&self) -> u64 {
    self.id
  }

  fn settle(self, _outcome: Outcome<u64, &'static str>) {
    self.settled.store(true, Ordering::SeqCst);
    panic!("inner settle panicked");
  }
}

struct CheckOrderObserver {
  recorder: Recorder<u64>,
  checked: Arc<AtomicUsize>,
  missing: Arc<AtomicBool>,
}

impl Observer for CheckOrderObserver {
  fn observe(&self, event: &Event) {
    self.checked.fetch_add(1, Ordering::SeqCst);
    let recorded = self.recorder.events();
    if recorded.last() != Some(event) {
      self.missing.store(true, Ordering::SeqCst);
    }
  }
}

#[test]
fn a_recorded_clone_starts_with_no_origin() {
  let recorder = Recorder::<u64>::new();
  let calls = Arc::new(AtomicUsize::new(0));
  let claim = recorder.record(CountingOriginClaim {
    id: 7,
    origin_calls: Arc::clone(&calls),
    settled: Arc::new(AtomicBool::new(false)),
  });
  assert!(!claim.has_origin());
  assert_eq!(claim.origin(), 7);
  assert!(claim.has_origin());
  assert_eq!(calls.load(Ordering::SeqCst), 1);

  let cloned = claim.clone();
  assert!(!cloned.has_origin());
  assert_eq!(cloned.origin(), 7);
  assert_eq!(calls.load(Ordering::SeqCst), 2);

  let downstream = recorder.record(SinkDownstream::default());
  let downstream_clone = downstream.clone();
  assert!(!downstream_clone.has_origin());
}

#[test]
#[cfg_attr(miri, ignore)]
fn an_event_is_written_before_it_is_heard() {
  let rt = current_paused_runtime();
  rt.block_on(async {
    let stepper = Stepper::install(24);
    let recorder = Recorder::<u64>::new();
    let checked = Arc::new(AtomicUsize::new(0));
    let missing = Arc::new(AtomicBool::new(false));
    let observer = recorder.record(CheckOrderObserver {
      recorder: recorder.clone(),
      checked: Arc::clone(&checked),
      missing: Arc::clone(&missing),
    });
    let resolved = resolve_pooled(1, Limit::Unlimited, Limit::Unlimited, 1, 8);
    let (team, producer) = pooled::threads(
      TokioRuntime,
      resolved,
      Parts::new(PassBuild, (), observer).with_stepper(&stepper),
    )
    .await
    .expect("team launches")
    .into_parts();

    let (claim, slot) = CaptureClaim::new(1);
    producer
      .reserve(Priority::Batch)
      .await
      .expect("reserve succeeds")
      .send(1, recorder.record(claim))
      .expect("send succeeds");
    wait_slots(&[slot]).await;

    drop(producer);
    stop_gracefully(team).await;

    assert!(checked.load(Ordering::SeqCst) > 0);
    assert!(
      !missing.load(Ordering::SeqCst),
      "every event must be in the recorder before the inner observer hears it"
    );
  });
}

#[test]
#[cfg_attr(miri, ignore)]
fn a_recorder_writes_one_order() {
  let rt = current_paused_runtime();
  rt.block_on(async {
    let stepper = Stepper::install(25);
    let recorder = Recorder::<u64>::new();
    let sink = SinkDownstream::default();
    let resolved = resolve_pooled(1, Limit::Unlimited, Limit::Unlimited, 1, 8);
    let (team, producer) = pooled::threads(
      TokioRuntime,
      resolved,
      Parts::new(
        EmitOneBuild,
        recorder.record(sink.clone()),
        recorder.clone(),
      )
      .with_stepper(&stepper),
    )
    .await
    .expect("team launches")
    .into_parts();

    let settled = Arc::new(AtomicBool::new(false));
    producer
      .reserve(Priority::Batch)
      .await
      .expect("reserve succeeds")
      .send(
        1,
        recorder.record(PanickingSettleClaim {
          id: 1,
          settled: Arc::clone(&settled),
        }),
      )
      .expect("send succeeds");

    while !settled.load(Ordering::SeqCst) {
      tokio::task::yield_now().await;
    }
    drop(producer);
    stop_gracefully(team).await;

    let item_records: Vec<Record<u64>> = recorder
      .records()
      .into_iter()
      .filter(|record| !matches!(record, Record::Observed(_)))
      .collect();
    assert_eq!(
      item_records,
      vec![
        Record::Begun(1),
        Record::Sent(1),
        Record::Settled(Settlement::new(1, OutcomeKind::Answered)),
        Record::Passed(Passage::new(1, Fate::Whole)),
      ]
    );
    assert_eq!(recorder.outcomes(), vec![(1, OutcomeKind::Answered)]);
    assert_eq!(lock(&sink.0).clone(), vec![(1, 10)]);
    assert!(recorder.events().iter().any(|event| {
      matches!(
        event,
        Event::CallbackPanicked(panic) if panic.call() == CallbackKind::Settle
      )
    }));
  });
}

#[test]
#[cfg_attr(miri, ignore)]
fn a_recorder_asks_an_origin_once() {
  let rt = current_paused_runtime();
  rt.block_on(async {
    let stepper = Stepper::install(26);
    let recorder = Recorder::<u64>::new();
    let origin_calls = Arc::new(AtomicUsize::new(0));
    let settled = Arc::new(AtomicBool::new(false));
    let resolved = resolve_pooled(1, Limit::Unlimited, Limit::Unlimited, 1, 8);
    let (team, producer) = pooled::threads(
      TokioRuntime,
      resolved,
      Parts::new(PassBuild, (), recorder.clone()).with_stepper(&stepper),
    )
    .await
    .expect("team launches")
    .into_parts();

    producer
      .reserve(Priority::Batch)
      .await
      .expect("reserve succeeds")
      .send(
        1,
        recorder.record(CountingOriginClaim {
          id: 1,
          origin_calls: Arc::clone(&origin_calls),
          settled: Arc::clone(&settled),
        }),
      )
      .expect("send succeeds");

    while !settled.load(Ordering::SeqCst) {
      tokio::task::yield_now().await;
    }
    drop(producer);
    stop_gracefully(team).await;

    assert_eq!(origin_calls.load(Ordering::SeqCst), 1);
    assert_eq!(recorder.outcomes(), vec![(1, OutcomeKind::Answered)]);
  });
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn a_scripted_body_that_waits_for_the_stop_is_woken_at_an_abort() {
  struct WaitForStopWork(Arc<AtomicBool>);

  impl AsyncWork for WaitForStopWork {
    type Item = u64;
    type Output = Infallible;
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    async fn work(
      &mut self,
      _stream: &mut (),
      turn: &mut AsyncTurn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      let waiting = Arc::clone(&self.0);
      let mut stopping = pin!(turn.stopping());
      poll_fn(|cx| {
        let polled = stopping.as_mut().poll(cx);
        if polled.is_pending() {
          waiting.store(true, Ordering::SeqCst);
        }
        polled
      })
      .await;
      let item = turn.items()[0];
      let _ = turn.answer(0, item);
      Ok(())
    }
  }

  struct WaitForStopBuild {
    waiting: Arc<AtomicBool>,
    script: Script<Key>,
  }

  impl AsyncBuild for WaitForStopBuild {
    type State = Scripted<WaitForStopWork, Key>;
    type Error = &'static str;

    fn build(
      &self,
      _member: Member,
    ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
      ready(Ok(Scripted::new(
        WaitForStopWork(Arc::clone(&self.waiting)),
        self.script.clone(),
      )))
    }
  }

  let waiting = Arc::new(AtomicBool::new(false));
  let resolved = resolve_pooled(1, Limit::Unlimited, Limit::Unlimited, 1, 8);
  let (team, producer) = pooled::tasks(
    TokioRuntime,
    resolved,
    Parts::new(
      WaitForStopBuild {
        waiting: Arc::clone(&waiting),
        script: Script::new(),
      },
      (),
      (),
    ),
  )
  .await
  .expect("task team launches")
  .into_parts();

  let (claim, slot) = CaptureClaim::new(42);
  producer
    .reserve(Priority::Batch)
    .await
    .expect("reserve succeeds")
    .send(42, claim)
    .expect("send succeeds");
  yield_runtime().await;
  assert!(
    waiting.load(Ordering::SeqCst),
    "the scripted body must park on `stopping()` before the abort begins"
  );
  assert!(lock(&slot).is_none());

  let mut stop = pin!(team.shutdown(Shutdown::Abort(Grace::after(Duration::from_secs(10)))));
  let answered = match poll_fn(|cx| Poll::Ready(stop.as_mut().poll(cx))).await {
    Poll::Ready(report) => Some(report),
    Poll::Pending => {
      yield_runtime().await;
      tokio::time::advance(Duration::from_secs(1)).await;
      yield_runtime().await;
      match poll_fn(|cx| Poll::Ready(stop.as_mut().poll(cx))).await {
        Poll::Ready(report) => Some(report),
        Poll::Pending => None,
      }
    }
  };
  let Some(report) = answered else {
    tokio::time::advance(Duration::from_secs(10)).await;
    let _ = stop.await;
    panic!("the aborting stop did not wake the scripted body within one second");
  };
  assert_eq!(report.detached(), 0);
  assert!(matches!(lock(&slot).take(), Some(Outcome::Answered(42))));
  drop(producer);
}
